"""Cancellation and trace ownership at the boundary of a listener delivery."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable, Iterator
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import StatusCode
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from modulith import EventPublication, event, hookimpl
from modulith.adapters.postgres_outbox import Base, PostgresPublicationStore
from modulith.builtin import observability, outbox
from modulith.runtime import _runtime
from modulith.serializers import JsonEventSerializer


@event
@dataclass(frozen=True)
class Parcel:
    number: int


@pytest.fixture(autouse=True)
def runtime() -> Iterator[None]:
    _runtime._reset_for_testing()
    outbox._reset_for_testing()
    _runtime.configure(package="deliverytest", auto_discover=False)
    yield
    outbox._reset_for_testing()
    _runtime._reset_for_testing()


@pytest.fixture
async def store(tmp_path: Path) -> AsyncIterator[PostgresPublicationStore]:
    engine = create_async_engine(
        f"sqlite+aiosqlite:///{tmp_path / 'delivery.db'}", poolclass=NullPool
    )
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    store = PostgresPublicationStore(engine)
    try:
        yield store
    finally:
        await outbox.shutdown()
        await store.dispose(timeout=0)
        await engine.dispose()


def _start(store: PostgresPublicationStore, listener: Callable[..., Any]) -> None:
    _runtime.ensure_bootstrapped()
    assert _runtime.event_bus is not None
    _runtime.event_bus.register(Parcel, listener)
    outbox.configure(store, JsonEventSerializer(allowed_event_types=[Parcel]), start_loop=False)


@pytest.fixture
def spans(monkeypatch: pytest.MonkeyPatch) -> Iterator[InMemorySpanExporter]:
    provider = TracerProvider()
    exporter = InMemorySpanExporter()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    monkeypatch.setattr(observability, "_tracer", provider.get_tracer("test"))
    try:
        yield exporter
    finally:
        provider.shutdown()


def _cancel_self() -> None:
    task = asyncio.current_task()
    assert task is not None
    task.cancel("self-cancelled")


@pytest.mark.parametrize("yields", [False, True])
async def test_broker_cancellation_spends_one_attempt_and_sweep_continues(
    store: PostgresPublicationStore, yields: bool
) -> None:
    calls: list[str | int] = []

    class Broker:
        async def publish(self, *args: Any, **kwargs: Any) -> None:
            calls.append("broker")
            _cancel_self()
            if yields:
                await asyncio.sleep(0)

        async def close(self) -> None: ...

    async def deliver(parcel: Parcel) -> None:
        calls.append(parcel.number)

    _start(store, deliver)
    assert _runtime.broker_registry is not None
    _runtime.broker_registry.register("test", Broker())
    route = await outbox.persist_broker_route(Parcel(1), "test:parcels")
    [local] = await outbox.persist(Parcel(2))
    await asyncio.create_task(outbox._sweep(timedelta(0)))
    assert calls == ["broker", 2]
    failed = await store.find_by_id(route.id)
    assert failed is not None and failed.completed_at is None and failed.claim_token is None
    assert failed.attempt_count == 1 and failed.last_error == "CancelledError: self-cancelled"
    healthy = await store.find_by_id(local.id)
    assert healthy is not None and healthy.completed_at is not None


async def test_external_stop_still_cancels_broker_without_spending_an_attempt(
    store: PostgresPublicationStore,
) -> None:
    started = asyncio.Event()
    stopped = asyncio.Event()

    class Broker:
        async def publish(self, *args: Any, **kwargs: Any) -> None:
            started.set()
            try:
                await asyncio.Future()
            finally:
                stopped.set()

        async def close(self) -> None: ...

    async def deliver(parcel: Parcel) -> None: ...

    _start(store, deliver)
    assert _runtime.broker_registry is not None
    _runtime.broker_registry.register("test", Broker())
    route = await outbox.persist_broker_route(Parcel(1), "test:parcels")
    sweep = asyncio.create_task(outbox._sweep(timedelta(0)))
    async with asyncio.timeout(5):
        await started.wait()
        sweep.cancel()
        with pytest.raises(asyncio.CancelledError):
            await sweep
    assert stopped.is_set()
    row = await store.find_by_id(route.id)
    assert row is not None and row.completed_at is None and row.claim_token is None
    assert (row.attempt_count, row.last_error) == (0, None)


@pytest.mark.parametrize("fail", [False, True])
async def test_cancelling_observers_cannot_gate_a_delivery_or_mask_its_error(
    store: PostgresPublicationStore, spans: InMemorySpanExporter, fail: bool
) -> None:
    marker = ContextVar("marker", default=0)
    error = ValueError("listener failed")
    seen: list[int] = []
    errors: list[BaseException] = []
    completed: list[tuple[int, BaseException | None]] = []

    class Observer:
        @hookimpl
        def modulith_on_listener_dispatch(self, event: Parcel) -> None:
            marker.set(event.number)
            if event.number == 1:
                _cancel_self()

        @hookimpl
        def modulith_on_listener_error(self, exception: BaseException) -> None:
            errors.append(exception)
            _cancel_self()

        @hookimpl
        def modulith_on_listener_complete(self, exception: BaseException | None) -> None:
            completed.append((marker.get(), exception))
            _cancel_self()

    async def deliver(parcel: Parcel) -> None:
        seen.append(marker.get())
        assert trace.get_current_span().is_recording()
        if fail and parcel.number == 1:
            raise error

    _runtime._extra_plugins.append(Observer())
    _start(store, deliver)
    [first] = await outbox.persist(Parcel(1))
    [second] = await outbox.persist(Parcel(2))
    await asyncio.create_task(outbox._sweep(timedelta(0)))
    assert seen == [1, 2] and marker.get() == 0
    assert errors == ([error] if fail else [])
    assert completed == [(1, error if fail else None), (2, None)]
    assert len(spans.get_finished_spans()) == 2
    row = await store.find_by_id(first.id)
    assert row is not None
    if fail:
        assert row.completed_at is None and row.attempt_count == 1
        assert row.last_error == "ValueError: listener failed"
    else:
        assert row.completed_at is not None and row.attempt_count == 0
    healthy = await store.find_by_id(second.id)
    assert healthy is not None and healthy.completed_at is not None


async def test_stop_after_store_write_still_closes_the_listener_scope(
    store: PostgresPublicationStore,
    spans: InMemorySpanExporter,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    completed: list[BaseException | None] = []

    class Observer:
        @hookimpl
        def modulith_on_listener_complete(self, exception: BaseException | None) -> None:
            completed.append(exception)

    async def deliver(parcel: Parcel) -> None: ...

    complete = outbox._complete

    async def stop_after_write(publication: EventPublication) -> None:
        await complete(publication)
        # Queue the stop ahead of the completion hook's first step.
        asyncio.get_running_loop().call_soon(delivery.cancel)

    monkeypatch.setattr(outbox, "_complete", stop_after_write)
    _runtime._extra_plugins.append(Observer())
    _start(store, deliver)
    [pending] = await outbox.persist(Parcel(1))
    delivery = asyncio.create_task(outbox._dispatch_publication(pending))
    with pytest.raises(asyncio.CancelledError):
        await delivery
    assert delivery.cancelled()
    assert completed == [None]
    (dispatch,) = spans.get_finished_spans()
    assert dispatch.status.status_code is StatusCode.UNSET
    row = await store.find_by_id(pending.id)
    assert row is not None and row.completed_at is not None


@pytest.mark.parametrize("yields", [False, True])
async def test_direct_cancellation_agrees_with_hooks_trace_and_dev_log(
    spans: InMemorySpanExporter,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    yields: bool,
) -> None:
    observed: list[tuple[str, BaseException | None]] = []

    class Observer:
        @hookimpl
        def modulith_on_listener_error(self, exception: BaseException) -> None:
            observed.append(("error", exception))

        @hookimpl
        def modulith_on_listener_complete(self, exception: BaseException | None) -> None:
            observed.append(("complete", exception))

    async def deliver(parcel: Parcel) -> None:
        _cancel_self()
        if yields:
            await asyncio.sleep(0)

    monkeypatch.setenv("MODULITH_DEV_EVENTS", "1")
    _runtime._extra_plugins.append(Observer())
    _runtime.register_listener(Parcel, deliver)
    with pytest.raises(RuntimeError, match="raised CancelledError") as caught:
        await _runtime.publish(Parcel(1))
    assert isinstance(caught.value.__cause__, asyncio.CancelledError)
    error = observed[0][1]
    assert isinstance(error, asyncio.CancelledError) and str(error) == "self-cancelled"
    assert observed == [("error", error), ("complete", error)]
    dispatch, publish = spans.get_finished_spans()
    assert dispatch.status.status_code is StatusCode.ERROR
    assert dispatch.parent is not None and dispatch.parent.span_id == publish.context.span_id
    output = capsys.readouterr().out
    assert "deliver FAILED" in output and "cancelled" in output


async def test_nested_delivery_uses_only_its_own_trace_carrier(
    store: PostgresPublicationStore, spans: InMemorySpanExporter
) -> None:
    current: dict[int, int] = {}

    async def deliver(parcel: Parcel) -> None:
        span = trace.get_current_span()
        current[parcel.number] = span.get_span_context().span_id
        if parcel.number == 1:
            assert await outbox.force_retry(pending.id) == "retried"
            assert trace.get_current_span() is span and span.is_recording()
            await _runtime.dispatch_local(Parcel(3), _runtime.event_bus)
            await _runtime.dispatch_local(Parcel(4), _runtime.event_bus, traceparent="bad")
            await _runtime.dispatch_local(
                Parcel(5), _runtime.event_bus, traceparent=f"00-{123:032x}-{456:016x}-01"
            )
            assert trace.get_current_span() is span and span.is_recording()

    _start(store, deliver)
    [pending] = await outbox.persist(Parcel(2))
    before = trace.get_current_span()
    await _runtime.publish(Parcel(1))
    assert trace.get_current_span() is before
    finished = spans.get_finished_spans()
    by_id = {span.context.span_id: span for span in finished}
    (publish,) = [span for span in finished if span.name == "modulith.event.publish"]
    parent = by_id[current[1]].parent
    assert parent is not None and parent.span_id == publish.context.span_id
    for number in (2, 3, 4):
        assert by_id[current[number]].parent is None
    remote = by_id[current[5]]
    assert remote.context.trace_id == 123
    assert remote.parent is not None and remote.parent.span_id == 456
