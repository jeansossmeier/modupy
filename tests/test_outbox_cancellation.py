"""Listener cancellation belongs to one delivery. Shutdown belongs to the runtime."""

from __future__ import annotations

import asyncio
import threading
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path

import pytest
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from modulith import event
from modulith.adapters import postgres_outbox
from modulith.adapters.postgres_outbox import Base, PostgresPublicationStore
from modulith.builtin import outbox
from modulith.runtime import _runtime
from modulith.serializers import JsonEventSerializer


@event
@dataclass(frozen=True)
class Parcel:
    number: int


@pytest.fixture
async def database(tmp_path: Path) -> AsyncIterator[tuple[AsyncEngine, PostgresPublicationStore]]:
    _runtime._reset_for_testing()
    postgres_outbox._reset_for_testing()
    url = f"sqlite+aiosqlite:///{tmp_path / 'outbox.db'}"
    engine = create_async_engine(url, poolclass=NullPool)
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    store = PostgresPublicationStore(engine)
    _runtime.configure(package="canceltest", auto_discover=False)
    _runtime.ensure_bootstrapped()
    try:
        yield engine, store
    finally:
        await outbox.shutdown()
        await store.dispose(timeout=0)
        await engine.dispose()
        _runtime._reset_for_testing()
        postgres_outbox._reset_for_testing()


@pytest.mark.parametrize("strategy", ["lease", "none"])
@pytest.mark.parametrize("yield_after_cancel", [True, False])
async def test_a_listener_cancelling_its_own_task_does_not_stop_retries(
    database: tuple[AsyncEngine, PostgresPublicationStore], strategy: str, yield_after_cancel: bool
) -> None:
    _, store = database
    calls: list[int] = []
    second_started = asyncio.Event()

    async def deliver(parcel: Parcel) -> None:
        calls.append(parcel.number)
        if parcel.number == 1:
            task = asyncio.current_task()
            assert task is not None
            task.cancel("cancelled by listener")
            if yield_after_cancel:
                await asyncio.sleep(0)
        else:
            second_started.set()

    assert _runtime.event_bus is not None
    _runtime.event_bus.register(Parcel, deliver)
    serializer = JsonEventSerializer(allowed_event_types=[Parcel])
    outbox.configure(store, serializer, claim_strategy=strategy, start_loop=False)
    # Standalone saves leave both rows for the startup sweep.
    [first] = await outbox.persist(Parcel(1))
    [second] = await outbox.persist(Parcel(2))
    outbox.start()
    sweep = outbox._retry_task
    assert sweep is not None
    # Starting the sweep includes two real database claims. Wait for the
    # listener itself, with the same watchdog as the after-commit tests.
    await asyncio.wait_for(second_started.wait(), timeout=30)
    assert not sweep.done()
    await outbox.shutdown()
    assert calls == [1, 2]
    failed = await store.find_by_id(first.id)
    healthy = await store.find_by_id(second.id)
    assert failed is not None and failed.completed_at is None
    assert failed.attempt_count == 1 and failed.claim_token is None
    assert failed.last_error == "CancelledError: cancelled by listener"
    assert healthy is not None and healthy.completed_at is not None


async def test_shutdown_on_another_loop_waits_for_the_cancelled_delivery_to_release_its_row(
    database: tuple[AsyncEngine, PostgresPublicationStore],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    engine, store = database
    started, release, cleaned_up = asyncio.Event(), asyncio.Event(), asyncio.Event()
    delivered: list[int] = []

    async def deliver(parcel: Parcel) -> None:
        started.set()
        try:
            await release.wait()
            delivered.append(parcel.number)
        except asyncio.CancelledError:
            # Once cancellation reaches the listener, let cleanup outlast grace.
            await asyncio.sleep(0.08)
            cleaned_up.set()
            raise

    assert _runtime.event_bus is not None
    _runtime.event_bus.register(Parcel, deliver)
    outbox.configure(store, JsonEventSerializer(allowed_event_types=[Parcel]), start_loop=False)
    monkeypatch.setattr(outbox, "_shutdown_grace_seconds", 0.05)
    async with outbox.transaction(async_sessionmaker(engine)):
        [publication] = await outbox.persist(Parcel(1))
    async with asyncio.timeout(5):
        await started.wait()
        [delivery] = store._inflight
        try:
            await asyncio.to_thread(asyncio.run, _runtime.shutdown())
            assert cleaned_up.is_set() and delivery.cancelled()
            row = await store.find_by_id(publication.id)
            assert row is not None and row.completed_at is None
            assert (row.attempt_count, row.last_error, row.claim_token) == (0, None, None)
        finally:
            release.set()
            await store.wait_for_dispatch()
    assert delivered == []
    assert "were cancelled" not in caplog.text


@pytest.mark.parametrize("sweep", [False, True], ids=["commit", "sweep"])
@pytest.mark.parametrize("blocked", [False, True], ids=["stopped", "blocked"])
async def test_shutdown_reports_a_pending_delivery_until_its_loop_can_run_again(
    database: tuple[AsyncEngine, PostgresPublicationStore],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    sweep: bool,
    blocked: bool,
) -> None:
    engine, store = database
    started, release = asyncio.Event(), asyncio.Event()
    delivered: list[int] = []

    async def deliver(parcel: Parcel) -> None:
        started.set()
        await release.wait()
        delivered.append(parcel.number)

    assert _runtime.event_bus is not None
    _runtime.event_bus.register(Parcel, deliver)
    outbox.configure(store, JsonEventSerializer(allowed_event_types=[Parcel]), start_loop=False)
    monkeypatch.setattr(outbox, "_shutdown_grace_seconds", 0.05)

    async def start() -> asyncio.Task[None]:
        if sweep:
            await outbox.persist(Parcel(1))
            outbox.start()
            task = outbox._retry_task
            assert task is not None
        else:
            async with outbox.transaction(async_sessionmaker(engine)):
                await outbox.persist(Parcel(1))
            [task] = store._inflight
        # Wait for database admission before measuring the stalled-loop shutdown.
        await asyncio.wait_for(started.wait(), timeout=30)
        return task

    owner = asyncio.new_event_loop()
    entered, resume = threading.Event(), threading.Event()

    def hold_loop() -> None:
        entered.set()
        resume.wait(10)
        owner.stop()

    thread = threading.Thread(target=owner.run_forever)
    try:
        delivery = await asyncio.to_thread(owner.run_until_complete, start())
        if blocked:
            owner.call_soon(hold_loop)
            thread.start()
            assert entered.wait(5)
        try:
            await asyncio.wait_for(_runtime.shutdown(), timeout=5)
            assert not delivery.done()
            assert "still pending" in caplog.text
            assert "were cancelled" not in caplog.text
        finally:
            if blocked:
                resume.set()
                thread.join(5)
            owner.call_soon(release.set)
            with pytest.raises(asyncio.CancelledError):
                await asyncio.to_thread(owner.run_until_complete, delivery)
    finally:
        owner.close()
    assert delivered == []
    [retry] = await store.claim_batch(
        owner="peer", batch_size=1, lease_seconds=60, older_than=timedelta(0)
    )
    assert (retry.attempt_count, retry.last_error) == (0, None)
