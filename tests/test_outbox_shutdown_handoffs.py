"""Cross-thread SQL commits and sweep deliveries share the shutdown deadline."""

from __future__ import annotations

import asyncio
import threading
from collections.abc import AsyncIterator, Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from unittest.mock import Mock

import pytest
from sqlalchemy import create_engine
from sqlalchemy import event as sa_event
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker, create_async_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import NullPool

from modulith import event, publish_sync
from modulith.adapters import postgres_outbox
from modulith.adapters.postgres_outbox import Base, PostgresPublicationStore
from modulith.builtin import outbox
from modulith.runtime import _runtime
from modulith.serializers import JsonEventSerializer


@event
@dataclass(frozen=True)
class Shipment:
    number: int


@pytest.fixture
async def database(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[tuple[AsyncEngine, PostgresPublicationStore]]:
    _runtime._reset_for_testing()
    postgres_outbox._reset_for_testing()
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'app.db'}", poolclass=NullPool)
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    store = PostgresPublicationStore(engine, dead_letter_after_attempts=1)
    _runtime.configure(package="shutdowntest", auto_discover=False)
    _runtime.ensure_bootstrapped()
    outbox.configure(store, JsonEventSerializer(allowed_event_types=[Shipment]), start_loop=False)
    monkeypatch.setattr(outbox, "_shutdown_grace_seconds", 0.05)
    try:
        yield engine, store
    finally:
        await outbox.shutdown()
        await store.dispose(timeout=0)
        await engine.dispose()
        _runtime._reset_for_testing()
        postgres_outbox._reset_for_testing()


async def _assert_reclaimable(store: PostgresPublicationStore, count: int) -> None:
    rows = await store.claim_batch(
        owner="peer", batch_size=5, lease_seconds=60, older_than=timedelta(0)
    )
    assert [(row.attempt_count, row.last_error) for row in rows] == [(0, None)] * count


@pytest.mark.parametrize("operation", ["shutdown", "dispose", "cancel_wait"])
async def test_queued_sync_commit_cannot_start_after_the_drain(
    database: tuple[AsyncEngine, PostgresPublicationStore],
    operation: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    engine, store = database
    calls: list[int] = []

    async def deliver(shipment: Shipment) -> None:
        calls.append(shipment.number)

    assert _runtime.event_bus is not None
    _runtime.event_bus.register(Shipment, deliver)
    # The initial database sweep must be idle before the test blocks its loop.
    swept = asyncio.Event()
    sweep = outbox._guarded_sweep

    async def initial_sweep(older_than: timedelta) -> bool:
        more = await sweep(older_than)
        swept.set()
        return more

    monkeypatch.setattr(outbox, "_guarded_sweep", initial_sweep)
    outbox.start()
    await asyncio.wait_for(swept.wait(), timeout=30)

    async def stop() -> None:
        if operation == "shutdown":
            await _runtime.shutdown()
        elif operation == "dispose":
            await store.dispose(timeout=0)
        else:
            waiting = asyncio.create_task(store.wait_for_dispatch())
            await asyncio.sleep(0)
            await asyncio.sleep(0)
            assert not waiting.done()
            waiting.cancel()
            with pytest.raises(asyncio.CancelledError):
                await waiting

    def commit_and_stop() -> None:
        sync = create_engine(engine.url.set(drivername="sqlite"))
        try:
            with outbox.transaction(sessionmaker(sync)):
                publish_sync(Shipment(1), timeout=2)
            assert not store._inflight
            asyncio.run(stop())
        finally:
            sync.dispose()

    # Block the retry loop until shutdown on the other thread has returned.
    with ThreadPoolExecutor(max_workers=1) as pool:
        pool.submit(commit_and_stop).result(timeout=5)
    await asyncio.sleep(0)
    await store.wait_for_dispatch()
    assert calls == []
    await _assert_reclaimable(store, 1)


@pytest.mark.parametrize("sweep", [False, True], ids=["commit", "sweep"])
async def test_shutdown_reports_a_stall_after_cancel_but_before_listener_cleanup(
    database: tuple[AsyncEngine, PostgresPublicationStore],
    caplog: pytest.LogCaptureFixture,
    sweep: bool,
) -> None:
    engine, store = database
    entered, blocked, resume, cleaned = (threading.Event() for _ in range(4))

    def hold_before_wakeup(future: asyncio.Future[None]) -> None:
        if future.cancelled():
            blocked.set()
            resume.wait(5)

    async def deliver(shipment: Shipment) -> None:
        future = asyncio.get_running_loop().create_future()
        future.add_done_callback(hold_before_wakeup)
        entered.set()
        try:
            await future
        finally:
            cleaned.set()

    async def start() -> asyncio.Task[None]:
        if sweep:
            await outbox.persist(Shipment(1))
            outbox.start()
            task = outbox._retry_task
            assert task is not None
        else:
            async with outbox.transaction(async_sessionmaker(engine)):
                await _runtime.publish(Shipment(1))
            [task] = store._inflight
        return task

    assert _runtime.event_bus is not None
    _runtime.event_bus.register(Shipment, deliver)
    owner = asyncio.new_event_loop()
    thread = threading.Thread(target=owner.run_forever)
    thread.start()
    try:
        delivery = asyncio.run_coroutine_threadsafe(start(), owner).result(5)
        assert entered.wait(5)
        stopping = asyncio.create_task(_runtime.shutdown())
        try:
            assert await asyncio.to_thread(blocked.wait, 5)
            done, _ = await asyncio.wait({stopping}, timeout=1)
            assert stopping in done
            assert delivery.cancelling() and not cleaned.is_set()
            assert "still pending" in caplog.text
        finally:
            resume.set()
            await asyncio.wait_for(stopping, timeout=5)
            async with asyncio.timeout(5):
                while not delivery.done():
                    await asyncio.sleep(0.01)
    finally:
        owner.call_soon_threadsafe(owner.stop)
        thread.join(5)
        owner.close()
    assert cleaned.is_set() and delivery.cancelled()
    await _assert_reclaimable(store, 1)


@pytest.mark.parametrize("closes", [True, False])
async def test_foreign_loop_closes_or_finishes_while_posting_the_cancellation_check(
    closes: bool, caplog: pytest.LogCaptureFixture
) -> None:
    owner = Mock(spec=asyncio.AbstractEventLoop)
    owner.is_running.return_value = True
    task = Mock(spec=asyncio.Task)
    task.get_loop.return_value = owner
    task.done.return_value = False

    def post(callback: Callable[[], None]) -> None:
        if closes:
            raise RuntimeError("Event loop is closed")
        callback()
        task.done.return_value = True

    owner.call_soon_threadsafe.side_effect = post
    await outbox._wait_for_cancellation(task, "foreign task")
    owner.call_soon_threadsafe.assert_called_once()
    assert ("foreign task is still pending" in caplog.text) == closes


async def test_interrupted_shutdown_retains_the_engine_until_retry_stops(
    database: tuple[AsyncEngine, PostgresPublicationStore], monkeypatch: pytest.MonkeyPatch
) -> None:
    engine, store = database
    outbox._owned_resources = (store, engine)
    entered = asyncio.Event()

    async def blocked_stop(deadline: float) -> None:
        entered.set()
        await asyncio.Event().wait()

    with monkeypatch.context() as patch:
        patch.setattr(outbox, "_stop_retry_loop", blocked_stop)
        stopping = asyncio.create_task(outbox.shutdown())
        await asyncio.wait_for(entered.wait(), timeout=5)
        stopping.cancel()
        with pytest.raises(asyncio.CancelledError):
            await stopping
    assert outbox._owned_resources == (store, engine)
    assert not store._disposed
    await outbox.shutdown()
    assert store._disposed


async def test_replacement_store_timeout_does_not_leak_the_original_engine(
    database: tuple[AsyncEngine, PostgresPublicationStore], monkeypatch: pytest.MonkeyPatch
) -> None:
    engine, replacement = database
    original_engine = create_async_engine(engine.url, poolclass=NullPool)
    original = PostgresPublicationStore(original_engine)
    disposed: list[object] = []
    sa_event.listen(original_engine.sync_engine, "engine_disposed", disposed.append)
    outbox._owned_resources = (original, original_engine)

    async def fail() -> None:
        raise TimeoutError("store deadline")

    with monkeypatch.context() as patch:
        patch.setattr(replacement, "wait_for_dispatch", fail)
        with pytest.raises(TimeoutError, match="store deadline"):
            await outbox.shutdown()
    assert disposed == [original_engine.sync_engine]
    assert original._disposed and not replacement._disposed


@pytest.mark.parametrize("runtime", [False, True], ids=["public", "runtime"])
@pytest.mark.parametrize("sweep", [False, True], ids=["commit", "commit_and_sweep"])
async def test_shutdown_drains_an_injected_store_within_the_sweep_deadline(
    database: tuple[AsyncEngine, PostgresPublicationStore], runtime: bool, sweep: bool
) -> None:
    engine, store = database
    entered = [asyncio.Event(), asyncio.Event()]
    commit_cancelled = asyncio.Event()
    sweep_cleaned = asyncio.Event()
    disposed: list[object] = []
    sa_event.listen(engine.sync_engine, "engine_disposed", disposed.append)

    async def deliver(shipment: Shipment) -> None:
        entered[shipment.number].set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            if shipment.number == 0:
                # A second grace period after the sweep would deadlock this cleanup.
                await commit_cancelled.wait()
                sweep_cleaned.set()
            else:
                commit_cancelled.set()
            raise

    assert _runtime.event_bus is not None
    _runtime.event_bus.register(Shipment, deliver)
    async with asyncio.timeout(5):
        if sweep:
            await outbox.persist(Shipment(0))
            outbox.start()
            await entered[0].wait()
        async with outbox.transaction(async_sessionmaker(engine)):
            await _runtime.publish(Shipment(1))
        await entered[1].wait()
    try:
        shutdown = _runtime.shutdown if runtime else outbox.shutdown
        await asyncio.wait_for(shutdown(), timeout=2)
        assert commit_cancelled.is_set()
    finally:
        commit_cancelled.set()
    assert sweep_cleaned.is_set() == sweep
    assert not store._inflight
    assert not disposed and not store._disposed
    await _assert_reclaimable(store, 2 if sweep else 1)
