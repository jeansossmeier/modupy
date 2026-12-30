"""Timeout and loop-lifetime regressions for synchronous publishing."""

import asyncio
import contextvars
import gc
import threading
import time
import weakref
from collections.abc import Callable, Iterator
from concurrent.futures import CancelledError
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from uuid import UUID

import anyio.to_thread
import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.orm import sessionmaker

from modulith import EventPublication, configure, event, listener, manifest, publish_sync
from modulith import sync as sync_module
from modulith.adapters import postgres_outbox
from modulith.adapters.postgres_outbox import Base, EventPublicationRow, PostgresPublicationStore
from modulith.builtin import outbox
from modulith.runtime import _runtime
from modulith.serializers import JsonEventSerializer
from modulith.sync import PublishSyncTimeout, _get_or_create_loop, _run_nested_dispatch


@event
@dataclass(frozen=True)
class Item:
    number: int


@dataclass
class _Store:
    """Report saves to the test and expose an empty retry backlog."""

    on_save: Callable[[EventPublication], None]

    async def save(self, publication: EventPublication) -> None:
        self.on_save(publication)

    async def find_incomplete(self, older_than: timedelta) -> list[EventPublication]:
        return []

    async def mark_complete(self, publication_id: UUID) -> None:
        pytest.fail("an uncommitted publication cannot be completed")

    async def archive(self, publication_id: UUID) -> None:
        pytest.fail("an uncommitted publication cannot be archived")

    async def delete(self, publication_id: UUID) -> None:
        pytest.fail("an uncommitted publication cannot be deleted")


@pytest.fixture(autouse=True)
def _reset() -> Iterator[None]:
    for module in (_runtime, manifest, outbox, postgres_outbox):
        module._reset_for_testing()
    configure(package="synctest", auto_discover=False, observability=False)
    yield
    for module in (_runtime, manifest, outbox, postgres_outbox):
        module._reset_for_testing()


@pytest.mark.parametrize("retry", [False, True])
def test_abandoned_publish_cannot_write_to_the_still_open_transaction(
    tmp_path: Path, retry: bool
) -> None:
    held = threading.Event()
    release = threading.Event()

    def hold_loop() -> None:
        held.set()
        assert release.wait(5)

    @listener
    async def index(evt: Item) -> None:
        pass

    path = tmp_path / "items.db"
    engine = create_engine(f"sqlite:///{path}")
    async_engine = create_async_engine(f"sqlite+aiosqlite:///{path}")
    Base.metadata.create_all(engine)
    outbox.configure(
        PostgresPublicationStore(async_engine),
        JsonEventSerializer(allowed_event_types=[Item]),
        start_loop=False,
    )
    _runtime.ensure_bootstrapped(Item)
    loop = _get_or_create_loop()
    try:
        with outbox.transaction(sessionmaker(engine)) as session:
            item = Item(42)
            loop.call_soon_threadsafe(hold_loop)
            assert held.wait(3)
            try:
                with pytest.raises(PublishSyncTimeout):
                    publish_sync(item, timeout=0.05)
                assert not session.new
            finally:
                release.set()
            if retry:
                publish_sync(item, timeout=3)
            # Cross the queue after the expired dispatch's first step.
            asyncio.run_coroutine_threadsafe(asyncio.sleep(0), loop).result(3)
            assert len(session.new) == int(retry)
        with engine.connect() as connection:
            assert len(connection.execute(select(EventPublicationRow.id)).all()) == int(retry)
    finally:
        release.set()
        engine.dispose()
        asyncio.run(async_engine.dispose())


def test_wait_for_loop_lock_is_bounded() -> None:
    _runtime.ensure_bootstrapped(Item)
    held = threading.Event()
    release = threading.Event()

    def hold_lock() -> None:
        with sync_module._loop_lock:
            held.set()
            release.wait(3)

    worker = threading.Thread(target=hold_lock)
    worker.start()
    try:
        assert held.wait(2)
        with pytest.raises(PublishSyncTimeout):
            publish_sync(Item(1), timeout=0.05)
        assert worker.is_alive()
    finally:
        release.set()
        worker.join(3)


def test_cold_loop_startup_shares_the_callers_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    loop = _get_or_create_loop()
    daemon = asyncio.run_coroutine_threadsafe(_thread(), loop).result(3)
    loop.call_soon_threadsafe(loop.stop)
    daemon.join(3)
    assert loop.is_closed()
    release = threading.Event()
    new_loop = asyncio.new_event_loop
    seen: list[int] = []

    def held_startup() -> asyncio.AbstractEventLoop:
        assert release.wait(3)
        return new_loop()

    @listener
    async def index(evt: Item) -> None:
        seen.append(evt.number)

    monkeypatch.setattr(asyncio, "new_event_loop", held_startup)
    try:
        with pytest.raises(PublishSyncTimeout):
            publish_sync(Item(1), timeout=0.1)
    finally:
        release.set()
    publish_sync(Item(2), timeout=3)
    assert seen == [2]


async def _thread() -> threading.Thread:
    return threading.current_thread()


@pytest.mark.parametrize("bounded", [False, True])
async def test_server_handoff_reports_startup_errors_on_the_calling_thread(
    monkeypatch: pytest.MonkeyPatch, bounded: bool
) -> None:
    owner = asyncio.get_running_loop()
    attempts = []

    def fail() -> None:
        attempts.append(asyncio.get_running_loop())
        raise ValueError("cannot start retry")

    monkeypatch.setattr(outbox, "_ensure_retry_loop_for_publish", fail)
    deadline = time.monotonic() + 30 if bounded else None
    with pytest.raises(ValueError, match="cannot start retry"):
        await anyio.to_thread.run_sync(outbox._start_on_the_servers_loop, deadline)
    assert attempts == [owner]


def test_unbounded_handoff_outside_an_anyio_worker_leaves_startup_to_publish() -> None:
    outbox._start_on_the_servers_loop()
    assert outbox._retry_task is None


async def test_unbounded_handoff_starts_retry_on_the_server_loop() -> None:
    def request() -> None:
        outbox.configure(_Store(lambda _: None), JsonEventSerializer())
        _runtime.ensure_bootstrapped(Item)
        assert outbox._retry_task is None
        outbox._start_on_the_servers_loop()

    try:
        await anyio.to_thread.run_sync(request)
        assert outbox._retry_task is not None
        assert outbox._retry_task.get_loop() is asyncio.get_running_loop()
    finally:
        await outbox.shutdown()


async def test_server_handoff_times_out_without_starting_retry_or_persisting() -> None:
    owner = asyncio.get_running_loop()
    ready = asyncio.Event()
    go = threading.Event()
    returned = threading.Event()
    writes: list[EventPublication] = []

    @listener
    async def index(evt: Item) -> None:
        pass

    def request() -> None:
        outbox.configure(_Store(writes.append), JsonEventSerializer())
        _runtime.ensure_bootstrapped(Item)
        token = outbox.bind_session(object())
        try:
            owner.call_soon_threadsafe(ready.set)
            assert go.wait(3)
            with pytest.raises(PublishSyncTimeout):
                publish_sync(Item(1), timeout=0.05)
        finally:
            returned.set()
            outbox.unbind_session(token)

    worker = asyncio.create_task(anyio.to_thread.run_sync(request))
    try:
        await asyncio.wait_for(ready.wait(), 5)
        go.set()
        # Deliberately prevent the server from servicing the callback.
        before_release = returned.wait(2)
        await asyncio.wait_for(worker, 3)
        await asyncio.sleep(0)
        assert before_release
        assert outbox._retry_task is None
        assert writes == []
    finally:
        go.set()
        await outbox.shutdown()


def test_managed_raw_offloads_keep_the_transaction_at_both_depths() -> None:
    request = contextvars.ContextVar[int]("request")
    saved: list[int] = []

    @listener
    async def handle(evt: Item) -> None:
        if evt.number == 0:
            await asyncio.to_thread(publish_sync, Item(2), timeout=3)
            return
        assert evt.number in (1, 2), "the bound transaction must defer delivery"
        request.set(evt.number)
        token = outbox.bind_session(object())
        try:
            await asyncio.get_running_loop().run_in_executor(None, publish_sync, Item(3))
        finally:
            outbox.unbind_session(token)

    store = _Store(lambda _: saved.append(request.get()))
    outbox.configure(store, JsonEventSerializer(), start_loop=False)
    publish_sync(Item(1), timeout=5)
    publish_sync(Item(0), timeout=5)
    assert saved == [1, 2]


def test_completed_background_task_releases_request_while_retry_is_running() -> None:
    request = contextvars.ContextVar[Item]("request")
    refs: list[weakref.ReferenceType[Item]] = []
    tasks: set[asyncio.Task[None]] = set()
    finish = asyncio.Event()
    finished = threading.Event()

    async def short_task() -> None:
        assert request.get().number == 42
        await finish.wait()
        finished.set()

    def on_save(publication: EventPublication) -> None:
        task = asyncio.create_task(short_task())
        tasks.add(task)
        task.add_done_callback(tasks.discard)

    @listener
    def index(evt: Item) -> None:
        assert evt.number == 1
        token = request.set(Item(42))
        refs.append(weakref.ref(request.get()))
        session = outbox.bind_session(object())
        try:
            publish_sync(Item(2), timeout=3)
        finally:
            outbox.unbind_session(session)
            request.reset(token)

    outbox.configure(_Store(on_save), JsonEventSerializer())
    try:
        publish_sync(Item(1), timeout=5)
        retry = outbox._retry_task
        assert retry is not None
        loop = retry.get_loop()
        daemon = asyncio.run_coroutine_threadsafe(_thread(), loop).result(3)
        loop.call_soon_threadsafe(finish.set)
        assert finished.wait(3)
        asyncio.run_coroutine_threadsafe(asyncio.sleep(0), loop).result(3)
        gc.collect()
        assert not retry.done()
        assert refs[0]() is None
    finally:
        asyncio.run(asyncio.wait_for(outbox.shutdown(), 3))
    daemon.join(3)
    assert not daemon.is_alive()


@pytest.mark.parametrize("error", [SystemExit, KeyboardInterrupt])
def test_background_exit_does_not_settle_the_nested_dispatch(error: type[BaseException]) -> None:
    observed: list[type[BaseException]] = []

    async def leave() -> None:
        raise error

    async def dispatch() -> None:
        task = asyncio.create_task(leave())
        await asyncio.sleep(0)
        exc = task.exception()
        assert exc is not None
        observed.append(type(exc))
        raise LookupError("own failure")

    with pytest.raises(LookupError, match="own failure"):
        _run_nested_dispatch(dispatch(), Item(1), timeout=3)
    assert observed == [error]


def test_explicit_stop_unblocks_pending_publish_and_allows_restart() -> None:
    loops: list[asyncio.AbstractEventLoop] = []
    cancelled = threading.Event()

    @listener
    async def index(evt: Item) -> None:
        loop = asyncio.get_running_loop()
        loops.append(loop)
        if evt.number == 1:
            loop.call_soon(loop.stop)
            try:
                await asyncio.Event().wait()
            finally:
                cancelled.set()

    with pytest.raises(CancelledError):
        publish_sync(Item(1), timeout=3)
    assert cancelled.wait(3)
    publish_sync(Item(2), timeout=3)
    assert len(loops) == 2
    assert loops[0] is not loops[1]
