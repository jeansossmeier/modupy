"""Regression tests for outbox sweep and dispatch failures that stalled delivery.

Each test's docstring states the contract it pins. They run the real outbox
against ``PostgresPublicationStore`` on a file-backed aiosqlite database (see
tests/test_postgres_outbox_adapter.py's ``engine`` fixture for why NullPool).
"""

from __future__ import annotations

import asyncio
import logging
import os
import random
import sqlite3
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
from alembic import command
from alembic.config import Config
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import StatusCode
from sqlalchemy import (
    column,
    create_engine,
    func,
    insert,
    literal_column,
    select,
    table,
    text,
    update,
)
from sqlalchemy import event as sa_event
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.pool import NullPool

from modulith import EventPublication, event, hookimpl
from modulith.adapters import postgres_outbox
from modulith.adapters.postgres_outbox import (
    Base,
    EventPublicationArchiveRow,
    EventPublicationRow,
    PostgresPublicationStore,
)
from modulith.builtin import observability, outbox
from modulith.runtime import _runtime
from modulith.serializers import JsonEventSerializer
from tests.test_postgres_outbox_adapter import _mysql_engine


@event
@dataclass(frozen=True)
class FixEvent:
    value: int


received: list[int] = []


async def record(event: FixEvent) -> None:
    received.append(event.value)


async def cancels_on_666(event: FixEvent) -> None:
    """Raise CancelledError the way a listener awaiting a task another
    component cancelled does, while nothing cancels the delivering task."""
    if event.value == 666:
        future = asyncio.get_running_loop().create_future()
        future.cancel()
        await future
    received.append(event.value)


@pytest.fixture
async def engine(tmp_path: Path) -> Any:
    eng = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'fixes.db'}", poolclass=NullPool)
    async with eng.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    yield eng
    await eng.dispose()


@pytest.fixture(autouse=True)
def _reset() -> Any:
    received.clear()
    _runtime._reset_for_testing()
    outbox._reset_for_testing()
    postgres_outbox._reset_for_testing()
    yield
    _runtime._reset_for_testing()
    outbox._reset_for_testing()
    postgres_outbox._reset_for_testing()


def _bootstrap_with_listener(*handlers: Any) -> None:
    _runtime.configure(package="fixestest", auto_discover=False)
    _runtime.ensure_bootstrapped()
    assert _runtime.event_bus is not None
    for handler in handlers:
        _runtime.event_bus.register(FixEvent, handler)


def _pub(value: int, handler: Any = record, **overrides: Any) -> EventPublication:
    defaults: dict[str, Any] = dict(
        id=uuid4(),
        payload=JsonEventSerializer().serialize(FixEvent(value=value)),
        event_type=f"{FixEvent.__module__}.{FixEvent.__qualname__}",
        listener=outbox._listener_id(handler),
        published_at=datetime.now(UTC),
    )
    defaults.update(overrides)
    return EventPublication(**defaults)


async def _wait_for(predicate: Any, timeout: float = 5.0) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while not await predicate():
        assert asyncio.get_running_loop().time() < deadline, "condition never held"
        await asyncio.sleep(0.02)


# ---------------------------------------------------------------------------
# A listener that raises CancelledError
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("strategy", ["none", "lease"])
async def test_a_listener_raising_cancelled_error_fails_without_ending_the_sweep(
    engine: Any, strategy: str
) -> None:
    """A listener can raise CancelledError while nothing cancels the sweep (it
    awaited a task cancelled elsewhere). That delivery fails like any listener
    error, charged at once, and the sweep goes on to deliver the rows behind it."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), claim_strategy=strategy, start_loop=False)
    _bootstrap_with_listener(cancels_on_666)
    poison = _pub(666, cancels_on_666, published_at=datetime.now(UTC) - timedelta(minutes=5))
    await store.save(poison)
    healthy = _pub(1, cancels_on_666)
    await store.save(healthy)

    await outbox._sweep(timedelta(0))

    assert received == [1]
    row = await store.find_by_id(poison.id)
    assert row is not None
    assert (row.attempt_count, row.last_error) == (1, "CancelledError")


async def test_the_retry_loop_outlives_a_listener_raising_cancelled_error(engine: Any) -> None:
    """The retry loop keeps running after a listener raises CancelledError, and
    under claim_strategy none the row is charged until it dead-letters."""
    store = PostgresPublicationStore(engine=engine)
    _bootstrap_with_listener(cancels_on_666)
    poison = _pub(666, cancels_on_666, published_at=datetime.now(UTC) - timedelta(minutes=5))
    await store.save(poison)
    healthy = _pub(1, cancels_on_666)
    await store.save(healthy)

    outbox.configure(
        store,
        JsonEventSerializer(),
        claim_strategy="none",
        dead_letter_after_attempts=2,
        retry_interval_seconds=0.02,
        retry_stale_seconds=0.0,
        max_retry_backoff_seconds=0.05,
    )
    task = outbox._retry_task
    assert task is not None

    async def dead_lettered() -> bool:
        row = await store.find_by_id(poison.id)
        return row is not None and row.attempt_count >= 2

    await _wait_for(dead_lettered)
    assert received == [1]
    assert not task.done()
    assert outbox._retry_task is task


async def test_a_sweep_survives_a_cancelled_error_nothing_aimed_at_it(
    engine: Any, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A store call can raise CancelledError without the sweep's task being
    cancelled (a driver awaiting a future cancelled elsewhere). The guarded
    sweep contains it like any sweep error so the retry loop survives."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), claim_strategy="none", start_loop=False)
    _bootstrap_with_listener(record)

    async def raises_cancelled(older_than: timedelta) -> list[EventPublication]:
        raise asyncio.CancelledError

    monkeypatch.setattr(store, "find_incomplete", raises_cancelled)

    with caplog.at_level(logging.WARNING, logger="modulith.outbox"):
        await outbox._guarded_sweep(timedelta(0))

    assert "outbox sweep failed" in caplog.text


async def test_a_cancelled_sweep_still_stops(engine: Any) -> None:
    """Cancelling the sweeping task itself, as a stop does, still propagates."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), claim_strategy="none", start_loop=False)
    entered = asyncio.Event()

    async def hangs(event: FixEvent) -> None:
        entered.set()
        await asyncio.Event().wait()

    _bootstrap_with_listener(hangs)
    pub = _pub(1, hangs)
    await store.save(pub)

    sweep = asyncio.create_task(outbox._guarded_sweep(timedelta(0)))
    await entered.wait()
    sweep.cancel()
    with pytest.raises(asyncio.CancelledError):
        await sweep
    row = await store.find_by_id(pub.id)
    assert row is not None and row.attempt_count == 0


# ---------------------------------------------------------------------------
# The dispatch span ends on every exit
# ---------------------------------------------------------------------------


class _LifecyclePlugin:
    def __init__(self) -> None:
        self.calls: list[tuple[str, BaseException | None]] = []

    @hookimpl
    def modulith_on_listener_dispatch(
        self, event: Any, listener_name: str, publication: Any
    ) -> None:
        self.calls.append(("dispatch", None))

    @hookimpl
    def modulith_on_listener_error(
        self, event: Any, listener_name: str, publication: Any, exception: BaseException
    ) -> None:
        self.calls.append(("error", exception))

    @hookimpl
    def modulith_on_listener_complete(
        self, event: Any, listener_name: str, publication: Any, exception: BaseException | None
    ) -> None:
        self.calls.append(("complete", exception))


@pytest.fixture
def span_exporter(monkeypatch: pytest.MonkeyPatch) -> InMemorySpanExporter:
    provider = TracerProvider()
    exporter = InMemorySpanExporter()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    monkeypatch.setattr(observability, "_tracer", provider.get_tracer("test"))
    monkeypatch.setattr(observability, "_OTEL_AVAILABLE", True)
    return exporter


def _dispatch_spans(exporter: InMemorySpanExporter) -> list[Any]:
    return [s for s in exporter.get_finished_spans() if s.name == "modulith.event.dispatch"]


async def test_the_dispatch_span_ends_when_recording_the_listener_failure_fails(
    engine: Any, monkeypatch: pytest.MonkeyPatch, span_exporter: InMemorySpanExporter
) -> None:
    """A listener fails while the store is down, so recording the failure
    raises too. The error and complete hooks still fire, so the dispatch span
    ends and the next span is not parented to it."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), claim_strategy="none", start_loop=False)
    plugin = _LifecyclePlugin()
    _runtime._extra_plugins.append(plugin)
    listener_error = ValueError("listener failed")

    async def fails(event: FixEvent) -> None:
        raise listener_error

    _bootstrap_with_listener(fails)
    pub = _pub(1, fails)
    await store.save(pub)

    async def store_down(publication: EventPublication) -> bool:
        raise ConnectionError("database is down")

    monkeypatch.setattr(store, "record_attempt", store_down)

    with pytest.raises(ConnectionError):
        await outbox._dispatch_publication(pub)

    assert plugin.calls == [
        ("dispatch", None),
        ("error", listener_error),
        ("complete", listener_error),
    ]
    [span] = _dispatch_spans(span_exporter)
    assert span.status.status_code is StatusCode.ERROR
    assert not trace.get_current_span().get_span_context().is_valid


async def test_the_dispatch_span_ends_when_a_stop_cancels_the_listener(
    engine: Any, span_exporter: InMemorySpanExporter
) -> None:
    """A stop cancelling the listener mid-delivery still fires the complete
    hook, so the dispatch span ends and its context is detached; it is not a
    listener error, so the error hook stays silent."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), claim_strategy="none", start_loop=False)
    plugin = _LifecyclePlugin()
    _runtime._extra_plugins.append(plugin)
    entered = asyncio.Event()

    async def hangs(event: FixEvent) -> None:
        entered.set()
        await asyncio.Event().wait()

    _bootstrap_with_listener(hangs)
    pub = _pub(1, hangs)
    await store.save(pub)
    current_after: list[bool] = []

    async def deliver() -> None:
        try:
            await outbox._dispatch_publication(pub)
        finally:
            current_after.append(trace.get_current_span().get_span_context().is_valid)

    task = asyncio.create_task(deliver())
    await entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert [name for name, _ in plugin.calls] == ["dispatch", "complete"]
    assert isinstance(plugin.calls[1][1], asyncio.CancelledError)
    assert len(_dispatch_spans(span_exporter)) == 1
    assert current_after == [False]


async def test_the_complete_hook_fires_when_recording_a_failed_completion_fails(
    engine: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The listener succeeded but the completion write failed, and so did
    recording that. The complete hook still fires, reporting the listener's
    own success."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), claim_strategy="none", start_loop=False)
    plugin = _LifecyclePlugin()
    _runtime._extra_plugins.append(plugin)
    _bootstrap_with_listener(record)
    pub = _pub(1)
    await store.save(pub)

    async def store_down(*args: Any) -> None:
        raise ConnectionError("database is down")

    monkeypatch.setattr(store, "mark_complete", store_down)
    monkeypatch.setattr(store, "record_attempt", store_down)

    with pytest.raises(ConnectionError):
        await outbox._dispatch_publication(pub)

    assert plugin.calls == [("dispatch", None), ("complete", None)]


# ---------------------------------------------------------------------------
# A losing sweeper never brings back a row a peer completed and removed
# ---------------------------------------------------------------------------


async def _count(engine: Any, table: Any) -> int:
    async with engine.connect() as conn:
        return int((await conn.execute(select(func.count()).select_from(table))).scalar_one())


@pytest.mark.parametrize("mode", ["delete", "archive"])
async def test_a_failed_duplicate_delivery_does_not_bring_back_a_removed_row(
    engine: Any, mode: str
) -> None:
    """Under claim_strategy none two sweepers can read the same row. One
    delivers it and the delete or archive completion removes it; the other's
    duplicate delivery then fails (an idempotent listener refusing the
    repeat). Recording that failure must not insert the row again, or later
    sweeps redeliver it until it dead-letters."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(
        store, JsonEventSerializer(), completion_mode=mode, claim_strategy="none", start_loop=False
    )
    calls: list[int] = []

    async def refuses_repeats(event: FixEvent) -> None:
        calls.append(event.value)
        if len(calls) > 1:
            raise RuntimeError("already processed")

    _bootstrap_with_listener(refuses_repeats)
    await store.save(_pub(1, refuses_repeats))
    [snapshot_a] = await store.find_incomplete(timedelta(0))
    [snapshot_b] = await store.find_incomplete(timedelta(0))

    await outbox._dispatch_publication(snapshot_a)
    await outbox._dispatch_publication(snapshot_b)
    for _ in range(3):
        await outbox._sweep(timedelta(0))

    assert len(calls) == 2
    assert await _count(engine, EventPublicationRow) == 0
    assert await _count(engine, EventPublicationArchiveRow) == (1 if mode == "archive" else 0)


async def test_archiving_an_id_already_archived_keeps_the_first_record(engine: Any) -> None:
    """A row brought back after it was archived (by an older release, or by
    hand) must still complete: archiving it again removes it and keeps the
    archive record already there instead of failing on its primary key."""
    store = PostgresPublicationStore(engine=engine)
    pub = _pub(1)
    await store.save(pub)
    await store.archive(pub.id)
    await store.save(pub)

    await store.archive(pub.id)

    assert await _count(engine, EventPublicationRow) == 0
    assert await _count(engine, EventPublicationArchiveRow) == 1


async def test_a_claimed_archive_of_an_id_already_archived_completes(engine: Any) -> None:
    """The fenced archive completion (lease mode) is idempotent the same way."""
    store = PostgresPublicationStore(engine=engine)
    pub = _pub(1)
    await store.save(pub)
    await store.archive(pub.id)
    await store.save(pub)
    [claimed] = await store.claim_batch(
        owner="me", batch_size=10, lease_seconds=60, older_than=timedelta(0)
    )
    assert claimed.claim_token is not None

    assert await store.complete_claim(pub.id, claimed.claim_token, "archive") is True

    assert await _count(engine, EventPublicationRow) == 0
    assert await _count(engine, EventPublicationArchiveRow) == 1


class _StoreWithoutRecordAttempt(PostgresPublicationStore):
    record_attempt = None  # type: ignore[assignment]


class _CoreOnlyStore:
    """The five required PublicationStore methods and nothing else."""

    async def save(self, publication: EventPublication) -> None: ...

    async def mark_complete(self, publication_id: Any) -> None: ...

    async def find_incomplete(self, older_than: timedelta) -> list[EventPublication]:
        return []

    async def archive(self, publication_id: Any) -> None: ...

    async def delete(self, publication_id: Any) -> None: ...


@pytest.mark.parametrize(
    ("store_class", "mode", "strategy", "warns"),
    [
        (_StoreWithoutRecordAttempt, "delete", "none", True),
        (_StoreWithoutRecordAttempt, "archive", "none", True),
        (_CoreOnlyStore, "archive", "lease", True),
        (_StoreWithoutRecordAttempt, "update", "none", False),
        (_StoreWithoutRecordAttempt, "archive", "lease", False),
        (PostgresPublicationStore, "archive", "none", False),
    ],
)
def test_configure_warns_when_a_failed_duplicate_can_bring_back_a_removed_row(
    engine: Any,
    caplog: pytest.LogCaptureFixture,
    store_class: Any,
    mode: str,
    strategy: str,
    warns: bool,
) -> None:
    """A store without record_attempt records failures with save, which
    re-inserts a row a peer removed. That needs two unfenced deliveries of
    one row and a completion mode that removes it, so only then is it said."""
    store = store_class() if store_class is _CoreOnlyStore else store_class(engine=engine)

    with caplog.at_level(logging.WARNING, logger="modulith.outbox"):
        outbox.configure(
            store,
            JsonEventSerializer(),
            completion_mode=mode,
            claim_strategy=strategy,
            start_loop=False,
        )

    assert ("has no record_attempt" in caplog.text) is warns


# ---------------------------------------------------------------------------
# A sibling worker's backlog never fills this worker's sweep
# ---------------------------------------------------------------------------


async def sibling_listener(event: FixEvent) -> None:
    raise AssertionError("runs only in the sibling module's worker")


def _stub_advisory_lock(store: PostgresPublicationStore) -> None:
    """SQLite has no pg_try_advisory_lock: grant every lock, keeping the real
    find_incomplete and the real advisory sweep."""

    async def try_lock(publication_id: Any) -> object:
        return object()

    async def unlock(handle: Any, publication_id: Any) -> None:
        return None

    store.supports_advisory_lock = True
    store.try_lock_publication = try_lock  # type: ignore[method-assign]
    store.unlock_publication = unlock  # type: ignore[method-assign]
    store.check_advisory_lock_config = lambda: None  # type: ignore[method-assign]


@pytest.mark.parametrize("strategy", ["none", "advisory_lock"])
async def test_a_sibling_workers_backlog_does_not_starve_this_workers_rows(
    engine: Any, strategy: str
) -> None:
    """In a process-per-module worker, 100 older rows only a sibling module's
    worker delivers (its worker is down) must not fill this worker's sweep, or
    its own rows are never retried. The lease sweep already narrows its claim
    to the listeners this worker hosts; the find_incomplete sweeps must too."""
    store = PostgresPublicationStore(engine=engine)
    if strategy == "advisory_lock":
        _stub_advisory_lock(store)
    outbox.configure(store, JsonEventSerializer(), claim_strategy=strategy, start_loop=False)
    _bootstrap_with_listener(record, sibling_listener)
    _runtime._listener_owners[sibling_listener] = "fixestest.billing"
    _runtime.host_module("fixestest.orders")
    old = datetime.now(UTC) - timedelta(hours=1)
    for i in range(100):
        await store.save(_pub(1000 + i, sibling_listener, published_at=old + timedelta(seconds=i)))
    await store.save(_pub(7))

    await outbox._sweep(timedelta(0))

    assert received == [7]


async def test_find_incomplete_narrows_to_the_given_listeners_and_broker_routes(
    engine: Any,
) -> None:
    """``listeners`` keeps the rows of those listeners and broker-route rows,
    which any worker may send, like ``claim_batch``'s filter."""
    store = PostgresPublicationStore(engine=engine)
    own, sibling = _pub(1), _pub(2, sibling_listener)
    route = _pub(3, listener=outbox._BROKER_ROUTE_LISTENER_PREFIX + "memory://x")
    for pub in (own, sibling, route):
        await store.save(pub)

    found = await store.find_incomplete(timedelta(0), listeners={outbox._listener_id(record)})

    assert {p.id for p in found} == {own.id, route.id}
    assert len(await store.find_incomplete(timedelta(0))) == 3


# ---------------------------------------------------------------------------
# Rows whose listener no module registers are counted
# ---------------------------------------------------------------------------


async def test_only_a_process_that_imported_every_module_counts_unknown_listeners(
    engine: Any,
) -> None:
    """A process that skipped discovery registers only some listeners, so it
    cannot tell an unknown listener from one it never imported."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), start_loop=False)
    _bootstrap_with_listener(record)  # auto_discover=False
    await store.save(_pub(1, listener="fixestest.orders.gone"))

    assert await outbox.unknown_listeners() is None
    assert await store.count_unknown_listeners({outbox._listener_id(record)}) == {
        "fixestest.orders.gone": 1
    }


# ---------------------------------------------------------------------------
# A row the store cannot fully read or write never blocks the sweep
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("stored", ["{not json", "[1, 2]"])
@pytest.mark.parametrize("strategy", ["lease", "none"])
async def test_a_row_with_an_unreadable_trace_context_does_not_block_the_sweep(
    engine: Any, strategy: str, stored: str
) -> None:
    """A stored trace context that is not JSON (written by another tool, or
    corrupted) is dropped like a broker message's unreadable headers. It used
    to raise inside the sweep's read, so no row was ever delivered again."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), claim_strategy=strategy, start_loop=False)
    _bootstrap_with_listener(record)
    bad = _pub(666, published_at=datetime.now(UTC) - timedelta(minutes=5))
    await store.save(bad)
    await store.save(_pub(1))
    async with engine.begin() as conn:
        await conn.execute(
            update(EventPublicationRow)
            .where(EventPublicationRow.id == bad.id)
            .values(trace_context=stored)
        )

    await outbox._sweep(timedelta(0))

    assert sorted(received) == [1, 666]
    row = await store.find_by_id(bad.id)
    assert row is not None and row.trace_context is None


@pytest.mark.parametrize("spells_the_listener", [False, True])
@pytest.mark.parametrize("strategy", ["lease", "none"])
async def test_a_listener_stored_as_bytes_does_not_block_the_sweep(
    engine: Any, strategy: str, spells_the_listener: bool
) -> None:
    """On SQLite another writer can store the listener as a BLOB. It read back
    as bytes and raised inside the sweep, so no row was delivered again. The
    bytes are decoded, undecodable ones escaped: a row naming no listener then
    fails and is charged like any other, and one naming a listener is
    delivered."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), claim_strategy=strategy, start_loop=False)
    _bootstrap_with_listener(record)
    bad = _pub(666, published_at=datetime.now(UTC) - timedelta(minutes=5))
    await store.save(bad)
    await store.save(_pub(1))
    stored = outbox._listener_id(record).encode() if spells_the_listener else b"\x80\xff"
    async with engine.begin() as conn:
        await conn.execute(
            text("UPDATE event_publications SET listener = :listener WHERE id = :id"),
            {"listener": stored, "id": bad.id.hex},
        )

    await outbox._sweep(timedelta(0))

    if spells_the_listener:
        assert sorted(received) == [1, 666]
        return
    assert received == [1]
    row = await store.find_by_id(bad.id)
    assert row is not None
    assert (row.listener, row.attempt_count) == (r"\x80\xff", 1)
    assert row.last_error is not None and "no registered listener" in row.last_error
    assert await store.count_unknown_listeners({outbox._listener_id(record)}) == {r"\x80\xff": 1}


async def _store_raw(engine: Any, assignment: str, *ids: Any) -> None:
    """Write ``assignment`` (SQL) to the rows ``ids``, as another writer can."""
    schema = (engine.get_execution_options().get("schema_translate_map") or {}).get(None)
    table = f'"{schema}".event_publications' if schema else "event_publications"
    native = engine.dialect.name == "postgresql"
    async with engine.begin() as conn:
        if engine.dialect.name == "mysql":
            await conn.execute(text("SET SESSION sql_mode = ''"))
        for publication_id in ids:
            result = await conn.execute(
                text(f"UPDATE {table} SET {assignment} WHERE id = :id"),
                {"id": publication_id if native else publication_id.hex},
            )
            assert result.rowcount == 1


async def _assert_a_row_with_unreadable_retry_state_does_not_block_the_sweep(
    engine: Any, strategy: str, completion_mode: str, assignment: str
) -> None:
    """Another writer stored a retry timestamp that is not one, or a count
    that is not a number. It raised inside the sweep's read, so no row was
    delivered again. The value reads as unset instead: the row is delivered
    like any other and completes on its first delivery."""
    store = PostgresPublicationStore(engine=engine)
    if strategy == "advisory_lock" and engine.dialect.name != "postgresql":
        _stub_advisory_lock(store)
    outbox.configure(
        store,
        JsonEventSerializer(),
        claim_strategy=strategy,
        completion_mode=completion_mode,
        start_loop=False,
    )
    _bootstrap_with_listener(record)
    # Older than the longest backoff, so the store finds the row whatever
    # its stored count compares as.
    old = datetime.now(UTC) - timedelta(minutes=9)
    bad = _pub(666, published_at=old, attempt_count=1, last_attempt_at=old)
    await store.save(bad)
    await store.save(_pub(1))
    await _store_raw(engine, assignment, bad.id)

    await outbox._sweep(timedelta(0))

    assert sorted(received) == [1, 666]
    assert await store.count_open() == 0
    assert await store.count_archived() == (2 if completion_mode == "archive" else 0)


@pytest.mark.parametrize(
    "assignment",
    [
        "last_attempt_at = '1999 garbage'",
        "last_attempt_at = 1999",
        "attempt_count = 'abc'",
    ],
)
@pytest.mark.parametrize("completion_mode", ["update", "archive"])
@pytest.mark.parametrize("strategy", ["none", "advisory_lock", "lease"])
async def test_a_row_with_unreadable_retry_state_does_not_block_the_sweep(
    engine: Any, strategy: str, completion_mode: str, assignment: str
) -> None:
    await _assert_a_row_with_unreadable_retry_state_does_not_block_the_sweep(
        engine, strategy, completion_mode, assignment
    )


@pytest.mark.integration
@pytest.mark.parametrize("completion_mode", ["update", "archive"])
@pytest.mark.parametrize("strategy", ["none", "lease"])
async def test_a_mysql_zero_date_retry_timestamp_does_not_block_the_sweep(
    mysql_url: str, strategy: str, completion_mode: str
) -> None:
    """MySQL keeps a zero date written under a relaxed ``sql_mode``, and the
    driver hands it back as text."""
    async with _mysql_engine(mysql_url) as mysql_engine:
        await _assert_a_row_with_unreadable_retry_state_does_not_block_the_sweep(
            mysql_engine, strategy, completion_mode, "last_attempt_at = '0000-00-00 00:00:00'"
        )


@pytest.mark.integration
@pytest.mark.parametrize(
    "assignment",
    [
        "last_attempt_at = '4713-01-01 BC'",
        "last_attempt_at = '0001-01-01 00:00:00+05'",
        "published_at = '0044-03-15 BC', last_attempt_at = NULL",
    ],
)
@pytest.mark.parametrize("completion_mode", ["update", "archive"])
@pytest.mark.parametrize("strategy", ["none", "advisory_lock", "lease"])
async def test_a_postgres_timestamp_before_year_1_does_not_block_the_sweep(
    pg_engine: Any, strategy: str, completion_mode: str, assignment: str
) -> None:
    """The driver raised decoding a timestamp before year 1 in UTC inside the fetch."""
    await _assert_a_row_with_unreadable_retry_state_does_not_block_the_sweep(
        pg_engine, strategy, completion_mode, assignment
    )


@pytest.fixture(params=["asyncpg", "psycopg"])
async def pg_driver_engine(request: pytest.FixtureRequest, pg_engine: Any) -> Any:
    """``pg_engine``'s database and schema, through each Postgres driver."""
    url = pg_engine.url.set(drivername=f"postgresql+{request.param}")
    engine = create_async_engine(url).execution_options(**pg_engine.get_execution_options())
    yield engine
    await engine.dispose()


@pytest.mark.integration
@pytest.mark.parametrize(
    "stored",
    [
        "'4713-01-01 BC'",
        "'0001-01-01 00:00:00+05'",
        "'-infinity'",
        "'infinity'",
        "'10000-01-01 00:00:00+00'",
        "'9999-12-31 12:00:00+00'",
    ],
)
async def test_a_postgres_timestamp_a_datetime_cannot_hold_reads_as_unset(
    pg_driver_engine: Any, stored: str
) -> None:
    """Each driver raised decoding a timestamp outside the datetime range
    (asyncpg read ``infinity`` as ``datetime.max``, which then overflowed
    the next retry time), failing every read of the row. The store reads
    it as unset on every read path."""
    store = PostgresPublicationStore(engine=pg_driver_engine)
    outbox.configure(store, JsonEventSerializer(), start_loop=False)
    _bootstrap_with_listener(record)
    old = datetime.now(UTC) - timedelta(minutes=9)
    failing, dead, done = (
        _pub(n, published_at=old, attempt_count=1, last_attempt_at=old, last_error="x")
        for n in (1, 2, 3)
    )
    for publication in (failing, dead, done):
        await store.save(publication)
    await _store_raw(pg_driver_engine, "is_dead_lettered = true", dead.id)
    await _store_raw(
        pg_driver_engine,
        f"published_at = {stored}, last_attempt_at = {stored}, claim_until = {stored}",
        failing.id,
        dead.id,
    )
    await _store_raw(pg_driver_engine, f"completed_at = {stored}", done.id)

    found = await store.find_incomplete(timedelta(0))
    listed = await outbox.list_failing()
    dead_listed = await outbox.list_dead_lettered()
    stored_done = await store.find_by_id(done.id)
    await store.purge_completed(timedelta(0))

    assert [p.id for p in listed] == [failing.id]
    assert [p.id for p in dead_listed] == [dead.id]
    for publication in (*found, *listed, *dead_listed):
        assert (publication.published_at, publication.last_attempt_at) == (None, None)
        assert outbox.next_retry_at(publication) is None
    assert stored_done is not None and stored_done.completed_at is None
    assert (await store.count_open(), await store.count_dead_lettered()) == (1, 1)


async def _assert_a_row_the_sql_filters_misread_is_due(
    engine: Any, strategy: str, completion_mode: str, assignment: str, due: bool
) -> None:
    """Another writer stored a retry state the store reads as unset (a
    timestamp that is not one, or an attempt count that is not a
    non-negative integer), but the sweep's SQL age and backoff filters
    compared the stored value: text sorting after digits, a blob, a time
    past the datetime range or a negative count held the row back on every
    sweep, so it was never delivered, charged or dead-lettered, and nothing
    was logged. The filters read such a value as unset too, so the row is
    due exactly when the outbox's own reading of it says so."""
    store = PostgresPublicationStore(engine=engine)
    if strategy == "advisory_lock" and engine.dialect.name != "postgresql":
        _stub_advisory_lock(store)
    outbox.configure(
        store,
        JsonEventSerializer(),
        claim_strategy=strategy,
        completion_mode=completion_mode,
        start_loop=False,
    )
    _bootstrap_with_listener(record)
    old = datetime.now(UTC) - timedelta(minutes=9)
    bad = _pub(666, published_at=old, attempt_count=1, last_attempt_at=old)
    await store.save(bad)
    await store.save(_pub(1, published_at=old))
    await _store_raw(engine, assignment, bad.id)
    stored = await store.find_by_id(bad.id)
    assert stored is not None and outbox._backoff_elapsed(stored) is due

    await outbox._sweep(timedelta(0))

    assert sorted(received) == ([1, 666] if due else [1])
    assert await store.count_open() == (0 if due else 1)


@pytest.mark.parametrize(
    ("assignment", "due"),
    [
        ("last_attempt_at = 'garbage'", True),
        ("last_attempt_at = X'00ff'", True),
        ("last_attempt_at = '9999-13-45 99:99:99'", True),
        ("last_attempt_at = '9999-02-30 00:00:00'", True),
        ("attempt_count = -5", True),
        ("attempt_count = -5, last_attempt_at = datetime('now', '+1 day')", True),
        ("attempt_count = 'abc', last_attempt_at = datetime('now', '+1 day')", True),
        ("attempt_count = 1.5, last_attempt_at = datetime('now', '+1 day')", True),
        ("published_at = 'garbage', last_attempt_at = NULL", True),
        ("published_at = X'00ff', last_attempt_at = NULL", True),
        ("last_attempt_at = datetime('now', '+1 day')", False),
    ],
)
@pytest.mark.parametrize("completion_mode", ["update", "archive", "delete"])
@pytest.mark.parametrize("strategy", ["none", "advisory_lock", "lease"])
async def test_a_row_the_sql_filters_misread_is_due(
    engine: Any, strategy: str, completion_mode: str, assignment: str, due: bool
) -> None:
    await _assert_a_row_the_sql_filters_misread_is_due(
        engine, strategy, completion_mode, assignment, due
    )


@pytest.mark.integration
@pytest.mark.parametrize(
    ("assignment", "due"),
    [
        ("last_attempt_at = 'infinity'", True),
        ("last_attempt_at = '10000-01-01 00:00:00+00'", True),
        ("attempt_count = -5", True),
        ("attempt_count = -5, last_attempt_at = now() + interval '1 day'", True),
        ("published_at = 'infinity', last_attempt_at = NULL", True),
        ("published_at = '10000-01-01 00:00:00+00', last_attempt_at = NULL", True),
        ("last_attempt_at = now() + interval '1 day'", False),
    ],
)
@pytest.mark.parametrize("completion_mode", ["update", "archive", "delete"])
@pytest.mark.parametrize("strategy", ["none", "advisory_lock", "lease"])
async def test_a_postgres_row_the_sql_filters_misread_is_due(
    pg_engine: Any, strategy: str, completion_mode: str, assignment: str, due: bool
) -> None:
    await _assert_a_row_the_sql_filters_misread_is_due(
        pg_engine, strategy, completion_mode, assignment, due
    )


@pytest.mark.integration
@pytest.mark.parametrize(
    ("assignment", "due"),
    [
        ("last_attempt_at = '9999-00-15 00:00:00'", True),
        ("attempt_count = -5", True),
        ("attempt_count = -5, last_attempt_at = UTC_TIMESTAMP() + INTERVAL 1 DAY", True),
        ("published_at = '9999-00-15 00:00:00', last_attempt_at = NULL", True),
        ("last_attempt_at = UTC_TIMESTAMP() + INTERVAL 1 DAY", False),
    ],
)
@pytest.mark.parametrize("completion_mode", ["update", "archive", "delete"])
@pytest.mark.parametrize("strategy", ["none", "advisory_lock", "lease"])
async def test_a_mysql_row_the_sql_filters_misread_is_due(
    mysql_url: str, strategy: str, completion_mode: str, assignment: str, due: bool
) -> None:
    async with _mysql_engine(mysql_url) as mysql_engine:
        await _assert_a_row_the_sql_filters_misread_is_due(
            mysql_engine, strategy, completion_mode, assignment, due
        )


async def _assert_a_lease_the_store_cannot_read_holds_nothing(
    engine: Any, strategy: str, stored: str, holds: bool
) -> None:
    """Another writer stored a lease expiry the store reads as unset. The
    lease filters compared the stored value, so under ``lease`` text, a
    blob, ``infinity`` or a time past the datetime range held the row
    forever: no sweep claimed it, ``outbox retry`` answered "held", and
    nothing was logged. Such a lease holds nothing, as a lease a claimer
    released does not; a lease the store reads still holds the row under
    ``lease`` until it lapses, and the other strategies ignore leases."""
    store = PostgresPublicationStore(engine=engine)
    if strategy == "advisory_lock" and engine.dialect.name != "postgresql":
        _stub_advisory_lock(store)
    outbox.configure(store, JsonEventSerializer(), claim_strategy=strategy, start_loop=False)
    _bootstrap_with_listener(record)
    old = datetime.now(UTC) - timedelta(minutes=9)
    retried, swept = _pub(1, published_at=old), _pub(2, published_at=old)
    for publication in (retried, swept):
        await store.save(publication)
    await _store_raw(engine, f"claim_until = {stored}", retried.id, swept.id)
    held = holds and strategy == "lease"

    outcome = await outbox.force_retry(retried.id)
    await outbox._sweep(timedelta(0))

    assert outcome == ("held" if held else "retried")
    assert sorted(received) == ([] if held else [1, 2])
    assert await store.count_open() == (2 if held else 0)


@pytest.mark.parametrize(
    ("stored", "holds"),
    [
        ("'garbage'", False),
        ("X'00ff'", False),
        ("'infinity'", False),
        ("99999", False),
        ("'9999-01-01T00:00:00'", False),
        ("datetime('now', '+1 day')", True),
    ],
)
@pytest.mark.parametrize("strategy", ["none", "advisory_lock", "lease"])
async def test_a_lease_the_store_cannot_read_holds_nothing(
    engine: Any, strategy: str, stored: str, holds: bool
) -> None:
    await _assert_a_lease_the_store_cannot_read_holds_nothing(engine, strategy, stored, holds)


@pytest.mark.integration
@pytest.mark.parametrize(
    ("stored", "holds"),
    [
        ("'infinity'", False),
        ("'10000-01-01 00:00:00+00'", False),
        ("'9999-12-31 12:00:00+00'", False),
        ("'-infinity'", False),
        ("now() + interval '1 day'", True),
    ],
)
@pytest.mark.parametrize("strategy", ["none", "advisory_lock", "lease"])
async def test_a_postgres_lease_the_store_cannot_read_holds_nothing(
    pg_engine: Any, strategy: str, stored: str, holds: bool
) -> None:
    await _assert_a_lease_the_store_cannot_read_holds_nothing(pg_engine, strategy, stored, holds)


@pytest.mark.integration
@pytest.mark.parametrize(
    ("stored", "holds"),
    [
        ("'9999-00-15 00:00:00'", False),
        ("'9999-12-00 00:00:00'", False),
        ("'0000-00-00 00:00:00'", False),
        ("UTC_TIMESTAMP() + INTERVAL 1 DAY", True),
    ],
)
@pytest.mark.parametrize("strategy", ["none", "advisory_lock", "lease"])
async def test_a_mysql_lease_the_store_cannot_read_holds_nothing(
    mysql_url: str, strategy: str, stored: str, holds: bool
) -> None:
    async with _mysql_engine(mysql_url) as mysql_engine:
        await _assert_a_lease_the_store_cannot_read_holds_nothing(
            mysql_engine, strategy, stored, holds
        )


async def _assert_a_claim_whose_lease_the_store_cannot_read_is_charged_by_the_sweep(
    engine: Any, stored: str
) -> None:
    """The store writes a claim token with every lease. A claim whose lease
    another writer stored unreadably holds nothing, so the next sweep claims
    the row and charges the delivery that claim cut off, as it does for a
    lapsed lease. ``outbox retry`` takes such a row over at once, uncharged."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(
        store,
        JsonEventSerializer(),
        claim_strategy="lease",
        max_retry_backoff_seconds=0.05,
        start_loop=False,
    )
    _bootstrap_with_listener(record)
    old = datetime.now(UTC) - timedelta(minutes=9)
    retried, publication = _pub(2, published_at=old), _pub(1, published_at=old)
    for pub in (retried, publication):
        await store.save(pub)
    await _store_raw(
        engine,
        f"claim_token = 'cut-off', dispatch_started = true, claim_until = {stored}",
        retried.id,
        publication.id,
    )

    assert await outbox.force_retry(retried.id) == "retried"
    taken_over = await store.find_by_id(retried.id)
    assert taken_over is not None
    assert (taken_over.attempt_count, received) == (0, [2])
    received.clear()
    await outbox._sweep(timedelta(0))
    charged = await store.find_by_id(publication.id)
    assert charged is not None
    assert (charged.attempt_count, charged.last_error) == (1, postgres_outbox._INTERRUPTED_DELIVERY)

    async def delivered() -> bool:
        await outbox._sweep(timedelta(0))
        return received == [1]

    await _wait_for(delivered)


@pytest.mark.parametrize("stored", ["'garbage'", "'9999-01-01T00:00:00'"])
async def test_a_claim_whose_lease_the_store_cannot_read_is_charged_by_the_sweep(
    engine: Any, stored: str
) -> None:
    await _assert_a_claim_whose_lease_the_store_cannot_read_is_charged_by_the_sweep(engine, stored)


@pytest.mark.integration
async def test_a_postgres_claim_whose_lease_the_store_cannot_read_is_charged_by_the_sweep(
    pg_engine: Any,
) -> None:
    await _assert_a_claim_whose_lease_the_store_cannot_read_is_charged_by_the_sweep(
        pg_engine, "'infinity'"
    )


@pytest.mark.integration
async def test_a_mysql_claim_whose_lease_the_store_cannot_read_is_charged_by_the_sweep(
    mysql_url: str,
) -> None:
    async with _mysql_engine(mysql_url) as mysql_engine:
        await _assert_a_claim_whose_lease_the_store_cannot_read_is_charged_by_the_sweep(
            mysql_engine, "'9999-00-15 00:00:00'"
        )


async def _assert_retry_delivers_a_dead_lettered_row_a_claim_was_left_on(
    engine: Any, lease_until: str
) -> None:
    """The store releases a row's claim whenever a claimed delivery
    dead-letters it, so a claim on a dead-lettered row was left behind: by a
    delivery under another claim strategy, or by another writer. ``outbox
    retry`` reset its attempt budget, then found the claim, answered "held"
    and delivered nothing, and the reopened row waited for a sweep. The
    reopen now releases that claim, so the retry delivers the row."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), claim_strategy="lease", start_loop=False)
    _bootstrap_with_listener(record)
    publication = _pub(1, attempt_count=10, last_error="boom", last_attempt_at=datetime.now(UTC))
    await store.save(publication)
    await _store_raw(
        engine,
        "claim_owner = 'gone', claim_token = 'left-behind', dispatch_started = true, "
        f"claim_until = {lease_until}",
        publication.id,
    )
    assert [p.id for p in await outbox.list_dead_lettered()] == [publication.id]

    assert await outbox.force_retry(publication.id) == "retried"
    assert received == [1]
    assert await store.count_open() == 0


@pytest.mark.parametrize(
    "lease_until", ["'2000-01-01 00:00:00.000000'", "'9000-01-01 00:00:00.000000'", "'garbage'"]
)
async def test_retry_delivers_a_dead_lettered_row_a_claim_was_left_on(
    engine: Any, lease_until: str
) -> None:
    await _assert_retry_delivers_a_dead_lettered_row_a_claim_was_left_on(engine, lease_until)


@pytest.mark.integration
async def test_retry_delivers_a_postgres_dead_lettered_row_a_claim_was_left_on(
    pg_engine: Any,
) -> None:
    await _assert_retry_delivers_a_dead_lettered_row_a_claim_was_left_on(
        pg_engine, "'2000-01-01 00:00:00+00'"
    )


@pytest.mark.integration
async def test_retry_delivers_a_mysql_dead_lettered_row_a_claim_was_left_on(
    mysql_url: str,
) -> None:
    async with _mysql_engine(mysql_url) as mysql_engine:
        await _assert_retry_delivers_a_dead_lettered_row_a_claim_was_left_on(
            mysql_engine, "'2000-01-01 00:00:00'"
        )


async def _assert_retry_reopens_by_the_stored_dead_letter_flag(engine: Any, lapsed: str) -> None:
    """A row the store dead-lettered at 5 attempts keeps its flag once
    ``dead_letter_after_attempts`` is raised to 10, and the sweep never takes
    it, but ``outbox retry`` reopened only a row whose count reached the
    threshold: the claim refused the flagged row, the command answered
    "held" and delivered nothing. It now reopens by the store's flag. A
    failing row past a lowered threshold, which the store has not flagged,
    is reopened by its count, as in 0.13.2, and the lapsed claim left on it
    holds nothing."""
    dead = _pub(1, attempt_count=5, last_error="boom", last_attempt_at=datetime.now(UTC))
    failing = _pub(2, attempt_count=7, last_error="boom", last_attempt_at=datetime.now(UTC))
    for threshold, publication in ((5, dead), (10, failing)):
        store = PostgresPublicationStore(engine=engine, dead_letter_after_attempts=threshold)
        await store.save(publication)
    await _store_raw(
        engine,
        f"claim_owner = 'gone', claim_token = 'left', dispatch_started = true, claim_until = {lapsed}",
        failing.id,
    )

    for threshold, publication in ((10, dead), (5, failing)):
        _runtime._reset_for_testing()
        outbox._reset_for_testing()
        store = PostgresPublicationStore(engine=engine)
        outbox.configure(
            store,
            JsonEventSerializer(),
            claim_strategy="lease",
            start_loop=False,
            dead_letter_after_attempts=threshold,
        )
        _bootstrap_with_listener(record)
        assert await outbox.force_retry(publication.id) == "retried"
        row = await store.find_by_id(publication.id)
        assert row is not None
        assert (row.attempt_count, row.completed_at is not None) == (0, True)
    assert received == [1, 2]


async def test_retry_reopens_by_the_stored_dead_letter_flag(engine: Any) -> None:
    await _assert_retry_reopens_by_the_stored_dead_letter_flag(
        engine, "'2000-01-01 00:00:00.000000'"
    )


@pytest.mark.integration
async def test_retry_reopens_by_the_stored_postgres_dead_letter_flag(pg_engine: Any) -> None:
    await _assert_retry_reopens_by_the_stored_dead_letter_flag(
        pg_engine, "'2000-01-01 00:00:00+00'"
    )


@pytest.mark.integration
async def test_retry_reopens_by_the_stored_mysql_dead_letter_flag(mysql_url: str) -> None:
    async with _mysql_engine(mysql_url) as mysql_engine:
        await _assert_retry_reopens_by_the_stored_dead_letter_flag(
            mysql_engine, "'2000-01-01 00:00:00'"
        )


async def _assert_retry_delivers_a_row_past_a_lowered_threshold(engine: Any, strategy: str) -> None:
    """A failing row at 7 attempts, which the store did not flag under a
    threshold of 10, is past a ``dead_letter_after_attempts`` lowered to 5.
    ``outbox retry`` reopened only a flagged row, so under ``advisory_lock``
    the dispatch re-read the count, skipped the row as dead-lettered and the
    command answered "retried" having delivered nothing; the next sweep then
    dead-lettered it untried. It reopens the row by its count, as 0.13.2 did."""
    failing = _pub(1, attempt_count=7, last_error="boom", last_attempt_at=datetime.now(UTC))
    await PostgresPublicationStore(engine=engine, dead_letter_after_attempts=10).save(failing)
    store = PostgresPublicationStore(engine=engine)
    if strategy == "advisory_lock" and engine.dialect.name != "postgresql":
        _stub_advisory_lock(store)
    outbox.configure(
        store,
        JsonEventSerializer(),
        claim_strategy=strategy,
        start_loop=False,
        dead_letter_after_attempts=5,
    )
    _bootstrap_with_listener(record)

    assert await outbox.force_retry(failing.id) == "retried"
    assert received == [1]
    row = await store.find_by_id(failing.id)
    assert row is not None
    assert row.completed_at is not None


@pytest.mark.parametrize("strategy", ["none", "advisory_lock", "lease"])
async def test_retry_delivers_a_row_past_a_lowered_threshold(engine: Any, strategy: str) -> None:
    await _assert_retry_delivers_a_row_past_a_lowered_threshold(engine, strategy)


@pytest.mark.integration
@pytest.mark.parametrize("strategy", ["none", "advisory_lock", "lease"])
async def test_retry_delivers_a_postgres_row_past_a_lowered_threshold(
    pg_engine: Any, strategy: str
) -> None:
    await _assert_retry_delivers_a_row_past_a_lowered_threshold(pg_engine, strategy)


@pytest.mark.integration
@pytest.mark.parametrize("strategy", ["none", "advisory_lock", "lease"])
async def test_retry_delivers_a_mysql_row_past_a_lowered_threshold(
    mysql_url: str, strategy: str
) -> None:
    async with _mysql_engine(mysql_url) as mysql_engine:
        await _assert_retry_delivers_a_row_past_a_lowered_threshold(mysql_engine, strategy)


def _sqlite_timestamp_shapes() -> list[Any]:
    """Values another writer can store around the form the store writes, and
    random edits of that form."""
    shapes: list[Any] = [
        None,
        0,
        1999,
        1.5,
        b"\x00\xff",
        b"2026-01-01 00:00:00",
        "",
        "garbage",
        "None",
        "2026-01-01 00:00:00",
        "2026-01-01 00:00:00.5",
        "2026-01-01 00:00:00.123456",
        "2026-01-01 00:00:00.1234567",
        "2026-01-01 00:00:00.",
        "2026-01-01 00:00:00.12a",
        "2026-01-01 00:00:00.-1",
        "2026-01-01T00:00:00",
        "2026-01-01",
        "2026-01-01 00:00",
        "2026-01-01 00:00:00Z",
        "2026-01-01 00:00:00+00:00",
        " 2026-01-01 00:00:00",
        "2026-01-01 00:00:00 ",
        "2026-01-01 00:00:00\n",
        "+2026-01-01 00:00:00",
        "0000-01-01 00:00:00",
        "0001-01-01 00:00:00",
        "9999-12-31 23:59:59.999999",
        "2026-02-29 00:00:00",
        "2024-02-29 00:00:00",
        "2026-04-31 00:00:00",
        "2026-13-01 00:00:00",
        "2026-00-01 00:00:00",
        "2026-01-00 00:00:00",
        "2026-01-01 24:00:00",
        "2026-01-01 23:60:00",
        "2026-01-01 23:59:60",
        "\uff12\uff10\uff12\uff16-01-01 00:00:00",
        "2026-01-01 00:00:00.\u0661",
    ]
    rng = random.Random(20261114)
    span = int((datetime.max - datetime.min).total_seconds())
    for _ in range(3000):
        moment = datetime.min + timedelta(
            seconds=rng.randrange(span), microseconds=rng.randrange(10**6)
        )
        value = list(moment.isoformat(" ")[: rng.choice([19, 21, 22, 23, 24, 25, 26])])
        for _ in range(rng.choice([0, 0, 1, 2])):
            i = rng.randrange(len(value))
            char = rng.choice("0123456789-: .T+Zx")
            match rng.randrange(3):
                case 0:
                    value[i] = char
                case 1:
                    del value[i]
                case _:
                    value.insert(i, char)
        shapes.append("".join(value))
    return shapes


async def test_the_sql_filters_read_a_sqlite_timestamp_as_the_store_does(engine: Any) -> None:
    """The age and backoff filters read a stored value as unset exactly when
    the store's own read of it does, so they hold a row back exactly when
    the outbox does."""
    parse = postgres_outbox._SQLiteTimestamp().result_processor(engine.dialect, None)
    shapes = _sqlite_timestamp_shapes()
    stored = table("shapes", column("k"), column("v"))
    async with engine.begin() as conn:
        # The column's affinity, as event_publications' timestamp columns have.
        await conn.execute(text("CREATE TEMP TABLE shapes (k INTEGER PRIMARY KEY, v DATETIME)"))
        await conn.execute(insert(stored), [{"k": k, "v": v} for k, v in enumerate(shapes)])
        rows = (
            await conn.execute(
                select(
                    stored.c.k,
                    stored.c.v,
                    postgres_outbox._readable(stored.c.v, "sqlite").is_(None),
                )
            )
        ).all()

    misread = [
        (shapes[k], value)
        for k, value, unset in rows
        if bool(unset) == isinstance(parse(value), datetime)
    ]
    assert len(rows) == len(shapes)
    assert sum(isinstance(parse(value), datetime) for _, value, _ in rows) > 1000
    assert misread == []


@pytest.mark.integration
async def test_the_sql_filters_read_a_mysql_timestamp_as_the_store_does(mysql_url: str) -> None:
    """MySQL keeps a date that is not one under a relaxed ``sql_mode``, and
    the driver hands it back as text, which the store reads as unset."""
    shapes = [
        "0000-00-00 00:00:00",
        "0000-01-01 00:00:00",
        "0000-12-31 00:00:00",
        "2026-00-15 00:00:00",
        "2026-03-00 00:00:00",
        "9999-00-15 00:00:00",
        "9999-12-00 00:00:00",
        "2026-02-30 00:00:00",
        "2026-02-29 00:00:00",
        "2024-02-29 00:00:00",
        "2026-04-31 00:00:00",
        "2026-02-28 00:00:00",
        "0001-01-01 00:00:00",
        "2026-12-31 23:59:59.999999",
        "9999-12-31 23:59:59.999999",
    ]
    stored = table("shapes", column("k"), column("v"))
    async with _mysql_engine(mysql_url) as mysql_engine, mysql_engine.begin() as conn:
        await conn.execute(
            text("CREATE TEMPORARY TABLE shapes (k INT PRIMARY KEY, v DATETIME(6) NULL)")
        )
        for offset, mode in enumerate(["", "ALLOW_INVALID_DATES"]):
            await conn.execute(text(f"SET SESSION sql_mode = '{mode}'"))
            await conn.execute(
                insert(stored),
                [{"k": offset * 100 + k, "v": v} for k, v in enumerate(shapes)],
            )
        await conn.execute(text("SET SESSION sql_mode = DEFAULT"))
        rows = (
            await conn.execute(
                select(
                    stored.c.k, stored.c.v, postgres_outbox._readable(stored.c.v, "mysql").is_(None)
                )
            )
        ).all()

    misread = [(k, value) for k, value, unset in rows if bool(unset) == isinstance(value, datetime)]
    assert len(rows) == 2 * len(shapes)
    assert misread == []


async def _assert_a_row_with_an_unreadable_publish_time_is_archived(
    engine: Any, stored: str
) -> None:
    """Another writer stored a publish time that is not one. Archiving the
    delivered row copied it, which raised, so completion failed and the row
    was delivered again until it dead-lettered. The archive records the
    completion time as the publish time instead."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), completion_mode="archive", start_loop=False)
    _bootstrap_with_listener(record)
    bad = _pub(666, published_at=datetime.now(UTC) - timedelta(minutes=9))
    await store.save(bad)
    async with engine.begin() as conn:
        if engine.dialect.name == "mysql":
            await conn.execute(text("SET SESSION sql_mode = ''"))
        result = await conn.execute(
            update(EventPublicationRow)
            .where(EventPublicationRow.id == bad.id)
            .values(published_at=literal_column(stored))
        )
        assert result.rowcount == 1
    before = datetime.now(UTC)

    await outbox._sweep(timedelta(0))

    assert received == [666]
    assert await store.count_open() == 0
    async with engine.connect() as conn:
        archived = (
            await conn.execute(
                select(
                    EventPublicationArchiveRow.published_at, EventPublicationArchiveRow.completed_at
                )
            )
        ).one()
    completed_at = postgres_outbox._aware(archived.completed_at)
    assert completed_at is not None and completed_at >= before
    assert postgres_outbox._aware(archived.published_at) == completed_at


@pytest.mark.parametrize("stored", ["'1999 garbage'", "1999"])
async def test_a_row_with_an_unreadable_publish_time_is_archived(engine: Any, stored: str) -> None:
    await _assert_a_row_with_an_unreadable_publish_time_is_archived(engine, stored)


@pytest.mark.integration
async def test_a_row_with_a_mysql_zero_date_publish_time_is_archived(mysql_url: str) -> None:
    async with _mysql_engine(mysql_url) as mysql_engine:
        await _assert_a_row_with_an_unreadable_publish_time_is_archived(
            mysql_engine, "'0000-00-00 00:00:00'"
        )


@pytest.mark.integration
async def test_a_row_with_a_postgres_publish_time_before_year_1_is_archived(
    pg_engine: Any,
) -> None:
    await _assert_a_row_with_an_unreadable_publish_time_is_archived(pg_engine, "'0044-03-15 BC'")


async def _assert_a_page_ending_on_an_unreadable_publish_time_still_pages(
    engine: Any, stored: list[str]
) -> None:
    """``list_failing`` and ``list_dead_lettered`` asserted that the last row
    of a full page had a publish time, so a page ending on one that reads as
    unset failed the whole listing. The next page starts after that row's
    stored value instead."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), start_loop=False)
    _bootstrap_with_listener(record)
    rows = [_pub(n, attempt_count=1, last_error="x") for n in range(101)]
    for publication in rows:
        await store.save(publication)
    # The first 100 in (published_at, id) order: the page ends on rows[99].
    for publication, value in zip(rows[:100], stored * 100, strict=False):
        await _store_raw(engine, f"published_at = {value}", publication.id)

    assert {p.id for p in await outbox.list_failing()} == {p.id for p in rows}
    await _store_raw(engine, "is_dead_lettered = true", *(p.id for p in rows))
    assert {p.id for p in await outbox.list_dead_lettered()} == {p.id for p in rows}


async def test_a_page_ending_on_an_unreadable_publish_time_still_pages(engine: Any) -> None:
    await _assert_a_page_ending_on_an_unreadable_publish_time_still_pages(
        engine, ["'1999 garbage'"]
    )


@pytest.mark.integration
async def test_a_page_ending_on_a_postgres_publish_time_before_year_1_still_pages(
    pg_engine: Any,
) -> None:
    await _assert_a_page_ending_on_an_unreadable_publish_time_still_pages(
        pg_engine, ["'4713-01-01 BC'", "'0044-03-15 BC'"]
    )


async def _assert_a_row_gone_between_pages_does_not_end_the_listing(
    engine: Any, listing: str, completion_mode: str, unreadable: str | None
) -> None:
    """A page ending on a row whose publish time reads as unset found where
    the next page starts by looking that row up by id, so when a peer
    completed it (deleting or archiving it) between pages, the next page
    came back empty and the listing silently stopped. The next page needs
    no lookup: it continues from the cursor's values alone."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), start_loop=False)
    _bootstrap_with_listener(record)
    old = datetime.now(UTC) - timedelta(minutes=9)
    rows = [_pub(n, attempt_count=1, last_error="x", published_at=old) for n in range(101)]
    for publication in rows:
        await store.save(publication)
    if unreadable is not None:
        await _store_raw(engine, f"published_at = {unreadable}", *(p.id for p in rows[:100]))
    if listing == "dead":
        await _store_raw(engine, "is_dead_lettered = true", *(p.id for p in rows))
    name = "find_dead_lettered" if listing == "dead" else "find_failing"
    find = getattr(store, name)
    boundaries: list[EventPublication] = []

    async def find_then_complete_the_last_row(**kwargs: Any) -> list[EventPublication]:
        page: list[EventPublication] = await find(**kwargs)
        if not boundaries:
            boundaries.append(page[-1])
            await getattr(store, completion_mode)(page[-1].id)
        return page

    setattr(store, name, find_then_complete_the_last_row)
    listed = await (outbox.list_dead_lettered() if listing == "dead" else outbox.list_failing())

    assert (boundaries[0].published_at is None) is (unreadable is not None)
    assert sorted(p.id for p in listed) == sorted(p.id for p in rows)


@pytest.mark.parametrize("unreadable", [None, "'1999 garbage'"])
@pytest.mark.parametrize("completion_mode", ["delete", "archive"])
@pytest.mark.parametrize("listing", ["failing", "dead"])
async def test_a_row_gone_between_pages_does_not_end_the_listing(
    engine: Any, listing: str, completion_mode: str, unreadable: str | None
) -> None:
    await _assert_a_row_gone_between_pages_does_not_end_the_listing(
        engine, listing, completion_mode, unreadable
    )


@pytest.mark.integration
@pytest.mark.parametrize("unreadable", [None, "'4713-01-01 BC'"])
@pytest.mark.parametrize("completion_mode", ["delete", "archive"])
@pytest.mark.parametrize("listing", ["failing", "dead"])
async def test_a_postgres_row_gone_between_pages_does_not_end_the_listing(
    pg_engine: Any, listing: str, completion_mode: str, unreadable: str | None
) -> None:
    await _assert_a_row_gone_between_pages_does_not_end_the_listing(
        pg_engine, listing, completion_mode, unreadable
    )


@pytest.mark.integration
@pytest.mark.parametrize("unreadable", [None, "'0000-00-00 00:00:00'"])
@pytest.mark.parametrize("completion_mode", ["delete", "archive"])
@pytest.mark.parametrize("listing", ["failing", "dead"])
async def test_a_mysql_row_gone_between_pages_does_not_end_the_listing(
    mysql_url: str, listing: str, completion_mode: str, unreadable: str | None
) -> None:
    async with _mysql_engine(mysql_url) as mysql_engine:
        await _assert_a_row_gone_between_pages_does_not_end_the_listing(
            mysql_engine, listing, completion_mode, unreadable
        )


@pytest.mark.integration
async def test_a_mysql_listing_reads_only_incomplete_rows_for_unset_publish_times(
    mysql_url: str,
) -> None:
    """A listing's last page asks for the rows whose publish time reads as
    unset, by id, to fill what the page has left. With many incomplete rows
    and little left to fill, MySQL served that ``ORDER BY id LIMIT`` by
    walking the whole table along its primary key, completed rows included:
    about a second per listing at a million rows. It now reads only the
    incomplete rows, from the pending index migration 0005 creates."""
    plans: list[str] = []

    def explain(conn: Any, cursor: Any, statement: str, *args: Any) -> None:
        if "ORDER BY event_publications.id" in statement:
            cursor.execute("EXPLAIN FORMAT=TREE " + statement, args[0])
            plans.append(cursor.fetchone()[0])

    async with _mysql_engine(mysql_url) as mysql_engine:
        async with mysql_engine.begin() as conn:
            # Migration 0005's MySQL index; create_all leaves it out.
            await conn.execute(
                text(
                    "CREATE INDEX ix_event_publications_pending_scan"
                    " ON event_publications (completed_at, is_dead_lettered)"
                )
            )
            await conn.execute(text("SET SESSION cte_max_recursion_depth = 20000"))
            await conn.execute(
                text(
                    "INSERT INTO event_publications (id, event_type, payload, listener,"
                    " published_at, completed_at, attempt_count, is_dead_lettered,"
                    " dispatch_started)"
                    " WITH RECURSIVE seq(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM seq"
                    " WHERE i < 19999)"
                    " SELECT REPLACE(UUID(), '-', ''), 'x.Y', '{}', 'app.on_y',"
                    " UTC_TIMESTAMP(6) - INTERVAL (20000 - i) SECOND,"
                    " IF(i % 5 = 0, NULL, UTC_TIMESTAMP(6)), 1, i % 15 = 0, 0 FROM seq"
                )
            )
            await conn.execute(text("ANALYZE TABLE event_publications"))
        sa_event.listen(mysql_engine.sync_engine, "before_cursor_execute", explain)
        store = PostgresPublicationStore(engine=mysql_engine)
        listed = []
        for listing in (store.find_failing, store.find_dead_lettered):
            after, seen = None, 0
            while True:
                page = await listing(after=after, limit=100)
                seen += len(page)
                if len(page) < 100:
                    break
                after = (page[-1].published_at, page[-1].id)
            listed.append(seen)

    assert listed == [2666, 1334]
    assert len(plans) == 2
    for plan in plans:
        assert "using PRIMARY" not in plan, plan
        assert "ix_event_publications_pending_scan" in plan, plan


class _NoRows:
    def scalars(self) -> _NoRows:
        return self

    def all(self) -> list[Any]:
        return []


@pytest.mark.parametrize("scheme", ["mysql+aiomysql", "mariadb+aiomysql"])
async def test_a_listing_tells_mysql_and_mariadb_not_to_walk_the_primary_key(
    scheme: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The query for the rows whose publish time reads as unset carried the
    optimizer hint ``NO_ORDER_INDEX``, which MariaDB 10.6 and 11.8 ignore,
    MySQL before 8.0.20 warns about, and SQLAlchemy sends to neither under a
    ``mariadb://`` URL, so there the server walked the whole table along its
    primary key. It now carries an index hint both dialects send and every
    version reads. The SQL is recorded where the session would send it."""
    engine = create_async_engine(f"{scheme}://user:pw@127.0.0.1:1/outbox")
    sent: list[str] = []

    async def record_sql(session: AsyncSession, statement: Any, *args: Any, **kw: Any) -> _NoRows:
        sent.append(" ".join(str(statement.compile(dialect=engine.dialect)).split()))
        return _NoRows()

    async def no_server(session: AsyncSession) -> None:
        pass

    monkeypatch.setattr(AsyncSession, "connection", no_server)
    monkeypatch.setattr(AsyncSession, "execute", record_sql)
    store = PostgresPublicationStore(engine=engine)
    await store.find_failing(limit=100)
    await store.find_dead_lettered(limit=100)
    await engine.dispose()

    tails = [sql for sql in sent if sql.endswith("ORDER BY event_publications.id LIMIT %s")]
    assert len(tails) == 2, sent
    for sql in tails:
        assert "FROM event_publications IGNORE INDEX FOR ORDER BY (PRIMARY) WHERE" in sql, sql
        assert "/*+" not in sql, sql


@pytest.mark.parametrize("made_by", ["migrate", "create_all"])
async def test_a_sqlite_listing_reads_only_the_rows_with_unset_publish_times(
    tmp_path: Path, made_by: str
) -> None:
    """A listing's last page asks for the rows whose publish time reads as
    unset, by id. SQLite's ``idx_pending`` holds every row's publish time,
    completed rows too, so SQLite served that query by walking the whole
    table along its primary key: seven seconds at a million rows. Indexing
    only the incomplete rows still read and sorted every one of them, about
    a second at 200,000. Migration 0010 and the store's metadata now index
    the incomplete rows whose publish time reads as unset, by id, and the
    query reads those alone, in order."""
    db = tmp_path / "outbox.db"
    if made_by == "migrate":
        migrations = Config()
        migrations.set_main_option(
            "script_location", str(Path(postgres_outbox.__file__).parent / "migrations")
        )
        migrations.set_main_option("sqlalchemy.url", f"sqlite:///{db}")
        command.upgrade(migrations, "head")
    else:
        sync_engine = create_engine(f"sqlite:///{db}")
        postgres_outbox.Base.metadata.create_all(sync_engine)
        sync_engine.dispose()
    with sqlite3.connect(db) as conn:
        conn.execute(
            "INSERT INTO event_publications (id, event_type, payload, listener, published_at,"
            " completed_at, attempt_count, is_dead_lettered, dispatch_started)"
            " WITH RECURSIVE seq(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM seq WHERE i < 19999)"
            " SELECT lower(hex(randomblob(16))), 'x.Y', X'7B7D', 'app.on_y',"
            " datetime('2026-01-01', '+' || i || ' seconds') || '.000000',"
            " CASE WHEN i % 5 = 0 THEN NULL ELSE '2026-02-01 00:00:00.000000' END,"
            " 1, i % 15 = 0, 0 FROM seq"
        )
        conn.execute(
            "UPDATE event_publications SET published_at = 'garbage' WHERE id IN"
            " (SELECT id FROM event_publications WHERE completed_at IS NULL LIMIT 3)"
        )
    plans: list[str] = []

    def explain(conn: Any, cursor: Any, statement: str, parameters: Any, *args: Any) -> None:
        sql = " ".join(statement.split())
        if "END IS NULL" in sql and sql.endswith("ORDER BY event_publications.id LIMIT ? OFFSET ?"):
            cursor.execute("EXPLAIN QUERY PLAN " + statement, parameters)
            plans.append(" | ".join(str(row[-1]) for row in cursor.fetchall()))

    engine = create_async_engine(f"sqlite+aiosqlite:///{db}", poolclass=NullPool)
    sa_event.listen(engine.sync_engine, "before_cursor_execute", explain)
    store = PostgresPublicationStore(engine=engine)
    listed = []
    for listing in (store.find_failing, store.find_dead_lettered):
        after, seen = None, 0
        while True:
            page = await listing(after=after, limit=100)
            seen += len(page)
            if len(page) < 100:
                break
            after = (page[-1].published_at, page[-1].id)
        listed.append(seen)
    await engine.dispose()

    assert listed == [2666, 1334]
    assert len(plans) == 2
    for plan in plans:
        assert "ix_event_publications_sqlite_unset" in plan, plan
        assert "TEMP B-TREE" not in plan, plan


_TIED_SECOND = datetime(2026, 1, 1, 5, tzinfo=UTC)
_TIED_HALF = _TIED_SECOND + timedelta(microseconds=500000)


async def _assert_rows_on_one_instant_are_each_listed_once(
    engine: Any, instant: datetime, forms: list[str]
) -> None:
    """On SQLite another writer can store a time in a shorter form than the
    store's: with no fraction, as ``CURRENT_TIMESTAMP`` writes, or with
    fewer than six digits. Its text compares below the store's form of the
    same instant, which the next page started after, so a page ending on
    such a row hid the rest of its instant's rows. And an instant's rows
    sorted by their text's form before their id, so a page ending on one
    form hid the other forms' rows with lower ids. Every row is now listed
    once, by publish time and id, in every stored form."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), start_loop=False)
    _bootstrap_with_listener(record)
    earlier = [
        _pub(
            n,
            id=UUID(int=n + 1),
            attempt_count=1,
            last_error="x",
            published_at=instant - timedelta(minutes=99 - n),
        )
        for n in range(99)
    ]
    tied = [
        _pub(n, id=UUID(int=n + 1), attempt_count=1, last_error="x", published_at=instant)
        for n in range(100, 130)
    ]
    for publication in (*earlier, *tied):
        await store.save(publication)
    for i, publication in enumerate(tied):
        await _store_raw(engine, f"published_at = {forms[i % len(forms)]}", publication.id)
    expected = [p.id for p in (*earlier, *tied)]

    assert [p.id for p in await outbox.list_failing()] == expected
    await _store_raw(engine, "is_dead_lettered = true", *expected)
    assert [p.id for p in await outbox.list_dead_lettered()] == expected


@pytest.mark.parametrize(
    ("instant", "forms"),
    [
        (_TIED_SECOND, ["'2026-01-01 05:00:00'"]),
        (_TIED_HALF, ["'2026-01-01 05:00:00.5'"]),
        (
            _TIED_SECOND,
            ["'2026-01-01 05:00:00.000000'", "'2026-01-01 05:00:00'", "'2026-01-01 05:00:00.0'"],
        ),
        (
            _TIED_HALF,
            ["'2026-01-01 05:00:00.500000'", "'2026-01-01 05:00:00.5'", "'2026-01-01 05:00:00.50'"],
        ),
    ],
)
async def test_rows_on_one_instant_are_each_listed_once(
    engine: Any, instant: datetime, forms: list[str]
) -> None:
    await _assert_rows_on_one_instant_are_each_listed_once(engine, instant, forms)


@pytest.mark.integration
@pytest.mark.parametrize(
    ("instant", "forms"),
    [
        (_TIED_SECOND, ["'2026-01-01 05:00:00+00'", "'2026-01-01 06:00:00+01'"]),
        (_TIED_HALF, ["'2026-01-01 05:00:00.5+00'", "'2026-01-01 04:00:00.500-01'"]),
    ],
)
async def test_postgres_rows_on_one_instant_are_each_listed_once(
    pg_engine: Any, instant: datetime, forms: list[str]
) -> None:
    await _assert_rows_on_one_instant_are_each_listed_once(pg_engine, instant, forms)


@pytest.mark.integration
@pytest.mark.parametrize(
    ("instant", "forms"),
    [
        (_TIED_SECOND, ["'2026-01-01 05:00:00'", "'2026-01-01 05:00:00.000'"]),
        (_TIED_HALF, ["'2026-01-01 05:00:00.5'", "'2026-01-01 05:00:00.500000'"]),
    ],
)
async def test_mysql_rows_on_one_instant_are_each_listed_once(
    mysql_url: str, instant: datetime, forms: list[str]
) -> None:
    async with _mysql_engine(mysql_url) as mysql_engine:
        await _assert_rows_on_one_instant_are_each_listed_once(mysql_engine, instant, forms)


async def _assert_a_count_the_store_reads_as_0_is_listed_as_0(engine: Any, assignment: str) -> None:
    """Another writer stored an attempt count that is not a non-negative
    integer. The store reads it as 0, but the failing listing compared the
    stored value, so a text, blob or fractional count was listed as failing
    with 0 attempts. Such a row is listed exactly as a row whose count is 0:
    not failing (never attempted), counted as incomplete, and dead-lettered
    only by its flag."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), start_loop=False)
    _bootstrap_with_listener(record)
    failing, zero, bad, zero_dead, bad_dead = (
        _pub(n, attempt_count=count, last_error="x")
        for n, count in ((1, 1), (2, 0), (3, 1), (4, 0), (5, 1))
    )
    for publication in (failing, zero, bad, zero_dead, bad_dead):
        await store.save(publication)
    await _store_raw(engine, assignment, bad.id, bad_dead.id)
    await _store_raw(engine, "is_dead_lettered = true", zero_dead.id, bad_dead.id)

    listed = await outbox.list_failing()
    dead_listed = await outbox.list_dead_lettered()

    assert [p.id for p in listed] == [failing.id]
    assert sorted((p.id, p.attempt_count) for p in dead_listed) == sorted(
        [(zero_dead.id, 0), (bad_dead.id, 0)]
    )
    totals = await outbox.status()
    assert (totals["incomplete"], totals["dead_lettered"]) == (3, 2)


@pytest.mark.parametrize(
    "assignment",
    [
        "attempt_count = 'abc'",
        "attempt_count = X'00ff'",
        "attempt_count = 1.5",
        "attempt_count = -5",
    ],
)
async def test_a_count_the_store_reads_as_0_is_listed_as_0(engine: Any, assignment: str) -> None:
    await _assert_a_count_the_store_reads_as_0_is_listed_as_0(engine, assignment)


@pytest.mark.integration
async def test_a_postgres_count_the_store_reads_as_0_is_listed_as_0(pg_engine: Any) -> None:
    await _assert_a_count_the_store_reads_as_0_is_listed_as_0(pg_engine, "attempt_count = -5")


@pytest.mark.integration
async def test_a_mysql_count_the_store_reads_as_0_is_listed_as_0(mysql_url: str) -> None:
    async with _mysql_engine(mysql_url) as mysql_engine:
        await _assert_a_count_the_store_reads_as_0_is_listed_as_0(
            mysql_engine, "attempt_count = -5"
        )


@pytest.mark.parametrize("strategy", ["lease", "none"])
async def test_a_listener_error_the_database_cannot_store_is_still_recorded(
    engine: Any, strategy: str
) -> None:
    """An error text with a lone surrogate (``os.fsdecode`` of an undecodable
    file name) cannot be encoded for the database, and Postgres TEXT refuses a
    NUL byte. The failure write raised, so the attempt was never charged and
    the sweep never reached the rows behind it. Both are escaped instead."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), claim_strategy=strategy, start_loop=False)
    name = os.fsdecode(b"report-\xff.csv")

    async def fails_on_666(event: FixEvent) -> None:
        if event.value == 666:
            raise FileNotFoundError(f"no such file: {name}\x00")
        received.append(event.value)

    _bootstrap_with_listener(fails_on_666)
    bad = _pub(666, fails_on_666, published_at=datetime.now(UTC) - timedelta(minutes=5))
    await store.save(bad)
    await store.save(_pub(1, fails_on_666))

    await outbox._sweep(timedelta(0))

    assert received == [1]
    row = await store.find_by_id(bad.id)
    assert row is not None
    assert (row.attempt_count, row.last_error) == (
        1,
        r"FileNotFoundError: no such file: report-\udcff.csv\x00",
    )


class _UnprintableError(Exception):
    """An exception whose ``__str__`` raises, as a third-party one that skips
    ``super().__init__`` and formats a missing attribute does."""

    def __str__(self) -> str:
        return str(self.message)  # type: ignore[attr-defined]


class _UnprintableAndUnreprableError(_UnprintableError):
    def __repr__(self) -> str:
        return str(self.message)  # type: ignore[attr-defined]


@pytest.mark.parametrize(
    ("error", "stored"),
    [
        (_UnprintableError(7), "_UnprintableError: _UnprintableError(7)"),
        (_UnprintableAndUnreprableError(7), "_UnprintableAndUnreprableError"),
    ],
)
@pytest.mark.parametrize("strategy", ["none", "advisory_lock", "lease"])
async def test_a_listener_error_whose_text_cannot_be_produced_is_still_recorded(
    engine: Any, strategy: str, error: Exception, stored: str
) -> None:
    """A listener raising an exception whose ``str()`` raises used to fail the
    failure write before the attempt was charged, so the row stayed at zero
    attempts and every sweep stopped at it. Its ``repr``, else its class name,
    is recorded instead."""
    store = PostgresPublicationStore(engine=engine)
    if strategy == "advisory_lock":
        _stub_advisory_lock(store)
    outbox.configure(store, JsonEventSerializer(), claim_strategy=strategy, start_loop=False)

    async def fails_on_666(event: FixEvent) -> None:
        if event.value == 666:
            raise error
        received.append(event.value)

    _bootstrap_with_listener(fails_on_666)
    bad = _pub(666, fails_on_666, published_at=datetime.now(UTC) - timedelta(minutes=5))
    await store.save(bad)
    await store.save(_pub(1, fails_on_666))

    await outbox._sweep(timedelta(0))

    assert received == [1]
    row = await store.find_by_id(bad.id)
    assert row is not None
    assert (row.attempt_count, row.last_error) == (1, stored)


async def test_a_broker_error_whose_text_cannot_be_produced_is_logged_and_recorded(
    engine: Any, caplog: pytest.LogCaptureFixture
) -> None:
    """The broker-route path logs and records the same fallback text."""

    class FailingBroker:
        async def publish(self, target: str, payload: bytes, headers: Any = None) -> None:
            raise _UnprintableError(7)

        async def close(self) -> None:
            pass

    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), claim_strategy="none", start_loop=False)
    _bootstrap_with_listener(record)
    assert _runtime.broker_registry is not None
    _runtime.broker_registry.register("test", FailingBroker())
    route = _pub(1, listener=outbox._BROKER_ROUTE_LISTENER_PREFIX + "test:events")
    await store.save(route)

    with caplog.at_level(logging.WARNING, logger="modulith.outbox"):
        await outbox._sweep(timedelta(0))

    row = await store.find_by_id(route.id)
    assert row is not None
    assert (row.attempt_count, row.last_error) == (1, "_UnprintableError: _UnprintableError(7)")
    assert "test:events failed for publication" in caplog.text
    assert "_UnprintableError(7)" in caplog.text


# ---------------------------------------------------------------------------
# A backlog drains without waiting an interval per batch
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(("strategy", "backlog"), [("none", 105), ("lease", 25)])
async def test_a_backlog_larger_than_a_batch_drains_without_waiting_an_interval_per_batch(
    engine: Any, strategy: str, backlog: int
) -> None:
    """A sweep that took a full batch and delivered from it is followed at
    once by the next, so a crashed process's backlog does not drain at one
    batch per ``retry_interval_seconds`` (the none strategy's batch was a
    fixed 100 rows, so its backlog here is larger than that)."""
    store = PostgresPublicationStore(engine=engine)
    _bootstrap_with_listener(record)
    old = datetime.now(UTC) - timedelta(minutes=5)
    for value in range(backlog):
        await store.save(_pub(value, published_at=old + timedelta(milliseconds=value)))

    outbox.configure(
        store,
        JsonEventSerializer(),
        claim_strategy=strategy,
        claim_batch_size=10,
        retry_interval_seconds=3600,
    )

    async def drained() -> bool:
        return len(received) == backlog

    await _wait_for(drained, timeout=120.0)
    assert sorted(received) == list(range(backlog))


async def always_fails(event: FixEvent) -> None:
    raise RuntimeError("downstream is down")


@pytest.mark.parametrize("rows", ["in backoff", "failing again"])
@pytest.mark.parametrize("strategy", ["none", "lease"])
async def test_a_full_batch_it_delivered_nothing_from_waits_for_the_interval(
    engine: Any, strategy: str, rows: str
) -> None:
    """Only a sweep that delivered something, or tried a row for the first
    time, asks for another at once: a full batch of rows still inside their
    backoff, or of rows that all fail again, must not spin the loop or retry
    failures in a tight loop."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(
        store, JsonEventSerializer(), claim_strategy=strategy, claim_batch_size=3, start_loop=False
    )
    _bootstrap_with_listener(always_fails)
    for value in range(3):
        now = datetime.now(UTC)
        if rows == "in backoff":
            pub = _pub(value, always_fails, attempt_count=9, last_attempt_at=now)
        else:
            an_hour_ago = now - timedelta(hours=1)
            pub = _pub(value, always_fails, attempt_count=1, last_attempt_at=an_hour_ago)
        await store.save(pub)

    assert await outbox._sweep(timedelta(0)) is False
    attempts = {pub.attempt_count for pub in await store.find_incomplete(timedelta(0))}
    assert attempts == {9 if rows == "in backoff" else 2}


@pytest.mark.parametrize("strategy", ["none", "lease"])
async def test_only_a_full_batch_it_delivered_asks_for_another_sweep(
    engine: Any, strategy: str
) -> None:
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(
        store, JsonEventSerializer(), claim_strategy=strategy, claim_batch_size=3, start_loop=False
    )
    _bootstrap_with_listener(record)
    old = datetime.now(UTC) - timedelta(minutes=5)
    for value in range(4):
        await store.save(_pub(value, published_at=old + timedelta(seconds=value)))

    assert await outbox._sweep(timedelta(0)) is True
    assert sorted(received) == [0, 1, 2]
    assert await outbox._sweep(timedelta(0)) is False
    assert sorted(received) == [0, 1, 2, 3]


# ---------------------------------------------------------------------------
# Rows waiting on their backoff never fill a sweep's batch
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("strategy", ["lease", "none"])
async def test_rows_waiting_on_their_backoff_do_not_crowd_a_due_row_out_of_the_batch(
    engine: Any, strategy: str
) -> None:
    """Rows that failed 9 times sort by their last attempt, ahead of a row
    published after it, yet their 256 s backoff has minutes to run. They must
    not fill the batch, or the due row waits until they rotate (up to ~5 min)."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(
        store, JsonEventSerializer(), claim_strategy=strategy, claim_batch_size=3, start_loop=False
    )
    _bootstrap_with_listener(record)
    now = datetime.now(UTC)
    for value in range(3):
        await store.save(
            _pub(
                100 + value,
                published_at=now - timedelta(minutes=10),
                attempt_count=9,
                last_attempt_at=now - timedelta(seconds=10 + value),
            )
        )
    await store.save(_pub(1, published_at=now - timedelta(seconds=5)))

    await outbox._sweep(timedelta(0))

    assert received == [1]


@pytest.mark.parametrize("cap", [300.0, 0.5, 1e12, float("inf"), float("nan"), -5.0])
def test_the_store_never_waits_longer_than_the_sweeps_own_backoff(
    cap: float, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Entry ``k - 1`` of the schedule the sweep hands the store is its own
    backoff after ``k`` attempts; a row past the last entry is held to that
    entry, never to more than its own backoff, so the store hides no due row."""
    monkeypatch.setattr(outbox, "_max_retry_backoff_seconds", cap)
    schedule = outbox._backoff_schedule()

    assert 1 <= len(schedule) <= 32
    for attempts in range(1, 80):
        retry = outbox._retry_schedule(_pub(1, attempt_count=attempts))
        assert retry is not None
        if attempts <= len(schedule):
            assert schedule[attempts - 1] == retry[1]
        else:
            assert schedule[-1] <= retry[1]


async def test_backoff_seconds_selects_only_rows_past_their_backoff(engine: Any) -> None:
    """A row attempted k times is due ``backoff_seconds[k - 1]`` after its
    last attempt, the last entry covering every higher count, and a
    never-attempted row is due at once."""
    store = PostgresPublicationStore(engine=engine)
    now = datetime.now(UTC)
    # Hours, not seconds: the store reads its own clock, so a backoff still
    # running here must outlast however slowly the test reaches the query.
    hour = timedelta(hours=1)
    rows = {
        "never attempted": _pub(1),
        "1 attempt, 1 h backoff over": _pub(2, attempt_count=1, last_attempt_at=now - 3 * hour),
        "2 attempts, 2 h backoff running": _pub(3, attempt_count=2, last_attempt_at=now - hour),
        "5 attempts, last backoff over": _pub(4, attempt_count=5, last_attempt_at=now - 10 * hour),
        "5 attempts, last backoff running": _pub(
            5, attempt_count=5, last_attempt_at=now - 2 * hour
        ),
    }
    for pub in rows.values():
        await store.save(pub)
    due = {
        rows[name].id
        for name in (
            "never attempted",
            "1 attempt, 1 h backoff over",
            "5 attempts, last backoff over",
        )
    }
    schedule = [3600.0, 7200.0, 14400.0]

    found = await store.find_incomplete(timedelta(0), backoff_seconds=schedule)
    claimed = await store.claim_batch(
        owner="me",
        batch_size=10,
        lease_seconds=60,
        older_than=timedelta(0),
        backoff_seconds=schedule,
    )

    assert {p.id for p in found} == due
    assert {p.id for p in claimed} == due


# ---------------------------------------------------------------------------
# A retry reports how it went, and leaves another retry's rows alone
# ---------------------------------------------------------------------------


async def fails_on_13(event: FixEvent) -> None:
    if event.value == 13:
        raise RuntimeError("card declined")
    received.append(event.value)


def _retry_store(engine: Any, strategy: str, **options: Any) -> PostgresPublicationStore:
    store = PostgresPublicationStore(engine=engine)
    if strategy == "advisory_lock" and engine.dialect.name != "postgresql":
        _stub_advisory_lock(store)
    outbox.configure(
        store, JsonEventSerializer(), claim_strategy=strategy, start_loop=False, **options
    )
    _bootstrap_with_listener(fails_on_13)
    return store


async def _assert_a_retry_reports_an_attempt_that_failed(engine: Any, strategy: str) -> None:
    """``force_retry`` answered "retried" for every row it attempted, so a
    caller read a listener that raised again, or one no module registers any
    more, as delivered."""
    store = _retry_store(engine, strategy)
    dead = {"attempt_count": 10, "last_error": "boom", "last_attempt_at": datetime.now(UTC)}
    failing, gone = _pub(13, fails_on_13), _pub(1, listener="myapp.gone.on_order")
    dead_failing, dead_fine = _pub(13, fails_on_13, **dead), _pub(2, fails_on_13, **dead)
    for publication in (failing, gone, dead_failing, dead_fine):
        await store.save(publication)

    declined = "RuntimeError: card declined"
    tried, outcome = await outbox._force_retry(failing.id)
    assert tried is not None and (outcome, tried.last_error) == ("failed", declined)
    tried, outcome = await outbox._force_retry(gone.id)
    assert outcome == "failed"
    assert tried is not None and tried.last_error is not None
    assert "no registered listener 'myapp.gone.on_order'" in tried.last_error
    attempts = {pub.id: (outcome, pub.last_error) for pub, outcome in await _retry_all_outcomes()}
    assert attempts == {
        dead_failing.id: ("failed", declined),
        dead_fine.id: ("retried", None),
    }
    assert received == [2]
    stored = await store.find_by_id(dead_failing.id)
    assert stored is not None
    assert (stored.attempt_count, stored.last_error) == (1, declined)


async def _retry_all_outcomes() -> list[tuple[EventPublication, str]]:
    dead = await outbox.list_dead_lettered()
    return [result async for result in outbox._retry_dead_lettered(dead)]


@pytest.mark.parametrize("strategy", ["none", "advisory_lock", "lease"])
async def test_a_retry_reports_an_attempt_that_failed(engine: Any, strategy: str) -> None:
    await _assert_a_retry_reports_an_attempt_that_failed(engine, strategy)


@pytest.mark.integration
@pytest.mark.parametrize("strategy", ["none", "advisory_lock", "lease"])
async def test_a_postgres_retry_reports_an_attempt_that_failed(
    pg_engine: Any, strategy: str
) -> None:
    await _assert_a_retry_reports_an_attempt_that_failed(pg_engine, strategy)


async def _assert_a_second_retry_all_delivers_nothing_again(
    engine: Any, strategy: str, completion_mode: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two ``dead-letter --retry-all`` runs at once list the same rows. The
    second saved each row before it delivered it, which brought back the ones
    the first had delivered and ``delete`` or ``archive`` had removed."""
    store = _retry_store(engine, strategy, completion_mode=completion_mode)
    for value in (1, 2, 13):
        await store.save(_pub(value, fails_on_13, attempt_count=10, last_error="boom"))
    seen_by_both = await outbox.list_dead_lettered()
    assert len(seen_by_both) == 3
    assert await outbox.retry_all_dead_lettered() == 3
    assert sorted(received) == [1, 2]

    async def listed_before_the_first_run_delivered() -> list[EventPublication]:
        return seen_by_both

    monkeypatch.setattr(outbox, "list_dead_lettered", listed_before_the_first_run_delivered)

    assert await outbox.retry_all_dead_lettered() == 0
    assert sorted(received) == [1, 2]
    assert await store.count_open() == 1  # 13 failed once and waits for its sweep


@pytest.mark.parametrize("completion_mode", ["update", "delete", "archive"])
@pytest.mark.parametrize("strategy", ["none", "advisory_lock", "lease"])
async def test_a_second_retry_all_delivers_nothing_again(
    engine: Any, strategy: str, completion_mode: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    await _assert_a_second_retry_all_delivers_nothing_again(
        engine, strategy, completion_mode, monkeypatch
    )


@pytest.mark.integration
@pytest.mark.parametrize("completion_mode", ["delete", "archive"])
async def test_a_second_postgres_retry_all_delivers_nothing_again(
    pg_engine: Any, completion_mode: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    await _assert_a_second_retry_all_delivers_nothing_again(
        pg_engine, "lease", completion_mode, monkeypatch
    )


@pytest.mark.integration
@pytest.mark.parametrize("completion_mode", ["delete", "archive"])
async def test_a_second_mysql_retry_all_delivers_nothing_again(
    mysql_url: str, completion_mode: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with _mysql_engine(mysql_url) as mysql_engine:
        await _assert_a_second_retry_all_delivers_nothing_again(
            mysql_engine, "lease", completion_mode, monkeypatch
        )


async def test_a_retry_leaves_a_dead_row_a_live_claim_holds_past_a_lowered_threshold(
    engine: Any,
) -> None:
    """A row whose count is past a lowered threshold is not flagged while a
    peer still delivers it: the reopen would have released the peer's claim."""
    store = _retry_store(engine, "lease", dead_letter_after_attempts=5)
    row = _pub(1, fails_on_13, attempt_count=7, last_error="boom")
    await PostgresPublicationStore(engine=engine).save(row)
    [held] = await store.claim_batch(
        owner="peer", batch_size=1, lease_seconds=60, older_than=timedelta(0)
    )

    assert await outbox.force_retry(row.id) == "held"

    assert received == []
    assert await store.complete_claim(row.id, held.claim_token or "", "update")


async def _assert_a_retry_takes_over_a_lapsed_claim(engine: Any) -> None:
    """``outbox retry`` left a row whose worker died to the next sweep, and
    said another dispatcher held it, however long ago its lease had lapsed."""
    store = _retry_store(engine, "lease")
    lapsed, live = _pub(1, fails_on_13), _pub(2, fails_on_13)
    for publication, lease in ((lapsed, -1.0), (live, 60.0)):
        await store.save(publication)
        claimed = await store.claim_publication(
            publication.id, owner="a worker", lease_seconds=lease
        )
        assert claimed is not None

    assert await outbox.force_retry(lapsed.id) == "retried"
    assert await outbox.force_retry(live.id) == "held"

    assert received == [1]
    delivered = await store.find_by_id(lapsed.id)
    assert delivered is not None
    assert (delivered.attempt_count, delivered.completed_at is not None) == (0, True)


async def test_a_retry_takes_over_a_lapsed_claim(engine: Any) -> None:
    await _assert_a_retry_takes_over_a_lapsed_claim(engine)


@pytest.mark.integration
async def test_a_retry_takes_over_a_lapsed_postgres_claim(pg_engine: Any) -> None:
    await _assert_a_retry_takes_over_a_lapsed_claim(pg_engine)


@pytest.mark.integration
async def test_a_retry_takes_over_a_lapsed_mysql_claim(mysql_url: str) -> None:
    async with _mysql_engine(mysql_url) as mysql_engine:
        await _assert_a_retry_takes_over_a_lapsed_claim(mysql_engine)


# ---------------------------------------------------------------------------
# Purging with an age past the datetime range
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("older_than", "purged"),
    [
        (timedelta(days=800_000), 0),
        (timedelta.max, 0),
        (timedelta(days=-800_000), 2),
        (timedelta.min, 2),
    ],
)
async def test_purging_with_an_age_past_the_datetime_range_does_not_raise(
    engine: Any, older_than: timedelta, purged: int
) -> None:
    """No row is older than an age that reaches back before year 1, and every
    completed row is older than a negative one past year 9999."""
    store = PostgresPublicationStore(engine=engine)
    done, archived, open_row = _pub(1), _pub(2), _pub(3)
    for pub in (done, archived, open_row):
        await store.save(pub)
    await store.mark_complete(done.id)
    await store.archive(archived.id)

    assert await store.purge_completed(older_than) == purged
    assert await store.count_open() == 1


# ---------------------------------------------------------------------------
# A purge leaves room for publishers
# ---------------------------------------------------------------------------


async def _insert_completed(
    engine: Any, rows: int, row_class: Any = EventPublicationRow, **values: Any
) -> None:
    done = datetime.now(UTC) - timedelta(days=60)
    defaults = {"event_type": "a.B", "payload": b"{}", "listener": "a.c", "attempt_count": 0}
    async with engine.begin() as conn:
        await conn.execute(
            insert(row_class),
            [
                {**defaults, "id": uuid4(), "published_at": done, "completed_at": done, **values}
                for _ in range(rows)
            ],
        )


async def test_a_purge_commits_after_every_few_thousand_rows(engine: Any) -> None:
    """The purge deleted every row in one transaction. On SQLite that held the
    database's one write lock throughout, so publishers waited, and failed with
    "database is locked" after 5 s."""
    store = PostgresPublicationStore(engine=engine)
    await _insert_completed(engine, 5501)
    await _insert_completed(engine, 700, EventPublicationArchiveRow)
    await _insert_completed(engine, 2, completed_at=datetime.now(UTC))
    await store.save(_pub(1))
    uncommitted = largest = 0

    def deleted(conn: Any, cursor: Any, statement: str, *_: Any) -> None:
        nonlocal uncommitted, largest
        if statement.startswith("DELETE"):
            uncommitted += cursor.rowcount
            largest = max(largest, uncommitted)

    def committed(conn: Any) -> None:
        nonlocal uncommitted
        uncommitted = 0

    sa_event.listen(engine.sync_engine, "after_cursor_execute", deleted)
    sa_event.listen(engine.sync_engine, "commit", committed)

    assert await store.purge_completed(timedelta(days=30)) == 6201

    assert 0 < largest <= 5000
    assert uncommitted == 0
    assert await store.count_completed() == 2
    assert await store.count_open() == 1


@pytest.mark.integration
async def test_a_mysql_purge_that_waits_for_a_row_does_not_block_publishers(
    mysql_url: str,
) -> None:
    """The purge's DELETE scanned the whole table, and InnoDB locks what a
    DELETE scans, gaps included. So it blocked every publish until its commit,
    here until the locked row, the last the scan reaches, came free."""
    async with _mysql_engine(mysql_url) as mysql_engine:
        store = PostgresPublicationStore(engine=mysql_engine)
        await _insert_completed(mysql_engine, 4999)
        last = _pub(1, id=UUID(int=2**128 - 1), completed_at=datetime.now(UTC) - timedelta(days=60))
        await store.save(last)
        async with mysql_engine.connect() as holder:
            await holder.execute(
                select(EventPublicationRow.id)
                .where(EventPublicationRow.id == last.id)
                .with_for_update()
            )
            purge = asyncio.create_task(store.purge_completed(timedelta(days=30)))
            await asyncio.sleep(1)
            assert not purge.done()
            for value in range(5):
                await asyncio.wait_for(store.save(_pub(value)), timeout=5)
            await holder.rollback()
        assert await asyncio.wait_for(purge, timeout=30) == 5000
        assert await store.count_open() == 5


@pytest.mark.integration
@pytest.mark.parametrize("backend", ["postgres", "mysql"])
def test_the_outbox_engine_replaces_a_pooled_connection_the_server_closed(
    request: pytest.FixtureRequest, make_fake_app: Any, backend: str
) -> None:
    """A database restart leaves the pool of the engine built from ``outbox_url``
    holding connections the server closed; the next sweep or listing must get a
    live connection instead of failing on a dead one."""
    url = request.getfixturevalue(f"{backend}_url")
    postgres = backend == "postgres"
    make_fake_app({"orders": ""})
    _runtime.configure(package="fakeapp", outbox="postgres", outbox_url=url)
    _runtime.ensure_bootstrapped()
    assert _runtime._owned_outbox is not None
    _, engine = _runtime._owned_outbox

    async def scenario() -> int:
        async with engine.connect() as conn:
            session = (
                await conn.execute(
                    text("SELECT pg_backend_pid()" if postgres else "SELECT CONNECTION_ID()")
                )
            ).scalar_one()
        admin = create_async_engine(url, poolclass=NullPool)
        live = -1
        try:
            async with admin.connect() as conn:
                if postgres:
                    await conn.execute(text("SELECT pg_terminate_backend(:pid)"), {"pid": session})
                else:
                    await conn.execute(text(f"KILL {int(session)}"))
                for _ in range(50):  # the server ends the session just after it is told to
                    live = (
                        await conn.execute(
                            text(
                                "SELECT count(*) FROM pg_stat_activity WHERE pid = :pid"
                                if postgres
                                else "SELECT count(*) FROM information_schema.processlist "
                                "WHERE id = :pid"
                            ),
                            {"pid": session},
                        )
                    ).scalar_one()
                    if live == 0:
                        break
                    # Postgres freezes pg_stat_activity for the rest of a transaction.
                    await conn.rollback()
                    await asyncio.sleep(0.1)
        finally:
            await admin.dispose()
        assert live == 0
        try:
            async with engine.connect() as conn:
                return int((await conn.execute(text("SELECT 1"))).scalar_one())
        finally:
            await engine.dispose()

    assert asyncio.run(scenario()) == 1


async def test_a_delivery_cancelled_after_a_reset_still_releases_its_row(
    engine: Any, caplog: pytest.LogCaptureFixture
) -> None:
    """A test's teardown resets the outbox, then its event loop cancels the
    deliveries still running. Their claims are released, uncharged."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), start_loop=False)
    started = asyncio.Event()

    async def hangs(event: FixEvent) -> None:
        started.set()
        await asyncio.sleep(60)

    _bootstrap_with_listener(hangs)
    pub = _pub(1, hangs)
    await store.save(pub)
    sweep = asyncio.create_task(outbox._sweep(timedelta(0)))
    await asyncio.wait_for(started.wait(), timeout=30)

    outbox._reset_for_testing()
    sweep.cancel()
    with pytest.raises(asyncio.CancelledError):
        await sweep

    assert [r.getMessage() for r in caplog.records if r.name == "modulith.outbox"] == []
    (released,) = await store.claim_batch(
        owner="peer", batch_size=10, lease_seconds=60, older_than=timedelta(0)
    )
    assert (released.id, released.attempt_count) == (pub.id, 0)


@pytest.mark.parametrize("dead_letter_after", [10, 1])
async def test_an_interrupted_delivery_is_logged_with_its_event_and_listener(
    engine: Any, caplog: pytest.LogCaptureFixture, dead_letter_after: int
) -> None:
    """The row of a process that died inside its listener is charged by the
    next claim, whose log line is all that names what was interrupted."""
    store = PostgresPublicationStore(engine=engine, dead_letter_after_attempts=dead_letter_after)
    pub = _pub(1)
    await store.save(pub)
    assert await store.claim_publication(pub.id, owner="died", lease_seconds=-1.0) is not None

    claimed = await store.claim_batch(
        owner="peer", batch_size=10, lease_seconds=60, older_than=timedelta(0)
    )

    (line,) = [r for r in caplog.records if "delivery interrupted" in r.getMessage()]
    assert f"(event {pub.event_type}, listener {pub.listener})" in line.getMessage()
    if dead_letter_after == 1:
        assert claimed == []
        assert line.levelno == logging.ERROR
        assert f"modulith outbox retry {pub.id}" in line.getMessage()
    else:
        assert [(p.id, p.attempt_count) for p in claimed] == [(pub.id, 1)]
        assert line.levelno == logging.WARNING


@pytest.mark.parametrize("strategy", ["lease", "none"])
async def test_a_retry_of_a_dead_letter_another_retry_took_reports_it_held(
    engine: Any, strategy: str
) -> None:
    """Between a retry's read of a dead letter and its reopen, another retry
    can take the row; delivering it here too would deliver it twice."""
    store = _retry_store(engine, strategy)
    dead = _pub(1, fails_on_13, attempt_count=10, last_error="boom")
    await store.save(dead)
    real_find = store.find_by_id

    async def find_then_lose_the_race(publication_id: UUID) -> EventPublication | None:
        found = await real_find(publication_id)
        assert await store.reopen(publication_id)
        return found

    store.find_by_id = find_then_lose_the_race  # type: ignore[method-assign]

    assert await outbox.force_retry(dead.id) == "held"
    assert received == []
