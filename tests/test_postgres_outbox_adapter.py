"""Regression tests for the Postgres outbox adapter.

Each test's docstring states the contract it pins. The
adapter is portable SQLAlchemy 2.0, so these run against aiosqlite (no Docker)
— a tmp-file DB with per-session connections (see the ``engine`` fixture for
why NOT StaticPool + :memory:). Async/timing behavior is synchronized with
events and bounded DB polls, never with bare sleeps.
"""

from __future__ import annotations

import asyncio
import contextlib
import contextvars
import gc
import importlib.util
import json
import logging
import os
import signal
import threading
import warnings
import weakref
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, TypeVarTuple, Unpack, cast
from uuid import UUID, uuid4

import httpx
import pytest
from fastapi import BackgroundTasks, Depends, FastAPI
from sqlalchemy import event as sa_event
from sqlalchemy import func, select, text, update
from sqlalchemy.engine import Engine
from sqlalchemy.exc import OperationalError, SAWarning
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import Session
from sqlalchemy.pool import (
    AssertionPool,
    AsyncAdaptedQueuePool,
    NullPool,
    SingletonThreadPool,
    StaticPool,
)

from modulith import EventPublication, event, publish
from modulith.adapters import postgres_outbox
from modulith.adapters.postgres_outbox import (
    Base,
    EventPublicationArchiveRow,
    EventPublicationRow,
    PostgresPublicationStore,
    bind_session,
    unbind_session,
)
from modulith.builtin import outbox
from modulith.config import ConfigurationError
from modulith.runtime import _runtime
from modulith.serializers import JsonEventSerializer


@event
@dataclass(frozen=True)
class G04Event:
    value: int


received: list[int] = []


async def record(event: G04Event) -> None:
    received.append(event.value)


@pytest.fixture
async def engine(tmp_path: Path) -> Any:
    """A file-backed aiosqlite engine with one connection PER session (NullPool).

    Deliberately NOT StaticPool + ``sqlite+aiosqlite://``: that hands every
    session the same single DBAPI connection, and SQLite has exactly one
    transaction per connection — so under real concurrency (this file starts
    the retry loop) one session's close (ROLLBACK) clobbered another session's
    in-flight INSERT->COMMIT, a topology impossible on per-connection Postgres.
    See test_concurrent_reader_close_does_not_roll_back_inflight_save for the
    deterministic repro of the retry-loop flake this caused.
    A tmp-file DB also survives connection invalidation (a StaticPool reconnect
    produced a brand-new empty :memory: database mid-test)."""
    eng = create_async_engine(
        f"sqlite+aiosqlite:///{tmp_path / 'g04.db'}",
        poolclass=NullPool,
    )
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


def _bootstrap_with_listener(handler: Any) -> None:
    _runtime.configure(package="g04test", auto_discover=False)
    _runtime.ensure_bootstrapped()
    assert _runtime.event_bus is not None
    _runtime.event_bus.register(G04Event, handler)


def _pub(value: int, handler: Any = record, **overrides: Any) -> EventPublication:
    serializer = JsonEventSerializer()
    defaults: dict[str, Any] = dict(
        id=uuid4(),
        payload=serializer.serialize(G04Event(value=value)),
        event_type=f"{G04Event.__module__}.{G04Event.__qualname__}",
        listener=outbox._listener_id(handler),
        published_at=datetime.now(UTC),
    )
    defaults.update(overrides)
    return EventPublication(**defaults)


# ---------------------------------------------------------------------------
# Pending publications must never be dropped silently
# ---------------------------------------------------------------------------


async def test_after_commit_with_pending_but_no_store_warns_loudly(engine: Any, caplog) -> None:
    """Publications queued on session.info while no store is active
    were silently discarded by the after-commit hook (bare early return, zero
    log output) — unlike the no-running-loop branch, which warns. The committed
    row is durable and recoverable by a later store's retry sweep, but the
    dropped dispatch must be observable."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), start_loop=False)
    _bootstrap_with_listener(record)

    sessionmaker = async_sessionmaker(engine)
    async with sessionmaker() as session:
        token = bind_session(session)
        try:
            pub = _pub(1)
            await store.save(pub)
            # Simulate the dispose()-during-shutdown race: the store is
            # deactivated after save() queued the id but before this session
            # committed, while the after-commit hook is still registered.
            postgres_outbox._active_store = None
            with caplog.at_level(logging.WARNING, logger="modulith.adapters.postgres"):
                await session.commit()
        finally:
            outbox._current_session.reset(token)

    assert any(
        "no active" in r.getMessage() and r.levelno >= logging.WARNING for r in caplog.records
    ), f"expected a loud warning about the dropped dispatch, got: {caplog.records}"
    assert received == []  # nothing dispatched...
    # ...but the publication is durably committed and sweep-recoverable.
    found = await store.find_incomplete(timedelta(0))
    assert [p.id for p in found] == [pub.id]


# ---------------------------------------------------------------------------
# Retry-loop-driven failures must advance attempt_count in the DB
# ---------------------------------------------------------------------------


async def test_retry_loop_driven_failures_advance_attempt_count_in_db(engine: Any) -> None:
    """The retry task copies the creating call site's contextvars;
    when it is (re)created while a request session is bound, save() inside a
    retry-driven _record_failure read that frozen, closed session and enlisted
    the bookkeeping row there — never committed, so attempt_count stayed stuck
    in the DB, backoff never grew, and dead-lettering could never fire. The
    retry task must run session-less so failure re-saves take the
    standalone-commit path and attempt_count really advances."""
    fail_count = 0

    async def always_fails(event: G04Event) -> None:
        nonlocal fail_count
        fail_count += 1
        raise RuntimeError("permanent listener failure")

    _bootstrap_with_listener(always_fails)
    store = PostgresPublicationStore(engine=engine)

    sessionmaker = async_sessionmaker(engine)
    async with sessionmaker() as session:
        token = bind_session(session)
        try:
            # The retry task is created while this request session is bound —
            # the exact precondition that froze the session into its context.
            outbox.configure(
                store,
                JsonEventSerializer(),
                retry_interval_seconds=0.05,
                retry_stale_seconds=0.0,
                start_loop=True,
            )
        finally:
            outbox._current_session.reset(token)

    # A committed-but-undelivered row: the crash sweep + retry sweeps must
    # dispatch it, fail, and durably record each attempt.
    await store.save(_pub(9, always_fails))

    async def db_attempts() -> int:
        found = await store.find_incomplete(timedelta(0))
        return found[0].attempt_count if found else 0

    loop = asyncio.get_running_loop()
    deadline = loop.time() + 60.0
    while loop.time() < deadline and await db_attempts() < 2:
        await asyncio.sleep(0.02)

    await outbox.shutdown()
    assert fail_count >= 2, "retry loop never re-dispatched the failing publication"
    assert await db_attempts() >= 2, (
        "retry-loop-driven failures were not persisted: attempt_count is stuck, "
        "so backoff and dead-lettering can never engage"
    )


# ---------------------------------------------------------------------------
# Concurrent session close must not clobber an in-flight save
# ---------------------------------------------------------------------------


async def test_concurrent_reader_close_does_not_roll_back_inflight_save(engine: Any) -> None:
    """Regression for the ~7%-under-load flake in
    test_retry_loop_driven_failures_advance_attempt_count_in_db:
    the old engine fixture (StaticPool + ``sqlite+aiosqlite://``) handed EVERY
    session the same single DBAPI connection, and SQLite has exactly one
    transaction per connection. When the retry loop's crash-sweep read session
    closed (Session close issues ROLLBACK) inside a standalone ``save()``'s
    INSERT->COMMIT await gap, it rolled back the in-flight INSERT on the shared
    connection; save's COMMIT then no-opped and returned success, the row never
    existed, and attempt_count stayed 0 forever (``assert 0 >= 2``). Impossible
    on real Postgres, where each session has its own connection — so the
    fixture must give sessions independent connections too.

    This test forces the racing interleave deterministically: ``commit()`` is
    widened to flush -> wait -> commit (exposing the natural await gap, same
    barrier technique as the g03 race tests) while a sweep-shaped reader
    session closes inside the gap. The really-saved row must survive."""
    store = PostgresPublicationStore(engine=engine)
    insert_flushed = asyncio.Event()
    reader_closed = asyncio.Event()

    class GapCommitSession(AsyncSession):
        async def commit(self) -> None:
            await self.flush()  # INSERT hits the connection, inside the open tx
            insert_flushed.set()
            await reader_closed.wait()  # the sweep-shaped reader closes here
            await super().commit()

    store._sessionmaker = cast(
        "async_sessionmaker[AsyncSession]",
        async_sessionmaker(engine, class_=GapCommitSession, expire_on_commit=False),
    )
    plain_sessionmaker = async_sessionmaker(engine)

    async def sweep_like_reader() -> None:
        # Mirrors _retry_loop's crash sweep -> store.find_incomplete: a
        # read-only session whose exit closes it (ROLLBACK on its connection).
        async with plain_sessionmaker() as s:
            await s.execute(select(EventPublicationRow))
            await insert_flushed.wait()  # close AFTER the INSERT, BEFORE COMMIT
        reader_closed.set()

    reader = asyncio.create_task(sweep_like_reader())
    pub = _pub(11)
    await store.save(pub)  # the REAL standalone insert+commit path
    await reader

    found = await store.find_incomplete(timedelta(0))
    assert [p.id for p in found] == [pub.id], (
        "a concurrent session close rolled back the in-flight standalone save(): "
        "the row vanished without any error, so retry bookkeeping can never engage"
    )
    await store.dispose()


# ---------------------------------------------------------------------------
# A retrying backlog must not starve newer publications forever
# ---------------------------------------------------------------------------


async def test_find_incomplete_rotates_past_retrying_backlog(engine: Any) -> None:
    """find_incomplete's LIMIT 100 + raw published_at ordering let a
    backlog of >100 legitimately-retrying rows occupy the window on every
    sweep forever (retries never change published_at), so newer publications
    were never surfaced. Ordering by the last attempt instead (falling back to
    published_at for never-attempted rows) rotates attempted rows to the back
    of the queue, so the whole backlog — including fresh rows — is surfaced
    within a bounded number of sweeps."""
    store = PostgresPublicationStore(engine=engine)
    base = datetime.now(UTC) - timedelta(hours=2)

    # 120 old rows already under retry (attempt_count 1, still retryable).
    stuck = [
        _pub(
            i,
            published_at=base + timedelta(seconds=i),
            attempt_count=1,
            last_attempt_at=base + timedelta(seconds=i),
        )
        for i in range(120)
    ]
    for p in stuck:
        await store.save(p)
    # 5 newer, healthy publications behind the backlog.
    fresh = [_pub(1000 + i, published_at=base + timedelta(minutes=30 + i)) for i in range(5)]
    for p in fresh:
        await store.save(p)
    fresh_ids = {p.id for p in fresh}

    surfaced: set[Any] = set()
    for _ in range(3):  # three simulated retry sweeps
        batch = await store.find_incomplete(timedelta(0))
        assert len(batch) == 100  # the window stays full
        surfaced |= {p.id for p in batch}
        for p in batch:  # mirror _record_failure for every attempted row
            p.attempt_count += 1
            p.last_attempt_at = datetime.now(UTC)
            await store.save(p)

    assert fresh_ids <= surfaced, (
        f"newer publications starved behind the retrying backlog: "
        f"{len(fresh_ids - surfaced)} of {len(fresh_ids)} never surfaced in 3 sweeps"
    )


# ---------------------------------------------------------------------------
# Out-of-order dispose must not resurrect a disposed store
# ---------------------------------------------------------------------------


async def test_out_of_order_dispose_does_not_resurrect_disposed_store(engine: Any) -> None:
    """dispose() restored ``_active_store`` from a single
    ``_prev_store`` back-pointer, which only unwinds correctly in strict LIFO
    order. Disposing first-then-second (creation order) resurrected the
    already-disposed first store — possibly with a closed engine — as the live
    after-commit dispatch target, and left the global hook installed forever."""
    first = PostgresPublicationStore(engine=engine)
    second = PostgresPublicationStore(engine=engine)
    assert postgres_outbox._active_store is second

    await first.dispose()  # out of creation order: first goes first
    assert postgres_outbox._active_store is second  # routing unaffected

    await second.dispose()
    # No live store remains: the disposed `first` must NOT be resurrected as
    # the dispatch target, and the global hook must be unregistered.
    assert postgres_outbox._active_store is None
    assert postgres_outbox._hook_installed is False


# ---------------------------------------------------------------------------
# save() must accept a bound plain (sync) SQLAlchemy Session
# ---------------------------------------------------------------------------


def test_save_with_bound_sync_session_persists_and_defers_to_sweep(tmp_path) -> None:
    """save() unconditionally accessed ``session.sync_session.info``
    — an AsyncSession-only attribute — so binding the plain (sync) Session the
    degraded no-running-loop path is documented for crashed with a confusing
    AttributeError. The real save() must enlist the row and queue the pending
    id on a sync session too; the commit (no running loop) then takes the
    warning branch and the retry sweep recovers the committed row."""
    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session as SyncSession

    db = tmp_path / "syncsave.db"
    sync_engine = create_engine(f"sqlite:///{db}")
    Base.metadata.create_all(sync_engine)
    engine = create_async_engine(f"sqlite+aiosqlite:///{db}")
    store = PostgresPublicationStore(engine=engine)
    pub = _pub(21)

    with SyncSession(sync_engine) as session:
        token = bind_session(session)
        try:
            # The REAL save(), not hand-rolled session.info bookkeeping —
            # this is exactly the access that raised AttributeError.
            asyncio.run(store.save(pub))
            assert session.info.get("_modulith_pending") == [pub.id]
            session.commit()  # fires after_commit with NO running loop
        finally:
            outbox._current_session.reset(token)

    # The committed row is durable and recoverable by the retry sweep.
    found = asyncio.run(store.find_incomplete(timedelta(0)))
    assert [p.id for p in found] == [pub.id]
    asyncio.run(store.dispose())
    asyncio.run(engine.dispose())
    sync_engine.dispose()


# ---------------------------------------------------------------------------
# _reset_for_testing must not leak in-flight dispatch tasks
# ---------------------------------------------------------------------------


async def test_reset_for_testing_cancels_inflight_dispatch_tasks(engine: Any) -> None:
    """postgres_outbox._reset_for_testing() cleared the module
    globals but left in-flight after-commit dispatch tasks running on the
    orphaned store. Once the sibling outbox._reset_for_testing() nulled the
    plugin's _store, the orphaned task resumed against torn-down module state
    and crashed with an AssertionError swallowed by _dispatch_after_commit's
    bare except — the publication was left incomplete forever with nothing
    surfaced. The reset must cancel the tracked tasks instead."""
    release = asyncio.Event()
    started = asyncio.Event()

    async def blocked(event: G04Event) -> None:
        started.set()
        await release.wait()  # held in flight until the test decides

    _bootstrap_with_listener(blocked)
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), start_loop=False)

    sessionmaker = async_sessionmaker(engine)
    async with sessionmaker() as session:
        token = bind_session(session)
        try:
            await store.save(_pub(3, blocked))
            await session.commit()  # schedules the after-commit dispatch task
        finally:
            outbox._current_session.reset(token)

    await asyncio.wait_for(started.wait(), timeout=60)  # listener is in flight
    (task,) = store._inflight

    # Exactly the fixture-teardown order used across the suite.
    outbox._reset_for_testing()
    postgres_outbox._reset_for_testing()

    done, _pending = await asyncio.wait({task}, timeout=60)
    assert task in done, (
        "in-flight dispatch task leaked past _reset_for_testing and is still "
        "running against torn-down module state"
    )
    assert task.cancelled()


# ---------------------------------------------------------------------------
# wait_for_dispatch() must be cross-loop safe
# ---------------------------------------------------------------------------


async def test_wait_for_dispatch_is_cross_loop_safe(engine: Any) -> None:
    """wait_for_dispatch() handed a foreign-loop Task straight to
    asyncio.gather() and crashed with "Task ... attached to a different
    loop" — _schedule_after_commit_dispatch creates the after-commit task on
    whatever loop is running at commit time, which can be sync.py's
    persistent daemon-thread loop, while Runtime.shutdown() awaits
    wait_for_dispatch() from the app's main loop. The sibling
    modulith.builtin.outbox.shutdown() already guards its own cross-loop task
    by polling task.done() instead of awaiting/gathering it directly;
    wait_for_dispatch() must drain a foreign-loop task the same way."""
    store = PostgresPublicationStore(engine=engine)

    foreign_loop = asyncio.new_event_loop()
    thread = threading.Thread(target=foreign_loop.run_forever, daemon=True)
    thread.start()

    completed = threading.Event()

    async def foreign_work() -> None:
        await asyncio.sleep(0.05)
        completed.set()

    created = threading.Event()
    holder: list[asyncio.Task[None]] = []

    def _create_on_foreign_loop() -> None:
        task = foreign_loop.create_task(foreign_work())
        task.add_done_callback(store._inflight.discard)
        holder.append(task)
        created.set()

    foreign_loop.call_soon_threadsafe(_create_on_foreign_loop)
    assert created.wait(timeout=60), "failed to schedule the foreign-loop task"
    store._inflight.add(holder[0])

    try:
        await asyncio.wait_for(store.wait_for_dispatch(), timeout=60)
    finally:
        foreign_loop.call_soon_threadsafe(foreign_loop.stop)
        thread.join(timeout=60)
        foreign_loop.close()

    assert completed.is_set(), "wait_for_dispatch returned before the foreign-loop task finished"
    assert store._inflight == set()


async def test_wait_for_dispatch_returns_when_a_finished_task_awaits_its_done_callback(
    engine: Any,
) -> None:
    """A task leaves _inflight through a done callback, which the loop runs
    one step after the task finishes. wait_for_dispatch() entered in between
    found the finished task still in flight. On Python 3.12+ asyncio.gather()
    over finished tasks completes without yielding, so the loop never got to
    run the callback: wait_for_dispatch() spun forever and blocked its event
    loop, and Runtime.shutdown() hung."""
    store = PostgresPublicationStore(engine=engine)

    async def drain_right_after_a_task_finishes() -> None:
        async def finished() -> None:
            return None

        task = asyncio.get_running_loop().create_task(finished())
        store._inflight.add(task)
        task.add_done_callback(store._inflight.discard)
        await asyncio.sleep(0)  # the task finishes; its done callback is queued behind this step
        assert task.done() and task in store._inflight
        await store.wait_for_dispatch()

    outcome: list[BaseException | None] = []

    def drain() -> None:
        try:
            asyncio.run(drain_right_after_a_task_finishes())
        except BaseException as exc:
            outcome.append(exc)
        else:
            outcome.append(None)

    # A spin that never yields cannot be timed out from its own loop.
    thread = threading.Thread(target=drain, daemon=True)
    thread.start()
    thread.join(timeout=5)

    assert not thread.is_alive(), "wait_for_dispatch() spun without yielding to its event loop"
    assert outcome == [None]
    assert store._inflight == set()


async def test_wait_for_dispatch_stops_waiting_for_a_task_whose_loop_closed(
    engine: Any, caplog: pytest.LogCaptureFixture
) -> None:
    """sync._run_nested_dispatch closes its loop without cancelling the tasks
    still on it, so an after-commit task started there never takes another
    step. wait_for_dispatch() polled such a task forever. It drops the task
    with a warning instead, as outbox.shutdown() does for a stranded retry
    task; the publication stays incomplete for the retry sweep."""
    store = PostgresPublicationStore(engine=engine)
    foreign_loop = asyncio.new_event_loop()
    started = threading.Event()

    async def blocked() -> None:
        started.set()
        await asyncio.get_running_loop().create_future()

    def create_blocked_task() -> None:
        task = foreign_loop.create_task(blocked())
        # Pending forever by construction; asyncio would log that when the task is collected.
        task._log_destroy_pending = False  # type: ignore[attr-defined]
        store._inflight.add(task)
        task.add_done_callback(store._inflight.discard)

    thread = threading.Thread(target=foreign_loop.run_forever)
    thread.start()
    foreign_loop.call_soon_threadsafe(create_blocked_task)
    assert started.wait(timeout=60), "the foreign-loop task never started"

    with caplog.at_level(logging.WARNING, logger="modulith.adapters.postgres"):
        waiting = asyncio.create_task(store.wait_for_dispatch())
        await asyncio.sleep(0)  # wait_for_dispatch() starts polling the foreign task
        await asyncio.sleep(0)
        foreign_loop.call_soon_threadsafe(foreign_loop.stop)
        thread.join(timeout=60)
        foreign_loop.close()
        await asyncio.wait_for(waiting, timeout=60)

    assert store._inflight == set()
    assert any("closed event loop" in r.getMessage() for r in caplog.records), caplog.records


# ---------------------------------------------------------------------------
# Non-UTC-aware timestamps must round-trip as the same instant
# ---------------------------------------------------------------------------


async def test_non_utc_aware_timestamps_round_trip_as_same_instant(engine: Any) -> None:
    """On the SQLite dialect the driver stores the wall-clock digits
    and drops the offset; _aware() then reattached UTC on read, silently
    shifting any non-UTC-aware published_at/last_attempt_at/completed_at by its
    offset (10:00+05:00 came back as 10:00+00:00 — a 5-hour corruption).
    Normalizing to UTC on WRITE makes the read-side
    assumption hold on every dialect."""
    store = PostgresPublicationStore(engine=engine)
    plus5 = timezone(timedelta(hours=5))
    published = datetime(2026, 1, 1, 10, 0, tzinfo=plus5)  # == 05:00:00 UTC
    attempted = datetime(2026, 1, 1, 11, 30, tzinfo=plus5)  # == 06:30:00 UTC
    pub = _pub(1, published_at=published, attempt_count=1, last_attempt_at=attempted)
    await store.save(pub)

    (found,) = await store.find_incomplete(timedelta(0))
    # Aware datetimes compare by instant: same moment, regardless of offset.
    assert found.published_at == published, (
        f"published_at corrupted: {found.published_at!r} != {published!r} "
        f"({published.astimezone(UTC)!r} as a UTC instant)"
    )
    assert found.last_attempt_at == attempted

    # completed_at takes the same write path via the standalone upsert.
    completed = datetime(2026, 1, 2, 9, 0, tzinfo=plus5)
    done_pub = _pub(2, completed_at=completed)
    await store.save(done_pub)
    sessionmaker = async_sessionmaker(engine)
    async with sessionmaker() as s:
        from modulith.adapters.postgres_outbox import EventPublicationRow

        row = await s.get(EventPublicationRow, done_pub.id)
        assert row is not None and row.completed_at is not None
        stored = (
            row.completed_at if row.completed_at.tzinfo else row.completed_at.replace(tzinfo=UTC)
        )
        assert stored == completed


# ---------------------------------------------------------------------------
# status() must count archived publications as completed
# ---------------------------------------------------------------------------


async def test_status_counts_archived_publications_as_completed(engine: Any) -> None:
    """Under completion_mode='archive', a delivered publication's row moves
    out of the primary table (see PostgresPublicationStore.archive), so
    count_completed() alone reports zero forever. status() must also read
    count_archived() to report the true completed total."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), completion_mode="archive", start_loop=False)
    _bootstrap_with_listener(record)

    pubs = [_pub(i) for i in range(3)]
    for pub in pubs:
        await store.save(pub)
    for pub in pubs:
        await outbox._dispatch_publication(pub)

    assert received == [0, 1, 2]
    status = await outbox.status()

    assert status["completed"] == 3
    assert status["incomplete"] == 0


# ---------------------------------------------------------------------------
# trace_context is stored with the publication and survives every read path
# ---------------------------------------------------------------------------

_TRACEPARENT = {"traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}


async def _archived(engine: Any, publication_id: Any) -> Any:
    from modulith.adapters.postgres_outbox import EventPublicationArchiveRow

    async with async_sessionmaker(engine)() as s:
        return await s.get(EventPublicationArchiveRow, publication_id)


async def test_publication_without_trace_context_reads_back_none(engine: Any) -> None:
    store = PostgresPublicationStore(engine=engine)
    pub = _pub(1)
    await store.save(pub)

    found = await store.find_by_id(pub.id)
    assert found is not None
    assert found.trace_context is None


async def test_trace_context_survives_save_and_claim_batch(engine: Any) -> None:
    store = PostgresPublicationStore(engine=engine)
    pub = _pub(1, trace_context=_TRACEPARENT)
    await store.save(pub)

    [claimed] = await store.claim_batch(
        owner="sweeper", batch_size=10, lease_seconds=60, older_than=timedelta(0)
    )
    assert claimed.trace_context == _TRACEPARENT


async def test_trace_context_survives_find_dead_lettered(engine: Any) -> None:
    store = PostgresPublicationStore(engine=engine, dead_letter_after_attempts=3)
    pub = _pub(1, trace_context=_TRACEPARENT, attempt_count=3)
    await store.save(pub)

    [dead] = await store.find_dead_lettered()
    assert dead.trace_context == _TRACEPARENT


async def test_trace_context_survives_archive(engine: Any) -> None:
    store = PostgresPublicationStore(engine=engine)
    pub = _pub(1, trace_context=_TRACEPARENT)
    await store.save(pub)

    await store.archive(pub.id)

    archived = await _archived(engine, pub.id)
    assert archived is not None
    assert json.loads(archived.trace_context) == _TRACEPARENT


async def test_trace_context_survives_a_fenced_archive_completion(engine: Any) -> None:
    store = PostgresPublicationStore(engine=engine)
    pub = _pub(1, trace_context=_TRACEPARENT)
    await store.save(pub)
    [claimed] = await store.claim_batch(
        owner="sweeper", batch_size=10, lease_seconds=60, older_than=timedelta(0)
    )
    assert claimed.claim_token is not None

    assert await store.complete_claim(pub.id, claimed.claim_token, "archive") is True

    archived = await _archived(engine, pub.id)
    assert archived is not None
    assert json.loads(archived.trace_context) == _TRACEPARENT


async def test_archiving_a_publication_without_trace_context_keeps_it_null(engine: Any) -> None:
    store = PostgresPublicationStore(engine=engine)
    pub = _pub(1)
    await store.save(pub)

    await store.archive(pub.id)

    archived = await _archived(engine, pub.id)
    assert archived is not None
    assert archived.trace_context is None


# ---------------------------------------------------------------------------
# Missing SQLAlchemy must fail with an actionable ImportError
# ---------------------------------------------------------------------------


def test_missing_sqlalchemy_raises_helpful_import_error() -> None:
    """postgres_outbox imports sqlalchemy at module level with no
    guard (unlike redis_broker's lazy import / cli.py's try-except), so a base
    install importing it got a bare 'No module named sqlalchemy'. The import
    must fail with an ImportError that names the ``modupy[postgres]`` extra.
    Run in a subprocess with sqlalchemy blocked, since this venv has it."""
    import subprocess
    import sys
    import textwrap

    code = textwrap.dedent(
        """
        import builtins
        import sys

        real_import = builtins.__import__

        def block_sqlalchemy(name, *args, **kwargs):
            if name == "sqlalchemy" or name.startswith("sqlalchemy."):
                raise ImportError(f"No module named {name!r}")
            return real_import(name, *args, **kwargs)

        builtins.__import__ = block_sqlalchemy
        try:
            import modulith.adapters.postgres_outbox
        except ImportError as exc:
            assert "modupy[postgres]" in str(exc), f"unhelpful message: {exc}"
            sys.exit(0)
        sys.exit(1)  # imported despite sqlalchemy being unavailable?!
        """
    )
    proc = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=60)
    assert proc.returncode == 0, f"stdout={proc.stdout!r}\nstderr={proc.stderr!r}"


# ---------------------------------------------------------------------------
# Cross-event-loop engine usage: warn once, never raise
# ---------------------------------------------------------------------------


def _run_on_new_loop(coro_factory: Any) -> None:
    loop = asyncio.new_event_loop()
    try:
        loop.run_until_complete(coro_factory())
    finally:
        loop.close()


_CROSS_LOOP_MSG = "bound to a different event loop"


async def test_store_used_from_two_loops_warns_once(engine: Any, caplog) -> None:
    store = PostgresPublicationStore(engine=engine)
    try:
        with caplog.at_level(logging.WARNING, logger="modulith.adapters.postgres"):
            await store.count_open()

            thread = threading.Thread(target=_run_on_new_loop, args=(store.count_open,))
            thread.start()
            thread.join(timeout=10)
            assert not thread.is_alive()

        warnings = [r for r in caplog.records if _CROSS_LOOP_MSG in r.getMessage()]
        assert len(warnings) == 1, f"expected exactly one cross-loop warning, got: {caplog.records}"
    finally:
        await store.dispose()


async def test_store_used_twice_same_loop_logs_nothing(engine: Any, caplog) -> None:
    store = PostgresPublicationStore(engine=engine)
    try:
        with caplog.at_level(logging.WARNING, logger="modulith.adapters.postgres"):
            await store.count_open()
            await store.count_open()

        warnings = [r for r in caplog.records if _CROSS_LOOP_MSG in r.getMessage()]
        assert warnings == []
    finally:
        await store.dispose()


async def test_store_cross_loop_warning_fires_once_per_instance(engine: Any, caplog) -> None:
    store = PostgresPublicationStore(engine=engine)
    try:
        with caplog.at_level(logging.WARNING, logger="modulith.adapters.postgres"):
            await store.count_open()
            for _ in range(2):
                thread = threading.Thread(target=_run_on_new_loop, args=(store.count_open,))
                thread.start()
                thread.join(timeout=10)
                assert not thread.is_alive()

        warnings = [r for r in caplog.records if _CROSS_LOOP_MSG in r.getMessage()]
        assert len(warnings) == 1, f"expected exactly one cross-loop warning, got: {caplog.records}"
    finally:
        await store.dispose()


async def test_cross_loop_warning_survives_the_first_loop_being_collected(
    engine: Any, caplog: pytest.LogCaptureFixture
) -> None:
    """The reference to the loop that first used the store dies with that
    loop. A call from a new loop then still reaches the store's connections
    from a loop that did not open them, so it warns, and the store tracks the
    new loop from then on."""
    store = PostgresPublicationStore(engine=engine)
    try:
        thread = threading.Thread(target=_run_on_new_loop, args=(store.count_open,))
        thread.start()
        thread.join(timeout=10)
        assert not thread.is_alive()
        gc.collect()
        assert store._used_loop_ref is not None
        assert store._used_loop_ref() is None

        with caplog.at_level(logging.WARNING, logger="modulith.adapters.postgres"):
            await store.count_open()
            await store.count_open()

        warnings = [r for r in caplog.records if _CROSS_LOOP_MSG in r.getMessage()]
        assert len(warnings) == 1, f"expected exactly one cross-loop warning, got: {caplog.records}"
        assert store._used_loop_ref is not None
        assert store._used_loop_ref() is asyncio.get_running_loop()
    finally:
        await store.dispose()


_UNREACHABLE_ASYNCPG = "postgresql+asyncpg://user:pw@127.0.0.1:1/db"


def _start_loop_on_a_thread() -> tuple[asyncio.AbstractEventLoop, threading.Thread]:
    loop = asyncio.new_event_loop()
    thread = threading.Thread(target=loop.run_forever, daemon=True)
    thread.start()
    return loop, thread


def _stop_loop_on_a_thread(loop: asyncio.AbstractEventLoop, thread: threading.Thread) -> None:
    loop.call_soon_threadsafe(loop.stop)
    thread.join(timeout=10)
    assert not thread.is_alive()
    loop.close()


def _run_on_a_thread(loop: asyncio.AbstractEventLoop, coro: Any) -> Any:
    """Run ``loop`` on a thread of its own until ``coro`` is done, and leave it
    stopped but not closed."""
    box: list[Any] = []

    def run() -> None:
        try:
            box.append(loop.run_until_complete(coro))
        except BaseException as exc:
            box.append(exc)

    thread = threading.Thread(target=run)
    thread.start()
    thread.join(timeout=30)
    assert not thread.is_alive()
    if isinstance(box[0], BaseException):
        raise box[0]
    return box[0]


def _store_pool_listeners(store: PostgresPublicationStore) -> list[tuple[str, Any]]:
    return [
        ("checkout", store._keep_to_own_loop),
        ("checkin", store._mark_checked_in),
        ("close", store._close_on_its_loop),
    ]


def _record_handovers(engine: AsyncEngine) -> list[Any]:
    """Every connection the pool hands to a loop other than the one that
    opened it. Call it after the store exists and before the engine opens a
    connection: its checkout listener then runs after the store's and sees
    only what the store let through."""
    handed: list[Any] = []

    def tag(dbapi_connection: Any, record: Any) -> None:
        record.info["test_opener"] = weakref.ref(asyncio.get_running_loop())

    def check(dbapi_connection: Any, record: Any, proxy: Any) -> None:
        if record.info["test_opener"]() is not asyncio.get_running_loop():
            handed.append(dbapi_connection)

    sa_event.listen(engine.sync_engine, "connect", tag)
    sa_event.listen(engine.sync_engine, "checkout", check)
    return handed


def _is_closed(driver_connection: Any) -> bool:
    if hasattr(driver_connection, "is_closed"):  # asyncpg
        return bool(driver_connection.is_closed())
    return bool(driver_connection.closed)  # aiomysql


@pytest.mark.parametrize(
    "url",
    [
        "postgresql+asyncpg://user:pw@127.0.0.1:1/db",
        "mysql+aiomysql://user:pw@127.0.0.1:1/db",
        "postgresql+psycopg://user:pw@127.0.0.1:1/db",
    ],
)
async def test_a_loop_with_no_connection_in_the_pool_refuses_no_call(url: str) -> None:
    """A loop that called the store, stopped, and now runs again for work that
    never touches the database has no connection in the pool to protect:
    nothing listens on port 1, so no call ever got one. Store calls from
    another loop while it runs go ahead and fail to connect, as they would
    with no other loop."""
    from sqlalchemy.engine import make_url

    pytest.importorskip(make_url(url).get_driver_name())
    engine = create_async_engine(url)
    store = PostgresPublicationStore(engine=engine)
    calls: list[Any] = [store.count_open]
    if store.supports_advisory_lock:
        calls.append(lambda: store.try_lock_publication(uuid4()))
    helper = asyncio.new_event_loop()
    with contextlib.suppress(OSError, OperationalError):
        _run_on_a_thread(helper, store.count_open())
    thread = threading.Thread(target=helper.run_forever, daemon=True)
    thread.start()
    try:
        await asyncio.wrap_future(asyncio.run_coroutine_threadsafe(asyncio.sleep(0), helper))
        for call in calls:
            with pytest.raises((OSError, OperationalError)):
                await call()
    finally:
        _stop_loop_on_a_thread(helper, thread)
        await store.dispose()
        await engine.dispose()
    for name, listener in _store_pool_listeners(store):
        assert not sa_event.contains(engine.sync_engine, name, listener)


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs os.fork")
def test_a_forked_child_is_not_refused_over_its_parents_running_loop() -> None:
    """In a child forked while the store's loop runs on a thread, the copy of
    that loop still reports running, though no thread runs it there. The
    child's own loop is let through, and fails to connect to port 1."""
    pytest.importorskip("asyncpg")
    engine = create_async_engine(_UNREACHABLE_ASYNCPG)
    store = PostgresPublicationStore(engine=engine)
    running, thread = _start_loop_on_a_thread()
    try:
        with pytest.raises((OSError, OperationalError)):
            asyncio.run_coroutine_threadsafe(store.count_open(), running).result(10)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)  # fork with threads
            pid = os.fork()
        if pid == 0:
            code = 3
            try:
                engine.sync_engine.dispose(close=False)
                asyncio.run(store.count_open())
            except RuntimeError:
                code = 2
            except (OSError, OperationalError):
                code = 0
            finally:
                os._exit(code)
        _, status = os.waitpid(pid, 0)
        assert os.waitstatus_to_exitcode(status) == 0, "0 = let through, 2 = refused"
    finally:

        async def close() -> None:
            await store.dispose()
            await engine.dispose()

        asyncio.run_coroutine_threadsafe(close(), running).result(10)
        _stop_loop_on_a_thread(running, thread)


_Ts = TypeVarTuple("_Ts")


class _ParkingLoop(asyncio.SelectorEventLoop):
    """A loop that holds one chosen thread inside ``is_closed()`` or
    ``call_soon_threadsafe()`` until released."""

    def __init__(self) -> None:
        super().__init__()
        self.park: threading.Thread | None = None
        self.parked = threading.Event()
        self.release = threading.Event()

    def _hold(self) -> None:
        if threading.current_thread() is self.park:
            self.parked.set()
            self.release.wait(30)

    def is_closed(self) -> bool:
        self._hold()
        return super().is_closed()

    def call_soon_threadsafe(
        self,
        callback: Callable[[Unpack[_Ts]], object],
        *args: *_Ts,
        context: contextvars.Context | None = None,
    ) -> asyncio.Handle:
        self._hold()
        return super().call_soon_threadsafe(callback, *args, context=context)


@pytest.mark.integration
@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs os.fork")
@pytest.mark.parametrize("stopped_loop_called_the_store", [False, True])
def test_a_child_forked_while_a_parent_thread_checks_a_loop_is_not_blocked(
    postgres_url: str, stopped_loop_called_the_store: bool
) -> None:
    """A call from another loop deals with the stopped loop on the call's
    thread: the store checks whether that loop, whose calls use the engine's
    pool, is closed, before it makes the call's loop pools of its own, or,
    when the stopped loop only used the engine, the guard meets its pooled
    connection. A child forked while that thread waits inside the loop's
    ``is_closed()`` or ``call_soon_threadsafe()`` must not inherit a lock the
    thread holds, or the child's first store call waits for it forever."""
    engine = create_async_engine(postgres_url)
    store = PostgresPublicationStore(engine=engine)
    stopped = _ParkingLoop()
    asker, thread = _start_loop_on_a_thread()

    async def warm() -> int:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        return await store.count_open() if stopped_loop_called_the_store else 0

    try:
        assert _run_on_a_thread(stopped, warm()) == 0
        stopped.park = thread
        asked = asyncio.run_coroutine_threadsafe(store.count_open(), asker)
        assert stopped.parked.wait(10)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)  # fork with threads
            pid = os.fork()
        if pid == 0:
            code = 3
            try:
                # Kills a hung child; faulthandler's timer would wait for a
                # watchdog thread the fork did not copy.
                signal.signal(signal.SIGALRM, signal.SIG_DFL)
                signal.alarm(20)
                engine.sync_engine.dispose(close=False)
                code = 0 if asyncio.run(store.count_open()) == 0 else 4
            except RuntimeError:
                code = 2
            finally:
                os._exit(code)
        _, status = os.waitpid(pid, 0)
        stopped.release.set()
        code = os.waitstatus_to_exitcode(status)
        assert code == 0, f"{code}: -{signal.SIGALRM.value} = the child hung on a lock"
        assert asked.result(10) == 0
    finally:
        stopped.release.set()

        async def close() -> None:
            await store.dispose()
            await engine.dispose()

        if stopped_loop_called_the_store:  # the engine's pool holds only its connections
            _run_on_a_thread(stopped, engine.dispose())
        asyncio.run_coroutine_threadsafe(close(), asker).result(10)
        _stop_loop_on_a_thread(asker, thread)
        _run_on_a_thread(stopped, asyncio.sleep(0))
        stopped.close()


@pytest.mark.integration
@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs os.fork")
@pytest.mark.parametrize("running", [False, True], ids=["stopped", "running"])
@pytest.mark.parametrize("driver", ["asyncpg", "psycopg", "aiomysql"])
def test_a_forked_childs_store_calls_leave_the_parents_connections_alone(
    request: pytest.FixtureRequest, driver: str, running: bool
) -> None:
    """A child forked after the store's loop used it copies the engine's pool
    and the lock pool, with the parent's idle connections in them. Through
    psycopg, whose connections work from any loop, the child's calls took the
    parent's connections and so shared its sessions. The child gets pools of
    its own and frees nothing of the parent's, even when its collector runs."""
    from sqlalchemy.engine import make_url

    pytest.importorskip(driver)
    url = make_url(request.getfixturevalue("mysql_url" if driver == "aiomysql" else "postgres_url"))
    engine = create_async_engine(
        url.set(drivername=f"{url.get_backend_name()}+{driver}"), pool_size=1, max_overflow=0
    )
    store = PostgresPublicationStore(engine=engine)
    session = "SELECT CONNECTION_ID()" if driver == "aiomysql" else "SELECT pg_backend_pid()"
    key = uuid4()

    async def sessions() -> set[int]:
        await store.count_open()
        async with engine.connect() as conn:
            got = {int((await conn.execute(text(session))).scalar_one())}
        if store.supports_advisory_lock:
            handle = cast(Any, await store.try_lock_publication(key))
            assert handle is not None
            try:
                got.add(int((await handle.execute(text(session))).scalar_one()))
            finally:
                await store.unlock_publication(handle, key)
        return got

    async def create() -> None:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)

    loop = asyncio.new_event_loop()
    thread = threading.Thread(target=loop.run_forever, daemon=True)
    if running:
        thread.start()

    def on_loop(coro: Any) -> Any:
        if not running:
            return loop.run_until_complete(coro)
        return asyncio.run_coroutine_threadsafe(coro, loop).result(30)

    try:
        on_loop(create())
        before = on_loop(sessions())
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)  # fork with threads
            pid = os.fork()
        if pid == 0:
            code = 3
            try:
                signal.signal(signal.SIGALRM, signal.SIG_DFL)
                signal.alarm(20)
                code = 1 if asyncio.run(sessions()) & before else 0
                gc.collect()  # what the child dropped of the parent's is freed now
            except Exception:
                code = 2
            finally:
                os._exit(code)
        _, status = os.waitpid(pid, 0)
        try:
            after = on_loop(asyncio.wait_for(sessions(), 10))
        except Exception as exc:
            after = repr(exc)
        child = os.waitstatus_to_exitcode(status)
        assert (child, after) == (0, before), "child: 0 = own sessions, 1 = parent's, 2 = failed"
    finally:

        async def close() -> None:
            await store.dispose()
            await engine.dispose()

        on_loop(close())
        if running:
            loop.call_soon_threadsafe(loop.stop)
            thread.join(10)
        loop.close()


async def _assert_a_setup_loop_is_not_a_second_loop(url: str, caplog: Any) -> None:
    """A setup loop creates the tables on the engine and disposes it before
    the serving loop's first store call: only one loop ever called the
    store, so the call is not warned about."""
    engine = create_async_engine(url)
    store = PostgresPublicationStore(engine=engine)
    try:

        async def set_up() -> None:
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
            await engine.dispose()

        setup = threading.Thread(target=_run_on_new_loop, args=(set_up,))
        setup.start()
        setup.join(timeout=30)
        assert not setup.is_alive()
        with caplog.at_level(logging.WARNING, logger="modulith.adapters.postgres"):
            assert await store.count_open() == 0
        assert [r for r in caplog.records if _CROSS_LOOP_MSG in r.getMessage()] == []
    finally:
        await store.dispose()
        await engine.dispose()


async def test_a_setup_loop_that_only_used_the_engine_is_not_a_second_loop(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    await _assert_a_setup_loop_is_not_a_second_loop(
        f"sqlite+aiosqlite:///{tmp_path / 'outbox.db'}", caplog
    )


@pytest.mark.integration
async def test_an_asyncpg_setup_loop_that_only_used_the_engine_is_not_a_second_loop(
    postgres_url: str, caplog: pytest.LogCaptureFixture
) -> None:
    await _assert_a_setup_loop_is_not_a_second_loop(postgres_url, caplog)


def test_reset_for_testing_removes_the_pool_listeners_of_a_store_never_disposed() -> None:
    pytest.importorskip("asyncpg")
    engine = create_async_engine(_UNREACHABLE_ASYNCPG)
    store = PostgresPublicationStore(engine=engine)
    listeners = _store_pool_listeners(store)
    assert all(sa_event.contains(engine.sync_engine, name, fn) for name, fn in listeners)
    postgres_outbox._reset_for_testing()
    assert not any(sa_event.contains(engine.sync_engine, name, fn) for name, fn in listeners)


async def _assert_a_call_never_gets_a_stopped_loops_connection(
    engine: AsyncEngine, stopped_loop_called_the_store: bool
) -> None:
    """A loop on a thread opens three pooled connections, and maybe calls the
    store, then stops without closing: it can run again at any moment, even in
    the middle of another loop's call, and read those connections' sockets,
    which with asyncpg can crash the process. Calls from the test's loop are
    never handed one. When the stopped loop only used the engine, they use
    the engine's pool: each gets a connection of its own, and the stopped
    loop's connections are closed on that loop once it runs again. When it
    called the store first, they use a pool of their own, and its connections
    stay open for its next call."""
    store = PostgresPublicationStore(engine=engine)
    handed = _record_handovers(engine)
    paused = asyncio.new_event_loop()
    try:

        async def warm() -> list[Any]:
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
            conns = [await engine.connect() for _ in range(3)]
            opened = [(await conn.get_raw_connection()).driver_connection for conn in conns]
            for conn in conns:
                await conn.execute(text("SELECT 1"))
                await conn.close()
            if stopped_loop_called_the_store:
                assert await store.count_open() == 0
            return opened

        opened = _run_on_a_thread(paused, warm())
        assert cast(Any, engine.sync_engine.pool).checkedin() == 3
        assert [await store.count_open() for _ in range(5)] == [0] * 5
        assert handed == []
        _run_on_a_thread(paused, asyncio.sleep(0))
        assert [_is_closed(conn) for conn in opened] == [not stopped_loop_called_the_store] * 3
        if stopped_loop_called_the_store:
            assert _run_on_a_thread(paused, store.count_open()) == 0
            assert handed == []
    finally:
        await store.dispose()
        if stopped_loop_called_the_store:  # the engine's pool holds only its connections
            _run_on_a_thread(paused, engine.dispose())
        await engine.dispose()
        paused.close()


@pytest.mark.integration
@pytest.mark.parametrize("stopped_loop_called_the_store", [False, True])
@pytest.mark.parametrize("pre_ping", [False, True])
async def test_a_call_never_gets_a_stopped_loops_asyncpg_connection(
    postgres_url: str, pre_ping: bool, stopped_loop_called_the_store: bool
) -> None:
    await _assert_a_call_never_gets_a_stopped_loops_connection(
        create_async_engine(postgres_url, pool_pre_ping=pre_ping), stopped_loop_called_the_store
    )


@pytest.mark.integration
@pytest.mark.parametrize("stopped_loop_called_the_store", [False, True])
async def test_a_call_never_gets_a_stopped_loops_connection_on_the_outbox_url_engine(
    postgres_url: str, stopped_loop_called_the_store: bool
) -> None:
    from sqlalchemy.engine import make_url

    from modulith.adapters.db_broker import _create_server_engine

    await _assert_a_call_never_gets_a_stopped_loops_connection(
        _create_server_engine(make_url(postgres_url), True), stopped_loop_called_the_store
    )


@pytest.mark.integration
@pytest.mark.parametrize("stopped_loop_called_the_store", [False, True])
@pytest.mark.parametrize("pre_ping", [False, True])
async def test_a_call_never_gets_a_stopped_loops_aiomysql_connection(
    mysql_url: str, pre_ping: bool, stopped_loop_called_the_store: bool
) -> None:
    await _assert_a_call_never_gets_a_stopped_loops_connection(
        create_async_engine(mysql_url, pool_pre_ping=pre_ping), stopped_loop_called_the_store
    )


async def _assert_a_call_never_gets_a_closed_loops_connection(engine: AsyncEngine) -> None:
    """While the test's loop holds three idle pooled connections, a short-lived
    loop on a thread calls the store and closes. Its calls got connections of
    their own, which it leaves in the pool. The test's loop is never handed
    one: a closed loop's connection fails its first query, with ``attached to
    a different loop`` or, through a pre-ping, ``another operation is in
    progress``. Its calls get new connections and go ahead."""
    store = PostgresPublicationStore(engine=engine)
    handed = _record_handovers(engine)
    short_lived = asyncio.new_event_loop()
    try:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        conns = [await engine.connect() for _ in range(3)]
        for conn in conns:
            await conn.execute(text("SELECT 1"))
        for conn in conns:
            await conn.close()
        assert await store.count_open() == 0

        async def calls() -> list[int]:
            return [await store.count_open() for _ in range(3)]

        assert _run_on_a_thread(short_lived, calls()) == [0, 0, 0]
        short_lived.close()
        assert [await store.count_open() for _ in range(5)] == [0] * 5
        assert handed == []
    finally:
        await store.dispose()
        await engine.dispose()
        short_lived.close()


@pytest.mark.integration
@pytest.mark.parametrize("pre_ping", [False, True])
async def test_a_call_never_gets_a_closed_loops_asyncpg_connection(
    postgres_url: str, pre_ping: bool
) -> None:
    await _assert_a_call_never_gets_a_closed_loops_connection(
        create_async_engine(postgres_url, pool_pre_ping=pre_ping)
    )


@pytest.mark.integration
async def test_a_call_never_gets_a_closed_loops_connection_on_the_outbox_url_engine(
    postgres_url: str,
) -> None:
    from sqlalchemy.engine import make_url

    from modulith.adapters.db_broker import _create_server_engine

    await _assert_a_call_never_gets_a_closed_loops_connection(
        _create_server_engine(make_url(postgres_url), True)
    )


@pytest.mark.integration
@pytest.mark.parametrize("pre_ping", [False, True])
async def test_a_call_never_gets_a_closed_loops_aiomysql_connection(
    mysql_url: str, pre_ping: bool
) -> None:
    await _assert_a_call_never_gets_a_closed_loops_connection(
        create_async_engine(mysql_url, pool_pre_ping=pre_ping)
    )


async def _assert_a_connection_opened_after_a_call_starts_is_not_handed_to_it(url: str) -> None:
    """Another loop opens its first connection on the engine (creating the
    tables) after a store call from the test's loop has started but before
    that call takes a connection, then stops. The call still never gets that
    connection: the loop is checked when the pool hands a connection out,
    not when the call starts."""
    engine = create_async_engine(url)
    store = PostgresPublicationStore(engine=engine)
    handed = _record_handovers(engine)
    other = asyncio.new_event_loop()
    opened: list[Any] = []

    async def connect() -> None:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
            opened.append((await conn.get_raw_connection()).driver_connection)

    pool: Any = engine.sync_engine.pool
    real_connect = pool.connect
    test_loop = asyncio.get_running_loop()
    in_between_ran = False

    def connect_after_other() -> Any:
        nonlocal in_between_ran
        if not in_between_ran and asyncio.get_running_loop() is test_loop:
            in_between_ran = True
            _run_on_a_thread(other, connect())
        return real_connect()

    pool.connect = connect_after_other
    try:
        assert await store.count_open() == 0
        assert len(opened) == 1
        assert handed == []
        _run_on_a_thread(other, asyncio.sleep(0))
        assert _is_closed(opened[0])
    finally:
        pool.connect = real_connect
        await store.dispose()
        await engine.dispose()
        other.close()


@pytest.mark.integration
async def test_an_asyncpg_connection_opened_after_a_call_starts_is_not_handed_to_it(
    postgres_url: str,
) -> None:
    await _assert_a_connection_opened_after_a_call_starts_is_not_handed_to_it(postgres_url)


@pytest.mark.integration
async def test_an_aiomysql_connection_opened_after_a_call_starts_is_not_handed_to_it(
    mysql_url: str,
) -> None:
    await _assert_a_connection_opened_after_a_call_starts_is_not_handed_to_it(mysql_url)


@pytest.mark.integration
@pytest.mark.parametrize("modupy_engine", [False, True])
async def test_pre_ping_still_replaces_a_connection_the_server_closed(
    postgres_url: str, modupy_engine: bool
) -> None:
    """With ``pool_pre_ping`` the store pings a connection the pool hands out
    again, after checking its loop, in place of SQLAlchemy's own ping, which
    runs before checkout listeners. A connection the server has closed is
    still replaced instead of failing the call."""
    from sqlalchemy.engine import make_url

    from modulith.adapters.db_broker import _create_server_engine

    engine = (
        _create_server_engine(make_url(postgres_url), True)
        if modupy_engine
        else create_async_engine(postgres_url, pool_pre_ping=True)
    )
    admin = create_async_engine(postgres_url, poolclass=NullPool)
    store = PostgresPublicationStore(engine=engine)
    try:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
            pid = (await conn.execute(text("SELECT pg_backend_pid()"))).scalar_one()
        async with admin.connect() as conn:
            await conn.execute(text("SELECT pg_terminate_backend(:pid)"), {"pid": pid})
        assert await store.count_open() == 0
    finally:
        await store.dispose()
        await engine.dispose()
        await admin.dispose()


async def _assert_a_connection_used_before_the_store_existed_is_pinged_on_its_loop(
    engine: AsyncEngine, held: bool
) -> None:
    """SQLAlchemy's ``pool_pre_ping`` runs before checkout listeners. The store
    marks each connection it hands out, so that ping skips it and the store
    pings it after the loop check. One the application took from the pool
    before it created the store had no mark, idle or ``held`` across the
    creation, so a call from another loop pinged it from that loop: with
    asyncpg, ``attached to a different loop``. Now the store marks the idle
    ones when it is created and each one checked in, and the call gets a
    connection of its own."""
    dialect: Any = engine.dialect
    name = "_do_ping_w_event" if hasattr(dialect, "_do_ping_w_event") else "do_ping"
    ping = getattr(dialect, name)
    of_other_loops: list[Any] = []

    def recording(dbapi_connection: Any) -> bool:
        if postgres_outbox._other_loop(dbapi_connection) is not None:
            of_other_loops.append(dbapi_connection)
        return bool(ping(dbapi_connection))

    setattr(dialect, name, recording)
    elsewhere = asyncio.new_event_loop()
    store = None
    try:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        if held:
            conn = await engine.connect()
            await conn.execute(text("SELECT 1"))
            store = PostgresPublicationStore(engine=engine)
            await conn.close()
        else:
            store = PostgresPublicationStore(engine=engine)
        assert _run_on_a_thread(elsewhere, store.count_open()) == 0
        assert await store.count_open() == 0
        assert of_other_loops == []
        _run_on_a_thread(elsewhere, asyncio.sleep(0))  # closes its connection there
    finally:
        if store is not None:
            await store.dispose()
        await engine.dispose()
        elsewhere.close()


@pytest.mark.integration
@pytest.mark.parametrize("held", [False, True])
@pytest.mark.parametrize("modupy_engine", [False, True])
async def test_an_asyncpg_connection_used_before_the_store_existed_is_pinged_on_its_loop(
    postgres_url: str, modupy_engine: bool, held: bool
) -> None:
    from sqlalchemy.engine import make_url

    from modulith.adapters.db_broker import _create_server_engine

    engine = (
        _create_server_engine(make_url(postgres_url), True, pool_size=1, max_overflow=0)
        if modupy_engine
        else create_async_engine(postgres_url, pool_pre_ping=True, pool_size=1, max_overflow=0)
    )
    await _assert_a_connection_used_before_the_store_existed_is_pinged_on_its_loop(engine, held)


@pytest.mark.integration
@pytest.mark.parametrize("held", [False, True])
async def test_an_aiomysql_connection_used_before_the_store_existed_is_pinged_on_its_loop(
    mysql_url: str, held: bool
) -> None:
    await _assert_a_connection_used_before_the_store_existed_is_pinged_on_its_loop(
        create_async_engine(mysql_url, pool_pre_ping=True, pool_size=1, max_overflow=0), held
    )


@pytest.mark.integration
@pytest.mark.parametrize("held", [False, True])
@pytest.mark.parametrize("pool_class", [StaticPool, AssertionPool])
async def test_the_connection_of_a_single_connection_pool_used_before_the_store_is_pinged_on_its_loop(
    postgres_url: str, pool_class: type, held: bool
) -> None:
    """The store reached the connections idle in an ``AsyncAdaptedQueuePool``
    only, so the one connection of these pools, idle when the store was
    created, was pinged from the loop of the call that took it next."""
    await _assert_a_connection_used_before_the_store_existed_is_pinged_on_its_loop(
        create_async_engine(postgres_url, poolclass=pool_class, pool_pre_ping=True), held
    )


def _loop_of_the_wait_queue(engine: AsyncEngine) -> Any:
    queue = vars(engine.sync_engine.pool._pool).get("_queue")  # type: ignore[attr-defined]
    return getattr(queue, "_loop", None)


async def _assert_a_store_call_from_a_second_loop_that_waits_goes_ahead(
    engine: AsyncEngine,
) -> None:
    """SQLAlchemy's queue of calls waiting for a free pooled connection binds
    to the first loop that waits on it. A store call from another loop that
    then had to wait raised ``RuntimeError: <Queue> is bound to a different
    event loop`` or stalled for up to ``pool_timeout``. Store calls from that
    loop now take connections from a pool of its own, so they go ahead, also
    while the first loop is blocked."""
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    store = PostgresPublicationStore(engine=engine)
    elsewhere = asyncio.new_event_loop()
    try:
        held = await engine.connect()  # the pool's only connection
        waiting = asyncio.ensure_future(store.count_open())
        for _ in range(500):
            if _loop_of_the_wait_queue(engine) is not None:
                break
            await asyncio.sleep(0.01)
        assert _loop_of_the_wait_queue(engine) is asyncio.get_running_loop()
        await held.close()
        assert await waiting == 0
        held = await engine.connect()
        try:
            assert _run_on_a_thread(elsewhere, store.count_open()) == 0
        finally:
            await held.close()
    finally:
        await store.dispose()
        _run_on_a_thread(elsewhere, asyncio.sleep(0))  # closes its connections there
        await engine.dispose()
        elsewhere.close()


async def test_a_store_call_from_a_second_loop_that_waits_for_a_connection_goes_ahead(
    tmp_path: Path,
) -> None:
    await _assert_a_store_call_from_a_second_loop_that_waits_goes_ahead(
        create_async_engine(
            f"sqlite+aiosqlite:///{tmp_path / 'loops.db'}",
            poolclass=AsyncAdaptedQueuePool,
            pool_size=1,
            max_overflow=0,
            pool_timeout=5,
        )
    )


@pytest.mark.integration
@pytest.mark.parametrize("driver", ["asyncpg", "psycopg"])
async def test_a_postgres_store_call_from_a_second_loop_that_waits_goes_ahead(
    postgres_url: str, driver: str
) -> None:
    from sqlalchemy.engine import make_url

    url = make_url(postgres_url).set(drivername=f"postgresql+{driver}")
    await _assert_a_store_call_from_a_second_loop_that_waits_goes_ahead(
        create_async_engine(url, pool_size=1, max_overflow=0, pool_timeout=5)
    )


@pytest.mark.integration
async def test_an_aiomysql_store_call_from_a_second_loop_that_waits_goes_ahead(
    mysql_url: str,
) -> None:
    await _assert_a_store_call_from_a_second_loop_that_waits_goes_ahead(
        create_async_engine(mysql_url, pool_size=1, max_overflow=0, pool_timeout=5)
    )


async def test_the_pool_of_a_second_loop_keeps_the_engines_events_and_options(
    tmp_path: Path,
) -> None:
    """The pool a second loop's store calls use is a copy of the engine's: the
    engine's and pool's event listeners run for its connections and
    statements, and the engine's execution options apply to them."""
    engine = create_async_engine(
        f"sqlite+aiosqlite:///{tmp_path / 'loops.db'}",
        poolclass=AsyncAdaptedQueuePool,
        pool_size=1,
        max_overflow=0,
        execution_options={"modupy_test": "kept"},
    )
    first_thread = threading.get_ident()
    executed: list[tuple[bool, object]] = []
    connected: list[bool] = []

    @sa_event.listens_for(engine.sync_engine, "before_cursor_execute")
    def on_execute(*args: Any) -> None:
        executed.append(
            (threading.get_ident() == first_thread, args[4].execution_options.get("modupy_test"))
        )

    @sa_event.listens_for(engine.sync_engine, "connect")
    def on_connect(*args: Any) -> None:
        connected.append(threading.get_ident() == first_thread)

    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    store = PostgresPublicationStore(engine=engine)
    elsewhere = asyncio.new_event_loop()
    try:
        assert await store.count_open() == 0
        executed.clear()
        connected.clear()
        assert _run_on_a_thread(elsewhere, store.count_open()) == 0
        assert executed and set(executed) == {(False, "kept")}
        assert connected == [False]
        assert cast(Any, engine.sync_engine.pool).checkedin() == 1  # the first loop's only
    finally:
        await store.dispose()
        await engine.dispose()
        elsewhere.close()


async def test_a_new_loop_takes_over_the_pools_and_connection_of_a_closed_one(
    tmp_path: Path,
) -> None:
    """With psycopg or SQLite, whose connections work from any loop, each
    short-lived loop (``asyncio.run`` per call) while the first loop stayed
    open got pools of its own and opened a new connection: a psycopg store
    call took 8.7 ms where 0.13.2 took 0.9 ms. A new loop now takes over the
    pools of a closed one, and its idle connection."""
    engine = create_async_engine(
        f"sqlite+aiosqlite:///{tmp_path / 'loops.db'}", poolclass=AsyncAdaptedQueuePool
    )
    connected: list[Any] = []
    sa_event.listen(engine.sync_engine, "connect", lambda *args: connected.append(args[0]))
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    store = PostgresPublicationStore(engine=engine)
    try:
        assert await store.count_open() == 0
        connected.clear()
        for _ in range(3):
            short = asyncio.new_event_loop()
            assert _run_on_a_thread(short, store.count_open()) == 0
            short.close()
        assert len(connected) == 1
        assert len(store._loop_pools) == 1
    finally:
        await store.dispose()
        await engine.dispose()


async def test_a_new_loop_leaves_a_closed_loop_the_pools_it_waited_on(tmp_path: Path) -> None:
    """A pool's wait queue binds to the first loop that waits on it, so the
    next loop does not take over the pools of a closed loop whose call had
    to wait: it gets pools of its own, and its own calls that wait go ahead."""
    engine = create_async_engine(
        f"sqlite+aiosqlite:///{tmp_path / 'loops.db'}",
        poolclass=AsyncAdaptedQueuePool,
        pool_size=1,
        max_overflow=0,
        pool_timeout=5,
    )
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    store = PostgresPublicationStore(engine=engine)

    async def two_at_once() -> list[int]:
        return list(await asyncio.gather(store.count_open(), store.count_open()))

    try:
        assert await store.count_open() == 0
        first = asyncio.new_event_loop()
        assert _run_on_a_thread(first, two_at_once()) == [0, 0]
        waited_on = store._loop_pools[first]
        assert postgres_outbox._wait_queue_loop(waited_on.engine.sync_engine.pool) is first
        first.close()
        second = asyncio.new_event_loop()
        assert _run_on_a_thread(second, two_at_once()) == [0, 0]
        second.close()
        assert store._loop_pools[second] is not waited_on
    finally:
        await store.dispose()
        await engine.dispose()


@pytest.mark.integration
async def test_the_pools_of_other_loops_close_with_their_loop_and_with_the_store(
    postgres_url: str,
) -> None:
    """Each loop other than the first one gets pools of its own. Once that
    loop is closed, the store frees their connections when it next makes
    pools for a loop; disposing the store closes the rest, each on its loop."""
    from sqlalchemy.pool import NullPool

    name = f"modupy-{uuid4().hex[:12]}"
    engine = create_async_engine(
        postgres_url,
        pool_size=1,
        max_overflow=0,
        connect_args={"server_settings": {"application_name": name}},
    )
    watcher = create_async_engine(postgres_url, poolclass=NullPool)

    async def sessions_settle_at(expected: int) -> int:
        count = -1
        for _ in range(100):
            async with watcher.connect() as conn:
                count = (
                    await conn.execute(
                        text("SELECT count(*) FROM pg_stat_activity WHERE application_name = :n"),
                        {"n": name},
                    )
                ).scalar_one()
            if count == expected:
                break
            await asyncio.sleep(0.1)
        return count

    def on_a_short_loop() -> None:
        thread = threading.Thread(target=asyncio.run, args=(store.count_open(),))
        thread.start()
        thread.join(timeout=30)
        assert not thread.is_alive()

    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    store = PostgresPublicationStore(engine=engine)
    elsewhere = asyncio.new_event_loop()
    try:
        assert await store.count_open() == 0
        assert await sessions_settle_at(1) == 1
        on_a_short_loop()
        assert await sessions_settle_at(2) == 2
        on_a_short_loop()  # frees the pools of the first short loop
        assert await sessions_settle_at(2) == 2
        assert _run_on_a_thread(elsewhere, store.count_open()) == 0
        assert await sessions_settle_at(2) == 2
        await store.dispose()
        _run_on_a_thread(elsewhere, asyncio.sleep(0))  # closes its connection there
        assert await sessions_settle_at(1) == 1
        await engine.dispose()
        assert await sessions_settle_at(0) == 0
    finally:
        await store.dispose()
        await engine.dispose()
        await watcher.dispose()
        elsewhere.close()


@pytest.mark.integration
async def test_the_aiomysql_sessions_of_a_closed_loop_end_when_the_store_frees_its_pools(
    mysql_url: str,
) -> None:
    """aiomysql closes a connection only through the loop that opened it. When
    the store freed a closed loop's pools, as it next made pools for a loop or
    was disposed, their server sessions stayed until the garbage collector
    ran: 30 to 60 stayed after ``runtime.shutdown()`` in an application whose
    short-lived loops called the store. The store now shuts their sockets
    down, which ends each session at once."""
    from sqlalchemy.engine import make_url
    from sqlalchemy.pool import NullPool

    database = make_url(mysql_url).database
    engine = create_async_engine(mysql_url, pool_size=1, max_overflow=0)
    watcher = create_async_engine(mysql_url, poolclass=NullPool)

    async def sessions_settle_at(expected: int) -> int:
        count = -1
        for _ in range(50):
            async with watcher.connect() as conn:
                count = (
                    await conn.execute(
                        text(
                            "SELECT count(*) FROM information_schema.processlist "
                            "WHERE db = :db AND id <> CONNECTION_ID()"
                        ),
                        {"db": database},
                    )
                ).scalar_one()
            if count == expected:
                break
            await asyncio.sleep(0.1)
        return count

    def on_a_short_loop() -> None:
        thread = threading.Thread(target=asyncio.run, args=(store.count_open(),))
        thread.start()
        thread.join(timeout=30)
        assert not thread.is_alive()

    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    store = PostgresPublicationStore(engine=engine)
    gc.collect()
    gc.disable()  # the collector would end the sessions too
    try:
        assert await store.count_open() == 0
        assert await sessions_settle_at(1) == 1
        on_a_short_loop()
        assert await sessions_settle_at(2) == 2
        on_a_short_loop()  # frees the pools of the first short loop
        assert await sessions_settle_at(2) == 2
        await store.dispose()  # frees the second short loop's
        assert await sessions_settle_at(1) == 1
        await engine.dispose()
        assert await sessions_settle_at(0) == 0
    finally:
        gc.enable()
        await store.dispose()
        await engine.dispose()
        await watcher.dispose()


async def test_a_pool_whose_idle_connections_the_store_cannot_reach_gets_a_warning(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """The store reaches the idle connections of an ``AsyncAdaptedQueuePool``
    through its queue. A release that keeps them elsewhere, or another pool
    class, gets a WARNING: a connection the application used before it
    created the store is pinged by SQLAlchemy from whichever loop takes it.
    Nor can it read the queue's loop, so the pools of other loops get the
    WARNING of a release without their internals too."""
    import platform

    import sqlalchemy

    pytest.importorskip("asyncpg")
    engine = create_async_engine(_UNREACHABLE_ASYNCPG, pool_pre_ping=True)
    monkeypatch.delattr(engine.sync_engine.pool, "_pool")
    with caplog.at_level(logging.WARNING, logger="modulith.adapters.postgres"):
        store = PostgresPublicationStore(engine=engine)
    try:
        assert [
            r.getMessage() for r in caplog.records if r.name == "modulith.adapters.postgres"
        ] == [
            _SHARED_POOL_WARNING.format(
                sqlalchemy.__version__,
                platform.python_version(),
                "sqlalchemy.pool.QueuePool._pool",
            ),
            "the outbox store cannot reach the idle connections in the engine's "
            "AsyncAdaptedQueuePool, "
            "so one the application used before it created the store gets pool_pre_ping's "
            "connection test from whichever loop takes it next; create the store before "
            "the engine's first connection",
        ]
    finally:
        monkeypatch.undo()
        await store.dispose()
        await engine.dispose()


async def _assert_shutdown_closes_each_connection_on_its_own_loop(url: str) -> None:
    """``outbox.shutdown()`` disposes the store and the engine it built from
    ``outbox_url``. It disposed the store first, which took its pool listeners
    off, so closing the pool then closed ``publish_sync()``'s connections from
    the shutdown loop while their loop still ran: with asyncpg, a SQLAlchemy
    ERROR ``Exception closing connection`` for each. The engine goes first now,
    and each connection is closed on the loop that opened it."""
    from sqlalchemy.engine import make_url

    from modulith.adapters.db_broker import _create_server_engine
    from modulith.sync import _get_or_create_loop

    daemon = _get_or_create_loop()
    engine = _create_server_engine(make_url(url), True, pool_size=5, max_overflow=0)
    store = PostgresPublicationStore(engine=engine)
    opened_on: dict[int, str] = {}
    closed_elsewhere: list[str] = []

    def opened(dbapi_connection: Any, record: Any) -> None:
        opened_on[id(dbapi_connection.driver_connection)] = threading.current_thread().name

    sa_event.listen(engine.sync_engine, "connect", opened)
    dialect: Any = engine.dialect

    def recording(close: Any) -> Any:
        def closing(dbapi_connection: Any) -> None:
            opener = opened_on.get(id(getattr(dbapi_connection, "driver_connection", None)))
            if opener is not None and opener != threading.current_thread().name:
                closed_elsewhere.append(opener)
            close(dbapi_connection)

        return closing

    for name in ("do_close", "do_terminate"):
        setattr(dialect, name, recording(getattr(dialect, name)))

    def on_daemon(coro: Any) -> Any:
        return asyncio.wrap_future(asyncio.run_coroutine_threadsafe(coro, daemon))

    async def save() -> None:
        await store.save(
            EventPublication(
                id=uuid4(),
                payload=b"{}",
                event_type="x.E",
                listener="l",
                published_at=datetime.now(UTC),
            )
        )

    try:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        for _ in range(3):
            await asyncio.gather(save(), on_daemon(save()), on_daemon(save()))
        await on_daemon(save())  # a daemon-loop connection idle in the pool
        assert len(set(opened_on.values())) == 2
        outbox._owned_resources = (store, engine)
        await outbox._dispose_owned_resources(None, 10.0)
        await on_daemon(asyncio.sleep(0.2))  # runs the closes sent to the daemon loop

        assert closed_elsewhere == []
    finally:
        outbox._owned_resources = None
        await store.dispose()
        await engine.dispose()
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.drop_all)
        await engine.dispose()


@pytest.mark.integration
async def test_shutdown_closes_each_asyncpg_connection_on_its_own_loop(
    postgres_url: str, caplog: pytest.LogCaptureFixture
) -> None:
    with caplog.at_level(logging.ERROR):
        await _assert_shutdown_closes_each_connection_on_its_own_loop(postgres_url)
    assert [r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR] == []


@pytest.mark.integration
async def test_shutdown_closes_each_aiomysql_connection_on_its_own_loop(
    mysql_url: str, caplog: pytest.LogCaptureFixture
) -> None:
    with caplog.at_level(logging.ERROR):
        await _assert_shutdown_closes_each_connection_on_its_own_loop(mysql_url)
    assert [r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR] == []


@pytest.mark.integration
async def test_after_the_store_is_disposed_pre_ping_replaces_a_connection_the_server_closed(
    postgres_url: str,
) -> None:
    """The store marks every connection it pings fresh, so SQLAlchemy's own
    ping skips it. Once the store is disposed, SQLAlchemy's ping is back for
    each of them: a call on one the server has closed gets a new connection
    instead of failing."""
    engine = create_async_engine(postgres_url, pool_pre_ping=True, pool_size=1, max_overflow=0)
    admin = create_async_engine(postgres_url, poolclass=NullPool)
    store = PostgresPublicationStore(engine=engine)
    try:
        for _ in range(2):
            async with engine.connect() as conn:
                pid = (await conn.execute(text("SELECT pg_backend_pid()"))).scalar_one()
        await store.dispose()
        async with admin.connect() as conn:
            await conn.execute(text("SELECT pg_terminate_backend(:pid)"), {"pid": pid})
        async with engine.connect() as conn:
            assert (await conn.execute(text("SELECT pg_backend_pid()"))).scalar_one() != pid
    finally:
        await engine.dispose()
        await admin.dispose()


@pytest.mark.integration
async def test_two_stores_on_one_engine_ping_a_connection_once_a_checkout(
    postgres_url: str,
) -> None:
    """Two live stores on one engine share one set of pool listeners, so with
    ``pool_pre_ping`` the pool pings a connection it hands out again once,
    not once per store. Disposing the store that holds the listeners hands
    them to the other, and disposing that one takes them off the engine."""
    engine = create_async_engine(postgres_url, pool_pre_ping=True, pool_size=1, max_overflow=0)
    dialect: Any = engine.dialect
    pings: list[Any] = []
    do_ping = dialect.do_ping

    def counting(dbapi_connection: Any) -> bool:
        pings.append(dbapi_connection)
        return bool(do_ping(dbapi_connection))

    dialect.do_ping = counting
    first = PostgresPublicationStore(engine=engine)
    second = PostgresPublicationStore(engine=engine)

    async def call() -> None:
        async with engine.connect() as conn:
            await conn.execute(text("SELECT 1"))

    try:
        for _ in range(3):
            await call()
        assert len(pings) == 2  # each checkout but the first
        await first.dispose()
        await call()
        assert len(pings) == 3
        assert all(
            sa_event.contains(engine.sync_engine, name, fn)
            for name, fn in _store_pool_listeners(second)
        )
    finally:
        await second.dispose()
        await engine.dispose()
    assert not any(
        sa_event.contains(engine.sync_engine, name, fn)
        for store in (first, second)
        for name, fn in _store_pool_listeners(store)
    )


@pytest.mark.parametrize(
    ("missing", "named"),
    [("pool", "Pool._pre_ping"), ("record", "sqlalchemy.pool.base._ConnectionRecord.fresh")],
)
async def test_without_the_sqlalchemy_internals_the_store_leaves_pre_ping_to_sqlalchemy(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, missing: str, named: str
) -> None:
    """The store's own pre-ping reads the pool's pre-ping setting and marks
    connection records fresh. A SQLAlchemy release without either gets a
    WARNING naming the release and the internal, and the store leaves the
    test to SQLAlchemy's own pre-ping."""
    import sqlalchemy

    pytest.importorskip("asyncpg")
    engine = create_async_engine(_UNREACHABLE_ASYNCPG, pool_pre_ping=True)
    if missing == "pool":
        monkeypatch.delattr(engine.sync_engine.pool, "_pre_ping")
    else:
        monkeypatch.delattr("sqlalchemy.pool.base._ConnectionRecord.fresh")
    with caplog.at_level(logging.WARNING, logger="modulith.adapters.postgres"):
        store = PostgresPublicationStore(engine=engine)
    try:
        assert store._pre_ping is False
        assert [
            r.getMessage() for r in caplog.records if r.name == "modulith.adapters.postgres"
        ] == [
            f"SQLAlchemy {sqlalchemy.__version__} has no {named}, so the outbox store leaves "
            "pool_pre_ping's connection test to SQLAlchemy, which runs it before the store "
            "checks the connection's event loop: a call can test a connection another loop "
            "opened"
        ]
    finally:
        monkeypatch.undo()
        await store.dispose()
        await engine.dispose()


def test_the_installed_sqlalchemy_has_the_internals_the_store_pre_ping_uses() -> None:
    pytest.importorskip("asyncpg")
    engine = create_async_engine(_UNREACHABLE_ASYNCPG, pool_pre_ping=True)
    assert postgres_outbox._missing_pre_ping_internal(engine.sync_engine.pool) is None


class _Without:
    """Stands in for ``wrapped`` without its attribute ``name``."""

    def __init__(self, wrapped: Any, name: str) -> None:
        self._wrapped, self._name = wrapped, name

    def __getattr__(self, name: str) -> Any:
        if name == self._name:
            raise AttributeError(name)
        return getattr(self._wrapped, name)


class _WithoutDict:
    """Stands in for ``wrapped``, an ``AsyncAdaptedQueue``, as a type with
    ``__slots__``: its class answers ``_queue``, and it keeps no ``__dict__``."""

    __slots__ = ("_wrapped",)

    def __init__(self, wrapped: Any) -> None:
        self._wrapped = wrapped

    @property
    def _queue(self) -> Any:
        return self._wrapped._queue

    def __getattr__(self, name: str) -> Any:
        if name == "__dict__":
            raise AttributeError(name)
        return getattr(self._wrapped, name)


_SHARED_POOL_WARNING = (
    "SQLAlchemy {} on Python {} has no {}, so the outbox store's calls from every event loop "
    "share the engine's pool, as in 0.13.2: one from a second loop that has to wait for a "
    "free connection raises 'Queue is bound to a different event loop' or stalls for up to "
    "pool_timeout"
)


@pytest.mark.parametrize(
    "missing",
    [
        "OptionEngine(proxied, execution_options)",
        "sqlalchemy.util.queue.AsyncAdaptedQueue._queue",
        "sqlalchemy.util.queue.AsyncAdaptedQueue.__dict__",
        "asyncio.Queue._loop",
    ],
)
async def test_without_the_internals_of_other_loops_pools_the_store_shares_the_engines_pool(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    missing: str,
) -> None:
    """The pools of a second loop's store calls copy the engine through
    ``OptionEngine(proxied, execution_options)``, and the store reads which
    loop the engine's wait queue is bound to through the asyncio queue
    SQLAlchemy keeps as ``_queue`` in the wait queue's ``__dict__`` and its
    ``_loop``. A release without one got no WARNING: a changed ``OptionEngine``
    failed every such call with ``TypeError``, and with an unreadable wait
    queue the store went on as if no loop had ever waited on it, also with a
    wait queue type that keeps no ``__dict__``, which the check read past but
    the store's readers could not. Now the store names the release and the
    internal in one WARNING, and every loop's calls share the engine's pool,
    as in 0.13.2."""
    import platform

    import sqlalchemy

    engine = create_async_engine(
        f"sqlite+aiosqlite:///{tmp_path / 'loops.db'}", poolclass=AsyncAdaptedQueuePool
    )
    async with engine.begin() as conn:  # makes the pool's asyncio queue
        await conn.run_sync(Base.metadata.create_all)
    pool = cast(Any, engine.sync_engine.pool)
    if missing.startswith("OptionEngine"):

        def changed(self: Any, proxied: Any, execution_options: Any, extra: Any) -> None:
            raise AssertionError("never called")

        monkeypatch.setattr(postgres_outbox._OwnPoolEngine, "__init__", changed)
    elif missing.endswith("._queue"):
        monkeypatch.setattr(pool, "_pool", _Without(pool._pool, "_queue"))
    elif missing.endswith(".__dict__"):
        monkeypatch.setattr(pool, "_pool", _WithoutDict(pool._pool))
    else:
        monkeypatch.setitem(vars(pool._pool), "_queue", _Without(pool._pool._queue, "_loop"))
    with caplog.at_level(logging.WARNING, logger="modulith.adapters.postgres"):
        store = PostgresPublicationStore(engine=engine)
        elsewhere = asyncio.new_event_loop()
        try:
            assert await store.count_open() == 0
            assert _run_on_a_thread(elsewhere, store.count_open()) == 0
            assert store._loop_pools == {}
        finally:
            await store.dispose()
            await engine.dispose()
            elsewhere.close()
    expected = _SHARED_POOL_WARNING.format(
        sqlalchemy.__version__, platform.python_version(), missing
    )
    assert [r.getMessage() for r in caplog.records if " has no " in r.getMessage()] == [expected]


def test_without_option_engine_the_adapter_imports_and_the_store_shares_the_engines_pool(
    tmp_path: Path,
) -> None:
    """``sqlalchemy.engine.base.OptionEngine`` is private. A release without
    it failed the adapter's import with "requires SQLAlchemy (async)". Run in
    a subprocess, since the import has to happen without it."""
    import platform
    import subprocess
    import sys
    import textwrap

    import sqlalchemy

    code = textwrap.dedent(
        """
        import asyncio
        import logging
        import sys
        import threading

        import sqlalchemy.engine.base

        del sqlalchemy.engine.base.OptionEngine
        logging.basicConfig(level=logging.WARNING, format="%(message)s", stream=sys.stdout)

        from sqlalchemy.ext.asyncio import create_async_engine
        from sqlalchemy.pool import AsyncAdaptedQueuePool

        from modulith.adapters.postgres_outbox import Base, PostgresPublicationStore

        engine = create_async_engine(
            f"sqlite+aiosqlite:///{sys.argv[1]}", poolclass=AsyncAdaptedQueuePool
        )

        async def main():
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
            store = PostgresPublicationStore(engine=engine)
            await store.count_open()
            box = []
            thread = threading.Thread(target=lambda: box.append(asyncio.run(store.count_open())))
            thread.start()
            thread.join(30)
            print("other loop", box, "pools", len(store._loop_pools))
            await store.dispose()
            await engine.dispose()

        asyncio.run(main())
        """
    )
    proc = subprocess.run(  # from tmp_path, so it imports the modulith this test does
        [sys.executable, "-c", code, str(tmp_path / "loops.db")],
        capture_output=True,
        text=True,
        timeout=60,
        cwd=tmp_path,
    )
    assert proc.returncode == 0, f"stdout={proc.stdout!r}\nstderr={proc.stderr!r}"
    lines = proc.stdout.splitlines()
    assert lines[0] == _SHARED_POOL_WARNING.format(
        sqlalchemy.__version__, platform.python_version(), "sqlalchemy.engine.base.OptionEngine"
    )
    assert lines[-1] == "other loop [0] pools 0"


async def test_the_installed_sqlalchemy_has_the_internals_of_other_loops_pools(
    tmp_path: Path,
) -> None:
    engine = create_async_engine(
        f"sqlite+aiosqlite:///{tmp_path / 'loops.db'}", poolclass=AsyncAdaptedQueuePool
    )
    try:
        assert postgres_outbox._missing_loop_pool_internal(engine.sync_engine.pool) is None
        async with engine.connect():  # makes the pool's asyncio queue
            pass
        assert postgres_outbox._missing_loop_pool_internal(engine.sync_engine.pool) is None
    finally:
        await engine.dispose()


def test_a_driver_connection_without_a_loop_is_named_in_one_warning(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """The store tells which loop opened a connection from the driver
    connection's ``_loop``. A driver release without it gets a WARNING the
    first time, and the pool hands its connections to any loop."""

    class Loopless:
        pass

    class Adapted:
        driver_connection = Loopless()

    monkeypatch.setattr(postgres_outbox, "_loopless_drivers", set(), raising=False)
    with caplog.at_level(logging.WARNING, logger="modulith.adapters.postgres"):
        assert postgres_outbox._other_loop(Adapted()) is None
        assert postgres_outbox._other_loop(Adapted()) is None
    assert [r.getMessage() for r in caplog.records if r.name == "modulith.adapters.postgres"] == [
        f"{Loopless.__module__}.{Loopless.__qualname__} connections have no _loop, so the "
        "outbox store cannot tell which event loop opened one: the pool hands any of them "
        "to a call from any loop"
    ]


@pytest.mark.integration
async def test_disposing_the_engine_from_another_loop_closes_a_running_loops_connections_there(
    postgres_url: str,
) -> None:
    """``engine.dispose()`` from the test's loop closes every idle connection;
    the ones a loop running on another thread opened are closed on that loop,
    not from this thread, where closing would race that loop's reads of their
    sockets."""
    first, thread = _start_loop_on_a_thread()

    def on_first(coro: Any) -> Any:
        return asyncio.wrap_future(asyncio.run_coroutine_threadsafe(coro, first))

    engine = create_async_engine(postgres_url)
    store = PostgresPublicationStore(engine=engine)
    closed_on: dict[int, asyncio.AbstractEventLoop] = {}
    dialect: Any = engine.dialect

    def recording(close: Any) -> Any:
        def record(dbapi_connection: Any) -> None:
            driver = getattr(dbapi_connection, "driver_connection", None)
            if driver is not None:
                closed_on[id(driver)] = asyncio.get_running_loop()
            close(dbapi_connection)

        return record

    dialect.do_close = recording(dialect.do_close)
    dialect.do_terminate = recording(dialect.do_terminate)
    try:

        async def warm() -> list[Any]:
            conns = [await engine.connect() for _ in range(3)]
            opened = [(await conn.get_raw_connection()).driver_connection for conn in conns]
            for conn in conns:
                await conn.execute(text("SELECT 1"))
                await conn.close()
            return opened

        opened = await on_first(warm())
        await engine.dispose()
        await on_first(asyncio.sleep(0))
        assert [_is_closed(conn) for conn in opened] == [True] * 3
        assert [closed_on.get(id(conn)) for conn in opened] == [first] * 3
    finally:

        async def close() -> None:
            await store.dispose()
            await engine.dispose()

        await on_first(close())
        _stop_loop_on_a_thread(first, thread)


async def _assert_a_second_loop_leaves_the_first_loops_connections_alone(url: str) -> None:
    """The first loop opens three pooled connections on the engine, not
    through the store, and keeps running. Store calls from the test's loop are
    never handed one of them and get connections of their own; the first
    loop's calls still work afterwards."""
    first, thread = _start_loop_on_a_thread()

    def on_first(coro: Any) -> Any:
        return asyncio.wrap_future(asyncio.run_coroutine_threadsafe(coro, first))

    engine = create_async_engine(url)
    store = PostgresPublicationStore(engine=engine)
    handed = _record_handovers(engine)
    try:

        async def warm() -> None:
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
            conns = [await engine.connect() for _ in range(3)]
            for conn in conns:
                await conn.execute(text("SELECT 1"))
                await conn.close()

        await on_first(warm())
        assert cast(Any, engine.sync_engine.pool).checkedin() == 3
        assert [await store.count_open() for _ in range(3)] == [0, 0, 0]
        if store.supports_advisory_lock:
            key = uuid4()
            handle = await store.try_lock_publication(key)
            assert handle is not None
            await store.unlock_publication(handle, key)
        assert [await on_first(store.count_open()) for _ in range(3)] == [0, 0, 0]
        assert handed == []
    finally:

        async def close() -> None:
            await store.dispose()
            await engine.dispose()

        await on_first(close())
        _stop_loop_on_a_thread(first, thread)


@pytest.mark.integration
async def test_a_second_loop_leaves_the_first_loops_asyncpg_connections_alone(
    postgres_url: str,
) -> None:
    await _assert_a_second_loop_leaves_the_first_loops_connections_alone(postgres_url)


@pytest.mark.integration
async def test_a_second_loop_leaves_the_first_loops_aiomysql_connections_alone(
    mysql_url: str,
) -> None:
    await _assert_a_second_loop_leaves_the_first_loops_connections_alone(mysql_url)


async def _assert_a_loop_that_connects_while_the_store_runs_elsewhere_is_seen(url: str) -> None:
    """The store's loop calls it, then disposes the engine's idle connections;
    another loop opens a connection on the engine itself (the application's
    own sessions) and keeps running. Store calls from the store's loop and
    from the test's loop are never handed that connection and get connections
    of their own."""
    store_loop, store_thread = _start_loop_on_a_thread()
    other, other_thread = _start_loop_on_a_thread()

    def on(loop: asyncio.AbstractEventLoop, coro: Any) -> Any:
        return asyncio.wrap_future(asyncio.run_coroutine_threadsafe(coro, loop))

    engine = create_async_engine(url)
    store = PostgresPublicationStore(engine=engine)
    handed = _record_handovers(engine)
    try:

        async def set_up() -> int:
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
            count = await store.count_open()
            await engine.dispose()
            return count

        async def connect() -> None:
            async with engine.connect() as conn:
                await conn.execute(text("SELECT 1"))

        assert await on(store_loop, set_up()) == 0
        await on(other, connect())
        assert cast(Any, engine.sync_engine.pool).checkedin() == 1
        assert await on(store_loop, store.count_open()) == 0
        assert await store.count_open() == 0
        assert handed == []
    finally:
        await on(other, engine.dispose())
        _stop_loop_on_a_thread(other, other_thread)

        async def close() -> None:
            await store.dispose()
            await engine.dispose()

        await on(store_loop, close())
        _stop_loop_on_a_thread(store_loop, store_thread)


@pytest.mark.integration
async def test_a_loop_that_opens_asyncpg_connections_while_the_store_runs_elsewhere_is_seen(
    postgres_url: str,
) -> None:
    await _assert_a_loop_that_connects_while_the_store_runs_elsewhere_is_seen(postgres_url)


@pytest.mark.integration
async def test_a_loop_that_opens_aiomysql_connections_while_the_store_runs_elsewhere_is_seen(
    mysql_url: str,
) -> None:
    await _assert_a_loop_that_connects_while_the_store_runs_elsewhere_is_seen(mysql_url)


# ---------------------------------------------------------------------------
# Lease claims stay exclusive under concurrent sweepers on every dialect
# ---------------------------------------------------------------------------


async def _assert_concurrent_sweepers_claim_each_row_once(
    engines: list[Any], *, rounds: int = 8, rows: int = 20
) -> None:
    """Every round, all stores call ``claim_batch`` at once over the same
    all-claimable table. Each row must be claimed by exactly one sweeper, and
    the token that sweeper returned must be the one stored on the row."""
    stores = [PostgresPublicationStore(engine=eng) for eng in engines]
    try:
        seeded = datetime.now(UTC) - timedelta(seconds=5)
        ids = set()
        for i in range(rows):
            pub = _pub(i, published_at=seeded)
            await stores[0].save(pub)
            ids.add(pub.id)
        sessionmaker = async_sessionmaker(engines[0])
        for _ in range(rounds):
            async with sessionmaker() as s:
                await s.execute(
                    update(EventPublicationRow).values(claim_until=None, claim_token=None)
                )
                await s.commit()
            batches = await asyncio.gather(
                *(
                    store.claim_batch(
                        owner=f"sweeper-{n}",
                        batch_size=100,
                        lease_seconds=60,
                        older_than=timedelta(0),
                    )
                    for n, store in enumerate(stores)
                )
            )
            claimed = [p.id for batch in batches for p in batch]
            assert len(claimed) == len(set(claimed)), "a row was claimed by two sweepers"
            assert set(claimed) == ids
            async with sessionmaker() as s:
                result = await s.execute(
                    select(EventPublicationRow.id, EventPublicationRow.claim_token)
                )
                stored = {row_id: token for row_id, token in result}
            returned = {p.id: p.claim_token for batch in batches for p in batch}
            assert returned == stored
    finally:
        for store in stores:
            await store.dispose()


async def test_concurrent_sweepers_claim_each_row_once_on_sqlite(tmp_path: Path) -> None:
    url = f"sqlite+aiosqlite:///{tmp_path / 'claims.db'}"
    engines = [
        # A claim waits for its turn at the one write lock, however long the others hold it.
        create_async_engine(url, poolclass=NullPool, connect_args={"timeout": 60})
        for _ in range(4)
    ]
    async with engines[0].begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    try:
        await _assert_concurrent_sweepers_claim_each_row_once(engines)
    finally:
        for eng in engines:
            await eng.dispose()


@pytest.mark.integration
async def test_concurrent_sweepers_claim_each_row_once_on_mysql(mysql_url: str) -> None:
    engines = [create_async_engine(mysql_url) for _ in range(4)]
    async with engines[0].begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
        await conn.run_sync(Base.metadata.create_all)
    try:
        await _assert_concurrent_sweepers_claim_each_row_once(engines)
    finally:
        async with engines[0].begin() as conn:
            await conn.run_sync(Base.metadata.drop_all)
        for eng in engines:
            await eng.dispose()


@pytest.mark.integration
async def test_concurrent_sweepers_survive_mysql_deadlocks_at_serializable(
    mysql_url: str,
) -> None:
    """At SERIALIZABLE, InnoDB turns the claim's plain SELECT into a locking
    read, so concurrent claimers deadlock (error 1213) on their UPDATEs. The
    claim transaction is retried instead of costing the sweep."""
    engines = [create_async_engine(mysql_url, isolation_level="SERIALIZABLE") for _ in range(4)]
    async with engines[0].begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
        await conn.run_sync(Base.metadata.create_all)
    try:
        await _assert_concurrent_sweepers_claim_each_row_once(engines, rounds=6, rows=40)
    finally:
        async with engines[0].begin() as conn:
            await conn.run_sync(Base.metadata.drop_all)
        for eng in engines:
            await eng.dispose()


@pytest.mark.parametrize("locked", [False, True], ids=["unlocked", "mysql-skip-locked"])
@pytest.mark.parametrize(
    ("error_code", "attempts"), [(1213, 3), (1205, 1)], ids=["deadlock", "lock-wait-timeout"]
)
async def test_claim_retries_only_a_deadlock_and_gives_up_after_three_attempts(
    engine: Any, monkeypatch: pytest.MonkeyPatch, error_code: int, attempts: int, locked: bool
) -> None:
    store = PostgresPublicationStore(engine=engine)
    store._mysql_skip_locked = locked
    calls = 0

    async def fail(*args: Any, **kwargs: Any) -> None:
        nonlocal calls
        calls += 1
        raise OperationalError("UPDATE", {}, Exception(error_code, "mysql error"))

    monkeypatch.setattr(store, "_claim_locked" if locked else "_claim_unlocked", fail)
    try:
        with pytest.raises(OperationalError):
            await store.claim_batch(
                owner="s", batch_size=10, lease_seconds=60, older_than=timedelta(0)
            )
    finally:
        await store.dispose()
    assert calls == attempts


@pytest.mark.parametrize(
    ("error_code", "refused"),
    [(1064, True), (1235, True), (1205, False)],
    ids=["syntax-error", "not-supported-yet", "lock-wait-timeout"],
)
async def test_a_server_too_old_for_skip_locked_is_asked_once_and_still_claimed_from(
    engine: Any, error_code: int, refused: bool
) -> None:
    """MySQL before 8.0.1 and MariaDB before 10.6. SQLite takes the same path
    without the clause, so the server's answer is raised here."""
    store = PostgresPublicationStore(engine=engine)
    store._mysql_skip_locked = True
    asked = 0

    def answer(orm_execute_state: Any) -> None:
        nonlocal asked
        for_update = getattr(orm_execute_state.statement, "_for_update_arg", None)
        if for_update is not None and for_update.skip_locked:
            asked += 1
            raise OperationalError(
                "SELECT ... FOR UPDATE SKIP LOCKED", {}, Exception(error_code, "mysql error")
            )

    sa_event.listen(Session, "do_orm_execute", answer)
    publications = [_pub(1), _pub(2)]
    for publication in publications:
        await store.save(publication)

    async def claim() -> list[UUID]:
        batch = await store.claim_batch(
            owner="s", batch_size=1, lease_seconds=60, older_than=timedelta(0)
        )
        return [pub.id for pub in batch]

    try:
        if refused:
            assert await claim() == [publications[0].id]
            assert await claim() == [publications[1].id]
        else:
            with pytest.raises(OperationalError):
                await claim()
    finally:
        sa_event.remove(Session, "do_orm_execute", answer)
        await store.dispose()
    assert asked == 1


@pytest.mark.integration
async def test_concurrent_sweepers_claim_each_row_once_on_postgres(pg_engine: Any) -> None:
    await _assert_concurrent_sweepers_claim_each_row_once([pg_engine] * 4)


# ---------------------------------------------------------------------------
# A task spawned inside a bound request must not publish into the dead binding
# ---------------------------------------------------------------------------


async def _completed_rows(engine: Any) -> int:
    async with async_sessionmaker(engine)() as s:
        rows = (await s.execute(select(EventPublicationRow))).scalars().all()
        return sum(1 for r in rows if r.completed_at is not None)


async def test_task_spawned_in_bound_request_publishes_after_unbind_is_delivered(
    engine: Any,
) -> None:
    """``asyncio.create_task`` copies the request's context, binding included.
    Once the request calls ``unbind_session`` that binding is over: a publish
    from the task afterwards must take the unbound path and be delivered,
    instead of being added to a session nobody will commit again."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), start_loop=False)
    _bootstrap_with_listener(record)
    go = asyncio.Event()

    async def follow_up() -> None:
        await go.wait()
        await publish(G04Event(value=2))

    async with async_sessionmaker(engine)() as session:
        token = bind_session(session)
        try:
            await publish(G04Event(value=1))
            task = asyncio.create_task(follow_up())
            await session.commit()
        finally:
            unbind_session(token)
    await store.wait_for_dispatch()

    go.set()
    await task
    await store.wait_for_dispatch()

    assert received == [1, 2]
    assert await store.find_incomplete(timedelta(0)) == []


async def test_bound_session_reused_across_commits_enlists_every_publish(engine: Any) -> None:
    """A session stays bound across several commits (autobegin opens a new
    transaction after each ``commit()``); every publish in that span is
    persisted in the session and dispatched after its own commit.
    Each commit's dispatch is an independent task, so delivery order across
    commits is not guaranteed."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), start_loop=False)
    _bootstrap_with_listener(record)

    async with async_sessionmaker(engine)() as session:
        token = bind_session(session)
        try:
            await publish(G04Event(value=1))
            await session.commit()
            await publish(G04Event(value=2))
            await session.commit()
        finally:
            unbind_session(token)
    await store.wait_for_dispatch()

    assert sorted(received) == [1, 2]
    assert await _completed_rows(engine) == 2


# ---------------------------------------------------------------------------
# After-commit dispatch and the lease sweep must not both deliver one row
# ---------------------------------------------------------------------------


async def test_renew_claim_refuses_a_completed_row(engine: Any) -> None:
    """The lease sweep re-arms each claimed row right before dispatching it.
    A row completed under that claim meanwhile must fail the re-arm, so the
    sweep does not deliver it a second time."""
    store = PostgresPublicationStore(engine=engine)
    pub = _pub(1)
    await store.save(pub)
    [claimed] = await store.claim_batch(
        owner="sweeper", batch_size=10, lease_seconds=60, older_than=timedelta(0)
    )
    assert claimed.claim_token is not None
    await store.mark_complete(pub.id)

    assert await store.renew_claim(pub.id, claimed.claim_token, 60) is False


async def test_after_commit_dispatch_skips_a_row_the_sweep_has_claimed(
    engine: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    await _assert_after_commit_leaves_a_sweep_claimed_row(engine, monkeypatch)


@pytest.mark.integration
async def test_after_commit_dispatch_skips_a_row_the_sweep_has_claimed_on_postgres(
    pg_engine: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    await _assert_after_commit_leaves_a_sweep_claimed_row(pg_engine, monkeypatch)


async def _assert_after_commit_leaves_a_sweep_claimed_row(
    engine: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The crash sweep can claim a freshly committed row before its
    after-commit dispatch runs. The after-commit path must then leave the row
    to the sweep, so the listener runs exactly once."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), claim_strategy="lease", start_loop=False)
    _bootstrap_with_listener(record)
    pub = _pub(1)
    await store.save(pub)
    real_claim_batch = store.claim_batch

    async def claim_then_after_commit_runs(**kwargs: Any) -> list[EventPublication]:
        claimed = await real_claim_batch(**kwargs)
        await store._dispatch_after_commit(pub.id)
        return claimed

    monkeypatch.setattr(store, "claim_batch", claim_then_after_commit_runs)

    await outbox._sweep(timedelta(0))

    assert received == [1]
    assert await _completed_rows(engine) == 1


@pytest.mark.parametrize("strategy", ["lease", "none"])
async def test_after_commit_dispatch_skips_a_row_already_completed(
    engine: Any, strategy: str
) -> None:
    """When a sweep delivers and completes the row before the after-commit
    task loads it, the after-commit task must not deliver it again."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), claim_strategy=strategy, start_loop=False)
    _bootstrap_with_listener(record)
    pub = _pub(1)
    await store.save(pub)

    await outbox._sweep(timedelta(0))
    await store._dispatch_after_commit(pub.id)

    assert received == [1]
    assert await _completed_rows(engine) == 1


async def test_after_commit_dispatch_respects_backoff_under_lease(
    engine: Any, caplog: pytest.LogCaptureFixture
) -> None:
    """A row that failed recently waits out its retry backoff, as it does in
    the sweep and under the advisory lock. The after-commit task must leave it
    unclaimed for the sweep, then deliver it once the backoff has elapsed."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), claim_strategy="lease", start_loop=False)
    _bootstrap_with_listener(record)
    pub = _pub(1, attempt_count=9, last_attempt_at=datetime.now(UTC))
    await store.save(pub)

    with caplog.at_level(logging.DEBUG, logger="modulith.adapters.postgres"):
        await store._dispatch_after_commit(pub.id)

    assert received == []
    row = await _stored_row(engine, pub.id)
    assert (row.claim_token, row.completed_at, row.attempt_count) == (None, None, 9)
    skips = [
        r.getMessage()
        for r in caplog.records
        if r.name == "modulith.adapters.postgres"
        and r.levelno == logging.DEBUG
        and "backoff" in r.getMessage()
    ]
    assert len(skips) == 1
    assert str(pub.id) in skips[0]

    async with async_sessionmaker(engine)() as s:
        await s.execute(
            update(EventPublicationRow)
            .where(EventPublicationRow.id == pub.id)
            .values(last_attempt_at=datetime.now(UTC) - timedelta(hours=1))
        )
        await s.commit()
    await store._dispatch_after_commit(pub.id)

    assert received == [1]
    assert await _completed_rows(engine) == 1


async def test_sweep_cannot_claim_a_row_after_commit_is_delivering(
    engine: Any, skip_loop_time: Callable[[float], None]
) -> None:
    await _assert_sweep_cannot_claim_a_row_after_commit_is_delivering(engine, skip_loop_time)


@pytest.mark.integration
async def test_sweep_cannot_claim_a_row_after_commit_is_delivering_on_postgres(
    pg_engine: Any, skip_loop_time: Callable[[float], None]
) -> None:
    await _assert_sweep_cannot_claim_a_row_after_commit_is_delivering(pg_engine, skip_loop_time)


async def _claims_of_a_peer_while_a_lease_passes(
    store: PostgresPublicationStore,
    engine: Any,
    publication_id: UUID,
    skip_loop_time: Callable[[float], None],
) -> list[EventPublication]:
    """What a peer's sweep takes while the loop's clock runs past the default lease
    of 60 s, each time after the renewal that is due every third of it."""
    claims: list[EventPublication] = []
    for _ in range(4):
        held_until = (await _stored_row(engine, publication_id)).claim_until
        skip_loop_time(21.0)
        async with asyncio.timeout(60):
            while (await _stored_row(engine, publication_id)).claim_until == held_until:
                await asyncio.sleep(0.01)
        claims += await store.claim_batch(
            owner="peer", batch_size=10, lease_seconds=60, older_than=timedelta(0)
        )
    return claims


async def _assert_sweep_cannot_claim_a_row_after_commit_is_delivering(
    engine: Any, skip_loop_time: Callable[[float], None]
) -> None:
    """The after-commit path claims its row before delivering it. A peer's
    sweep must find the row held for the whole delivery, even when the
    listener outlives one lease length, and the fenced completion must land."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), start_loop=False)
    entered = asyncio.Event()
    release = asyncio.Event()

    async def slow(event: G04Event) -> None:
        received.append(event.value)
        entered.set()
        await release.wait()

    _bootstrap_with_listener(slow)
    pub = _pub(1, slow)
    await store.save(pub)

    task = asyncio.create_task(store._dispatch_after_commit(pub.id))
    await entered.wait()
    peer_claims = await _claims_of_a_peer_while_a_lease_passes(
        store, engine, pub.id, skip_loop_time
    )
    release.set()
    await task

    assert peer_claims == []
    assert received == [1]
    assert await _completed_rows(engine) == 1


async def test_retry_all_holds_a_claim_on_a_resubmitted_row_while_it_delivers(
    engine: Any, skip_loop_time: Callable[[float], None]
) -> None:
    """``retry_all_dead_lettered`` reopens a dead row and delivers it under the
    claim a sweep would take, so a peer's ``claim_batch`` cannot take the row
    while the listener runs, even past one lease length."""
    store = PostgresPublicationStore(engine=engine, dead_letter_after_attempts=2)
    outbox.configure(
        store,
        JsonEventSerializer(),
        dead_letter_after_attempts=2,
        start_loop=False,
    )
    entered = asyncio.Event()
    release = asyncio.Event()

    async def slow(event: G04Event) -> None:
        received.append(event.value)
        entered.set()
        await release.wait()

    _bootstrap_with_listener(slow)
    pub = _pub(1, slow, attempt_count=2, last_error="boom")
    await store.save(pub)

    task = asyncio.create_task(outbox.retry_all_dead_lettered())
    await entered.wait()
    peer_claims = await _claims_of_a_peer_while_a_lease_passes(
        store, engine, pub.id, skip_loop_time
    )
    release.set()
    resubmitted = await task

    assert peer_claims == []
    assert resubmitted == 1
    assert received == [1]
    assert await _completed_rows(engine) == 1


async def test_retry_all_leaves_a_row_a_peer_claimed_to_that_peer(engine: Any) -> None:
    """A row a peer's sweep claims between the reset and the delivery is the
    peer's to deliver; retry-all must not deliver it a second time."""
    store = PostgresPublicationStore(engine=engine, dead_letter_after_attempts=2)
    outbox.configure(store, JsonEventSerializer(), dead_letter_after_attempts=2, start_loop=False)
    _bootstrap_with_listener(record)
    await store.save(_pub(1, attempt_count=2, last_error="boom"))
    real_reopen = store.reopen

    async def reopen_then_peer_claims(publication_id: UUID) -> bool:
        reopened = await real_reopen(publication_id)
        await store.claim_batch(
            owner="peer", batch_size=10, lease_seconds=60, older_than=timedelta(0)
        )
        return reopened

    store.reopen = reopen_then_peer_claims  # type: ignore[method-assign]

    resubmitted = await outbox.retry_all_dead_lettered()

    assert resubmitted == 1
    assert received == []
    assert await _completed_rows(engine) == 0


async def _assert_a_dead_letter_retried_elsewhere_is_delivered_once(
    engine: Any, completion_mode: str, claim_strategy: str = "lease"
) -> None:
    """``--retry-all`` works through a list it read at the start. While its first
    event is delivered, somebody else retries the second one, and under
    ``delete`` and ``archive`` that row is gone when its turn comes."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(
        store,
        JsonEventSerializer(),
        completion_mode=completion_mode,
        claim_strategy=claim_strategy,
        start_loop=False,
    )
    now = datetime.now(UTC)

    async def handler(event: G04Event) -> None:
        received.append(event.value)
        if event.value == 1:
            assert await outbox.force_retry(second.id) == "retried"

    _bootstrap_with_listener(handler)
    first = _pub(1, handler, attempt_count=10, published_at=now - timedelta(seconds=9))
    second = _pub(2, handler, attempt_count=10, published_at=now)
    for pub in (first, second):
        await store.save(pub)
    completed_before = await store.count_completed() + await store.count_archived()

    resubmitted = await outbox.retry_all_dead_lettered()

    assert received == [1, 2]
    assert resubmitted == 1
    assert await store.count_open() == await store.count_dead_lettered() == 0
    completed = await store.count_completed() + await store.count_archived()
    assert completed - completed_before == (0 if completion_mode == "delete" else 2)


@pytest.mark.parametrize("claim_strategy", ["lease", "none"])
@pytest.mark.parametrize("completion_mode", ["update", "delete", "archive"])
async def test_a_dead_letter_retried_elsewhere_is_delivered_once_on_sqlite(
    engine: Any, completion_mode: str, claim_strategy: str
) -> None:
    await _assert_a_dead_letter_retried_elsewhere_is_delivered_once(
        engine, completion_mode, claim_strategy
    )


@pytest.mark.integration
@pytest.mark.parametrize("claim_strategy", ["lease", "advisory_lock"])
@pytest.mark.parametrize("completion_mode", ["update", "delete", "archive"])
async def test_a_dead_letter_retried_elsewhere_is_delivered_once_on_postgres(
    pg_engine: Any, completion_mode: str, claim_strategy: str
) -> None:
    await _assert_a_dead_letter_retried_elsewhere_is_delivered_once(
        pg_engine, completion_mode, claim_strategy
    )


@pytest.mark.integration
@pytest.mark.parametrize("completion_mode", ["update", "delete", "archive"])
async def test_a_dead_letter_retried_elsewhere_is_delivered_once_on_mysql(
    mysql_url: str, completion_mode: str
) -> None:
    async with _mysql_engine(mysql_url) as engine:
        await _assert_a_dead_letter_retried_elsewhere_is_delivered_once(engine, completion_mode)


async def test_retry_all_under_advisory_lock_delivers_while_holding_the_row_lock(
    tmp_path: Path,
) -> None:
    """Under ``advisory_lock`` a resubmitted row is delivered through the
    advisory sweep's lock/re-read/unlock path, so the row's lock is held from
    before the listener runs until after it returns."""
    eng, store = await _advisory_store_with_one_lock_connection(tmp_path)
    outbox.configure(
        store,
        JsonEventSerializer(),
        dead_letter_after_attempts=2,
        claim_strategy="advisory_lock",
        start_loop=False,
    )
    steps: list[str] = []

    async def traced(event: G04Event) -> None:
        steps.append("deliver")

    _bootstrap_with_listener(traced)
    pub = _pub(1, traced, attempt_count=2, last_error="boom")
    store.dead_letter_after_attempts = 2
    await store.save(pub)
    real_lock, real_unlock = store.try_lock_publication, store.unlock_publication

    async def lock(publication_id: Any) -> object | None:
        steps.append("lock")
        return await real_lock(publication_id)

    async def unlock(handle: Any, publication_id: Any) -> None:
        steps.append("unlock")
        await real_unlock(handle, publication_id)

    store.try_lock_publication = lock  # type: ignore[method-assign]
    store.unlock_publication = unlock  # type: ignore[method-assign]
    try:
        resubmitted = await outbox.retry_all_dead_lettered()
        completed = await _completed_rows(eng)
    finally:
        await store.dispose()
        await eng.dispose()

    assert resubmitted == 1
    assert steps == ["lock", "deliver", "unlock"]
    assert completed == 1


async def test_retry_all_under_advisory_lock_without_a_lock_connection_leaves_the_row_to_the_sweep(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """When the lock pool has no free connection, retry-all logs one WARNING
    naming the row and carries on. The row stays reopened and undelivered for
    the sweep."""
    eng, store = await _advisory_store_with_one_lock_connection(tmp_path)
    outbox.configure(
        store,
        JsonEventSerializer(),
        dead_letter_after_attempts=2,
        claim_strategy="advisory_lock",
        start_loop=False,
    )
    store.dead_letter_after_attempts = 2
    _bootstrap_with_listener(record)
    pub = _pub(1, attempt_count=2, last_error="boom")
    await store.save(pub)
    holder_id = uuid4()
    holder = await store.try_lock_publication(holder_id)
    assert holder is not None
    try:
        with caplog.at_level(logging.WARNING):
            resubmitted = await outbox.retry_all_dead_lettered()
        delivered_during_wait = list(received)
        left = await store.find_incomplete(timedelta(0))
        await store.unlock_publication(holder, holder_id)
        await outbox._sweep(timedelta(0))
        completed = await _completed_rows(eng)
    finally:
        await store.dispose()
        await eng.dispose()

    logged = _logged_at_warning_or_above(caplog)
    assert [(level, has_traceback) for level, _, has_traceback in logged] == [("WARNING", False)]
    assert str(pub.id) in logged[0][1]
    assert resubmitted == 1
    assert delivered_during_wait == []
    assert [(p.id, p.attempt_count) for p in left] == [(pub.id, 0)]
    assert received == [1]
    assert completed == 1


async def test_force_retry_leaves_a_row_a_peer_claimed_to_that_peer(engine: Any) -> None:
    """A row a live peer's claim holds is the peer's to deliver: force_retry
    reports it held and leaves the row, its claim and the listener untouched."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), start_loop=False)
    _bootstrap_with_listener(record)
    pub = _pub(1)
    await store.save(pub)
    [held] = await store.claim_batch(
        owner="peer", batch_size=10, lease_seconds=60, older_than=timedelta(0)
    )

    outcome = await outbox.force_retry(pub.id)

    row = await _stored_row(engine, pub.id)
    assert outcome == "held"
    assert received == []
    assert (row.claim_owner, row.claim_token, row.completed_at) == ("peer", held.claim_token, None)


async def test_retry_all_leaves_a_row_that_failed_elsewhere_to_the_retry_loop(
    engine: Any,
) -> None:
    """Somebody else retried it while the list was worked through, and it is on
    its fresh budget now: starting that over would hide the failure."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), start_loop=False)

    async def handler(event: G04Event) -> None:
        received.append(event.value)
        if event.value == 2:
            raise RuntimeError("card declined")
        assert await outbox.force_retry(second.id) == "failed"

    _bootstrap_with_listener(handler)
    first = _pub(1, handler, attempt_count=10, published_at=datetime.now(UTC) - timedelta(hours=1))
    second = _pub(2, handler, attempt_count=10)
    for pub in (first, second):
        await store.save(pub)

    assert await outbox.retry_all_dead_lettered() == 1

    assert received == [1, 2]
    row = await _stored_row(engine, second.id)
    assert (row.attempt_count, row.last_error) == (1, "RuntimeError: card declined")


@pytest.mark.parametrize("claim_strategy", ["lease", "none"])
async def test_force_retry_does_not_bring_back_a_row_delivered_after_it_was_read(
    engine: Any, claim_strategy: str
) -> None:
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(
        store,
        JsonEventSerializer(),
        completion_mode="delete",
        claim_strategy=claim_strategy,
        start_loop=False,
    )
    _bootstrap_with_listener(record)
    pub = _pub(1, attempt_count=10, last_error="boom")
    await store.save(pub)
    real_find = store.find_by_id

    async def find_then_peer_delivers(publication_id: UUID) -> EventPublication | None:
        found = await real_find(publication_id)
        await store.delete(publication_id)
        return found

    store.find_by_id = find_then_peer_delivers  # type: ignore[method-assign]

    assert await outbox.force_retry(pub.id) == "held"
    assert received == []
    assert await store.count_open() == await store.count_dead_lettered() == 0


async def test_force_retry_delivers_the_row_of_a_process_that_died(engine: Any) -> None:
    """Its claim has lapsed, so nobody holds the row: a retry somebody asked for
    does not wait for the next sweep, and is not charged for the interruption."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), start_loop=False)
    _bootstrap_with_listener(record)
    pub = _pub(1, attempt_count=3, last_error="boom")
    await store.save(pub)
    await _claim_start_and_die(store, engine)

    outcome = await outbox.force_retry(pub.id)

    row = await _stored_row(engine, pub.id)
    assert outcome == "retried"
    assert received == [1]
    assert (row.attempt_count, row.completed_at is not None) == (3, True)


async def test_after_commit_dispatch_leaves_a_lapsed_claim_to_the_sweep(engine: Any) -> None:
    """The sweep charges the interrupted delivery; taking the row here would not."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), start_loop=False)
    _bootstrap_with_listener(record)
    pub = _pub(1)
    await store.save(pub)
    await _claim_start_and_die(store, engine)

    await store._dispatch_after_commit(pub.id)

    assert received == []
    await outbox._sweep(timedelta(0))
    assert (await _stored_row(engine, pub.id)).attempt_count == 1


async def test_force_retry_gives_a_dead_lettered_row_a_fresh_budget_and_delivers_it_once(
    engine: Any,
) -> None:
    store = PostgresPublicationStore(engine=engine, dead_letter_after_attempts=2)
    outbox.configure(store, JsonEventSerializer(), dead_letter_after_attempts=2, start_loop=False)
    _bootstrap_with_listener(record)
    pub = _pub(1, attempt_count=2, last_error="boom")
    await store.save(pub)

    outcome = await outbox.force_retry(pub.id)

    row = await _stored_row(engine, pub.id)
    assert outcome == "retried"
    assert received == [1]
    assert (row.attempt_count, row.last_error, row.completed_at is not None) == (0, None, True)


@pytest.mark.parametrize("claim_strategy", ["lease", "none"])
async def test_force_retry_reopens_a_row_that_died_under_a_lower_attempt_limit(
    engine: Any, claim_strategy: str
) -> None:
    """The row is dead because the store flagged it, not because its attempts
    reach the limit configured today."""
    old_limit = PostgresPublicationStore(engine=engine, dead_letter_after_attempts=2)
    pub = _pub(1, attempt_count=2, last_error="boom")
    await old_limit.save(pub)
    store = PostgresPublicationStore(engine=engine, dead_letter_after_attempts=10)
    outbox.configure(
        store,
        JsonEventSerializer(),
        dead_letter_after_attempts=10,
        claim_strategy=claim_strategy,
        start_loop=False,
    )
    _bootstrap_with_listener(record)

    outcome = await outbox.force_retry(pub.id)

    row = await _stored_row(engine, pub.id)
    assert outcome == "retried"
    assert received == [1]
    assert (row.attempt_count, row.is_dead_lettered, row.completed_at is not None) == (
        0,
        False,
        True,
    )


@pytest.mark.parametrize("claim_strategy", ["lease", "none"])
async def test_force_retry_reports_a_listener_that_failed_again(
    engine: Any, claim_strategy: str
) -> None:
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), claim_strategy=claim_strategy, start_loop=False)

    async def declines(event: G04Event) -> None:
        raise RuntimeError("card declined")

    _bootstrap_with_listener(declines)
    pub = _pub(1, declines, attempt_count=10, last_error="boom")
    await store.save(pub)

    outcome = await outbox.force_retry(pub.id)

    row = await _stored_row(engine, pub.id)
    assert outcome == "failed"
    assert (row.attempt_count, row.last_error) == (1, "RuntimeError: card declined")


async def test_force_retry_under_advisory_lock_reports_a_listener_that_failed_again(
    tmp_path: Path,
) -> None:
    eng, store = await _advisory_store_with_one_lock_connection(tmp_path)
    outbox.configure(store, JsonEventSerializer(), claim_strategy="advisory_lock", start_loop=False)

    async def declines(event: G04Event) -> None:
        raise RuntimeError("card declined")

    _bootstrap_with_listener(declines)
    pub = _pub(1, declines)
    await store.save(pub)
    try:
        assert await outbox.force_retry(pub.id) == "failed"
    finally:
        await store.dispose()
        await eng.dispose()


async def test_force_retry_delivers_an_unclaimed_failed_row_inside_its_backoff(
    engine: Any,
) -> None:
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), start_loop=False)
    _bootstrap_with_listener(record)
    pub = _pub(1, attempt_count=9, last_error="boom", last_attempt_at=datetime.now(UTC))
    await store.save(pub)
    assert not outbox._backoff_elapsed(pub)

    outcome = await outbox.force_retry(pub.id)

    assert outcome == "retried"
    assert received == [1]
    assert await _completed_rows(engine) == 1


async def test_force_retry_under_advisory_lock_delivers_a_row_inside_its_backoff(
    tmp_path: Path,
) -> None:
    eng, store = await _advisory_store_with_one_lock_connection(tmp_path)
    outbox.configure(store, JsonEventSerializer(), claim_strategy="advisory_lock", start_loop=False)
    _bootstrap_with_listener(record)
    pub = _pub(1, attempt_count=9, last_error="boom", last_attempt_at=datetime.now(UTC))
    await store.save(pub)
    assert not outbox._backoff_elapsed(pub)
    try:
        outcome = await outbox.force_retry(pub.id)
        completed = await _completed_rows(eng)
    finally:
        await store.dispose()
        await eng.dispose()

    assert outcome == "retried"
    assert received == [1]
    assert completed == 1


@pytest.mark.integration
async def test_force_retry_under_advisory_lock_leaves_a_row_a_peer_has_locked(
    pg_engine: Any,
) -> None:
    store = PostgresPublicationStore(engine=pg_engine)
    outbox.configure(store, JsonEventSerializer(), claim_strategy="advisory_lock", start_loop=False)
    _bootstrap_with_listener(record)
    pub = _pub(1)
    await store.save(pub)
    peer_handle = await store.try_lock_publication(pub.id)
    assert peer_handle is not None
    try:
        outcome = await outbox.force_retry(pub.id)
        delivered_under_peer_lock = list(received)
    finally:
        await store.unlock_publication(peer_handle, pub.id)

    assert outcome == "held"
    assert delivered_under_peer_lock == []
    assert await _completed_rows(pg_engine) == 0


@pytest.mark.integration
async def test_advisory_after_commit_holds_the_lock_for_its_delivery(pg_engine: Any) -> None:
    """Under ``advisory_lock`` the after-commit path delivers under the row's
    advisory lock, so a peer's advisory sweep cannot lock and re-deliver the
    row while that delivery runs."""
    store = PostgresPublicationStore(engine=pg_engine)
    outbox.configure(store, JsonEventSerializer(), claim_strategy="advisory_lock", start_loop=False)
    entered = asyncio.Event()
    release = asyncio.Event()

    async def slow(event: G04Event) -> None:
        received.append(event.value)
        entered.set()
        await release.wait()

    _bootstrap_with_listener(slow)
    pub = _pub(1, slow)
    await store.save(pub)

    task = asyncio.create_task(store._dispatch_after_commit(pub.id))
    await entered.wait()
    peer_handle = await store.try_lock_publication(pub.id)
    if peer_handle is not None:
        await store.unlock_publication(peer_handle, pub.id)
    release.set()
    await task

    assert peer_handle is None
    assert received == [1]
    assert await _completed_rows(pg_engine) == 1
    after_handle = await store.try_lock_publication(pub.id)
    assert after_handle is not None
    await store.unlock_publication(after_handle, pub.id)


@pytest.mark.integration
async def test_advisory_after_commit_skips_a_row_a_peer_has_locked(pg_engine: Any) -> None:
    """When a peer's advisory sweep holds the row's lock, the after-commit
    path must leave the row to it; delivering under the peer's lock would be
    a concurrent second delivery."""
    store = PostgresPublicationStore(engine=pg_engine)
    outbox.configure(store, JsonEventSerializer(), claim_strategy="advisory_lock", start_loop=False)
    _bootstrap_with_listener(record)
    pub = _pub(1)
    await store.save(pub)

    peer_handle = await store.try_lock_publication(pub.id)
    assert peer_handle is not None
    try:
        await store._dispatch_after_commit(pub.id)
        delivered_under_peer_lock = list(received)
    finally:
        await store.unlock_publication(peer_handle, pub.id)
    await outbox._sweep(timedelta(0))

    assert delivered_under_peer_lock == []
    assert received == [1]
    assert await _completed_rows(pg_engine) == 1


async def _scalar_on(handle: object, sql: str) -> Any:
    return (await cast(Any, handle).execute(text(sql))).scalar()


@pytest.mark.integration
async def test_advisory_lock_connection_returns_to_the_lock_pool_after_unlock(
    pg_engine: Any,
) -> None:
    """A lock connection whose lock was released cleanly carries no session
    state, so the next lock reuses it instead of opening a new backend."""
    store = PostgresPublicationStore(engine=pg_engine)
    pub_id = uuid4()
    try:
        first = await store.try_lock_publication(pub_id)
        assert first is not None
        first_pid = await _scalar_on(first, "SELECT pg_backend_pid()")
        await store.unlock_publication(first, pub_id)
        second = await store.try_lock_publication(pub_id)
        assert second is not None
        second_pid = await _scalar_on(second, "SELECT pg_backend_pid()")
        await store.unlock_publication(second, pub_id)
    finally:
        await store.dispose()

    assert second_pid == first_pid


@pytest.mark.integration
async def test_advisory_lock_connection_returns_to_the_lock_pool_when_contended(
    pg_engine: Any,
) -> None:
    """A lock attempt that finds the row locked by a peer took no lock, so its
    connection goes back to the lock pool for the next dispatch."""
    store = PostgresPublicationStore(engine=pg_engine)
    pub_id, other_id = uuid4(), uuid4()
    try:
        holder = await store.try_lock_publication(pub_id)
        assert holder is not None
        assert await store.try_lock_publication(pub_id) is None
        mark = await _scalar_on(holder, "SELECT clock_timestamp()")
        # The holder is still checked out, so the only pooled connection is
        # the one the contended attempt returned.
        other = await store.try_lock_publication(other_id)
        assert other is not None
        other_started = await _scalar_on(
            other, "SELECT backend_start FROM pg_stat_activity WHERE pid = pg_backend_pid()"
        )
        await store.unlock_publication(other, other_id)
        await store.unlock_publication(holder, pub_id)
    finally:
        await store.dispose()

    assert other_started < mark


@pytest.mark.integration
async def test_advisory_lock_connection_is_invalidated_when_unlock_fails(
    pg_engine: Any,
) -> None:
    """``pg_advisory_unlock`` returning false means the session's lock state
    is not what the handle claims, so the connection must not go back to the
    pool, where a later dispatch would inherit whatever it still holds."""
    store = PostgresPublicationStore(engine=pg_engine)
    locked_id, never_locked_id = uuid4(), uuid4()
    try:
        handle = await store.try_lock_publication(locked_id)
        assert handle is not None
        first_pid = await _scalar_on(handle, "SELECT pg_backend_pid()")
        await store.unlock_publication(handle, never_locked_id)
        after = await store.try_lock_publication(never_locked_id)
        assert after is not None
        after_pid = await _scalar_on(after, "SELECT pg_backend_pid()")
        await store.unlock_publication(after, never_locked_id)
    finally:
        await store.dispose()

    assert after_pid != first_pid


@pytest.mark.integration
async def test_advisory_unlock_of_a_lock_this_session_does_not_hold_warns(
    pg_engine: Any, caplog: pytest.LogCaptureFixture
) -> None:
    store = PostgresPublicationStore(engine=pg_engine)
    held_id, lost_id = uuid4(), uuid4()
    try:
        handle = await store.try_lock_publication(held_id)
        assert handle is not None
        with caplog.at_level(logging.WARNING, logger="modulith.adapters.postgres"):
            await store.unlock_publication(handle, lost_id)
    finally:
        await store.dispose()

    logged = _logged_at_warning_or_above(caplog)
    assert [level for level, _, _ in logged] == ["WARNING"]
    assert str(lost_id) in logged[0][1]
    assert "lock lost during delivery" in logged[0][1]


@pytest.mark.integration
async def test_advisory_after_commit_delivers_a_burst_larger_than_the_pool(
    pg_engine: Any, caplog: pytest.LogCaptureFixture
) -> None:
    """Under ``advisory_lock`` every after-commit delivery holds its row's
    lock for the whole listener call. A burst of committing requests larger
    than the engine's pool, with listeners that use that same engine, must
    still be delivered promptly: the held lock connections must not starve
    the listeners and the store's own reads of the pool they wait on.

    The pool waits twice as long as the test waits for the deliveries, so a
    wait ends only when a connection frees up: a starved pool hangs the
    burst on any machine, and a slow machine still delivers it."""
    pool_timeout = 120.0
    small = create_async_engine(
        pg_engine.url, pool_size=2, max_overflow=0, pool_timeout=pool_timeout
    ).execution_options(**pg_engine.get_execution_options())
    store = PostgresPublicationStore(engine=small)
    outbox.configure(store, JsonEventSerializer(), claim_strategy="advisory_lock", start_loop=False)

    async def uses_the_engine(event: G04Event) -> None:
        async with small.connect() as conn:
            await conn.execute(text("SELECT 1"))
        received.append(event.value)

    _bootstrap_with_listener(uses_the_engine)

    async def committing_request(value: int) -> None:
        async with async_sessionmaker(small)() as session:
            token = bind_session(session)
            try:
                await publish(G04Event(value=value))
                await session.commit()
            finally:
                unbind_session(token)

    loop = asyncio.get_running_loop()
    try:
        with caplog.at_level(logging.WARNING, logger="modulith.adapters.postgres"):
            started = loop.time()
            await asyncio.gather(*(committing_request(v) for v in range(6)))
            await asyncio.wait_for(store.wait_for_dispatch(), timeout=pool_timeout / 2)
            elapsed = loop.time() - started
    finally:
        await store.dispose()
        await small.dispose()

    assert sorted(received) == [0, 1, 2, 3, 4, 5]
    assert [
        r.getMessage()
        for r in caplog.records
        if r.name == "modulith.adapters.postgres" and r.levelno >= logging.WARNING
    ] == []
    assert elapsed < pool_timeout


async def _advisory_store_with_one_lock_connection(
    tmp_path: Path, *, unlock_returns: int = 1
) -> tuple[Any, PostgresPublicationStore]:
    """A real store whose lock pool holds one connection and waits 0.2 s for it.

    SQLite has no advisory locks, so the two functions the store calls are
    registered as always-succeeding stand-ins; the lock pool's wait and
    timeout do not depend on the dialect."""
    eng = create_async_engine(
        f"sqlite+aiosqlite:///{tmp_path / 'lock-pool.db'}",
        poolclass=AsyncAdaptedQueuePool,
        pool_size=1,
        max_overflow=0,
        pool_timeout=0.2,
    )

    @sa_event.listens_for(eng.sync_engine, "connect")
    def _advisory_stand_ins(dbapi_conn: Any, _record: Any) -> None:
        dbapi_conn.create_function("pg_try_advisory_lock", 1, lambda _key: 1)
        dbapi_conn.create_function("pg_advisory_unlock", 1, lambda _key: unlock_returns)

    async with eng.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    store = PostgresPublicationStore(engine=eng)
    store.supports_advisory_lock = True
    return eng, store


def _logged_at_warning_or_above(caplog: pytest.LogCaptureFixture) -> list[tuple[str, str, bool]]:
    return [
        (r.levelname, r.getMessage(), r.exc_info is not None)
        for r in caplog.records
        if r.levelno >= logging.WARNING
        and r.name in ("modulith.adapters.postgres", "modulith.outbox")
    ]


async def test_advisory_after_commit_without_a_lock_connection_leaves_the_row_to_the_sweep(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """A burst larger than the lock pool leaves some after-commit tasks
    waiting past ``pool_timeout``. Such a row is untouched and the sweep
    delivers it, so the task logs one WARNING naming the row, with no
    traceback, and charges the row no attempt."""
    eng, store = await _advisory_store_with_one_lock_connection(tmp_path)
    outbox.configure(store, JsonEventSerializer(), claim_strategy="advisory_lock", start_loop=False)
    _bootstrap_with_listener(record)
    pub = _pub(1)
    await store.save(pub)
    holder_id = uuid4()
    holder = await store.try_lock_publication(holder_id)
    assert holder is not None
    try:
        with caplog.at_level(logging.WARNING):
            await store._dispatch_after_commit(pub.id)
        delivered_during_wait = list(received)
        left = await store.find_incomplete(timedelta(0))
        await store.unlock_publication(holder, holder_id)
        await outbox._sweep(timedelta(0))
        completed = await _completed_rows(eng)
    finally:
        await store.dispose()
        await eng.dispose()

    logged = _logged_at_warning_or_above(caplog)
    assert [(level, has_traceback) for level, _, has_traceback in logged] == [("WARNING", False)]
    assert str(pub.id) in logged[0][1]
    assert "sweep will deliver it" in logged[0][1]
    assert delivered_during_wait == []
    assert [(p.id, p.attempt_count) for p in left] == [(pub.id, 0)]
    assert received == [1]
    assert completed == 1


async def test_advisory_sweep_without_a_lock_connection_leaves_its_batch_to_the_next_sweep(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """A sweep that cannot get a lock connection within ``pool_timeout``
    stops at that row with one WARNING and leaves the whole batch, untouched
    and uncharged, to the next sweep, which delivers it once the pool frees."""
    eng, store = await _advisory_store_with_one_lock_connection(tmp_path)
    outbox.configure(store, JsonEventSerializer(), claim_strategy="advisory_lock", start_loop=False)
    _bootstrap_with_listener(record)
    pubs = [_pub(1), _pub(2)]
    for pub in pubs:
        await store.save(pub)
    holder_id = uuid4()
    holder = await store.try_lock_publication(holder_id)
    assert holder is not None
    try:
        with caplog.at_level(logging.WARNING):
            await outbox._guarded_sweep(timedelta(0))
        delivered_during_wait = list(received)
        left = await store.find_incomplete(timedelta(0))
        await store.unlock_publication(holder, holder_id)
        await outbox._guarded_sweep(timedelta(0))
        completed = await _completed_rows(eng)
    finally:
        await store.dispose()
        await eng.dispose()

    logged = _logged_at_warning_or_above(caplog)
    assert [(level, has_traceback) for level, _, has_traceback in logged] == [("WARNING", False)]
    assert "next sweep" in logged[0][1]
    assert delivered_during_wait == []
    assert sorted((str(p.id), p.attempt_count) for p in left) == sorted(
        (str(p.id), 0) for p in pubs
    )
    assert sorted(received) == [1, 2]
    assert completed == 2


async def test_disposed_store_does_not_rebuild_its_lock_engine(tmp_path: Path) -> None:
    """A sweep that outlives ``dispose()`` must not open a fresh lock pool that
    nothing will dispose: it fails, and the row is left to a later sweep."""
    eng, store = await _advisory_store_with_one_lock_connection(tmp_path)
    try:
        first_id = uuid4()
        first = await store.try_lock_publication(first_id)
        assert first is not None
        await store.unlock_publication(first, first_id)
        await store.dispose()

        with pytest.raises(ConfigurationError, match="store is disposed"):
            await store.try_lock_publication(uuid4())
        assert store._lock_engine is None
    finally:
        await eng.dispose()


async def test_disposed_store_that_never_locked_does_not_build_a_lock_engine(
    tmp_path: Path,
) -> None:
    eng, store = await _advisory_store_with_one_lock_connection(tmp_path)
    try:
        await store.dispose()

        with pytest.raises(ConfigurationError, match="store is disposed"):
            await store.try_lock_publication(uuid4())
        assert store._lock_engine is None
    finally:
        await eng.dispose()


async def test_unlock_that_finds_the_lock_gone_logs_a_warning_naming_the_publication(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """``pg_advisory_unlock`` returning false means the session no longer held
    the lock: a peer may have delivered the row too. That is logged once, at
    WARNING, naming the publication."""
    eng, store = await _advisory_store_with_one_lock_connection(tmp_path, unlock_returns=0)
    pub_id = uuid4()
    try:
        handle = await store.try_lock_publication(pub_id)
        assert handle is not None
        with caplog.at_level(logging.WARNING, logger="modulith.adapters.postgres"):
            await store.unlock_publication(handle, pub_id)
    finally:
        await store.dispose()
        await eng.dispose()

    logged = _logged_at_warning_or_above(caplog)
    assert [(level, has_traceback) for level, _, has_traceback in logged] == [("WARNING", False)]
    assert str(pub_id) in logged[0][1]
    assert "lock lost during delivery; a peer may have delivered it too" in logged[0][1]


async def test_unlock_that_releases_the_lock_logs_nothing(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    eng, store = await _advisory_store_with_one_lock_connection(tmp_path)
    pub_id = uuid4()
    try:
        handle = await store.try_lock_publication(pub_id)
        assert handle is not None
        with caplog.at_level(logging.WARNING, logger="modulith.adapters.postgres"):
            await store.unlock_publication(handle, pub_id)
    finally:
        await store.dispose()
        await eng.dispose()

    assert _logged_at_warning_or_above(caplog) == []


@pytest.mark.parametrize("mode", ["delete", "archive"])
async def test_after_commit_is_quiet_when_a_sweep_already_removed_the_row(
    engine: Any, mode: str, caplog: pytest.LogCaptureFixture
) -> None:
    """Under delete or archive completion a sweep that delivers the row first
    removes it from the table. The after-commit task then finds no row; that
    is the expected race, so it must not log a WARNING suggesting data loss."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), completion_mode=mode, start_loop=False)
    _bootstrap_with_listener(record)
    pub = _pub(1)
    await store.save(pub)
    await outbox._sweep(timedelta(0))

    with caplog.at_level(logging.DEBUG, logger="modulith.adapters.postgres"):
        await store._dispatch_after_commit(pub.id)

    assert received == [1]
    assert [
        r.getMessage()
        for r in caplog.records
        if r.name == "modulith.adapters.postgres" and r.levelno >= logging.WARNING
    ] == []


async def test_after_commit_claim_expires_so_a_crashed_delivery_is_recovered(
    engine: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A process that dies mid-delivery leaves its after-commit claim behind.
    Once that lease expires, a sweep must be able to claim the row again."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), claim_lease_seconds=600, start_loop=False)
    entered = asyncio.Event()

    async def hangs(event: G04Event) -> None:
        entered.set()
        await asyncio.Event().wait()

    _bootstrap_with_listener(hangs)
    pub = _pub(1, hangs)
    await store.save(pub)

    async def claim_as_a_peer() -> list[Any]:
        claimed = await store.claim_batch(
            owner="peer", batch_size=10, lease_seconds=60, older_than=timedelta(0)
        )
        return [p.id for p in claimed]

    async def never_reaches_the_database(*_: Any) -> bool:
        raise ConnectionError("the process is gone")

    task = asyncio.create_task(store._dispatch_after_commit(pub.id))
    await entered.wait()
    held = await claim_as_a_peer()
    monkeypatch.setattr(store, "renew_claim", never_reaches_the_database)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert held == []
    assert await claim_as_a_peer() == []
    await _expire_claims(engine)
    assert await claim_as_a_peer() == [pub.id]


# ---------------------------------------------------------------------------
# A delivery cut off mid-flight counts as an attempt
# ---------------------------------------------------------------------------


async def _expire_claims(engine: Any) -> None:
    """Let every lease run out without waiting for it."""
    async with async_sessionmaker(engine)() as s:
        await s.execute(
            update(EventPublicationRow)
            .where(EventPublicationRow.claim_until.is_not(None))
            .values(claim_until=datetime.now(UTC) - timedelta(seconds=1))
        )
        await s.commit()


async def _claim_start_and_die(
    store: PostgresPublicationStore, engine: Any
) -> list[EventPublication]:
    """Claim like a sweeper, start each delivery with the renewal the sweep
    makes just before the listener runs, then die: nothing completes, fails or
    releases the rows, and their leases run out."""
    claimed = await store.claim_batch(
        owner="doomed", batch_size=10, lease_seconds=60, older_than=timedelta(0)
    )
    for pub in claimed:
        assert pub.claim_token is not None
        assert await store.renew_claim(pub.id, pub.claim_token, 60) is True
    await _expire_claims(engine)
    return claimed


async def _stored_row(engine: Any, publication_id: Any) -> EventPublicationRow:
    async with async_sessionmaker(engine)() as s:
        row = await s.get(EventPublicationRow, publication_id)
    assert row is not None
    return row


@contextlib.asynccontextmanager
async def _mysql_engine(mysql_url: str) -> Any:
    engine = create_async_engine(mysql_url)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
        await conn.run_sync(Base.metadata.create_all)
    try:
        yield engine
    finally:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.drop_all)
        await engine.dispose()


async def _assert_an_interrupted_delivery_is_charged_until_it_dead_letters(
    engine: Any,
) -> None:
    """A listener that kills its process never reaches the failure path, so
    its claim just lapses. Each later claim must charge that row an attempt,
    or the row is redelivered on every restart and never dead-letters."""
    store = PostgresPublicationStore(engine=engine, dead_letter_after_attempts=2)
    pub = _pub(1, published_at=datetime.now(UTC) - timedelta(seconds=5))
    await store.save(pub)

    [first] = await _claim_start_and_die(store, engine)
    [second] = await _claim_start_and_die(store, engine)
    third = await _claim_start_and_die(store, engine)

    assert first.attempt_count == 0
    assert second.attempt_count == 1
    assert second.last_error is not None and "interrupted" in second.last_error
    assert second.last_attempt_at is not None
    assert third == []
    row = await _stored_row(engine, pub.id)
    assert row.attempt_count == 2
    assert row.is_dead_lettered is True
    assert row.claim_token is None


async def _assert_a_claimed_row_never_started_is_not_charged(engine: Any) -> None:
    """A sweep claims a whole batch, then delivers its rows one at a time.
    Rows still waiting their turn when the process died never reached a
    listener, so reclaiming them must not charge them."""
    store = PostgresPublicationStore(engine=engine)
    pub = _pub(1, published_at=datetime.now(UTC) - timedelta(seconds=5))
    await store.save(pub)
    await store.claim_batch(
        owner="doomed", batch_size=10, lease_seconds=60, older_than=timedelta(0)
    )
    await _expire_claims(engine)

    reclaimed = await store.claim_batch(
        owner="peer", batch_size=10, lease_seconds=60, older_than=timedelta(0)
    )

    assert [(p.id, p.attempt_count, p.last_error) for p in reclaimed] == [(pub.id, 0, None)]


async def test_an_interrupted_delivery_is_charged_until_it_dead_letters_on_sqlite(
    engine: Any,
) -> None:
    await _assert_an_interrupted_delivery_is_charged_until_it_dead_letters(engine)


async def test_a_claimed_row_never_started_is_not_charged_on_sqlite(engine: Any) -> None:
    await _assert_a_claimed_row_never_started_is_not_charged(engine)


@pytest.mark.integration
async def test_an_interrupted_delivery_is_charged_until_it_dead_letters_on_mysql(
    mysql_url: str,
) -> None:
    async with _mysql_engine(mysql_url) as engine:
        await _assert_an_interrupted_delivery_is_charged_until_it_dead_letters(engine)


@pytest.mark.integration
async def test_a_claimed_row_never_started_is_not_charged_on_mysql(mysql_url: str) -> None:
    async with _mysql_engine(mysql_url) as engine:
        await _assert_a_claimed_row_never_started_is_not_charged(engine)


async def _assert_concurrent_completions_of_one_row_both_complete(engine: Any, mode: str) -> None:
    """Under claim_strategy none two sweepers can deliver one row and archive
    or delete it at the same moment. The second archive failed on the archive
    table's primary key, which the outbox logged as a failed completion with a
    traceback, or warned that its delete matched no row, as the second delete
    did. With warnings raised as errors, that warning failed the completion and
    the outbox then reported the failure as not recorded. Both complete
    quietly, leaving one archive record under archive and none under delete."""
    store = PostgresPublicationStore(engine=engine)
    complete = store.archive if mode == "archive" else store.delete
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        for i in range(20):
            pub = _pub(i)
            await store.save(pub)
            results = await asyncio.gather(
                complete(pub.id), complete(pub.id), return_exceptions=True
            )
            assert list(results) == [None, None]
    assert [w.message for w in caught if issubclass(w.category, SAWarning)] == []
    async with async_sessionmaker(engine)() as s:
        live = await s.scalar(select(func.count()).select_from(EventPublicationRow))
        archived = await s.scalar(select(func.count()).select_from(EventPublicationArchiveRow))
    assert (live, archived) == (0, 20 if mode == "archive" else 0)


@pytest.mark.parametrize("mode", ["archive", "delete"])
async def test_concurrent_completions_of_one_row_both_complete_on_sqlite(
    engine: Any, mode: str
) -> None:
    await _assert_concurrent_completions_of_one_row_both_complete(engine, mode)


@pytest.mark.parametrize("mode", ["update", "delete", "archive"])
async def test_completion_checks_ownership_at_the_write(engine: Any, mode: str) -> None:
    """A different worker takes over immediately before the completion write."""
    store = PostgresPublicationStore(engine=engine)
    pub = _pub(1)
    await store.save(pub)
    first = await store.claim_publication(pub.id, owner="first", lease_seconds=30)
    assert first is not None and first.claim_token is not None
    changed = False

    def handoff(conn: Any, cursor: Any, sql: str, *args: Any) -> None:
        nonlocal changed
        if not changed and sql.lstrip().upper().startswith(("UPDATE ", "DELETE ")):
            changed = True
            conn.exec_driver_sql(
                "UPDATE event_publications SET claim_owner='second', claim_token='next'"
            )

    sa_event.listen(engine.sync_engine, "before_cursor_execute", handoff)
    try:
        assert not await store.complete_claim(pub.id, first.claim_token, mode)
    finally:
        sa_event.remove(engine.sync_engine, "before_cursor_execute", handoff)
    assert changed
    async with async_sessionmaker(engine)() as session:
        row = await session.get(EventPublicationRow, pub.id)
        assert row is not None and row.completed_at is None
        assert row.claim_token == "next"
        assert await session.get(EventPublicationArchiveRow, pub.id) is None
    assert await store.complete_claim(pub.id, "next", mode)
    assert not await store.complete_claim(pub.id, "next", mode)


async def test_an_archive_that_lost_the_race_moves_nothing(engine: Any) -> None:
    """The archiver that read the row before a peer moved it finds nothing to
    delete: it copies nothing, and neither fails nor warns, whatever the
    timing."""
    store = PostgresPublicationStore(engine=engine)
    pub = _pub(1)
    await store.save(pub)
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        async with async_sessionmaker(engine)() as s:
            row = await s.get(EventPublicationRow, pub.id)
            assert row is not None
            await store.archive(pub.id)
            await postgres_outbox._move_to_archive(s, row)
            await s.commit()
            live = await s.scalar(select(func.count()).select_from(EventPublicationRow))
            archived = await s.scalar(select(func.count()).select_from(EventPublicationArchiveRow))
    assert [w.message for w in caught if issubclass(w.category, SAWarning)] == []
    assert (live, archived) == (0, 1)


@pytest.mark.integration
@pytest.mark.parametrize("mode", ["archive", "delete"])
async def test_concurrent_completions_of_one_row_both_complete_on_postgres(
    pg_engine: Any, mode: str
) -> None:
    await _assert_concurrent_completions_of_one_row_both_complete(pg_engine, mode)


@pytest.mark.integration
@pytest.mark.parametrize("mode", ["archive", "delete"])
async def test_concurrent_completions_of_one_row_both_complete_on_mysql(
    mysql_url: str, mode: str
) -> None:
    async with _mysql_engine(mysql_url) as engine:
        await _assert_concurrent_completions_of_one_row_both_complete(engine, mode)


@pytest.mark.integration
async def test_an_interrupted_delivery_is_charged_until_it_dead_letters_on_postgres(
    pg_engine: Any,
) -> None:
    await _assert_an_interrupted_delivery_is_charged_until_it_dead_letters(pg_engine)


@pytest.mark.integration
async def test_a_claimed_row_never_started_is_not_charged_on_postgres(pg_engine: Any) -> None:
    await _assert_a_claimed_row_never_started_is_not_charged(pg_engine)


async def _assert_an_unlocked_claim_returns_the_state_its_update_matched(
    engine: Any, monkeypatch: pytest.MonkeyPatch, *, force_unlocked: bool = False
) -> None:
    """A peer can claim a candidate, fail it and release it between the
    sweeper's SELECT and its claiming UPDATE. The UPDATE still matches, since
    the row is unclaimed again, so the claim must carry the attempts and error
    the row holds now: the claimant's own failure write sets ``attempt_count``
    absolutely and would roll the peer's attempts back."""
    store = PostgresPublicationStore(engine=engine)
    if force_unlocked:
        # MySQL 8.0+ claims under FOR UPDATE SKIP LOCKED; force the unlocked
        # fallback path (MySQL < 8.0.1 / MariaDB < 10.6) to test its refresh
        # against a real MySQL server.
        store._mysql_skip_locked = False
    pub = _pub(1, published_at=datetime.now(UTC) - timedelta(seconds=5))
    await store.save(pub)
    real_try_claim_row = postgres_outbox._try_claim_row

    async def peer_fails_the_row_first(s: Any, publication_id: Any, **kwargs: Any) -> bool:
        async with async_sessionmaker(engine)() as peer:
            await peer.execute(
                update(EventPublicationRow)
                .where(EventPublicationRow.id == publication_id)
                .values(
                    attempt_count=3,
                    last_error="peer failure",
                    last_attempt_at=datetime.now(UTC),
                )
            )
            await peer.commit()
        return await real_try_claim_row(s, publication_id, **kwargs)

    monkeypatch.setattr(postgres_outbox, "_try_claim_row", peer_fails_the_row_first)

    [claimed] = await store.claim_batch(
        owner="me", batch_size=10, lease_seconds=60, older_than=timedelta(0)
    )

    assert (claimed.attempt_count, claimed.last_error) == (3, "peer failure")
    assert claimed.last_attempt_at is not None
    assert claimed.claim_token is not None
    assert (await _stored_row(engine, pub.id)).claim_token == claimed.claim_token


async def test_an_unlocked_claim_returns_the_state_its_update_matched_on_sqlite(
    engine: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    await _assert_an_unlocked_claim_returns_the_state_its_update_matched(engine, monkeypatch)


@pytest.mark.integration
async def test_an_unlocked_claim_returns_the_state_its_update_matched_on_mysql(
    mysql_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with _mysql_engine(mysql_url) as engine:
        await _assert_an_unlocked_claim_returns_the_state_its_update_matched(
            engine, monkeypatch, force_unlocked=True
        )


async def test_a_released_claim_is_not_charged(engine: Any) -> None:
    """A sweeper releases a claimed row it will not deliver yet: one still in
    backoff, one only a sibling worker can deliver, or any row while the
    runtime is still starting. Nothing was attempted, so claiming the row
    again must not charge it."""
    store = PostgresPublicationStore(engine=engine)
    pub = _pub(1)
    await store.save(pub)
    [claimed] = await store.claim_batch(
        owner="sweeper", batch_size=10, lease_seconds=60, older_than=timedelta(0)
    )
    assert claimed.claim_token is not None
    assert await store.renew_claim(pub.id, claimed.claim_token, 0.0) is True

    [again] = await store.claim_batch(
        owner="sweeper", batch_size=10, lease_seconds=60, older_than=timedelta(0)
    )

    assert again.attempt_count == 0
    assert again.last_error is None


async def test_a_sweep_delivery_cancelled_by_shutdown_releases_its_claim(engine: Any) -> None:
    """Stopping the outbox cancels a delivery the sweep is running. The row
    must be released rather than left to lapse, so a peer can claim it at
    once and the stop is not charged as an interrupted delivery."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), start_loop=False)
    entered = asyncio.Event()

    async def hangs(event: G04Event) -> None:
        entered.set()
        await asyncio.Event().wait()

    _bootstrap_with_listener(hangs)
    pub = _pub(1, hangs)
    await store.save(pub)

    sweep = asyncio.create_task(outbox._sweep(timedelta(0)))
    await entered.wait()
    sweep.cancel()
    with pytest.raises(asyncio.CancelledError):
        await sweep

    reclaimed = await store.claim_batch(
        owner="peer", batch_size=10, lease_seconds=60, older_than=timedelta(0)
    )
    assert [(p.id, p.attempt_count) for p in reclaimed] == [(pub.id, 0)]


async def test_a_cancelled_delivery_whose_release_fails_still_stops(
    engine: Any, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """When the release after a cancelled delivery fails too (the database is
    going away with the process), the cancellation must still propagate, and
    the row falls back to its lease."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), start_loop=False)
    entered = asyncio.Event()

    async def hangs(event: G04Event) -> None:
        entered.set()
        await asyncio.Event().wait()

    _bootstrap_with_listener(hangs)
    pub = _pub(1, hangs)
    await store.save(pub)
    renew_claim = store.renew_claim

    async def release_fails(publication_id: Any, token: str, lease_seconds: float) -> bool:
        if lease_seconds <= 0:
            raise OSError("connection lost")
        return await renew_claim(publication_id, token, lease_seconds)

    monkeypatch.setattr(store, "renew_claim", release_fails)
    sweep = asyncio.create_task(outbox._sweep(timedelta(0)))
    await entered.wait()
    sweep.cancel()
    with pytest.raises(asyncio.CancelledError):
        await sweep

    assert "could not release publication" in caplog.text
    held = await store.claim_batch(
        owner="peer", batch_size=10, lease_seconds=60, older_than=timedelta(0)
    )
    assert held == []


async def test_a_cancelled_error_nothing_aimed_at_the_sweep_leaves_the_row_to_its_lease(
    engine: Any, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A ``CancelledError`` no stop sent (a driver awaiting a future
    cancelled elsewhere) can come from the completion write after the
    listener ran. Only a stop releases the row: whether that write landed
    is unknown, so the row keeps its lease, and the retry loop's sweep
    contains the error rather than ending."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), start_loop=False)
    _bootstrap_with_listener(record)
    await store.save(_pub(1))

    async def stray_cancel(publication_id: Any, token: str, mode: str) -> bool:
        raise asyncio.CancelledError

    monkeypatch.setattr(store, "complete_claim", stray_cancel)
    with caplog.at_level(logging.ERROR, logger="modulith.outbox"):
        assert await outbox._guarded_sweep(timedelta(0)) is False

    assert received == [1]
    assert "outbox sweep failed" in caplog.text
    held = await store.claim_batch(
        owner="peer", batch_size=10, lease_seconds=60, older_than=timedelta(0)
    )
    assert held == []


async def test_a_listener_raising_cancelled_error_is_charged_like_a_listener_failure(
    engine: Any,
) -> None:
    """A listener can raise CancelledError while nothing is stopping the
    outbox, for instance by awaiting a task another component cancelled. The
    sweep records it as a failed attempt and releases the claim, so a listener
    that always does this dead-letters, and the sweep itself carries on."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), start_loop=False)

    async def cancelled_from_inside(event: G04Event) -> None:
        raise asyncio.CancelledError

    _bootstrap_with_listener(cancelled_from_inside)
    pub = _pub(1, cancelled_from_inside)
    await store.save(pub)

    await outbox._sweep(timedelta(0))

    [again] = await store.claim_batch(
        owner="peer", batch_size=10, lease_seconds=60, older_than=timedelta(0)
    )
    assert (again.attempt_count, again.last_error) == (1, "CancelledError")


async def test_a_sweep_skipping_a_row_this_process_is_delivering_charges_nothing(
    engine: Any,
) -> None:
    """force_retry delivers a row without claiming it, so a sweep in the same
    process can claim that row mid-delivery. The sweep leaves the delivery to
    force_retry, and once its lease lapses only the real failure counts."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), start_loop=False)
    entered = asyncio.Event()
    release = asyncio.Event()

    async def fails_when_released(event: G04Event) -> None:
        entered.set()
        await release.wait()
        raise RuntimeError("boom")

    _bootstrap_with_listener(fails_when_released)
    pub = _pub(1, fails_when_released)
    await store.save(pub)

    retry = asyncio.create_task(outbox.force_retry(pub.id))
    await entered.wait()
    await outbox._sweep(timedelta(0))
    release.set()
    await retry
    await _expire_claims(engine)

    [again] = await store.claim_batch(
        owner="peer", batch_size=10, lease_seconds=60, older_than=timedelta(0)
    )
    assert (again.attempt_count, again.last_error) == (1, "RuntimeError: boom")


async def test_a_sweep_leaves_a_delivery_that_outlived_its_lease_alone(engine: Any) -> None:
    """A listener running past its lease (the renewal that would extend it
    failed or is late) is still this process's delivery. A second sweep must
    neither claim the row nor charge it an interrupted attempt, so the first
    delivery's fenced completion lands."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), start_loop=False)
    entered = asyncio.Event()
    release = asyncio.Event()

    async def slow(event: G04Event) -> None:
        received.append(event.value)
        entered.set()
        await release.wait()

    _bootstrap_with_listener(slow)
    pub = _pub(1, slow)
    await store.save(pub)

    first = asyncio.create_task(outbox._sweep(timedelta(0)))
    await entered.wait()
    held = await _stored_row(engine, pub.id)
    await _expire_claims(engine)

    await outbox._sweep(timedelta(0))

    after = await _stored_row(engine, pub.id)
    assert (after.claim_token, after.attempt_count) == (held.claim_token, 0)
    release.set()
    await first
    assert received == [1]
    assert await _completed_rows(engine) == 1


async def _assert_claim_batch_skips_excluded_ids_uncharged(engine: Any) -> None:
    store = PostgresPublicationStore(engine=engine)
    now = datetime.now(UTC)
    kept, skipped = (_pub(i, published_at=now - timedelta(seconds=10 - i)) for i in (1, 2))
    await store.save(kept)
    await store.save(skipped)
    await _claim_start_and_die(store, engine)
    held = await _stored_row(engine, skipped.id)

    claimed = await store.claim_batch(
        owner="peer",
        batch_size=10,
        lease_seconds=60,
        older_than=timedelta(0),
        exclude_ids={skipped.id},
    )

    assert [p.id for p in claimed] == [kept.id]
    after = await _stored_row(engine, skipped.id)
    assert (after.claim_token, after.attempt_count, after.dispatch_started) == (
        held.claim_token,
        0,
        True,
    )


async def test_claim_batch_skips_excluded_ids_uncharged_on_sqlite(engine: Any) -> None:
    await _assert_claim_batch_skips_excluded_ids_uncharged(engine)


@pytest.mark.integration
async def test_claim_batch_skips_excluded_ids_uncharged_on_postgres(pg_engine: Any) -> None:
    await _assert_claim_batch_skips_excluded_ids_uncharged(pg_engine)


@pytest.mark.integration
async def test_claim_batch_skips_excluded_ids_uncharged_on_mysql(mysql_url: str) -> None:
    async with _mysql_engine(mysql_url) as engine:
        await _assert_claim_batch_skips_excluded_ids_uncharged(engine)


async def _assert_claim_batch_claims_only_the_listeners_asked_for(engine: Any) -> None:
    """Two workers' listener sets over one table. A broker-route row has no
    listener of its own and any worker may claim it, so it stays claimable
    through a filter; a listener id that merely resembles the route prefix
    (the prefix's ``_`` and ``.`` are LIKE wildcards if left unescaped) does not."""
    store = PostgresPublicationStore(engine=engine)
    now = datetime.now(UTC)
    orders, billing, route, lookalike = (
        _pub(
            i,
            listener=listener,
            published_at=now - timedelta(seconds=10 - i),
        )
        for i, listener in enumerate(
            (
                "shop.orders.on_placed",
                "shop.billing.on_placed",
                outbox._BROKER_ROUTE_LISTENER_PREFIX + "kafka:events",
                "AAmodulith.broker_routeAA:kafka:events",
            ),
            start=1,
        )
    )
    for pub in (orders, billing, route, lookalike):
        await store.save(pub)

    async def claim(listeners: set[str] | None) -> set[Any]:
        kwargs: dict[str, Any] = {} if listeners is None else {"listeners": listeners}
        claimed = await store.claim_batch(
            owner="worker",
            batch_size=10,
            lease_seconds=60,
            older_than=timedelta(0),
            **kwargs,
        )
        return {p.id for p in claimed}

    assert await claim({"shop.orders.on_placed"}) == {orders.id, route.id}
    assert await claim({"shop.billing.on_placed"}) == {billing.id}
    assert await claim(set()) == set()
    assert await claim(None) == {lookalike.id}
    assert (await _stored_row(engine, billing.id)).claim_token is not None


async def test_claim_batch_claims_only_the_listeners_asked_for_on_sqlite(engine: Any) -> None:
    await _assert_claim_batch_claims_only_the_listeners_asked_for(engine)


@pytest.mark.integration
async def test_claim_batch_claims_only_the_listeners_asked_for_on_postgres(pg_engine: Any) -> None:
    await _assert_claim_batch_claims_only_the_listeners_asked_for(pg_engine)


@pytest.mark.integration
async def test_claim_batch_claims_only_the_listeners_asked_for_on_mysql(mysql_url: str) -> None:
    async with _mysql_engine(mysql_url) as engine:
        await _assert_claim_batch_claims_only_the_listeners_asked_for(engine)


async def _billing_record(event: G04Event) -> None:
    received.append(-event.value)


async def test_a_hosted_workers_sweep_leaves_a_sibling_workers_rows_unclaimed(
    engine: Any,
) -> None:
    """The orders worker's sweep reaches only its own listener's row even when
    a billing row is older and the batch holds a single row: nothing of the
    billing row is claimed, charged or leased here, and its owner still can."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(
        store,
        JsonEventSerializer(),
        claim_strategy="lease",
        claim_batch_size=1,
        start_loop=False,
    )
    _bootstrap_with_listener(record)
    assert _runtime.event_bus is not None
    _runtime.event_bus.register(G04Event, _billing_record)
    _runtime._listener_owners[_billing_record] = "g04test.billing"
    _runtime.host_module("g04test.orders")
    now = datetime.now(UTC)
    siblings = _pub(2, _billing_record, published_at=now - timedelta(seconds=20))
    mine = _pub(1, published_at=now - timedelta(seconds=10))
    await store.save(siblings)
    await store.save(mine)

    await outbox._sweep(timedelta(0))

    assert received == [1]
    left_alone = await _stored_row(engine, siblings.id)
    assert (left_alone.claim_token, left_alone.attempt_count) == (None, 0)
    _runtime._hosted_module = "g04test.billing"
    await outbox._sweep(timedelta(0))
    assert received == [1, -2]


def _renew_claim_raising_for(
    store: PostgresPublicationStore,
    monkeypatch: pytest.MonkeyPatch,
    *,
    row_id: Any,
    lease_seconds: float,
) -> None:
    """Make ``renew_claim`` fail for one row and one kind of call (a release
    passes 0.0, a re-arm the lease length); every other call reaches the store."""
    real_renew = store.renew_claim

    async def renew(publication_id: Any, token: str, seconds: float) -> bool:
        if publication_id == row_id and seconds == lease_seconds:
            raise OSError("db blip")
        return await real_renew(publication_id, token, seconds)

    monkeypatch.setattr(store, "renew_claim", renew)


def _outbox_warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        r.getMessage()
        for r in caplog.records
        if r.name == "modulith.outbox" and r.levelno == logging.WARNING
    ]


async def _claimable_ids(store: PostgresPublicationStore) -> set[Any]:
    claimed = await store.claim_batch(
        owner="peer", batch_size=10, lease_seconds=60, older_than=timedelta(0)
    )
    return {p.id for p in claimed}


async def test_a_failing_rearm_costs_one_row_not_the_batch(
    engine: Any, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A re-arm that raises leaves its row to its lease and is logged with the
    row's id; the rows behind it in the batch are still re-armed and delivered."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(
        store,
        JsonEventSerializer(),
        claim_strategy="lease",
        claim_lease_seconds=60,
        start_loop=False,
    )
    _bootstrap_with_listener(record)
    now = datetime.now(UTC)
    pubs = [_pub(i, published_at=now - timedelta(minutes=10 - i)) for i in (1, 2, 3)]
    for pub in pubs:
        await store.save(pub)
    _renew_claim_raising_for(store, monkeypatch, row_id=pubs[1].id, lease_seconds=60)

    with caplog.at_level(logging.WARNING, logger="modulith.outbox"):
        await outbox._sweep(timedelta(0))

    assert received == [1, 3]
    assert await _completed_rows(engine) == 2
    warnings = _outbox_warnings(caplog)
    assert len(warnings) == 1
    assert str(pubs[1].id) in warnings[0]
    assert await _claimable_ids(store) == set()


class _StoreWithoutOptionalKeywords(PostgresPublicationStore):
    """A claiming store that names none of the sweep's optional keywords."""

    async def claim_batch(  # type: ignore[override]
        self, *, owner: str, batch_size: int, lease_seconds: float, older_than: timedelta
    ) -> list[EventPublication]:
        return await super().claim_batch(
            owner=owner, batch_size=batch_size, lease_seconds=lease_seconds, older_than=older_than
        )


async def test_a_failing_early_release_costs_one_row_not_the_batch(
    engine: Any, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Rows a store hands over while they are still in backoff are released at
    once. A release that raises is logged with the row's id and leaves that row
    to its lease; the later rows of the batch are still released, and a ready
    row behind them delivered."""
    store = _StoreWithoutOptionalKeywords(engine=engine)
    outbox.configure(
        store,
        JsonEventSerializer(),
        claim_strategy="lease",
        claim_lease_seconds=60,
        start_loop=False,
    )
    _bootstrap_with_listener(record)
    now = datetime.now(UTC)
    waiting = [
        _pub(i, published_at=now - timedelta(minutes=10 - i), attempt_count=9, last_attempt_at=now)
        for i in (1, 2)
    ]
    ready = _pub(3, published_at=now - timedelta(minutes=1))
    for pub in [*waiting, ready]:
        await store.save(pub)
    _renew_claim_raising_for(store, monkeypatch, row_id=waiting[0].id, lease_seconds=0.0)

    with caplog.at_level(logging.WARNING, logger="modulith.outbox"):
        await outbox._sweep(timedelta(0))

    assert received == [3]
    warnings = _outbox_warnings(caplog)
    assert len(warnings) == 1
    assert str(waiting[0].id) in warnings[0]
    assert await _claimable_ids(store) == {waiting[1].id}


async def test_a_failing_release_before_bootstrap_costs_one_row_not_the_batch(
    engine: Any, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A sweep that runs before the runtime is bootstrapped releases every
    claimed row. One release that raises must not strand the rest."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(
        store,
        JsonEventSerializer(),
        claim_strategy="lease",
        claim_lease_seconds=60,
        start_loop=False,
    )
    now = datetime.now(UTC)
    pubs = [_pub(i, published_at=now - timedelta(minutes=10 - i)) for i in (1, 2, 3)]
    for pub in pubs:
        await store.save(pub)
    _renew_claim_raising_for(store, monkeypatch, row_id=pubs[0].id, lease_seconds=0.0)

    with caplog.at_level(logging.WARNING, logger="modulith.outbox"):
        await outbox._sweep(timedelta(0))

    warnings = _outbox_warnings(caplog)
    assert len(warnings) == 1
    assert str(pubs[0].id) in warnings[0]
    assert await _claimable_ids(store) == {pubs[1].id, pubs[2].id}


async def test_a_renewal_landing_after_a_fenced_completion_logs_no_lost_lease(
    engine: Any, caplog: pytest.LogCaptureFixture
) -> None:
    """The row is completed under the claim while the listener still runs, so
    the next renewal finds it completed and returns False. That is not a lost
    lease and must stay quiet."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(
        store,
        JsonEventSerializer(),
        claim_strategy="lease",
        claim_lease_seconds=0.3,
        start_loop=False,
    )

    async def completes_then_lingers(event: G04Event) -> None:
        await store.mark_complete(pub.id)
        await asyncio.sleep(0.4)
        received.append(event.value)

    _bootstrap_with_listener(completes_then_lingers)
    pub = _pub(1, completes_then_lingers)
    await store.save(pub)
    [claimed] = await store.claim_batch(
        owner="sweeper", batch_size=10, lease_seconds=0.3, older_than=timedelta(0)
    )

    with caplog.at_level(logging.WARNING, logger="modulith.outbox"):
        await outbox._dispatch_with_lease_renewal(claimed)

    assert received == [1]
    assert not [r for r in caplog.records if "lost lease" in r.getMessage()]


async def test_a_renewal_lost_to_another_claimant_still_logs_a_lost_lease(
    engine: Any, caplog: pytest.LogCaptureFixture, skip_loop_time: Callable[[float], None]
) -> None:
    """A peer claims the row after this worker's lease lapsed, so the renewal
    returns False on a row that is still open: that one warns."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(
        store,
        JsonEventSerializer(),
        claim_strategy="lease",
        start_loop=False,
    )

    def lost_leases() -> list[str]:
        return [r.getMessage() for r in caplog.records if "lost lease" in r.getMessage()]

    async def lingers_while_a_peer_takes_the_row(event: G04Event) -> None:
        assert claimed.claim_token is not None
        await store.renew_claim(pub.id, claimed.claim_token, 0.0)
        assert await _claimable_ids(store) == {pub.id}
        skip_loop_time(21.0)
        async with asyncio.timeout(60):
            while not lost_leases():
                await asyncio.sleep(0.01)
        received.append(event.value)

    _bootstrap_with_listener(lingers_while_a_peer_takes_the_row)
    pub = _pub(1, lingers_while_a_peer_takes_the_row)
    await store.save(pub)
    [claimed] = await store.claim_batch(
        owner="sweeper", batch_size=10, lease_seconds=60, older_than=timedelta(0)
    )

    with caplog.at_level(logging.WARNING, logger="modulith.outbox"):
        await outbox._dispatch_with_lease_renewal(claimed)

    (lost,) = lost_leases()
    assert str(pub.id) in lost
    assert received == [1]


async def test_lowered_threshold_dead_letters_rows_over_it_and_delivers_the_rest(
    engine: Any,
) -> None:
    """Rows saved under a higher ``dead_letter_after_attempts`` carry
    ``is_dead_lettered = false``. Once the value is lowered, the sweep must
    dead-letter the rows already over it, or ``claim_batch`` hands them back
    every sweep and they fill its batch ahead of the healthy row."""
    store = PostgresPublicationStore(engine=engine)
    long_ago = datetime.now(UTC) - timedelta(hours=1)
    over = [_pub(n, attempt_count=5, published_at=long_ago) for n in (1, 2, 3)]
    healthy = _pub(4, published_at=long_ago + timedelta(minutes=1))
    for pub in [*over, healthy]:
        await store.save(pub)
    outbox.configure(
        store,
        JsonEventSerializer(),
        dead_letter_after_attempts=3,
        claim_strategy="lease",
        claim_batch_size=3,
        start_loop=False,
    )
    _bootstrap_with_listener(record)

    await outbox._sweep(timedelta(0))
    await outbox._sweep(timedelta(0))

    assert received == [4]
    assert await store.count_dead_lettered() == 3
    for pub in over:
        row = await _stored_row(engine, pub.id)
        assert (row.is_dead_lettered, row.attempt_count, row.claim_token) == (True, 5, None)


async def test_a_dead_letter_reopened_for_retry_is_not_charged_an_earlier_interruption(
    engine: Any,
) -> None:
    """retry_all_dead_lettered reopens a dead row with a fresh budget. An
    interruption from before the row died must not be charged against that
    budget."""
    store = PostgresPublicationStore(engine=engine, dead_letter_after_attempts=2)
    pub = _pub(1, published_at=datetime.now(UTC) - timedelta(seconds=5))
    await store.save(pub)
    await _claim_start_and_die(store, engine)
    pub.attempt_count = 2
    pub.last_error = "boom"
    await store.save(pub)
    assert await store.reopen(pub.id)

    [reopened] = await store.claim_batch(
        owner="peer", batch_size=10, lease_seconds=60, older_than=timedelta(0)
    )

    assert (reopened.attempt_count, reopened.last_error) == (0, None)


# ---------------------------------------------------------------------------
# A FastAPI request's post-commit publishes (BackgroundTasks) under get_db
# ---------------------------------------------------------------------------


async def _post_order_with_background_publish(engine: Any, *, commit_after_yield: bool) -> int:
    """Drive a real FastAPI app: the route publishes, commits, then schedules a
    BackgroundTasks job that publishes again. FastAPI runs that job before it
    tears down the ``get_db`` dependency, so the job's publish lands in the
    still-bound session after the route's commit."""

    sessionmaker = async_sessionmaker(engine)

    async def get_db() -> Any:
        async with sessionmaker() as session:
            token = bind_session(session)
            try:
                yield session
                if commit_after_yield:
                    await session.commit()
            finally:
                unbind_session(token)

    async def notify() -> None:
        await publish(G04Event(value=2))

    app = FastAPI()

    session_dependency = Depends(get_db)

    @app.post("/order")
    async def order(
        background: BackgroundTasks, session: Any = session_dependency
    ) -> dict[str, bool]:
        await publish(G04Event(value=1))
        await session.commit()
        background.add_task(notify)
        return {"ok": True}

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post("/order")
    return response.status_code


def _discard_warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        r.getMessage()
        for r in caplog.records
        if r.levelno == logging.WARNING and "discarded" in r.getMessage()
    ]


async def test_background_task_publish_discarded_by_get_db_teardown_is_logged(
    engine: Any, caplog: pytest.LogCaptureFixture
) -> None:
    """Under a ``get_db`` that never commits after the route, a BackgroundTasks
    publish joins a transaction nobody commits. Closing the session discards
    it, and that loss is reported at WARNING naming the event type."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), start_loop=False)
    _bootstrap_with_listener(record)

    with caplog.at_level(logging.WARNING):
        status = await _post_order_with_background_publish(engine, commit_after_yield=False)
    await store.wait_for_dispatch()

    assert status == 200
    assert received == [1]
    assert await _completed_rows(engine) == 1
    [message] = _discard_warnings(caplog)
    assert "1 outbox publication" in message
    assert "G04Event" in message


async def test_background_task_publish_delivered_when_get_db_commits_after_yield(
    engine: Any, caplog: pytest.LogCaptureFixture
) -> None:
    """A ``get_db`` that commits after ``yield`` commits the BackgroundTasks
    publish too, so it is delivered and nothing is reported as discarded.
    The two publishes commit separately, so their delivery order is not
    guaranteed."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), start_loop=False)
    _bootstrap_with_listener(record)

    with caplog.at_level(logging.WARNING):
        status = await _post_order_with_background_publish(engine, commit_after_yield=True)
    await store.wait_for_dispatch()

    assert status == 200
    assert sorted(received) == [1, 2]
    assert await _completed_rows(engine) == 2
    assert _discard_warnings(caplog) == []


async def test_rollback_discarding_bound_publish_is_logged(
    engine: Any, caplog: pytest.LogCaptureFixture
) -> None:
    """A rollback still discards a bound publish, and the WARNING names it."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), start_loop=False)
    _bootstrap_with_listener(record)

    async with async_sessionmaker(engine)() as session:
        token = bind_session(session)
        try:
            await publish(G04Event(value=1))
            with caplog.at_level(logging.WARNING):
                await session.rollback()
            await session.commit()
        finally:
            unbind_session(token)
    await store.wait_for_dispatch()

    assert received == []
    assert await _completed_rows(engine) == 0
    [message] = _discard_warnings(caplog)
    assert "G04Event" in message


# ---------------------------------------------------------------------------
# A publish rolled back with a SAVEPOINT is never dispatched
# ---------------------------------------------------------------------------


def _dispatched_ids(store: PostgresPublicationStore, monkeypatch: pytest.MonkeyPatch) -> list[Any]:
    """Record the id of every after-commit dispatch the store is asked for, at
    the moment the after-commit hook schedules it."""
    dispatched: list[Any] = []
    original = store._dispatch_after_commit

    def spy(publication_id: Any) -> Any:
        dispatched.append(publication_id)
        return original(publication_id)

    monkeypatch.setattr(store, "_dispatch_after_commit", spy)
    return dispatched


def _missing_row_warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        r.getMessage()
        for r in caplog.records
        if r.levelno == logging.WARNING and "found no row" in r.getMessage()
    ]


async def _publish_around_savepoints(
    engine: Any,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
    script: Any,
) -> tuple[list[int], list[Any], dict[int, Any]]:
    """Run ``script(session, publish_value)`` in one bound transaction, commit,
    and return the delivered values, the dispatched ids and value -> id."""
    store = PostgresPublicationStore(engine=engine)
    outbox.configure(store, JsonEventSerializer(), start_loop=False)
    _bootstrap_with_listener(record)
    dispatched = _dispatched_ids(store, monkeypatch)
    ids: dict[int, Any] = {}
    original_save = store.save

    async def tracking_save(publication: EventPublication) -> None:
        ids[json.loads(publication.payload)["value"]] = publication.id
        await original_save(publication)

    monkeypatch.setattr(store, "save", tracking_save)

    async def publish_value(value: int) -> None:
        await publish(G04Event(value=value))

    async with async_sessionmaker(engine)() as session:
        token = bind_session(session)
        try:
            with caplog.at_level(logging.DEBUG, logger="modulith"):
                await script(session, publish_value)
                assert dispatched == [], "a SAVEPOINT release or rollback scheduled a dispatch"
                await session.commit()
                await store.wait_for_dispatch()
        finally:
            unbind_session(token)
    return sorted(received), dispatched, ids


async def _assert_a_rolled_back_savepoint_publish_is_not_dispatched(
    engine: Any, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def script(session: Any, publish_value: Any) -> None:
        await publish_value(1)
        savepoint = await session.begin_nested()
        await publish_value(2)
        await savepoint.rollback()
        await publish_value(3)

    delivered, dispatched, ids = await _publish_around_savepoints(
        engine, caplog, monkeypatch, script
    )

    assert delivered == [1, 3]
    assert sorted(dispatched) == sorted([ids[1], ids[3]])
    assert _missing_row_warnings(caplog) == []
    assert await _completed_rows(engine) == 2


async def _assert_a_released_savepoint_publish_is_dispatched(
    engine: Any, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def script(session: Any, publish_value: Any) -> None:
        await publish_value(1)
        async with session.begin_nested():
            await publish_value(2)
        await publish_value(3)

    delivered, dispatched, ids = await _publish_around_savepoints(
        engine, caplog, monkeypatch, script
    )

    assert delivered == [1, 2, 3]
    assert sorted(dispatched) == sorted(ids.values())
    assert _missing_row_warnings(caplog) == []
    assert await _completed_rows(engine) == 3


async def test_a_publish_rolled_back_with_a_savepoint_is_not_dispatched_or_logged(
    engine: Any, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    await _assert_a_rolled_back_savepoint_publish_is_not_dispatched(engine, caplog, monkeypatch)


async def test_a_publish_in_a_released_savepoint_is_dispatched(
    engine: Any, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    await _assert_a_released_savepoint_publish_is_dispatched(engine, caplog, monkeypatch)


@pytest.mark.integration
async def test_a_publish_rolled_back_with_a_savepoint_is_not_dispatched_on_postgres(
    pg_engine: Any, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    await _assert_a_rolled_back_savepoint_publish_is_not_dispatched(pg_engine, caplog, monkeypatch)


@pytest.mark.integration
async def test_a_publish_in_a_released_savepoint_is_dispatched_on_postgres(
    pg_engine: Any, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    await _assert_a_released_savepoint_publish_is_dispatched(pg_engine, caplog, monkeypatch)


async def test_only_the_rolled_back_savepoint_of_nested_savepoints_is_discarded(
    engine: Any, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def script(session: Any, publish_value: Any) -> None:
        await publish_value(1)
        outer = await session.begin_nested()
        await publish_value(2)
        inner = await session.begin_nested()
        await publish_value(3)
        await inner.rollback()
        await publish_value(4)
        await outer.commit()
        doomed = await session.begin_nested()
        await publish_value(5)
        nested_kept = await session.begin_nested()
        await publish_value(6)
        await nested_kept.commit()
        await doomed.rollback()

    delivered, dispatched, ids = await _publish_around_savepoints(
        engine, caplog, monkeypatch, script
    )

    assert delivered == [1, 2, 4]
    assert sorted(dispatched) == sorted(ids[v] for v in (1, 2, 4))
    assert _missing_row_warnings(caplog) == []


@pytest.mark.parametrize("flush", [False, True])
@pytest.mark.parametrize("depth", [1, 2])
@pytest.mark.parametrize("close", [False, True])
async def test_store_created_inside_savepoint_discards_rolled_back_publish(
    engine: Any, monkeypatch: pytest.MonkeyPatch, flush: bool, depth: int, close: bool
) -> None:
    async with async_sessionmaker(engine)() as session:
        outer = await session.begin_nested()
        inner = await session.begin_nested() if depth == 2 else None
        store = PostgresPublicationStore(engine=engine)
        outbox.configure(store, JsonEventSerializer(), start_loop=False)
        _bootstrap_with_listener(record)
        dispatched = _dispatched_ids(store, monkeypatch)
        token = bind_session(session)
        try:
            await publish(G04Event(value=1))
            if flush:
                await session.flush()
            if inner is not None:
                await inner.commit()
            if close:
                # SessionTransaction.close() rolls back its SQL savepoint without
                # emitting after_soft_rollback, even for an unflushed publication.
                savepoint = outer.sync_transaction
                assert savepoint is not None
                await session.run_sync(lambda s: savepoint.close())
            else:
                await outer.rollback()
            await publish(G04Event(value=2))
            await session.commit()
            await store.wait_for_dispatch()
        finally:
            unbind_session(token)
    assert received == [2]
    assert len(dispatched) == 1
    assert await _completed_rows(engine) == 1


async def test_a_savepoint_rollback_that_holds_the_only_publish_dispatches_nothing(
    engine: Any, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def script(session: Any, publish_value: Any) -> None:
        savepoint = await session.begin_nested()
        await publish_value(1)
        await savepoint.rollback()

    delivered, dispatched, _ids = await _publish_around_savepoints(
        engine, caplog, monkeypatch, script
    )

    assert delivered == []
    assert dispatched == []
    assert [r for r in caplog.records if r.levelno >= logging.WARNING] == []


_PG_URL = "postgresql+asyncpg://user:pw@localhost/db"
_needs_asyncpg = pytest.mark.skipif(
    importlib.util.find_spec("asyncpg") is None,
    reason="needs the modupy[postgres] extra (asyncpg)",
)


def _pg_engine_with_pool(pool_class: type, pre_ping: bool = False) -> AsyncEngine:
    """An asyncpg engine over ``pool_class``; no connection is made.

    ``create_async_engine`` rejects ``SingletonThreadPool`` for an async
    dialect, so that pool is wired onto the engine the way the store itself
    builds its lock engine."""
    if pool_class is SingletonThreadPool:
        sync_engine = create_async_engine(_PG_URL).sync_engine
        pool = SingletonThreadPool(cast(Any, None), pre_ping=pre_ping)
        return AsyncEngine(Engine(pool, sync_engine.dialect, sync_engine.url))
    return create_async_engine(_PG_URL, poolclass=pool_class, pool_pre_ping=pre_ping)


@_needs_asyncpg
@pytest.mark.parametrize("pool_class", [StaticPool, AssertionPool, SingletonThreadPool])
async def test_a_single_connection_pool_gets_no_warning_when_the_store_comes_first(
    pool_class: type, caplog: pytest.LogCaptureFixture
) -> None:
    """With ``pool_pre_ping``, the store marks the connections already in the
    pool when it is created. It reached them only in an
    ``AsyncAdaptedQueuePool``, so a store created before a pool of one
    connection made it warned "create the store before the engine's first
    connection" all the same. It now reaches that connection and warns no
    more."""
    eng = _pg_engine_with_pool(pool_class, pre_ping=True)
    with caplog.at_level(logging.WARNING, logger="modulith.adapters.postgres"):
        store = PostgresPublicationStore(engine=eng)
    try:
        assert store._pre_ping
        assert [r.getMessage() for r in caplog.records if r.levelno >= logging.WARNING] == []
    finally:
        await store.dispose()
        await eng.dispose()


@_needs_asyncpg
@pytest.mark.parametrize("pool_class", [StaticPool, SingletonThreadPool])
async def test_advisory_lock_refuses_a_single_connection_pool(pool_class: type) -> None:
    """These pools hand every lock connection the same DBAPI connection, so
    concurrent dispatches would share one Postgres session. Configuring the
    mode on such an engine is refused and names the pool."""
    eng = _pg_engine_with_pool(pool_class)
    store = PostgresPublicationStore(engine=eng)
    try:
        with pytest.raises(ConfigurationError, match=pool_class.__name__):
            outbox.configure(
                store, JsonEventSerializer(), claim_strategy="advisory_lock", start_loop=False
            )
    finally:
        await store.dispose()
        await eng.dispose()


@_needs_asyncpg
async def test_advisory_lock_accepts_a_queue_pool_engine() -> None:
    eng = create_async_engine(_PG_URL, poolclass=AsyncAdaptedQueuePool, pool_size=2)
    store = PostgresPublicationStore(engine=eng)
    try:
        outbox.configure(
            store, JsonEventSerializer(), claim_strategy="advisory_lock", start_loop=False
        )
        assert outbox._claim_strategy == "advisory_lock"
    finally:
        await store.dispose()
        await eng.dispose()


@_needs_asyncpg
@pytest.mark.parametrize("pool_class", [StaticPool, SingletonThreadPool])
async def test_a_single_connection_pool_is_fine_for_the_lease_strategy(pool_class: type) -> None:
    eng = _pg_engine_with_pool(pool_class)
    store = PostgresPublicationStore(engine=eng)
    try:
        outbox.configure(store, JsonEventSerializer(), claim_strategy="lease", start_loop=False)
        assert outbox._claim_strategy == "lease"
    finally:
        await store.dispose()
        await eng.dispose()


async def test_the_lock_connection_timeout_the_adapter_raises_is_the_protocol_one(
    tmp_path: Path,
) -> None:
    from modulith._claims import LockConnectionTimeout

    eng, store = await _advisory_store_with_one_lock_connection(tmp_path)
    holder_id = uuid4()
    holder = await store.try_lock_publication(holder_id)
    assert holder is not None
    try:
        with pytest.raises(LockConnectionTimeout):
            await store.try_lock_publication(uuid4())
    finally:
        await store.unlock_publication(holder, holder_id)
        await store.dispose()
        await eng.dispose()


# ---------------------------------------------------------------------------
# A burst of after-commit deliveries leaves connections for the application
# ---------------------------------------------------------------------------


async def _publish_committed(engine: Any, *values: int) -> None:
    """Publish one event per value in one transaction and commit it."""
    async with async_sessionmaker(engine)() as session:
        token = bind_session(session)
        try:
            for value in values:
                await publish(G04Event(value=value))
            await session.commit()
        finally:
            unbind_session(token)


async def _pooled_engine(tmp_path: Path, **pool: Any) -> Any:
    # Many deliveries write one SQLite file at once: a slow machine outlasts the default 5 s.
    eng = create_async_engine(
        f"sqlite+aiosqlite:///{tmp_path / 'pooled.db'}", connect_args={"timeout": 60}, **pool
    )
    async with eng.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    return eng


_ONE_COMMIT_OR_ONE_EACH = pytest.mark.parametrize("commits", [1, 12], ids=["one", "one-each"])


@_ONE_COMMIT_OR_ONE_EACH
async def test_a_burst_of_deliveries_leaves_the_application_a_connection(
    tmp_path: Path, commits: int
) -> None:
    """Each committed event got a delivery task at once, so the deliveries of
    one large transaction, or of as many requests, took every connection of the
    pool, and any other query of the application waited for the whole burst, or
    failed after ``pool_timeout``. Here every running listener holds a connection."""
    eng = await _pooled_engine(
        tmp_path, poolclass=AsyncAdaptedQueuePool, pool_size=3, max_overflow=0, pool_timeout=20
    )
    store = PostgresPublicationStore(engine=eng)
    outbox.configure(store, JsonEventSerializer(), start_loop=False)
    release = asyncio.Event()
    running = peak = 0

    async def holds_a_connection(event: G04Event) -> None:
        nonlocal running, peak
        async with eng.connect() as conn:
            await conn.execute(text("SELECT 1"))
            running += 1
            peak = max(peak, running)
            await release.wait()
            running -= 1
        received.append(event.value)

    _bootstrap_with_listener(holds_a_connection)
    try:
        for first in range(commits):
            await _publish_committed(eng, *range(first, 12, commits))
        async with asyncio.timeout(10):
            while running < 2:
                await asyncio.sleep(0.01)
            async with eng.connect() as conn:  # an unrelated request
                assert await conn.scalar(text("SELECT 1")) == 1
        release.set()
        await asyncio.wait_for(store.wait_for_dispatch(), timeout=60)
    finally:
        release.set()
        await store.dispose()
        await eng.dispose()

    assert sorted(received) == list(range(12))
    assert peak == 2


async def test_a_listener_that_publishes_does_not_wait_for_its_own_delivery_slot(
    tmp_path: Path,
) -> None:
    """With one delivery at a time, a listener that publishes and commits
    returns before the delivery it scheduled starts, on a pool of one
    connection too."""
    eng = await _pooled_engine(
        tmp_path, poolclass=AsyncAdaptedQueuePool, pool_size=1, max_overflow=0, pool_timeout=5
    )
    store = PostgresPublicationStore(engine=eng)
    outbox.configure(store, JsonEventSerializer(), start_loop=False)

    async def counts_down(event: G04Event) -> None:
        received.append(event.value)
        if event.value:
            await _publish_committed(eng, event.value - 1)

    _bootstrap_with_listener(counts_down)
    try:
        await _publish_committed(eng, 3)
        await asyncio.wait_for(store.wait_for_dispatch(), timeout=60)
        completed = await _completed_rows(eng)
    finally:
        await store.dispose()
        await eng.dispose()

    assert received == [3, 2, 1, 0]
    assert completed == 4


@_ONE_COMMIT_OR_ONE_EACH
async def test_a_cancelled_delivery_passes_its_slot_on(tmp_path: Path, commits: int) -> None:
    """Cancelling deliveries that wait for a slot, and the one that holds it,
    leaves the rest their turn: none waits for a wake-up that never comes."""
    eng = await _pooled_engine(tmp_path, poolclass=AsyncAdaptedQueuePool, pool_size=1)
    store = PostgresPublicationStore(engine=eng)
    store._deliveries_at_once = 1
    outbox.configure(store, JsonEventSerializer(), start_loop=False)
    started, release = asyncio.Event(), asyncio.Event()

    async def first_blocks(event: G04Event) -> None:
        if not started.is_set():
            started.set()
            await release.wait()
        received.append(event.value)

    _bootstrap_with_listener(first_blocks)
    try:
        for first in range(commits):
            await _publish_committed(eng, *range(first, 12, commits))
        tasks = sorted(store._inflight, key=lambda task: int(task.get_name().rpartition("-")[2]))
        await asyncio.wait_for(started.wait(), timeout=10)
        for task in tasks[:3]:  # the one delivering and the two next in line
            task.cancel()
        await asyncio.wait_for(store.wait_for_dispatch(), timeout=60)
    finally:
        await store.dispose()
        await eng.dispose()

    assert received == list(range(3, 12))


async def test_each_event_loop_has_delivery_slots_of_its_own(engine: Any) -> None:
    """A semaphore belongs to the loop that waits on it, so deliveries that
    fill one loop's slots neither break nor hold up another loop's."""
    store = PostgresPublicationStore(engine=engine)
    store._deliveries_at_once = 1
    outbox.configure(store, JsonEventSerializer(), start_loop=False)
    release = asyncio.Event()

    async def blocks_on_zero(event: G04Event) -> None:
        if event.value == 0:
            await release.wait()
        received.append(event.value)

    _bootstrap_with_listener(blocks_on_zero)

    async def elsewhere() -> None:
        await _publish_committed(engine, 1, 2)
        loop = asyncio.get_running_loop()
        await asyncio.gather(*(t for t in list(store._inflight) if t.get_loop() is loop))

    await _publish_committed(engine, 0, 3)
    await asyncio.wait_for(asyncio.to_thread(asyncio.run, elsewhere()), timeout=20)
    assert sorted(received) == [1, 2]
    release.set()
    await asyncio.wait_for(store.wait_for_dispatch(), timeout=60)
    await store.dispose()

    assert received[2:] == [0, 3]


@pytest.mark.parametrize(
    ("pool", "limit"),
    [
        pytest.param({"poolclass": AsyncAdaptedQueuePool}, 10, id="default-queue-pool"),
        pytest.param(
            {"poolclass": AsyncAdaptedQueuePool, "pool_size": 4, "max_overflow": 0},
            2,
            id="no-overflow",
        ),
        pytest.param(
            {"poolclass": AsyncAdaptedQueuePool, "pool_size": 40, "max_overflow": 20},
            40,
            id="large",
        ),
        pytest.param(
            {"poolclass": AsyncAdaptedQueuePool, "pool_size": 1, "max_overflow": 0}, 1, id="one"
        ),
        pytest.param(
            {"poolclass": AsyncAdaptedQueuePool, "pool_size": 5, "max_overflow": -1},
            10,
            id="no-overflow-limit",
        ),
        pytest.param({"poolclass": NullPool}, 10, id="null-pool"),
        pytest.param({"poolclass": StaticPool}, 10, id="static-pool"),
    ],
)
async def test_the_pool_decides_how_many_deliveries_run_at_once(
    tmp_path: Path, pool: dict[str, Any], limit: int
) -> None:
    """Two thirds of the connections the pool can open; a pool that sets no
    limit counts as SQLAlchemy's default of 15. Every event is delivered."""
    eng = await _pooled_engine(tmp_path, **pool)
    store = PostgresPublicationStore(engine=eng)
    outbox.configure(store, JsonEventSerializer(), start_loop=False)
    running = peak = 0

    async def counts(event: G04Event) -> None:
        nonlocal running, peak
        running += 1
        peak = max(peak, running)
        await asyncio.sleep(0.01)
        running -= 1
        received.append(event.value)

    _bootstrap_with_listener(counts)
    try:
        await _publish_committed(eng, *range(45))
        await asyncio.wait_for(store.wait_for_dispatch(), timeout=120)
    finally:
        await store.dispose()
        await eng.dispose()

    assert store._deliveries_at_once == limit
    assert sorted(received) == list(range(45))
    assert peak <= limit


@pytest.mark.integration
async def test_a_serializable_postgres_engine_delivers_each_event_once(
    postgres_url: str, caplog: pytest.LogCaptureFixture
) -> None:
    """The store's own transactions run at READ COMMITTED, from every event
    loop, so they neither fail nor deliver twice on the serialization errors
    they would give one another. The application's sessions stay SERIALIZABLE."""
    eng = create_async_engine(postgres_url, isolation_level="SERIALIZABLE")
    async with eng.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
        await conn.run_sync(Base.metadata.create_all)
    store = PostgresPublicationStore(engine=eng)
    outbox.configure(store, JsonEventSerializer(), start_loop=False)

    async def records(event: G04Event) -> None:
        received.append(event.value)

    _bootstrap_with_listener(records)

    async def level(open_session: Callable[[], Any]) -> Any:
        async with open_session() as session:
            return await session.scalar(text("SHOW transaction_isolation"))

    try:
        for value in range(100):
            await _publish_committed(eng, value)
        await asyncio.wait_for(store.wait_for_dispatch(), timeout=60)
        levels = [
            await level(store._open_session),
            await asyncio.to_thread(asyncio.run, level(store._open_session)),
            await level(async_sessionmaker(eng)),
        ]
    finally:
        await store.dispose()
        async with eng.begin() as conn:
            await conn.run_sync(Base.metadata.drop_all)
        await eng.dispose()

    assert sorted(received) == list(range(100))
    assert levels == ["read committed", "read committed", "serializable"]
    assert [r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR] == []
