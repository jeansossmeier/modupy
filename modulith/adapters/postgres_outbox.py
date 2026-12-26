"""SQLAlchemy PublicationStore implementation for the transactional outbox.

This is the reference adapter. It demonstrates the complete pattern for a
storage-backed PublicationStore: schema definition, session-aware saves, and
after-commit dispatch hooking.

Distributed as ``modupy[postgres]`` (asyncpg). It is
named for Postgres and tuned for it (the pending-rows partial index), but is
built on portable SQLAlchemy 2.0 so it also runs on any async dialect
(aiosqlite in tests). Only the dialect-specific index variant differs.

Critical correctness pattern:
  1. ``save`` inside a bound transaction enlists the row in *that* session
     (not a fresh one), so the publication commits atomically with the
     business work. The pending id is queued on ``session.info`` so the
     after-commit hook can find it.
  2. The after-commit hook runs synchronously inside ``await session.commit()``
     and *schedules* (does not await) async dispatch tasks — commit completes
     before any listener runs.
  3. A rollback never fires after_commit, but ``session.info`` is *not* reset
     by SQLAlchemy — a reused session would carry the dead ids into its next
     commit. An after_transaction_end listener discards the queue explicitly
     when a transaction ends uncommitted (rollback or close), so
     queued-but-uncommitted publications are never dispatched, and logs each
     such discard at WARNING with the event types. A SAVEPOINT is handled
     separately: releasing it dispatches nothing, and rolling it back drops
     only the ids queued since it began.

Two deliberate schema choices, both forced by the ``PublicationStore``
Protocol (the authoritative contract):

  * ``payload`` is ``BYTEA``/``LargeBinary``, not ``JSONB``. The Protocol
    types payload as ``bytes`` precisely so binary serializers (Avro,
    Protobuf) work without re-encoding — JSONB cannot store arbitrary bytes.
  * The pending partial index is ``WHERE completed_at IS NULL`` (the
    ``is_dead_lettered`` predicate is dropped). ``find_incomplete`` returns
    all incomplete rows so the plugin can both retry-skip and *count*
    dead-letters by ``attempt_count``; the index still excludes the millions
    of completed rows. ``is_dead_lettered`` is kept as a derived column for
    external dashboards.
"""

from __future__ import annotations

import asyncio
import json
import logging
import weakref
from collections.abc import Collection, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from functools import partial
from itertools import pairwise
from typing import Any, cast
from uuid import UUID, uuid4

try:
    # Module-level (not lazy like the broker adapters' in-__init__ imports):
    # the ORM schema classes below need SQLAlchemy at import time. Guarded so
    # a base install fails with the actionable extra, not a bare ModuleNotFound.
    from sqlalchemy import (
        Boolean,
        ColumnElement,
        CursorResult,
        DateTime,
        Index,
        Integer,
        LargeBinary,
        String,
        Text,
        Uuid,
        and_,
        delete,
        false,
        func,
        inspect,
        literal,
        or_,
        select,
        text,
        update,
    )
    from sqlalchemy import event as sa_event
    from sqlalchemy.dialects.mysql import DATETIME as MySQLDateTime
    from sqlalchemy.dialects.mysql import LONGBLOB as MySQLLongBlob
    from sqlalchemy.engine import Engine
    from sqlalchemy.exc import DBAPIError
    from sqlalchemy.exc import TimeoutError as PoolTimeoutError
    from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
    from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column, object_session
    from sqlalchemy.pool import QueuePool, SingletonThreadPool, StaticPool
except ImportError as exc:  # pragma: no cover — exercised in a subprocess test
    raise ImportError(
        "modulith.adapters.postgres_outbox requires SQLAlchemy (async). "
        "Install the extra: pip install 'modupy[postgres]'"
    ) from exc

from modulith import EventPublication
from modulith._claims import BROKER_ROUTE_LISTENER_PREFIX, LockConnectionTimeout
from modulith.builtin import outbox
from modulith.builtin.outbox import (
    _bound_session,
    _current_session,
    bind_session,
    unbind_session,
)
from modulith.config import ConfigurationError

logger = logging.getLogger("modulith.adapters.postgres")


# ---------------------------------------------------------------------------
# Schema definition
# ---------------------------------------------------------------------------


class Base(DeclarativeBase):
    """Declarative base for the outbox tables."""


# Payload type that can hold a real serialized event on EVERY dialect.
# LargeBinary compiles to MySQL/MariaDB BLOB, which caps at 65,535 bytes — the
# outbox imposes no size limit of its own, so a moderately large event is
# accepted by ``save`` and then dies at flush with MySQL error 1406 ("Data too
# long for column"), taking the *business* transaction down with it because the
# publication row is enlisted in that same transaction. LONGBLOB (4 GiB)
# removes the cliff; Postgres BYTEA and SQLite BLOB are already unbounded so the
# variant is inert there. The migrations mirror this exactly.
_PAYLOAD = LargeBinary().with_variant(MySQLLongBlob(), "mysql", "mariadb")

# A bare MySQL/MariaDB DATETIME keeps whole seconds and rounds the fraction,
# which shifts a lease or backoff stamp by up to half a second. The broker
# tables use the same variant; migration 0009 alters outbox tables created
# without it.
_TIMESTAMP = DateTime(timezone=True).with_variant(MySQLDateTime(fsp=6), "mysql", "mariadb")


class EventPublicationRow(Base):
    """The primary outbox table: one row per (event, listener) publication."""

    __tablename__ = "event_publications"

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True)
    # Text, not an unbounded String — MySQL's VARCHAR requires an explicit
    # length, so a plain String() column fails to even compile the CREATE
    # TABLE on that dialect. Text renders as TEXT/LONGTEXT there (and
    # PostgreSQL/SQLite treat Text and unbounded String identically), so this
    # keeps the "arbitrarily long dotted path" semantics portable everywhere.
    event_type: Mapped[str] = mapped_column(Text, nullable=False)
    # BYTEA, not JSONB — payload is bytes (binary-serializer support).
    payload: Mapped[bytes] = mapped_column(_PAYLOAD, nullable=False)
    listener: Mapped[str] = mapped_column(Text, nullable=False)
    published_at: Mapped[datetime] = mapped_column(_TIMESTAMP, nullable=False)
    completed_at: Mapped[datetime | None] = mapped_column(_TIMESTAMP, nullable=True)
    attempt_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    last_attempt_at: Mapped[datetime | None] = mapped_column(_TIMESTAMP, nullable=True)
    is_dead_lettered: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=false()
    )
    # Lease columns for the claim protocol (see ``claim_pending``). Nullable
    # because an unclaimed row carries no lease, and because the dispatcher's
    # ``in_process`` claim mode never writes them at all.
    claim_owner: Mapped[str | None] = mapped_column(String(255), nullable=True)
    claim_token: Mapped[str | None] = mapped_column(String(64), nullable=True)
    claim_until: Mapped[datetime | None] = mapped_column(_TIMESTAMP, nullable=True)
    # Keep in lockstep with migrations/versions/0007_outbox_dispatch_started.py.
    dispatch_started: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=false()
    )
    # JSON text of EventPublication.trace_context. Keep in lockstep with
    # migrations/versions/0008_outbox_trace_context.py.
    trace_context: Mapped[str | None] = mapped_column(Text, nullable=True)

    __table_args__ = (
        # Partial index keeps the pending-rows scan small even with millions
        # of completed rows. The predicate applies on Postgres; on other
        # dialects SQLAlchemy emits a plain index on published_at.
        Index("idx_pending", "published_at", postgresql_where=text("completed_at IS NULL")),
        # Not the whole picture on Postgres: the sweep's
        # ``coalesce(last_attempt_at, published_at)`` ordering is served by an
        # expression index that only migration 0005 creates, because a
        # functional partial index does not compile on MySQL or MariaDB and so
        # cannot live in dialect-portable metadata.
    )


class EventPublicationArchiveRow(Base):
    """Archive table for the ``archive`` completion mode."""

    __tablename__ = "event_publications_archive"

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True)
    event_type: Mapped[str] = mapped_column(Text, nullable=False)
    payload: Mapped[bytes] = mapped_column(_PAYLOAD, nullable=False)
    listener: Mapped[str] = mapped_column(Text, nullable=False)
    published_at: Mapped[datetime] = mapped_column(_TIMESTAMP, nullable=False)
    completed_at: Mapped[datetime | None] = mapped_column(_TIMESTAMP, nullable=True)
    # server_default mirrors the migration and the primary table exactly so the
    # ORM and the DDL never diverge on the archive table either.
    attempt_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    last_attempt_at: Mapped[datetime | None] = mapped_column(_TIMESTAMP, nullable=True)
    trace_context: Mapped[str | None] = mapped_column(Text, nullable=True)

    __table_args__ = (
        # Nothing deletes from this table except ``purge_completed``, which
        # selects by completed_at — so this is the only index it needs, and
        # without it the purge scans an unbounded table.
        Index("ix_event_publications_archive_completed_at", "completed_at"),
    )


# ---------------------------------------------------------------------------
# After-commit dispatch wiring (registered once, routed to the active store)
# ---------------------------------------------------------------------------

# The active store. The after-commit hook is global (registered on the sync
# Session class so it sees the application's own sessions), so it routes
# pending dispatches to whichever store is currently configured.
_active_store: PostgresPublicationStore | None = None
_hook_installed = False

# Every live (constructed, not-yet-disposed) store, in creation order; the
# active store is always the top. An explicit stack — not a per-store
# back-pointer — so dispose() can remove a store from *anywhere* in it:
# a back-pointer chain unwinds correctly only in strict LIFO order, and
# creation-order disposal would resurrect an already-disposed (possibly
# engine-closed) store as the dispatch target.
_store_stack: list[PostgresPublicationStore] = []


# ``session.info`` keys. ``_modulith_pending`` lists the queued ids in publish
# order; the others are dicts keyed by those ids.
_UNFLUSHED_ROWS = "_modulith_unflushed_rows"
_EXPUNGED_WITH = "_modulith_expunged_with"
_DROPPED_SESSION_GUARD = "_modulith_dropped_session_guard"


def _enqueue(session: Session, row: EventPublicationRow) -> None:
    """Queue a row added to ``session`` for dispatch after its commit."""
    info = session.info
    if "_modulith_pending" not in info:
        pending = info["_modulith_pending"] = []
        types = info["_modulith_pending_types"] = {}
        # A closed session accepts add() and opens a transaction that nothing
        # ends when the session is dropped, so no session event reports the loss.
        info[_DROPPED_SESSION_GUARD] = weakref.finalize(
            session, _warn_dropped_with_session, pending, types
        )
        # SQLAlchemy has no event for expunge_all(), and the one it fires for
        # each evicted object comes when the session has forgotten its changes.
        vars(session)["expunge_all"] = partial(_expunge_all, weakref.ref(session))
    info["_modulith_pending"].append(row.id)
    info["_modulith_pending_types"][row.id] = row.event_type
    info.setdefault(_UNFLUSHED_ROWS, {})[row.id] = row


def _take_pending(session: Session) -> tuple[list[UUID], dict[UUID, str]]:
    """Empty the session's queue, returning its ids and their event types."""
    info = session.info
    guard = info.pop(_DROPPED_SESSION_GUARD, None)
    if guard is not None:
        guard.detach()
        vars(session).pop("expunge_all", None)
    info.pop(_UNFLUSHED_ROWS, None)
    info.pop(_EXPUNGED_WITH, None)
    return info.pop("_modulith_pending", []), info.pop("_modulith_pending_types", {})


def _type_names(pending: list[UUID], types: dict[UUID, str]) -> str:
    return ", ".join(sorted({types.get(pid, "<unknown>") for pid in pending}))


def _warn_dropped_with_session(pending: list[UUID], types: dict[UUID, str]) -> None:
    if pending:
        logger.warning(
            "lost %d outbox publication(s) of %s: the bound session was dropped without "
            "a commit after they were published. They were published after the session "
            "closed, or nothing committed it. Publish inside `async with "
            "transaction(session_maker) as session:` (modulith.builtin.outbox), which "
            "commits and unbinds for you.",
            len(pending),
            _type_names(pending, types),
        )


def _forget_flushed_rows(session: Session, flush_context: Any) -> None:
    """Keep only the rows no flush has written yet, so that a long
    transaction does not hold every payload it published in memory."""
    rows = session.info.get(_UNFLUSHED_ROWS)
    if rows:
        for publication_id in [pid for pid, row in rows.items() if not _is_transient(row)]:
            del rows[publication_id]


def _expunge_all(session_ref: weakref.ref[Session]) -> None:
    """``Session.expunge_all`` for a session with queued events: it first notes
    which unsaved changes of the application leave together with them."""
    session = session_ref()
    assert session is not None  # the caller holds it
    unflushed = session.info.get(_UNFLUSHED_ROWS, {})
    if evicted := [row.id for row in unflushed.values() if row in session]:
        changed = [*session.new, *filter(session.is_modified, session.dirty), *session.deleted]
        changed = [obj for obj in changed if not isinstance(obj, EventPublicationRow)]
        session.info.setdefault(_EXPUNGED_WITH, {}).update(dict.fromkeys(evicted, changed))
    type(session).expunge_all(session)


def _readd_expunged_rows(session: Session) -> None:
    """Put back rows the application expunged before a flush wrote them.

    ``session.expunge_all()``, which bulk code calls to free memory, also
    evicts the publication rows, and the business rows would then commit
    without their events. An event that left together with business changes
    nobody saved goes with them: it would report what never happened.
    """
    if session.in_nested_transaction():
        return
    unflushed = session.info.get(_UNFLUSHED_ROWS, {})
    expunged_with = session.info.get(_EXPUNGED_WITH, {})
    lost = []
    for publication_id, row in unflushed.items():
        if not _is_transient(row):
            continue
        if any(object_session(left) is None for left in expunged_with.get(publication_id, ())):
            lost.append(publication_id)
        else:
            session.add(row)
    if not lost:
        return
    pending, types = session.info["_modulith_pending"], session.info["_modulith_pending_types"]
    logger.warning(
        "dropped %d outbox publication(s) of %s: session.expunge_all() removed them from the "
        "session together with changes that were not saved yet, so this commit saves neither. "
        "Call session.flush() before session.expunge_all() to keep both.",
        len(lost),
        _type_names(lost, types),
    )
    for publication_id in lost:
        del types[publication_id], unflushed[publication_id]
    pending[:] = [publication_id for publication_id in pending if publication_id in types]


def _is_transient(row: EventPublicationRow) -> bool:
    return bool(inspect(row).transient)


def _schedule_after_commit_dispatch(session: Session) -> None:
    """Sync after-commit callback: schedule dispatch of queued publications.

    Pops the pending ids queued by ``save``. Each is dispatched as a scheduled
    task, a few at a time — fire-and-forget; the retry loop is the safety net
    if a task is lost. The tasks run on the committing loop, or, for a sync
    session committing in a thread without one, on the retry loop's.

    SQLAlchemy also fires after_commit when a SAVEPOINT is released. Nothing
    is committed then, so the queue is left for the enclosing commit.
    """
    if session.in_nested_transaction():
        return
    pending, _ = _take_pending(session)
    if not pending:
        return
    store = _active_store
    if store is None:
        # dispose() deactivated the store after save() queued these ids but
        # before this session committed. The rows ARE durably committed
        # (completed_at NULL), so the next configured store's retry sweep
        # delivers them — but the skipped after-commit dispatch must be
        # observable, exactly like the no-running-loop branch below.
        logger.warning(
            "after_commit fired with %d queued publication(s) but no active "
            "PostgresPublicationStore (disposed before this session committed?); "
            "the committed row(s) will be delivered by the retry sweep of the "
            "next configured store instead",
            len(pending),
        )
        return
    try:
        _start_deliveries(store, session, pending)
    except Exception:
        # Raised from here, it would tell the caller of commit() that the data
        # was not saved.
        logger.exception(
            "could not start the delivery of %d publication(s) after their commit; they are "
            "saved, and the retry sweep delivers them",
            len(pending),
        )


def _start_deliveries(
    store: PostgresPublicationStore, session: Session, pending: list[UUID]
) -> None:
    store._note_database(session, pending)
    # One commit can publish thousands of events; without a limit their
    # deliveries would queue for the pool until every one timed out.
    slots = asyncio.Semaphore(store._deliveries_at_once())

    async def deliver(publication_id: UUID) -> None:
        async with slots:
            await store._dispatch_after_commit(publication_id)

    def start() -> None:
        loop = asyncio.get_running_loop()
        for publication_id in pending:
            task = loop.create_task(deliver(publication_id))
            store._inflight.add(task)
            task.add_done_callback(store._inflight.discard)

    try:
        asyncio.get_running_loop()
    except RuntimeError:
        if not outbox._run_on_retry_loop(start):
            logger.warning(
                "after_commit fired without a running loop and no retry loop is running; "
                "%d publication(s) stay saved until one is. Call outbox.start() in the "
                "server's lifespan",
                len(pending),
            )
    else:
        start()


_SAVEPOINT_MARKS = "_modulith_savepoint_marks"


def _mark_savepoint_start(session: Session, transaction: Any) -> None:
    """Record how many ids are queued when a SAVEPOINT begins.

    The queue is flat, so its length at that moment separates the enclosing
    transaction's ids from the SAVEPOINT's own.
    """
    if not transaction.nested:
        return
    marks = session.info.setdefault(_SAVEPOINT_MARKS, {})
    for finished in [t for t in marks if not t.is_active]:
        del marks[finished]
    marks[transaction] = len(session.info.get("_modulith_pending", ()))


def _drop_rolled_back_savepoint_pending(session: Session, previous_transaction: Any) -> None:
    """Forget the ids queued inside a SAVEPOINT that was rolled back.

    Their rows went with the rollback, so dispatching them after the outer
    commit would only log "found no row". A released SAVEPOINT never reaches
    this hook, so its ids stay queued.
    """
    if not previous_transaction.nested:
        return
    mark = session.info.get(_SAVEPOINT_MARKS, {}).pop(previous_transaction, None)
    pending = session.info.get("_modulith_pending")
    if mark is None or not pending:
        return
    types = session.info.get("_modulith_pending_types", {})
    unflushed = session.info.get(_UNFLUSHED_ROWS, {})
    for publication_id in pending[mark:]:
        types.pop(publication_id, None)
        unflushed.pop(publication_id, None)
    del pending[mark:]


def _discard_uncommitted_pending(session: Session, transaction: Any) -> None:
    """Drop, and report, queued ids whose transaction ended without committing.

    Fires when a session transaction ends. After a commit, after_commit has
    already popped the queue, so anything left belongs to a transaction that
    rolled back or was closed uncommitted: those rows are gone, and so is
    their dispatch. A bound session that outlives its last ``commit()`` —
    FastAPI BackgroundTasks run before a ``get_db`` dependency's teardown —
    loses its later publishes this way, so each loss is logged at WARNING
    with the event types rather than passing silently.

    SQLAlchemy does not reset ``Session.info`` on rollback, and a Session is
    routinely reused for a second transaction. Without the pop, the next
    commit's after_commit would dispatch ids whose rows were never committed,
    each logging the "found no row" warning that is supposed to mean something
    has gone wrong with a *committed* row.

    Only the root transaction counts here. A flush runs in its own inner
    transaction, which ends before the root commits, and a SAVEPOINT end is
    left alone: a released SAVEPOINT keeps its ids queued for the enclosing
    commit, and a rolled-back one has its ids dropped by
    ``_drop_rolled_back_savepoint_pending`` so they are never dispatched.
    """
    if transaction.parent is not None:
        return
    session.info.pop(_SAVEPOINT_MARKS, None)
    pending, types = _take_pending(session)
    if not pending:
        return
    logger.warning(
        "discarded %d outbox publication(s) of %s: the bound session's "
        "transaction ended without committing (rolled back, or closed after "
        "its last commit). An error that ended the transaction is the thing to "
        "fix. Without one, publish before the final commit, or commit after "
        "the work that publishes (see the bind_session docs).",
        len(pending),
        _type_names(pending, types),
    )


def _note_missing_schema(context: Any) -> None:
    """Add the command to run to the error the application gets when its own
    transaction writes a publication and the outbox tables are not there."""
    exc = context.sqlalchemy_exception
    if _is_missing_schema(exc) and EventPublicationRow.__tablename__ in (context.statement or ""):
        exc.add_note(_missing_schema_advice(context.engine))


_HOOKS: tuple[tuple[Any, str, Any], ...] = (
    (Session, "after_flush_postexec", _forget_flushed_rows),
    (Session, "before_commit", _readd_expunged_rows),
    (Session, "after_commit", _schedule_after_commit_dispatch),
    (Session, "after_transaction_create", _mark_savepoint_start),
    (Session, "after_soft_rollback", _drop_rolled_back_savepoint_pending),
    (Session, "after_transaction_end", _discard_uncommitted_pending),
    (Engine, "handle_error", _note_missing_schema),
)


def _remove_hooks() -> None:
    for target, name, hook in _HOOKS:
        sa_event.remove(target, name, hook)


# ---------------------------------------------------------------------------
# Conversion helpers
# ---------------------------------------------------------------------------


def _database_name(bind: Any) -> str:
    """The database, and the schema, an engine or connection finds the outbox
    tables in. Leaves out the user, the password and the driver."""
    url = bind.engine.url
    host = f"{url.host or ''}{f':{url.port}' if url.port else ''}"
    schema = bind.get_execution_options().get("schema_translate_map", {}).get(None)
    name = f"{url.get_backend_name()}://{host}/{url.database or ''}"
    return f"{name} (schema {schema})" if schema else name


async def _discard_connection(conn: Any) -> None:
    """Close an advisory-lock connection without returning it to its pool."""
    try:
        await conn.invalidate()
    finally:
        await conn.close()


def _aware(value: datetime | None) -> datetime | None:
    """Normalize a possibly-naive timestamp (SQLite loses tz) to UTC-aware."""
    if value is not None and value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value


def _to_utc(value: datetime | None) -> datetime | None:
    """Normalize an aware timestamp to UTC before persisting.

    Dialect-agnostic write-side guarantee: the SQLite driver stores the
    wall-clock digits and drops the offset, so a non-UTC-aware value written
    as-is would come back from ``_aware`` shifted by its offset (silent
    corruption of the instant). Converting on write makes the read-side
    "naive means UTC" assumption hold on every dialect. Naive values are
    passed through unchanged — they are already interpreted as UTC on read,
    and guessing a zone for them here would corrupt rather than fix.
    """
    if value is not None and value.tzinfo is not None:
        return value.astimezone(UTC)
    return value


def _pub_to_row(publication: EventPublication, *, dead: bool) -> EventPublicationRow:
    """Build the ORM row for a publication, normalizing timestamps to UTC."""
    return EventPublicationRow(
        id=publication.id,
        event_type=publication.event_type,
        payload=publication.payload,
        listener=publication.listener,
        published_at=_to_utc(publication.published_at),
        completed_at=_to_utc(publication.completed_at),
        attempt_count=publication.attempt_count,
        last_error=publication.last_error,
        last_attempt_at=_to_utc(publication.last_attempt_at),
        is_dead_lettered=dead,
        trace_context=(
            None if publication.trace_context is None else json.dumps(publication.trace_context)
        ),
    )


def _row_to_pub(row: EventPublicationRow | EventPublicationArchiveRow) -> EventPublication:
    return EventPublication(
        id=row.id,
        payload=row.payload,
        event_type=row.event_type,
        listener=row.listener,
        published_at=_aware(row.published_at),
        completed_at=_aware(row.completed_at),
        attempt_count=row.attempt_count,
        last_error=row.last_error,
        last_attempt_at=_aware(row.last_attempt_at),
        trace_context=None if row.trace_context is None else json.loads(row.trace_context),
        is_dead_lettered=isinstance(row, EventPublicationRow) and row.is_dead_lettered,
    )


def _taken_by_worker_of(listeners: Collection[str]) -> ColumnElement[bool]:
    """The rows for ``listeners``, and the broker-route rows any worker may send."""
    return or_(
        EventPublicationRow.listener.in_(listeners),
        EventPublicationRow.listener.startswith(BROKER_ROUTE_LISTENER_PREFIX, autoescape=True),
    )


def _backoff_is_over(retry_cutoffs: Mapping[int, datetime]) -> ColumnElement[bool]:
    """The rows due by ``retry_cutoffs`` (see ``PublicationStore.find_incomplete``)."""
    attempts = EventPublicationRow.attempt_count
    last_attempt = func.coalesce(
        EventPublicationRow.last_attempt_at, EventPublicationRow.published_at
    )
    counts = sorted(retry_cutoffs)
    return or_(
        *(
            and_(attempts >= count, attempts < higher, last_attempt <= retry_cutoffs[count])
            for count, higher in pairwise(counts)
        ),
        and_(attempts >= counts[-1], last_attempt <= retry_cutoffs[counts[-1]]),
    )


# Without a queue pool to ask; the same as SQLAlchemy's default pool_size.
_DELIVERIES_AT_ONCE = 5

_INTERRUPTED_DELIVERY = "delivery interrupted: its claim lapsed before the listener finished"

# One try plus two retries of the claim transaction after a MySQL deadlock.
_CLAIM_DEADLOCK_ATTEMPTS = 3
_MYSQL_DEADLOCK_ERROR = 1213


# undefined_table, undefined_column; ER_NO_SUCH_TABLE, ER_BAD_FIELD_ERROR
_MISSING_SCHEMA_CODES = ("42P01", "42703", 1146, 1054)


def _is_missing_schema(exc: BaseException) -> bool:
    """Whether a query failed for want of a table or column."""
    if not isinstance(exc, DBAPIError) or exc.orig is None:
        return False
    codes = (getattr(exc.orig, "sqlstate", None), *exc.orig.args[:1])
    return any(code in _MISSING_SCHEMA_CODES for code in codes) or str(exc.orig).startswith(
        ("no such table", "no such column")
    )


def _missing_schema_advice(bind: Any) -> str:
    return (
        f"the outbox tables in {_database_name(bind)} are missing or "
        "from an older version. Run `modulith migrate` against that database (with "
        "`--schema` if yours live in one); saved events are delivered once it has run"
    )


def _is_mysql_deadlock(exc: DBAPIError) -> bool:
    return bool(exc.orig and exc.orig.args and exc.orig.args[0] == _MYSQL_DEADLOCK_ERROR)


async def _try_claim_row(
    s: AsyncSession,
    publication_id: UUID,
    *,
    previous_token: str | None,
    now: datetime,
    values: dict[str, Any],
) -> bool:
    """Write ``values`` to one row with a conditional UPDATE that re-checks it
    is still claimable as the caller read it: incomplete, not dead-lettered,
    no live lease, and still carrying ``previous_token`` (None for a row never
    claimed or released since). Only a rowcount of 1 counts; the caller
    commits."""
    token_unchanged = (
        EventPublicationRow.claim_token.is_(None)
        if previous_token is None
        else EventPublicationRow.claim_token == previous_token
    )
    result = await s.execute(
        update(EventPublicationRow)
        .where(
            EventPublicationRow.id == publication_id,
            EventPublicationRow.completed_at.is_(None),
            EventPublicationRow.is_dead_lettered.is_(False),
            or_(
                EventPublicationRow.claim_until.is_(None),
                EventPublicationRow.claim_until <= now,
            ),
            token_unchanged,
        )
        .values(**values)
        .execution_options(synchronize_session=False)
    )
    return cast(CursorResult[Any], result).rowcount == 1


def _log_interrupted_deliveries(charged: list[tuple[UUID, int, bool]]) -> None:
    for publication_id, attempts, dead in charged:
        if dead:
            logger.error(
                "publication %s dead-lettered after %d attempt(s): %s",
                publication_id,
                attempts,
                _INTERRUPTED_DELIVERY,
            )
        else:
            logger.warning(
                "publication %s: %s; recorded as attempt %d",
                publication_id,
                _INTERRUPTED_DELIVERY,
                attempts,
            )


# ---------------------------------------------------------------------------
# The PublicationStore implementation
# ---------------------------------------------------------------------------


class PostgresPublicationStore:
    """SQLAlchemy backend for the transactional outbox.

    Conforms structurally to ``modulith.PublicationStore`` (duck-typed via
    Protocol — no inheritance required).

    Usage::

        store = PostgresPublicationStore(engine=async_engine)
        outbox.configure(
            store=store,
            # The outbox serializer round-trips: it deserializes rows the
            # retry sweep reads back, and ``deserialize`` imports the module
            # named in the row's event_type. Anything that can write to the
            # outbox table can therefore choose which module gets imported,
            # so pass the allowlist of event types this application actually
            # publishes.
            serializer=JsonEventSerializer(
                allowed_event_types=[OrderPlaced, ShipmentDispatched],
            ),
        )
        configure(outbox="postgres")
    """

    def __init__(
        self, engine: AsyncEngine, *, dead_letter_after_attempts: int | None = None
    ) -> None:
        global _active_store
        self._engine = engine
        self._sessionmaker = async_sessionmaker(engine, expire_on_commit=False)
        # Public (no leading underscore) and paired with an explicit-ness
        # marker: outbox.configure() duck-types both to unify this store's
        # threshold with the plugin's own (see _resolve_dead_letter_threshold
        # in modulith/builtin/outbox.py) and to detect conflicting explicit
        # settings instead of silently letting the store's is_dead_lettered
        # flag disagree with the plugin's skip-check.
        self.dead_letter_after_attempts_explicit = dead_letter_after_attempts is not None
        self.dead_letter_after_attempts = (
            dead_letter_after_attempts if dead_letter_after_attempts is not None else 10
        )
        self._inflight: set[asyncio.Task[None]] = set()
        # Where a queued row was written, when the session names that database
        # differently than this store's engine does (see _report_missing_row).
        self._written_to: dict[UUID, str] = {}
        self._same_database: set[str] = set()
        self._reported_databases: set[str] = set()
        # Cross-loop usage detector for _open_session(), the chokepoint every
        # read/write method routes through: a weakref.ref to the first loop
        # seen, mirroring db_broker.py's DatabaseBroker._used_loop_ref.
        self._used_loop_ref: weakref.ReferenceType[asyncio.AbstractEventLoop] | None = None
        self._cross_loop_warned = False
        # FOR UPDATE SKIP LOCKED is a Postgres row-claim optimization; SQLite
        # (tests) has no row locking and would reject the clause, so gate on it.
        self._supports_skip_locked = engine.dialect.name == "postgresql"
        # The advisory_lock claim mode needs pg_try_advisory_lock, which
        # only exists on Postgres. Public (no leading underscore) so
        # outbox.configure() can check it via getattr without reaching into
        # this store's SQLAlchemy engine directly (keeps the storage-agnostic
        # plugin from depending on dialect internals).
        self.supports_advisory_lock = engine.dialect.name == "postgresql"
        self._lock_engine: AsyncEngine | None = None
        self._disposed = False
        # Push onto the live-store stack so dispose() can restore whichever
        # live store remains, rather than blanking dispatch routing — and warn
        # loudly instead of silently hijacking a still-live store's
        # after-commit dispatches.
        if _active_store is not None and _active_store is not self:
            logger.warning(
                "another PostgresPublicationStore is already active; the global "
                "after-commit hook now routes to this new store. Two live stores "
                "on different engines will contend — dispose the previous one first."
            )
        _store_stack.append(self)
        _active_store = self
        self._install_hooks()

    def _install_hooks(self) -> None:
        """Register the global SQLAlchemy listeners exactly once."""
        global _hook_installed
        if _hook_installed:
            return
        for target, name, hook in _HOOKS:
            sa_event.listen(target, name, hook)
        _hook_installed = True

    def _check_cross_loop_usage(self) -> None:
        """Warn once when this store's engine is used from a second loop.

        Behaviour is unchanged either way. asyncpg and aiomysql connections
        only work on the loop that opened them, so a pooled connection checked
        out by another loop fails its first query with ``RuntimeError: ...
        attached to a different loop``, idle pool or not. On SQLite the
        ``AsyncAdaptedQueue`` binds to whichever loop first blocks on it, and
        another loop that later waits for a free connection raises
        ``RuntimeError: <Queue ...> is bound to a different event loop``. This surfaces the hazard
        early instead of leaving it to those opaque failures.
        """
        loop = asyncio.get_running_loop()
        if self._used_loop_ref is None:
            self._used_loop_ref = weakref.ref(loop)
            return
        bound_loop = self._used_loop_ref()
        if bound_loop is loop:
            return
        if bound_loop is None:
            # The first loop is gone, yet the pool's connections still belong
            # to it: this is another loop, so track the new one.
            self._used_loop_ref = weakref.ref(loop)
        if not self._cross_loop_warned:
            logger.warning(
                "PostgresPublicationStore engine first used on one event loop is "
                "now used from another. Unlike the database broker, the store "
                "does not hand calls to the loop that owns its engine. On "
                "Postgres and MySQL, the next query on a connection another "
                "loop opened raises 'attached to a different loop'; on SQLite, "
                "a loop that has to wait for a free connection after another "
                "loop did raises 'Queue is bound to a different event loop'. "
                "Call outbox.start() in the server's lifespan, before anything "
                "publishes: sweeps and the deliveries of publish_sync() then run "
                "on the server's loop."
            )
            self._cross_loop_warned = True

    def _open_session(self) -> Any:
        """The single chokepoint every read/write method opens a session
        through — see ``_check_cross_loop_usage``."""
        self._check_cross_loop_usage()
        return self._sessionmaker()

    def check_session(self, session: Any) -> None:
        """Raise ``TypeError`` unless ``save`` can enlist a row in ``session``."""
        if not (hasattr(session, "add") and hasattr(session, "info")):
            raise TypeError(
                "bind_session() takes a SQLAlchemy Session or AsyncSession, "
                f"got {type(session).__name__}"
            )

    @property
    def store_location(self) -> str:
        """The database, and the schema, this store uses, without user or password."""
        return _database_name(self._engine.sync_engine)

    def missing_schema_advice(self, exc: BaseException) -> str | None:
        """What to do about ``exc`` when it says that the outbox tables, or a
        column a later version added, do not exist; None for any other error."""
        return _missing_schema_advice(self._engine.sync_engine) if _is_missing_schema(exc) else None

    async def save(self, publication: EventPublication) -> None:
        """Persist a publication.

        Inside a bound transaction: enlist the row in that session so it
        commits atomically, and queue its id for after-commit dispatch.
        Outside a transaction (retry/failure re-save): a *guarded partial
        upsert* — insert if new, otherwise update only the mutable
        attempt/error/dead-letter fields. It never reopens an
        already-completed row: a stale failed re-save (e.g. the crash sweep
        racing the after-commit task) must not resurrect a delivered
        publication by blanking ``completed_at``. ``reopen`` is what gives a
        dead-lettered row a fresh budget.
        """
        session = _bound_session()
        dead = publication.attempt_count >= self.dead_letter_after_attempts

        if session is not None:
            row = _pub_to_row(publication, dead=dead)
            session.add(row)
            # The sync Session that owns the row, whichever of an AsyncSession,
            # a scoped session or a sync Session was bound.
            owner = object_session(row)
            assert owner is not None  # add() just attached the row
            _enqueue(owner, row)
            return

        async with self._open_session() as s:
            existing = await s.get(EventPublicationRow, publication.id)
            if existing is None:
                s.add(_pub_to_row(publication, dead=dead))
                await s.commit()
                return
            if existing.completed_at is not None:
                # Already delivered — never reopen. Drop this stale re-save.
                return
            existing.attempt_count = publication.attempt_count
            existing.last_error = publication.last_error
            existing.last_attempt_at = _to_utc(publication.last_attempt_at)
            existing.is_dead_lettered = dead
            await s.commit()

    async def mark_complete(self, publication_id: UUID) -> None:
        async with self._open_session() as s:
            row = await s.get(EventPublicationRow, publication_id)
            if row is not None:
                row.completed_at = datetime.now(UTC)
                await s.commit()

    async def find_incomplete(
        self,
        older_than: timedelta,
        *,
        listeners: Collection[str] | None = None,
        retry_cutoffs: Mapping[int, datetime] | None = None,
    ) -> list[EventPublication]:
        """Return up to 100 *retryable* incomplete publications, least-recently-
        attempted first (never-attempted rows sort by ``published_at``).

        Dead-lettered rows are excluded at the SQL level so the LIMIT 100 window
        is never starved by exhausted records that the sweep would only skip —
        a backlog of dead-letters could otherwise hide live retryable rows past
        row 100. Operational counts come from the unbounded ``count_*`` helpers,
        not this capped query.

        The ordering key is ``coalesce(last_attempt_at, published_at)``, not raw
        ``published_at``: retries update ``last_attempt_at`` but never
        ``published_at``, so a >100-row backlog of legitimately-retrying rows
        would otherwise occupy the capped window on every sweep and starve newer
        publications indefinitely. Sorting by the last attempt rotates each
        attempted row to the back of the queue, bounding how long any row —
        old or new — can wait for a slot.

        ``FOR UPDATE SKIP LOCKED`` (Postgres; a no-op on SQLite) only keeps two
        concurrent sweeps from blocking on each other's row locks — it does NOT
        partition the work between them. The locks live and die with this
        session's transaction, which ends when the ``async with`` below exits,
        i.e. BEFORE the caller has dispatched anything: a second sweeper running
        a moment later finds the very same rows unlocked, returns them too, and
        both dispatch the same publication. ``claim_batch`` is what actually
        partitions work — it COMMITs a per-row lease before returning, and only
        rows whose lease has expired are claimable. This method is the
        unfenced path (``claim_strategy="none"``), which is why delivery is
        at-least-once and listeners must be idempotent (see the outbox
        plugin's correctness properties).

        ``listeners`` keeps the rows of a process-per-module worker's own
        listeners, as in ``claim_batch``. ``retry_cutoffs`` keeps the rows
        whose backoff is over (see ``PublicationStore.find_incomplete``): a
        page of rows that wait would hide the due ones behind them.
        """
        cutoff = datetime.now(UTC) - older_than
        async with self._open_session() as s:
            stmt = (
                select(EventPublicationRow)
                .where(
                    EventPublicationRow.completed_at.is_(None),
                    EventPublicationRow.is_dead_lettered.is_(False),
                    EventPublicationRow.published_at <= cutoff,
                )
                .order_by(
                    func.coalesce(
                        EventPublicationRow.last_attempt_at,
                        EventPublicationRow.published_at,
                    )
                )
                .limit(100)
            )
            if listeners is not None:
                stmt = stmt.where(_taken_by_worker_of(listeners))
            if retry_cutoffs:
                stmt = stmt.where(_backoff_is_over(retry_cutoffs))
            if self._supports_skip_locked:
                stmt = stmt.with_for_update(skip_locked=True)
            rows = (await s.execute(stmt)).scalars().all()
            return [_row_to_pub(r) for r in rows]

    async def archive(self, publication_id: UUID) -> None:
        async with self._open_session() as s:
            row = await s.get(EventPublicationRow, publication_id)
            if row is None:
                return
            s.add(
                EventPublicationArchiveRow(
                    id=row.id,
                    event_type=row.event_type,
                    payload=row.payload,
                    listener=row.listener,
                    published_at=row.published_at,
                    completed_at=datetime.now(UTC),
                    attempt_count=row.attempt_count,
                    last_error=row.last_error,
                    last_attempt_at=row.last_attempt_at,
                    trace_context=row.trace_context,
                )
            )
            await s.delete(row)
            await s.commit()

    async def delete(self, publication_id: UUID) -> None:
        async with self._open_session() as s:
            row = await s.get(EventPublicationRow, publication_id)
            if row is not None:
                await s.delete(row)
                await s.commit()

    # ----- Duck-typed maintenance extensions used by the outbox plugin -----

    async def count_completed(self) -> int:
        async with self._open_session() as s:
            stmt = (
                select(func.count())
                .select_from(EventPublicationRow)
                .where(EventPublicationRow.completed_at.is_not(None))
            )
            return int((await s.execute(stmt)).scalar_one())

    async def count_archived(self) -> int:
        """Count rows moved to the archive table (``completion_mode="archive"``).

        The archive table holds only delivered publications (see
        ``EventPublicationArchiveRow`` — nothing writes to it except
        ``archive``/``complete_claim(mode="archive")``), so no
        ``completed_at`` filter is needed, matching ``count_completed``'s
        unfiltered count of the primary table.
        """
        async with self._open_session() as s:
            stmt = select(func.count()).select_from(EventPublicationArchiveRow)
            return int((await s.execute(stmt)).scalar_one())

    async def count_open(self) -> int:
        """Count incomplete, *retryable* publications (not dead-lettered).

        Unbounded — unlike ``find_incomplete`` (LIMIT 100), this is the source
        of truth for operational dashboards/doctor, which must see the real
        backlog (e.g. 50k stuck rows) rather than a capped sample.
        """
        async with self._open_session() as s:
            stmt = (
                select(func.count())
                .select_from(EventPublicationRow)
                .where(
                    EventPublicationRow.completed_at.is_(None),
                    EventPublicationRow.is_dead_lettered.is_(False),
                )
            )
            return int((await s.execute(stmt)).scalar_one())

    async def count_dead_lettered(self) -> int:
        """Count incomplete publications that have exhausted their retry budget."""
        async with self._open_session() as s:
            stmt = (
                select(func.count())
                .select_from(EventPublicationRow)
                .where(
                    EventPublicationRow.completed_at.is_(None),
                    EventPublicationRow.is_dead_lettered.is_(True),
                )
            )
            return int((await s.execute(stmt)).scalar_one())

    async def find_dead_lettered(
        self, *, after: tuple[datetime, UUID] | None = None, limit: int = 100
    ) -> list[EventPublication]:
        """Return dead-lettered publications, oldest first, one page at a time.

        ``find_incomplete`` excludes dead-letters, so this is the dedicated
        source for ``list_dead_lettered`` / ``retry_all_dead_lettered``. A
        single unpaginated call (the contract every existing caller relies
        on) is just the first page: ``after=None, limit=100``.

        Keyset pagination keeps a backlog past the 100-row page from
        silently hiding from those callers: ``after`` is the
        ``(published_at, id)`` of the last row of the previous page, and rows
        are ordered by that same pair so an exact tie on ``published_at``
        still produces a stable, gap-free, duplicate-free cursor (a plain
        OFFSET would double up or skip rows if a dead-letter table changes
        between pages; keyset pagination does not).
        """
        async with self._open_session() as s:
            stmt = select(EventPublicationRow).where(
                EventPublicationRow.completed_at.is_(None),
                EventPublicationRow.is_dead_lettered.is_(True),
            )
            if after is not None:
                after_at, after_id = after
                # after_at is required in the keyset cursor; _to_utc preserves non-None.
                normalized = _to_utc(after_at)
                assert normalized is not None
                after_at = normalized
                stmt = stmt.where(
                    or_(
                        EventPublicationRow.published_at > after_at,
                        and_(
                            EventPublicationRow.published_at == after_at,
                            EventPublicationRow.id > after_id,
                        ),
                    )
                )
            stmt = stmt.order_by(EventPublicationRow.published_at, EventPublicationRow.id).limit(
                limit
            )
            rows = (await s.execute(stmt)).scalars().all()
            return [_row_to_pub(r) for r in rows]

    async def find_failing(
        self, *, after: tuple[datetime, UUID] | None = None, limit: int = 100
    ) -> list[EventPublication]:
        """Return publications that have failed but are still being retried.

        Failing means undelivered, attempted at least once and not
        dead-lettered (the same ``is_dead_lettered`` flag ``find_incomplete``
        filters on). Pages like ``find_dead_lettered``: ``after`` is the
        ``(published_at, id)`` of the previous page's last row.
        """
        async with self._open_session() as s:
            stmt = select(EventPublicationRow).where(
                EventPublicationRow.completed_at.is_(None),
                EventPublicationRow.attempt_count > 0,
                EventPublicationRow.is_dead_lettered.is_(False),
            )
            if after is not None:
                after_at, after_id = after
                normalized = _to_utc(after_at)
                assert normalized is not None
                stmt = stmt.where(
                    or_(
                        EventPublicationRow.published_at > normalized,
                        and_(
                            EventPublicationRow.published_at == normalized,
                            EventPublicationRow.id > after_id,
                        ),
                    )
                )
            stmt = stmt.order_by(EventPublicationRow.published_at, EventPublicationRow.id).limit(
                limit
            )
            rows = (await s.execute(stmt)).scalars().all()
            return [_row_to_pub(r) for r in rows]

    async def find_recent(
        self, since: datetime, *, text: str | None = None, limit: int = 100
    ) -> list[EventPublication]:
        """The newest ``limit`` publications published at or after ``since``,
        oldest first, with the delivered and archived ones.

        ``text`` keeps those whose event type, listener or payload contains it,
        and the one whose id it is.
        """
        found: dict[UUID, EventPublication] = {}
        async with self._open_session() as s:
            # The archive last: a row that moves there between the two queries
            # is returned once, as delivered.
            for table in (EventPublicationRow, EventPublicationArchiveRow):
                stmt = select(table).where(table.published_at >= _to_utc(since))
                if text:
                    stmt = stmt.where(self._mentions(table, text))
                stmt = stmt.order_by(table.published_at.desc(), table.id.desc()).limit(limit)
                for row in (await s.execute(stmt)).scalars():
                    found[row.id] = _row_to_pub(row)
        return sorted(found.values(), key=lambda pub: (pub.published_at, pub.id))[-limit:]

    def _mentions(
        self, table: type[EventPublicationRow | EventPublicationArchiveRow], text: str
    ) -> ColumnElement[bool]:
        """Whether a row is about ``text``. The payload is a binary column, which
        has no portable LIKE, and JSON stores quotes and non-ASCII text escaped."""
        conditions = [
            table.event_type.contains(text, autoescape=True),
            table.listener.contains(text, autoescape=True),
        ]
        for needle in {text.encode(), json.dumps(text)[1:-1].encode()}:
            wanted = literal(needle, LargeBinary())
            conditions.append(
                func.position(wanted.op("IN")(table.payload)) > 0
                if self._engine.dialect.name == "postgresql"
                else func.instr(table.payload, wanted) > 0
            )
        try:
            conditions.append(table.id == UUID(text))
        except ValueError:
            pass  # not an id
        return or_(*conditions)

    async def find_untaken_listeners(self, idle: timedelta) -> list[tuple[str, int]]:
        """Listener ids with undelivered rows that nobody has tried or claimed
        for ``idle``, and how many such rows each has.

        A listener with a row claimed since then is left out: a process is
        working through its rows, however long the others have waited.
        """
        row = EventPublicationRow
        cutoff = datetime.now(UTC) - idle
        stmt = (
            select(row.listener, func.count())
            .where(
                row.completed_at.is_(None),
                row.is_dead_lettered.is_(False),
                func.coalesce(row.last_attempt_at, row.published_at) <= cutoff,
            )
            .group_by(row.listener)
            .having(func.coalesce(func.max(row.claim_until), cutoff) <= cutoff)
        )
        async with self._open_session() as s:
            return [(listener, count) for listener, count in await s.execute(stmt)]

    async def find_by_id(self, publication_id: UUID) -> EventPublication | None:
        """Direct point lookup by id, used by ``force_retry``.

        ``find_incomplete``/``find_dead_lettered`` are both capped windows —
        a manually-targeted retry must reach a row regardless of how far back
        in a large backlog it sits, rather than only the rows that happen to
        fall in the current page.
        """
        async with self._open_session() as s:
            row = await s.get(EventPublicationRow, publication_id)
            return _row_to_pub(row) if row is not None else None

    # ----- claim_strategy="lease" — atomic claim + token fencing ----------

    async def claim_batch(
        self,
        *,
        owner: str,
        batch_size: int,
        lease_seconds: float,
        older_than: timedelta,
        exclude_ids: Collection[UUID] = (),
        listeners: Collection[str] | None = None,
        retry_cutoffs: Mapping[int, datetime] | None = None,
    ) -> list[EventPublication]:
        """Atomically claim up to ``batch_size`` claimable rows and COMMIT
        before returning — the caller (the outbox retry loop) dispatches only
        after this transaction lands, so a crash between claim and dispatch
        just leaves the lease to expire and be reclaimed by the next sweeper,
        never an uncommitted phantom claim.

        A row is claimable when it is incomplete, not dead-lettered, past
        ``older_than``, AND its current lease (if any) has already expired
        (``claim_until IS NULL OR claim_until <= now``) — this last predicate
        is what stops two concurrent sweepers from both claiming the same row
        while a lease is still active. Ordering and ``FOR UPDATE SKIP LOCKED``
        mirror ``find_incomplete`` for the same reasons documented there.

        Returned publications carry a fresh ``claim_token`` (bearer for
        ``renew_claim``/``complete_claim``/``fail_claim``); ``claim_owner`` is
        stored for operator diagnostics only — fencing is always by token.

        A claimable row with ``dispatch_started`` set was handed to its
        listener under a claim that then lapsed without a completion, a
        failure or a release: the delivery was cut off, typically by a process
        that died inside the listener, so ``fail_claim`` never ran. Claiming it
        charges that attempt (``_interrupted_delivery_charge``); a row the
        charge takes to the dead-letter threshold is dead-lettered instead of
        claimed, so a listener that keeps killing its process stops being
        redelivered. Rows that only waited in a claimed batch never had the
        flag set, so they come back uncharged. ``renew_claim`` sets it: the
        sweep renews each row just before handing it to its listener.

        ``exclude_ids`` are rows the caller is delivering itself: the query
        skips them, so they are neither claimed nor charged.

        ``listeners`` are the listener ids a process-per-module worker hosts:
        only rows for those, and broker-route rows (any worker may send them),
        are claimed, so a sibling worker's rows are left alone and never
        occupy a batch slot. ``None`` claims every row.

        ``retry_cutoffs`` leaves the rows still in their backoff unclaimed, as
        in ``find_incomplete``.
        """
        now = datetime.now(UTC)
        cutoff = now - older_than
        until = now + timedelta(seconds=lease_seconds)
        stmt = (
            select(EventPublicationRow)
            .where(
                EventPublicationRow.completed_at.is_(None),
                EventPublicationRow.is_dead_lettered.is_(False),
                EventPublicationRow.published_at <= cutoff,
                or_(
                    EventPublicationRow.claim_until.is_(None),
                    EventPublicationRow.claim_until <= now,
                ),
            )
            .order_by(
                func.coalesce(
                    EventPublicationRow.last_attempt_at,
                    EventPublicationRow.published_at,
                )
            )
            .limit(batch_size)
        )
        if exclude_ids:
            stmt = stmt.where(EventPublicationRow.id.not_in(exclude_ids))
        if listeners is not None:
            stmt = stmt.where(_taken_by_worker_of(listeners))
        if retry_cutoffs:
            stmt = stmt.where(_backoff_is_over(retry_cutoffs))
        if not self._supports_skip_locked:
            return await self._claim_unlocked_retrying(stmt, owner=owner, now=now, until=until)
        stmt = stmt.with_for_update(skip_locked=True)
        async with self._open_session() as s:
            rows = (await s.execute(stmt)).scalars().all()
            claimed: list[EventPublication] = []
            charged: list[tuple[UUID, int, bool]] = []
            for row in rows:
                if row.dispatch_started:
                    for key, value in self._interrupted_delivery_charge(
                        row.attempt_count, now
                    ).items():
                        setattr(row, key, value)
                    charged.append((row.id, row.attempt_count, row.is_dead_lettered))
                    if row.is_dead_lettered:
                        row.claim_owner = row.claim_token = row.claim_until = None
                        continue
                token = uuid4().hex
                row.claim_owner = owner
                row.claim_token = token
                row.claim_until = until
                row.dispatch_started = False
                pub = _row_to_pub(row)
                pub.claim_token = token
                claimed.append(pub)
            await s.commit()
            _log_interrupted_deliveries(charged)
            return claimed

    def _interrupted_delivery_charge(self, attempt_count: int, now: datetime) -> dict[str, Any]:
        """The failure record of a delivery whose claim lapsed, as
        ``fail_claim`` would have written it, dead-lettering at the same
        threshold."""
        attempts = attempt_count + 1
        return {
            "attempt_count": attempts,
            "last_error": _INTERRUPTED_DELIVERY,
            "last_attempt_at": now,
            "is_dead_lettered": attempts >= self.dead_letter_after_attempts,
            "dispatch_started": False,
        }

    async def _claim_unlocked_retrying(
        self,
        stmt: Any,
        *,
        owner: str,
        now: datetime,
        until: datetime,
    ) -> list[EventPublication]:
        """Run the select and ``_claim_unlocked`` in one transaction, redoing
        it from the select after MySQL picks it as a deadlock victim (error
        1213; the server has already rolled it back). At SERIALIZABLE InnoDB
        reads the select's rows under shared locks, so concurrent claimers
        deadlock when they upgrade to their UPDATEs; at REPEATABLE READ or
        lower they do not and this loop never retries."""
        for attempt in range(1, _CLAIM_DEADLOCK_ATTEMPTS + 1):
            try:
                async with self._open_session() as s:
                    rows = (await s.execute(stmt)).scalars().all()
                    return await self._claim_unlocked(s, rows, owner=owner, now=now, until=until)
            except DBAPIError as exc:
                if attempt == _CLAIM_DEADLOCK_ATTEMPTS or not _is_mysql_deadlock(exc):
                    raise
                logger.debug("claim_batch deadlocked (attempt %d); retrying", attempt)
        raise AssertionError("unreachable")  # pragma: no cover

    async def _claim_unlocked(
        self,
        s: AsyncSession,
        rows: Sequence[EventPublicationRow],
        *,
        owner: str,
        now: datetime,
        until: datetime,
    ) -> list[EventPublication]:
        """Claim candidates read without row locks (MySQL, SQLite): each row
        is taken by a conditional UPDATE that re-checks claimability, and only
        a rowcount of 1 counts as claimed. A peer that claimed the row after
        our SELECT leaves ``claim_until`` in the future, so our UPDATE matches
        nothing and the row is dropped from the batch. Rows are updated in
        primary-key order so concurrent claimers take row locks in the same
        order and cannot deadlock each other at REPEATABLE READ or lower
        (SERIALIZABLE can; see ``_claim_unlocked_retrying``). The UPDATE also pins the token
        it read, so the charge for an interrupted delivery (see
        ``claim_batch``) is computed from the row state it replaces. A matched
        row is then refreshed inside the same transaction, so the claim carries
        the state the UPDATE matched, not the SELECT snapshot: a peer may have
        recorded a failure on the row since. The candidates are never modified
        in memory: the session would otherwise flush them unconditionally at
        commit."""
        claimed: dict[UUID, EventPublication] = {}
        charged: list[tuple[UUID, int, bool]] = []
        for row in sorted(rows, key=lambda r: str(r.id)):
            token = uuid4().hex
            values: dict[str, Any] = {
                "claim_owner": owner,
                "claim_token": token,
                "claim_until": until,
                "dispatch_started": False,
            }
            charge: dict[str, Any] = {}
            if row.dispatch_started:
                charge = self._interrupted_delivery_charge(row.attempt_count, now)
                values.update(charge)
                if charge["is_dead_lettered"]:
                    values.update(claim_owner=None, claim_token=None, claim_until=None)
            if not await _try_claim_row(
                s, row.id, previous_token=row.claim_token, now=now, values=values
            ):
                continue
            if charge:
                charged.append((row.id, charge["attempt_count"], charge["is_dead_lettered"]))
                if charge["is_dead_lettered"]:
                    continue
            await s.refresh(row)
            pub = _row_to_pub(row)
            pub.claim_token = token
            claimed[row.id] = pub
        await s.commit()
        _log_interrupted_deliveries(charged)
        return [claimed[row.id] for row in rows if row.id in claimed]

    async def claim_publication(
        self,
        publication_id: UUID,
        *,
        owner: str,
        lease_seconds: float,
        take_lapsed: bool = False,
    ) -> EventPublication | None:
        """Claim one row with the same lease-conditional UPDATE as
        ``claim_batch`` and commit. Returns the claimed publication carrying
        its ``claim_token``, or None when the row is completed, dead-lettered,
        gone, or claimed by anyone. A lapsed claim, which a dead process or an
        endless listener leaves behind, is left to ``claim_batch``, which
        charges it, unless ``take_lapsed``: a retry somebody asked for takes
        it uncharged. The caller delivers the row at once, so the claim marks
        its dispatch as started."""
        now = datetime.now(UTC)
        until = now + timedelta(seconds=lease_seconds)
        token = uuid4().hex
        async with self._open_session() as s:
            previous_token = None
            if take_lapsed:
                token_of_row = select(EventPublicationRow.claim_token).where(
                    EventPublicationRow.id == publication_id
                )
                previous_token = (await s.execute(token_of_row)).scalar_one_or_none()
            claimed = await _try_claim_row(
                s,
                publication_id,
                previous_token=previous_token,
                now=now,
                values={
                    "claim_owner": owner,
                    "claim_token": token,
                    "claim_until": until,
                    "dispatch_started": True,
                },
            )
            await s.commit()
            if not claimed:
                return None
            row = await s.get(EventPublicationRow, publication_id)
            if row is None:
                return None
            pub = _row_to_pub(row)
            pub.claim_token = token
            return pub

    async def reopen(self, publication_id: UUID) -> bool:
        """Give a dead-lettered row a fresh retry budget. Returns False (no
        write applied) when it is not a dead letter any more: another process
        reopened or delivered it after the caller read it, and saving that
        reading again would bring back a row its delivery removed. Its attempt
        time stays, and ``dispatch_started`` is cleared, so the fresh budget is
        not charged for an interruption from before the row died."""
        async with self._open_session() as s:
            result = await s.execute(
                update(EventPublicationRow)
                .where(
                    EventPublicationRow.id == publication_id,
                    EventPublicationRow.completed_at.is_(None),
                    or_(
                        EventPublicationRow.is_dead_lettered.is_(True),
                        EventPublicationRow.attempt_count >= self.dead_letter_after_attempts,
                    ),
                )
                .values(
                    attempt_count=0,
                    last_error=None,
                    is_dead_lettered=False,
                    dispatch_started=False,
                )
            )
            await s.commit()
            return bool(cast(CursorResult[Any], result).rowcount)

    async def renew_claim(self, publication_id: UUID, token: str, lease_seconds: float) -> bool:
        """Extend a still-held claim's lease. Returns False (no write applied)
        if ``token`` no longer matches the row's current claim — the lease
        already expired and/or a peer sweeper reclaimed it; the caller must
        stop dispatching and let the new claimant own it. A completed row
        also returns False, so the sweep's pre-dispatch re-arm doubles as a
        completion check: an unfenced completion (``mark_complete``) keeps
        the token in place.

        A positive renewal also marks the row's dispatch as started: the sweep
        renews each row just before handing it to its listener, and renews it
        again only while that listener runs. ``claim_batch`` charges a lapsed
        claim only when this mark is set.

        A ``lease_seconds`` of zero or less releases the claim instead,
        clearing it entirely: the outbox retry loop releases a claimed row it
        will not deliver yet (backoff, a sibling worker's row, a runtime still
        starting), and a delivery cancelled by a stop, rather than hold it for
        the full lease. A released row is never charged.
        """
        values: dict[str, Any]
        if lease_seconds <= 0:
            values = {
                "claim_owner": None,
                "claim_token": None,
                "claim_until": None,
                "dispatch_started": False,
            }
        else:
            values = {
                "claim_until": datetime.now(UTC) + timedelta(seconds=lease_seconds),
                "dispatch_started": True,
            }
        async with self._open_session() as s:
            stmt = (
                update(EventPublicationRow)
                .where(
                    EventPublicationRow.id == publication_id,
                    EventPublicationRow.claim_token == token,
                    EventPublicationRow.completed_at.is_(None),
                )
                .values(**values)
            )
            result = await s.execute(stmt)
            await s.commit()
            return bool(cast(CursorResult[Any], result).rowcount)

    async def complete_claim(self, publication_id: UUID, token: str, mode: str) -> bool:
        """Fenced completion write: applies ``mode`` (update/delete/archive)
        ONLY if ``token`` still matches the row's claim. Returns False without
        touching the row if it doesn't — a stale claimant must never complete
        a row a newer claimant now owns.

        The row is read ``FOR UPDATE`` so the token check and the write it
        gates happen inside one locked window. Unlocked, a peer's
        ``claim_batch`` could commit a fresh claim in between, and this write —
        keyed on the primary key alone — would then clobber the new claimant's
        lease. Holding the lock instead makes that peer skip the row, because
        ``claim_batch`` selects ``FOR UPDATE SKIP LOCKED``."""
        async with self._open_session() as s:
            row = await s.get(EventPublicationRow, publication_id, with_for_update=True)
            if row is None or row.claim_token != token:
                return False
            if mode == "delete":
                await s.delete(row)
            elif mode == "archive":
                s.add(
                    EventPublicationArchiveRow(
                        id=row.id,
                        event_type=row.event_type,
                        payload=row.payload,
                        listener=row.listener,
                        published_at=row.published_at,
                        completed_at=datetime.now(UTC),
                        attempt_count=row.attempt_count,
                        last_error=row.last_error,
                        last_attempt_at=row.last_attempt_at,
                        trace_context=row.trace_context,
                    )
                )
                await s.delete(row)
            else:
                row.completed_at = datetime.now(UTC)
            await s.commit()
            return True

    async def fail_claim(self, publication: EventPublication, token: str) -> bool:
        """Fenced failure-record write: persists ``attempt_count``/
        ``last_error`` ONLY if ``token`` still matches. On success, the claim
        is released (``claim_owner``/``claim_token``/``claim_until`` cleared)
        so the row is immediately reclaimable on the next sweep rather than
        sitting idle for the remainder of the lease.

        The token predicate lives in the UPDATE itself (like ``renew_claim``),
        not in a preceding SELECT: a read-then-write pair leaves a window in
        which a peer's ``claim_batch`` commits a new claim that the write then
        clobbers. A completed row keeps its claim token, so the UPDATE also
        requires ``completed_at IS NULL`` (as ``renew_claim`` does): a failure
        reported late must not mark a delivered row. Rowcount 0 means the row
        is gone, completed, or owned by a peer."""
        dead = publication.attempt_count >= self.dead_letter_after_attempts
        async with self._open_session() as s:
            stmt = (
                update(EventPublicationRow)
                .where(
                    EventPublicationRow.id == publication.id,
                    EventPublicationRow.claim_token == token,
                    EventPublicationRow.completed_at.is_(None),
                )
                .values(
                    attempt_count=publication.attempt_count,
                    last_error=publication.last_error,
                    last_attempt_at=_to_utc(publication.last_attempt_at),
                    is_dead_lettered=dead,
                    claim_owner=None,
                    claim_token=None,
                    claim_until=None,
                    dispatch_started=False,
                )
            )
            result = await s.execute(stmt)
            await s.commit()
            return bool(cast(CursorResult[Any], result).rowcount)

    # ----- claim_strategy="advisory_lock" — Postgres-only -----------------

    async def try_lock_publication(self, publication_id: UUID) -> object | None:
        """Attempt to acquire a session-level Postgres advisory lock keyed by
        ``publication_id``, held on a DEDICATED connection for the duration
        of dispatch (advisory locks are per-session, not per-row/transaction).

        Returns the open connection (the handle ``unlock_publication`` needs)
        on success, or None if another connection already holds it — the
        caller's contract is try-lock-and-skip, never block-and-wait.

        The lock connection comes from a pool of its own, sized like the
        engine's. The listener and this store's reads and writes during the
        dispatch draw on the engine's pool, so a burst of held locks cannot
        exhaust the pool they wait on. A connection returns to the lock pool
        only when it provably holds no lock: the lock attempt returned false,
        or ``unlock_publication`` released the lock. Any other outcome
        invalidates it, so a lock can never outlive its handle. When no lock
        connection frees up within the pool's ``pool_timeout``, this raises
        the outbox's lock-connection timeout, which its callers log as a
        WARNING and leave the row to a later sweep.
        """
        if not self.supports_advisory_lock:
            raise ConfigurationError(
                "claim_strategy='advisory_lock' requires a Postgres engine "
                "(pg_try_advisory_lock); this store is backed by "
                f"{self._engine.dialect.name!r}"
            )
        lock_key = publication_id.int & 0x7FFFFFFFFFFFFFFF  # fit signed bigint
        try:
            conn = await self._lock_connection_engine().connect()
        except PoolTimeoutError as exc:
            raise LockConnectionTimeout(str(exc)) from exc
        try:
            # AUTOCOMMIT: the lock query would otherwise autobegin a
            # transaction that stays open for the whole dispatch this handle
            # is held across, sitting idle-in-transaction on real Postgres.
            conn = await conn.execution_options(isolation_level="AUTOCOMMIT")
            got = (
                await conn.execute(text("SELECT pg_try_advisory_lock(:key)"), {"key": lock_key})
            ).scalar()
        except BaseException:
            await _discard_connection(conn)
            raise
        if not got:
            await conn.close()
            return None
        return conn

    def check_advisory_lock_config(self) -> None:
        """Raise ``ConfigurationError`` when the engine's pool cannot give
        each lock its own session.

        A ``StaticPool`` or ``SingletonThreadPool`` hands every connection
        the same DBAPI connection, so concurrent dispatches would share one
        Postgres session: a lock one dispatch holds counts as held by the
        next, and the first to unlock frees the others'. The lock pool is
        built from the engine's, so it would inherit the same sharing."""
        pool = self._engine.sync_engine.pool
        if isinstance(pool, (StaticPool, SingletonThreadPool)):
            raise ConfigurationError(
                "claim_strategy='advisory_lock' needs a pool that gives each connection "
                f"its own session; this engine uses {type(pool).__name__}, which shares "
                "one. Use the default QueuePool (or NullPool)."
            )

    def _lock_connection_engine(self) -> AsyncEngine:
        """The engine advisory-lock connections come from: the store engine's
        URL, dialect and connection factory over a separate pool.

        Raises ``ConfigurationError`` once the store is disposed: a sweep that
        outlives ``dispose()`` must not build a pool nothing will dispose."""
        if self._disposed:
            raise ConfigurationError("store is disposed")
        if self._lock_engine is None:
            sync_engine = self._engine.sync_engine
            self._lock_engine = AsyncEngine(
                Engine(sync_engine.pool.recreate(), sync_engine.dialect, sync_engine.url)
            )
        return self._lock_engine

    async def unlock_publication(self, handle: object, publication_id: UUID) -> None:
        """Release a lock handle returned by ``try_lock_publication``.

        The connection returns to the lock pool when ``pg_advisory_unlock``
        confirms the release; when the unlock raises, is cancelled or returns
        false, the session may still hold a lock, so it is invalidated. A
        false return also means this session no longer held the lock, so a
        peer may have delivered the row too; that is logged at WARNING."""
        lock_key = publication_id.int & 0x7FFFFFFFFFFFFFFF
        conn = cast(Any, handle)
        released = False
        try:
            released = bool(
                (
                    await conn.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": lock_key})
                ).scalar()
            )
        finally:
            if released:
                await conn.close()
            else:
                await _discard_connection(conn)
        # Reached only when the unlock returned a value; an exception or a
        # cancellation propagates past this point.
        if not released:
            logger.warning(
                "publication %s: lock lost during delivery; a peer may have delivered it too",
                publication_id,
            )

    async def purge_completed(self, older_than: timedelta) -> int:
        """Delete completed publications older than ``older_than`` from BOTH
        tables; returns the total number of rows removed.

        ``completion_mode="archive"`` MOVES the row into
        ``event_publications_archive``, so under that mode the primary table
        holds no completed rows at all: purging only the primary table would
        report a truthful-looking zero every night while the archive grows
        without bound.
        """
        cutoff = datetime.now(UTC) - older_than
        purged = 0
        async with self._open_session() as s:
            for table in (EventPublicationRow, EventPublicationArchiveRow):
                stmt = delete(table).where(
                    table.completed_at.is_not(None),
                    table.completed_at <= cutoff,
                )
                result = await s.execute(stmt)
                purged += int(cast(CursorResult[Any], result).rowcount or 0)
            await s.commit()
        return purged

    async def count_purgeable(self, older_than: timedelta) -> int:
        """How many rows ``purge_completed`` would remove."""
        cutoff = datetime.now(UTC) - older_than
        count = 0
        async with self._open_session() as s:
            for table in (EventPublicationRow, EventPublicationArchiveRow):
                stmt = select(func.count()).select_from(table).where(table.completed_at <= cutoff)
                count += int((await s.execute(stmt)).scalar_one())
        return count

    # ----- Dispatch + lifecycle -------------------------------------------

    def _deliveries_at_once(self) -> int:
        """How many events of one commit are delivered at a time: as many as
        the pool keeps connections for, which leaves its overflow to others."""
        pool = self._engine.sync_engine.pool
        size = pool.size() if isinstance(pool, QueuePool) else 0
        return size or _DELIVERIES_AT_ONCE

    def _note_database(self, session: Session, pending: list[UUID]) -> None:
        """Remember where ``session`` wrote ``pending``, for ``_report_missing_row``."""
        try:
            name = _database_name(session.get_bind(mapper=inspect(EventPublicationRow)))
        except Exception:
            # A get_bind() of the application's; this is only for a log message.
            logger.debug("cannot tell which database a session wrote to", exc_info=True)
            return
        if name != self.store_location and name not in self._same_database:
            self._written_to.update(dict.fromkeys(pending, name))

    def _report_missing_row(self, publication_id: UUID, written_to: str | None) -> None:
        """Say why a committed row cannot be found where this store looks."""
        if written_to is not None and written_to not in self._same_database:
            if written_to in self._reported_databases:
                logger.debug("publication %s was saved in %s too", publication_id, written_to)
                return
            self._reported_databases.add(written_to)
            logger.error(
                "publication %s was saved in %s, but the outbox reads %s: events saved there "
                "are not delivered. Point outbox_url, or the engine of the store you pass to "
                "outbox.configure(), at the database your sessions write to; one process has "
                "one outbox table. The saved events are delivered once it does. (If the two "
                "names are one database, the row was deleted before its delivery.)",
                publication_id,
                written_to,
                self.store_location,
            )
        elif outbox._completion_mode in ("delete", "archive"):
            # Completing the row removes it under these modes, so a sweep
            # that delivered it first is the ordinary way to find it gone.
            # An operator delete or purge lands here at DEBUG too: delete
            # and archive modes accept that trade-off, as a missing id
            # cannot be told apart from a delivered one.
            logger.debug(
                "after-commit dispatch: publication %s already completed and removed",
                publication_id,
            )
        else:
            logger.warning(
                "after-commit dispatch found no row for publication %s: it was deleted, or its "
                "session is bound to a connection whose own transaction has not committed yet "
                "(the sweep delivers it after that commit)",
                publication_id,
            )

    async def _dispatch_after_commit(self, publication_id: UUID) -> None:
        """Load a committed publication and dispatch it to its listener.

        Runs with no bound session (cleared below) so any failure re-save in
        the plugin takes the standalone-transaction path rather than reusing
        the now-closed business session.

        A row a sweep already completed is skipped. Under
        ``claim_strategy="lease"`` the row is claimed first, exactly as a
        sweep claims it, and delivered under that lease with renewal and
        fenced completion; a row a sweep holds, or one still inside its retry
        backoff, is left to that sweep. Under
        ``"advisory_lock"`` it is delivered under the row's advisory lock,
        through the same lock/re-read/unlock path the advisory sweep uses.

        Crash recovery: the claim is taken after commit, not in ``save()``, so
        a process that dies between commit and claim leaves its rows for the
        restart sweep. A row it was already delivering under a lease stays
        claimed until that lease expires, so the first sweep after expiry
        recovers it, normally within ``claim_lease_seconds`` plus
        ``retry_interval_seconds`` of the crash. An advisory lock ends with
        its Postgres session: at once when the process dies on a live host,
        unless a descendant forked from it still holds the connection's
        socket (an orphaned ``ProcessPoolExecutor`` worker keeps the lock
        until it is killed), but after a host loss or a network partition
        only when Postgres drops the dead session through TCP keepalive.

        Under ``"advisory_lock"`` each delivery holds a lock-pool connection
        while its listener runs. A task that finds no free lock connection
        within ``pool_timeout`` logs a WARNING and leaves the untouched row to
        the sweep, which delivers one row at a time.
        """
        token = _current_session.set(None)
        written_to = self._written_to.pop(publication_id, None)
        try:
            async with self._open_session() as s:
                row = await s.get(EventPublicationRow, publication_id)
                pub = _row_to_pub(row) if row is not None else None
            if pub is None:
                self._report_missing_row(publication_id, written_to)
                return
            if written_to is not None:
                self._same_database.add(written_to)
            if pub.completed_at is not None:
                logger.debug("after-commit dispatch: publication %s already completed", pub.id)
            elif outbox._claim_strategy == "lease":
                if not outbox._backoff_elapsed(pub):
                    logger.debug(
                        "after-commit dispatch: publication %s is still in its retry "
                        "backoff, leaving it to the sweep",
                        pub.id,
                    )
                    return
                claimed = await self.claim_publication(
                    pub.id,
                    owner=outbox._claim_owner,
                    lease_seconds=outbox._claim_lease_seconds,
                )
                if claimed is None:
                    logger.debug(
                        "after-commit dispatch: publication %s is claimed elsewhere", pub.id
                    )
                else:
                    await outbox._dispatch_with_lease_renewal(claimed)
            elif outbox._claim_strategy == "advisory_lock":
                await outbox._dispatch_under_advisory_lock(pub)
            else:
                await outbox._dispatch_publication(pub)
        except LockConnectionTimeout:
            logger.warning(
                "after-commit dispatch of publication %s got no advisory-lock "
                "connection within the pool timeout; the row is untouched and "
                "the outbox sweep will deliver it",
                publication_id,
            )
        except Exception as exc:
            if written_to is not None and _is_missing_schema(exc):
                # The session found the tables and this store does not.
                self._report_missing_row(publication_id, written_to)
            else:
                logger.exception("after-commit dispatch failed for %s", publication_id)
        finally:
            _current_session.reset(token)

    async def wait_for_dispatch(self) -> None:
        """Await all in-flight after-commit dispatch tasks (test/shutdown aid).

        Cross-loop safe: a task in ``_inflight`` may live on a different
        event loop than the one this coroutine runs on —
        ``_schedule_after_commit_dispatch`` creates the after-commit task on
        whatever loop is running at commit time, which can be sync.py's
        persistent daemon-thread loop. Handing such a task to
        ``asyncio.gather()`` raises ("Task ... attached to a different
        loop"), so a same-loop task is gathered normally and a foreign-loop
        one is drained by polling ``task.done()`` instead — the same
        technique ``modulith.builtin.outbox.shutdown()`` uses for the retry
        task.

        A finished task is dropped here instead of waiting for the done
        callback that removes it, which its loop runs one step later: on
        Python 3.12+ ``asyncio.gather()`` over finished tasks completes
        without yielding, so waiting for that callback would spin forever
        without letting the loop run it. A task on a closed loop never
        finishes; it is dropped with a WARNING, as ``outbox.shutdown()`` drops
        a stranded retry task, and the retry sweep delivers its publication.
        """
        await asyncio.sleep(0)  # deliveries a thread handed to this loop start here
        while True:
            try:
                running: asyncio.AbstractEventLoop | None = asyncio.get_running_loop()
            except RuntimeError:
                running = None
            pending = []
            for task in list(self._inflight):
                if not task.done() and not task.get_loop().is_closed():
                    pending.append(task)
                    continue
                self._inflight.discard(task)
                if not task.done():
                    logger.warning(
                        "after-commit dispatch task %s was stranded on a closed event loop; "
                        "the retry sweep delivers its publication instead",
                        task.get_name(),
                    )
            if not pending:
                return
            same_loop = [task for task in pending if task.get_loop() is running]
            foreign_loop = [task for task in pending if task.get_loop() is not running]
            awaitables: list[Any] = []
            if same_loop:
                awaitables.append(asyncio.gather(*same_loop, return_exceptions=True))
            awaitables.extend(_poll_until_done(task) for task in foreign_loop)
            await asyncio.gather(*awaitables)

    async def dispose(self, *, timeout: float = 10.0) -> None:
        """Drain in-flight dispatches and deactivate this store.

        A delivery still running after ``timeout`` seconds is cancelled. Its
        row is released uncharged and delivered again by the next sweep. The
        thread of a ``def`` listener runs on until the listener returns, and a
        listener that swallows the cancellation is waited for here.

        Removes this store from the live-store stack — wherever it sits, so
        disposal in any order is safe (nested construct/dispose restores the
        previous store; creation-order disposal never resurrects an
        already-disposed one). When no live store remains, unregisters the
        global after-commit listener so it stops firing on every commit in the
        host application and doesn't leak across process/test lifetimes.

        Ordering hazard: dispose only after every session that publications
        were saved through has committed. A session that commits *after* the
        last store is disposed fires no after-commit dispatch (the hook is
        gone) — its committed rows are not lost (they are durable and the next
        configured store's retry sweep delivers them), but nothing is
        dispatched or logged at that commit.
        """
        drain = asyncio.ensure_future(self.wait_for_dispatch())
        finished, _ = await asyncio.wait([drain], timeout=timeout)
        stuck = [task for task in self._inflight if not task.done()]
        if stuck and not finished:
            logger.warning(
                "%d after-commit delivery(ies) did not finish before the outbox had to stop; "
                "cancelling them. Their events stay saved and are delivered again",
                len(stuck),
            )
            for task in stuck:
                _cancel_task_threadsafe(task)
        await drain
        self._disposed = True
        if self._lock_engine is not None:
            await self._lock_engine.dispose()
            self._lock_engine = None
        self._deactivate()

    def _deactivate(self) -> None:
        """Drop this store from the live-store stack and the session hooks.

        The synchronous half of ``dispose()``. It also undoes a store that
        ``outbox.configure()`` refused, where nothing was dispatched.
        """
        global _active_store, _hook_installed
        self._disposed = True
        if self in _store_stack:
            _store_stack.remove(self)
        if _active_store is self:
            _active_store = _store_stack[-1] if _store_stack else None
            if _active_store is None and _hook_installed:
                _remove_hooks()
                _hook_installed = False


# ---------------------------------------------------------------------------
# Test support
# ---------------------------------------------------------------------------


def _reset_for_testing(keep: Collection[PostgresPublicationStore] = ()) -> None:
    """Clear adapter module globals and unregister the after-commit listener.

    The stores in ``keep`` stay live, and with one of them the listener.

    ONLY for tests. The after-commit hook is registered on the global sync
    ``Session`` class, so without this it leaks across tests/process lifetime
    (the outbox plugin's own ``_reset_for_testing`` can't reach these globals).

    In-flight after-commit dispatch tasks are cancelled (best-effort,
    thread-safely — mirroring ``outbox._cancel_retry_task``) before the
    globals are cleared: an orphaned task would otherwise resume against
    already-reset outbox module state and die on a swallowed AssertionError,
    leaving its publication silently incomplete. Production code paths use
    ``dispose()``, which *drains* in-flight tasks instead.
    """
    global _active_store, _hook_installed
    for store in _store_stack:
        for task in list(store._inflight) if store not in keep else ():
            _cancel_task_threadsafe(task)
    _store_stack[:] = [store for store in _store_stack if store in keep]
    _active_store = _store_stack[-1] if _store_stack else None
    if _hook_installed and _active_store is None:
        _remove_hooks()
        _hook_installed = False


async def _poll_until_done(task: asyncio.Task[None]) -> None:
    """Wait for a foreign-loop task without awaiting it directly (that raises
    "Task ... attached to a different loop"), or until its loop closes, after
    which it never finishes. Used by ``wait_for_dispatch``."""
    while not task.done() and not task.get_loop().is_closed():
        await asyncio.sleep(0.01)


def _cancel_task_threadsafe(task: asyncio.Task[None]) -> None:
    """Request cancellation of ``task`` from any thread. Best-effort: a task
    whose loop is already closed has nothing left to cancel."""
    if task.done():
        return
    try:
        running = asyncio.get_running_loop()
    except RuntimeError:
        running = None
    if task.get_loop() is running:
        task.cancel()
    else:
        try:
            task.get_loop().call_soon_threadsafe(task.cancel)
        except RuntimeError:
            pass  # the task's loop is already closed


__all__ = [
    "Base",
    "EventPublicationArchiveRow",
    "EventPublicationRow",
    "PostgresPublicationStore",
    "bind_session",
    "unbind_session",
]
