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
import contextlib
import functools
import inspect
import json
import logging
import os
import platform
import re
import threading
import time
import weakref
from collections.abc import AsyncIterator, Awaitable, Collection, Iterator, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any, cast
from uuid import UUID, uuid4

try:
    # Module-level (not lazy like the broker adapters' in-__init__ imports):
    # the ORM schema classes below need SQLAlchemy at import time. Guarded so
    # a base install fails with the actionable extra, not a bare ModuleNotFound.
    from sqlalchemy import (
        DDL,
        Boolean,
        ColumnElement,
        CursorResult,
        DateTime,
        Index,
        Integer,
        LargeBinary,
        String,
        Text,
        TypeDecorator,
        Uuid,
        and_,
        bindparam,
        case,
        delete,
        false,
        func,
        literal,
        literal_column,
        or_,
        select,
        text,
        tuple_,
        type_coerce,
        update,
    )
    from sqlalchemy import __version__ as sqlalchemy_version
    from sqlalchemy import event as sa_event
    from sqlalchemy import inspect as sa_inspect
    from sqlalchemy.dialects import sqlite as sqlite_dialect
    from sqlalchemy.dialects.mysql import DATETIME as MySQLDateTime
    from sqlalchemy.dialects.mysql import LONGBLOB as MySQLLongBlob
    from sqlalchemy.dialects.sqlite import DATETIME as SQLiteDateTime
    from sqlalchemy.engine import Engine

    try:  # private; a release without it gets _missing_loop_pool_internal's WARNING
        from sqlalchemy.engine.base import OptionEngine
    except ImportError:
        OptionEngine = None  # type: ignore[assignment,misc]
    from sqlalchemy.exc import DBAPIError, DisconnectionError, InvalidatePoolError
    from sqlalchemy.exc import TimeoutError as PoolTimeoutError
    from sqlalchemy.ext.asyncio import (
        AsyncConnection,
        AsyncEngine,
        AsyncSession,
        async_scoped_session,
        async_sessionmaker,
    )
    from sqlalchemy.orm import (
        DeclarativeBase,
        Mapped,
        Session,
        mapped_column,
        object_session,
        scoped_session,
    )
    from sqlalchemy.pool import AsyncAdaptedQueuePool, Pool, SingletonThreadPool, StaticPool
except ImportError as exc:  # pragma: no cover — exercised in a subprocess test
    raise ImportError(
        "modulith.adapters.postgres_outbox requires SQLAlchemy (async). "
        "Install the extra: pip install 'modupy[postgres]'"
    ) from exc

from modulith import EventPublication
from modulith._claims import BROKER_ROUTE_LISTENER_PREFIX, LockConnectionTimeout
from modulith._error_text import masked_url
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


# The form the store, and SQLite's CURRENT_TIMESTAMP, write a timestamp in.
_SQLITE_TIMESTAMP_FORM = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,6})?"
)
_SQLITE_TIMESTAMP_GLOB = (
    "[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9] [0-9][0-9]:[0-9][0-9]:[0-9][0-9]"
)


class _SQLiteTimestamp(SQLiteDateTime):
    """SQLite's DATETIME, except that a stored value that is not a real date
    and time in ``_SQLITE_TIMESTAMP_FORM`` (a number, a blob, or other text
    another writer stored) reads back as itself, and ``_aware`` reads it as
    unset; ``_readable`` applies the same rule in SQL. Parsing it raised
    inside the fetch, failing every sweep's read of the batch the row sorts
    into."""

    def result_processor(self, dialect: Any, coltype: object) -> Any:
        def process(value: Any) -> Any:
            # Hour 24 is no reading on any version, as in ``_readable``: Python
            # 3.14 takes "24:00:00" for the next midnight, earlier ones refuse it.
            if (
                isinstance(value, str)
                and _SQLITE_TIMESTAMP_FORM.fullmatch(value)
                and value[11:13] < "24"
            ):
                try:
                    return datetime.fromisoformat(value)
                except ValueError:
                    pass
            return value

        return process


# The instants a Python datetime holds, less a day at each end: psycopg reads
# a timestamptz in the session's time zone, which can carry an instant near
# either end out of that range.
_PG_READABLE_FROM = literal_column("TIMESTAMPTZ '0001-01-02 00:00:00+00'", DateTime())
_PG_READABLE_UNTIL = literal_column("TIMESTAMPTZ '9999-12-31 00:00:00+00'", DateTime())


class _PostgresTimestamp(TypeDecorator[datetime]):
    """Postgres's TIMESTAMPTZ, except that a stored value outside
    ``_PG_READABLE_FROM``..``_PG_READABLE_UNTIL`` (``infinity`` and
    ``-infinity`` included) reads back as NULL, and ``_aware`` reads it as
    unset. The driver raised decoding it inside the fetch, failing every
    sweep's read of the batch the row sorts into. Only selected columns are
    mapped; filters and ordering compare the stored value."""

    impl = DateTime(timezone=True)
    cache_ok = True

    def column_expression(self, colexpr: ColumnElement[datetime]) -> ColumnElement[datetime]:
        return _readable(colexpr, "postgresql")  # type: ignore[no-any-return]


# A bare MySQL/MariaDB DATETIME keeps whole seconds and rounds the fraction,
# which shifts a lease or backoff stamp by up to half a second. The broker
# tables use the same variant; migration 0009 alters outbox tables created
# without it.
_TIMESTAMP = (
    DateTime(timezone=True)
    .with_variant(MySQLDateTime(fsp=6), "mysql", "mariadb")
    .with_variant(_SQLiteTimestamp(timezone=True), "sqlite")  # type: ignore[no-untyped-call]
    .with_variant(_PostgresTimestamp(), "postgresql")
)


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

# Drivers whose connections are bound to the event loop that opened them.
# Using one from another thread's loop races that loop's transport; asyncpg's
# C protocol can crash the interpreter (SIGSEGV) instead of raising.
_LOOP_BOUND_DRIVERS = frozenset({"asyncpg", "aiomysql", "asyncmy"})

# How long a call to a Postgres or MySQL server may go unanswered before it
# fails with TimeoutError, as in the database broker. The drivers have no limit
# of their own, so a connection that died without closing would hold the retry
# loop, or a delivery, for good.
_ANSWER_TIMEOUT_S = 60.0
# A sweep reads tables of any size, and a slow one must finish in the end: each
# one cut off doubles the limit of the next, up to this many times the limit.
_SWEEP_TIMEOUT_FACTOR = 10.0
# The same for what a shutdown waits for: closing a pool, and a cancelled call.
# Up to four of them follow the outbox's 10 s grace period, and a supervisor
# usually kills after 30 s.
_CLOSE_TIMEOUT_S = 3.0

# How many ids ``purge_completed`` reads at a time, how many rows it deletes per
# transaction, and per statement: SQLite before 3.32 takes at most 999 parameters.
_PURGE_PAGE = 50_000
_PURGE_BATCH = 5_000
_PURGE_IDS = 500

# record.info key: the pool handed this connection out before, so a pre-ping
# pool pings it the next time (see PostgresPublicationStore._keep_to_own_loop).
_HANDED_OUT = "modulith_handed_out"

# Driver connection classes already warned about for having no ``_loop``.
_loopless_drivers: set[type] = set()


def _missing_pre_ping_internal(pool: Any) -> str | None:
    """The first SQLAlchemy internal the store's own pre-ping needs that this
    release lacks, or None: every release from 2.0.0 to 2.1.8 has both."""
    from sqlalchemy.pool import base

    if not hasattr(pool, "_pre_ping"):
        return "Pool._pre_ping"
    if not hasattr(getattr(base, "_ConnectionRecord", None), "fresh"):
        return "sqlalchemy.pool.base._ConnectionRecord.fresh"
    return None


def _idle_records(pool: Any) -> list[Any] | None:
    """The records of the connections idle in ``pool``, or None where the store
    cannot reach them: an ``AsyncAdaptedQueuePool`` keeps them in the asyncio
    queue it makes at its first check-in, a ``NullPool`` keeps none, and a
    ``StaticPool``, ``AssertionPool`` or ``SingletonThreadPool`` keeps its one
    connection (per thread) from its first checkout on, idle or in use."""
    from sqlalchemy.pool import (
        AssertionPool,
        AsyncAdaptedQueuePool,
        NullPool,
        SingletonThreadPool,
        StaticPool,
    )

    if isinstance(pool, NullPool):
        return []
    try:
        if isinstance(pool, AsyncAdaptedQueuePool):
            queue = vars(pool._pool).get("_queue")
            return [] if queue is None else list(queue._queue)
        if isinstance(pool, (StaticPool, AssertionPool)):
            record = vars(pool).get("connection" if isinstance(pool, StaticPool) else "_conn")
            return [] if record is None else [record]
        if isinstance(pool, SingletonThreadPool):
            return list(pool._all_conns)
    except (AttributeError, TypeError):
        pass
    return None


def _wait_queue_loop(pool: Any) -> asyncio.AbstractEventLoop | None:
    """The loop an ``AsyncAdaptedQueuePool``'s wait queue is bound to: the
    first one that waited for a free connection, or None while none has."""
    try:
        queue = vars(pool._pool).get("_queue")
        return None if queue is None else cast(asyncio.AbstractEventLoop | None, queue._loop)
    except (AttributeError, TypeError):
        return None


def _other_loop(dbapi_connection: Any) -> asyncio.AbstractEventLoop | None:
    """The loop a loop-bound driver's connection belongs to, when that is not
    the running loop. asyncpg, aiomysql and asyncmy connections keep that loop
    as ``_loop``; a driver release without it gets a WARNING, once."""
    driver_connection = getattr(dbapi_connection, "driver_connection", None)
    loop = getattr(driver_connection, "_loop", None)
    if loop is None:
        kind = type(driver_connection)
        if driver_connection is not None and not hasattr(driver_connection, "_loop"):
            if kind not in _loopless_drivers:
                _loopless_drivers.add(kind)
                logger.warning(
                    "%s.%s connections have no _loop, so the outbox store cannot tell "
                    "which event loop opened one: the pool hands any of them to a call "
                    "from any loop",
                    kind.__module__,
                    kind.__qualname__,
                )
        return None
    try:
        running = asyncio.get_running_loop()
    except RuntimeError:
        running = None
    return None if loop is running else cast(asyncio.AbstractEventLoop, loop)


class _ClosedOnItsLoop:
    """Stands in for a connection of another loop, so the pool closes this
    instead (see PostgresPublicationStore._close_on_its_loop)."""

    def close(self) -> None:
        pass

    def terminate(self) -> None:
        pass


def _terminate(dialect: Any, dbapi_connection: Any) -> None:
    try:
        dialect.do_terminate(dbapi_connection)
    except Exception:
        logger.debug("closing a connection on its own event loop failed", exc_info=True)


if OptionEngine is not None:

    class _OwnPoolEngine(OptionEngine):
        """An engine's dialect, URL, events and execution options over a pool
        of its own; a plain ``OptionEngine`` uses the engine's pool."""

        pool = cast(Pool, None)  # set per instance, in place of the engine's


def _missing_loop_pool_internal(pool: Any) -> str | None:
    """The first internal the pools of other loops (see ``_LoopPools``) need
    that this SQLAlchemy or Python release lacks, or None: SQLAlchemy 2.0.0
    to 2.1.8 on Python 3.11 to 3.14 have them all."""
    if OptionEngine is None:
        return "sqlalchemy.engine.base.OptionEngine"
    try:
        inspect.signature(_OwnPoolEngine).bind(pool, {})
    except TypeError:
        return "OptionEngine(proxied, execution_options)"
    queue = getattr(pool, "_pool", None)
    if queue is None:
        return "sqlalchemy.pool.QueuePool._pool"
    if not hasattr(type(queue), "_queue"):
        return "sqlalchemy.util.queue.AsyncAdaptedQueue._queue"
    try:  # read as _wait_queue_loop and _idle_records read it
        made = vars(queue).get("_queue", asyncio.Queue)
    except TypeError:  # a type that keeps no __dict__
        return "sqlalchemy.util.queue.AsyncAdaptedQueue.__dict__"
    if not hasattr(made, "_loop"):
        return "asyncio.Queue._loop"
    return None


def _deliveries_at_once(pool: Any) -> int:
    """How many after-commit deliveries an event loop runs at a time: two thirds
    of the connections ``pool`` can open, so that they leave the application the
    rest. A pool that sets no limit counts as SQLAlchemy's default of 15."""
    connections = 0
    if isinstance(pool, AsyncAdaptedQueuePool):
        with contextlib.suppress(AttributeError):  # a release that keeps it elsewhere
            if pool.size() and pool._max_overflow >= 0:
                connections = pool.size() + pool._max_overflow
    return max(1, (connections or 15) * 2 // 3)


def _lock_engine_of(sync_engine: Engine) -> AsyncEngine:
    """An engine over a pool of the same settings as ``sync_engine``'s, for
    advisory-lock connections held across a dispatch."""
    return AsyncEngine(Engine(sync_engine.pool.recreate(), sync_engine.dialect, sync_engine.url))


def _session_options(engine: AsyncEngine) -> dict[str, Any]:
    """Execution options of the store's own sessions. They take rows by locks
    and conditional UPDATEs, so on a Postgres engine set to SERIALIZABLE they
    would only fail one another; the application's sessions keep its level."""
    if engine.dialect.name != "postgresql":
        return {}
    return {"isolation_level": "READ COMMITTED"}


async def _close_engine(engine: AsyncEngine) -> None:
    """``engine.dispose()``, without letting a server that stopped answering hold
    up a shutdown: asyncpg waits for an answer to close even an idle connection."""
    from modulith.adapters.db_broker import _terminate_idle_connections

    pool = engine.sync_engine.pool
    try:
        async with asyncio.timeout(_CLOSE_TIMEOUT_S):
            await engine.dispose()
    except TimeoutError:
        _terminate_idle_connections(pool, engine.dialect)
        logger.warning(
            "closed the outbox's connections to %s by dropping them: the database did not "
            "answer within %gs",
            masked_url(engine.url),
            _CLOSE_TIMEOUT_S,
        )


class _LoopPools:
    """The pools of a store's calls from one more event loop, see
    ``PostgresPublicationStore._pools_of_this_loop``."""

    def __init__(self, engine: AsyncEngine) -> None:
        self._sync_engine = engine.sync_engine
        copy = _OwnPoolEngine(self._sync_engine, _session_options(engine))
        copy.pool = self._sync_engine.pool.recreate()
        self.engine = AsyncEngine(copy)
        self.sessionmaker = async_sessionmaker(self.engine, expire_on_commit=False)
        self._lock_engine: AsyncEngine | None = None

    def lock_engine(self) -> AsyncEngine:
        if self._lock_engine is None:
            self._lock_engine = _lock_engine_of(self._sync_engine)
        return self._lock_engine

    def _engines(self) -> list[AsyncEngine]:
        return [e for e in (self.engine, self._lock_engine) if e is not None]

    def movable(self) -> bool:
        """Whether another loop can take these pools over once theirs is
        closed: none of their connections is checked out, and no loop ever
        waited on their queues, which would bind them to that loop."""
        pools = [cast(Any, engine.sync_engine.pool) for engine in self._engines()]
        return all(p.checkedout() == 0 and _wait_queue_loop(p) is None for p in pools)

    async def dispose(self) -> None:
        """Close the idle connections, each on its own loop (see
        ``PostgresPublicationStore._close_on_its_loop``)."""
        for engine in self._engines():
            await _close_engine(engine)

    def terminate_idle(self) -> None:
        """Free what the idle connections of a closed loop's pools hold."""
        from modulith.adapters.db_broker import _terminate_idle_connections

        for engine in self._engines():
            # On a thread with no event loop, as the database broker does.
            terminator = threading.Thread(
                target=_terminate_idle_connections,
                args=(engine.sync_engine.pool, engine.sync_engine.dialect),
                name="modulith-outbox-closed-loop",
            )
            terminator.start()
            terminator.join()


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
        # The store may have installed its hooks after these savepoints
        # opened. All of them predate this session's first queued row.
        transaction = session.get_nested_transaction()
        while transaction is not None and transaction.nested:
            info.setdefault(_SAVEPOINT_MARKS, {}).setdefault(transaction, 0)
            transaction = transaction.parent
        # A closed session accepts add() and opens a transaction that nothing
        # ends when the session is dropped, so no session event reports the loss.
        info[_DROPPED_SESSION_GUARD] = weakref.finalize(
            session, _warn_dropped_with_session, pending, types
        )
        # SQLAlchemy has no event for expunge_all(), and the one it fires for
        # each evicted object comes when the session has forgotten its changes.
        vars(session)["expunge_all"] = functools.partial(_expunge_all, weakref.ref(session))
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
    return bool(sa_inspect(row).transient)


def _schedule_after_commit_dispatch(session: Session) -> None:
    """Sync after-commit callback: schedule dispatch of queued publications.

    Pops the pending ids queued by ``save``. Each is dispatched as a scheduled
    task, a few at a time — fire-and-forget; the retry loop is the safety net
    if a task is lost. The tasks run on the committing loop, or, for a sync
    session committing in a thread without one, on the retry loop's.

    The limit counts all deliveries of an event loop, because they share its
    connections with the application. A listener's commit only schedules
    deliveries, so it does not wait for the place its listener holds.

    SQLAlchemy also fires after_commit when a SAVEPOINT is released. Nothing
    is committed then, so the queue is left for the enclosing commit.
    """
    if (savepoint := session.get_nested_transaction()) is not None:
        session.info.get(_SAVEPOINT_MARKS, {}).pop(savepoint, None)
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
    try:
        running = asyncio.get_running_loop()
    except RuntimeError:
        running = None
    loop = running or outbox._running_retry_loop()
    if loop is None:
        logger.warning(
            "after_commit fired without a running loop and no retry loop is running; "
            "%d publication(s) stay saved until one is. Call outbox.start() in the "
            "server's lifespan",
            len(pending),
        )
        return

    written_to = store._written_database(session)
    handoff = object()
    with store._dispatch_lock:
        if store._dispatch_closed or (outbox._store is store and outbox._shut_down):
            # Shutdown has closed admission. The sweep on restart owns these rows.
            return
        store._handoffs[handoff] = loop

    def start() -> None:
        # Task factories can run application code or start a coroutine eagerly.
        # Keep them outside the lock and only open the gate once tasks are tracked.
        ready = asyncio.Event()

        async def deliver(publication_id: UUID, slots: asyncio.Semaphore) -> None:
            await ready.wait()
            async with slots:
                if written_to is not None:
                    store._written_to[publication_id] = written_to
                await store._dispatch_after_commit(publication_id)

        try:
            with store._dispatch_lock:
                if handoff not in store._handoffs:
                    return
                slots = store._delivery_slots.get(loop)
                if slots is None:
                    slots = store._delivery_slots[loop] = asyncio.Semaphore(
                        store._deliveries_at_once
                    )
            for publication_id in pending:
                task = loop.create_task(deliver(publication_id, slots))
                with store._dispatch_lock:
                    revoked = handoff not in store._handoffs
                    if not revoked:
                        store._inflight.add(task)
                if revoked:
                    task.cancel()
                    return
                task.add_done_callback(store._delivery_done)
        finally:
            with store._dispatch_lock:
                admitted = store._handoffs.pop(handoff, None) is not None
            if admitted:
                ready.set()

    if running is not None:
        start()
        return
    try:
        loop.call_soon_threadsafe(start)
    except BaseException:
        with store._dispatch_lock:
            store._handoffs.pop(handoff, None)
        raise


_SAVEPOINT_MARKS = "_modulith_savepoint_marks"
_SQLITE_LOCKS = "_modulith_sqlite_locks"
_sqlite_owners: weakref.WeakValueDictionary[Pool, asyncio.Task[Any]] = weakref.WeakValueDictionary()


def _check_sqlite_owner(pool: Pool) -> None:
    if _sqlite_owners.get(pool) is asyncio.current_task():
        raise RuntimeError(
            "Finish the bound SQLite transaction before opening another transaction "
            "on the same single-connection pool."
        )


def _sqlite_pool_lock(pool: Pool) -> asyncio.Lock:
    from .db_broker import _sqlite_static_locks

    _check_sqlite_owner(pool)
    return _sqlite_static_locks.setdefault(pool, asyncio.Lock())


async def _hold_sqlite_pool(session: Session, pool: Pool) -> None:
    """Keep the single connection until the outer transaction has checked it in."""
    held = session.info.setdefault(_SQLITE_LOCKS, {})
    if pool in held:
        return
    lock = _sqlite_pool_lock(pool)
    task = asyncio.current_task()
    assert task is not None
    await lock.acquire()
    _sqlite_owners[pool] = task

    def release() -> None:
        _sqlite_owners.pop(pool, None)
        lock.release()

    held[pool] = weakref.finalize(session, release)


def _bound_sync_session() -> Any:
    """Resolve a scoped proxy in its current scope without creating a new session."""
    session = _bound_session()
    if isinstance(session, (async_scoped_session, scoped_session)):
        if not session.registry.has():
            return None
        session = session()
    return getattr(session, "sync_session", session)


def _protect_sqlite_transaction(session: Session, transaction: Any, connection: Any) -> None:
    """Take the store's lock before the application's first statement, even before publish."""
    if transaction.parent is not None or connection.dialect.name != "sqlite":
        return
    pool = connection.engine.pool
    if not connection.dialect.is_async or not isinstance(pool, (StaticPool, SingletonThreadPool)):
        return
    bound = _bound_sync_session()
    if "_modulith_pending" not in session.info and session.info is not getattr(bound, "info", None):
        return
    connection.connection.dbapi_connection.run_async(lambda _: _hold_sqlite_pool(session, pool))


def _transaction_connections(session: Any) -> Collection[Any]:
    # SQLAlchemy 2.1.7 exposed the transaction's connections publicly.
    # Older releases keep them as keys of _connections.
    root = session.get_transaction()
    return getattr(root, "connections", getattr(root, "_connections", ()))


def _begin_sqlite_outer_transaction(connection: Any, name: str | None) -> None:
    """A first SAVEPOINT must not become SQLite's outermost transaction.

    Legacy sqlite3 and aiosqlite defer BEGIN until the first DML statement.
    RELEASE would then commit a savepoint's writes ahead of the bound
    session's commit. Respect a BEGIN issued by the driver or the application.
    """
    if connection.dialect.name != "sqlite":
        return
    session = _bound_sync_session()
    if not hasattr(session, "get_transaction"):
        return
    # This engine event also sees unrelated connections used inside the bound block.
    if connection not in _transaction_connections(session):
        return
    if not connection.connection.driver_connection.in_transaction:
        connection.exec_driver_sql("BEGIN")


def _mark_savepoint_start(session: Session, transaction: Any) -> None:
    """Record how many ids are queued when a SAVEPOINT begins.

    The queue is flat, so its length at that moment separates the enclosing
    transaction's ids from the SAVEPOINT's own.
    """
    if not transaction.nested:
        return
    session.info.setdefault(_SAVEPOINT_MARKS, {})[transaction] = len(
        session.info.get("_modulith_pending", ())
    )


def _end_savepoint(session: Session, transaction: Any) -> None:
    """Forget rows of a SAVEPOINT that ended without being released.

    after_commit removes the mark on release. A rollback or an explicit
    close leaves it behind. Only rollback emits after_soft_rollback, and
    close can leave unflushed rows in session.new.
    """
    mark = session.info.get(_SAVEPOINT_MARKS, {}).pop(transaction, None)
    pending = session.info.get("_modulith_pending")
    if mark is None or not pending:
        return
    types = session.info.get("_modulith_pending_types", {})
    unflushed = session.info.get(_UNFLUSHED_ROWS, {})
    expunged = session.info.get(_EXPUNGED_WITH, {})
    for publication_id in pending[mark:]:
        types.pop(publication_id, None)
        expunged.pop(publication_id, None)
        row = unflushed.pop(publication_id, None)
        if row is not None and row in session:
            session.expunge(row)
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

    A flush runs in its own inner transaction, which ends before the root
    commits. A SAVEPOINT affects only the suffix queued since it opened.
    """
    if transaction.nested:
        _end_savepoint(session, transaction)
        return
    if transaction.parent is not None:
        return
    for release in session.info.pop(_SQLITE_LOCKS, {}).values():
        release()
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
    (Session, "after_begin", _protect_sqlite_transaction),
    (Session, "after_flush_postexec", _forget_flushed_rows),
    (Session, "before_commit", _readd_expunged_rows),
    (Session, "after_commit", _schedule_after_commit_dispatch),
    (Session, "after_transaction_create", _mark_savepoint_start),
    (Session, "after_transaction_end", _discard_uncommitted_pending),
    (Engine, "savepoint", _begin_sqlite_outer_transaction),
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


def _aware(value: Any) -> datetime | None:
    """Normalize a possibly-naive timestamp (SQLite loses tz) to UTC-aware.

    A value that is not a datetime reads as None, so the row is retried as if
    never attempted rather than raising in every sweep that reads it: MySQL
    hands back a zero date (stored under a relaxed ``sql_mode``) as text, and
    ``_SQLiteTimestamp`` passes through what it does not read as a timestamp.
    ``_readable`` reads the same values as NULL in the sweep's SQL."""
    if not isinstance(value, datetime):
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value


def _stored_count(value: Any) -> int:
    """A stored attempt count as an int; 0 when it is not a non-negative one
    (text or a real another writer stored on SQLite, or a negative count), as
    ``_aware`` reads an unparseable timestamp, and as ``_counted`` reads it in
    SQL. The row's next failure stores a real count."""
    return value if isinstance(value, int) and value >= 0 else 0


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
        event_type=_stored_text(row.event_type),
        listener=_stored_text(row.listener),
        published_at=_aware(row.published_at),
        completed_at=_aware(row.completed_at),
        attempt_count=_stored_count(row.attempt_count),
        last_error=_stored_text(row.last_error),
        last_attempt_at=_aware(row.last_attempt_at),
        trace_context=_stored_trace_context(row.trace_context),
        is_dead_lettered=isinstance(row, EventPublicationRow) and row.is_dead_lettered,
    )


def _stored_text(value: Any) -> Any:
    """A text column's value as ``str``. SQLite keeps bytes another writer
    stored (a BLOB) as bytes, which raised inside the sweep and blocked every
    row; they are decoded with undecodable bytes escaped, so the row reads as
    an unknown listener or event type and fails like any other."""
    return value.decode("utf-8", "backslashreplace") if isinstance(value, bytes) else value


def _stored_trace_context(text: str | None) -> dict[str, str] | None:
    """The row's stored trace carrier; None when it is missing or not a JSON
    object.

    Another writer or a corrupted value must not fail the read: it would
    raise inside the sweep's claim and block every row, as the broker's
    unreadable headers do not."""
    if text is None:
        return None
    try:
        carrier = json.loads(text)
    except ValueError:
        return None
    return carrier if isinstance(carrier, dict) else None


def _hosted_rows(
    listeners: Collection[str], listener_filter: outbox._ListenerFilter | None = None
) -> Any:
    """Match the worker's bindings before a row occupies a slot or incurs a charge."""
    listener = EventPublicationRow.listener
    event = EventPublicationRow.event_type
    hosted: ColumnElement[bool]
    if listener_filter is None:
        hosted = listener.in_(listeners)
    else:
        # Only a current id can establish ownership of an unregistered event.
        # Let dispatch record its allowlist failure. An alias alone cannot.
        hosted = or_(
            tuple_(event, listener).in_(listener_filter.bindings),
            and_(event.not_in(listener_filter.registered), listener.in_(listener_filter.current)),
        )
    return or_(
        hosted,
        listener.startswith(BROKER_ROUTE_LISTENER_PREFIX, autoescape=True),
    )


def _readable(column: Any, dialect: str) -> Any:
    """``column``'s stored timestamp where the store reads it as one, else
    NULL, as ``_aware`` reads it as unset: on SQLite what ``_SQLiteTimestamp``
    parses, on MySQL a real date (the driver hands back any other as text),
    on Postgres what ``_PostgresTimestamp`` selects."""
    if dialect == "sqlite":
        whole = func.substr(column, 1, 19)
        readable = and_(
            func.typeof(column) == "text",
            or_(
                column.op("GLOB")(_SQLITE_TIMESTAMP_GLOB),
                and_(
                    column.op("GLOB")(_SQLITE_TIMESTAMP_GLOB + ".[0-9]*"),
                    func.length(column) <= 26,
                    ~func.substr(column, 21).op("GLOB")("*[^0-9]*"),
                ),
            ),
            # SQLite's datetime() keeps year 0, which Python rejects. Given a
            # modifier it rolls hour 24 and an impossible day into the next
            # day or month, so neither reads back as itself; without one
            # SQLite 3.46 rolls them too, but 3.37 keeps them.
            func.substr(column, 1, 4) != "0000",
            func.datetime(whole, "+0 days") == whole,
        )
    elif dialect in ("mysql", "mariadb"):
        readable = and_(
            func.year(column) > 0,
            func.month(column) > 0,
            func.day(column) > 0,
            func.day(column) <= func.day(func.last_day(column)),
        )
    elif dialect == "postgresql":
        readable = column.between(_PG_READABLE_FROM, _PG_READABLE_UNTIL)
    else:
        return column
    return case((readable, column))


def _counted(column: Any, dialect: str) -> Any:
    """``column``'s stored attempt count, or 0 where ``_stored_count`` reads 0."""
    valid = column >= 0
    if dialect == "sqlite":
        valid = and_(func.typeof(column) == "integer", valid)
    return case((valid, column), else_=0)


# SQLite uses a partial index only for a query that spells the values of the
# index's WHERE clause, not one that binds them, so the last query of a listing
# and revision 0010's index over the rows it reads share this text.
_SQLITE_UNSET_PUBLISHED = str(
    _readable(EventPublicationRow.published_at, "sqlite")
    .is_(None)
    .compile(dialect=sqlite_dialect.dialect(), compile_kwargs={"literal_binds": True})
)
# SQLite's idx_pending holds every row, so ``create_all`` makes revision 0010's
# partial indexes over the incomplete rows with the table there. They are not
# declared on the table: Alembic's autogenerate ignores ``ddl_if`` and would
# propose them to an application on any database.
for _sqlite_index in (
    "ix_event_publications_sqlite_pending ON %(table)s (is_dead_lettered, published_at)"
    " WHERE completed_at IS NULL",
    "ix_event_publications_sqlite_unset ON %(table)s (is_dead_lettered, id)"
    f" WHERE completed_at IS NULL AND {_SQLITE_UNSET_PUBLISHED}",
):
    sa_event.listen(
        EventPublicationRow.__table__,
        "after_create",
        DDL(f"CREATE INDEX {_sqlite_index}").execute_if(dialect="sqlite"),  # type: ignore[no-untyped-call]
    )


def _published_by(cutoff: datetime, dialect: str) -> Any:
    """Rows published at or before ``cutoff``, and rows whose publish time
    reads as unset: their age is unknown, so nothing holds them back. Each
    branch bounds ``published_at``, so SQLite still reads both from
    ``idx_pending``."""
    return or_(
        EventPublicationRow.published_at <= cutoff,
        and_(
            EventPublicationRow.published_at > cutoff,
            _readable(EventPublicationRow.published_at, dialect).is_(None),
        ),
    )


def _due_rows(
    backoff_seconds: Sequence[float], dead_after: int, now: datetime, dialect: str
) -> Any:
    """Rows past their retry backoff. A row attempted ``k`` times waits
    ``backoff_seconds[k - 1]`` after its last attempt (or its publish), the
    last entry covering every higher count; a never-attempted row is due, and
    so is one with neither time. A stored value the store reads as unset is
    unset here too (``_readable``, ``_counted``), so a row is due exactly
    when ``outbox._backoff_elapsed`` says so. One with ``dead_after`` attempts,
    which a lowered limit leaves unflagged, is due at once, for the sweep to
    dead-letter it."""
    anchor = func.coalesce(
        _readable(EventPublicationRow.last_attempt_at, dialect),
        _readable(EventPublicationRow.published_at, dialect),
    )
    attempts = _counted(EventPublicationRow.attempt_count, dialect)
    *counted, rest = backoff_seconds
    return or_(
        attempts == 0,
        attempts >= dead_after,
        anchor.is_(None),
        *(
            and_(attempts == k, anchor <= now - timedelta(seconds=wait))
            for k, wait in enumerate(counted, start=1)
        ),
        and_(attempts > len(counted), anchor <= now - timedelta(seconds=rest)),
    )


def _unleased(now: Any, dialect: str) -> Any:
    """Rows no live lease holds: never claimed, released, lapsed by ``now``,
    or holding a lease expiry the store reads as unset (``_readable``), which
    no claimer wrote."""
    return or_(
        EventPublicationRow.claim_until.is_(None),
        EventPublicationRow.claim_until <= now,
        _readable(EventPublicationRow.claim_until, dialect).is_(None),
    )


def _after_page(after_at: datetime, after_id: UUID, dialect: str) -> Any:
    """Rows after ``(after_at, after_id)`` in ``(published_at, id)`` order.

    On SQLite another writer can store an instant in a shorter form than the
    store's (no fraction, or fewer than six digits), whose text compares below
    the store's form of the same instant: there the instant's rows are found
    by ``_sqlite_at``, and a later instant's text compares above it in every
    form."""
    stored = _to_utc(after_at)
    column = EventPublicationRow.published_at
    if dialect != "sqlite":
        return or_(column > stored, and_(column == stored, EventPublicationRow.id > after_id))
    assert stored is not None
    return and_(
        _sqlite_at(stored, column),
        or_(column > stored, EventPublicationRow.id > after_id),
    )


def _sqlite_at(when: datetime, column: Any) -> Any:
    """On SQLite, rows whose readable publish time is the instant ``when`` or
    later: its text is past the start of ``when``'s second (an index range),
    and padded to six fractional digits it is the store's form of ``when`` or
    later."""
    full = when.strftime("%Y-%m-%d %H:%M:%S.%f")
    fraction = func.substr(func.substr(column, 21, type_=String).concat("000000"), 1, 6)
    padded = func.substr(column, 1, 19, type_=String).concat(".").concat(fraction)
    return and_(type_coerce(column, String) >= full[:19], padded >= full)


def _owned_claim(publication_id: UUID, token: str) -> ColumnElement[bool]:
    return and_(
        EventPublicationRow.id == publication_id,
        EventPublicationRow.claim_token == token,
        EventPublicationRow.completed_at.is_(None),
    )


async def _move_to_archive(
    s: AsyncSession, row: EventPublicationRow, *, token: str | None = None
) -> bool:
    """Delete a delivered row and copy it to the archive table; the caller
    commits. The delete runs first and gates the copy: a peer archiving the
    same row at the same moment (two ``claim_strategy="none"`` sweepers)
    waits on it, then deletes nothing and copies nothing, instead of failing
    on the archive's primary key. An id already archived keeps its first
    record, so a row brought back after it was archived still completes
    instead of failing there and being redelivered."""
    condition = EventPublicationRow.id == row.id if token is None else _owned_claim(row.id, token)
    deleted = await s.execute(delete(EventPublicationRow).where(condition))
    if not cast(CursorResult[Any], deleted).rowcount:
        return False
    if await s.get(EventPublicationArchiveRow, row.id) is None:
        completed_at = datetime.now(UTC)
        s.add(
            EventPublicationArchiveRow(
                id=row.id,
                event_type=row.event_type,
                payload=row.payload,
                listener=row.listener,
                # A stored publish time that is not one is archived as the completion time.
                published_at=_aware(row.published_at) or completed_at,
                completed_at=completed_at,
                attempt_count=row.attempt_count,
                last_error=row.last_error,
                last_attempt_at=_aware(row.last_attempt_at),
                trace_context=row.trace_context,
            )
        )
    return True


_INTERRUPTED_DELIVERY = "delivery interrupted: its claim lapsed before the listener finished"

# One try plus two retries of the claim transaction after a MySQL deadlock.
_CLAIM_DEADLOCK_ATTEMPTS = 3
_MYSQL_DEADLOCK_ERROR = 1213
# What a MySQL-family server too old for SKIP LOCKED answers: a syntax error, or
# "not supported yet".
_MYSQL_NO_SKIP_LOCKED_ERRORS = frozenset({1064, 1235})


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


def _purge_cutoff(older_than: timedelta) -> datetime:
    """The latest completion time a purge of ``older_than`` removes."""
    try:
        return datetime.now(UTC) - older_than
    except OverflowError:
        return (datetime.min if older_than > timedelta(0) else datetime.max).replace(tzinfo=UTC)


def _mysql_error(exc: DBAPIError) -> Any:
    return exc.orig.args[0] if exc.orig and exc.orig.args else None


@functools.cache
def _claim_statement(dialect: str, first_claim: bool, columns: tuple[str, ...]) -> Any:
    """The UPDATE of ``_try_claim_row``, built once: building it for each
    delivery took about a fifth of the delivery's Python calls."""
    token = EventPublicationRow.claim_token
    return (
        update(EventPublicationRow)
        .where(
            EventPublicationRow.id == bindparam("row_id"),
            EventPublicationRow.completed_at.is_(None),
            EventPublicationRow.is_dead_lettered.is_(False),
            _unleased(bindparam("now"), dialect),
            token.is_(None) if first_claim else token == bindparam("previous_token"),
        )
        .values({column: bindparam(f"new_{column}") for column in columns})
        .execution_options(synchronize_session=False)
    )


async def _try_claim_row(
    s: AsyncSession,
    publication_id: UUID,
    *,
    previous_token: str | None,
    now: datetime,
    dialect: str,
    values: dict[str, Any],
) -> bool:
    """Write ``values`` to one row with a conditional UPDATE that re-checks it
    is still claimable as the caller read it: incomplete, not dead-lettered,
    no live lease (``_unleased``), and still carrying ``previous_token`` (None
    for a row never claimed or released since). Only a rowcount of 1 counts;
    the caller commits."""
    params = {"row_id": publication_id, "now": now}
    if previous_token is not None:
        params["previous_token"] = previous_token
    params.update((f"new_{column}", value) for column, value in values.items())
    result = await s.execute(
        _claim_statement(dialect, previous_token is None, tuple(values)), params
    )
    return cast(CursorResult[Any], result).rowcount == 1


def _log_interrupted_deliveries(charged: list[EventPublication]) -> None:
    for pub in charged:
        if pub.is_dead_lettered:
            outbox._log_dead_lettered(pub)
        else:
            logger.warning(
                "publication %s: %s; recorded as attempt %d (event %s, listener %s)",
                pub.id,
                _INTERRUPTED_DELIVERY,
                pub.attempt_count,
                pub.event_type,
                pub.listener,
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
        self._sessionmaker = async_sessionmaker(
            engine.execution_options(**_session_options(engine)), expire_on_commit=False
        )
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
        self._dispatch_lock = threading.Lock()
        self._dispatch_closed = False
        self._handoffs: dict[object, asyncio.AbstractEventLoop] = {}
        self._inflight: set[asyncio.Task[None]] = set()
        # Without a limit, one commit's thousands of deliveries would queue for the
        # pool until every one timed out.
        self._deliveries_at_once = _deliveries_at_once(engine.sync_engine.pool)
        # Each loop's, alive while a delivery of the loop is.
        self._delivery_slots: weakref.WeakValueDictionary[
            asyncio.AbstractEventLoop, asyncio.Semaphore
        ] = weakref.WeakValueDictionary()
        # Where a queued row was written, when its session names that database
        # differently than this store's engine does (see _report_missing_row).
        self._written_to: dict[UUID, str] = {}
        self._same_database: set[str] = set()
        self._reported_databases: set[str] = set()
        # Cross-loop usage detector for _open_session(), the chokepoint every
        # read/write method routes through: a weakref.ref to the first loop
        # seen, mirroring db_broker.py's DatabaseBroker._used_loop_ref.
        self._used_loop_ref: weakref.ReferenceType[asyncio.AbstractEventLoop] | None = None
        self._sweep_patience = 1.0  # see _SWEEP_TIMEOUT_FACTOR
        self._cross_loop_warned = False
        # The loop whose store calls use the engine's own pool, and the pools
        # of the other loops store calls come from (see _pools_of_this_loop).
        self._pool_loop_ref: weakref.ReferenceType[asyncio.AbstractEventLoop] | None = None
        self._loop_pools: dict[asyncio.AbstractEventLoop, _LoopPools] = {}
        self._loop_pools_lock = threading.Lock()
        self._no_loop_pools = False
        if isinstance(engine.sync_engine.pool, AsyncAdaptedQueuePool):
            missing = _missing_loop_pool_internal(engine.sync_engine.pool)
            if missing is not None:
                self._no_loop_pools = True
                logger.warning(
                    "SQLAlchemy %s on Python %s has no %s, so the outbox store's calls "
                    "from every event loop share the engine's pool, as in 0.13.2: one "
                    "from a second loop that has to wait for a free connection raises "
                    "'Queue is bound to a different event loop' or stalls for up to "
                    "pool_timeout",
                    sqlalchemy_version,
                    platform.python_version(),
                    missing,
                )
        # With a loop-bound driver, pool listeners keep every connection on
        # the engine (the store's and the application's own sessions) to the
        # loop that opened it; the lock pool copies them (see _keep_to_own_loop).
        # One live store per engine holds them (see _remove_pool_listeners).
        self._pool_listener_target: Any = None
        self._pre_ping = False
        # The connection records this store's pre-ping marked fresh.
        self._marked_fresh: weakref.WeakSet[Any] = weakref.WeakSet()
        if engine.dialect.driver in _LOOP_BOUND_DRIVERS:
            pool = engine.sync_engine.pool
            missing = _missing_pre_ping_internal(pool)
            if missing is None:
                self._pre_ping = pool._pre_ping
            elif getattr(pool, "_pre_ping", True):
                logger.warning(
                    "SQLAlchemy %s has no %s, so the outbox store leaves pool_pre_ping's "
                    "connection test to SQLAlchemy, which runs it before the store checks "
                    "the connection's event loop: a call can test a connection another "
                    "loop opened",
                    sqlalchemy_version,
                    missing,
                )
            if not any(s._pool_listener_target is engine.sync_engine for s in _store_stack):
                self._add_pool_listeners()
                idle = _idle_records(pool) if self._pre_ping else []
                if idle is None:
                    logger.warning(
                        "the outbox store cannot reach the idle connections in the engine's %s, so "
                        "one the application used before it created the store gets "
                        "pool_pre_ping's connection test from whichever loop takes it "
                        "next; create the store before the engine's first connection",
                        type(pool).__name__,
                    )
                for record in idle or ():
                    self._mark_fresh(record)
        # FOR UPDATE SKIP LOCKED is a Postgres row-claim optimization; SQLite
        # (tests) has no row locking and would reject the clause, so gate on it.
        self._supports_skip_locked = engine.dialect.name == "postgresql"
        # MySQL 8.0.1+ / MariaDB 10.6+ also support FOR UPDATE SKIP LOCKED in
        # claim_batch; older servers refuse it once and fall back to _claim_unlocked.
        self._mysql_skip_locked = engine.dialect.name in ("mysql", "mariadb")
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

    def _pool_listeners(self) -> tuple[tuple[str, Any], ...]:
        return (
            ("checkout", self._keep_to_own_loop),
            ("checkin", self._mark_checked_in),
            ("close", self._close_on_its_loop),
        )

    def _keep_to_own_loop(
        self, dbapi_connection: Any, connection_record: Any, connection_proxy: Any
    ) -> None:
        """Pool ``checkout`` listener for a loop-bound driver: the pool never
        hands a call a connection that another event loop opened.
        ``DisconnectionError`` makes the pool drop that connection, which
        ``_close_on_its_loop`` keeps off this loop, and open a new one for this
        call.

        SQLAlchemy's ``pool_pre_ping`` runs before checkout listeners, so it
        would ping another loop's connection from this one. Marking each
        connection fresh skips it, and the ping runs here instead, after the
        loop check, on a connection the pool handed out before."""
        if _other_loop(dbapi_connection) is not None:
            raise DisconnectionError("the connection belongs to another event loop")
        if self._pre_ping:
            dialect = self._engine.dialect
            # The ping the pool's own pre-ping makes; early 2.0 releases have only do_ping.
            ping = getattr(dialect, "_do_ping_w_event", dialect.do_ping)
            if connection_record.info.get(_HANDED_OUT) and not ping(dbapi_connection):
                raise InvalidatePoolError()
            self._mark_fresh(connection_record)

    def _mark_checked_in(self, dbapi_connection: Any, connection_record: Any) -> None:
        """Pool ``checkin`` listener with ``pool_pre_ping``: a connection the
        application took before the store existed passed no checkout listener,
        so SQLAlchemy would ping it from whichever loop takes it next."""
        if self._pre_ping and dbapi_connection is not None:
            self._mark_fresh(connection_record)

    def _mark_fresh(self, connection_record: Any) -> None:
        """Have ``_keep_to_own_loop`` ping the connection at its next checkout,
        after the loop check, in place of SQLAlchemy's ping before it."""
        connection_record.info[_HANDED_OUT] = True
        connection_record.fresh = True
        self._marked_fresh.add(connection_record)

    def _close_on_its_loop(self, dbapi_connection: Any, connection_record: Any) -> None:
        """Pool ``close`` listener for a loop-bound driver: the pool closes a
        stand-in for a connection of another loop. Closing that connection
        here would race that loop's thread while the loop can still run, and
        fails once it is closed. So the close goes to that loop, which runs it
        the next time it runs; a closed loop refuses it, and the connection is
        dropped, so its socket closes when Python frees it."""
        loop = _other_loop(dbapi_connection)
        if loop is None:
            return
        connection_record.dbapi_connection = _ClosedOnItsLoop()
        with contextlib.suppress(RuntimeError):  # the loop is closed
            loop.call_soon_threadsafe(_terminate, self._engine.dialect, dbapi_connection)

    def _add_pool_listeners(self) -> None:
        self._pool_listener_target = self._engine.sync_engine
        for name, listener in self._pool_listeners():
            sa_event.listen(self._pool_listener_target, name, listener)

    def _remove_pool_listeners(self) -> None:
        """Take this store's pool listeners off its engine. Another live store
        on the engine takes them over, so a connection is still checked and
        pinged once; with none left, the connections this store marked fresh
        get SQLAlchemy's own pre-ping again."""
        target, self._pool_listener_target = self._pool_listener_target, None
        if target is None:
            return
        for name, listener in self._pool_listeners():
            if sa_event.contains(target, name, listener):
                sa_event.remove(target, name, listener)
        heir = next(
            (
                store
                for store in _store_stack
                if store is not self and not store._disposed and store._engine.sync_engine is target
            ),
            None,
        )
        if heir is not None:
            heir._marked_fresh = self._marked_fresh
            heir._add_pool_listeners()
            return
        for record in list(self._marked_fresh):
            record.fresh = False
        self._marked_fresh = weakref.WeakSet()

    def _check_cross_loop_usage(self) -> None:
        """Warn once when this store is used from a second loop.

        asyncpg, aiomysql and asyncmy connections only work on the loop that
        opened them, and using one from another thread races that loop, which
        with asyncpg can crash the process. With asyncpg, aiomysql or asyncmy,
        the pool never hands a call a connection that another event loop
        opened: the call gets a new connection, and the other loop's
        connection is closed on that loop the next time that loop runs, or, if
        that loop is closed, dropped so that its socket closes when Python
        frees it (see ``_keep_to_own_loop``). The store's own calls from
        another loop take connections from a pool of that loop's own (see
        ``_pools_of_this_loop``), which holds more connections on the server.
        The warning, the first time a store call comes from a loop other than
        the first one that made a store call, surfaces those costs early
        instead of leaving them to opaque failures.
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
                "now used from another. The store's calls from another loop take "
                "connections from a pool of that loop's own, so each such loop can "
                "hold up to pool_size + max_overflow more connections on the "
                "database server, twice that with claim_strategy='advisory_lock', "
                "until the store frees them after that loop is closed or when the "
                "store is disposed; through asyncpg, aiomysql or asyncmy, a loop "
                "that is stopped but not closed keeps them until it runs again. The "
                "application's own sessions on this engine still share its pool: "
                "one that has to wait for a free connection after another loop did "
                "raises 'Queue is bound to a different event loop' or stalls for up "
                "to pool_timeout, and through asyncpg, aiomysql or asyncmy one that "
                "would take a connection another loop opened opens a new one. Keep "
                "the application's sessions on one engine on one loop. Call "
                "outbox.start() in the server's lifespan, before anything publishes: "
                "sweeps and the deliveries of publish_sync() then run on the server's "
                "loop."
            )
            self._cross_loop_warned = True

    @contextlib.asynccontextmanager
    async def _open_session(self, *, patience: float | None = 1.0) -> AsyncIterator[AsyncSession]:
        """The single chokepoint every read/write method opens a session
        through — see ``_check_cross_loop_usage`` and ``_pools_of_this_loop``.

        The whole block, with the closing of its connection, has ``patience``
        times ``_ANSWER_TIMEOUT_S``. With None only the opening is limited: a
        command that counts, lists or purges may read a large table for longer.
        SQLite is a local file with a lock limit of its own."""
        own = self._pools_of_this_loop()
        sessions = self._sessionmaker if own is None else own.sessionmaker
        if self._engine.dialect.name == "sqlite":
            pool = self._engine.sync_engine.pool
            if isinstance(pool, (StaticPool, SingletonThreadPool)):
                # Every checkout can be the same physical transaction. Even
                # closing a reader can roll back a concurrent claim. Share the
                # broker's pool lock through checkin, never across a listener.
                async with _sqlite_pool_lock(pool), sessions() as session:
                    yield session
            else:
                async with sessions() as session:
                    yield session
            return
        async with sessions() as session:
            engine = self._engine if own is None else own.engine
            conn = await self._opened(session.connection(), engine)
            if patience is None:
                yield session
                return
            with self._answer_within(conn, _ANSWER_TIMEOUT_S * patience):
                async with session:  # so that it closes within the limit
                    yield session

    @contextlib.asynccontextmanager
    async def _open_sweep_session(self) -> AsyncIterator[AsyncSession]:
        """``_open_session`` for a query of the sweep, see ``_SWEEP_TIMEOUT_FACTOR``."""
        loop = asyncio.get_running_loop()
        started_at = loop.time()
        try:
            async with self._open_session(patience=self._sweep_patience) as session:
                yield session
        except TimeoutError:
            self._sweep_patience = min(self._sweep_patience * 2, _SWEEP_TIMEOUT_FACTOR)
            raise
        if loop.time() - started_at < _ANSWER_TIMEOUT_S:
            self._sweep_patience = 1.0

    async def _opened(
        self, opening: Awaitable[AsyncConnection], engine: AsyncEngine
    ) -> AsyncConnection:
        """The connection ``opening`` takes from ``engine``'s pool, within
        ``_ANSWER_TIMEOUT_S``: the ping of a pooled connection that died gets no
        answer. The wait for a free connection keeps the pool's own limit. A task
        a stop cancelled, which now releases its row, gets ``_CLOSE_TIMEOUT_S``."""
        if self._engine.dialect.name == "sqlite":
            return await opening
        pool: Any = engine.sync_engine.pool
        pool_wait = (pool.timeout() or 0.0) if isinstance(pool, AsyncAdaptedQueuePool) else 0.0
        limit = max(_ANSWER_TIMEOUT_S, pool_wait + 1.0)
        if outbox._being_cancelled() or outbox._releasing_on_stop.get():
            limit = _CLOSE_TIMEOUT_S
        loop = asyncio.get_running_loop()
        started_at = loop.time()
        try:
            async with asyncio.timeout(limit):
                return await opening
        except TimeoutError as exc:
            # The idle connections may be as dead, and each would cost another
            # such wait: have the pool open new ones instead, as SQLAlchemy does
            # when a connection breaks.
            pool._invalidate(None, _checkin=False)
            raise self._no_answer(loop.time() - started_at) from exc

    @contextlib.contextmanager
    def _answer_within(self, conn: AsyncConnection, seconds: float) -> Iterator[None]:
        """Fail with ``TimeoutError`` when the server leaves the block unanswered
        for ``seconds``.

        It ends the connection, because SQLAlchemy ignores every cancel while it
        waits for the answer to the ROLLBACK it closes one with. A cancelled call
        gets ``_CLOSE_TIMEOUT_S`` for that."""
        pooled = cast(Any, conn.sync_connection).connection
        loop = asyncio.get_running_loop()
        task = cast("asyncio.Task[Any]", asyncio.current_task())
        cancels = task.cancelling()
        started_at = loop.time()
        waited: float | None = None
        timer: asyncio.TimerHandle

        def check() -> None:
            nonlocal timer, waited
            left = started_at + seconds - loop.time()
            if left > 0 and not task.cancelling() and not outbox._releasing_on_stop.get():
                timer = loop.call_later(min(left, _CLOSE_TIMEOUT_S), check)
                return
            waited = seconds if left <= 0 else loop.time() - started_at
            self._end_connection(pooled)

        timer = loop.call_later(min(seconds, _CLOSE_TIMEOUT_S), check)
        try:
            yield
        except Exception as exc:
            timer.cancel()
            if task.cancelling() > cancels:  # SQLAlchemy raised this in its place
                raise asyncio.CancelledError from exc
            if waited is None:
                raise
            raise self._no_answer(waited) from exc
        except BaseException:
            raise  # a cancelled call may still be closing the connection
        timer.cancel()

    def _end_connection(self, pooled: Any) -> None:
        from modulith.adapters.db_broker import _terminate_connection

        if pooled.dbapi_connection is not None:  # not back in the pool yet
            _terminate_connection(pooled.dbapi_connection, self._engine.dialect)

    def _no_answer(self, waited_s: float) -> TimeoutError:
        return TimeoutError(
            f"the database at {self.store_location} did not answer within {waited_s:.3g}s"
        )

    def _pools_of_this_loop(self) -> _LoopPools | None:
        """The pools the running loop's store calls use, or None for the
        engine's own.

        SQLAlchemy's ``AsyncAdaptedQueue`` binds to whichever loop first waits
        on it, and another loop that later waits for a free connection raises
        ``RuntimeError: <Queue ...> is bound to a different event loop`` or
        stalls for up to ``pool_timeout``. So one loop's store calls use the
        engine's pool: the first loop's, or once that loop is closed, the next
        one's whose calls the pool's wait queue does not refuse. Each other
        loop gets pools of its own: a copy of the engine (its dialect, URL,
        events and execution options) over a new pool of the same settings,
        and a lock pool. With a driver whose connections work from any loop
        (psycopg, SQLite), a new loop takes over a closed loop's pools when
        ``_LoopPools.movable`` says it can, connections and all. The other
        pools of a closed loop are freed when the store next makes pools for
        a loop (see ``_LoopPools.terminate_idle``), and all of them when it is
        disposed (see ``dispose``). A
        disposed store, an engine whose pool is not a queue, and a release
        without the internals these pools need (see
        ``_missing_loop_pool_internal``) use the engine's pool."""
        self._check_cross_loop_usage()
        loop = asyncio.get_running_loop()
        ref = self._pool_loop_ref
        if ref is not None and ref() is loop:
            return None
        pool = self._engine.sync_engine.pool
        if not isinstance(pool, AsyncAdaptedQueuePool) or self._no_loop_pools:
            return None
        with self._loop_pools_lock:
            own = self._loop_pools.get(loop)
            if own is not None or self._disposed:
                return own
            home = None if self._pool_loop_ref is None else self._pool_loop_ref()
            if (home is None or home.is_closed()) and _wait_queue_loop(pool) in (None, loop):
                self._pool_loop_ref = weakref.ref(loop)
                return None
            closed = [other for other in self._loop_pools if other.is_closed()]
            freed = [self._loop_pools.pop(other) for other in closed]
            own = None
            if self._engine.dialect.driver not in _LOOP_BOUND_DRIVERS:
                own = next((pools for pools in freed if pools.movable()), None)
            if own is None:
                own = _LoopPools(self._engine)
            else:
                freed.remove(own)
            self._loop_pools[loop] = own
        for pools in freed:
            pools.terminate_idle()
        return own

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
        Outside a transaction (a re-save by a caller that knows neither
        ``reopen`` nor ``record_attempt``): a *guarded partial
        upsert* — insert if new, otherwise update only the mutable
        attempt/error/dead-letter fields. It never reopens an
        already-completed row: a stale failed re-save (e.g. the crash sweep
        racing the after-commit task) must not resurrect a delivered
        publication by blanking ``completed_at``. Reopening a dead-lettered
        row clears ``dispatch_started``, so the fresh budget is not charged
        for an interruption from before the row died, and releases any claim
        on it, so ``outbox retry`` can claim it at once: the store releases
        a row's claim whenever a claimed delivery dead-letters it, so one
        still there was left by a delivery under another claim strategy or
        by another writer. The outbox records an
        unclaimed delivery's failed attempt with ``record_attempt``, which
        never inserts a row the delete or archive completion removed.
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
            # The application may have checked out its connection before
            # binding the session or installing the store's after_begin hook.
            pool = self._engine.sync_engine.pool
            if self._engine.dialect.name == "sqlite" and isinstance(
                pool, (StaticPool, SingletonThreadPool)
            ):
                if any(conn.engine.pool is pool for conn in _transaction_connections(owner)):
                    await _hold_sqlite_pool(owner, pool)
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
            if existing.is_dead_lettered and not dead:
                existing.dispatch_started = False
                existing.claim_owner = existing.claim_token = existing.claim_until = None
            existing.attempt_count = publication.attempt_count
            existing.last_error = publication.last_error
            existing.last_attempt_at = _to_utc(publication.last_attempt_at)
            existing.is_dead_lettered = dead
            await s.commit()

    async def record_attempt(self, publication: EventPublication) -> bool:
        """Write a failed attempt (``attempt_count``, ``last_error``,
        ``last_attempt_at``, dead-letter flag) to an unclaimed delivery's row.

        Unlike ``save`` it never inserts: a single conditional UPDATE lands
        only while the row is stored and incomplete. False when it is not,
        because a peer sweeper delivered the row first and completed it or,
        under the delete and archive completion modes, removed it; inserting
        it again would have it delivered again until it dead-lettered."""
        dead = publication.attempt_count >= self.dead_letter_after_attempts
        async with self._open_session() as s:
            result = await s.execute(
                update(EventPublicationRow)
                .where(
                    EventPublicationRow.id == publication.id,
                    EventPublicationRow.completed_at.is_(None),
                )
                .values(
                    attempt_count=publication.attempt_count,
                    last_error=publication.last_error,
                    last_attempt_at=_to_utc(publication.last_attempt_at),
                    is_dead_lettered=dead,
                )
            )
            await s.commit()
            return bool(cast(CursorResult[Any], result).rowcount)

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
        listener_filter: outbox._ListenerFilter | None = None,
        limit: int = 100,
        backoff_seconds: Sequence[float] | None = None,
    ) -> list[EventPublication]:
        """Return up to ``limit`` (default 100) *retryable* incomplete publications,
        least-recently-attempted first (never-attempted rows sort by
        ``published_at``). The outbox passes its ``claim_batch_size``.

        ``listeners``, ``listener_filter`` and ``backoff_seconds`` narrow the rows as
        ``claim_batch``'s do: a process-per-module worker passes the listener
        ids it hosts, so a sibling worker's backlog never fills the window and
        hides its own rows. ``None`` returns every row.

        Dead-lettered rows are excluded at the SQL level so the ``limit`` window
        is never starved by exhausted records that the sweep would only skip —
        a backlog of dead-letters could otherwise hide live retryable rows past
        its end. Operational counts come from the unbounded ``count_*`` helpers,
        not this capped query.

        The ordering key is ``coalesce(last_attempt_at, published_at)``, not raw
        ``published_at``: retries update ``last_attempt_at`` but never
        ``published_at``, so a backlog of legitimately-retrying rows larger than ``limit``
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
        """
        now = datetime.now(UTC)
        dialect = self._engine.dialect.name
        cutoff = now - older_than
        async with self._open_sweep_session() as s:
            stmt = (
                select(EventPublicationRow)
                .where(
                    EventPublicationRow.completed_at.is_(None),
                    EventPublicationRow.is_dead_lettered.is_(False),
                    _published_by(cutoff, dialect),
                )
                .order_by(
                    func.coalesce(
                        EventPublicationRow.last_attempt_at,
                        EventPublicationRow.published_at,
                    )
                )
                .limit(limit)
            )
            if listeners is not None:
                stmt = stmt.where(_hosted_rows(listeners, listener_filter))
            if backoff_seconds:
                dead_after = self.dead_letter_after_attempts
                stmt = stmt.where(_due_rows(backoff_seconds, dead_after, now, dialect))
            if self._supports_skip_locked:
                stmt = stmt.with_for_update(skip_locked=True)
            rows = (await s.execute(stmt)).scalars().all()
            return [_row_to_pub(r) for r in rows]

    async def archive(self, publication_id: UUID) -> None:
        async with self._open_session() as s:
            row = await s.get(EventPublicationRow, publication_id)
            if row is None:
                return
            await _move_to_archive(s, row)
            await s.commit()

    async def delete(self, publication_id: UUID) -> None:
        """Delete the row by id in one statement, matching nothing when it is
        gone. A peer deleting the same row at the same moment (two
        ``claim_strategy="none"`` sweepers) made the ORM delete of a row read
        first warn that it matched no row, which failed the completion where
        warnings are errors."""
        async with self._open_session() as s:
            await s.execute(
                delete(EventPublicationRow).where(EventPublicationRow.id == publication_id)
            )
            await s.commit()

    # ----- Duck-typed maintenance extensions used by the outbox plugin -----

    async def count_completed(self) -> int:
        async with self._open_session(patience=None) as s:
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
        async with self._open_session(patience=None) as s:
            stmt = select(func.count()).select_from(EventPublicationArchiveRow)
            return int((await s.execute(stmt)).scalar_one())

    async def count_open(self) -> int:
        """Count incomplete, *retryable* publications (not dead-lettered).

        Unbounded — unlike ``find_incomplete`` (``limit`` rows), this is the source
        of truth for operational dashboards/doctor, which must see the real
        backlog (e.g. 50k stuck rows) rather than a capped sample.
        """
        async with self._open_session(patience=None) as s:
            stmt = (
                select(func.count())
                .select_from(EventPublicationRow)
                .where(
                    EventPublicationRow.completed_at.is_(None),
                    EventPublicationRow.is_dead_lettered.is_(False),
                )
            )
            return int((await s.execute(stmt)).scalar_one())

    async def count_unknown_listeners(
        self, known: Collection[str], *, listener_filter: outbox._ListenerFilter | None = None
    ) -> dict[str, int]:
        """Count the retryable incomplete publications of each listener id
        outside ``known``, leaving out broker-route rows (any worker sends
        those). See ``outbox.unknown_listeners``."""
        async with self._open_session(patience=None) as s:
            stmt = (
                select(EventPublicationRow.listener, func.count())
                .where(
                    EventPublicationRow.completed_at.is_(None),
                    EventPublicationRow.is_dead_lettered.is_(False),
                    ~_hosted_rows(known, listener_filter),
                )
                .group_by(EventPublicationRow.listener)
            )
            return {
                _stored_text(listener): int(count)
                for listener, count in (await s.execute(stmt)).all()
            }

    async def count_dead_lettered(self) -> int:
        """Count incomplete publications that have exhausted their retry budget."""
        async with self._open_session(patience=None) as s:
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
        self, *, after: tuple[datetime | None, UUID] | None = None, limit: int = 100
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
        between pages; keyset pagination does not). Rows whose publish time
        reads as unset (see ``_aware``) come last, by id alone, so a cursor
        on one needs no stored value and survives that row being deleted.
        """
        return await self._find_page(
            EventPublicationRow.completed_at.is_(None),
            EventPublicationRow.is_dead_lettered.is_(True),
            after=after,
            limit=limit,
        )

    async def find_failing(
        self, *, after: tuple[datetime | None, UUID] | None = None, limit: int = 100
    ) -> list[EventPublication]:
        """Return publications that have failed but are still being retried.

        Failing means undelivered, attempted at least once and not
        dead-lettered (the same ``is_dead_lettered`` flag ``find_incomplete``
        filters on); a stored count ``_stored_count`` reads as 0 is never
        attempted. Pages like ``find_dead_lettered``: ``after`` is the
        ``(published_at, id)`` of the previous page's last row.
        """
        return await self._find_page(
            EventPublicationRow.completed_at.is_(None),
            _counted(EventPublicationRow.attempt_count, self._engine.dialect.name) > 0,
            EventPublicationRow.is_dead_lettered.is_(False),
            after=after,
            limit=limit,
        )

    async def _find_page(
        self, *where: Any, after: tuple[datetime | None, UUID] | None, limit: int
    ) -> list[EventPublication]:
        """Up to ``limit`` rows matching ``where`` after the cursor ``after``:
        first those whose publish time the store reads, by
        ``(published_at, id)``, then the rest by id."""
        dialect = self._engine.dialect.name
        column = EventPublicationRow.published_at
        unset = _readable(column, dialect).is_(None)
        after_at, after_id = after if after is not None else (None, None)
        rows: list[EventPublicationRow] = []
        async with self._open_session(patience=None) as s:
            if after_id is None or after_at is not None:
                stmt = select(EventPublicationRow).where(*where, ~unset)
                if after_at is not None and after_id is not None:
                    stmt = stmt.where(_after_page(after_at, after_id, dialect))
                ordered = stmt.order_by(column, EventPublicationRow.id)
                rows += (await s.execute(ordered.limit(limit))).scalars().all()
                if dialect == "sqlite" and rows:
                    # SQLite orders an instant's rows by their text's form before
                    # their id (see ``_after_page``): the page takes its last
                    # instant's rows whole, by id.
                    if len(rows) == limit:
                        last = rows[-1].published_at
                        tied = stmt.where(_sqlite_at(last, column), column <= last)
                        tied = tied.order_by(EventPublicationRow.id).limit(limit)
                        rows += (await s.execute(tied)).scalars().all()
                    rows = sorted(set(rows), key=lambda r: (r.published_at, r.id))[:limit]
            if len(rows) < limit:
                # MySQL and MariaDB would walk the primary key for ``ORDER BY id
                # LIMIT`` instead of reading only incomplete rows from migration
                # 0005's pending index and sorting those. Every version of both
                # reads this index hint; MariaDB 11 and older ignore the optimizer
                # hint ``NO_ORDER_INDEX``, and MySQL before 8.0.20 warns about it.
                tail = text(_SQLITE_UNSET_PUBLISHED) if dialect == "sqlite" else unset
                stmt = select(EventPublicationRow).where(*where, tail)
                for mysql_family in ("mysql", "mariadb"):
                    stmt = stmt.with_hint(
                        EventPublicationRow, "IGNORE INDEX FOR ORDER BY (PRIMARY)", mysql_family
                    )
                if after_id is not None and after_at is None:
                    stmt = stmt.where(EventPublicationRow.id > after_id)
                stmt = stmt.order_by(EventPublicationRow.id).limit(limit - len(rows))
                rows += (await s.execute(stmt)).scalars().all()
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
        async with self._open_session(patience=None) as s:
            # The archive last: a row that moves there between the two queries
            # is returned once, as delivered.
            for table in (EventPublicationRow, EventPublicationArchiveRow):
                stmt = select(table).where(table.published_at >= _to_utc(since))
                if text:
                    stmt = stmt.where(self._mentions(table, text))
                stmt = stmt.order_by(table.published_at.desc(), table.id.desc()).limit(limit)
                rows: Any = (await s.execute(stmt)).scalars()
                for row in rows:
                    found[row.id] = _row_to_pub(row)
        newest = datetime.max.replace(tzinfo=UTC)  # for a publish time that reads as unset
        return sorted(found.values(), key=lambda pub: (pub.published_at or newest, pub.id))[-limit:]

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

        def readable(column: Any) -> Any:
            return _readable(column, self._engine.dialect.name)

        stmt = (
            select(row.listener, func.count())
            .where(
                row.completed_at.is_(None),
                row.is_dead_lettered.is_(False),
                func.coalesce(readable(row.last_attempt_at), readable(row.published_at), cutoff)
                <= cutoff,
            )
            .group_by(row.listener)
            .having(func.coalesce(func.max(readable(row.claim_until)), cutoff) <= cutoff)
        )
        async with self._open_sweep_session() as s:
            return [(_stored_text(listener), count) for listener, count in await s.execute(stmt)]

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

    async def reopen(self, publication_id: UUID) -> bool:
        """Give a dead-lettered row a fresh attempt budget, for a retry.

        A single conditional UPDATE lands only while the row is stored,
        incomplete and dead-lettered: flagged, or past a lowered
        ``dead_letter_after_attempts`` with no live lease on it. False when it
        is not: another retry reopened it first, or it was delivered since
        and, under the delete and archive completion modes, removed.

        It clears ``dispatch_started``, so the fresh budget is not charged for
        an interruption from before the row died, and releases any claim on
        it, so the retry can claim it at once: the store releases a row's
        claim whenever a claimed delivery dead-letters it, so one still there
        was left by a delivery under another claim strategy or by another
        writer."""
        dialect = self._engine.dialect.name
        attempts = _counted(EventPublicationRow.attempt_count, dialect)
        async with self._open_session() as s:
            result = await s.execute(
                update(EventPublicationRow)
                .where(
                    EventPublicationRow.id == publication_id,
                    EventPublicationRow.completed_at.is_(None),
                    or_(
                        EventPublicationRow.is_dead_lettered.is_(True),
                        and_(
                            attempts >= self.dead_letter_after_attempts,
                            _unleased(datetime.now(UTC), dialect),
                        ),
                    ),
                )
                .values(
                    attempt_count=0,
                    last_error=None,
                    is_dead_lettered=False,
                    dispatch_started=False,
                    claim_owner=None,
                    claim_token=None,
                    claim_until=None,
                )
                .execution_options(synchronize_session=False)
            )
            await s.commit()
            return bool(cast(CursorResult[Any], result).rowcount)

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
        listener_filter: outbox._ListenerFilter | None = None,
        backoff_seconds: Sequence[float] | None = None,
    ) -> list[EventPublication]:
        """Atomically claim up to ``batch_size`` claimable rows and COMMIT
        before returning — the caller (the outbox retry loop) dispatches only
        after this transaction lands, so a crash between claim and dispatch
        just leaves the lease to expire and be reclaimed by the next sweeper,
        never an uncommitted phantom claim.

        A row is claimable when it is incomplete, not dead-lettered, past
        ``older_than``, AND its current lease (if any) has already expired
        (``_unleased``: ``claim_until`` is NULL, at or before now, or a value
        the store reads as unset) — this last predicate is what stops two
        concurrent sweepers from both claiming the same row while a lease is
        still active. Ordering and ``FOR UPDATE SKIP LOCKED``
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
        occupy a batch slot. The outbox also supplies ``listener_filter`` to
        distinguish the events bound to each id. ``None`` claims every row.

        ``backoff_seconds`` is the outbox's retry backoff by attempt count
        (the wait after a row's k-th attempt is entry ``k - 1``, the last
        entry covering every higher count): only rows past it are claimed, so
        rows still waiting never fill a batch and keep due rows out of it.
        """
        now = datetime.now(UTC)
        dialect = self._engine.dialect.name
        cutoff = now - older_than
        until = now + timedelta(seconds=lease_seconds)
        stmt = (
            select(EventPublicationRow)
            .where(
                EventPublicationRow.completed_at.is_(None),
                EventPublicationRow.is_dead_lettered.is_(False),
                _published_by(cutoff, dialect),
                _unleased(now, dialect),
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
            stmt = stmt.where(_hosted_rows(listeners, listener_filter))
        if backoff_seconds:
            dead_after = self.dead_letter_after_attempts
            stmt = stmt.where(_due_rows(backoff_seconds, dead_after, now, dialect))
        if self._supports_skip_locked:
            async with self._open_sweep_session() as s:
                return await self._claim_locked(s, stmt, owner=owner, now=now, until=until)
        if self._mysql_skip_locked:
            locked = await self._claim_mysql_locked(stmt, owner=owner, now=now, until=until)
            if locked is not None:
                return locked
        return await self._claim_unlocked_retrying(stmt, owner=owner, now=now, until=until)

    async def _claim_locked(
        self,
        s: AsyncSession,
        stmt: Any,
        *,
        owner: str,
        now: datetime,
        until: datetime,
    ) -> list[EventPublication]:
        """Claim candidates under ``FOR UPDATE SKIP LOCKED`` (Postgres, MySQL 8.0+,
        MariaDB 10.6+): rows locked by another claim — including a dead connection
        whose session has not expired yet — are skipped in the same query."""
        rows = (await s.execute(stmt.with_for_update(skip_locked=True))).scalars().all()
        claimed: list[EventPublication] = []
        charged: list[EventPublication] = []
        for row in rows:
            if row.dispatch_started:
                for key, value in self._interrupted_delivery_charge(row.attempt_count, now).items():
                    setattr(row, key, value)
                charged.append(_row_to_pub(row))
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

    async def _claim_mysql_locked(
        self,
        stmt: Any,
        *,
        owner: str,
        now: datetime,
        until: datetime,
    ) -> list[EventPublication] | None:
        """``_claim_locked`` on MySQL/MariaDB, retrying deadlocks (1213) and
        falling back to ``_claim_unlocked_retrying`` (returning ``None``) if
        the server is too old for ``FOR UPDATE SKIP LOCKED``."""
        for attempt in range(1, _CLAIM_DEADLOCK_ATTEMPTS + 1):
            try:
                async with self._open_sweep_session() as s:
                    return await self._claim_locked(s, stmt, owner=owner, now=now, until=until)
            except DBAPIError as exc:
                code = _mysql_error(exc)
                if code in _MYSQL_NO_SKIP_LOCKED_ERRORS:
                    self._mysql_skip_locked = False
                    return None
                if attempt == _CLAIM_DEADLOCK_ATTEMPTS or code != _MYSQL_DEADLOCK_ERROR:
                    raise
                logger.debug("claim_batch deadlocked (attempt %d); retrying", attempt)
        raise AssertionError("unreachable")  # pragma: no cover

    def _interrupted_delivery_charge(self, attempt_count: int, now: datetime) -> dict[str, Any]:
        """The failure record of a delivery whose claim lapsed, as
        ``fail_claim`` would have written it, dead-lettering at the same
        threshold."""
        attempts = _stored_count(attempt_count) + 1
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
                async with self._open_sweep_session() as s:
                    rows = (await s.execute(stmt)).scalars().all()
                    return await self._claim_unlocked(s, rows, owner=owner, now=now, until=until)
            except DBAPIError as exc:
                if attempt == _CLAIM_DEADLOCK_ATTEMPTS or (
                    _mysql_error(exc) != _MYSQL_DEADLOCK_ERROR
                ):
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
        """Claim candidates read without row locks (SQLite, or MySQL/MariaDB
        too old for ``SKIP LOCKED``): each row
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
        charged: list[EventPublication] = []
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
                s,
                row.id,
                previous_token=row.claim_token,
                now=now,
                dialect=self._engine.dialect.name,
                values=values,
            ):
                continue
            await s.refresh(row)
            pub = _row_to_pub(row)
            if charge:
                charged.append(pub)
                if pub.is_dead_lettered:
                    continue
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
        gone, or claimed by anyone. A lapsed claim, or one whose lease reads
        as unset, is left to ``claim_batch``, which charges the delivery it cut
        off, unless ``take_lapsed``, as for ``outbox retry``: this takes such a
        row over uncharged. The caller delivers the row at once, so the claim
        marks its dispatch as started."""
        from ._delivery_dispatch import _wait_for_store_task

        # Check the caller before moving the store session to a separate task.
        if self._engine.dialect.name == "sqlite":
            _check_sqlite_owner(self._engine.sync_engine.pool)
        token = uuid4().hex
        # Cancelling a driver await does not tell us whether COMMIT landed.
        # Let the session finish first, even when cancellation is repeated.
        claim = asyncio.create_task(
            self._claim_one(publication_id, token, owner, lease_seconds, take_lapsed)
        )
        cancelled = await _wait_for_store_task(claim)
        try:
            if cancelled is not None:
                if not claim.cancelled():
                    claim.exception()  # observe an error even when the stop wins
                raise cancelled
            row = claim.result()
            if row is None:
                return None
            # Check the clock after both session exits. A caller explicitly
            # requesting a lapsed claim still gets its token.
            until = _aware(row.claim_until)
            if lease_seconds <= 0 or (until is not None and until > datetime.now(UTC)):
                pub = _row_to_pub(row)
                pub.claim_token = token
                return pub
        except BaseException:
            await outbox._release_claim(self, publication_id, token)
            raise
        await outbox._release_claim(self, publication_id, token)
        return None

    async def _claim_one(
        self, publication_id: UUID, token: str, owner: str, lease_seconds: float, take_lapsed: bool
    ) -> EventPublicationRow | None:
        async with self._open_session() as s:
            previous_token = await self._lock_for_dispatch(s, publication_id)
            now = datetime.now(UTC)
            claimed = await _try_claim_row(
                s,
                publication_id,
                previous_token=previous_token if take_lapsed else None,
                now=now,
                dialect=self._engine.dialect.name,
                values={
                    "claim_owner": owner,
                    "claim_token": token,
                    "claim_until": now + timedelta(seconds=lease_seconds),
                    "dispatch_started": True,
                },
            )
            await s.commit()
        if not claimed:
            return None
        # The lease may have changed hands during COMMIT, a commit hook, or
        # session cleanup. Check ownership and completion in a fresh transaction.
        async with self._open_session() as s:
            return await s.scalar(
                select(EventPublicationRow).where(
                    _owned_claim(publication_id, token),
                    EventPublicationRow.is_dead_lettered.is_(False),
                )
            )

    async def _lock_for_dispatch(self, s: AsyncSession, publication_id: UUID) -> str | None:
        """Wait for conflicting locks before starting the lease clock."""
        if self._engine.dialect.name == "sqlite":
            connection = await s.connection()
            # In rollback-journal mode a reader can hold up COMMIT even
            # after BEGIN IMMEDIATE. Don't nest an application-issued BEGIN.
            driver = (await connection.get_raw_connection()).driver_connection
            if driver is not None and not driver.in_transaction:
                await connection.exec_driver_sql("BEGIN EXCLUSIVE")
        return await s.scalar(
            select(EventPublicationRow.claim_token)
            .where(EventPublicationRow.id == publication_id)
            .with_for_update()
        )

    async def renew_claim(
        self, publication_id: UUID, token: str, lease_seconds: float, *, for_dispatch: bool = False
    ) -> bool:
        """Extend a still-held claim's lease. With ``for_dispatch``, verify the
        token still owns a live, incomplete row after commit. Even an unfenced
        completion (``mark_complete``) that leaves the token in place prevents
        the sweep from starting dispatch.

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
        if not for_dispatch:
            return await self._write_renewal(publication_id, token, lease_seconds)
        try:
            if not await self._write_renewal(publication_id, token, lease_seconds):
                return False
            # COMMIT and session cleanup can outlast the lease. As for a
            # single claim, check the clock after both sessions have closed.
            async with self._open_session() as s:
                until = await s.scalar(
                    select(EventPublicationRow.claim_until).where(
                        _owned_claim(publication_id, token),
                        EventPublicationRow.is_dead_lettered.is_(False),
                    )
                )
            expires = _aware(until)
            if expires is not None and expires > datetime.now(UTC):
                return True
        except Exception:
            # The dispatch-start mark may have committed even on error. Only
            # admission can undo it safely, never a running listener's renewal.
            await outbox._release_claim(self, publication_id, token)
            raise
        await outbox._release_claim(self, publication_id, token)
        return False

    async def _write_renewal(self, publication_id: UUID, token: str, lease_seconds: float) -> bool:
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
                .where(_owned_claim(publication_id, token))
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

        The write checks ownership even for an archive, which needs to
        read the row first. SQLite omits FOR UPDATE from that read."""
        async with self._open_session() as s:
            if mode == "archive":
                row = await s.get(EventPublicationRow, publication_id, with_for_update=True)
                if row is None:
                    return False
                completed = await _move_to_archive(s, row, token=token)
            else:
                condition = _owned_claim(publication_id, token)
                stmt = (
                    delete(EventPublicationRow)
                    if mode == "delete"
                    else update(EventPublicationRow).values(completed_at=datetime.now(UTC))
                )
                result = await s.execute(stmt.where(condition))
                completed = bool(cast(CursorResult[Any], result).rowcount)
            await s.commit()
            return completed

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
                .where(_owned_claim(publication.id, token))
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
            lock_engine = self._lock_connection_engine()
            conn = await self._opened(lock_engine.connect(), lock_engine)
        except PoolTimeoutError as exc:
            raise LockConnectionTimeout(str(exc)) from exc
        try:
            # AUTOCOMMIT: the lock query would otherwise autobegin a
            # transaction that stays open for the whole dispatch this handle
            # is held across, sitting idle-in-transaction on real Postgres.
            conn = await conn.execution_options(isolation_level="AUTOCOMMIT")
            with self._answer_within(conn, _ANSWER_TIMEOUT_S):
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
        URL, dialect and connection factory over a separate pool, one for each
        loop that has pools of its own (see ``_pools_of_this_loop``).

        Raises ``ConfigurationError`` once the store is disposed: a sweep that
        outlives ``dispose()`` must not build a pool nothing will dispose."""
        if self._disposed:
            raise ConfigurationError("store is disposed")
        own = self._pools_of_this_loop()
        if own is not None:
            return own.lock_engine()
        if self._lock_engine is None:
            self._lock_engine = _lock_engine_of(self._engine.sync_engine)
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
            with self._answer_within(conn, _ANSWER_TIMEOUT_S):
                released = bool(
                    (
                        await conn.execute(
                            text("SELECT pg_advisory_unlock(:key)"), {"key": lock_key}
                        )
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

        The rows go by id, in batches that commit one by one: one DELETE of
        every old row blocked publishers until its commit, on SQLite through
        the database's write lock and on MySQL through the locks InnoDB takes
        on all it scans. A purge that is cut off keeps what it removed.

        An age reaching past the datetime range purges nothing, or every
        completed row when it is negative, instead of raising.
        """
        cutoff = _purge_cutoff(older_than)
        purged = 0
        for table in (EventPublicationRow, EventPublicationArchiveRow):
            old = select(table.id).where(
                table.completed_at.is_not(None), table.completed_at <= cutoff
            )
            removed = 1
            while removed:
                removed = 0
                async with self._open_session(patience=None) as s:
                    ids = list(await s.scalars(old.limit(_PURGE_PAGE)))
                for start in range(0, len(ids), _PURGE_BATCH):
                    batch = ids[start : start + _PURGE_BATCH]
                    began = time.monotonic()
                    async with self._open_session(patience=None) as s:
                        for at in range(0, len(batch), _PURGE_IDS):
                            result = await s.execute(
                                delete(table).where(table.id.in_(batch[at : at + _PURGE_IDS]))
                            )
                            removed += int(cast(CursorResult[Any], result).rowcount or 0)
                        await s.commit()
                    if self._engine.dialect.name == "sqlite":
                        # Publishers poll for the write lock, so leave it free
                        # for as long as the batch held it.
                        await asyncio.sleep(time.monotonic() - began)
                purged += removed
        return purged

    async def count_purgeable(self, older_than: timedelta) -> int:
        """How many rows ``purge_completed`` would remove."""
        cutoff = _purge_cutoff(older_than)
        count = 0
        async with self._open_session(patience=None) as s:
            for table in (EventPublicationRow, EventPublicationArchiveRow):
                stmt = select(func.count()).select_from(table).where(table.completed_at <= cutoff)
                count += int((await s.execute(stmt)).scalar_one())
        return count

    # ----- Dispatch + lifecycle -------------------------------------------

    def _written_database(self, session: Session) -> str | None:
        """Identify a possibly different database for ``_report_missing_row``."""
        try:
            name = _database_name(session.get_bind(mapper=sa_inspect(EventPublicationRow)))
        except Exception:
            # A get_bind() of the application's; this is only for a log message.
            logger.debug("cannot tell which database a session wrote to", exc_info=True)
            return None
        if name != self.store_location and name not in self._same_database:
            return name
        return None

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
                # A sweep may have already claimed this row. Let that sweep
                # dispatch while our conditional UPDATE is still pending.
                claimed = await self.claim_publication(
                    pub.id,
                    owner=outbox._claim_owner,
                    lease_seconds=outbox._claim_lease_seconds,
                )
                if claimed is None:
                    logger.debug(
                        "after-commit dispatch: publication %s is claimed elsewhere", pub.id
                    )
                    return
                with outbox._reserve_delivery(pub.id) as held:
                    if held:
                        await outbox._dispatch_with_lease_renewal(claimed, reserved=True)
                    elif claimed.claim_token:
                        await outbox._release_claim(self, pub.id, claimed.claim_token)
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

    def _delivery_done(self, task: asyncio.Task[None]) -> None:
        with self._dispatch_lock:
            self._inflight.discard(task)

    async def wait_for_dispatch(self) -> None:
        """Await all in-flight after-commit dispatch tasks (test/shutdown aid).

        Cross-loop safe: a task in ``_inflight`` may live on a different
        event loop than the one this coroutine runs on —
        ``_schedule_after_commit_dispatch`` creates the after-commit task on
        whatever loop is running at commit time, which can be sync.py's
        persistent daemon-thread loop. Handing such a task to
        ``asyncio.gather()`` raises ("Task ... attached to a different
        loop"), so a same-loop task is awaited locally and a foreign-loop
        one is drained by polling ``task.done()`` instead — the same
        technique ``modulith.builtin.outbox.shutdown()`` uses for the retry
        task.

        A sync commit registers its handoff before scheduling the callback.
        A cancelled drain revokes any callbacks still queued, so resuming a
        stopped loop cannot start a fresh delivery.

        A finished task is dropped here instead of waiting for the done
        callback that removes it, which its loop runs one step later: on
        Python 3.12+ ``asyncio.gather()`` over finished tasks completes
        without yielding, so waiting for that callback would spin forever
        without letting the loop run it. A task on a closed loop never
        finishes; it is dropped with a WARNING, as ``outbox.shutdown()`` drops
        a stranded retry task, and the retry sweep delivers its publication.
        Cancelling the wait, including at the runtime's shutdown deadline,
        requests cancellation on each delivery's loop and waits for cleanup.
        """
        await self._drain(timeout=None)

    async def _wait_for_dispatch(self, *, stopping: bool = False) -> None:
        requested: set[asyncio.Task[None]] = set()
        running = asyncio.get_running_loop()
        while True:
            with self._dispatch_lock:
                abandoned = [
                    key for key, loop in self._handoffs.items() if stopping or loop.is_closed()
                ]
                for key in abandoned:
                    del self._handoffs[key]
                queued = bool(self._handoffs)
                tasks = list(self._inflight)
            if abandoned:
                logger.warning(
                    "leaving %d queued after-commit batch(es) for the retry sweep",
                    len(abandoned),
                )
            pending = []
            for task in tasks:
                if not task.done() and not task.get_loop().is_closed():
                    if stopping:
                        if task in requested:
                            continue  # already reported as still pending
                        requested.add(task)
                        _cancel_task_threadsafe(task)
                    pending.append(task)
                    continue
                self._delivery_done(task)
                if not task.done():
                    logger.warning(
                        "after-commit dispatch task %s was stranded on a closed event loop; "
                        "the retry sweep delivers its publication instead",
                        task.get_name(),
                    )
            if not pending:
                if queued:
                    await asyncio.sleep(0.01)
                    continue
                return
            same_loop = [task for task in pending if task.get_loop() is running]
            foreign_loop = [task for task in pending if task.get_loop() is not running]
            awaitables: list[Any] = []
            if same_loop:
                # A cancelled gather would cancel the local deliveries first
                # and wait for them before we could stop the foreign ones.
                awaitables.append(asyncio.wait(same_loop))
            for task in foreign_loop:
                if stopping:
                    name = f"after-commit dispatch task {task.get_name()}"
                    awaitables.append(outbox._wait_for_cancellation(task, name))
                else:
                    awaitables.append(_poll_until_done(task))
            await asyncio.gather(*awaitables)

    async def _drain(self, timeout: float | None) -> None:
        """Stop deliveries together on expiry or cancellation of the wait."""
        try:
            async with asyncio.timeout(timeout):
                await self._wait_for_dispatch()
        except asyncio.CancelledError:
            await self._wait_for_dispatch(stopping=True)
            raise
        except TimeoutError:
            with self._dispatch_lock:
                unfinished = bool(self._handoffs) or any(not task.done() for task in self._inflight)
            if unfinished:
                logger.warning(
                    "after-commit deliveries did not finish before the outbox had to stop. "
                    "Requesting cancellation. Incomplete events stay saved to be delivered again"
                )
            await self._wait_for_dispatch(stopping=True)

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
        host application and doesn't leak across process/test lifetimes. It
        closes the pools the store made for its calls from other event loops,
        each connection on the loop that opened it, so a loop that is stopped
        and not closed closes its asyncpg, aiomysql or asyncmy connections only
        if it runs again; the engine's own pool stays open.

        Ordering hazard: dispose only after every session that publications
        were saved through has committed. A session that commits *after* the
        last store is disposed fires no after-commit dispatch (the hook is
        gone) — its committed rows are not lost (they are durable and the next
        configured store's retry sweep delivers them), but nothing is
        dispatched or logged at that commit.
        """
        with self._dispatch_lock:
            self._dispatch_closed = True
        await self._drain(timeout)
        await self._dispose_after_drain()

    async def _dispose_after_drain(self) -> None:
        """Close store-owned pools after public disposal or the shared shutdown drain."""
        self._disposed = True
        if self._lock_engine is not None:
            await _close_engine(self._lock_engine)
            self._lock_engine = None
        with self._loop_pools_lock:
            loop_pools, self._loop_pools = self._loop_pools, {}
        for loop, pools in loop_pools.items():
            if loop.is_closed():
                pools.terminate_idle()
            else:
                await pools.dispose()
        self._deactivate()

    def _deactivate(self) -> None:
        """Drop this store from the live-store stack and the session hooks.

        The synchronous half of ``dispose()``. It also undoes a store that
        ``outbox.configure()`` refused, where nothing was dispatched.
        """
        global _active_store, _hook_installed
        self._dispatch_closed = True
        self._disposed = True
        self._remove_pool_listeners()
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
    dropped = [store for store in _store_stack if store not in keep]
    _store_stack[:] = [store for store in _store_stack if store in keep]
    for store in dropped:
        with store._dispatch_lock:
            store._handoffs.clear()
            tasks = list(store._inflight)
        for task in tasks:
            _cancel_task_threadsafe(task)
        store._remove_pool_listeners()
    _active_store = _store_stack[-1] if _store_stack else None
    if _hook_installed and _active_store is None:
        _remove_hooks()
        _hook_installed = False


def _forget_loop_pools_in_child() -> None:
    """Give each live store in a forked child a new lock and pools of its
    own, as in a new process.

    A copied lock stays locked for good when another parent thread held it
    at fork time, because no child thread exists to release it. The copied
    pools hold the parent's connections, which the child must not use or
    close, so it keeps them untouched (see ``_keep_parents_pools``); the loops
    of the parent's other threads never run in the child, so the child's
    first loop takes the engine's new pool."""
    from modulith.adapters.db_broker import _keep_parents_pools

    for store in _store_stack:
        _keep_parents_pools(store._engine.sync_engine, store._loop_pools, store._lock_engine)
        store._lock_engine = None
        store._used_loop_ref = None
        store._pool_loop_ref = None
        store._loop_pools = {}
        store._loop_pools_lock = threading.Lock()
        store._dispatch_lock = threading.Lock()
        store._handoffs.clear()
        store._inflight.clear()


if hasattr(os, "register_at_fork"):  # absent on Windows
    os.register_at_fork(after_in_child=_forget_loop_pools_in_child)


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
