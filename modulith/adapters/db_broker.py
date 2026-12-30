"""Database-backed broker adapter (relational DB as cross-module transport).

Lets process-per-module topology use a relational database (Postgres / MySQL
/ SQLite) as the cross-module message transport, so Redis is not required.
SQLite doubles as a zero-dependency bootstrap broker (embedded file or
``:memory:``).

Distributed via the ``modupy[database]`` extra (async SQLAlchemy + the
asyncpg / aiomysql / aiosqlite drivers, plus ``cryptography`` for MySQL 8
caching_sha2_password auth). Because this adapter is registered as a BUILTIN
plugin (loaded at
every bootstrap, see ``modulith.manager.BUILTIN_PLUGINS``), **SQLAlchemy is
never imported at module scope** — every import is lazy, inside a function,
exactly like ``redis_broker`` lazy-imports ``redis``. An application that
never selects ``broker = "database"`` never pays the SQLAlchemy import cost
and never needs the extra installed.

Single scheme ``database``; the concrete SQL dialect (Postgres / MySQL /
SQLite) is inferred from the SQLAlchemy URL, mirroring how
``modulith.adapters.postgres_outbox`` is dialect-aware despite being named
for Postgres.

Configuration resolves ``MODULITH_BROKER_<KEY>`` env var (blank == unset) >
``[tool.modulith.broker_options]`` subtable, per key:
  url / dsn                   SQLAlchemy URL (absent -> embedded SQLite file
                               '.modulith-broker.db' in a collision-safe private
                               per-user state directory, with a startup warning)
  completion_mode             'delete' (default, keeps the table small) |
                               'mark' (sets status='done', row stays for the
                               prune job)
  pool_size / max_overflow    connection-pool sizing (Postgres / MySQL defaults
                               to QueuePool; file SQLite defaults to 1/0)
  pool_pre_ping               Postgres / MySQL only: test a pooled connection each
                               time a call takes it (default true)
  busy_timeout_ms             SQLite only: how long a blocked writer waits for
                               the lock before SQLITE_BUSY (default 250)
  sqlite_synchronous          SQLite only: PRAGMA synchronous mode (default
                               NORMAL — the WAL pairing; set FULL for
                               power-loss durability at ~2.5ms/commit fsync)
  no_subscriber_policy        'error' (default) | 'wait' | 'store'
  no_subscriber_wait_*        wait timeout (30s) and poll interval (100ms)
  orphan_replay_policy        'ttl_all_groups' (default) | 'first_groups' |
                               'expected_groups'
  orphan_retention_seconds    retained-source lifetime (default 86400s)
  expected_consumer_groups    target -> non-empty group list for expected mode
  poll_interval_ms            consumer poll cadence when idle (default 20)
  batch_size                  claim LIMIT per poll (default 100)
  dispatch_concurrency        rows dispatched concurrently per claimed batch
                               (default 10; 1 = sequential)
  reclaim_stale_seconds       a row claimed but not ack'd/failed within this many
                               seconds is treated as orphaned (crashed consumer)
                               and reclaimed by the next claim (default 60);
                               a value above 60 is also how long a call waits for
                               a server that does not answer
  max_delivery_attempts       a message that fails to dispatch this many times is
                               dead-lettered instead of retried forever (default 5)
  retry_backoff_base_seconds  failure backoff before redelivery: base * 2^(n-1),
  retry_backoff_cap_seconds    capped (defaults 0.05s and 5s)
  retention_age_seconds       prune deletes rows that became terminal
                               ('done'/'dead') more than this many seconds ago
                               (default 259200 = 3 days, so dead letters cannot
                               grow unboundedly)
  retention_count             prune keeps only the N rows per
                               (target, consumer_group) that became terminal last
  prune_interval_seconds      how often the consumer's background prune runs
                               (default 300s; set to 0 to disable pruning)

Postgres LISTEN/NOTIFY (a low-latency alternative to polling) is a planned
opt-in and not yet implemented — the transport polls on every dialect.

Fan-out mechanism (how the producer learns the consumer groups): the
producer process (module-isolated) never imports consumer modules, so
consumers self-register their subscriptions in a persistent
``broker_subscription`` table at ``DatabaseConsumer.start()`` time (upsert,
idempotent — never auto-deleted, so a rollback still finds its backlog). A
consumer claims only rows for the targets it currently consumes; at start it
logs one WARNING per target its group still holds but no longer consumes
(``stale_targets``), and ``drop_group(group, targets=...)`` — behind
``modulith broker drop-group <group> --target <t>`` — is the only way such a
subscription and its undelivered rows are removed. ``DatabaseBroker.publish()`` looks up every
group subscribed to the target and inserts one ``broker_message`` row per
group in a single transaction. With no registered group, the default ``error``
policy raises ``NoSubscribersError`` without writing a row. ``wait`` polls in
fresh transactions until a group appears or its monotonic deadline expires;
``store`` retains one source until its replay policy has materialized the
required per-group queue rows or its database-clock TTL expires.

Claim path (competing consumers): ``FOR UPDATE SKIP LOCKED`` on Postgres,
MySQL 8.0.1+ and MariaDB 10.6+ lets concurrent consumers partition the backlog
instead of blocking or double-claiming (see ``_supports_skip_locked``). An
older MySQL-family server is rejected with a ``ConfigurationError``
(``_require_skip_locked``), never given an unlocked claim. SQLite has no row locking at
all and rejects the clause, so the claim opens with ``BEGIN IMMEDIATE``:
claims on one file run one at a time and never hand a row to two consumers,
but they do not run in parallel the way Postgres/MySQL claims do. SQLite is
hardened for best-effort multi-process use: WAL journaling + ``busy_timeout``
on every connection (``_install_sqlite_pragmas``) plus a bounded application
retry on a transient "database is locked" (``_write`` /
``_SQLITE_BUSY_MAX_RETRIES``, needed because SQLite raises SQLITE_BUSY
immediately — ignoring busy_timeout — when a read lock upgrades to a write
lock, as a deferred transaction's first write does).

Retention: terminal rows ('done' left by ``completion_mode='mark'``, and
'dead' letters) accumulate unless pruned. ``DatabaseBroker.prune()`` deletes
them by age (``retention_age_seconds``) and/or by count (``retention_count``,
the last N per ``(target, consumer_group)``); pending/claimed rows are never
touched, so prune can never drop an undelivered message. ``DatabaseConsumer``
runs it on a background interval when either retention knob is configured.
The same prune path always removes expired retained sources and their replay
ledgers; publish/subscribe also remove them lazily before replay-sensitive work.
Corollary: a consumer group that stops consuming permanently (a module
retired without dropping its ``broker_subscription`` rows) keeps accumulating
'pending' rows that prune will never delete — undelivered work is never
pruned by design. ``modulith run --topology processes`` warns about such a
group at startup; ``modulith broker drop-group <group>`` (``drop_group``)
removes its subscription rows and undelivered messages when decommissioning
a module.

Resilience posture mirrors ``modulith._consumer.BrokerConsumer``: a
background poll loop with capped exponential backoff on backend errors, a time
limit on every call to a server (``_answer_within``), a retry of transactions
the server rolled back (``_retry_rolled_back``),
``stop()`` that never raises, poison messages (undeserializable payload or
missing ``event_type``) dead-lettered immediately, and dispatch failures
retried with backoff up to an attempt cap before being dead-lettered. A
consumer that crashes between claim and ack leaves its row in ``claimed``;
the next claim reclaims it once ``claimed_at`` is older than the reclaim
window (``_DEFAULT_RECLAIM_STALE_S``, default 60s), the DB analogue of the
Redis adapter's XAUTOCLAIM reclaim — this is what keeps delivery at-least-once
across a consumer crash.

While a claimed batch is in flight, its owner re-stamps ``claimed_at`` every
``reclaim_stale_seconds / 3`` (``renew_claims``, owner-guarded — the same
one-third-lease cadence as the outbox claim renewal), so a batch whose total
dispatch time exceeds the reclaim window is never reclaimed and
double-dispatched mid-flight. Renewal stops the moment the process dies,
which restores the crash-reclaim guarantee above.
"""

from __future__ import annotations

import asyncio
import functools
import hashlib
import json
import logging
import math
import os
import random
import re
import socket
import threading
import time
import traceback
import weakref
from collections.abc import AsyncIterator, Awaitable, Callable, Coroutine
from contextlib import AbstractAsyncContextManager, AsyncExitStack, asynccontextmanager, suppress
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Concatenate, NoReturn, ParamSpec, TypeVar, cast
from uuid import NAMESPACE_URL, uuid4, uuid5

from modulith import (
    BrokerRegistry,
    ConfigurationError,
    Consumer,
    ConsumerRegistry,
    ConsumerSpec,
    hookimpl,
)

from .._error_text import exception_text, masked_url
from ..config import (
    _ENV_FALSE,
    _ENV_TRUE,
    DEFAULT_BROKER_DB_FILENAME,
    DEFAULT_MAX_PAYLOAD_BYTES,
    DEFAULT_RETRY_BACKOFF_BASE_SECONDS,
    DEFAULT_RETRY_BACKOFF_CAP_SECONDS,
    MAX_PAYLOAD_BYTES,
    _expected_groups_target,
    _redact_broker_url,
    _redact_urls,
    _refuse_misread_url,
    _sqlalchemy_url,
    _validate_retry_backoff,
    _validate_sql_schema,
    retry_backoff_s,
)
from ._consumer_protocol import (
    RECLAIMED_MID_DISPATCH,
    ClaimBatch,
    RenewalCount,
    log_charged_reclaim,
    log_dead_letter,
)
from ._dead_letter import DeadLetter
from ._delivery_dispatch import _wait_for_store_task
from ._polling_consumer import PollingConsumer
from ._state_path import default_state_directory, resolve_state_file

logger = logging.getLogger("modulith.adapters.db")

_DB_SCHEME = "database"
_DEFAULT_COMPLETION_MODE = "delete"
# Valid completion modes: 'delete' removes the row on ack (small table);
# 'mark' keeps it as 'done' for the prune job. Validated in DatabaseBroker.
_COMPLETION_MODES = frozenset({"delete", "mark"})
_DEFAULT_BATCH_SIZE = 100
_DEFAULT_DISPATCH_CONCURRENCY = 10
_DEFAULT_POLL_INTERVAL_S = 0.02
_DEFAULT_NO_SUBSCRIBER_POLICY = "error"
_DEFAULT_NO_SUBSCRIBER_WAIT_TIMEOUT_S = 30.0
_DEFAULT_NO_SUBSCRIBER_WAIT_POLL_INTERVAL_S = 0.1
_NO_SUBSCRIBER_POLICIES = frozenset({"error", "store", "wait"})
_DEFAULT_ORPHAN_REPLAY_POLICY = "ttl_all_groups"
_ORPHAN_REPLAY_POLICIES = frozenset({"ttl_all_groups", "first_groups", "expected_groups"})
_DEFAULT_ORPHAN_RETENTION_S = 86400.0
# must match _MAX_ORPHAN_RETENTION_S in shm_broker.py; keeps the stored
# publication's expires_at (now + timedelta) far from datetime's overflow.
_MAX_ORPHAN_RETENTION_S = 100 * 365 * 86400.0

# Default terminal-row retention applied by the consumer factory when
# ``retention_age_seconds`` is not configured: dead-lettered rows (and 'done'
# rows in mark mode) are pruned after 3 days. Long enough to notice and
# inspect a Friday-night poison message on Monday; short enough that a
# chronic poison producer cannot grow the table unboundedly. Disable the
# background prune entirely with ``prune_interval_seconds = 0``.
_DEFAULT_RETENTION_AGE_S = 3 * 86400.0

# The two terminal statuses prune is allowed to delete. 'pending'/'claimed'
# rows are undelivered work and must NEVER be pruned (that would be message
# loss), so every prune query is filtered to exactly these.
_TERMINAL_STATUSES = ("done", "dead")

# VARCHAR lengths for the broker tables. MySQL rejects an unbounded VARCHAR, so
# every String column carries an explicit length. Mirror these EXACTLY in
# migrations/versions/0002_broker_message.py and 0004_broker_retained_messages.py.
_ID_LEN = 64  # UUID hex (36) + headroom for alternative id schemes
_TARGET_LEN = 255  # event FQN routing key (PK/indexed -> must be bounded)
_GROUP_LEN = 255  # "modulith-<module>" consumer group (PK/indexed)
_EVENT_TYPE_LEN = 255  # event FQN for deserialize
_STATUS_LEN = 32  # 'pending' | 'claimed' | 'done' | 'dead' (indexed)
_CLAIMED_BY_LEN = 255  # "<module>:<pid>" claimant id

# A row claimed but not ACK'd/failed within this many seconds is treated as
# orphaned (the claiming consumer crashed between claim and ack) and reclaimed
# by the next claim. The DB equivalent of the Redis adapter's
# ``reclaim_min_idle_ms`` (default 60s). Idle-time based, with NO crash/liveness
# detection: a healthy-but-slow consumer whose dispatch outlasts this window has
# its in-flight row reclaimed and double-dispatched — keep it above worst-case
# listener latency; listeners must be idempotent regardless (at-least-once).
_DEFAULT_RECLAIM_STALE_S = 60.0

# A message that fails to dispatch this many times is dead-lettered rather
# than retried forever. Mirrors modulith._consumer._MAX_DELIVERY_ATTEMPTS.
_MAX_DELIVERY_ATTEMPTS = 5

# Dialects that support ``FOR UPDATE SKIP LOCKED``. SQLite has no row
# locking and rejects the clause outright, so it must never be issued there.
# MariaDB reports its own dialect name ("mariadb", not "mysql") and has
# supported SKIP LOCKED since 10.6 (2021) — it must be listed here or a
# ``mariadb://`` URL falls back to the SQLite-style plain claim and loses the
# competing-consumer partitioning it is fully capable of. A MariaDB server
# reached through ``mysql+aiomysql://`` reports ``mysql`` with
# ``dialect.is_mariadb`` set, so the MySQL-family gate reads the server version.
_SKIP_LOCKED_DIALECTS = frozenset({"postgresql", "mysql", "mariadb"})
_MYSQL_FAMILY_DIALECTS = frozenset({"mysql", "mariadb"})
_MYSQL_SKIP_LOCKED_MINIMUM = (8, 0, 1)
_MARIADB_SKIP_LOCKED_MINIMUM = (10, 6)

# SQLite ``busy_timeout`` (ms) applied to every connection when none is
# configured: how long a blocked writer waits for the lock before raising
# SQLITE_BUSY. Kept short (250ms) so app-level retries stay in control of the
# total budget — a 5s timeout per attempt would stretch
# ``_SQLITE_BUSY_MAX_RETRIES`` toward tens of seconds under multi-worker
# startup contention.
_DEFAULT_SQLITE_BUSY_TIMEOUT_MS = 250

# App-level retry budget for a transient SQLite "database is locked" error.
# ``busy_timeout`` handles short wait-for-lock cases, but SQLite returns
# SQLITE_BUSY *immediately* (ignoring busy_timeout) when a transaction upgrades
# a read lock to a write lock under contention — exactly what claim_batch's
# SELECT-then-UPDATE does — so a bounded application retry is still needed.
# Wall budget caps the sum of (busy_timeout waits + geometric sleeps) so a
# contended fleet cannot stall a single write for 8 x busy_timeout.
_SQLITE_BUSY_MAX_RETRIES = 8
_SQLITE_BUSY_TOTAL_BUDGET_S = 2.0
# Longest a SQLite write waits for a connection from the broker's pool, kept
# apart from the lock budget above (see _write); SQLAlchemy's own pool_timeout.
_SQLITE_CONNECTION_WAIT_S = 30.0
# An injected SQLite StaticPool hands every checkout the same connection.
# Its users, including brokers sharing that pool, must take turns until checkin.
_sqlite_static_locks: weakref.WeakKeyDictionary[Any, asyncio.Lock] = weakref.WeakKeyDictionary()
# Schema create is startup-only and may wait on a peer's create_all; allow a
# longer wall budget / retry count than the hot-path write retries.
_SQLITE_SCHEMA_BUSY_BUDGET_S = 15.0
_SQLITE_SCHEMA_BUSY_MAX_RETRIES = 32

# How long a call to a Postgres / MySQL server may go unanswered before it fails
# with TimeoutError; ``reclaim_stale_seconds`` raises it when larger. Neither
# driver has a limit of its own, so without one a frozen server or a dropped
# network flow blocks a publish forever. Longer than any wait the server ends by
# itself, such as MySQL's 50s innodb_lock_wait_timeout.
_SERVER_CALL_TIMEOUT_S = 60.0
# A claim or prune scans tables of any size, and a slow one must finish in the
# end. Each claim cut off doubles the limit of the next, up to this many times the
# limit above, so that one on a dead connection does not wait as long as a slow one.
_CLAIM_TIMEOUT_FACTOR = 10.0
_PRUNE_TIMEOUT_S = 6 * 3600.0
_CLOSE_TIMEOUT_S = 5.0

# MySQL named locks are connection-scoped, so the implementation holds them
# until the replay transaction commits and then releases them explicitly.
# Total wall budget for winning every named lock a target-locked write needs.
_TARGET_LOCK_TIMEOUT_S = 30
# How long ONE attempt waits inside GET_LOCK before giving its pooled
# connection back and retrying. Waiting the whole budget in a single call keeps
# the connection checked out for the entire wait, so a handful of publishers
# contending for one target could occupy every slot in the pool and make
# unrelated claims, acks and prunes fail with a QueuePool timeout against a
# perfectly healthy database.
_TARGET_LOCK_ATTEMPT_WAIT_S = 1

# How many retained-message ids one statement may bind, and how many retained
# sources one replay page holds. Far below every driver's bind-parameter limit
# (SQLite 32,766; asyncpg 32,767) so a large retained table still deletes and
# replays; small enough that a replay page's payloads stay a bounded working
# set rather than the whole table.
_RETAINED_ID_CHUNK = 500


class NoSubscribersError(RuntimeError):
    """Raised when a database-broker target has no subscribed consumer group."""

    def __init__(self, target: str, timeout_seconds: float | None = None) -> None:
        self.target = target
        self.timeout_seconds = timeout_seconds
        message = f"database broker target {target!r} has no subscribers"
        if timeout_seconds is not None:
            message += f"; timed out after {timeout_seconds:g} seconds"
        super().__init__(message)


def _validate_choice(value: Any, option_name: str, allowed: frozenset[str]) -> str:
    if type(value) is not str or value not in allowed:
        raise ConfigurationError(f"{option_name} must be one of {sorted(allowed)}, got {value!r}")
    return value


def _positive_finite_float(value: Any, option_name: str) -> float:
    if isinstance(value, bool):
        raise ConfigurationError(
            f"{option_name} must be a finite number greater than 0, got {value!r}"
        )
    try:
        number = float(value)
    except (TypeError, ValueError) as exc:
        raise ConfigurationError(
            f"{option_name} must be a finite number greater than 0, got {value!r}"
        ) from exc
    if not math.isfinite(number) or number <= 0:
        raise ConfigurationError(
            f"{option_name} must be a finite number greater than 0, got {value!r}"
        )
    return number


def _non_negative_finite_float(value: Any, option_name: str) -> float:
    if isinstance(value, bool):
        raise ConfigurationError(
            f"{option_name} must be a finite number greater than or equal to 0, got {value!r}"
        )
    try:
        number = float(value)
    except (TypeError, ValueError) as exc:
        raise ConfigurationError(
            f"{option_name} must be a finite number greater than or equal to 0, got {value!r}"
        ) from exc
    if not math.isfinite(number) or number < 0:
        raise ConfigurationError(
            f"{option_name} must be a finite number greater than or equal to 0, got {value!r}"
        )
    return number


def _positive_int(value: Any, option_name: str) -> int:
    if type(value) is not int or value < 1:
        raise ConfigurationError(
            f"{option_name} must be a non-boolean integer greater than or equal to 1, got {value!r}"
        )
    return value


def _non_negative_int(value: Any, option_name: str) -> int:
    if type(value) is not int or value < 0:
        raise ConfigurationError(
            f"{option_name} must be a non-boolean integer greater than or equal to 0, got {value!r}"
        )
    return value


def _validate_expected_consumer_groups(value: Any) -> dict[str, list[str]]:
    if type(value) is not dict:
        raise ConfigurationError(
            "expected_consumer_groups must map non-empty targets to non-empty lists "
            f"of group strings, got {value!r}"
        )
    normalized: dict[str, list[str]] = {}
    for target, groups in value.items():
        if (
            type(target) is not str
            or not _expected_groups_target(target)
            or type(groups) is not list
            or not groups
            or any(type(group) is not str or not group.strip() for group in groups)
        ):
            raise ConfigurationError(
                "expected_consumer_groups must map non-empty targets to non-empty lists "
                f"of group strings, got {target!r}: {groups!r}"
            )
        merged = normalized.setdefault(_expected_groups_target(target), [])
        merged.extend(group for group in groups if group not in merged)
    return normalized


def _sqlite_busy_delay(attempt: int) -> float:
    """Sleep before retrying a SQLITE_BUSY write: geometric from 2ms, capped
    at 50ms, plus 0-3ms jitter.

    Deliberately NOT ``retry_backoff_s``: that scale (50ms..5s) is sized for
    backend outages, while a busy collision on a local SQLite file usually
    clears in single-digit milliseconds. Sleeping 50ms+ per collision pushes
    steady-state delivery p50 from ~20ms to ~200ms under concurrent publish
    + claim traffic (the claim's read->write lock upgrade
    raises SQLITE_BUSY immediately, so collisions are routine, not
    exceptional). Early attempts stay in the 2-11ms range for the common
    fast-clear case; the geometric growth (capped at 50ms) restores a ~170ms
    total budget across ``_SQLITE_BUSY_MAX_RETRIES`` for a writer holding the
    lock longer — a 100-row claim commit or a prune sweep. Jitter
    decorrelates the colliding writers.
    """
    return min(0.002 * (2.0 ** (attempt - 1)), 0.05) + random.uniform(0.0, 0.003)


def _owned(message: Any, row_id: str, consumer_name: str) -> tuple[Any, ...]:
    """WHERE predicate identifying a row THIS consumer currently owns:
    matching id AND still 'claimed' AND still claimed by ``consumer_name``.

    Every completion path (ack/fail/dead_letter) filters on this so a late
    write from a healthy-but-slow consumer whose row was already reclaimed —
    and possibly moved to a terminal state — by a peer is a no-op (a
    compare-and-swap), never resurrecting a terminal row or clobbering the row
    another consumer now owns."""
    return (
        message.c.id == row_id,
        message.c.status == "claimed",
        message.c.claimed_by == consumer_name,
    )


def _rowcount(result: Any) -> int:
    """Best-effort affected-row count from a DELETE/UPDATE ``CursorResult``.

    ``rowcount`` is well-defined for DML on the drivers this adapter targets
    (asyncpg / aiomysql / aiosqlite), but can be ``-1`` ("unknown") on some
    backends — clamp that to 0 so the prune tally stays a non-negative count
    (it is informational / logged, never load-bearing).
    """
    rc = result.rowcount
    return rc if isinstance(rc, int) and rc > 0 else 0


def _is_sqlite_locked(exc: BaseException) -> bool:
    """True for a transient SQLite lock (``OperationalError`` whose message is
    'database is locked' / 'database table is locked') — the retryable
    contention signal. Schema / integrity / programming errors are never
    retried (they can't succeed on a re-run)."""
    from sqlalchemy.exc import OperationalError

    if not isinstance(exc, OperationalError):
        return False
    orig = getattr(exc, "orig", None)
    message = (str(orig) if orig is not None else str(exc)).lower()
    return "database is locked" in message or "database table is locked" in message


def _is_sqlite_table_locked(exc: BaseException) -> bool:
    """True for a shared-cache table lock ('database table is locked',
    SQLITE_LOCKED), which SQLite reports at once instead of waiting out
    ``busy_timeout`` as it does for SQLITE_BUSY."""
    orig = getattr(exc, "orig", None)
    message = (str(orig) if orig is not None else str(exc)).lower()
    return _is_sqlite_locked(exc) and "database table is locked" in message


# ER_WARN_I_S_SKIPPED_TABLE: the existence check met a table a peer is creating.
_MYSQL_CONCURRENT_DDL = 1684


def _is_already_exists(exc: BaseException) -> bool:
    """True for a 'relation/table already exists' DDL error across the three
    supported dialects — the benign loser of a cross-process CREATE TABLE race.

    ``metadata.create_all`` runs a SELECT-then-CREATE per table (checkfirst),
    so two workers bootstrapping the same fresh DB can both pass the existence
    check and both issue CREATE; the loser gets Postgres 'already exists',
    MySQL 1050 'Table ... already exists', or SQLite 'table ... already
    exists' — all of which carry the 'already exists' substring. PostgreSQL
    reports a peer still creating the table as a unique violation in its
    catalog (``_is_pg_catalog_unique_race``), and MySQL as error 1684. The
    column backfill in ``_add_missing_message_columns`` races the same way;
    its loser gets 'duplicate column name' on MySQL and SQLite."""
    from sqlalchemy.exc import OperationalError, ProgrammingError

    if _is_pg_catalog_unique_race(exc):
        return True
    if not isinstance(exc, OperationalError | ProgrammingError):
        return False
    orig = getattr(exc, "orig", None)
    if _mysql_errno(exc) == _MYSQL_CONCURRENT_DDL:
        return True
    message = (str(orig) if orig is not None else str(exc)).lower()
    return "already exists" in message or "duplicate column name" in message


def _add_missing_message_columns(connection: Any, schema: str | None) -> None:
    """Add ``broker_message`` columns newer than a self-bootstrapped table.

    ``metadata.create_all`` skips a table that already exists, so a
    self-bootstrapped table lacking ``dispatch_started`` would never gain it.
    Migration 0006 adds the same column for alembic-managed
    databases and skips it when this backfill already ran.
    """
    from sqlalchemy import inspect
    from sqlalchemy.schema import CreateColumn

    _, _, message = broker_schema()
    column = message.c.dispatch_started
    # Reflection and raw DDL bypass schema_translate_map, which is how both the
    # ``schema`` engine option and an injected engine route the broker tables.
    translate = connection.get_execution_options().get("schema_translate_map") or {}
    schema = translate.get(None, schema)
    existing = {col["name"] for col in inspect(connection).get_columns(message.name, schema=schema)}
    if column.name in existing:
        return
    preparer = connection.dialect.identifier_preparer
    table = preparer.quote(message.name)
    if schema:
        table = f"{preparer.quote_schema(schema)}.{table}"
    column_ddl = CreateColumn(column).compile(dialect=connection.dialect)
    try:
        connection.exec_driver_sql(f"ALTER TABLE {table} ADD COLUMN {column_ddl}")
    except Exception as exc:
        if not _is_privilege_error(exc):
            raise
        raise ConfigurationError(
            f"the broker table {message.name!r} lacks the {column.name!r} column and the "
            "database role cannot add it (it does not own the table). Run `modulith migrate` "
            "with the table owner's credentials to apply migration "
            "0006_broker_dispatch_started, then start the application again."
        ) from exc


def _is_privilege_error(exc: BaseException) -> bool:
    """True for a DDL refusal because the role lacks privileges: PostgreSQL
    ``must be owner of`` / ``permission denied`` (SQLSTATE 42501) or MySQL
    ``ALTER command denied`` (error 1142)."""
    from sqlalchemy.exc import DBAPIError

    if not isinstance(exc, DBAPIError):
        return False
    orig = exc.orig
    message = (str(orig) if orig is not None else str(exc)).lower()
    return any(
        marker in message for marker in ("must be owner of", "permission denied", "command denied")
    )


def _pg_error(exc: BaseException) -> tuple[str | None, str | None]:
    """The SQLSTATE and constraint name of a wrapped PostgreSQL error, if any."""
    orig = getattr(exc, "orig", None)
    cause = getattr(orig, "__cause__", None)
    sqlstate = (
        getattr(orig, "sqlstate", None)
        or getattr(orig, "pgcode", None)
        or getattr(cause, "sqlstate", None)
    )
    diag = getattr(orig, "diag", None)
    cause_diag = getattr(cause, "diag", None)
    constraint = (
        getattr(orig, "constraint_name", None)
        or getattr(diag, "constraint_name", None)
        or getattr(cause, "constraint_name", None)
        or getattr(cause_diag, "constraint_name", None)
    )
    return sqlstate, constraint


def _mysql_errno(exc: BaseException) -> int | None:
    args = getattr(getattr(exc, "orig", None), "args", ())
    return args[0] if args and type(args[0]) is int else None


# Unique indexes on the PostgreSQL catalog that a CREATE SCHEMA or CREATE TABLE
# trips over when a peer commits the same one between its check and its insert.
_PG_CATALOG_INDEXES = frozenset(
    {"pg_namespace_nspname_index", "pg_type_typname_nsp_index", "pg_class_relname_nsp_index"}
)


def _is_pg_catalog_unique_race(exc: BaseException) -> bool:
    """True only for PostgreSQL's concurrent CREATE SCHEMA / CREATE TABLE unique race."""
    from sqlalchemy.exc import IntegrityError

    if not isinstance(exc, IntegrityError):
        return False
    sqlstate, constraint = _pg_error(exc)
    return sqlstate == "23505" and constraint in _PG_CATALOG_INDEXES


# ER_LOCK_DEADLOCK. Not 1205 (lock wait timeout): that call already waited 50s,
# and InnoDB rolls back only its last statement.
_MYSQL_DEADLOCK = 1213
# serialization_failure, deadlock_detected
_PG_CONFLICTS = frozenset({"40001", "40P01"})


def _is_rolled_back_conflict(exc: BaseException) -> bool:
    """True when the server rolled the whole transaction back to settle a conflict
    with another one, so running it again is safe even if COMMIT reported it."""
    from sqlalchemy.exc import DBAPIError

    return isinstance(exc, DBAPIError) and (
        _mysql_errno(exc) == _MYSQL_DEADLOCK or _pg_error(exc)[0] in _PG_CONFLICTS
    )


def _is_lost_connection(exc: BaseException) -> bool:
    from sqlalchemy.exc import DBAPIError

    return isinstance(exc, DBAPIError) and exc.connection_invalidated


_VERSION_SEPARATOR = re.compile(r"[.\-+]")
_VERSION_TOKEN = re.compile(r"(\d+)(?:a|b|c)?|(MariaDB\w*)")


def _mysql_family_release(
    dialect: Any, reported: str | None
) -> tuple[bool, tuple[int, ...] | None]:
    """Whether the server is MariaDB, and its release (``None`` when unknown).

    ``reported`` is the server's own ``VERSION()``. The release is its first
    three numbers, after MariaDB's ``5.5.5-`` compatibility prefix, and unknown
    when no number precedes the ``MariaDB`` token. The dialect's parsed
    ``server_version_info`` is not used: SQLAlchemy 2.1 keeps only the three
    numbers just before that token, which for Enterprise builds such as
    ``10.6.12-8-MariaDB-enterprise`` are minor, patch and build.
    """
    mariadb = bool(getattr(dialect, "is_mariadb", False))
    if reported is None:
        return mariadb, None
    numbers: list[int] = []
    for token in _VERSION_SEPARATOR.split(reported):
        match = _VERSION_TOKEN.fullmatch(token)
        if match is None:
            continue
        if match.group(2):
            if numbers[:3] == [5, 5, 5]:
                numbers = numbers[3:]
            return True, tuple(numbers[:3]) or None
        numbers.append(int(match.group(1)))
    return mariadb, tuple(numbers[:3]) or None


def _skip_locked_minimum(mariadb: bool) -> tuple[int, ...]:
    return _MARIADB_SKIP_LOCKED_MINIMUM if mariadb else _MYSQL_SKIP_LOCKED_MINIMUM


def _supports_skip_locked(engine: Any, reported: str | None) -> bool:
    """True when ``engine``'s connected server supports ``FOR UPDATE SKIP LOCKED``.

    Postgres always does. MySQL does from 8.0.1 and MariaDB from 10.6, judged
    by ``reported``, the server's ``VERSION()``; older servers reject the clause
    as a syntax error, and an unknown version is never assumed to parse it.
    SQLite has no row locking and raises a CompileError if the clause is
    issued, so the claim query gates on this before adding
    ``.with_for_update(skip_locked=True)``.
    """
    dialect = engine.dialect
    if dialect.name not in _SKIP_LOCKED_DIALECTS:
        return False
    if dialect.name not in _MYSQL_FAMILY_DIALECTS:
        return True
    mariadb, release = _mysql_family_release(dialect, reported)
    return release is not None and release >= _skip_locked_minimum(mariadb)


def _require_skip_locked(engine: Any, reported: str | None) -> None:
    """Reject a MySQL-family server that cannot run the locked claim.

    The plain claim is not a fallback there: two consumers' consistent reads
    return the same pending rows and both claim them.
    """
    dialect = engine.dialect
    if dialect.name not in _MYSQL_FAMILY_DIALECTS or _supports_skip_locked(engine, reported):
        return
    detail = "its version is unknown" if reported is None else f"VERSION() reports {reported!r}"
    mysql = ".".join(map(str, _MYSQL_SKIP_LOCKED_MINIMUM))
    mariadb = ".".join(map(str, _MARIADB_SKIP_LOCKED_MINIMUM))
    raise ConfigurationError(
        "The database broker claims messages with FOR UPDATE SKIP LOCKED, which the "
        f"connected server does not support ({detail}); MySQL {mysql} or newer, or "
        f"MariaDB {mariadb} or newer, is required."
    )


_P = ParamSpec("_P")
_R = TypeVar("_R")


def _on_owning_loop(
    method: Callable[Concatenate[DatabaseBroker, _P], Coroutine[Any, Any, _R]],
) -> Callable[Concatenate[DatabaseBroker, _P], Coroutine[Any, Any, _R]]:
    """Run a broker coroutine on the event loop that owns the engine's pool.

    asyncpg and aiomysql connections are bound to the loop that opened them,
    and one pool serves every loop, so a call from any other running loop (the
    sync API's daemon-thread loop, for one) is submitted to the owning loop and
    awaited from here. A call already on the owning loop runs directly.

    The owning loop must stay running and unblocked: a submitted call waits on
    it. An owner that stops before serving the call fails the caller with a
    ``RuntimeError``; an owner that stays running but does not start it within
    ``_CROSS_LOOP_WAIT_SECONDS`` fails it with a ``TimeoutError``. Either way
    the submitted call is cancelled. A started call is not timed: it runs as
    long as it would on the owning loop, such as a publish under the ``wait``
    no-subscriber policy.
    """

    @functools.wraps(method)
    async def run(self: DatabaseBroker, /, *args: _P.args, **kwargs: _P.kwargs) -> _R:
        owner = self._check_cross_loop_usage()
        if owner is None:
            return await method(self, *args, **kwargs)
        return await _run_on_loop(owner, method(self, *args, **kwargs), method.__qualname__)

    return run


# Longest a call waits for the loop that owns the engine to start it before
# failing; far above any legitimate delay, since a stopped owner never resumes.
_CROSS_LOOP_WAIT_SECONDS = 30.0
# How often a waiting call re-checks that the owning loop still runs.
_OWNER_POLL_SECONDS = 0.1


async def _run_on_loop(
    owner: asyncio.AbstractEventLoop, coro: Coroutine[Any, Any, _R], name: str
) -> _R:
    """Run ``coro`` on ``owner`` and await its result from the running loop."""
    stopped = RuntimeError(
        f"The event loop that owns the DatabaseBroker engine stopped before it served {name}."
    )
    # Queued ahead of the call, so it is set once the owner gets to the call.
    picked_up = threading.Event()
    try:
        owner.call_soon_threadsafe(picked_up.set)
        future = asyncio.run_coroutine_threadsafe(coro, owner)
    except RuntimeError:
        coro.close()
        raise stopped from None
    wrapped = asyncio.wrap_future(future)
    clock = asyncio.get_running_loop()
    deadline = clock.time() + _CROSS_LOOP_WAIT_SECONDS
    try:
        while True:
            # A call the owner has started runs as long as it would there.
            remaining = math.inf if picked_up.is_set() else deadline - clock.time()
            done, _ = await asyncio.wait(
                {wrapped}, timeout=max(0.0, min(_OWNER_POLL_SECONDS, remaining))
            )
            if done:
                # an owner shutting down cancels the call it never ran
                if wrapped.cancelled():
                    raise stopped
                return wrapped.result()
            if not owner.is_running():
                raise stopped
            if remaining <= 0:
                raise TimeoutError(
                    f"The event loop that owns the DatabaseBroker engine did not serve "
                    f"{name} within {_CROSS_LOOP_WAIT_SECONDS:g} s; it must stay running "
                    "and unblocked."
                )
    finally:
        if not future.done() and not owner.is_closed():
            future.cancel()


def _socket_of(dbapi_connection: Any) -> Any:
    """The socket under a driver connection's asyncio transport, or None:
    aiomysql and asyncmy keep their stream writer as ``_writer``, asyncpg its
    transport as ``_transport``."""
    driver_connection = getattr(dbapi_connection, "driver_connection", None)
    transport = getattr(getattr(driver_connection, "_writer", None), "transport", None)
    if transport is None:
        transport = getattr(driver_connection, "_transport", None)
    get_extra_info = getattr(transport, "get_extra_info", None)
    return None if get_extra_info is None else get_extra_info("socket")


def _terminate_idle_connections(pool: Any, dialect: Any) -> None:
    """Free what the idle connections of an abandoned pool hold, whose event
    loop may have stopped or whose server may never answer, at once rather than
    when the garbage collector next finds them.

    This is the call SQLAlchemy makes on an async connection the collector
    finds, ``do_terminate`` outside a greenlet, which needs no running loop.
    aiosqlite stops the connection's thread and closes its database. asyncpg
    tells the server to end the session, but closes its socket through the
    stopped loop. aiomysql closes only through that loop, and psycopg only
    through a ``close()`` to await, so the socket is shut down here, which ends
    the session. Each socket's file descriptor still waits for the collector.
    """
    from sqlalchemy.util.queue import Empty

    idle = getattr(pool, "_pool", None)  # a QueuePool's idle connection records
    while idle is not None:
        try:
            record = idle.get(False)
        except Empty:
            return
        if record.dbapi_connection is not None:
            _terminate_connection(record.dbapi_connection, dialect)
            record.dbapi_connection = None


def _terminate_connection(dbapi_connection: Any, dialect: Any) -> None:
    pgconn = getattr(getattr(dbapi_connection, "driver_connection", None), "pgconn", None)
    if pgconn is not None:  # psycopg, whose waiting call wakes only on its socket
        with (
            suppress(Exception),  # psycopg's own error on a closed one
            socket.fromfd(pgconn.socket, socket.AF_INET, socket.SOCK_STREAM) as duplicate,
        ):
            duplicate.shutdown(socket.SHUT_RDWR)
        return
    sock = _socket_of(dbapi_connection)
    # The driver may then raise on the closed loop; nothing is left to undo.
    with suppress(Exception):
        dialect.do_terminate(dbapi_connection)
    if sock is not None:
        with suppress(OSError):  # such as one the server already closed
            sock.shutdown(socket.SHUT_RDWR)


# What a forked child copied of its parent's pools, kept unused while it runs:
# using, ending or closing one of their connections there takes over or ends the
# parent's session, and so can freeing one (asyncpg's and aiomysql's finalizers
# end or close it through the parent's loop).
_parents_pools: list[Any] = []


def _keep_parents_pools(sync_engine: Any, *kept: Any) -> None:
    """In a forked child, give ``sync_engine`` a pool of its own, and keep its
    copy of the parent's pool, and ``kept``, untouched until the child exits."""
    _parents_pools.extend((sync_engine.pool, *kept))
    sync_engine.dispose(close=False)


_live_brokers: weakref.WeakSet[DatabaseBroker] = weakref.WeakSet()


def _forget_owner_in_child() -> None:
    """Give each live broker in a forked child a new lock, no owning loop and a
    pool of its own, as in a new process.

    A copied lock stays locked for good when another parent thread held it
    at fork time, because no child thread exists to release it. The parent's
    loops never run in the child: a call would wait for one copied running,
    and taking over one copied stopped would end the parent's connections.

    shortcut: a child forked while the parent writes to a SQLite broker file
    keeps SQLite's copied lock on that file, and each of its own writes there
    fails as locked. Waiting before the fork could deadlock, since the forking
    thread may run the loop that owns the write. Use the ``spawn`` start method,
    or a database server, where children publish."""
    for broker in _live_brokers:
        broker._owner_lock = threading.Lock()
        broker._used_loop_ref = None
        _keep_parents_pools(broker._engine.sync_engine)


if hasattr(os, "register_at_fork"):  # absent on Windows
    os.register_at_fork(after_in_child=_forget_owner_in_child)


_MISSING_EXTRA = (
    "The 'database' broker requires SQLAlchemy (async) plus a DB driver. "
    "Install the extra: pip install 'modupy[database]'"
)
_URL_SETTING = "the database broker url ([tool.modulith.broker_options].url or MODULITH_BROKER_URL)"
_ASYNC_DRIVERS = {
    "postgres": "postgresql+asyncpg",
    "postgresql": "postgresql+asyncpg",
    "mysql": "mysql+aiomysql",
    "mariadb": "mariadb+aiomysql",
    "sqlite": "sqlite+aiosqlite",
}


def _is_sqlite_url(url: Any) -> bool:
    """True when ``url`` names the SQLite backend (any driver), resolved via
    ``make_url`` rather than string-matching so ``sqlite+aiosqlite://`` and a
    bare ``sqlite://`` both classify correctly. Accepts a SQLAlchemy ``URL``
    object too — callers must not ``str()`` a URL whose path contains ``?``.
    """
    backend: str = _parse_url(url).get_backend_name()
    return backend == "sqlite"


def _parse_url(url: Any) -> Any:
    """``make_url``, raising ConfigurationError for a URL it cannot parse."""
    return _use_url(url, _sqlalchemy_url)


def _use_url(url: Any, attempt: Callable[[Any], _R]) -> _R:
    """``attempt(url)``, raising ConfigurationError for a URL it cannot use."""
    import sqlite3

    try:
        from sqlalchemy.exc import SQLAlchemyError
    except ImportError as exc:
        raise ConfigurationError(_MISSING_EXTRA) from exc

    try:
        return attempt(url)
    except (ImportError, TypeError, ValueError, SQLAlchemyError, sqlite3.Error) as exc:
        failure = exc
    # Raised outside the handler, so the error's __context__ is not ``failure``.
    _raise_unusable_url(url, failure, attempt)


def _is_sqlite_memory_url(url: Any) -> bool:
    """Return whether SQLAlchemy will open this SQLite URL in memory.

    SQLite treats both an empty database path and ``:memory:`` as private
    in-memory databases. URI mode also supports named/shared memory databases;
    SQLAlchemy exposes those URI controls in the parsed query mapping.
    Accepts a SQLAlchemy ``URL`` object (same reason as ``_is_sqlite_url``).
    """
    parsed = _parse_url(url)
    if parsed.get_backend_name() != "sqlite":
        return False
    if parsed.database in (None, "", ":memory:"):
        return True
    if not _sqlite_uri_mode(parsed):
        return False
    return (
        parsed.database == "file::memory:" or str(parsed.query.get("mode", "")).lower() == "memory"
    )


def _sqlite_uri_mode(parsed: Any) -> bool:
    """Whether SQLAlchemy opens this parsed SQLite URL as a SQLite URI: it reads
    the ``uri`` query value as a boolean, so ``1`` and ``yes`` count too."""
    from sqlalchemy.util import asbool

    try:
        return bool(asbool(parsed.query.get("uri", False)))
    except ValueError:
        return False  # SQLAlchemy refuses the value when it builds the engine


_SQLITE_SYNCHRONOUS_MODES = frozenset({"OFF", "NORMAL", "FULL", "EXTRA"})
_DEFAULT_SQLITE_SYNCHRONOUS = "NORMAL"


def _install_sqlite_pragmas(engine: Any, busy_timeout_ms: int, synchronous: str) -> None:
    """Set WAL + ``busy_timeout`` + ``synchronous`` on every new SQLite connection.

    WAL lets one writer and concurrent readers coexist (a plain rollback
    journal serializes them); ``busy_timeout`` makes a blocked writer wait
    rather than erroring immediately — together they make file-backed SQLite a
    workable best-effort multi-process broker. No-op-safe on ``:memory:`` (WAL
    silently downgrades to 'memory'). Installed on the ``sync_engine``'s
    'connect' event — the documented way to run PRAGMAs on an aiosqlite async
    engine (the event fires with the raw DBAPI connection, whose cursor runs
    synchronously by bridging to aiosqlite's connection thread).

    ``synchronous`` defaults to NORMAL — the canonical WAL pairing: commits
    skip the per-commit fsync (measured ~2.6ms each on the delivery path's
    three commits: publish, claim, ack), fsyncing only at WAL checkpoints.
    An application/process crash loses nothing (the WAL survives); only an
    OS crash or power loss can drop the last commits. Deployments that need
    power-loss durability set ``broker_options.sqlite_synchronous = "FULL"``.
    """
    from sqlalchemy import event

    timeout = int(busy_timeout_ms)
    sync_mode = synchronous.upper()
    if sync_mode not in _SQLITE_SYNCHRONOUS_MODES:
        raise ConfigurationError(
            f"sqlite_synchronous must be one of {sorted(_SQLITE_SYNCHRONOUS_MODES)}, "
            f"got {synchronous!r} (broker_options sqlite_synchronous / "
            "MODULITH_BROKER_SQLITE_SYNCHRONOUS)"
        )

    @event.listens_for(engine.sync_engine, "connect")
    def _set_sqlite_pragmas(dbapi_connection: Any, _record: Any) -> None:
        cursor = dbapi_connection.cursor()
        try:
            # busy_timeout FIRST: journal_mode=WAL can itself block on a
            # contended file, and must inherit the wait budget.
            # ``timeout`` is an int and ``sync_mode`` is vetted against the
            # frozen set above -> safe to interpolate (PRAGMA takes no bind
            # params); never a raw user string.
            cursor.execute(f"PRAGMA busy_timeout={timeout}")
            cursor.execute("PRAGMA journal_mode=WAL")
            cursor.execute(f"PRAGMA synchronous={sync_mode}")
        except BaseException:
            # A deadline cancelling this setup leaves the statement already
            # handed to the aiosqlite worker thread running, on a connection the
            # pool never sees. Closing waits for it, so nothing the caller's
            # TimeoutError has already given up on takes the file lock late.
            # The cursor goes with the connection: aiosqlite 0.21+ raises
            # "Connection closed" on a cursor close after it, masking the error.
            dbapi_connection.close()
            raise
        cursor.close()


def _missing_pool_internal() -> str | None:
    """What this release lacks, or has with other parameters, of the SQLAlchemy
    internals ``_checkin_safe_pool``'s records use, as words that follow
    "SQLAlchemy X has", or None: every release from 2.0.0 to 2.1.8 has them all."""
    import inspect

    from sqlalchemy.pool import AsyncAdaptedQueuePool, base

    record = getattr(base, "_ConnectionRecord", None)
    if record is None:
        return "no sqlalchemy.pool.base._ConnectionRecord"
    if not hasattr(AsyncAdaptedQueuePool, "_create_connection"):
        return "no Pool._create_connection"
    fairy = getattr(base, "_ConnectionFairy", None)
    if fairy is None:
        return "no sqlalchemy.pool.base._ConnectionFairy"
    for cls, attribute in (
        (record, "fairy_ref"),
        (record, "dbapi_connection"),
        (fairy, "dbapi_connection"),
        (fairy, "_connection_record"),
    ):
        if not hasattr(cls, attribute):
            return f"no {cls.__name__}.{attribute}"
    empty, positional = inspect.Parameter.empty, inspect.Parameter.POSITIONAL_OR_KEYWORD
    for method, defaults in (
        ("__init__", {"pool": empty, "connect": True}),
        ("invalidate", {"e": None, "soft": False}),
        ("checkin", {"_fairy_was_created": True}),
        ("_checkin_failed", {"err": empty, "_fairy_was_created": True}),
    ):
        function = getattr(record, method, None)
        if function is None:
            return f"no _ConnectionRecord.{method}"
        needed = inspect.Signature(
            [
                inspect.Parameter(name, positional, default=default)
                for name, default in {"self": empty, **defaults}.items()
            ]
        )
        found = [
            p.replace(annotation=empty) for p in inspect.signature(function).parameters.values()
        ]
        # Exactly these, as the overrides take and pass them: one more parameter
        # SQLAlchemy passes would raise TypeError in an override.
        if found != list(needed.parameters.values()):
            return (
                f"_ConnectionRecord.{method}{inspect.Signature(found)}, "
                f"where modupy's pool needs {needed}"
            )
    return None


@functools.cache
def _checkin_safe_pool() -> Any:
    """The pool class of the PostgreSQL and MySQL engines modupy builds.

    A cancel can reach a call while the pool closes one of its connections
    (an anyio cancel scope delivers it again inside the asyncpg or aiomysql
    close). SQLAlchemy then can leave that connection's slot checked out until
    the garbage collector frees it, so a full pool makes the next call wait
    ``pool_timeout`` and fail: before 2.0.55 and 2.1.2 when the connection
    check was interrupted, before 2.0.55 and 2.1.5 when the close of a
    connection the call dropped was, and on every release up to 2.1.8 at
    least when the check found the connection closed. This pool's records
    return the slot in each case. Without the SQLAlchemy internals this needs,
    it is SQLAlchemy's own pool, with a WARNING.
    """
    import sqlalchemy
    from sqlalchemy.pool import AsyncAdaptedQueuePool, ConnectionPoolEntry

    missing = _missing_pool_internal()
    if missing is not None:
        logger.warning(
            "SQLAlchemy %s has %s, so the database broker and outbox engines use "
            "SQLAlchemy's own pool: a call cancelled while that pool closes a "
            "connection can keep the connection's pool slot until garbage collection",
            sqlalchemy.__version__,
            missing,
        )
        return AsyncAdaptedQueuePool
    from sqlalchemy.pool.base import _ConnectionRecord

    class Record(_ConnectionRecord):
        def invalidate(self, e: BaseException | None = None, soft: bool = False) -> None:
            try:
                super().invalidate(e, soft)
            except BaseException:
                if soft:
                    raise
                # The close closed the connection before raising the cancel.
                self.dbapi_connection = None
                fairy: Any = None if self.fairy_ref is None else self.fairy_ref()
                if fairy is not None:
                    # A call still holds the slot. Detach its connection
                    # wrapper, so the call cannot act on this record once
                    # another call has it, and return the slot.
                    fairy.dbapi_connection = None
                    fairy._connection_record = None
                    self.checkin()
                raise

        def _checkin_failed(self, err: BaseException, _fairy_was_created: bool = True) -> None:
            try:
                self.invalidate(e=err)
            finally:
                if self.fairy_ref is not None or not _fairy_was_created:
                    self.checkin(_fairy_was_created=_fairy_was_created)

    class Pool(AsyncAdaptedQueuePool):
        # SQLAlchemy names a pool's logger after its class, and sets the level of
        # its own names to WARNING.
        _sqla_logger_namespace = "sqlalchemy.pool.impl.AsyncAdaptedQueuePool"

        def _create_connection(self) -> ConnectionPoolEntry:
            return Record(self)

    return Pool


def _install_mysql_isolation_fallback(engine: Any) -> None:
    """Keep the server's REPEATABLE READ where READ COMMITTED writes are refused.

    A MySQL-family server that logs its binary log as statements rejects every
    InnoDB write under READ COMMITTED (error 1665).
    """
    from sqlalchemy import event

    warned = False

    @event.listens_for(engine.sync_engine, "connect")
    def _check_binlog_format(dbapi_connection: Any, _record: Any) -> None:
        nonlocal warned
        cursor = dbapi_connection.cursor()
        try:
            cursor.execute("SHOW VARIABLES WHERE Variable_name IN ('log_bin', 'binlog_format')")
            settings = {str(name): str(value).upper() for name, value in cursor.fetchall()}
            if settings.get("log_bin") != "ON" or settings.get("binlog_format") != "STATEMENT":
                return
            cursor.execute("SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            cursor.execute("COMMIT")
        finally:
            cursor.close()
        if not warned:
            warned = True
            logger.warning(
                "the MySQL server runs with binlog_format=STATEMENT, which refuses the "
                "READ COMMITTED isolation modupy uses; under REPEATABLE READ "
                "publishes, claims and acks deadlock under load and are retried. Set "
                "binlog_format=ROW on the server to avoid that."
            )


def _create_server_engine(url: Any, pre_ping: bool, **kwargs: Any) -> Any:
    """``create_async_engine`` for a PostgreSQL or MySQL engine modupy builds.

    With ``pre_ping``, the pool tests a connection each time a call takes it
    and replaces one the server has closed. On asyncpg the test is one round
    trip, ``SELECT 1`` as a simple query outside a transaction, where
    SQLAlchemy's opens and rolls back a transaction around its query (three);
    when it fails, SQLAlchemy's own test runs and tells a closed connection
    from any other error. On aiomysql and asyncmy the test is the driver's
    ping, called with ``reconnect=False`` as every SQLAlchemy 2 release
    accepts: SQLAlchemy before 2.0.50 calls it with no argument once PyMySQL
    1.2 is installed, which its own adapters refuse with ``TypeError``.

    Transactions run at READ COMMITTED. MySQL's and MariaDB's own default,
    REPEATABLE READ, locks the gaps between rows, and the inserts and deletes
    of ordinary publishers and consumers deadlocked there.

    A ``poolclass`` in ``kwargs`` is used in place of modupy's cancel-safe pool.
    """
    from sqlalchemy.ext.asyncio import create_async_engine

    if not _is_sqlite_url(url):
        kwargs["isolation_level"] = "READ COMMITTED"
    kwargs.setdefault("poolclass", _checkin_safe_pool())
    engine = create_async_engine(url, pool_pre_ping=pre_ping, **kwargs)
    dialect: Any = engine.dialect
    if dialect.name in _MYSQL_FAMILY_DIALECTS:
        _install_mysql_isolation_fallback(engine)
    if pre_ping and dialect.driver == "asyncpg":
        sqlalchemy_ping = dialect.do_ping

        def do_ping(dbapi_connection: Any) -> bool:
            try:
                dbapi_connection.run_async(lambda connection: connection.execute("SELECT 1"))
            except Exception:
                return bool(sqlalchemy_ping(dbapi_connection))
            return True

        dialect.do_ping = do_ping
    elif pre_ping and dialect.driver in ("aiomysql", "asyncmy"):

        def mysql_ping(dbapi_connection: Any) -> bool:
            dbapi_connection.ping(False)
            return True

        dialect.do_ping = mysql_ping
    return engine


def _create_engine(url: Any, opts: dict[str, Any]) -> Any:
    """Build the async engine, applying dialect-appropriate options resolved
    ``MODULITH_BROKER_<KEY>`` env var > ``[tool.modulith.broker_options]``
    subtable (via ``_broker_opt``, exactly like the URL and consumer options),
    so pool sizing is a per-deployment value operators can set from the
    environment without editing pyproject.

    - Postgres / MySQL: ``pool_size`` / ``max_overflow`` size the connection
      pool (both optional; omitted -> SQLAlchemy's QueuePool defaults);
      ``pool_pre_ping`` (default true) tests a connection at checkout, see
      ``_create_server_engine``.
    - File-backed SQLite: defaults to ``pool_size=1, max_overflow=0`` (one
      writer); WAL + ``busy_timeout`` are installed per connection. Pass a
      SQLAlchemy ``URL`` object (not ``str(URL)``) when the path may contain
      ``?`` / ``#`` — stringifying and reparsing truncates at ``?``.
    - In-memory SQLite: a one-connection queue pool, so callers use its one
      connection in turn; ``pool_size`` / ``max_overflow`` do not apply. The
      database lives as long as the engine, even when the pool replaces its
      connection, as it does after a cancelled call: see
      ``_hold_memory_database``.
    """
    # A missing extra surfaces here, when an app selects the broker, because the
    # adapter is a BUILTIN plugin with lazy imports (module docstring).
    configured, url = url, _parse_url(url)
    from sqlalchemy.ext.asyncio import create_async_engine
    from sqlalchemy.pool import AsyncAdaptedQueuePool, NullPool

    sqlite = _is_sqlite_url(url)
    busy_timeout_ms: int | None = None
    if sqlite:
        configured_timeout = _opt_int(
            _broker_opt(opts, "busy_timeout_ms", "BUSY_TIMEOUT_MS"), "busy_timeout_ms"
        )
        busy_timeout_ms = (
            _DEFAULT_SQLITE_BUSY_TIMEOUT_MS if configured_timeout is None else configured_timeout
        )
        if busy_timeout_ms <= 0:
            raise ConfigurationError(
                f"busy_timeout_ms must be a positive integer, got {busy_timeout_ms!r}"
            )
        maximum_timeout_ms = int(_SQLITE_BUSY_TOTAL_BUDGET_S * 1000)
        if busy_timeout_ms > maximum_timeout_ms:
            logger.warning(
                "SQLite busy_timeout_ms=%d exceeds the %.3gs write deadline; capping it to %dms",
                busy_timeout_ms,
                _SQLITE_BUSY_TOTAL_BUDGET_S,
                maximum_timeout_ms,
            )
            busy_timeout_ms = maximum_timeout_ms

    def build(candidate: Any) -> Any:
        candidate = _sqlalchemy_url(candidate)
        kwargs: dict[str, Any] = {}
        memory = sqlite and _is_sqlite_memory_url(candidate)
        if sqlite and not memory:
            # File-backed SQLite has one writer. SQLAlchemy's default QueuePool
            # (5+10) only multiplies SQLITE_BUSY under concurrent dispatch.
            pool_size = _opt_int(_broker_opt(opts, "pool_size", "POOL_SIZE"), "pool_size")
            kwargs["pool_size"] = 1 if pool_size is None else pool_size
            max_overflow = _opt_int(
                _broker_opt(opts, "max_overflow", "MAX_OVERFLOW"), "max_overflow"
            )
            kwargs["max_overflow"] = 0 if max_overflow is None else max_overflow
            if candidate.get_dialect().get_pool_class(candidate) is NullPool:
                # The default of older 2.0 releases, which refuses the two sizes above.
                kwargs["poolclass"] = AsyncAdaptedQueuePool
        elif not sqlite:
            pool_size = _opt_int(_broker_opt(opts, "pool_size", "POOL_SIZE"), "pool_size")
            if pool_size is not None:
                kwargs["pool_size"] = pool_size
            max_overflow = _opt_int(
                _broker_opt(opts, "max_overflow", "MAX_OVERFLOW"), "max_overflow"
            )
            if max_overflow is not None:
                kwargs["max_overflow"] = max_overflow
            pre_ping = _opt_bool(
                _broker_opt(opts, "pool_pre_ping", "POOL_PRE_PING"), "pool_pre_ping"
            )
            return _create_server_engine(candidate, pre_ping is not False, **kwargs)
        else:
            # One connection holds the whole database, so it must never be handed
            # to two callers at once (StaticPool does: a claim's BEGIN IMMEDIATE
            # then fails mid-publish and its rollback discards the publish). A
            # one-slot queue pool makes callers take turns, as file SQLite does.
            # The explicit pool class also avoids SQLAlchemy 2.1's deprecated
            # inference from a mode=memory URL.
            kwargs["poolclass"] = AsyncAdaptedQueuePool
            kwargs["pool_size"] = 1
            kwargs["max_overflow"] = 0
            candidate = _shared_memory_url(candidate)
        built = create_async_engine(candidate, **kwargs)
        if memory:
            _hold_memory_database(built)
        return built

    # Refused: an unknown dialect, a driver that is not installed or not async,
    # or a query value the driver or SQLite cannot use.
    engine = _use_url(configured, build)
    if sqlite:
        assert busy_timeout_ms is not None
        synchronous = _option_or_default(
            _broker_opt(opts, "sqlite_synchronous", "SQLITE_SYNCHRONOUS"),
            _DEFAULT_SQLITE_SYNCHRONOUS,
        )
        _install_sqlite_pragmas(engine, busy_timeout_ms, str(synchronous))
    return engine


def _raise_unusable_url(url: Any, exc: Exception, attempt: Callable[[Any], object]) -> NoReturn:
    """Report ``url``, which ``attempt`` failed on with ``exc``, as a
    ConfigurationError, credentials and query values masked.

    A driver can repeat a query value in its error, lowercased or escaped past
    any search for it, so nothing raised with the query in the URL reaches the
    error or its chain. When the URL fails without its query too, that failure
    is the one reported and chained. Otherwise the query is at fault, and the
    error names a parameter only when the query has no other. A URL SQLAlchemy
    cannot parse is not repeated: it may show its password anywhere.
    """
    from sqlalchemy.engine import URL

    try:
        parsed = _sqlalchemy_url(url)
    except Exception:
        parsed = None
    if parsed is None:  # raised outside the handler, so its error is not chained
        raise ConfigurationError(
            f"{_URL_SETTING} is not a database URL. Expected a form such as "
            "postgresql+asyncpg://user:password@host:5432/dbname, with special "
            "characters in the password percent-encoded."
        )
    keys = list(parsed.query)
    cause: Exception | None = exc
    if keys:
        try:
            attempt(parsed.set(query={}))
        except Exception as without_query:
            cause = without_query
        else:
            cause = None
    scheme = _ASYNC_DRIVERS.get(parsed.get_backend_name())
    advice = ""
    if cause is None:
        detail = "a value in its query string cannot be used"
        if len(set(keys)) == 1:
            detail = f"query parameter {keys[0]} has a value it cannot use"
    else:
        detail = _redact_urls(exception_text(cause)).splitlines()[0].rstrip(".")
        if scheme is None:
            advice = f" Use one of {', '.join(sorted(set(_ASYNC_DRIVERS.values())))}."
        elif scheme != parsed.drivername:
            advice = f" Use {scheme}:// instead (driver: pip install 'modupy[database]')."
        elif isinstance(cause, ImportError):
            advice = " Install its driver: pip install 'modupy[database]'"
    configured = url.render_as_string(hide_password=True) if isinstance(url, URL) else url
    raise ConfigurationError(
        f"{_URL_SETTING} {_redact_broker_url(configured)} cannot be used: {detail}.{advice}"
    ) from cause


def _shared_memory_url(url: Any) -> Any:
    """Name a private in-memory SQLite database, unique to this engine, so every
    connection the pool opens reaches the same one. A shared-cache URI keeps the
    database it names; outside URI mode SQLite ignores ``cache=shared``. One whose
    path does not start with ``file:`` is refused: in a URI SQLite opens any other
    path as a file, ``:memory:`` as one named ``:memory:?cache=shared`` and an
    empty path as one named ``?cache=shared``."""
    from sqlalchemy.engine import make_url

    parsed = make_url(url)
    if _sqlite_uri_mode(parsed) and str(parsed.query.get("cache", "")).lower() == "shared":
        if not str(parsed.database or "").startswith("file:"):
            raise ConfigurationError(
                "an in-memory SQLite database is shared only through a URI whose path "
                "starts with file:, such as "
                "sqlite+aiosqlite:///file:<name>?mode=memory&cache=shared&uri=true; "
                "in a URI SQLite opens any other path, :memory: and an empty one included, "
                "as a file (broker_options url / MODULITH_BROKER_URL)"
            )
        return parsed
    return parsed.set(database=f"file:modulith-broker-{uuid4().hex}").update_query_dict(
        {"mode": "memory", "cache": "shared", "uri": "true"}
    )


def _hold_memory_database(engine: Any) -> None:
    """Keep the engine's shared in-memory database open as long as the engine.

    SQLite frees an in-memory database when its last connection closes, and
    SQLAlchemy closes the pool's one connection whenever it invalidates it, as
    it does when a call is cancelled mid-statement. The pool's next connection
    would then open an empty database, losing every queued row and
    subscription. This idle connection outside the pool keeps the database, so
    a cancelled call only rolls back its own transaction, as on a file, and
    ``DatabaseBroker._write`` makes that rollback, and the table locks it held,
    end before the cancellation propagates.
    """
    import sqlite3

    args, connect_kwargs = engine.dialect.create_connect_args(engine.url)
    holder = sqlite3.connect(*args, **{**connect_kwargs, "check_same_thread": False})
    weakref.finalize(engine.sync_engine, holder.close)


# ---------------------------------------------------------------------------
# Lazy schema (SQLAlchemy Core, built + cached on first use)
# ---------------------------------------------------------------------------

_metadata_cache: Any | None = None
_subscription_table_cache: Any | None = None
_message_table_cache: Any | None = None


def broker_schema() -> tuple[Any, Any, Any]:
    """Return ``(metadata, broker_subscription, broker_message)``, building
    and caching them on first call so repeated calls (every publish/claim)
    reuse the same ``Table`` objects rather than re-declaring them against a
    fresh ``MetaData`` (which would raise on the second ``Table(...)`` call
    with the same name). SQLAlchemy is imported here, not at module scope —
    see the module docstring's optional-dependency rationale.
    """
    global _metadata_cache, _subscription_table_cache, _message_table_cache
    if _metadata_cache is not None:
        return _metadata_cache, _subscription_table_cache, _message_table_cache

    from sqlalchemy import (
        Boolean,
        Column,
        DateTime,
        ForeignKey,
        Index,
        Integer,
        LargeBinary,
        MetaData,
        String,
        Table,
        Text,
        UniqueConstraint,
        false,
    )
    from sqlalchemy.dialects.mysql import DATETIME as MySQLDateTime
    from sqlalchemy.dialects.mysql import LONGBLOB as MySQLLongBlob

    # Timestamp type with microsecond precision on EVERY dialect. MySQL and
    # MariaDB default DATETIME to whole-second precision (fsp=0), which loses
    # the broker's sub-second timing — available_at with
    # a 0.05-0.2s backoff, the claimed_at reclaim window — making an immediate
    # claim see available_at > now and return nothing. fsp=6 fixes both;
    # Postgres/SQLite already keep microseconds so the variant is inert there
    # (the migration mirrors this exactly). One shared instance is fine —
    # SQLAlchemy type objects are reusable across columns.
    ts = DateTime(timezone=True).with_variant(MySQLDateTime(fsp=6), "mysql", "mariadb")

    # Payload type that can actually hold a ``max_payload_bytes`` publish on
    # EVERY dialect. LargeBinary compiles to MySQL/MariaDB BLOB, which caps at
    # 65,535 bytes — a fraction of the broker's default cap — so a modest
    # payload passes publish()'s check and then dies with MySQL error 1406
    # ("Data too long for column"). LONGBLOB (4 GiB) covers the whole accepted
    # range; Postgres BYTEA and SQLite BLOB are already unbounded so the
    # variant is inert there (the migrations mirror this exactly).
    payload_type = LargeBinary().with_variant(MySQLLongBlob(), "mysql", "mariadb")

    metadata = MetaData()

    # Explicit VARCHAR lengths: MySQL rejects an unbounded VARCHAR (Postgres and
    # SQLite accept it, but this adapter supports all three). PK/indexed string
    # columns MUST be bounded so MySQL can index them; the lengths are generous
    # for the values they hold (UUID id, FQN target/event_type, modulith-<mod>
    # group, short status enum, <mod>:<pid> claimant). Keep these IN LOCKSTEP
    # with migrations/versions/0002_broker_message.py and
    # 0004_broker_retained_messages.py (the drift tests diff the schemas).
    subscription = Table(
        "broker_subscription",
        metadata,
        Column("target", String(_TARGET_LEN), primary_key=True),
        Column("consumer_group", String(_GROUP_LEN), primary_key=True),
        Column("updated_at", ts, nullable=False),
    )

    message = Table(
        "broker_message",
        metadata,
        Column("id", String(_ID_LEN), primary_key=True),
        Column("target", String(_TARGET_LEN), nullable=False),
        Column("consumer_group", String(_GROUP_LEN), nullable=False),
        # Nullable at the DB level: a publish() call with no "event_type"
        # header (or a directly-inserted test row) produces a poison message
        # that the consumer dead-letters on first claim, rather than a schema
        # violation at insert time.
        Column("event_type", String(_EVENT_TYPE_LEN), nullable=True),
        Column("payload", payload_type, nullable=False),
        Column("headers", Text, nullable=True),
        Column(
            "status",
            String(_STATUS_LEN),
            nullable=False,
            default="pending",
            server_default="pending",
        ),
        Column("attempts", Integer, nullable=False, default=0, server_default="0"),
        Column("available_at", ts, nullable=False),
        Column("claimed_at", ts, nullable=True),
        Column("claimed_by", String(_CLAIMED_BY_LEN), nullable=True),
        Column("created_at", ts, nullable=False),
        Column("last_error", Text, nullable=True),
        # Set by the pre-dispatch renewal of the current claim, so a stale
        # reclaim charges an attempt only to a row whose listener started.
        # Keep in lockstep with migrations/versions/0006_broker_dispatch_started.py.
        Column(
            "dispatch_started",
            Boolean,
            nullable=False,
            default=False,
            server_default=false(),
        ),
        Index("ix_broker_message_claim", "consumer_group", "status", "available_at"),
        Index("ix_broker_message_prune", "status", "created_at"),
        Index("ix_broker_message_target", "target"),
    )

    # These auxiliary tables stay outside broker_schema()'s return tuple so
    # it keeps its (metadata, subscription, message) public shape.
    retained_message = Table(
        "broker_retained_message",
        metadata,
        Column("id", String(_ID_LEN), primary_key=True),
        Column("target", String(_TARGET_LEN), nullable=False),
        Column("event_type", String(_EVENT_TYPE_LEN), nullable=True),
        Column("payload", payload_type, nullable=False),
        Column("headers", Text, nullable=True),
        Column("created_at", ts, nullable=False),
        Column("expires_at", ts, nullable=False),
        Index("ix_broker_retained_message_expiry", "expires_at"),
        Index("ix_broker_retained_message_target_expiry", "target", "expires_at"),
    )
    Table(
        "broker_retained_delivery",
        metadata,
        Column(
            "retained_message_id",
            String(_ID_LEN),
            ForeignKey(retained_message.c.id, ondelete="CASCADE"),
            primary_key=True,
        ),
        Column("consumer_group", String(_GROUP_LEN), primary_key=True),
        Column("broker_message_id", String(_ID_LEN), nullable=False),
        Column("delivered_at", ts, nullable=False),
        UniqueConstraint(
            "broker_message_id",
            name="uq_broker_retained_delivery_message",
        ),
    )

    _metadata_cache = metadata
    _subscription_table_cache = subscription
    _message_table_cache = message
    return metadata, subscription, message


def _retained_tables() -> tuple[Any, Any]:
    """Return the replay tables without expanding broker_schema()'s API."""
    metadata, _, _ = broker_schema()
    return (
        metadata.tables["broker_retained_message"],
        metadata.tables["broker_retained_delivery"],
    )


def _delivery_message_id(retained_message_id: str, consumer_group: str) -> str:
    """Stable queue-row id for one retained source/group pair."""
    key = f"modulith:database:{retained_message_id}:{consumer_group}"
    return str(uuid5(NAMESPACE_URL, key))


def _postgres_target_lock_key(target: str) -> int:
    """Stable signed 64-bit key accepted by pg_advisory_xact_lock."""
    digest = hashlib.blake2b(target.encode(), digest_size=8).digest()
    return int.from_bytes(digest, byteorder="big", signed=True)


def _mysql_target_lock_name(target: str) -> str:
    """Stable named-lock key below MySQL's 64-character limit."""
    digest = hashlib.sha256(target.encode()).hexdigest()[:48]
    return f"modulith-db:{digest}"


# ---------------------------------------------------------------------------
# Broker implementation (producer + consumer-side operations)
# ---------------------------------------------------------------------------


class DatabaseBroker:
    """Broker using a relational database as the transport (fan-out on write).

    Conforms structurally to ``modulith.Broker`` (publish + close); the extra
    consumer-side methods (``subscribe``, ``claim_batch``, ``ack``, ``fail``,
    ``dead_letter``) are what ``DatabaseConsumer`` drives — one engine serves
    both halves, exactly like ``RedisStreamsBroker``.

    A pre-built async ``engine`` may be injected (tests, or callers that
    manage their own pool/pooling policy); otherwise one is created lazily
    from ``url`` so SQLAlchemy stays a soft dependency.
    """

    def __init__(
        self,
        url: Any | None = None,
        *,
        engine: Any | None = None,
        completion_mode: str = _DEFAULT_COMPLETION_MODE,
        engine_options: dict[str, Any] | None = None,
        no_subscriber_policy: str = _DEFAULT_NO_SUBSCRIBER_POLICY,
        no_subscriber_wait_timeout_seconds: float = _DEFAULT_NO_SUBSCRIBER_WAIT_TIMEOUT_S,
        no_subscriber_wait_poll_interval_ms: float = (
            _DEFAULT_NO_SUBSCRIBER_WAIT_POLL_INTERVAL_S * 1000.0
        ),
        orphan_replay_policy: str = _DEFAULT_ORPHAN_REPLAY_POLICY,
        orphan_retention_seconds: float = _DEFAULT_ORPHAN_RETENTION_S,
        expected_consumer_groups: dict[str, list[str]] | None = None,
        max_payload_bytes: int = DEFAULT_MAX_PAYLOAD_BYTES,
        retry_backoff_base_seconds: float = DEFAULT_RETRY_BACKOFF_BASE_SECONDS,
        retry_backoff_cap_seconds: float = DEFAULT_RETRY_BACKOFF_CAP_SECONDS,
    ) -> None:
        self._retry_backoff_base_s, self._retry_backoff_cap_s = _validate_retry_backoff(
            retry_backoff_base_seconds, retry_backoff_cap_seconds
        )
        if engine is not None:
            self._engine = engine
        else:
            if not url:
                raise ConfigurationError(
                    "DatabaseBroker requires a SQLAlchemy URL: pass url=... "
                    "(or broker_options={'url': ...} / MODULITH_BROKER_URL) "
                    "or inject a pre-built engine=... for tests."
                )
            # Configuration refuses such a URL at load; a broker built in code must too.
            _refuse_misread_url(_URL_SETTING, url)
            # Lazy engine build (SQLAlchemy stays a soft dependency): applies
            # pooling / SQLite hardening from broker_options — see _create_engine.
            # Prefer a SQLAlchemy URL object over str(URL) when the path may
            # contain '?' — stringifying then reparsing truncates there.
            self._engine = _create_engine(url, engine_options or {})
        if completion_mode not in _COMPLETION_MODES:
            raise ConfigurationError(
                f"completion_mode must be one of {sorted(_COMPLETION_MODES)}, "
                f"got {completion_mode!r} (broker_options completion_mode / "
                "MODULITH_BROKER_COMPLETION_MODE)"
            )
        self._completion_mode = completion_mode
        self._no_subscriber_policy = _validate_choice(
            no_subscriber_policy, "no_subscriber_policy", _NO_SUBSCRIBER_POLICIES
        )
        self._no_subscriber_wait_timeout_s = _positive_finite_float(
            no_subscriber_wait_timeout_seconds, "no_subscriber_wait_timeout_seconds"
        )
        wait_poll_interval_ms = _positive_finite_float(
            no_subscriber_wait_poll_interval_ms, "no_subscriber_wait_poll_interval_ms"
        )
        self._no_subscriber_wait_poll_interval_s = wait_poll_interval_ms / 1000.0
        self._orphan_replay_policy = _validate_choice(
            orphan_replay_policy, "orphan_replay_policy", _ORPHAN_REPLAY_POLICIES
        )
        self._orphan_retention_seconds = _positive_finite_float(
            orphan_retention_seconds, "orphan_retention_seconds"
        )
        if self._orphan_retention_seconds > _MAX_ORPHAN_RETENTION_S:
            raise ConfigurationError(
                f"orphan_retention_seconds must be <= {_MAX_ORPHAN_RETENTION_S:g} "
                f"(100 years), got {orphan_retention_seconds!r}"
            )
        self._expected_consumer_groups = _validate_expected_consumer_groups(
            {} if expected_consumer_groups is None else expected_consumer_groups
        )
        self._max_payload_bytes = _positive_int(max_payload_bytes, "max_payload_bytes")
        if self._max_payload_bytes > MAX_PAYLOAD_BYTES:
            raise ConfigurationError(
                f"max_payload_bytes must be <= {MAX_PAYLOAD_BYTES}, got {max_payload_bytes!r}"
            )
        # Real SQLAlchemy engines always expose a dialect. Minimal injected
        # engines without one are treated as SQLite.
        dialect_name = getattr(getattr(self._engine, "dialect", None), "name", "sqlite")
        self._is_sqlite = dialect_name == "sqlite"
        # Falling back to the migrations' own knob keeps the runtime pointed at
        # the schema `migrations/env.py::_resolve_schema` migrated the tables
        # into: without it, an operator who sets only MODULITH_DB_SCHEMA gets a
        # broker that silently create_all()s a second, untracked table set in
        # the default schema.
        schema = (
            _broker_opt(engine_options or {}, "schema", "SCHEMA")
            or os.environ.get("MODULITH_DB_SCHEMA")
            or None
        )
        if schema is not None:
            schema = _validate_sql_schema(schema, option_name="schema")
        self._schema: str | None
        if schema and dialect_name == "postgresql":
            self._schema = schema
            # execution_options() on an (Async)Engine returns a new facade
            # sharing the same connection pool, never a fresh pool of its own
            # — safe to rebind without disturbing anything already checked
            # out against self._engine.
            self._engine = self._engine.execution_options(schema_translate_map={None: schema})
        else:
            if schema:
                logger.warning(
                    "engine_options schema=%r is only supported on PostgreSQL; "
                    "ignoring it for the %r dialect",
                    schema,
                    dialect_name,
                )
            self._schema = None
        self._schema_ready = False
        try:
            slowest_call_s = _consumer_option(
                engine_options or {}, "reclaim_stale_seconds", _positive_finite_float
            )
        except ConfigurationError:
            # The consumer factory rejects it; a process that only publishes
            # does not use the option otherwise.
            slowest_call_s = None
        self._call_timeout_s = max(_SERVER_CALL_TIMEOUT_S, slowest_call_s or 0.0)
        self._claim_patience = 1.0  # see _CLAIM_TIMEOUT_FACTOR
        # Keyed per running loop, same rationale and weak-key eviction as
        # SerialStoreExecutor._locks in _shm_executor.py: _ensure_schema is
        # reachable from more than one event loop (publish/subscribe called
        # from a sync-API daemon-thread loop as well as the app's own loop),
        # and a plain asyncio.Lock() binds to whichever loop first contends
        # it, raising or wedging every other loop thereafter.
        self._schema_locks: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock] = (
            weakref.WeakKeyDictionary()
        )
        # The loop that owns the engine's pool (see _on_owning_loop): a
        # weakref.ref to the first loop seen, same eviction rationale as
        # _schema_locks above.
        self._used_loop_ref: weakref.ReferenceType[asyncio.AbstractEventLoop] | None = None
        # Loops on different threads elect the owner concurrently.
        self._owner_lock = threading.Lock()
        self._cross_loop_warned = False
        self._server_version: str | None = None
        _live_brokers.add(self)

    @property
    def engine(self) -> Any:
        return self._engine

    async def _mysql_server_version(self) -> str | None:
        """The MySQL-family server's ``VERSION()``, read once per broker; ``None``
        on other dialects, which the SKIP LOCKED gate judges by name alone."""
        if self._engine.dialect.name not in _MYSQL_FAMILY_DIALECTS:
            return None
        if self._server_version is None:
            async with (
                self._answer_within(self._call_timeout_s),
                self._opened(self._engine.connect()) as conn,
            ):
                result = await conn.exec_driver_sql("SELECT VERSION()")
                self._server_version = str(result.scalar_one())
        return self._server_version

    def _schema_is_ready(self) -> bool:
        """Indirection over ``self._schema_ready`` so the double-checked-lock
        re-read below isn't statically narrowed to a constant by mypy (the
        attribute genuinely can change while a concurrent caller awaits the
        lock — a method call, unlike a bare attribute expression, isn't
        narrowed across the ``async with`` the second check sits inside)."""
        return self._schema_ready

    @asynccontextmanager
    async def _answer_within(self, seconds: float) -> AsyncIterator[None]:
        """Fail with ``TimeoutError`` when the database server leaves the block
        unanswered for ``seconds``, as on a connection that died without closing.
        The pool's other connections may be as dead, and each would cost another
        such wait, so its idle ones are dropped. SQLite is a local file with
        lock budgets of its own, so it is not limited here."""
        if self._is_sqlite:
            yield
            return
        loop = asyncio.get_running_loop()
        started_at = loop.time()
        limit = asyncio.timeout(seconds)
        try:
            async with limit:
                yield
        except TimeoutError as exc:
            if limit.expired():
                self._drop_idle_connections()
            if str(exc):
                raise
            # Without a message it is this limit's, or asyncpg's own on connecting.
            waited = seconds if limit.expired() else round(loop.time() - started_at)
            raise self._no_answer(waited) from exc

    def _no_answer(self, waited_s: float) -> TimeoutError:
        return TimeoutError(
            f"the database at {self.store_location} did not answer within {waited_s:g}s"
        )

    def _drop_idle_connections(self) -> None:
        """Have the next call open a new connection instead of a pooled one."""
        sync_engine = getattr(self._engine, "sync_engine", None)
        if sync_engine is None:  # a minimal injected engine
            return
        abandoned = sync_engine.pool
        sync_engine.dispose(close=False)
        _terminate_idle_connections(abandoned, sync_engine.dialect)

    async def _checkout(
        self, stack: AsyncExitStack, connection: AbstractAsyncContextManager[Any]
    ) -> Any:
        if self._is_sqlite:
            from sqlalchemy.pool import StaticPool

            pool = getattr(self._engine, "pool", None)
            if isinstance(pool, StaticPool):
                # Even a reader can roll back another checkout's transaction
                # when it closes. Release only after the connection has closed.
                lock = _sqlite_static_locks.setdefault(pool, asyncio.Lock())
                await stack.enter_async_context(lock)
        return await stack.enter_async_context(connection)

    @asynccontextmanager
    async def _opened(self, connection: AbstractAsyncContextManager[Any]) -> AsyncIterator[Any]:
        """Enter ``engine.connect()`` or ``engine.begin()`` within the call limit,
        and leave it within the same limit. The block is not limited: a statement
        on a large table may take longer.

        SQLAlchemy sends a ROLLBACK as it closes a connection, on MySQL even after
        a commit, and ignores every cancel until that is answered. On a connection
        that died only ending it ends the wait."""
        loop = asyncio.get_running_loop()
        cut_off: asyncio.TimerHandle | None = None
        try:
            async with AsyncExitStack() as stack:
                async with self._answer_within(self._call_timeout_s):
                    conn = await self._checkout(stack, connection)
                sync_connection = getattr(conn, "sync_connection", None)
                pooled = None if sync_connection is None else sync_connection.connection
                try:
                    yield conn
                finally:
                    if pooled is not None and not self._is_sqlite:
                        cut_off = loop.call_later(self._call_timeout_s, self._cut_off, pooled)
        except Exception as exc:
            if cut_off is None or loop.time() < cut_off.when():
                raise
            raise self._no_answer(self._call_timeout_s) from exc
        finally:
            if cut_off is not None:
                cut_off.cancel()

    def _cut_off(self, pooled: Any) -> None:
        """End a connection that does not finish closing, and the idle ones with it."""
        if pooled.dbapi_connection is not None:  # not yet back in the pool
            _terminate_connection(pooled.dbapi_connection, self._engine.sync_engine.dialect)
            self._drop_idle_connections()

    def _check_cross_loop_usage(self) -> asyncio.AbstractEventLoop | None:
        """Return the loop a call from the running loop must run on, or ``None``
        to run it here.

        The first loop to use the broker owns the engine. A later call from
        another loop goes to the owner while the owner is running, and warns
        once. When the owner has stopped or closed, the running loop takes
        ownership instead: nothing is left to run the call, and the pool is
        replaced. Its connections are bound to the old loop and cannot be
        reused or closed on this one, so its idle ones are terminated, see
        ``_terminate_idle_connections``. A forked child starts with no owner
        and a pool of its own, see ``_forget_owner_in_child``.
        """
        loop = asyncio.get_running_loop()
        with self._owner_lock:
            ref = self._used_loop_ref
            owner = None if ref is None else ref()
            if owner is None or owner is loop or owner.is_closed() or not owner.is_running():
                if ref is not None and owner is not loop:
                    sync_engine = self._engine.sync_engine
                    abandoned = sync_engine.pool
                    sync_engine.dispose(close=False)
                    # On a thread with no event loop, aiosqlite's stop() answers
                    # on no loop; on this one, which may close first, its
                    # worker thread would fail with "Event loop is closed".
                    terminator = threading.Thread(
                        target=_terminate_idle_connections,
                        args=(abandoned, sync_engine.dialect),
                        name="modulith-db-broker-takeover",
                    )
                    terminator.start()
                    terminator.join()
                self._used_loop_ref = weakref.ref(loop)
                return None
        if not self._cross_loop_warned:
            logger.warning(
                "DatabaseBroker engine is owned by the event loop that first used "
                "it; calls from another loop (such as publish_sync()'s) are "
                "submitted to the owning loop, and the broker runs them on that "
                "loop, which must stay running and unblocked while they wait."
            )
            self._cross_loop_warned = True
        return owner

    async def _broker_tables_present(self, *, deadline: float | None = None) -> bool:
        """True only when every table in broker metadata is queryable."""
        from sqlalchemy import select

        async def probe() -> bool:
            metadata, _, _ = broker_schema()
            async with self._opened(self._engine.connect()) as conn:
                for table in metadata.sorted_tables:
                    await conn.execute(select(1).select_from(table).limit(0))
            return True

        try:
            if deadline is None:
                return await probe()
            async with asyncio.timeout_at(deadline):
                return await probe()
        except asyncio.CancelledError:
            raise
        except TimeoutError:
            raise
        except Exception:
            return False

    async def _ensure_schema(self) -> None:
        """Create the broker tables if absent — idempotent, cheap after the
        first call (short-circuits on the in-process flag), and safe across
        processes.

        ``create_all`` does a SELECT-then-CREATE per table, so two workers
        bootstrapping the same fresh DB at once can race: both see a table
        missing, both CREATE it, and the loser fails with 'already exists',
        a catalog unique violation or a concurrent-DDL error (see
        ``_is_already_exists``) or SQLITE_BUSY. Retries both; when the retry
        loses the race too but every table is there, the peer finished the
        schema and we mark ready (partial creates are reconciled by the first
        successful create_all after the race). A SQLite file still locked when
        the schema deadline passes raises ``TimeoutError``, as ``_write`` does.
        """
        if self._schema_is_ready():
            return
        async with (
            self._answer_within(self._call_timeout_s),
            self._schema_locks.setdefault(asyncio.get_running_loop(), asyncio.Lock()),
        ):
            if self._schema_is_ready():
                return
            metadata, _, _ = broker_schema()
            loop = asyncio.get_running_loop()
            race_deadline = loop.time() + (
                _SQLITE_SCHEMA_BUSY_BUDGET_S if self._is_sqlite else self._call_timeout_s
            )
            deadline = race_deadline if self._is_sqlite else None
            attempt = 0
            schema = self._schema

            def create_tables(connection: Any) -> None:
                metadata.create_all(connection)
                _add_missing_message_columns(connection, schema)

            async def create_schema() -> None:
                async def create() -> None:
                    async with self._opened(self._engine.begin()) as conn:
                        if self._schema:
                            from sqlalchemy.schema import CreateSchema

                            await conn.execute(CreateSchema(self._schema, if_not_exists=True))
                        await conn.run_sync(create_tables)

                if deadline is None:
                    await create()
                else:
                    async with asyncio.timeout_at(deadline):
                        await create()

            async def retry_delay() -> None:
                delay = _sqlite_busy_delay(attempt)
                if deadline is None:
                    await asyncio.sleep(delay)
                else:
                    async with asyncio.timeout_at(deadline):
                        await asyncio.sleep(delay)

            while True:
                attempt += 1
                try:
                    await create_schema()
                    self._schema_ready = True
                    return
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    if _is_already_exists(exc):
                        logger.debug("broker schema create raced with a peer — reconciling")
                        try:
                            await create_schema()
                        except Exception as exc2:
                            if _is_already_exists(exc2):
                                # Peer likely finished. Verify before marking
                                # ready — a persistent DDL error must still raise.
                                if await self._broker_tables_present(deadline=deadline):
                                    self._schema_ready = True
                                    return
                                if loop.time() >= race_deadline or (
                                    self._is_sqlite and attempt >= _SQLITE_SCHEMA_BUSY_MAX_RETRIES
                                ):
                                    raise
                                await retry_delay()
                                continue
                            if not _is_sqlite_locked(exc2):
                                raise
                            exc = exc2  # fall through to busy retry
                        else:
                            self._schema_ready = True
                            return
                    if not _is_sqlite_locked(exc):
                        raise
                    if deadline is not None and loop.time() >= deadline:
                        raise TimeoutError(
                            "SQLite schema creation did not get its lock within "
                            f"{_SQLITE_SCHEMA_BUSY_BUDGET_S}s"
                        ) from exc
                    if attempt >= _SQLITE_SCHEMA_BUSY_MAX_RETRIES:
                        raise
                    logger.warning(
                        "SQLite busy on schema create (attempt %d/%d) — retrying",
                        attempt,
                        _SQLITE_SCHEMA_BUSY_MAX_RETRIES,
                    )
                    await retry_delay()

    async def _write(
        self,
        operation: Callable[[Any], Awaitable[Any]],
        *,
        on_commit: Callable[[], None] | None = None,
    ) -> Any:
        """Run ``operation(conn)`` inside one transaction, retrying an attempt that
        is known to have been rolled back.

        Each attempt is a fresh transaction, so a retry re-runs the whole
        operation from a clean state: safe for the SELECT-then-write claim path.

        ``on_commit`` runs once the transaction has committed. It also runs when
        a cancel lands after ``operation`` returned, during the commit or the
        connection's return to the pool: the commit was already sent, and the
        cancel cannot take it back.
        """
        if self._is_sqlite:
            return await self._write_sqlite(operation, on_commit)
        return await self._retry_rolled_back(self._transact, operation, on_commit)

    async def _transact(self, operation: Callable[[Any], Awaitable[Any]]) -> Any:
        async with self._opened(self._engine.begin()) as conn:
            return await operation(conn)

    async def _retry_rolled_back(
        self,
        transact: Callable[[Callable[[Any], Awaitable[Any]]], Awaitable[Any]],
        operation: Callable[[Any], Awaitable[Any]],
        on_commit: Callable[[], None] | None = None,
    ) -> Any:
        """Run ``transact(operation)`` again when the server rolled it back.

        Two errors say so. A deadlock or serialization failure is one: bulk
        statements such as prune, a dead-letter replay or ``drop_group`` lock
        rows in another order than claims do, whatever the isolation level. The
        other is a connection lost before ``operation`` finished, typically a
        pooled one the server or a firewall closed while it sat idle. A
        connection lost later may have committed, so that error propagates, as
        does every other error, ``CancelledError`` included.
        """
        finished = False

        async def tracked(conn: Any) -> Any:
            nonlocal finished
            result = await operation(conn)
            finished = True
            return result

        attempt = 0
        while True:
            attempt += 1
            finished = False
            try:
                result = await transact(tracked)
            except asyncio.CancelledError:
                if finished and on_commit is not None:
                    on_commit()
                raise
            except Exception as exc:
                lost = not finished and _is_lost_connection(exc)
                if attempt >= _SQLITE_BUSY_MAX_RETRIES or not (
                    lost or _is_rolled_back_conflict(exc)
                ):
                    raise
                logger.debug(
                    "broker transaction rolled back (attempt %d/%d) — retrying: %s",
                    attempt,
                    _SQLITE_BUSY_MAX_RETRIES,
                    exc,
                )
            else:
                if on_commit is not None:
                    on_commit()
                return result
            await asyncio.sleep(_sqlite_busy_delay(attempt))

    async def _write_sqlite(
        self,
        operation: Callable[[Any], Awaitable[Any]],
        on_commit: Callable[[], None] | None,
    ) -> Any:
        """Run ``operation(conn)`` inside one transaction, retrying a transient
        SQLite lock up to ``_SQLITE_BUSY_MAX_RETRIES`` times with backoff,
        bounded by ``_SQLITE_BUSY_TOTAL_BUDGET_S`` wall time.

        A cancelled attempt's transaction rolls back, releasing the SQLite lock,
        before ``CancelledError`` propagates.

        The wall budget covers waiting for the lock — on the transaction or a
        statement inside it — and the geometric backoff sleeps, but NOT the
        wait for a connection from the pool, nor ``operation`` itself. Callers
        queue for the pool's connections (an in-memory database has one), so a
        burst of concurrent writes would spend the budget before reaching the
        database; that wait has its own bound, ``_SQLITE_CONNECTION_WAIT_S``.
        An attempt that has started doing work runs to completion: capping the
        work would abort legitimately long writes (a bulk ``prune`` delete over
        a few hundred thousand rows) with a ``TimeoutError`` that
        ``_is_sqlite_locked`` cannot match, so it would never retry, and could
        abandon a transaction the database had already committed.

        Exhausting that budget always surfaces as ``TimeoutError``, whether the
        lock blocked the transaction itself or the first statement inside it —
        which of the two happens depends on when the driver defers ``BEGIN``,
        and the caller should not see the outcome change with it. Exhausting
        ``_SQLITE_BUSY_MAX_RETRIES`` first keeps raising the driver's own error.
        A shared-cache table lock never reaches that cap: SQLite reports it
        without waiting ``busy_timeout``, so its retries would spend the cap in
        milliseconds, and only the wall budget ends them.
        """
        from sqlalchemy.exc import TimeoutError as PoolTimeoutError

        attempt = 0
        loop = asyncio.get_running_loop()
        deadline = loop.time() + _SQLITE_BUSY_TOTAL_BUDGET_S
        lock_timeout = (
            f"SQLite write did not get its lock within {_SQLITE_BUSY_TOTAL_BUDGET_S:g}s, a "
            "fixed budget (busy_timeout_ms sets how long each attempt waits within it)"
        )
        while True:
            attempt += 1
            committing = False
            try:
                async with AsyncExitStack() as stack:
                    queued_at = loop.time()
                    try:
                        async with asyncio.timeout(_SQLITE_CONNECTION_WAIT_S):
                            conn = await self._checkout(stack, self._engine.begin())
                    except (TimeoutError, PoolTimeoutError) as exc:
                        raise TimeoutError(
                            "the SQLite database broker is still busy with earlier writes "
                            f"after {_SQLITE_CONNECTION_WAIT_S:g}s: no connection from the "
                            "broker's pool came free (pool_size / max_overflow size it for a "
                            "SQLite file; an in-memory database has exactly one). SQLite "
                            'writes one at a time, so use broker = "shm" or a '
                            "Postgres/MySQL url for this load"
                        ) from exc
                    deadline += loop.time() - queued_at
                    result = await operation(conn)
                    committing = True
            except asyncio.CancelledError as exc:
                # A statement cut mid-run keeps its driver cursor, and with it the
                # transaction and the SQLite lock, referenced from the traceback's
                # frames, in a cycle only the garbage collector would free.
                traceback.clear_frames(exc.__traceback__)
                if committing and on_commit is not None:
                    on_commit()
                raise
            except Exception as exc:
                if not _is_sqlite_locked(exc):
                    raise
                if loop.time() >= deadline:
                    raise TimeoutError(lock_timeout) from exc
                if attempt < _SQLITE_BUSY_MAX_RETRIES:
                    logger.warning(
                        "SQLite busy on write (attempt %d/%d) — retrying",
                        attempt,
                        _SQLITE_BUSY_MAX_RETRIES,
                    )
                elif not _is_sqlite_table_locked(exc):
                    raise
                try:
                    async with asyncio.timeout_at(deadline):
                        await asyncio.sleep(_sqlite_busy_delay(attempt))
                except TimeoutError:
                    raise TimeoutError(lock_timeout) from exc
            else:
                if on_commit is not None:
                    on_commit()
                return result

    async def _write_target_locked(
        self,
        targets: list[str] | tuple[str, ...],
        operation: Callable[[Any], Awaitable[Any]],
    ) -> Any:
        """Serialize replay-sensitive work by target in deterministic order."""
        from sqlalchemy import text

        ordered_targets = sorted(set(targets))
        if not ordered_targets:
            return await self._write(operation)
        # Same defensive read as __init__'s _is_sqlite: a minimal injected
        # engine without a dialect is treated as SQLite instead of raising
        # AttributeError on this path alone.
        dialect = getattr(getattr(self._engine, "dialect", None), "name", "sqlite")
        if dialect in {"mysql", "mariadb"}:
            return await self._retry_rolled_back(
                functools.partial(self._write_mysql_target_locked, ordered_targets), operation
            )

        async def locked_operation(conn: Any) -> Any:
            if dialect == "postgresql":
                for target in ordered_targets:
                    await conn.execute(
                        text("SELECT pg_advisory_xact_lock(:key)"),
                        {"key": _postgres_target_lock_key(target)},
                    )
            elif dialect == "sqlite":
                # SQLite has no row/advisory locks. BEGIN IMMEDIATE obtains the
                # database write reservation before either side reads state.
                await conn.exec_driver_sql("BEGIN IMMEDIATE")
            return await operation(conn)

        return await self._write(locked_operation)

    async def _write_mysql_target_locked(
        self,
        targets: list[str],
        operation: Callable[[Any], Awaitable[Any]],
    ) -> Any:
        """Hold MySQL connection locks until the transaction has committed.

        A contended waiter must not sit on a pooled connection for the whole
        ``_TARGET_LOCK_TIMEOUT_S`` budget: each attempt waits only
        ``_TARGET_LOCK_ATTEMPT_WAIT_S`` inside GET_LOCK and hands the
        connection back before retrying, so publishers queueing on one target
        cannot exhaust the pool and stall unrelated broker work.
        """
        loop = asyncio.get_running_loop()
        deadline = loop.time() + _TARGET_LOCK_TIMEOUT_S
        while True:
            blocked, value = await self._attempt_mysql_target_locked(targets, operation)
            if blocked is None:
                return value
            if loop.time() >= deadline:
                raise RuntimeError(
                    f"timed out acquiring database broker target lock for {blocked!r}"
                )

    async def _attempt_mysql_target_locked(
        self,
        targets: list[str],
        operation: Callable[[Any], Awaitable[Any]],
    ) -> tuple[str | None, Any]:
        """Take one pooled connection and either do the work or give it back.

        Returns ``(None, result)`` once every named lock was won and the
        operation committed, or ``(blocked_target, None)`` when a lock was
        still held elsewhere — and in that case the connection is already back
        in the pool with no lock retained, so the caller can retry cheaply.
        """
        from sqlalchemy import text

        async with self._opened(self._engine.connect()) as conn:
            transaction = await conn.begin()
            acquired: list[str] = []
            blocked: str | None = None
            try:
                for target in targets:
                    lock_name = _mysql_target_lock_name(target)
                    result = await conn.execute(
                        text("SELECT GET_LOCK(:name, :timeout)"),
                        {"name": lock_name, "timeout": _TARGET_LOCK_ATTEMPT_WAIT_S},
                    )
                    if result.scalar_one() != 1:
                        blocked = target
                        break
                    acquired.append(lock_name)
                if blocked is not None:
                    return blocked, None
                value = await operation(conn)
                await transaction.commit()
                return None, value
            except BaseException:
                if transaction.is_active:
                    await transaction.rollback()
                raise
            finally:
                # Named locks survive commit and connection-pool return. Always
                # release them explicitly so a pooled connection cannot retain
                # ownership after this operation.
                # A lost connection has released them already; using it again
                # would open a new one.
                for lock_name in reversed(acquired) if not conn.invalidated else ():
                    await conn.execute(
                        text("SELECT RELEASE_LOCK(:name)"),
                        {"name": lock_name},
                    )
                if conn.in_transaction():
                    await conn.rollback()

    async def _now(self, conn: Any) -> datetime:
        """Current time from the DATABASE server clock (not the app host's).

        Every skew-sensitive timestamp — a message's claim visibility
        (``available_at``), the reclaim cutoff (``claimed_at``), the retry
        backoff, and the prune age — is both STAMPED and COMPARED against this
        one clock, so cross-host clock skew can't make one consumer reclaim a
        peer's fresh claim early, delay a message's visibility, or prune by the
        wrong wall clock (competing consumers and the producer commonly run on
        different hosts).

        SQLite's ``CURRENT_TIMESTAMP`` is only second-resolution. ``strftime``
        keeps millisecond precision while still sourcing time from SQLite,
        which makes retained-message TTL independent of the application clock.
        """
        from sqlalchemy import text

        dialect = self._engine.dialect.name
        if dialect == "postgresql":
            result = await conn.execute(text("SELECT now()"))
            return cast(datetime, result.scalar_one())
        if dialect in {"mysql", "mariadb"}:
            # UTC_TIMESTAMP(6) (not NOW(), which is session-timezone dependent)
            # returns microsecond-precision naive UTC; tag it UTC so it
            # round-trips like an app-clock timestamp (columns are tz-aware).
            result = await conn.execute(text("SELECT UTC_TIMESTAMP(6)"))
            return cast(datetime, result.scalar_one()).replace(tzinfo=UTC)
        if dialect == "sqlite":
            result = await conn.execute(text("SELECT strftime('%Y-%m-%d %H:%M:%f', 'now')"))
            raw = cast(str, result.scalar_one())
            return datetime.fromisoformat(raw).replace(tzinfo=UTC)
        return datetime.now(UTC)

    async def _delete_retained(self, conn: Any, retained_ids: list[str]) -> None:
        """Delete ledger rows explicitly before their retained sources.

        The FK also cascades on server databases. The explicit delete keeps
        cleanup correct on injected SQLite engines where foreign keys may not
        have been enabled by ``_install_sqlite_pragmas``.

        Chunked because every caller's id list is bounded only by the retained
        table's own size: one ``IN (...)`` over more ids than the driver's bind
        limit raises (SQLite "too many SQL variables" at 32,766; asyncpg at
        32,767), and since prune/publish/subscribe all delete through here, the
        only routine that can shrink the table would be the one that fails on
        it.
        """
        if not retained_ids:
            return
        from sqlalchemy import delete

        retained, delivery = _retained_tables()
        for start in range(0, len(retained_ids), _RETAINED_ID_CHUNK):
            chunk = retained_ids[start : start + _RETAINED_ID_CHUNK]
            await conn.execute(delete(delivery).where(delivery.c.retained_message_id.in_(chunk)))
            await conn.execute(delete(retained).where(retained.c.id.in_(chunk)))

    async def _prune_expired_retained(
        self,
        conn: Any,
        now: datetime,
        target: str | None = None,
        *,
        limit: int | None = None,
    ) -> int:
        from sqlalchemy import select

        retained, _ = _retained_tables()
        expired = select(retained.c.id).where(retained.c.expires_at <= now).limit(limit)
        if target is not None:
            expired = expired.where(retained.c.target == target)
        ids = [row[0] for row in await conn.execute(expired)]
        await self._delete_retained(conn, ids)
        return len(ids)

    async def _fan_out_retained(
        self,
        conn: Any,
        sources: list[Any],
        groups: list[str],
    ) -> int:
        """Materialize each source/group pair once using its durable ledger.

        Safe to repeat for the same page: one ledger SELECT per call names the
        pairs already delivered and only the missing ones are written, so a
        replayed page inserts nothing and raises nothing. Callers hold the
        target lock, which keeps a concurrent replay from slipping a pair in
        between that SELECT and the insert.
        """
        from sqlalchemy import select

        if not groups or not sources:
            return 0
        _, _, message = broker_schema()
        _, delivery = _retained_tables()
        unique_groups = sorted(set(groups))

        existing_result = await conn.execute(
            select(delivery.c.retained_message_id, delivery.c.consumer_group).where(
                delivery.c.retained_message_id.in_([source["id"] for source in sources]),
                delivery.c.consumer_group.in_(unique_groups),
            )
        )
        existing = {(row[0], row[1]) for row in existing_result}
        missing = [
            (source, group)
            for source in sources
            for group in unique_groups
            if (source["id"], group) not in existing
        ]
        if not missing:
            return 0

        delivered_at = await self._now(conn)
        ledger_rows = [
            {
                "retained_message_id": source["id"],
                "consumer_group": group,
                "broker_message_id": _delivery_message_id(cast(str, source["id"]), group),
                "delivered_at": delivered_at,
            }
            for source, group in missing
        ]
        await conn.execute(delivery.insert(), ledger_rows)
        await conn.execute(
            message.insert(),
            [
                {
                    "id": ledger["broker_message_id"],
                    "target": source["target"],
                    "consumer_group": group,
                    "event_type": source["event_type"],
                    "payload": source["payload"],
                    "headers": source["headers"],
                    "status": "pending",
                    "attempts": 0,
                    "available_at": delivered_at,
                    "claimed_at": None,
                    "claimed_by": None,
                    "created_at": delivered_at,
                    "last_error": None,
                }
                for (source, group), ledger in zip(missing, ledger_rows, strict=True)
            ],
        )
        return len(missing)

    async def _publish_stored(
        self,
        target: str,
        payload: bytes,
        headers: dict[str, str] | None,
    ) -> None:
        from sqlalchemy import select

        expected_groups: list[str] = []
        if self._orphan_replay_policy == "expected_groups":
            expected_groups = self._expected_consumer_groups.get(target, [])
            if not expected_groups:
                raise ConfigurationError(
                    "expected_consumer_groups must contain a non-empty group list "
                    f"for target {target!r} when orphan_replay_policy='expected_groups'"
                )
        _, subscription, _ = broker_schema()
        retained, _ = _retained_tables()
        event_type = (headers or {}).get("event_type", "")
        headers_blob = json.dumps(headers) if headers else None

        async def op(conn: Any) -> int:
            now = await self._now(conn)
            # Every publish removes more than the one source it adds, so the rest
            # follows without one publish paying for a whole expired backlog.
            await self._prune_expired_retained(conn, now, target, limit=_RETAINED_ID_CHUNK)
            source = {
                "id": str(uuid4()),
                "target": target,
                "event_type": event_type,
                "payload": payload,
                "headers": headers_blob,
                "created_at": now,
                "expires_at": now + timedelta(seconds=self._orphan_retention_seconds),
            }
            await conn.execute(retained.insert().values(**source))
            groups = [
                row[0]
                for row in await conn.execute(
                    select(subscription.c.consumer_group).where(subscription.c.target == target)
                )
            ]
            if self._orphan_replay_policy == "expected_groups":
                groups = sorted(set(groups).union(expected_groups))
            delivered = await self._fan_out_retained(conn, [source], groups)
            if self._orphan_replay_policy == "expected_groups" or (
                self._orphan_replay_policy == "first_groups" and groups
            ):
                await self._delete_retained(conn, [cast(str, source["id"])])
            return delivered

        async with self._answer_within(self._call_timeout_s):
            delivered: int = await self._write_target_locked([target], op)
        logger.debug(
            "stored publish target=%s fanned out to %d current group(s)",
            target,
            delivered,
        )

    # ----- producer side -----------------------------------------------

    @_on_owning_loop
    async def publish(
        self,
        target: str,
        payload: bytes,
        headers: dict[str, str] | None = None,
    ) -> None:
        """Fan out on write: one ``broker_message`` row per subscribed group.

        Looks up every ``consumer_group`` subscribed to ``target`` (populated
        by ``DatabaseConsumer.start()``) and inserts one row per group in a
        single transaction. With no group, applies the configured ``error``,
        ``wait``, or retained-message ``store`` policy.
        """
        if len(payload) > self._max_payload_bytes:
            raise ConfigurationError(
                f"database broker payload is {len(payload)} bytes, exceeding "
                f"max_payload_bytes={self._max_payload_bytes}. Reduce the payload "
                "or increase the limit."
            )
        await self._ensure_schema()
        if self._no_subscriber_policy == "store":
            await self._publish_stored(target, payload, headers)
            return
        from sqlalchemy import select

        _, subscription, message = broker_schema()
        event_type = (headers or {}).get("event_type", "")
        headers_blob = json.dumps(headers) if headers else None

        async def op(conn: Any) -> int:
            result = await conn.execute(
                select(subscription.c.consumer_group).where(subscription.c.target == target)
            )
            groups = [row[0] for row in result]
            if not groups:
                return 0
            now = await self._now(conn)
            rows = [
                {
                    "id": str(uuid4()),
                    "target": target,
                    "consumer_group": group,
                    "event_type": event_type,
                    "payload": payload,
                    "headers": headers_blob,
                    "status": "pending",
                    "attempts": 0,
                    "available_at": now,
                    "claimed_at": None,
                    "claimed_by": None,
                    "created_at": now,
                    "last_error": None,
                }
                for group in groups
            ]
            await conn.execute(message.insert(), rows)
            return len(groups)

        loop = asyncio.get_running_loop()
        deadline = loop.time() + self._no_subscriber_wait_timeout_s
        while True:
            async with self._answer_within(self._call_timeout_s):
                count = await self._write(op)
            if count:
                logger.debug("publish target=%s fanned out to %d group(s)", target, count)
                return
            if self._no_subscriber_policy == "error":
                raise NoSubscribersError(target)
            remaining = deadline - loop.time()
            if remaining <= 0:
                raise NoSubscribersError(target, self._no_subscriber_wait_timeout_s)
            await asyncio.sleep(min(self._no_subscriber_wait_poll_interval_s, remaining))

    @_on_owning_loop
    async def close(self) -> None:
        """Dispose the engine (and its connection pool). Idempotent-friendly
        (close-after-close does not raise — ``AsyncEngine.dispose`` itself
        tolerates repeated calls). A server that does not answer cannot hold up
        a shutdown: nothing is in flight here, so its connections are dropped."""
        try:
            async with self._answer_within(_CLOSE_TIMEOUT_S):
                await self._engine.dispose()
        except TimeoutError as exc:
            logger.warning("closed the database broker by dropping its connections: %s", exc)

    # ----- consumer side -------------------------------------------------

    @_on_owning_loop
    async def subscribe(self, targets: list[str] | tuple[str, ...], group: str) -> None:
        """Upsert ``(target, group)`` subscription rows — idempotent AND
        concurrency-safe.

        Uses the dialect-native upsert (Postgres/SQLite ``ON CONFLICT DO
        UPDATE``, MySQL/MariaDB ``ON DUPLICATE KEY UPDATE``) so two workers of the same
        replicated module registering the same ``(target, consumer_group)`` at
        once can't collide on the PK. A check-then-insert races here: both
        workers see no row, both insert, and one dies with IntegrityError —
        exactly the first-deploy hazard for a replicated module. Refreshes
        ``updated_at`` on conflict so the row doubles as a liveness marker.

        Under ``no_subscriber_policy="store"`` the retained backlog is then
        replayed one committed page at a time (see the comment below).
        """
        if not targets:
            return
        await self._ensure_schema()
        _require_skip_locked(self._engine, await self._mysql_server_version())
        _, subscription, _ = broker_schema()
        retained, delivery = _retained_tables()
        ordered_targets = sorted(set(targets))

        async def register(conn: Any) -> dict[str, list[str]]:
            from sqlalchemy import select

            now = await self._now(conn)
            rows = [
                {"target": target, "consumer_group": group, "updated_at": now}
                for target in ordered_targets
            ]
            await conn.execute(self._upsert_subscription(subscription, rows))

            backlog: dict[str, list[str]] = {}
            if self._no_subscriber_policy != "store":
                return backlog
            for target in ordered_targets:
                await self._prune_expired_retained(conn, now, target)
                if self._orphan_replay_policy not in {"ttl_all_groups", "first_groups"}:
                    continue
                ids = (
                    select(retained.c.id)
                    .where(
                        retained.c.target == target,
                        retained.c.expires_at > now,
                    )
                    .order_by(retained.c.created_at, retained.c.id)
                )
                if self._orphan_replay_policy == "ttl_all_groups":
                    # The replay fans out to this group alone, so a source it
                    # already received would only be re-read for nothing.
                    ids = ids.where(
                        ~select(delivery.c.retained_message_id)
                        .where(
                            delivery.c.retained_message_id == retained.c.id,
                            delivery.c.consumer_group == group,
                        )
                        .exists()
                    )
                backlog[target] = [row[0] for row in await conn.execute(ids)]
            return backlog

        # The registration commits first: a publish after it fans out to this
        # group itself, so the ids listed here are exactly the backlog to
        # replay. Each page then commits under its own target lock, so a
        # publish to the target waits for one page, not the whole replay. A
        # crash between pages leaves the committed pages in place; the next
        # start replays the rest and the ledger skips what was delivered.
        # Give each transaction its own deadline so a long replay can progress.
        async with self._answer_within(self._call_timeout_s):
            backlog = await self._write_target_locked(ordered_targets, register)
        for target, source_ids in backlog.items():
            for start in range(0, len(source_ids), _RETAINED_ID_CHUNK):
                page = source_ids[start : start + _RETAINED_ID_CHUNK]
                async with self._answer_within(self._call_timeout_s):
                    await self._write_target_locked(
                        [target], functools.partial(self._replay_page, target, group, page)
                    )

    async def _replay_page(self, target: str, group: str, page: list[str], conn: Any) -> None:
        """Fan one page of retained sources out to the replay groups.

        Paging by id keeps the backlog's payload volume from being resident at
        once (SQLAlchemy's async ``execute()`` prebuffers a whole result): under
        ``ttl_all_groups`` the retained table holds every publish of the
        retention window, and a group new to it replays all of it.
        """
        from sqlalchemy import select

        _, subscription, _ = broker_schema()
        retained, _ = _retained_tables()
        if self._orphan_replay_policy == "first_groups":
            group_result = await conn.execute(
                select(subscription.c.consumer_group).where(subscription.c.target == target)
            )
            replay_groups = [row[0] for row in group_result]
        else:
            replay_groups = [group]
        page_result = await conn.execute(
            select(retained)
            .where(retained.c.id.in_(page))
            .order_by(retained.c.created_at, retained.c.id)
        )
        await self._fan_out_retained(conn, list(page_result.mappings()), replay_groups)
        if self._orphan_replay_policy == "first_groups":
            await self._delete_retained(conn, page)

    def _upsert_subscription(self, subscription: Any, rows: list[dict[str, Any]]) -> Any:
        """Build the dialect-native subscription upsert statement.

        Postgres/SQLite: ``INSERT ... ON CONFLICT (target, consumer_group) DO
        UPDATE SET updated_at=excluded.updated_at``. MySQL/MariaDB: ``INSERT
        ... ON DUPLICATE KEY UPDATE``. Any other dialect (unreachable for the
        supported backends) falls back to a plain insert.
        """
        name = self._engine.dialect.name
        if name == "postgresql":
            from sqlalchemy.dialects.postgresql import insert as pg_insert

            pg_stmt = pg_insert(subscription).values(rows)
            return pg_stmt.on_conflict_do_update(
                index_elements=["target", "consumer_group"],
                set_={"updated_at": pg_stmt.excluded.updated_at},
            )
        if name == "sqlite":
            from sqlalchemy.dialects.sqlite import insert as sqlite_insert

            sqlite_stmt = sqlite_insert(subscription).values(rows)
            return sqlite_stmt.on_conflict_do_update(
                index_elements=["target", "consumer_group"],
                set_={"updated_at": sqlite_stmt.excluded.updated_at},
            )
        if name in {"mysql", "mariadb"}:
            from sqlalchemy.dialects.mysql import insert as mysql_insert

            mysql_stmt = mysql_insert(subscription).values(rows)
            return mysql_stmt.on_duplicate_key_update(updated_at=mysql_stmt.inserted.updated_at)
        from sqlalchemy import insert

        return insert(subscription).values(rows)

    async def claim_batch(
        self,
        group: str,
        *,
        batch_size: int,
        consumer_name: str,
        reclaim_stale_seconds: float = _DEFAULT_RECLAIM_STALE_S,
        max_attempts: int | None = None,
        targets: list[str] | tuple[str, ...] | None = None,
        exclude_ids: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        """Claim up to ``batch_size`` due rows for ``group``.

        ``targets``, when given, restricts the claim to rows for those
        targets. A consumer passes the targets it currently consumes, so rows
        fanned out through a subscription its module no longer consumes stay
        ``pending`` for a rollback or an explicit ``drop_group(...,
        targets=...)`` instead of being dead-lettered as undeserializable.

        Picks up both freshly ``pending`` rows AND rows stuck in ``claimed``
        whose ``claimed_at`` is older than ``reclaim_stale_seconds`` — the
        latter are orphans left by a consumer that crashed between claim and
        ack, so reclaiming them is what preserves at-least-once delivery across
        a consumer crash (the DB analogue of the Redis adapter's XAUTOCLAIM
        reclaim). A row in ``exclude_ids`` is never claimed, stale or
        ``pending``: the caller is still running its listener, and a peer's
        charged reclaim may have put the row back to ``pending`` meanwhile.
        The order is dialect-specific. Postgres and SQLite run one
        select over both kinds, ordered by ``available_at``, so an orphaned
        claim is reclaimed ahead of newer pending rows. MySQL and MariaDB claim
        pending rows first and let stale claims fill only what is left of
        ``batch_size``, so a stale claim waits behind a backlog that fills the
        page: InnoDB would otherwise lock the whole backlog and starve an
        overlapping claim.

        A reclaim re-stamps ``claimed_at``/``claimed_by``, and bumps
        ``attempts`` only when the abandoned claim had started dispatching
        the row (``renew_claims(..., start_dispatch=True)`` sets
        ``dispatch_started``). It has to charge that row: a consumer that
        crashes, is OOM-killed, or wedges past the lease cap never reaches
        ``fail()``, so without the charge the row would be handed out forever
        with ``attempts`` frozen at 0. Rows claimed in the same batch whose
        listener never started are reclaimed free, so a crash loop on one
        row does not spend the retry budget of the rows queued behind it.
        When ``max_attempts`` is given, a charged reclaim that exhausts it
        moves the row straight to ``dead`` and withholds it from the batch,
        because nothing on the crash path will run the cap in ``fail()``. A
        charged reclaim below the cap is withheld too: like ``fail()``, it
        puts the row back to ``pending`` for the failure backoff, with
        ``RECLAIMED_MID_DISPATCH`` as its ``last_error``.

        Postgres/MySQL: ``FOR UPDATE SKIP LOCKED`` lets concurrent consumers
        partition the backlog instead of blocking or double-claiming. SQLite
        (no row locking) opens the claim with ``BEGIN IMMEDIATE`` so claims on
        one file run one at a time — see ``_supports_skip_locked`` and the
        module docstring.
        """
        return await self._claim_filtered(
            group,
            batch_size=batch_size,
            consumer_name=consumer_name,
            reclaim_stale_seconds=reclaim_stale_seconds,
            max_attempts=max_attempts,
            targets=targets,
            exclude_ids=exclude_ids,
            skip_interrupted_at=None,
        )

    @_on_owning_loop
    async def _claim_filtered(
        self,
        group: str,
        *,
        batch_size: int,
        consumer_name: str,
        reclaim_stale_seconds: float,
        max_attempts: int | None,
        targets: list[str] | tuple[str, ...] | None,
        exclude_ids: list[str] | None,
        skip_interrupted_at: int | None,
        dispatch_slots: int | None = None,
    ) -> list[dict[str, Any]]:
        await self._ensure_schema()
        server_version = await self._mysql_server_version()
        _require_skip_locked(self._engine, server_version)
        from sqlalchemy import and_, or_, select, update

        _, _, message = broker_schema()
        cap = None if max_attempts is None else _positive_int(max_attempts, "max_attempts")
        charges: list[tuple[dict[str, Any], int, float | None]] = []

        async def op(conn: Any) -> list[dict[str, Any]]:
            charges.clear()
            if self._is_sqlite:
                # SQLite has no row locks: take the write reservation before
                # the SELECT, as _write_target_locked does, so two consumers
                # of one group cannot both read the same pending rows.
                await conn.exec_driver_sql("BEGIN IMMEDIATE")
            now = await self._now(conn)
            stale_cutoff = now - timedelta(seconds=reclaim_stale_seconds)

            async def due(*status_filter: Any, limit: int) -> list[dict[str, Any]]:
                stmt = (
                    select(message)
                    .where(
                        message.c.consumer_group == group,
                        message.c.available_at <= now,
                        *status_filter,
                    )
                    .order_by(message.c.available_at)
                    .limit(limit)
                )
                if targets is not None:
                    stmt = stmt.where(message.c.target.in_(list(targets)))
                if exclude_ids:
                    stmt = stmt.where(message.c.id.not_in(exclude_ids))
                if skip_interrupted_at is not None:
                    stmt = stmt.where(
                        or_(
                            message.c.last_error.is_(None),
                            message.c.last_error != RECLAIMED_MID_DISPATCH,
                            message.c.attempts < skip_interrupted_at,
                        )
                    )
                if _supports_skip_locked(self._engine, server_version):
                    stmt = stmt.with_for_update(skip_locked=True)
                return [dict(row._mapping) for row in await conn.execute(stmt)]

            stale = and_(message.c.status == "claimed", message.c.claimed_at <= stale_cutoff)
            dialect = getattr(getattr(self._engine, "dialect", None), "name", "sqlite")
            if dialect in _MYSQL_FAMILY_DIALECTS:
                # Two selects rather than one OR: InnoDB locks every row an
                # OR / ORDER BY scan visits, so a single select over the whole
                # backlog makes an overlapping claim skip all of it.
                rows = await due(message.c.status == "pending", limit=batch_size)
                if len(rows) < batch_size:
                    rows += await due(stale, limit=batch_size - len(rows))
            else:
                rows = await due(or_(message.c.status == "pending", stale), limit=batch_size)

            charged = [
                row for row in rows if row["status"] == "claimed" and row["dispatch_started"]
            ]
            exhausted_ids = (
                set()
                if cap is None
                else {row["id"] for row in charged if int(row["attempts"]) + 1 >= cap}
            )
            uncharged_ids = [
                row["id"]
                for row in rows
                if row["status"] != "claimed" or not row["dispatch_started"]
            ]
            if dispatch_slots is not None:
                del uncharged_ids[dispatch_slots:]

            if uncharged_ids:
                await conn.execute(
                    update(message)
                    .where(message.c.id.in_(uncharged_ids))
                    .values(
                        status="claimed",
                        claimed_at=now,
                        claimed_by=consumer_name,
                        dispatch_started=False,
                    )
                )
            for row in charged:
                if row["id"] in exhausted_ids:
                    charges.append((row, int(row["attempts"]) + 1, None))
                    continue
                attempts = int(row["attempts"]) + 1
                retry_in_s = self._retry_delay(attempts)
                await conn.execute(
                    update(message)
                    .where(message.c.id == row["id"])
                    .values(
                        status="pending",
                        attempts=attempts,
                        available_at=now + timedelta(seconds=retry_in_s),
                        claimed_at=None,
                        claimed_by=None,
                        dispatch_started=False,
                        last_error=RECLAIMED_MID_DISPATCH,
                    )
                )
                charges.append((row, attempts, retry_in_s))
            if exhausted_ids:
                await conn.execute(
                    update(message)
                    .where(message.c.id.in_(exhausted_ids))
                    .values(
                        status="dead",
                        attempts=message.c.attempts + 1,
                        available_at=now,
                        claimed_at=None,
                        claimed_by=None,
                        dispatch_started=False,
                        last_error=(
                            f"reclaimed {cap} times without completing "
                            "(consumer crashed or wedged mid-dispatch)"
                        ),
                    )
                )

            claimed_ids = set(uncharged_ids)
            claimed_rows = ClaimBatch(row for row in rows if row["id"] in claimed_ids)
            claimed_rows.charged = len(charged)
            for row in claimed_rows:
                row["dispatch_started"] = False
            return claimed_rows

        def log_charges() -> None:
            for row, attempts, retry_in_s in charges:
                log_charged_reclaim(
                    logger,
                    group=group,
                    row_id=str(row["id"]),
                    event_type=str(row["event_type"]),
                    target=str(row["target"]),
                    attempts=attempts,
                    retry_in_s=retry_in_s,
                )

        async def return_claims(rows: list[dict[str, Any]]) -> None:
            if not rows:
                return
            try:
                await self.release_claims([row["id"] for row in rows], consumer_name=consumer_name)
            except Exception:
                logger.warning(
                    "could not release %d rows from a cancelled claim; "
                    "another consumer can reclaim them when their leases expire",
                    len(rows),
                    exc_info=True,
                )

        loop = asyncio.get_running_loop()
        started_at = loop.time()
        limit = max(self._call_timeout_s, reclaim_stale_seconds)
        try:
            rows = await self._write_lease(
                op,
                timeout_s=limit * self._claim_patience,
                on_commit=log_charges,
                on_cancel=return_claims,
            )
        except TimeoutError:
            self._claim_patience = min(self._claim_patience * 2, _CLAIM_TIMEOUT_FACTOR)
            raise
        if loop.time() - started_at < limit:
            self._claim_patience = 1.0
        return rows

    async def _write_lease(
        self,
        operation: Callable[[Any], Awaitable[_R]],
        *,
        timeout_s: float,
        on_commit: Callable[[], None] | None = None,
        on_cancel: Callable[[_R], Coroutine[Any, Any, None]] | None = None,
    ) -> _R:
        """Let a claim or renewal settle before its caller reconciles cancellation."""
        from sqlalchemy.pool import StaticPool

        protected = False

        async def tracked(conn: Any) -> _R:
            nonlocal protected
            # Cancelling a statement invalidates the connection. On an injected
            # SQLite StaticPool that connection can hold the entire database.
            protected = self._is_sqlite and isinstance(
                getattr(self._engine, "pool", None), StaticPool
            )
            result = await operation(conn)
            protected = True
            return result

        async def write() -> _R:
            # Keep the server deadline on the transaction, even during shutdown.
            async with self._answer_within(timeout_s):
                result: _R = await self._write(tracked, on_commit=on_commit)
                return result

        task = asyncio.create_task(write())
        cancelled = await _wait_for_store_task(task, can_cancel=lambda: not protected)
        if cancelled is None:
            return task.result()
        if not task.cancelled() and task.exception() is None and on_cancel is not None:
            release = asyncio.create_task(on_cancel(task.result()))
            await _wait_for_store_task(release)
            release.result()
        raise cancelled

    @_on_owning_loop
    async def renew_claims(
        self,
        row_ids: list[str],
        *,
        consumer_name: str,
        start_dispatch: bool = False,
    ) -> int:
        """Re-stamp ``claimed_at`` = server-now for rows THIS consumer still owns.

        ``start_dispatch=True`` also marks the rows' dispatch as started, in
        the same statement: the consumer passes it once per row just before
        handing the row to its listener, so a later stale reclaim charges
        that row an attempt. Heartbeat renewals leave the mark alone.

        The consumer's in-flight heartbeat: called every
        ``reclaim_stale_seconds / 3`` while a claimed batch dispatches, so rows
        waiting behind slow listeners (or the concurrency gate) are never
        reclaimed by a peer mid-dispatch — batch size stays decoupled from the
        reclaim window. Owner-guarded like ``ack``/``fail``: rows already
        reclaimed by a peer are skipped, and the returned count tells the
        caller how many rows are still theirs. Renewal stops when the process
        dies, so crash reclaim is unaffected.
        """
        if not row_ids:
            return 0
        from sqlalchemy import func, select, text, update

        _, _, message = broker_schema()
        owned = (
            message.c.id.in_(row_ids),
            message.c.status == "claimed",
            message.c.claimed_by == consumer_name,
        )

        async def op(conn: Any) -> int:
            # Wait for every conflicting lock before reading the clock. In
            # rollback-journal mode IMMEDIATE still lets a reader block COMMIT
            # for longer than the lease. In WAL mode the two locks are equivalent.
            if self._is_sqlite:
                await conn.exec_driver_sql("BEGIN EXCLUSIVE")
            else:
                await conn.execute(select(message.c.id).where(*owned).with_for_update())
            # Read server time in the UPDATE itself. PostgreSQL now() is
            # fixed at transaction start, before the lock.
            dialect = self._engine.dialect.name
            values: dict[str, Any] = {}
            if dialect == "postgresql":
                values["claimed_at"] = func.clock_timestamp()
            elif dialect in _MYSQL_FAMILY_DIALECTS:
                values["claimed_at"] = text("UTC_TIMESTAMP(6)")
            elif dialect == "sqlite":
                # SQLite supplies milliseconds. Pad to SQLAlchemy's six
                # fractional digits so stale cutoffs still compare as text.
                values["claimed_at"] = text("strftime('%Y-%m-%d %H:%M:%f000', 'now')")
            else:
                values["claimed_at"] = await self._now(conn)
            if start_dispatch:
                values["dispatch_started"] = True
            stamped_at = time.monotonic()
            result = await conn.execute(update(message).where(*owned).values(**values))
            return RenewalCount(result.rowcount or 0, stamped_at)

        return await self._write_lease(op, timeout_s=self._call_timeout_s)

    @_on_owning_loop
    async def release_claims(self, row_ids: list[str], *, consumer_name: str) -> int:
        """Hand rows THIS consumer claimed but never dispatched back to ``pending``.

        A stopping consumer calls it for the rows its stop kept from their
        listeners, so any consumer of the group can claim them at once instead
        of after ``reclaim_stale_seconds``. Nothing is charged: ``attempts`` and
        ``available_at`` stay as they were. Owner-guarded like
        ``renew_claims``, and a row whose dispatch started keeps its claim, so
        its stale reclaim still charges the attempt. Returns how many rows
        were released.
        """
        if not row_ids:
            return 0
        from sqlalchemy import update

        _, _, message = broker_schema()

        async def op(conn: Any) -> int:
            result = await conn.execute(
                update(message)
                .where(
                    message.c.id.in_(row_ids),
                    message.c.status == "claimed",
                    message.c.claimed_by == consumer_name,
                    message.c.dispatch_started.is_(False),
                )
                .values(status="pending", claimed_at=None, claimed_by=None)
            )
            return int(result.rowcount or 0)

        async with self._answer_within(self._call_timeout_s):
            count: int = await self._write(op)
        return count

    @_on_owning_loop
    async def release_interrupted_claims(self, row_ids: list[str], *, consumer_name: str) -> int:
        """Hand rows whose listener a stop cancelled back to ``pending``, uncharged.

        Unlike ``release_claims`` this also releases rows whose dispatch
        started, and clears that mark. A stop cancelling a healthy listener is
        no listener failure, so ``attempts`` and ``available_at`` stay as they
        were; the consumer withholds rows whose listener ran past the
        stuck-dispatch threshold, which a stale reclaim then charges.
        Owner-guarded like ``release_claims``. Returns how many rows were released.
        """
        if not row_ids:
            return 0
        from sqlalchemy import update

        _, _, message = broker_schema()

        async def op(conn: Any) -> int:
            result = await conn.execute(
                update(message)
                .where(
                    message.c.id.in_(row_ids),
                    message.c.status == "claimed",
                    message.c.claimed_by == consumer_name,
                )
                .values(status="pending", claimed_at=None, claimed_by=None, dispatch_started=False)
            )
            return int(result.rowcount or 0)

        async with self._answer_within(self._call_timeout_s):
            count: int = await self._write(op)
        return count

    @_on_owning_loop
    async def ack(self, row_id: str, *, consumer_name: str) -> None:
        """Complete a row THIS consumer still owns: delete it (default) or mark
        it 'done' (mark mode, which keeps the row for the prune job — see
        ``prune``).

        Guarded by ``status='claimed' AND claimed_by=:consumer_name`` (a
        compare-and-swap): a late ack from a consumer whose row was already
        reclaimed — and possibly dead-lettered — by a peer is a no-op, never
        deleting or completing a row the caller no longer owns.
        """
        from sqlalchemy import delete, update

        _, _, message = broker_schema()

        async def op(conn: Any) -> None:
            if self._completion_mode == "delete":
                await conn.execute(delete(message).where(*_owned(message, row_id, consumer_name)))
            else:
                await conn.execute(
                    update(message)
                    .where(*_owned(message, row_id, consumer_name))
                    .values(status="done")
                )

        async with self._answer_within(self._call_timeout_s):
            await self._write(op)

    def _retry_delay(self, attempts: int) -> float:
        return retry_backoff_s(attempts, self._retry_backoff_base_s, self._retry_backoff_cap_s)

    @_on_owning_loop
    async def fail(self, row_id: str, error: str, *, consumer_name: str, max_attempts: int) -> bool:
        """Record a dispatch failure for a row THIS consumer still owns:
        attempts++ with backoff, staying 'pending' until ``max_attempts`` is
        reached, then 'dead'. Returns False when it no longer owns the row.

        Guarded by ``status='claimed' AND claimed_by=:consumer_name`` and the
        attempt count is read from the row INSIDE the same transaction (not a
        caller snapshot), so a late failure from a consumer whose row was
        already reclaimed by a peer — or already moved to a terminal state — is
        a no-op instead of resurrecting a dead row or writing a stale attempt
        count.

        A dead letter is logged at ERROR once its transaction commits, also
        when a cancel lands after the commit was sent.
        """
        from sqlalchemy import select, update

        _, _, message = broker_schema()
        dead: list[Any] = []

        async def op(conn: Any) -> bool:
            dead.clear()
            current = (
                await conn.execute(
                    select(
                        message.c.attempts,
                        message.c.event_type,
                        message.c.target,
                        message.c.consumer_group,
                    ).where(*_owned(message, row_id, consumer_name))
                )
            ).one_or_none()
            if current is None:
                return False  # reclaimed by a peer or already terminal — late write is a no-op
            new_attempts = current.attempts + 1
            now = await self._now(conn)
            if new_attempts >= max_attempts:
                status = "dead"
                available_at = now
                dead.append(current)
            else:
                status = "pending"
                available_at = now + timedelta(seconds=self._retry_delay(new_attempts))
            result = await conn.execute(
                update(message)
                .where(*_owned(message, row_id, consumer_name))
                .values(
                    status=status,
                    attempts=new_attempts,
                    available_at=available_at,
                    last_error=error,
                    claimed_at=None,
                    claimed_by=None,
                )
            )
            if _rowcount(result) != 1:
                # Under READ COMMITTED a peer's reclaim can commit between the
                # read and this write, which then re-checks the owner and skips.
                dead.clear()
                return False
            return True

        def log_dead_letters() -> None:
            for row in dead:
                log_dead_letter(
                    logger,
                    row_id=row_id,
                    event_type=str(row.event_type),
                    target=str(row.target),
                    group=str(row.consumer_group),
                    attempts=row.attempts + 1,
                    reason=error,
                )

        async with self._answer_within(self._call_timeout_s):
            return bool(await self._write(op, on_commit=log_dead_letters))

    @_on_owning_loop
    async def dead_letter(self, row_id: str, error: str, *, consumer_name: str) -> None:
        """Mark a poison row THIS consumer still owns 'dead' immediately
        (undeserializable payload or missing ``event_type`` — retrying can never
        succeed).

        Guarded by ``status='claimed' AND claimed_by=:consumer_name`` for the
        same reason as ``ack``/``fail``: a late call after a peer reclaimed the
        row is a no-op.
        """
        from sqlalchemy import update

        _, _, message = broker_schema()

        async def op(conn: Any) -> None:
            await conn.execute(
                update(message)
                .where(*_owned(message, row_id, consumer_name))
                .values(status="dead", last_error=error)
            )

        async with self._answer_within(self._call_timeout_s):
            await self._write(op)

    @_on_owning_loop
    async def prune(
        self,
        *,
        retention_age_seconds: float | None = None,
        retention_count: int | None = None,
    ) -> int:
        """Delete terminal ('done'/'dead') rows by age and/or by count.

        - ``retention_age_seconds``: delete rows that became terminal more than
          ``retention_age_seconds`` ago.
        - ``retention_count``: keep only the ``retention_count`` rows per
          ``(target, consumer_group)`` that became terminal last; delete the rest.

        Both terminal-row settings are optional. Expired retained sources are
        always pruned, including when neither setting is supplied. When both
        terminal settings are set, age runs before count in one transaction.
        **Only terminal queue rows are ever deleted** — 'pending'/'claimed'
        rows are undelivered work and are never touched. Returns the total
        number of terminal rows and retained sources deleted.

        No column records when a row became terminal, but every write that ends
        a delivery leaves the time behind: ``claimed_at`` holds the finished
        dispatch's last claim or renewal, and a write that clears it stamps
        ``available_at`` instead.
        """
        await self._ensure_schema()
        from sqlalchemy import delete, func, select

        _, _, message = broker_schema()
        terminal = message.c.status.in_(_TERMINAL_STATUSES)
        finished_at = func.coalesce(message.c.claimed_at, message.c.available_at)

        async def op(conn: Any) -> int:
            now = await self._now(conn)
            deleted_local = await self._prune_expired_retained(conn, now)
            if retention_age_seconds is not None:
                cutoff = now - timedelta(seconds=retention_age_seconds)
                result = await conn.execute(
                    delete(message).where(
                        terminal,
                        # Implied by the next condition, and indexed.
                        message.c.created_at < cutoff,
                        finished_at < cutoff,
                    )
                )
                deleted_local += _rowcount(result)
            if retention_count is not None:
                # Rank terminal rows newest-first within each logical queue and
                # delete everything past the keep-count. The window subquery is
                # wrapped in a derived table (``.subquery()``) so the DELETE's
                # IN-subquery reads FROM that derived table, not from
                # ``broker_message`` directly — MySQL rejects a subquery that
                # references the delete target directly (error 1093); Postgres
                # and SQLite accept the derived-table form too.
                rank = (
                    func.row_number()
                    .over(
                        partition_by=(message.c.target, message.c.consumer_group),
                        order_by=finished_at.desc(),
                    )
                    .label("rn")
                )
                ranked = select(message.c.id, rank).where(terminal).subquery()
                doomed = select(ranked.c.id).where(ranked.c.rn > retention_count)
                # Re-assert ``terminal`` on the outer DELETE too: the doomed ids
                # already come from a terminal-only ranking, but this makes the
                # never-touch-undelivered-rows guarantee independent of the
                # subquery — a pending/claimed row can never be deleted even if
                # the ranking logic later regresses.
                result = await conn.execute(
                    delete(message).where(message.c.id.in_(doomed), terminal)
                )
                deleted_local += _rowcount(result)
            return deleted_local

        async with self._answer_within(_PRUNE_TIMEOUT_S):
            deleted: int = await self._write(op)
        if deleted:
            logger.debug("prune deleted %d terminal row(s)", deleted)
        return deleted

    @_on_owning_loop
    async def group_backlog(
        self, *, targets: list[str] | tuple[str, ...] | None = None
    ) -> dict[str, int]:
        """Map every group to its pending and claimed row count.

        A group counts when it is subscribed or still holds pending or
        claimed rows, so rows left behind by an unsubscribed group show up.
        ``targets``, when given, counts only rows of those targets (what
        ``drop_group`` with the same ``targets`` deletes) and lists only groups
        subscribed to or holding rows on them.
        """
        await self._ensure_schema()
        from sqlalchemy import func, select

        _, subscription, message = broker_schema()

        async def op(conn: Any) -> dict[str, int]:
            groups_query = select(subscription.c.consumer_group).distinct()
            counts_query = (
                select(message.c.consumer_group, func.count())
                .where(message.c.status.in_(("pending", "claimed")))
                .group_by(message.c.consumer_group)
            )
            if targets is not None:
                groups_query = groups_query.where(subscription.c.target.in_(list(targets)))
                counts_query = counts_query.where(message.c.target.in_(list(targets)))
            backlog = {str(row[0]): 0 for row in await conn.execute(groups_query)}
            counts = await conn.execute(counts_query)
            for group, count in counts:
                backlog[str(group)] = int(count)
            return dict(sorted(backlog.items()))

        result: dict[str, int] = await self._write(op)
        return result

    @_on_owning_loop
    async def subscribed_groups(self) -> set[str]:
        """Groups that still hold at least one subscription row."""
        await self._ensure_schema()
        from sqlalchemy import select

        _, subscription, _ = broker_schema()

        async def op(conn: Any) -> set[str]:
            rows = await conn.execute(select(subscription.c.consumer_group).distinct())
            return {str(row[0]) for row in rows}

        result: set[str] = await self._write(op)
        return result

    @_on_owning_loop
    async def subscriber_groups(self, targets: list[str]) -> dict[str, set[str]]:
        """The groups subscribed to each of ``targets`` that has any."""
        await self._ensure_schema()
        from sqlalchemy import select

        _, subscription, _ = broker_schema()

        async def op(conn: Any) -> dict[str, set[str]]:
            groups: dict[str, set[str]] = {}
            for target, group in await conn.execute(
                select(subscription.c.target, subscription.c.consumer_group).where(
                    subscription.c.target.in_(targets)
                )
            ):
                groups.setdefault(str(target), set()).add(str(group))
            return groups

        async with self._answer_within(self._call_timeout_s):
            result: dict[str, set[str]] = await self._write(op)
        return result

    @_on_owning_loop
    async def active_groups(self, *, within_seconds: float) -> set[str]:
        """Groups whose subscription rows were refreshed within ``within_seconds``.

        A running consumer re-stamps its subscription rows' ``updated_at``
        periodically (``touch_subscriptions``), so a group served by any
        deployment shows up here even when this one's modules do not derive
        it. Claims do not count: ``broker_message`` has no index on
        ``claimed_at`` to scan. Expects the broker tables to exist; it never
        creates them.
        """
        from sqlalchemy import select

        _, subscription, _ = broker_schema()

        async def op(conn: Any) -> set[str]:
            cutoff = await self._now(conn) - timedelta(seconds=within_seconds)
            rows = await conn.execute(
                select(subscription.c.consumer_group)
                .where(subscription.c.updated_at >= cutoff)
                .distinct()
            )
            return {str(row[0]) for row in rows}

        result: set[str] = await self._write(op)
        return result

    @_on_owning_loop
    async def touch_subscriptions(self, targets: list[str] | tuple[str, ...], group: str) -> None:
        """Stamp ``group``'s subscriptions to ``targets`` as served right now.

        A row another transaction holds locked (a replica's ``subscribe``
        upserting the same subscription) is skipped rather than waited for:
        that transaction stamps it itself, and one missed hourly touch stays
        inside the liveness window.
        """
        from sqlalchemy import select, update

        _, subscription, _ = broker_schema()
        server_version = await self._mysql_server_version()

        async def op(conn: Any) -> None:
            match = [
                subscription.c.consumer_group == group,
                subscription.c.target.in_(list(targets)),
            ]
            if _supports_skip_locked(self._engine, server_version):
                unlocked = await conn.execute(
                    select(subscription.c.target)
                    .where(*match)
                    .order_by(subscription.c.target)
                    .with_for_update(skip_locked=True)
                )
                match = [
                    subscription.c.consumer_group == group,
                    subscription.c.target.in_([row[0] for row in unlocked]),
                ]
            await conn.execute(
                update(subscription).where(*match).values(updated_at=await self._now(conn))
            )

        async with self._answer_within(self._call_timeout_s):
            await self._write(op)

    @_on_owning_loop
    async def sole_subscriber_targets(self, group: str) -> list[str]:
        """Targets ``group`` subscribes to that no other group subscribes to."""
        from sqlalchemy import func, select

        _, subscription, _ = broker_schema()
        held = select(subscription.c.target).where(subscription.c.consumer_group == group)

        async def op(conn: Any) -> list[str]:
            rows = await conn.execute(
                select(subscription.c.target)
                .where(subscription.c.target.in_(held))
                .group_by(subscription.c.target)
                .having(func.count() == 1)
                .order_by(subscription.c.target)
            )
            return [str(row[0]) for row in rows]

        result: list[str] = await self._write(op)
        return result

    @property
    def store_location(self) -> str:
        """The database URL this broker uses, with any secret masked."""
        return masked_url(self._engine.url)

    @property
    def no_subscriber_policy(self) -> str:
        """What a publish does when its target has no subscribed group."""
        return str(self._no_subscriber_policy)

    @property
    def no_subscriber_wait_timeout_seconds(self) -> float:
        """How long a publish waits for a subscriber under the ``wait`` policy."""
        return float(self._no_subscriber_wait_timeout_s)

    @property
    def orphan_replay_policy(self) -> str:
        """Which groups a stored publish reaches under the ``store`` policy."""
        return str(self._orphan_replay_policy)

    @property
    def orphan_retention_seconds(self) -> float:
        """How long a stored publish is kept for a group that subscribes later."""
        return float(self._orphan_retention_seconds)

    @property
    def expected_consumer_groups(self) -> dict[str, list[str]]:
        """A copy of the configured ``expected_consumer_groups``, keyed by normalized target."""
        return {target: list(groups) for target, groups in self._expected_consumer_groups.items()}

    def expected_targets(self, group: str) -> list[str]:
        """Targets whose every publish is queued for ``group`` by configuration alone.

        Under the ``store`` policy with ``orphan_replay_policy="expected_groups"``
        a publish fans out to its ``expected_consumer_groups`` whether or not
        they subscribe, so dropping such a group's subscription does not stop it.
        """
        if self._no_subscriber_policy != "store" or self._orphan_replay_policy != "expected_groups":
            return []
        return sorted(t for t, groups in self._expected_consumer_groups.items() if group in groups)

    @_on_owning_loop
    async def has_schema(self) -> bool:
        """Whether the broker tables exist, checked without creating anything.

        A SQLite file that does not exist yet is reported absent without
        connecting, since connecting would create it.
        """
        from sqlalchemy import inspect

        url = self._engine.url
        database = url.database
        if (
            url.get_backend_name() == "sqlite"
            and database
            and database != ":memory:"
            and not database.startswith("file:")
            and not os.path.exists(database)
        ):
            return False
        _, subscription, message = broker_schema()
        names = (subscription.name, message.name)
        # The inspector ignores schema_translate_map, so resolve the schema a
        # caller-supplied engine translates the broker tables into.
        translate = self._engine.get_execution_options().get("schema_translate_map") or {}
        schema = self._schema or translate.get(None)

        def tables_exist(connection: Any) -> bool:
            inspector = inspect(connection)
            return all(inspector.has_table(name, schema=schema) for name in names)

        try:
            async with self._opened(self._engine.connect()) as conn:
                exists: bool = await conn.run_sync(tables_exist)
        except asyncio.CancelledError as exc:
            # As in _write: the traceback's frames hold the cut statement's
            # cursor, and with it a shared cache's table lock, until gc.
            traceback.clear_frames(exc.__traceback__)
            raise
        return exists

    @_on_owning_loop
    async def stale_targets(
        self, group: str, targets: list[str] | tuple[str, ...]
    ) -> dict[str, int]:
        """Map each target ``group`` holds but ``targets`` omits to its backlog.

        A held target is one the group subscribes to or has pending or
        claimed rows for. The count is those undelivered rows. Nothing is
        removed: a rollback to a release that still consumes the target
        finds its backlog intact.
        """
        await self._ensure_schema()
        from sqlalchemy import func, select

        _, subscription, message = broker_schema()
        consumed = list(targets)

        async def op(conn: Any) -> dict[str, int]:
            subscribed = await conn.execute(
                select(subscription.c.target).where(
                    subscription.c.consumer_group == group,
                    subscription.c.target.not_in(consumed),
                )
            )
            stale = {str(row[0]): 0 for row in subscribed}
            counts = await conn.execute(
                select(message.c.target, func.count())
                .where(
                    message.c.consumer_group == group,
                    message.c.status.in_(("pending", "claimed")),
                    message.c.target.not_in(consumed),
                )
                .group_by(message.c.target)
            )
            for target, count in counts:
                stale[str(target)] = int(count)
            return dict(sorted(stale.items()))

        async with self._answer_within(self._call_timeout_s):
            result: dict[str, int] = await self._write(op)
        return result

    @_on_owning_loop
    async def drop_group(
        self, group: str, *, targets: list[str] | tuple[str, ...] | None = None
    ) -> tuple[int, int]:
        """Unsubscribe a retired group and delete its undelivered rows.

        ``targets``, when given, limits the removal to those targets' rows.
        Returns ``(subscriptions, rows)`` removed. Terminal rows stay for
        ``prune``. This is the cleanup behind ``modulith broker drop-group``.
        Expects the broker tables to exist; it never creates them.
        """
        from sqlalchemy import delete

        _, subscription, message = broker_schema()

        async def op(conn: Any) -> tuple[int, int]:
            drop_subscriptions = delete(subscription).where(subscription.c.consumer_group == group)
            drop_rows = delete(message).where(
                message.c.consumer_group == group,
                message.c.status.in_(("pending", "claimed")),
            )
            if targets is not None:
                drop_subscriptions = drop_subscriptions.where(
                    subscription.c.target.in_(list(targets))
                )
                drop_rows = drop_rows.where(message.c.target.in_(list(targets)))
            subscriptions = await conn.execute(drop_subscriptions)
            rows = await conn.execute(drop_rows)
            return _rowcount(subscriptions), _rowcount(rows)

        removed: tuple[int, int] = await self._write(op)
        return removed

    @_on_owning_loop
    async def list_dead_letters(
        self, *, after: tuple[datetime, str] | None = None, limit: int = 100
    ) -> list[DeadLetter]:
        """One page of dead-lettered deliveries, oldest first by ``(created_at, id)``.

        ``after`` is the ``cursor`` of the last entry of the previous page.
        Every entry is one group's delivery of a message, so a message that
        died for two groups is listed twice. Expects the broker tables to
        exist; it never creates them.
        """
        from sqlalchemy import and_, or_, select

        _, _, message = broker_schema()

        async def op(conn: Any) -> list[DeadLetter]:
            stmt = (
                select(message)
                .where(message.c.status == "dead")
                .order_by(message.c.created_at, message.c.id)
                .limit(limit)
            )
            if after is not None:
                created_at, row_id = after
                stmt = stmt.where(
                    or_(
                        message.c.created_at > created_at,
                        and_(message.c.created_at == created_at, message.c.id > row_id),
                    )
                )
            return [
                DeadLetter(
                    id=str(row["id"]),
                    target=str(row["target"]),
                    consumer_group=str(row["consumer_group"]),
                    event_type=row["event_type"],
                    attempts=int(row["attempts"]),
                    last_error=row["last_error"],
                    created_at=row["created_at"],
                )
                for row in (await conn.execute(stmt)).mappings()
            ]

        page: list[DeadLetter] = await self._write(op)
        return page

    @_on_owning_loop
    async def retry_dead_letters(self) -> int:
        """Make every dead-lettered delivery claimable again; return how many.

        Each row is already addressed to one consumer group, so only that
        group's consumer receives it again; rows other groups completed are
        not touched. Attempts and the recorded error are cleared. Expects the
        broker tables to exist; it never creates them.
        """
        from sqlalchemy import update

        _, _, message = broker_schema()

        async def op(conn: Any) -> int:
            result = await conn.execute(
                update(message)
                .where(message.c.status == "dead")
                .values(
                    status="pending",
                    attempts=0,
                    last_error=None,
                    available_at=await self._now(conn),
                    claimed_at=None,
                    claimed_by=None,
                    dispatch_started=False,
                )
            )
            return _rowcount(result)

        count: int = await self._write(op)
        return count


# ---------------------------------------------------------------------------
# Consumer implementation
# ---------------------------------------------------------------------------


class DatabaseConsumer(PollingConsumer):
    """Compatibility wrapper over the shared durable polling lifecycle."""

    def __init__(
        self,
        *,
        broker: DatabaseBroker,
        bus: Any,
        serializer: Any,
        consumer_name: str,
        group: str,
        targets: list[str] | tuple[str, ...],
        poll_interval_s: float = _DEFAULT_POLL_INTERVAL_S,
        batch_size: int = _DEFAULT_BATCH_SIZE,
        dispatch_concurrency: int = _DEFAULT_DISPATCH_CONCURRENCY,
        max_attempts: int = _MAX_DELIVERY_ATTEMPTS,
        reclaim_stale_seconds: float = _DEFAULT_RECLAIM_STALE_S,
        prune_interval_s: float | None = None,
        retention_age_seconds: float | None = None,
        retention_count: int | None = None,
    ) -> None:
        super().__init__(
            broker=broker,
            bus=bus,
            serializer=serializer,
            consumer_name=consumer_name,
            group=group,
            targets=targets,
            poll_interval_s=_positive_finite_float(poll_interval_s, "poll_interval_s"),
            batch_size=_positive_int(batch_size, "batch_size"),
            dispatch_concurrency=_positive_int(dispatch_concurrency, "dispatch_concurrency"),
            max_attempts=_positive_int(max_attempts, "max_attempts"),
            reclaim_stale_seconds=_positive_finite_float(
                reclaim_stale_seconds,
                "reclaim_stale_seconds",
            ),
            prune_interval_s=(
                None
                if prune_interval_s is None
                else _non_negative_finite_float(prune_interval_s, "prune_interval_s")
            ),
            retention_age_seconds=(
                None
                if retention_age_seconds is None
                else _positive_finite_float(retention_age_seconds, "retention_age_seconds")
            ),
            retention_count=(
                None
                if retention_count is None
                else _non_negative_int(retention_count, "retention_count")
            ),
            logger=logger,
            scheme=_DB_SCHEME,
            # Every empty poll here is a network round-trip and a write
            # transaction (SELECT ... FOR UPDATE SKIP LOCKED), so a fleet idling
            # at the 20ms default poll interval spends thousands of claim
            # transactions per second finding nothing. Consecutive empty polls
            # widen the wait up to the shared cap and the first non-empty poll
            # snaps it straight back, so the cost is bounded pickup latency on
            # the first message after an idle stretch.
            idle_backoff=True,
        )
        self._database = broker

    def _retry_delay_s(self, attempt: int) -> float | None:
        return self._database._retry_delay(attempt)


# ---------------------------------------------------------------------------
# Plugin registration hooks
# ---------------------------------------------------------------------------


@hookimpl
def modulith_register_brokers(registry: BrokerRegistry) -> None:
    """Register the ``database`` scheme when the app selects it.

    Connection settings resolve env > ``[tool.modulith.broker_options]``
    subtable. No-op unless ``broker == "database"``. Constructing the async
    engine here does not open a connection (SQLAlchemy engines connect
    lazily on first use), so this is safe to run unconditionally at
    bootstrap once the scheme is selected.
    """
    from ..runtime import _runtime

    cfg = _runtime.config
    if cfg is None or cfg.broker != _DB_SCHEME:
        return

    opts = cfg.broker_options or {}
    url: Any = _broker_opt(opts, "url", "URL") or _broker_opt(opts, "dsn", "DSN")
    if url:
        url = _parse_url(url)
    else:
        # Production must never invent a per-host SQLite file — cross-host
        # delivery would silently split. Dev/test get an embedded file.
        if cfg.production:
            raise ConfigurationError(
                "broker='database' in production requires an explicit URL "
                "(set [tool.modulith.broker_options].url or MODULITH_BROKER_URL). "
                "An implicit embedded SQLite file is not durable across hosts."
            )
        try:
            from sqlalchemy.engine import URL
        except ImportError as exc:
            raise ConfigurationError(_MISSING_EXTRA) from exc

        # Keep the URL object (do NOT str() it): reparsing str(URL) truncates a
        # filesystem path that contains '?'.
        db_path = resolve_state_file(
            cfg.package,
            filename=DEFAULT_BROKER_DB_FILENAME,
            state_dir=_broker_opt(opts, "state_dir", "STATE_DIR"),
            label="database broker SQLite file",
            move=(
                "move the state below a directory this user or root owns with "
                "[tool.modulith.broker_options].state_dir or MODULITH_BROKER_STATE_DIR, "
                "or give the broker a database with [tool.modulith.broker_options].url "
                "or MODULITH_BROKER_URL"
            ),
        )
        url = URL.create("sqlite+aiosqlite", database=str(db_path))
        logger.warning(
            "database broker has no url configured — defaulting to embedded "
            "SQLite at %s (override with [tool.modulith.broker_options].url "
            "or MODULITH_BROKER_URL)",
            db_path,
        )
    if cfg.topology == "processes" and _is_sqlite_memory_url(url):
        raise ConfigurationError(
            "the database broker cannot use in-memory SQLite with "
            "topology='processes'; each worker would have an isolated database. "
            "Use a file-backed SQLite URL or a server database."
        )
    completion_mode = _option_or_default(
        _broker_opt(opts, "completion_mode", "COMPLETION_MODE"),
        _DEFAULT_COMPLETION_MODE,
    )
    no_subscriber_policy = _option_or_default(
        _broker_opt(opts, "no_subscriber_policy", "NO_SUBSCRIBER_POLICY"),
        _DEFAULT_NO_SUBSCRIBER_POLICY,
    )
    orphan_replay_policy = _option_or_default(
        _broker_opt(opts, "orphan_replay_policy", "ORPHAN_REPLAY_POLICY"),
        _DEFAULT_ORPHAN_REPLAY_POLICY,
    )
    expected_consumer_groups = _parse_expected_consumer_groups(
        _broker_opt(
            opts,
            "expected_consumer_groups",
            "EXPECTED_CONSUMER_GROUPS",
        )
    )
    broker = DatabaseBroker(
        url=url,
        completion_mode=completion_mode,
        engine_options=opts,
        no_subscriber_policy=no_subscriber_policy,
        no_subscriber_wait_timeout_seconds=_option_or_default(
            _broker_opt(
                opts,
                "no_subscriber_wait_timeout_seconds",
                "NO_SUBSCRIBER_WAIT_TIMEOUT_SECONDS",
            ),
            _DEFAULT_NO_SUBSCRIBER_WAIT_TIMEOUT_S,
        ),
        no_subscriber_wait_poll_interval_ms=_option_or_default(
            _broker_opt(
                opts,
                "no_subscriber_wait_poll_interval_ms",
                "NO_SUBSCRIBER_WAIT_POLL_INTERVAL_MS",
            ),
            _DEFAULT_NO_SUBSCRIBER_WAIT_POLL_INTERVAL_S * 1000.0,
        ),
        orphan_replay_policy=orphan_replay_policy,
        orphan_retention_seconds=_option_or_default(
            _broker_opt(opts, "orphan_retention_seconds", "ORPHAN_RETENTION_SECONDS"),
            _DEFAULT_ORPHAN_RETENTION_S,
        ),
        expected_consumer_groups=expected_consumer_groups,
        max_payload_bytes=_option_or_default(
            _opt_int(
                _broker_opt(opts, "max_payload_bytes", "MAX_PAYLOAD_BYTES"), "max_payload_bytes"
            ),
            DEFAULT_MAX_PAYLOAD_BYTES,
        ),
        retry_backoff_base_seconds=_option_or_default(
            _broker_opt(opts, "retry_backoff_base_seconds", "RETRY_BACKOFF_BASE_SECONDS"),
            DEFAULT_RETRY_BACKOFF_BASE_SECONDS,
        ),
        retry_backoff_cap_seconds=_option_or_default(
            _broker_opt(opts, "retry_backoff_cap_seconds", "RETRY_BACKOFF_CAP_SECONDS"),
            DEFAULT_RETRY_BACKOFF_CAP_SECONDS,
        ),
    )
    registry.register(_DB_SCHEME, broker)
    logger.debug("registered database broker (completion_mode=%s)", completion_mode)


def _broker_opt(opts: dict[str, Any], key: str, env_suffix: str) -> Any:
    """Resolve one broker setting: ``MODULITH_BROKER_<ENV_SUFFIX>`` env var
    (highest priority — for deployment-time values like the URL/DSN) else the
    ``broker_options`` subtable value else None. A blank or whitespace-only env var
    counts as unset (templated deployments commonly render ``MODULITH_X=``)."""
    env_value = os.environ.get(f"MODULITH_BROKER_{env_suffix}")
    if env_value and env_value.strip():
        return env_value
    return opts.get(key)


def embedded_database_path(package: str | None, broker_options: dict[str, Any]) -> Path | None:
    """The embedded SQLite file a broker with these options falls back to, creating nothing.

    None when a url or dsn is configured. Mirrors the path
    ``modulith_register_brokers`` resolves (and creates) through
    ``resolve_state_file`` in _state_path.py.
    """
    if _broker_opt(broker_options, "url", "URL") or _broker_opt(broker_options, "dsn", "DSN"):
        return None
    state_dir = _broker_opt(broker_options, "state_dir", "STATE_DIR")
    directory = (
        Path(os.path.abspath(os.path.expanduser(str(state_dir))))
        if state_dir is not None
        else default_state_directory(package)
    )
    return directory / DEFAULT_BROKER_DB_FILENAME


def _option_or_default(value: Any, default: Any) -> Any:
    return default if value is None else value


def _parse_expected_consumer_groups(value: Any) -> dict[str, list[str]]:
    if value is None:
        return {}
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except json.JSONDecodeError as exc:
            raise ConfigurationError(
                "expected_consumer_groups must be a JSON object when set through "
                "MODULITH_BROKER_EXPECTED_CONSUMER_GROUPS"
            ) from exc
    return _validate_expected_consumer_groups(value)


def _option_label(key: str) -> str:
    """``key`` with the environment variable that overrides it, for an error message."""
    return f"{key} (MODULITH_BROKER_{key.upper()})"


def _opt_int(value: Any, key: str) -> int | None:
    """Coerce the broker option ``key``'s value (typed ``Any`` from TOML/env) to an
    int, or None when absent. A bad value (e.g. a typo'd env var) raises
    ``ConfigurationError`` naming the option, rather than a bare ``ValueError``
    (note ``'10.0'`` is rejected — use a bare integer)."""
    if value is None:
        return None
    if type(value) is int:
        return value
    if type(value) is not str:
        raise ConfigurationError(f"{_option_label(key)} must be an integer, got {value!r}")
    try:
        return int(value)
    except ValueError as exc:
        raise ConfigurationError(f"{_option_label(key)} must be an integer, got {value!r}") from exc


def _opt_bool(value: Any, key: str) -> bool | None:
    """The broker option ``key``'s value as a bool, or None when absent: a
    boolean, or a string spelled as a boolean environment variable is
    (``true``/``false``, ``1``/``0``, ``yes``/``no``, any case)."""
    if value is None or type(value) is bool:
        return value
    if type(value) is str and value.strip().lower() in _ENV_TRUE + _ENV_FALSE:
        return value.strip().lower() in _ENV_TRUE
    raise ConfigurationError(f"{_option_label(key)} must be true or false, got {value!r}")


def _consumer_option(
    opts: dict[str, Any], key: str, check: Callable[[Any, str], Any], *, integer: bool = False
) -> Any:
    """The consumer option ``key`` after ``check`` accepted it in the unit the user
    wrote, or None when unset. ``check`` runs before any unit conversion, so a
    rejection names the option and the user's number, not a derived argument."""
    value = _broker_opt(opts, key, key.upper())
    if value is None:
        return None
    if integer:
        value = _opt_int(value, key)
    return check(value, _option_label(key))


def _make_db_consumer(spec: ConsumerSpec) -> Consumer:
    """Build a database consumer for one worker module from ``spec``.

    Wraps ``DatabaseConsumer`` around the ``DatabaseBroker`` already
    registered on the producer side (pulled from ``spec.broker_registry`` by
    scheme), whose consumer-side methods the loop drives. One engine serves
    both halves — no second engine is opened here.

    Consumer-loop cadence (``poll_interval_ms`` / ``batch_size`` /
    ``dispatch_concurrency``) and prune
    retention are read from ``[tool.modulith.broker_options]`` (env-overridable
    via ``MODULITH_BROKER_*``) so they are configurable per deployment.
    """
    from ..runtime import _runtime

    broker = cast(DatabaseBroker, spec.broker_registry.get(spec.scheme))
    cfg = _runtime.config
    opts = (cfg.broker_options if cfg is not None else None) or {}
    poll_interval_ms = _consumer_option(opts, "poll_interval_ms", _positive_finite_float)
    batch_size = _consumer_option(opts, "batch_size", _positive_int, integer=True)
    dispatch_concurrency = _consumer_option(
        opts, "dispatch_concurrency", _positive_int, integer=True
    )
    reclaim_stale_seconds = _consumer_option(opts, "reclaim_stale_seconds", _positive_finite_float)
    max_delivery_attempts = _consumer_option(
        opts, "max_delivery_attempts", _positive_int, integer=True
    )
    retention_age_seconds = _consumer_option(opts, "retention_age_seconds", _positive_finite_float)
    prune_interval_seconds = _consumer_option(
        opts, "prune_interval_seconds", _non_negative_finite_float
    )
    retention_count = _consumer_option(opts, "retention_count", _non_negative_int, integer=True)
    return DatabaseConsumer(
        broker=broker,
        bus=spec.bus,
        serializer=spec.serializer,
        consumer_name=spec.consumer_name,
        group=spec.group,
        targets=list(spec.targets),
        poll_interval_s=(
            poll_interval_ms / 1000.0 if poll_interval_ms is not None else _DEFAULT_POLL_INTERVAL_S
        ),
        batch_size=batch_size if batch_size is not None else _DEFAULT_BATCH_SIZE,
        dispatch_concurrency=(
            dispatch_concurrency
            if dispatch_concurrency is not None
            else _DEFAULT_DISPATCH_CONCURRENCY
        ),
        reclaim_stale_seconds=(
            reclaim_stale_seconds if reclaim_stale_seconds is not None else _DEFAULT_RECLAIM_STALE_S
        ),
        max_attempts=(
            max_delivery_attempts if max_delivery_attempts is not None else _MAX_DELIVERY_ATTEMPTS
        ),
        prune_interval_s=prune_interval_seconds,
        retention_age_seconds=(
            retention_age_seconds if retention_age_seconds is not None else _DEFAULT_RETENTION_AGE_S
        ),
        retention_count=retention_count,
    )


@hookimpl
def modulith_register_consumers(registry: ConsumerRegistry) -> None:
    """Register the ``database`` consumer factory when the app selects it.

    The consumer-side mirror of ``modulith_register_brokers``: no-op unless
    ``broker == "database"``. The factory reuses the broker object that hook
    registered (fetched from the broker registry at build time), so no
    second engine is created.
    """
    from ..runtime import _runtime

    cfg = _runtime.config
    if cfg is None or cfg.broker != _DB_SCHEME:
        return
    registry.register(_DB_SCHEME, _make_db_consumer)


__all__ = [
    "DatabaseBroker",
    "DatabaseConsumer",
    "NoSubscribersError",
    "broker_schema",
    "modulith_register_brokers",
    "modulith_register_consumers",
]
