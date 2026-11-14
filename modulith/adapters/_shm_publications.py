"""Publication, subscription, and retained-replay SQLite operations."""

from __future__ import annotations

import itertools
import json
import logging
import sqlite3
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any
from uuid import uuid4

from ..config import ConfigurationError
from ._shm_schema import immediate_transaction
from ._shm_types import PublishResult, ShmStoreFullError

logger = logging.getLogger("modulith.adapters.shm")

_PUBLISH_PRUNE_LIMIT = 100

# A publish runs the expired-publication prune only once per this many calls;
# the caller (SqliteQueueStore) tracks the cadence and passes prune_due.
PRUNE_EVERY_N_PUBLISHES = 100

# One prune call examines at most this many expired publications, whether or
# not a delivery still holds them (see prune_expired_empty_publications).
PRUNE_EXAMINE_ROWS = 1000

# Publishes stop this many pages below the page count max_store_bytes allows,
# so a consumer pass usually commits inside the limit. A consumer write that
# still hits the limit is retried past it (see SqliteQueueStore._consumer_write),
# so consumers always finish the backlog they can see; the reserve keeps the
# database file within max_store_bytes in the common case. Stores under 256
# pages reserve an eighth of their pages.
CONSUMER_RESERVE_PAGES = 32

# A subscribe replay stops this many pages below the publish budget, so a
# publish that fit before the replay (a small publication touches the
# shm_publication table and its three indexes) still fits after it.
REPLAY_PUBLISH_HEADROOM_PAGES = 8

# A subscribe replays at most this many publications per write transaction, so
# a sibling connection's write waits for one batch (about 0.2 s) and never for
# the whole retained backlog, which a 5 s busy timeout cannot outlast.
REPLAY_BATCH_ROWS = 5000

# SQLite has no lock queue: a connection waiting on a busy write lock polls at
# intervals that grow to 100 ms, and a replay that began its next batch at once
# would take the lock back before any poll saw it free. Pausing a little longer
# than the longest poll interval after each batch lets a waiting sibling in.
REPLAY_BATCH_PAUSE_SECONDS = 0.11


# (deliveries replayed, [(target, replayed, skipped) for each replay cut short])
_CutReplay = tuple[str, int, int, float]
_Subscribed = tuple[int, list[_CutReplay]]


class _PublishReserveReached(Exception):
    """The publish would eat into the pages reserved for consumer writes."""


def spill(
    conn: sqlite3.Connection,
    messages: list[dict[str, Any]],
    retention_seconds: float,
    max_payload_bytes: int,
) -> None:
    """Persist legacy per-group rows using SQLite-allocated sequences."""
    if not messages:
        return
    prepared = [(message, bytes(message["payload"])) for message in messages]
    for _message, payload in prepared:
        _ensure_payload_size(payload, max_payload_bytes)

    with immediate_transaction(conn):
        for message, payload in prepared:
            now = float(message.get("created_at", time.time()))
            publication, _ = _insert_publication(
                conn,
                str(message.get("id") or uuid4()),
                str(message["target"]),
                payload,
                message.get("headers"),
                str(message.get("event_type") or message["target"]),
                now,
                now + retention_seconds,
            )
            _insert_delivery(
                conn,
                publication.publication_id,
                str(message["consumer_group"]),
                now,
            )


def publish(
    conn: sqlite3.Connection,
    target: str,
    payload: bytes,
    headers: dict[str, str] | None,
    publication_id: str | None,
    retention_seconds: float,
    max_payload_bytes: int,
    max_store_bytes: int,
    prune_due: bool = True,
) -> PublishResult:
    """Atomically persist one replayable publication and current deliveries.

    A due prune commits in its own transaction first, so the pages it frees stay
    freed when the publish itself is then refused for lack of room.
    """
    # SQLite would store a str as TEXT, which every claim of its batch then fails on.
    if not isinstance(payload, (bytes, bytearray, memoryview)):
        raise TypeError(f"SHM payload must be bytes, got {type(payload).__name__}")
    _ensure_payload_size(payload, max_payload_bytes)
    try:
        if prune_due:
            with immediate_transaction(conn):
                prune_expired_empty_publications(conn, time.time(), _PUBLISH_PRUNE_LIMIT)
        with immediate_transaction(conn):
            now = time.time()
            publication, inserted = _insert_publication(
                conn,
                publication_id or str(uuid4()),
                target,
                payload,
                headers,
                (headers or {}).get("event_type", target),
                now,
                now + retention_seconds,
            )
            if not inserted:
                return publication
            # Fetched in full: a cursor left mid-result when an insert below fails
            # keeps this connection's read snapshot for as long as the error lives,
            # and every later BEGIN IMMEDIATE then fails once another process commits.
            groups = conn.execute(
                """
                SELECT consumer_group FROM shm_subscription
                WHERE target=? ORDER BY consumer_group
                """,
                (target,),
            ).fetchall()
            for row in groups:
                _insert_delivery(
                    conn,
                    publication.publication_id,
                    str(row["consumer_group"]),
                    now,
                )
            _ensure_consumer_reserve(conn, max_store_bytes)
    except (sqlite3.Error, _PublishReserveReached) as error:
        if isinstance(error, _PublishReserveReached) or _is_store_full(error):
            raise ShmStoreFullError(
                "SHM SQLite store is full while publishing. A publication stays in "
                "the store while any subscribed group has not consumed it (an "
                "undelivered backlog, including a retired group that never consumes "
                "again), for orphan_retention_seconds (currently "
                f"{retention_seconds:g}) after it is written even once every group "
                'has acked it, and, under completion_mode="mark" or once '
                "dead-lettered, until retention_age_seconds after completion. The "
                "store sustains about max_store_bytes / (bytes per publication x the "
                "longest of those retentions) publications per second. Let stopped "
                "consumers drain the backlog, remove a retired group with modulith "
                "broker drop-group (the retired-group warning appears at the next "
                "modulith run --topology processes start), which names a group only "
                "24 hours after its last consumer activity (pass --force to drop one "
                "sooner; groups are named modulith-<module>), or "
                f"raise max_store_bytes (currently {max_store_bytes}) and restart every "
                "process, since each opened store keeps the limit it opened with; if "
                "the disk itself is full, free disk space."
            ) from error
        raise
    return publication


def _ensure_payload_size(payload: bytes, max_payload_bytes: int) -> None:
    payload_size = len(payload)
    if payload_size > max_payload_bytes:
        raise ConfigurationError(
            f"SHM payload is {payload_size} bytes, exceeding "
            f"max_payload_bytes={max_payload_bytes}. Reduce the payload or increase the limit."
        )


def _ensure_consumer_reserve(conn: sqlite3.Connection, max_store_bytes: int) -> None:
    if _over_publish_budget(conn, max_store_bytes):
        raise _PublishReserveReached


def _over_publish_budget(conn: sqlite3.Connection, max_store_bytes: int) -> bool:
    return _used_pages(conn) > _publish_budget_pages(conn, max_store_bytes)


def _publish_budget_pages(conn: sqlite3.Connection, max_store_bytes: int) -> int:
    # Consumer writes can raise the connection's max_page_count past the
    # configured limit, so the publish budget comes from the setting itself.
    page_size = int(conn.execute("PRAGMA page_size").fetchone()[0])
    max_pages = max(1, max_store_bytes // page_size)
    return max_pages - min(CONSUMER_RESERVE_PAGES, max_pages // 8)


def _used_pages(conn: sqlite3.Connection) -> int:
    return int(conn.execute("PRAGMA page_count").fetchone()[0]) - int(
        conn.execute("PRAGMA freelist_count").fetchone()[0]
    )


def _is_store_full(error: sqlite3.Error) -> bool:
    error_code = getattr(error, "sqlite_errorcode", None)
    if isinstance(error_code, int) and error_code & 0xFF == sqlite3.SQLITE_FULL:
        return True
    message = str(error).lower()
    return "database or disk is full" in message or "disk is full" in message


def subscribe(
    conn: sqlite3.Connection,
    targets: list[str],
    group: str,
    max_store_bytes: int,
    consumer_write: Callable[[Callable[[], _Subscribed]], _Subscribed],
    completion_mode: str = "delete",
) -> int:
    """Reconcile one group's subscriptions and replay newly added targets.

    The subscription is always recorded: it runs as a consumer write, so a
    store too full even for that grows past max_store_bytes rather than keeping
    the group's consumer from starting. The replay adds only the retained
    publications the group lacks and stops before it would take the store past
    its publish budget, so a small publish that fit before the replay still
    fits right after it. Under completion_mode="mark" it uses at most half the
    room left, which covers the in-place growth of its own rows when one group
    claims and acks them and its listeners succeed. Draining can still take the
    store past the budget, as any consumer write can: failed and dead-lettered
    rows keep their error text, and under completion_mode="mark" every claimed
    and acked row grows, including rows other groups replayed. Publishes are
    then refused until prune frees pages or max_store_bytes is raised.
    """
    try:
        inserted, cut_short = consumer_write(
            lambda: _subscribe(conn, targets, group, max_store_bytes, completion_mode)
        )
    except sqlite3.Error as error:
        if _is_store_full(error):
            raise ConfigurationError(
                f"SHM SQLite store could not record the subscription of group {group!r} "
                "or replay retained publications to it, so the consumer does not "
                "start: the disk is full, or SQLite would not raise max_page_count "
                "past max_store_bytes (see the error's note). To recover, free disk space if "
                "the disk is full; if SQLite is the cause, lower max_store_bytes to what "
                "this SQLite build can hold, or remove a retired group with modulith "
                "broker drop-group (groups are named modulith-<module>); then restart "
                "every process."
            ) from error
        raise
    for target, replayed, skipped, earliest_expiry in cut_short:
        minutes_left = max(1, int((earliest_expiry - time.time()) // 60))
        logger.warning(
            "SHM store reached the replay's page limit (8 pages below its publish "
            "budget, or halfway from the used pages to there under "
            'completion_mode="mark") while replaying target %r to group '
            "%r: replayed %d and skipped %d of the retained publications the group "
            "lacked (the oldest were replayed first). The target now counts as "
            "subscribed, so the skipped publications reach this group only through "
            "another replay; its consumer receives every publication written from now "
            "on. To replay them without losing work, first let the group's workers "
            "drain its backlog on that target: modulith broker drop-group deletes every "
            "pending and claimed delivery the group holds on the target, the replayed "
            "ones included, and a replay restores only publications still within "
            "orphan_retention_seconds of being written. Once that backlog is empty, "
            "stop the group's workers, run modulith broker drop-group %s --target %s, "
            "raise max_store_bytes (currently %d), and restart every process within "
            "that time: the earliest skipped publication expires in about %d "
            "minutes, orphan_retention_seconds after it was written.",
            target,
            group,
            replayed,
            skipped,
            group,
            target,
            max_store_bytes,
            minutes_left,
        )
    return inserted


def _subscribe(
    conn: sqlite3.Connection,
    targets: list[str],
    group: str,
    max_store_bytes: int,
    completion_mode: str,
) -> _Subscribed:
    inserted = 0
    cut_short: list[_CutReplay] = []
    publish_limit = _publish_budget_pages(conn, max_store_bytes) - REPLAY_PUBLISH_HEADROOM_PAGES
    requested_targets = set(targets)
    with immediate_transaction(conn):
        now = time.time()
        current_targets = {
            str(row["target"])
            for row in conn.execute(
                """
                SELECT target FROM shm_subscription
                WHERE consumer_group=?
                """,
                (group,),
            )
        }
        conn.executemany(
            """
            DELETE FROM shm_subscription
            WHERE target=? AND consumer_group=?
            """,
            ((target, group) for target in sorted(current_targets - requested_targets)),
        )
    replayed_pages = 0
    for target in sorted(requested_targets - current_targets):
        used = _used_pages(conn)
        page_limit = publish_limit
        if completion_mode == "mark":
            # Claiming and mark-acking a replayed row rewrites it wider in place,
            # splitting the pages the replay packed full: draining a cut replay
            # grows the store by about half the pages the replay added. Charging
            # the replay as much again as it adds covers that growth for one
            # group whose listeners succeed; error text, dead letters and other
            # groups' undrained replays are not reserved for. The room is
            # measured per target, without the pages earlier targets replayed,
            # because the expiry below frees pages.
            base = used - replayed_pages
            if base < publish_limit:
                page_limit = base + (publish_limit - base) // 2
        replayed, skipped, earliest_expiry = _replay(conn, target, group, now, page_limit)
        replayed_pages += _used_pages(conn) - used
        inserted += replayed
        if skipped and earliest_expiry is not None:
            cut_short.append((target, replayed, skipped, earliest_expiry))
        # Expiry never removes pending or claimed work because only
        # publications without delivery rows qualify.
        with immediate_transaction(conn):
            conn.execute(
                """
                DELETE FROM shm_publication
                WHERE target=? AND retained_until<=?
                  AND NOT EXISTS (
                    SELECT 1 FROM shm_delivery
                    WHERE publication_id=shm_publication.id
                  )
                """,
                (target, now),
            )
    return inserted, cut_short


# The unary plus keeps SQLite on the rowid range p.sequence>? in sequence order.
# idx_shm_publication_retained would instead gather every retained publication
# of the target and sort them again for each batch.
_MISSING_PUBLICATIONS = """
    FROM shm_publication AS p
    WHERE +p.target=? AND +p.retained_until>? AND p.sequence>?
      AND NOT EXISTS (
        SELECT 1 FROM shm_delivery AS d
        WHERE d.publication_id=p.id AND d.consumer_group=?
      )
      AND NOT EXISTS (
        SELECT 1 FROM shm_completion_tombstone AS t
        WHERE t.publication_id=p.id AND t.consumer_group=?
      )
"""


def _replay(
    conn: sqlite3.Connection, target: str, group: str, now: float, page_limit: int
) -> tuple[int, int, float | None]:
    """Replay the retained publications the group lacks, oldest first, within page_limit.

    A publication the group holds a delivery or completion tombstone for is not
    missing, so it neither counts as skipped nor takes pages. Oldest first keeps
    each group's deliveries in publication-sequence order, which the claim
    queries in _shm_claims rely on. Each batch of REPLAY_BATCH_ROWS commits in its
    own write transaction, so a sibling connection waits for one batch at most.
    The group's subscription row is inserted in the last batch only: until then a
    publish writes no delivery for the group, and a later batch replays that
    publication in sequence order instead. Returns (replayed, skipped, the
    earliest retained_until among the skipped, None when none was skipped).
    """
    replayed = 0
    after = 0
    while True:
        with immediate_transaction(conn):
            batch = conn.execute(
                f"SELECT p.sequence, p.id {_MISSING_PUBLICATIONS} ORDER BY p.sequence LIMIT ?",
                (target, now, after, group, group, REPLAY_BATCH_ROWS),
            ).fetchall()
            skipped, earliest = 0, None
            for row in batch:
                conn.execute("SAVEPOINT shm_replay")
                _insert_delivery(conn, str(row["id"]), group, now)
                if _used_pages(conn) > page_limit:
                    conn.execute("ROLLBACK TO shm_replay")
                    conn.execute("RELEASE shm_replay")
                    skipped, earliest = conn.execute(
                        f"SELECT COUNT(*), MIN(p.retained_until) {_MISSING_PUBLICATIONS}",
                        (target, now, after, group, group),
                    ).fetchone()
                    break
                conn.execute("RELEASE shm_replay")
                replayed += 1
                after = int(row["sequence"])
            if skipped or len(batch) < REPLAY_BATCH_ROWS:
                conn.execute(
                    """
                    INSERT OR IGNORE INTO shm_subscription
                        (target, consumer_group) VALUES (?, ?)
                    """,
                    (target, group),
                )
                return replayed, skipped, earliest
        time.sleep(REPLAY_BATCH_PAUSE_SECONDS)


def group_backlog(
    conn: sqlite3.Connection,
    targets: list[str] | None = None,
) -> dict[str, int]:
    """Map every group to its pending and claimed delivery count.

    A group counts when it is subscribed or still holds pending or claimed
    deliveries, so deliveries left behind by an unsubscribed group show up.
    ``targets``, when given, counts only deliveries of those targets' publications
    (what ``drop_group`` with the same ``targets`` deletes) and lists only groups
    subscribed to or holding deliveries on them.
    """
    if targets is None:
        subscription_filter = ""
        delivery_filter = ""
        names: tuple[str, ...] = ()
    else:
        names = tuple(targets)
        marks = ",".join("?" * len(names))
        subscription_filter = f" WHERE target IN ({marks})"
        delivery_filter = (
            f" AND publication_id IN (SELECT id FROM shm_publication WHERE target IN ({marks}))"
        )
    rows = conn.execute(
        f"""
        SELECT s.consumer_group, (
            SELECT COUNT(*) FROM shm_delivery
            WHERE consumer_group=s.consumer_group
              AND status IN ('pending', 'claimed'){delivery_filter}
        ) AS backlog
        FROM (
            SELECT consumer_group FROM shm_subscription{subscription_filter}
            UNION
            SELECT consumer_group FROM shm_delivery
            WHERE status IN ('pending', 'claimed'){delivery_filter}
        ) AS s
        ORDER BY s.consumer_group
        """,
        (*names, *names, *names),
    )
    return {str(row["consumer_group"]): int(row["backlog"]) for row in rows}


def stale_targets(
    conn: sqlite3.Connection,
    group: str,
    targets: list[str],
) -> dict[str, int]:
    """Map each target ``group`` holds but ``targets`` omits to its backlog.

    A held target is one the group subscribes to or has pending or claimed
    deliveries for; the count is those undelivered deliveries.
    """
    consumed = set(targets)
    stale = {
        str(row["target"]): 0
        for row in conn.execute(
            "SELECT target FROM shm_subscription WHERE consumer_group=?",
            (group,),
        )
        if row["target"] not in consumed
    }
    rows = conn.execute(
        """
        SELECT p.target AS target, COUNT(*) AS backlog
        FROM shm_delivery AS d JOIN shm_publication AS p ON p.id=d.publication_id
        WHERE d.consumer_group=? AND d.status IN ('pending', 'claimed')
        GROUP BY p.target
        """,
        (group,),
    )
    for row in rows:
        if row["target"] not in consumed:
            stale[str(row["target"])] = int(row["backlog"])
    return dict(sorted(stale.items()))


def drop_group(
    conn: sqlite3.Connection,
    group: str,
    targets: list[str] | None = None,
) -> tuple[int, int]:
    """Delete one group's subscriptions and undelivered work.

    ``targets``, when given, limits the removal to those targets.
    Returns ``(subscriptions, deliveries)`` removed. Terminal rows stay for
    ``prune``; once the undelivered rows are gone, prune can reclaim the
    publications they pinned.
    """
    if targets is None:
        subscription_filter = delivery_filter = ""
        names: tuple[str, ...] = ()
    else:
        names = tuple(targets)
        marks = ",".join("?" * len(names))
        subscription_filter = f" AND target IN ({marks})"
        delivery_filter = (
            f" AND publication_id IN (SELECT id FROM shm_publication WHERE target IN ({marks}))"
        )
    with immediate_transaction(conn):
        subscriptions = conn.execute(
            f"DELETE FROM shm_subscription WHERE consumer_group=?{subscription_filter}",
            (group, *names),
        ).rowcount
        deliveries = conn.execute(
            f"""
            DELETE FROM shm_delivery
            WHERE consumer_group=? AND status IN ('pending', 'claimed'){delivery_filter}
            """,
            (group, *names),
        ).rowcount
    return subscriptions, deliveries


def get_subscriptions(
    conn: sqlite3.Connection,
) -> dict[str, list[str]]:
    result: dict[str, list[str]] = {}
    rows = conn.execute(
        """
        SELECT target, consumer_group FROM shm_subscription
        ORDER BY target, consumer_group
        """
    )
    for row in rows:
        result.setdefault(str(row["target"]), []).append(str(row["consumer_group"]))
    return result


def _insert_publication(
    conn: sqlite3.Connection,
    publication_id: str,
    target: str,
    payload: bytes,
    headers: dict[str, str] | None,
    event_type: str,
    created_at: float,
    retained_until: float,
) -> tuple[PublishResult, bool]:
    encoded_headers = json.dumps(headers) if headers is not None else None
    cursor = conn.execute(
        """
        INSERT OR IGNORE INTO shm_publication (
            id, target, event_type, payload, headers,
            created_at, retained_until
        ) VALUES (?, ?, ?, ?, ?, ?, ?)
        """,
        (
            publication_id,
            target,
            event_type,
            payload,
            encoded_headers,
            created_at,
            retained_until,
        ),
    )
    if cursor.rowcount:
        if cursor.lastrowid is None:
            raise RuntimeError("publication insert did not allocate a sequence")
        sequence = int(cursor.lastrowid)
    else:
        row = conn.execute(
            """
            SELECT sequence, target, event_type, payload, headers
            FROM shm_publication WHERE id=?
            """,
            (publication_id,),
        ).fetchone()
        if row is None:
            raise RuntimeError("publication insert did not produce a row")
        stored_headers = json.loads(str(row["headers"])) if row["headers"] is not None else None
        # Reusing an ID is idempotent only when every immutable field matches.
        if (
            str(row["target"]),
            str(row["event_type"]),
            bytes(row["payload"]),
            stored_headers,
        ) != (target, event_type, payload, headers):
            raise ValueError(
                f"publication id {publication_id!r} already exists with "
                "conflicting immutable fields"
            )
        sequence = int(row["sequence"])
    return PublishResult(publication_id, sequence), bool(cursor.rowcount)


def _insert_delivery(
    conn: sqlite3.Connection,
    publication_id: str,
    group: str,
    created_at: float,
) -> int:
    cursor = conn.execute(
        """
        INSERT OR IGNORE INTO shm_delivery (
            publication_id, consumer_group, status, attempts,
            available_at, claim_generation, created_at
        )
        SELECT ?, ?, 'pending', 0, ?, 0, ?
        WHERE NOT EXISTS (
            SELECT 1 FROM shm_completion_tombstone
            WHERE publication_id=? AND consumer_group=?
        )
        """,
        (
            publication_id,
            group,
            created_at,
            created_at,
            publication_id,
            group,
        ),
    )
    return cursor.rowcount


@dataclass
class _PruneCursor:
    """Where the next prune call resumes in expiry order; None starts over."""

    after: tuple[float, int] | None = None


# One cursor per database file, so the publish-side and consumer-side prunes of
# every connection to it continue each other's walk. The position is only a
# hint about where to look next; a racing update at worst repeats or skips a
# window until the walk wraps.
_PRUNE_CURSORS: dict[str, _PruneCursor] = {}


_BEFORE_ALL = (float("-inf"), 0)
_AFTER_ALL = (float("inf"), 0)

# The row-value bounds are one range on idx_shm_publication_expiry, so a
# caller that stops reading early pays only for the rows it read.
_EXPIRED_BETWEEN_SQL = """
    SELECT p.sequence, p.retained_until,
           NOT EXISTS (
             SELECT 1 FROM shm_delivery AS d WHERE d.publication_id=p.id
           ) AS prunable
    FROM shm_publication AS p
    WHERE p.retained_until<=?
      AND (p.retained_until, p.sequence) > (?, ?)
      AND (p.retained_until, p.sequence) <= (?, ?)
    ORDER BY p.retained_until, p.sequence
    """


def _expired_between(
    conn: sqlite3.Connection,
    now: float,
    after: tuple[float, int],
    through: tuple[float, int],
) -> sqlite3.Cursor:
    """Expired publications in (after, through] in expiry order, lazily."""
    return conn.execute(_EXPIRED_BETWEEN_SQL, (now, *after, *through))


def prune_expired_empty_publications(
    conn: sqlite3.Connection,
    now: float,
    limit: int,
) -> int:
    """Delete up to ``limit`` expired publications no delivery holds; return how many.

    One call examines at most PRUNE_EXAMINE_ROWS expired publications, in expiry
    order from where the previous call on this database stopped and wrapping around
    to the oldest once, so expired publications that a pending delivery still
    holds cannot make one call walk them all. Repeated calls cover every
    expired publication. The caller owns the transaction.
    """
    database_file = str(conn.execute("PRAGMA database_list").fetchone()[2])
    cursor = _PRUNE_CURSORS.setdefault(database_file, _PruneCursor())
    resume = cursor.after
    walks = [_expired_between(conn, now, resume or _BEFORE_ALL, _AFTER_ALL)]
    if resume:
        walks.append(_expired_between(conn, now, _BEFORE_ALL, resume))
    prunable: list[int] = []
    cursor.after = None
    for examined, row in enumerate(itertools.chain(*walks), 1):
        if row["prunable"]:
            prunable.append(row["sequence"])
        if examined >= PRUNE_EXAMINE_ROWS or len(prunable) >= limit:
            cursor.after = (row["retained_until"], row["sequence"])
            break
    # A walk left mid-result would pin the read snapshot if the DELETE failed (see publish).
    for walk in walks:
        walk.close()
    # One bound value per statement: SQLite caps the variables one statement binds.
    conn.executemany(
        "DELETE FROM shm_publication WHERE sequence=?", ((sequence,) for sequence in prunable)
    )
    return len(prunable)
