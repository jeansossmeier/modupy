"""Regression tests for database broker and polling consumer defects."""

from __future__ import annotations

import asyncio
import contextlib
import gc
import logging
import re
import sqlite3
import threading
import traceback
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy import event as sa_event
from sqlalchemy import select, update

import modulith.adapters.db_broker as db_broker_module
from modulith import ConfigurationError, event
from modulith.adapters._consumer_protocol import RECLAIMED_MID_DISPATCH
from modulith.adapters.db_broker import (
    DatabaseBroker,
    DatabaseConsumer,
    NoSubscribersError,
    broker_schema,
)
from modulith.event_bus import InMemoryEventBus
from modulith.serializers import JsonEventSerializer


async def test_in_memory_broker_keeps_every_acknowledged_publish_beside_claims() -> None:
    broker = DatabaseBroker("sqlite+aiosqlite://")
    await broker.subscribe(["orders.placed"], "modulith-billing")
    acknowledged: set[str] = set()
    received: set[str] = set()
    claim_errors: list[Exception] = []
    publishing = True

    async def publisher(n: int) -> None:
        for i in range(50):
            body = f"{n}-{i}"
            await broker.publish("orders.placed", body.encode(), {"event_type": "x.Y"})
            acknowledged.add(body)
            await asyncio.sleep(0)

    async def consumer() -> None:
        while publishing:
            try:
                rows = await broker.claim_batch(
                    "modulith-billing",
                    batch_size=20,
                    consumer_name="c1",
                    targets=["orders.placed"],
                    reclaim_stale_seconds=60,
                )
            except Exception as exc:
                claim_errors.append(exc)
                rows = []
            for row in rows:
                received.add(bytes(row["payload"]).decode())
                await broker.ack(row["id"], consumer_name="c1")
            await asyncio.sleep(0)

    consume = asyncio.create_task(consumer())
    try:
        await asyncio.gather(*(publisher(n) for n in range(4)))
    finally:
        publishing = False
        await consume
    _, _, message = broker_schema()
    async with broker.engine.connect() as conn:
        left = {bytes(p).decode() for (p,) in await conn.execute(select(message.c.payload))}
    await broker.close()

    assert len(acknowledged) == 200
    assert acknowledged - received - left == set()
    assert claim_errors == []


async def test_cancelled_calls_never_drop_the_in_memory_database() -> None:
    """A call cancelled mid-statement makes SQLAlchemy invalidate the pool's one
    connection; the rows and subscription committed before it survive the
    reconnect."""
    broker = DatabaseBroker("sqlite+aiosqlite://")
    invalidations = 0

    def count_invalidation(*_args: Any) -> None:
        nonlocal invalidations
        invalidations += 1

    sa_event.listen(broker.engine.sync_engine, "invalidate", count_invalidation)
    await broker.subscribe(["orders.placed"], "modulith-billing")
    for _ in range(3):
        await broker.publish("orders.placed", b"x", {"event_type": "x.Y"})
    published = 3
    try:
        for step in range(40):
            publish = asyncio.ensure_future(
                broker.publish("orders.placed", b"y", {"event_type": "x.Y"})
            )
            await asyncio.sleep(step * 0.0001)
            publish.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await publish
            # A cancel that lands during COMMIT cannot undo it, so a cancelled
            # publish may still be stored.
            rows = len(await _rows(broker))
            assert rows in (published, published + 1)
            published = rows

            claim = asyncio.ensure_future(
                broker.claim_batch(
                    "modulith-billing",
                    batch_size=5,
                    consumer_name="c1",
                    reclaim_stale_seconds=60,
                )
            )
            await asyncio.sleep(step * 0.0001)
            claim.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await claim
            assert len(await _rows(broker)) == published
    finally:
        await broker.close()

    assert invalidations > 0


@pytest.mark.parametrize(
    "url",
    [
        "sqlite+aiosqlite://",
        "sqlite+aiosqlite:///:memory:",
        "sqlite+aiosqlite:///:memory:?cache=shared",
        "sqlite+aiosqlite:///:memory:?uri=true",
        "sqlite+aiosqlite:///file::memory:?uri=true",
        "sqlite+aiosqlite:///file:{name}?mode=memory&uri=1",
        "sqlite+aiosqlite:///file:{name}?mode=memory&cache=shared&uri=yes",
    ],
)
async def test_every_in_memory_url_keeps_its_database_when_the_connection_is_replaced(
    url: str,
) -> None:
    broker = DatabaseBroker(url.format(name=f"modulith-test-{uuid4().hex}"))
    await broker.subscribe(["orders.placed"], "modulith-billing")
    for _ in range(3):
        await broker.publish("orders.placed", b"x", {"event_type": "x.Y"})
    try:
        async with broker.engine.connect() as conn:
            await conn.invalidate()
        rows = await _rows(broker)
    finally:
        await broker.close()

    assert len(rows) == 3


@pytest.mark.parametrize(
    "url",
    [
        "sqlite+aiosqlite:///:memory:?cache=shared&uri=true",
        "sqlite+aiosqlite:///?cache=shared&uri=true",
        "sqlite+aiosqlite://?cache=shared&uri=true",
        "sqlite+aiosqlite:///events?mode=memory&cache=shared&uri=true",
        "sqlite+aiosqlite:///./events?mode=memory&cache=shared&uri=true",
        "sqlite+aiosqlite:///FILE:events?mode=memory&cache=shared&uri=true",
    ],
)
def test_a_shared_cache_uri_whose_path_is_not_a_file_uri_is_refused_before_sqlite_writes_a_file(
    url: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)

    with pytest.raises(ConfigurationError, match=r"file:<name>\?mode=memory&cache=shared&uri=true"):
        DatabaseBroker(url)

    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize("on_file", [False, True], ids=["memory", "file"])
async def test_a_claim_cancelled_mid_select_releases_its_lock_at_once(
    tmp_path: Path, on_file: bool
) -> None:
    """The cancelled claim's statement must not hold its transaction, and so the
    write lock, until the garbage collector frees it."""
    url = f"sqlite+aiosqlite:///{tmp_path / 'b.db'}" if on_file else "sqlite+aiosqlite://"
    broker = DatabaseBroker(url)
    await broker.subscribe(["orders.placed"], "modulith-billing")
    for _ in range(3):
        await broker.publish("orders.placed", b"x", {"event_type": "x.Y"})
    loop = asyncio.get_running_loop()
    claim: asyncio.Future[Any] | None = None
    cancelled = threading.Event()

    def cancel_claim() -> None:
        assert claim is not None
        claim.cancel()
        cancelled.set()

    def cancel_mid_select(sql: str) -> None:
        # SQLite calls this on aiosqlite's thread as each statement starts.
        if claim is not None and "ORDER BY broker_message.available_at" in sql:
            loop.call_soon_threadsafe(cancel_claim)
            cancelled.wait(5)

    async with broker.engine.connect() as conn:
        raw = await conn.get_raw_connection()
        await raw.driver_connection.set_trace_callback(cancel_mid_select)
    gc.disable()
    try:
        claim = asyncio.ensure_future(
            broker.claim_batch("modulith-billing", batch_size=5, consumer_name="c1")
        )
        with contextlib.suppress(asyncio.CancelledError):
            await claim
        assert cancelled.is_set()
        await broker.publish("orders.placed", b"y", {"event_type": "x.Y"})
    finally:
        gc.enable()
        await broker.close()


async def test_a_schema_check_cancelled_mid_statement_releases_its_read_lock_at_once() -> None:
    """In a shared-cache database the cancelled read's statement must not keep
    its table lock on sqlite_master, refusing every schema write, until the
    garbage collector frees it."""
    broker = DatabaseBroker("sqlite+aiosqlite://")
    await broker.subscribe(["orders.placed"], "modulith-billing")
    loop = asyncio.get_running_loop()
    check: asyncio.Future[bool] | None = None
    cancelled = threading.Event()

    def cancel_check() -> None:
        assert check is not None
        check.cancel()
        cancelled.set()

    def cancel_mid_read(_sql: str) -> None:
        # SQLite calls this on aiosqlite's thread as each statement starts.
        if check is not None and not cancelled.is_set():
            loop.call_soon_threadsafe(cancel_check)
            cancelled.wait(5)

    async with broker.engine.connect() as conn:
        raw = await conn.get_raw_connection()
        await raw.driver_connection.set_trace_callback(cancel_mid_read)
    gc.disable()
    try:
        check = asyncio.ensure_future(broker.has_schema())
        with contextlib.suppress(asyncio.CancelledError):
            await check
        assert cancelled.is_set()
        async with broker.engine.begin() as conn:
            await conn.exec_driver_sql("CREATE TABLE schema_write (a)")
    finally:
        gc.enable()
        await broker.close()


async def test_a_claim_cancelled_at_its_commit_still_logs_the_row_it_dead_letters(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    broker = DatabaseBroker(f"sqlite+aiosqlite:///{tmp_path / 'b.db'}")
    _, _, message = broker_schema()
    await broker.subscribe(["orders.placed"], "modulith-billing")
    await broker.publish("orders.placed", b"x", {"event_type": "x.Y"})
    [row] = await broker.claim_batch("modulith-billing", batch_size=1, consumer_name="c1")
    await broker.renew_claims([row["id"]], consumer_name="c1", start_dispatch=True)
    async with broker.engine.begin() as conn:
        await conn.execute(update(message).values(attempts=2))
    claim: asyncio.Future[Any] | None = None

    def cancel_claim(*_args: Any) -> None:
        if claim is not None:
            claim.cancel()

    sa_event.listen(broker.engine.sync_engine, "commit", cancel_claim)
    try:
        with caplog.at_level(logging.ERROR, logger="modulith.adapters.db"):
            claim = asyncio.ensure_future(
                broker.claim_batch(
                    "modulith-billing",
                    batch_size=1,
                    consumer_name="c2",
                    reclaim_stale_seconds=0,
                    max_attempts=3,
                )
            )
            with contextlib.suppress(asyncio.CancelledError):
                await claim
        sa_event.remove(broker.engine.sync_engine, "commit", cancel_claim)
        rows = await _rows(broker)
    finally:
        await broker.close()

    assert claim.cancelled()
    assert rows == [("dead", 3, None)]
    assert [r.getMessage() for r in caplog.records if "dead-lettered" in r.getMessage()] == [
        f"delivery {row['id']} of x.Y on orders.placed for group modulith-billing "
        f"dead-lettered after 3 attempt(s): {RECLAIMED_MID_DISPATCH}. Fix the cause, "
        "then run `modulith broker dead-letter --retry-all`."
    ]


@pytest.mark.parametrize("on_file", [False, True], ids=["memory", "file"])
async def test_a_burst_of_writes_waits_for_the_connection_outside_the_lock_budget(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, on_file: bool
) -> None:
    """Concurrent writes take turns on SQLite's one pooled connection. Waiting
    for that turn is no lock contention, so it does not use up the budget."""
    monkeypatch.setattr(db_broker_module, "_SQLITE_BUSY_TOTAL_BUDGET_S", 0.05)
    url = f"sqlite+aiosqlite:///{tmp_path / 'b.db'}" if on_file else "sqlite+aiosqlite://"
    broker = DatabaseBroker(url)
    await broker.subscribe(["orders.placed"], "modulith-billing")
    try:
        results = await asyncio.gather(
            *(broker.publish("orders.placed", b"x", {"event_type": "x.Y"}) for _ in range(300)),
            return_exceptions=True,
        )
        rows = await _rows(broker)
    finally:
        await broker.close()

    assert [repr(r) for r in results if isinstance(r, BaseException)] == []
    assert len(rows) == 300


async def test_a_write_that_gets_no_connection_says_which_wait_ran_out(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(db_broker_module, "_SQLITE_CONNECTION_WAIT_S", 0.05)
    broker = DatabaseBroker("sqlite+aiosqlite://")
    await broker.subscribe(["orders.placed"], "modulith-billing")
    try:
        async with broker.engine.connect():
            with pytest.raises(TimeoutError, match=r"no connection from the broker's pool"):
                await broker.publish("orders.placed", b"x", {"event_type": "x.Y"})
    finally:
        await broker.close()


async def test_a_write_that_never_gets_the_lock_says_which_budget_ran_out(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(db_broker_module, "_SQLITE_BUSY_TOTAL_BUDGET_S", 0.1)
    path = tmp_path / "b.db"
    broker = DatabaseBroker(f"sqlite+aiosqlite:///{path}", engine_options={"busy_timeout_ms": 10})
    await broker.subscribe(["orders.placed"], "modulith-billing")
    lock = sqlite3.connect(path, isolation_level=None)
    lock.execute("BEGIN IMMEDIATE")
    try:
        with pytest.raises(TimeoutError, match=r"did not get its lock within .*busy_timeout_ms"):
            await broker.publish("orders.placed", b"x", {"event_type": "x.Y"})
    finally:
        lock.rollback()
        lock.close()
        await broker.close()


async def test_a_write_blocked_by_a_shared_cache_table_lock_waits_out_the_lock_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SQLite reports a shared-cache table lock at once, without the busy_timeout
    wait, so the retries must last the same wall budget as a busy file's."""
    monkeypatch.setattr(db_broker_module, "_SQLITE_BUSY_TOTAL_BUDGET_S", 1.0)
    url = f"sqlite+aiosqlite:///file:modulith-test-{uuid4().hex}?mode=memory&cache=shared&uri=true"
    holder, writer = DatabaseBroker(url), DatabaseBroker(url)
    _, subscription, _ = broker_schema()
    await holder.subscribe(["orders.placed"], "modulith-billing")
    loop = asyncio.get_running_loop()

    async def publish_while_locked(hold_s: float) -> float:
        async with holder.engine.begin() as conn:
            await conn.execute(update(subscription).values(target=subscription.c.target))
            publish = asyncio.ensure_future(
                writer.publish("orders.placed", b"x", {"event_type": "x.Y"})
            )
            started = loop.time()
            await asyncio.wait({publish}, timeout=hold_s)
        await publish
        return loop.time() - started

    try:
        await publish_while_locked(0.4)
        started = loop.time()
        with pytest.raises(TimeoutError, match=r"did not get its lock within 1s"):
            await publish_while_locked(5)
        waited = loop.time() - started
        rows = await _rows(holder)
    finally:
        await writer.close()
        await holder.close()

    assert waited >= 1.0
    assert len(rows) == 1


@pytest.mark.parametrize(
    "url",
    [
        "postgres://app:s3cret@db/app",
        "postgresql+nosuchdriver://app:s3cret@db/app",
        "postgresql+psycopg2://app:s3cret@db/app",
        "not a url app:s3cret",
    ],
    ids=["unknown-dialect", "unknown-driver", "sync-or-missing-driver", "unparsable"],
)
def test_a_broker_url_no_engine_can_be_built_for_names_its_setting_without_the_password(
    url: str,
) -> None:
    with pytest.raises(
        ConfigurationError,
        match=r"^the database broker url .+ MODULITH_BROKER_URL\) (.+ cannot be used: |is not a )",
    ) as caught:
        DatabaseBroker(url)
    assert "s3cret" not in str(caught.value)


def _every_text_raised(exc: BaseException) -> str:
    """``exc`` and every exception it chains, shown or suppressed, as text."""
    texts: list[str] = []
    seen: list[BaseException] = []
    pending: list[BaseException | None] = [exc]
    while pending:
        current = pending.pop()
        if current is None or any(current is s for s in seen):
            continue
        seen.append(current)
        texts += [str(current), repr(current), *traceback.format_exception(current, chain=False)]
        pending += [current.__cause__, current.__context__]
    return "\n".join(texts)


@pytest.mark.parametrize(
    ("url", "named"),
    [
        ("sqlite+aiosqlite:///b.db?timeout=S3CRET", "timeout"),
        # The driver's message would show the value escaped, or lowercased.
        ("sqlite+aiosqlite:///b.db?timeout=S3CRET%5Cx", "timeout"),
        ("sqlite+aiosqlite:///b.db?uri=S3CRET", "uri"),
        ("mysql+aiomysql://u:pw@db/app?local_infile=S3CRET", "local_infile"),
        ("sqlite+aiosqlite:///b.db?timeout=S3CRET&timeout=1", "timeout"),
        ("sqlite+aiosqlite:///file:b?mode=memory", "mode"),
        # Several parameters: which one is at fault is not known, so none is named.
        ("sqlite+aiosqlite:///b.db?check_same_thread=false&uri=S3CRET", None),
        ("sqlite+aiosqlite:///file:b?mode=memory&uri=S3CRET", None),
        ("postgresql+asyncpg://db/app?password=pw&port=S3CRET", None),
        ("sqlite+aiosqlite:///file:b?mode=memory&cache=shared&uri=true&vfs=S3CRET", None),
        ("sqlite+aiosqlite:///file:b?mode=memory&cache=Shared&uri=true", None),
    ],
)
def test_a_broker_url_error_keeps_every_query_value_out_of_the_error_and_its_chain(
    url: str, named: str | None
) -> None:
    with pytest.raises(
        ConfigurationError, match=r"^the database broker url .+ cannot be used: "
    ) as caught:
        DatabaseBroker(url)

    assert "s3cret" not in _every_text_raised(caught.value).lower()
    assert re.findall(r"query parameter (\w+)", str(caught.value)) == ([named] if named else [])


@pytest.mark.parametrize(
    "url",
    [
        # "async" is in the driver's message, "nosuch" in the dialect's: neither value is at fault.
        "sqlite:///b.db?isolation_level=async",
        "nosuch+asyncpg://app:pw@db/app?application_name=nosuch",
        "postgresql+psycopg2://app:pw@db.example.com/app?sslmode=require",
    ],
)
def test_a_broker_url_error_shows_the_cause_a_url_has_without_its_query(url: str) -> None:
    with pytest.raises(ConfigurationError) as caught:
        DatabaseBroker(url)

    cause = caught.value.__cause__
    assert cause is not None
    assert f"cannot be used: {str(cause).rstrip('.')}. Use " in str(caught.value)
    assert "query parameter" not in str(caught.value)


def test_an_in_memory_url_error_shows_the_url_as_configured() -> None:
    with pytest.raises(ConfigurationError) as caught:
        DatabaseBroker("sqlite+aiosqlite:///:memory:?detect_types=bad")

    assert ":memory:?***" in str(caught.value)
    assert "modulith-broker" not in str(caught.value)


@pytest.mark.parametrize(
    "url",
    [
        "postgresql+asyncpg://app:Zq7pw?Hs3cr3t@db:54x/app",
        "postgresql+asyncpg://app:12?Hs3cr3t@db:54x/app",
        "postgresql+asyncpg://app:Zq7S3cr3t?@db:54x/app",
        "mysql+aiomysql://root:Zq7pw?Hs3cr3t@db:33x/app",
        "postgresql+asyncpg://app:Zq7S3cr3t",
    ],
)
def test_an_unparsable_url_error_quotes_no_part_of_its_password(
    url: str,
) -> None:
    # DatabaseBroker refuses these before it builds an engine; the engine's own
    # error must not show them either: a "?" in a password is not where a query
    # starts, and a password with no "@host" after it is read as the port.
    with pytest.raises(ConfigurationError) as caught:
        db_broker_module._create_engine(url, {})

    text = _every_text_raised(caught.value).lower()
    assert "zq7" not in text
    assert "s3cr3t" not in text


@event
@dataclass(frozen=True)
class Placed:
    value: int


_PLACED = f"{Placed.__module__}.{Placed.__qualname__}"


async def _rows(broker: DatabaseBroker) -> list[tuple[Any, ...]]:
    _, _, message = broker_schema()
    async with broker.engine.connect() as conn:
        result = await conn.execute(
            select(message.c.status, message.c.attempts, message.c.claimed_by)
        )
        return [tuple(row) for row in result]


@pytest.mark.parametrize(
    ("cancel_on", "row_after"),
    [
        (None, ("dead", 1, None)),
        ("before_cursor_execute", ("claimed", 0, "c1")),
        ("commit", ("dead", 1, None)),
    ],
    ids=["not-cancelled", "cancelled-before-its-commit", "cancelled-at-its-commit"],
)
async def test_a_failed_last_attempt_logs_its_dead_letter_only_and_always_when_it_commits(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
    cancel_on: str | None,
    row_after: tuple[Any, ...],
) -> None:
    broker = DatabaseBroker(f"sqlite+aiosqlite:///{tmp_path / 'b.db'}")

    async def listener(evt: Placed) -> None:
        raise RuntimeError("listener failed")

    bus = InMemoryEventBus()
    bus.register(Placed, listener)
    consumer = DatabaseConsumer(
        broker=broker,
        bus=bus,
        serializer=JsonEventSerializer(allowed_event_types=[Placed]),
        consumer_name="c1",
        group="modulith-billing",
        targets=["orders.placed"],
        max_attempts=1,
    )
    await broker.subscribe(["orders.placed"], "modulith-billing")
    await broker.publish(
        "orders.placed", JsonEventSerializer().serialize(Placed(1)), {"event_type": _PLACED}
    )
    [row] = await broker.claim_batch("modulith-billing", batch_size=1, consumer_name="c1")
    dispatch: asyncio.Future[None] | None = None

    # The listener's failure is the only write left: its UPDATE, then its commit.
    def cancel_at_update(_conn: Any, _cursor: Any, statement: str, *_rest: Any) -> None:
        if dispatch is not None and statement.startswith("UPDATE"):
            dispatch.cancel()

    def cancel_at_commit(_conn: Any) -> None:
        if dispatch is not None:
            dispatch.cancel()

    cancel_dispatch: dict[str, Callable[..., None]] = {
        "before_cursor_execute": cancel_at_update,
        "commit": cancel_at_commit,
    }
    if cancel_on is not None:
        sa_event.listen(broker.engine.sync_engine, cancel_on, cancel_dispatch[cancel_on])
    try:
        with caplog.at_level(logging.ERROR, logger="modulith.adapters.db"):
            dispatch = asyncio.ensure_future(consumer._dispatch_one(row))
            with contextlib.suppress(asyncio.CancelledError):
                await dispatch
        if cancel_on is not None:
            sa_event.remove(broker.engine.sync_engine, cancel_on, cancel_dispatch[cancel_on])
        rows = await _rows(broker)
    finally:
        await broker.close()

    assert dispatch.cancelled() is (cancel_on is not None)
    assert rows == [row_after]
    logged = [r.getMessage() for r in caplog.records if "dead-lettered" in r.getMessage()]
    if row_after[0] == "dead":
        assert logged == [
            f"delivery {row['id']} of {_PLACED} on orders.placed for group modulith-billing "
            "dead-lettered after 1 attempt(s): RuntimeError: listener failed. Fix the cause, "
            "then run `modulith broker dead-letter --retry-all`."
        ]
    else:
        assert logged == []


async def test_a_fail_whose_row_a_peer_reclaimed_after_its_read_writes_and_logs_nothing(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    broker = DatabaseBroker(f"sqlite+aiosqlite:///{tmp_path / 'b.db'}")
    await broker.subscribe(["orders.placed"], "modulith-billing")
    await broker.publish(
        "orders.placed", JsonEventSerializer().serialize(Placed(1)), {"event_type": _PLACED}
    )
    [row] = await broker.claim_batch("modulith-billing", batch_size=1, consumer_name="c1")
    _, _, message = broker_schema()
    reclaimed = False

    # What PostgreSQL's READ COMMITTED allows: a peer's reclaim commits between
    # fail()'s read of the row and its write.
    def reclaim_first(_conn: Any, cursor: Any, statement: str, *_rest: Any) -> None:
        nonlocal reclaimed
        if not reclaimed and statement.startswith("UPDATE"):
            reclaimed = True
            cursor.execute(
                f"UPDATE {message.name} SET claimed_by = 'c2' WHERE id = ?", (row["id"],)
            )

    sa_event.listen(broker.engine.sync_engine, "before_cursor_execute", reclaim_first)
    try:
        with caplog.at_level(logging.ERROR, logger="modulith.adapters.db"):
            failed = await broker.fail(row["id"], "boom", consumer_name="c1", max_attempts=1)
        sa_event.remove(broker.engine.sync_engine, "before_cursor_execute", reclaim_first)
        rows = await _rows(broker)
    finally:
        await broker.close()

    assert reclaimed
    assert failed is False
    assert rows == [("claimed", 0, "c2")]
    assert [r.getMessage() for r in caplog.records if "dead-lettered" in r.getMessage()] == []


async def test_consumer_never_reclaims_a_row_its_listener_still_runs_after_a_peer_charge(
    tmp_path: Path,
) -> None:
    stale_s = 0.1  # the renew deadline is ten times this
    broker = DatabaseBroker(
        f"sqlite+aiosqlite:///{tmp_path / 'b.db'}", retry_backoff_base_seconds=0.05
    )
    calls = 0
    running = 0
    max_running = 0
    first_may_end = asyncio.Event()

    async def listener(evt: Placed) -> None:
        nonlocal calls, running, max_running
        calls += 1
        me = calls
        running += 1
        max_running = max(max_running, running)
        try:
            if me == 1:
                await first_may_end.wait()
                raise RuntimeError("first call failed late")
        finally:
            running -= 1

    claim = broker.claim_batch
    consumer_claims = 0

    async def counted_claim(*args: Any, **kwargs: Any) -> list[dict[str, Any]]:
        nonlocal consumer_claims
        rows = await claim(*args, **kwargs)
        consumer_claims += 1
        return rows

    broker.claim_batch = counted_claim  # type: ignore[method-assign]
    bus = InMemoryEventBus()
    bus.register(Placed, listener)
    consumer = DatabaseConsumer(
        broker=broker,
        bus=bus,
        serializer=JsonEventSerializer(allowed_event_types=[Placed]),
        consumer_name="orders:A",
        group="g",
        targets=["t"],
        poll_interval_s=0.02,
        batch_size=10,
        dispatch_concurrency=4,
        max_attempts=5,
        reclaim_stale_seconds=stale_s,
    )
    await consumer.start()
    try:
        await broker.publish(
            "t", JsonEventSerializer().serialize(Placed(1)), {"event_type": _PLACED}
        )
        while calls < 1:
            await asyncio.sleep(0.01)
        await asyncio.sleep(12 * stale_s)  # past the renew deadline: the claim lapses
        peer = await claim(
            "g",
            batch_size=10,
            consumer_name="orders:B",
            reclaim_stale_seconds=stale_s,
            max_attempts=5,
            targets=["t"],
        )
        assert peer == []
        assert await _rows(broker) == [("pending", 1, None)]

        await asyncio.sleep(0.1)  # past the failure backoff: the row is due again
        polled_before = consumer_claims
        deadline = asyncio.get_running_loop().time() + 5
        while consumer_claims < polled_before + 3 and asyncio.get_running_loop().time() < deadline:
            await asyncio.sleep(0.02)
        assert consumer_claims >= polled_before + 3
        assert (calls, await _rows(broker)) == (1, [("pending", 1, None)])

        first_may_end.set()  # its late fail() finds the row no longer its own
        deadline = asyncio.get_running_loop().time() + 5
        while await _rows(broker) and asyncio.get_running_loop().time() < deadline:
            await asyncio.sleep(0.02)
        assert await _rows(broker) == []
    finally:
        await consumer.stop()
        await broker.close()

    assert (calls, max_running) == (2, 1)


def _owner_loop(broker: DatabaseBroker) -> tuple[asyncio.AbstractEventLoop, threading.Thread]:
    """A thread whose loop uses the broker first, so it owns the engine."""
    ready = threading.Event()
    box: list[asyncio.AbstractEventLoop] = []

    def run() -> None:
        loop = asyncio.new_event_loop()
        try:
            loop.run_until_complete(broker.subscribed_groups())
            box.append(loop)
            ready.set()
            loop.run_forever()
            leftover = asyncio.all_tasks(loop)
            for task in leftover:
                task.cancel()
            if leftover:
                loop.run_until_complete(asyncio.gather(*leftover, return_exceptions=True))
        finally:
            ready.set()
            loop.close()

    thread = threading.Thread(target=run)
    thread.start()
    assert ready.wait(10) and box
    return box[0], thread


async def test_cross_loop_publish_keeps_its_wait_policy_past_the_hand_off_limit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(db_broker_module, "_CROSS_LOOP_WAIT_SECONDS", 0.3)
    broker = DatabaseBroker(
        f"sqlite+aiosqlite:///{tmp_path / 'b.db'}",
        no_subscriber_policy="wait",
        no_subscriber_wait_timeout_seconds=1.0,
    )
    owner, thread = _owner_loop(broker)
    clock = asyncio.get_running_loop()
    try:
        started = clock.time()
        with pytest.raises(NoSubscribersError):
            await broker.publish("orders.placed", b"{}", {"event_type": "x.Y"})
        assert clock.time() - started >= 1.0

        async def subscribe_later() -> None:
            await asyncio.sleep(0.6)
            await broker.subscribe(["orders.placed"], "modulith-billing")

        await asyncio.gather(
            broker.publish("orders.placed", b"{}", {"event_type": "x.Y"}), subscribe_later()
        )
        rows = await broker.claim_batch(
            "modulith-billing", batch_size=10, consumer_name="c", targets=["orders.placed"]
        )
        assert len(rows) == 1
        await broker.close()
    finally:
        owner.call_soon_threadsafe(owner.stop)
        await asyncio.to_thread(thread.join, 10)


async def test_a_loop_takeover_stops_the_abandoned_connections_threads_without_gc(
    tmp_path: Path,
) -> None:
    """Each idle connection of the closed owner holds a worker thread and the
    database file; the takeover must free them, not the garbage collector."""
    broker = DatabaseBroker(f"sqlite+aiosqlite:///{tmp_path / 'b.db'}")

    async def first_owner() -> None:
        await broker.subscribe(["orders.placed"], "modulith-billing")

    before = set(threading.enumerate())
    runner = threading.Thread(target=asyncio.run, args=(first_owner(),))
    gc.collect()
    gc.disable()
    try:
        runner.start()
        runner.join(10)  # not to_thread: its executor thread would count as abandoned
        abandoned = [t for t in threading.enumerate() if t not in before and t is not runner]
        assert abandoned
        await broker.publish("orders.placed", b"{}", {"event_type": _PLACED})
        for thread in abandoned:
            await asyncio.to_thread(thread.join, 5)
        assert [t for t in abandoned if t.is_alive()] == []
    finally:
        gc.enable()
        await broker.close()


async def test_store_replay_on_restart_reads_only_sources_the_group_lacks(tmp_path: Path) -> None:
    from sqlalchemy import event as sa_event
    from sqlalchemy import func

    broker = DatabaseBroker(
        f"sqlite+aiosqlite:///{tmp_path / 'b.db'}", no_subscriber_policy="store"
    )
    _, _, message = broker_schema()
    await broker.subscribe(["orders.placed"], "g1")
    for i in range(5):
        await broker.publish("orders.placed", f"{i}".encode(), {"event_type": "x.Y"})
    payload_reads: list[str] = []

    @sa_event.listens_for(broker.engine.sync_engine, "before_cursor_execute")
    def record(_conn: Any, _cursor: Any, statement: str, *_args: Any) -> None:
        if "broker_retained_message.payload" in statement:
            payload_reads.append(statement)

    async def queued(group: str) -> int:
        async with broker.engine.connect() as conn:
            count = await conn.execute(
                select(func.count()).select_from(message).where(message.c.consumer_group == group)
            )
            return int(count.scalar_one())

    await broker.subscribe(["orders.placed"], "g2")  # a new group gets the backlog
    assert (await queued("g2"), len(payload_reads) > 0) == (5, True)

    payload_reads.clear()
    await broker.subscribe(["orders.placed"], "g1")  # g1 restarts holding everything
    await broker.subscribe(["orders.placed"], "g2")
    assert payload_reads == []
    assert (await queued("g1"), await queued("g2")) == (5, 5)
    await broker.close()


async def test_stop_during_start_of_dispatch_renewal_releases_the_row_uncharged(
    tmp_path: Path,
) -> None:
    broker = DatabaseBroker(f"sqlite+aiosqlite:///{tmp_path / 'b.db'}")
    renew = broker.renew_claims
    marked = asyncio.Event()

    async def slow_start_renewal(row_ids: list[str], **kwargs: Any) -> int:
        renewed = await renew(row_ids, **kwargs)
        if kwargs.get("start_dispatch"):
            marked.set()  # the mark is written; the round trip back is slow
            await asyncio.sleep(3600)
        return renewed

    broker.renew_claims = slow_start_renewal  # type: ignore[method-assign]
    ran: list[int] = []

    async def listener(evt: Placed) -> None:
        ran.append(evt.value)

    bus = InMemoryEventBus()
    bus.register(Placed, listener)
    consumer = DatabaseConsumer(
        broker=broker,
        bus=bus,
        serializer=JsonEventSerializer(allowed_event_types=[Placed]),
        consumer_name="orders:A",
        group="g",
        targets=["t"],
        poll_interval_s=0.02,
        batch_size=10,
        dispatch_concurrency=1,
        max_attempts=5,
        reclaim_stale_seconds=30.0,
    )
    consumer._stop_drain_grace_s = 0.1
    await consumer.start()
    try:
        await broker.publish(
            "t", JsonEventSerializer().serialize(Placed(1)), {"event_type": _PLACED}
        )
        await asyncio.wait_for(marked.wait(), 5)
    finally:
        await consumer.stop()
    _, _, message = broker_schema()
    async with broker.engine.connect() as conn:
        rows = (
            await conn.execute(
                select(
                    message.c.status,
                    message.c.attempts,
                    message.c.claimed_by,
                    message.c.dispatch_started,
                )
            )
        ).all()
    await broker.close()

    assert ran == []
    assert [tuple(row) for row in rows] == [("pending", 0, None, False)]
