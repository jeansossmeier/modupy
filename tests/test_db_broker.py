"""Tests for the database-backed broker adapter (Increment 2).

Runs against a real async SQLAlchemy engine on aiosqlite (tmp-file DB +
NullPool — one connection PER session; deliberately NOT StaticPool +
``:memory:``, which shares a single connection across sessions and lets one
session's close() clobber another's in-flight work, see
tests/test_postgres_adapter.py's ``engine`` fixture docstring for the
deterministic repro this avoids).

Covered:
  * publish() fans out one row per SUBSCRIBED consumer group only; the default
    policy rejects zero subscribers without writing a row.
  * subscription upsert is idempotent (re-start doesn't duplicate rows).
  * claim -> dispatch -> ack removes/marks the row; the event reaches the bus.
  * a claimed row is not re-delivered to a second claim in the same group.
  * poison messages (bad payload / missing event_type) -> dead, not retried.
  * dispatch failure -> attempts increment, stays pending, then dead after cap.
  * stop() before start() and double stop() don't raise.
  * DatabaseBroker/DatabaseConsumer satisfy the Broker/Consumer protocols.
  * the consumer factory wires the broker registered for the scheme (handoff).
  * the SKIP LOCKED dialect gate selects Postgres/MySQL only.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import sqlite3
import sys
import threading
import time
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool, StaticPool

from modulith import (
    Broker,
    BrokerRegistry,
    ConfigurationError,
    Consumer,
    ConsumerRegistry,
    ConsumerSpec,
    configure,
    event,
    hookimpl,
)
from modulith.adapters._dead_letter import DeadLetter
from modulith.adapters._state_path import _namespace
from modulith.adapters.db_broker import (
    _SQLITE_BUSY_MAX_RETRIES,
    DatabaseBroker,
    DatabaseConsumer,
    _broker_opt,
    _checkin_safe_pool,
    _create_engine,
    _create_server_engine,
    _delivery_message_id,
    _is_already_exists,
    _is_pg_catalog_unique_race,
    _is_sqlite_locked,
    _is_sqlite_url,
    _make_db_consumer,
    _opt_int,
    _parse_expected_consumer_groups,
    _require_skip_locked,
    _supports_skip_locked,
    broker_schema,
)
from modulith.event_bus import InMemoryEventBus
from modulith.protocols import ConsumerHealth
from modulith.runtime import _runtime
from modulith.serializers import JsonEventSerializer


@event
@dataclass(frozen=True)
class WidgetCreated:
    name: str


@pytest.fixture(autouse=True)
def _reset() -> Any:
    """Isolate the runtime singleton around every test (bootstrap tests use it)."""
    _runtime._reset_for_testing()
    yield
    _runtime._reset_for_testing()


@pytest.fixture(autouse=True)
def _sqlite_budgets_no_disk_stall_outlasts(monkeypatch: pytest.MonkeyPatch) -> None:
    """The broker's SQLite give-up budgets, raised far past any stall of the
    test's disk; a test about a budget sets its own."""
    import modulith.adapters.db_broker as db_broker_module

    monkeypatch.setattr(db_broker_module, "_SQLITE_SCHEMA_BUSY_BUDGET_S", 600.0)
    monkeypatch.setattr(db_broker_module, "_SQLITE_BUSY_TOTAL_BUDGET_S", 60.0)


@pytest.fixture
async def engine(tmp_path: Path) -> Any:
    """A file-backed aiosqlite engine with one connection PER session
    (NullPool) — see module docstring for why not StaticPool + ``:memory:``."""
    eng = create_async_engine(
        f"sqlite+aiosqlite:///{tmp_path / 'broker.db'}",
        poolclass=NullPool,
    )
    yield eng
    await eng.dispose()


async def _row_count(engine: Any, *, table: Any = None) -> int:
    from sqlalchemy import func, select

    _, _, message = broker_schema()
    table = table if table is not None else message
    async with engine.connect() as conn:
        result = await conn.execute(select(func.count()).select_from(table))
        return int(result.scalar_one())


async def _fetch_statuses(engine: Any) -> list[str]:
    from sqlalchemy import select

    _, _, message = broker_schema()
    async with engine.connect() as conn:
        result = await conn.execute(select(message.c.status))
        return [row[0] for row in result]


async def _until_async(predicate: Any, *, timeout: float = 60.0, interval: float = 0.02) -> None:
    loop = asyncio.get_event_loop()
    end = loop.time() + timeout
    while loop.time() < end:
        if await predicate():
            return
        await asyncio.sleep(interval)
    if not await predicate():
        raise AssertionError("condition not met within timeout")


async def _insert(
    engine: Any,
    *,
    id: str,
    target: str,
    group: str,
    status: str,
    age_seconds: float,
) -> str:
    """Insert one ``broker_message`` row directly with a chosen status and a
    ``created_at`` ``age_seconds`` in the past — the fixture the prune tests
    need (fine-grained control over status/age that publish() can't give)."""
    from sqlalchemy import insert

    _, _, message = broker_schema()
    created = datetime.now(UTC) - timedelta(seconds=age_seconds)
    async with engine.begin() as conn:
        await conn.execute(
            insert(message).values(
                id=id,
                target=target,
                consumer_group=group,
                event_type="fakeapp.orders.WidgetCreated",
                payload=b"{}",
                headers=None,
                status=status,
                attempts=0,
                available_at=created,
                claimed_at=created if status == "claimed" else None,
                claimed_by="c0" if status == "claimed" else None,
                created_at=created,
                last_error=None,
            )
        )
    return id


async def _all_ids(engine: Any) -> set[str]:
    from sqlalchemy import select

    _, _, message = broker_schema()
    async with engine.connect() as conn:
        result = await conn.execute(select(message.c.id))
        return {row[0] for row in result}


async def _insert_ex(
    engine: Any,
    *,
    id: str,
    status: str,
    attempts: int = 0,
    claimed_by: str | None = None,
    target: str = "A",
    group: str = "g",
    dispatch_started: bool = False,
) -> str:
    """Insert one row with full control over status / attempts / claimed_by —
    the fixture the owner-guard regression tests need (they assert late writes
    from a non-owning consumer are no-ops)."""
    from sqlalchemy import insert

    _, _, message = broker_schema()
    now = datetime.now(UTC)
    async with engine.begin() as conn:
        await conn.execute(
            insert(message).values(
                id=id,
                target=target,
                consumer_group=group,
                event_type="fakeapp.orders.WidgetCreated",
                payload=b"{}",
                headers=None,
                status=status,
                attempts=attempts,
                available_at=now,
                claimed_at=now if claimed_by is not None else None,
                claimed_by=claimed_by,
                created_at=now,
                last_error=None,
                dispatch_started=dispatch_started,
            )
        )
    return id


async def _fetch_row(engine: Any, row_id: str) -> Any:
    """Return ``(status, attempts, claimed_by)`` for one row, or None if gone."""
    from sqlalchemy import select

    _, _, message = broker_schema()
    async with engine.connect() as conn:
        result = await conn.execute(
            select(message.c.status, message.c.attempts, message.c.claimed_by).where(
                message.c.id == row_id
            )
        )
        return result.first()


# ---------------------------------------------------------------------------
# Fan-out on write
# ---------------------------------------------------------------------------


async def test_publish_fans_out_one_row_per_subscribed_group_only(engine: Any) -> None:
    broker = DatabaseBroker(engine=engine)
    await broker.subscribe(["fakeapp.orders.WidgetCreated"], "modulith-inventory")
    await broker.subscribe(["fakeapp.orders.WidgetCreated"], "modulith-billing")

    serializer = JsonEventSerializer()
    payload = serializer.serialize(WidgetCreated(name="w1"))
    event_type = f"{WidgetCreated.__module__}.{WidgetCreated.__qualname__}"
    await broker.publish("fakeapp.orders.WidgetCreated", payload, {"event_type": event_type})

    assert await _row_count(engine) == 2  # one per subscribed group

    rows_a = await broker.claim_batch("modulith-inventory", batch_size=10, consumer_name="c1")
    rows_b = await broker.claim_batch("modulith-billing", batch_size=10, consumer_name="c2")
    assert len(rows_a) == 1
    assert len(rows_b) == 1
    assert rows_a[0]["consumer_group"] == "modulith-inventory"
    assert rows_b[0]["consumer_group"] == "modulith-billing"


async def test_sqlite_engine_options_schema_is_ignored_with_warning(
    engine: Any, caplog: Any
) -> None:
    """schema is a PostgreSQL-only knob; on any other dialect the broker must
    warn and run unscoped rather than silently accepting an option it cannot
    honor."""
    with caplog.at_level(logging.WARNING, logger="modulith.adapters.db"):
        broker = DatabaseBroker(engine=engine, engine_options={"schema": "x"})

    assert broker._schema is None
    assert any("schema" in record.getMessage() for record in caplog.records)

    await broker.subscribe(["fakeapp.orders.WidgetCreated"], "modulith-inventory")
    serializer = JsonEventSerializer()
    payload = serializer.serialize(WidgetCreated(name="w1"))
    event_type = f"{WidgetCreated.__module__}.{WidgetCreated.__qualname__}"
    await broker.publish("fakeapp.orders.WidgetCreated", payload, {"event_type": event_type})

    rows = await broker.claim_batch("modulith-inventory", batch_size=10, consumer_name="c1")
    assert len(rows) == 1


async def test_publish_zero_subscribers_raises_without_writing_rows(engine: Any) -> None:
    from modulith.adapters.db_broker import NoSubscribersError

    broker = DatabaseBroker(engine=engine)
    serializer = JsonEventSerializer()
    payload = serializer.serialize(WidgetCreated(name="w1"))
    target = "fakeapp.orders.WidgetCreated"

    with pytest.raises(NoSubscribersError, match=target):
        await broker.publish(
            target,
            payload,
            {"event_type": f"{WidgetCreated.__module__}.{WidgetCreated.__qualname__}"},
        )

    assert await _row_count(engine) == 0


async def test_publish_rejects_oversize_payload_and_accepts_at_limit(engine: Any) -> None:
    broker = DatabaseBroker(engine=engine, max_payload_bytes=4)
    await broker.subscribe(["fakeapp.orders.WidgetCreated"], "modulith-inventory")

    await broker.publish("fakeapp.orders.WidgetCreated", b"1234", {"event_type": "x"})
    assert await _row_count(engine) == 1

    with pytest.raises(ConfigurationError, match="max_payload_bytes"):
        await broker.publish("fakeapp.orders.WidgetCreated", b"12345", {"event_type": "x"})

    assert await _row_count(engine) == 1  # rejected publish wrote nothing


async def test_publish_waits_until_a_subscriber_exists(engine: Any) -> None:
    broker = DatabaseBroker(
        engine=engine,
        no_subscriber_policy="wait",
        no_subscriber_wait_timeout_seconds=1.0,
        no_subscriber_wait_poll_interval_ms=10.0,
    )
    target = "fakeapp.orders.WidgetCreated"
    payload = JsonEventSerializer().serialize(WidgetCreated(name="w1"))

    publish_task = asyncio.create_task(broker.publish(target, payload, {"event_type": target}))
    await asyncio.sleep(0.03)
    assert publish_task.done() is False

    await broker.subscribe([target], "modulith-inventory")
    await publish_task

    assert await _row_count(engine) == 1


async def test_publish_wait_timeout_raises_without_writing_rows(engine: Any) -> None:
    from modulith.adapters.db_broker import NoSubscribersError

    broker = DatabaseBroker(
        engine=engine,
        no_subscriber_policy="wait",
        no_subscriber_wait_timeout_seconds=0.03,
        no_subscriber_wait_poll_interval_ms=5.0,
    )
    target = "fakeapp.orders.WidgetCreated"

    with pytest.raises(NoSubscribersError, match="timed out"):
        await broker.publish(target, b"{}", {"event_type": target})

    assert await _row_count(engine) == 0


async def test_publish_wait_does_not_hold_transaction_while_sleeping(engine: Any) -> None:
    from sqlalchemy import event as sqlalchemy_event

    broker = DatabaseBroker(
        engine=engine,
        no_subscriber_policy="wait",
        no_subscriber_wait_timeout_seconds=1.0,
        no_subscriber_wait_poll_interval_ms=100.0,
    )
    await broker._ensure_schema()

    active_transactions = 0
    first_attempt_finished = asyncio.Event()

    def transaction_started(*_: Any) -> None:
        nonlocal active_transactions
        active_transactions += 1

    def transaction_finished(*_: Any) -> None:
        nonlocal active_transactions
        active_transactions -= 1
        first_attempt_finished.set()

    sqlalchemy_event.listen(engine.sync_engine, "begin", transaction_started)
    sqlalchemy_event.listen(engine.sync_engine, "commit", transaction_finished)
    sqlalchemy_event.listen(engine.sync_engine, "rollback", transaction_finished)

    target = "fakeapp.orders.WidgetCreated"
    publish_task = asyncio.create_task(broker.publish(target, b"{}", {"event_type": target}))
    try:
        await asyncio.wait_for(first_attempt_finished.wait(), timeout=60.0)
        assert publish_task.done() is False
        assert active_transactions == 0

        await broker.subscribe([target], "modulith-inventory")
        await publish_task
    finally:
        sqlalchemy_event.remove(engine.sync_engine, "begin", transaction_started)
        sqlalchemy_event.remove(engine.sync_engine, "commit", transaction_finished)
        sqlalchemy_event.remove(engine.sync_engine, "rollback", transaction_finished)


async def test_store_ttl_all_groups_delivers_current_and_late_groups_once(engine: Any) -> None:
    broker = DatabaseBroker(engine=engine, no_subscriber_policy="store")
    target = "fakeapp.orders.WidgetCreated"
    headers = {"event_type": target, "trace_id": "trace-1"}
    payload = b'{"name":"w1"}'
    metadata, _, message = broker_schema()
    retained = metadata.tables["broker_retained_message"]
    delivery = metadata.tables["broker_retained_delivery"]

    await broker.subscribe([target], "current")
    await broker.publish(target, payload, headers)

    from sqlalchemy import select

    async with engine.connect() as conn:
        ledger_row = (
            await conn.execute(
                select(
                    delivery.c.retained_message_id,
                    delivery.c.consumer_group,
                    delivery.c.broker_message_id,
                )
            )
        ).one()
    assert ledger_row.broker_message_id == _delivery_message_id(
        ledger_row.retained_message_id,
        ledger_row.consumer_group,
    )

    current = await broker.claim_batch("current", batch_size=10, consumer_name="c1")
    assert len(current) == 1
    assert current[0]["payload"] == payload
    assert json.loads(current[0]["headers"]) == headers
    assert await _row_count(engine, table=retained) == 1
    assert await _row_count(engine, table=delivery) == 1

    await broker.subscribe([target], "late")
    late = await broker.claim_batch("late", batch_size=10, consumer_name="c2")
    assert len(late) == 1
    assert late[0]["payload"] == payload
    assert json.loads(late[0]["headers"]) == headers
    assert current[0]["id"] != late[0]["id"]
    assert await _row_count(engine, table=message) == 2
    assert await _row_count(engine, table=delivery) == 2

    await broker.subscribe([target], "late")
    assert await broker.claim_batch("late", batch_size=10, consumer_name="c3") == []
    assert await _row_count(engine, table=message) == 2


async def test_store_first_groups_with_current_groups_removes_retained_source(engine: Any) -> None:
    broker = DatabaseBroker(
        engine=engine,
        no_subscriber_policy="store",
        orphan_replay_policy="first_groups",
    )
    target = "fakeapp.orders.WidgetCreated"
    metadata, _, _ = broker_schema()
    retained = metadata.tables["broker_retained_message"]
    delivery = metadata.tables["broker_retained_delivery"]

    await broker.subscribe([target], "inventory")
    await broker.subscribe([target], "billing")
    await broker.publish(target, b"payload", {"event_type": target})

    assert len(await broker.claim_batch("inventory", batch_size=10, consumer_name="c1")) == 1
    assert len(await broker.claim_batch("billing", batch_size=10, consumer_name="c2")) == 1
    assert await _row_count(engine, table=retained) == 0
    assert await _row_count(engine, table=delivery) == 0


async def test_store_first_groups_replays_on_first_registration_only(engine: Any) -> None:
    broker = DatabaseBroker(
        engine=engine,
        no_subscriber_policy="store",
        orphan_replay_policy="first_groups",
    )
    target = "fakeapp.orders.WidgetCreated"
    metadata, _, message = broker_schema()
    retained = metadata.tables["broker_retained_message"]
    delivery = metadata.tables["broker_retained_delivery"]

    await broker.publish(target, b"payload", {"event_type": target})
    assert await _row_count(engine, table=retained) == 1

    await broker.subscribe([target], "inventory")
    first = await broker.claim_batch("inventory", batch_size=10, consumer_name="c1")
    assert len(first) == 1
    assert await _row_count(engine, table=retained) == 0
    assert await _row_count(engine, table=delivery) == 0

    await broker.subscribe([target], "inventory")
    assert await broker.claim_batch("inventory", batch_size=10, consumer_name="c2") == []
    assert await _row_count(engine, table=message) == 1


async def test_store_expected_groups_materializes_before_subscription(engine: Any) -> None:
    target = "fakeapp.orders.WidgetCreated"
    broker = DatabaseBroker(
        engine=engine,
        no_subscriber_policy="store",
        orphan_replay_policy="expected_groups",
        expected_consumer_groups={target: ["inventory", "billing"]},
    )
    metadata, _, _ = broker_schema()
    retained = metadata.tables["broker_retained_message"]
    delivery = metadata.tables["broker_retained_delivery"]

    await broker.publish(target, b"payload", {"event_type": target})

    assert len(await broker.claim_batch("inventory", batch_size=10, consumer_name="c1")) == 1
    assert len(await broker.claim_batch("billing", batch_size=10, consumer_name="c2")) == 1
    assert await _row_count(engine, table=retained) == 0
    assert await _row_count(engine, table=delivery) == 0


async def test_store_expected_groups_requires_target_configuration(engine: Any) -> None:
    from modulith import ConfigurationError

    broker = DatabaseBroker(
        engine=engine,
        no_subscriber_policy="store",
        orphan_replay_policy="expected_groups",
        expected_consumer_groups={"another.target": ["inventory"]},
    )

    with pytest.raises(ConfigurationError, match="expected_consumer_groups"):
        await broker.publish("missing.target", b"payload")

    assert await _row_count(engine) == 0


async def test_prune_removes_expired_retained_messages_and_ledgers(engine: Any) -> None:
    broker = DatabaseBroker(
        engine=engine,
        no_subscriber_policy="store",
        orphan_retention_seconds=0.02,
    )
    target = "fakeapp.orders.WidgetCreated"
    metadata, _, _ = broker_schema()
    retained = metadata.tables["broker_retained_message"]
    delivery = metadata.tables["broker_retained_delivery"]

    await broker.subscribe([target], "inventory")
    await broker.publish(target, b"payload", {"event_type": target})
    await asyncio.sleep(0.05)

    assert await broker.prune() == 1
    assert await _row_count(engine, table=retained) == 0
    assert await _row_count(engine, table=delivery) == 0


async def test_prune_clears_more_retained_rows_than_a_driver_will_bind(engine: Any) -> None:
    """Retained ids are deleted in bounded chunks, not one ``IN (...)`` list.

    A single list is capped by the driver: SQLite refuses more than 32,766 bind
    parameters and asyncpg more than 32,767. Since prune, publish and every
    consumer start all delete through the same helper, a retention window that
    outgrew the limit broke all three at once — including the only routine that
    could have shrunk the table back under it.
    """
    from sqlalchemy import insert

    broker = DatabaseBroker(engine=engine, no_subscriber_policy="store")
    target = "fakeapp.orders.WidgetCreated"
    metadata, _, _ = broker_schema()
    retained = metadata.tables["broker_retained_message"]
    delivery = metadata.tables["broker_retained_delivery"]
    expired_at = datetime.now(UTC) - timedelta(hours=1)
    row_count = 33_000

    await broker._ensure_schema()
    async with engine.begin() as conn:
        await conn.execute(
            insert(retained),
            [
                {
                    "id": f"retained-{index}",
                    "target": target,
                    "event_type": target,
                    "payload": b"payload",
                    "headers": None,
                    "created_at": expired_at,
                    "expires_at": expired_at,
                }
                for index in range(row_count)
            ],
        )

    assert await broker.prune() == row_count
    assert await _row_count(engine, table=retained) == 0
    assert await _row_count(engine, table=delivery) == 0


async def test_first_groups_replay_pages_through_every_retained_source(
    engine: Any,
    monkeypatch: Any,
) -> None:
    """Replay loads retained payloads one bounded page at a time.

    SQLAlchemy's async ``execute()`` prebuffers a whole result, so selecting
    every retained row in one statement made the backlog's entire payload
    volume resident on consumer start. Paging must not lose a source: each page
    is fanned out and retired before the next one is read.
    """
    from sqlalchemy import event as sqlalchemy_event

    import modulith.adapters.db_broker as db_broker_module

    monkeypatch.setattr(db_broker_module, "_RETAINED_ID_CHUNK", 2)
    broker = DatabaseBroker(
        engine=engine,
        no_subscriber_policy="store",
        orphan_replay_policy="first_groups",
    )
    target = "fakeapp.orders.WidgetCreated"
    metadata, _, _ = broker_schema()
    retained = metadata.tables["broker_retained_message"]
    delivery = metadata.tables["broker_retained_delivery"]
    payloads = [f"payload-{index}".encode() for index in range(5)]

    for payload in payloads:
        await broker.publish(target, payload, {"event_type": target})
    assert await _row_count(engine, table=retained) == len(payloads)

    payload_selects = 0

    def count_payload_selects(_conn: Any, _cursor: Any, statement: str, *_: Any) -> None:
        nonlocal payload_selects
        if statement.startswith("SELECT") and "broker_retained_message.payload" in statement:
            payload_selects += 1

    sqlalchemy_event.listen(engine.sync_engine, "before_cursor_execute", count_payload_selects)
    try:
        await broker.subscribe([target], "inventory")
    finally:
        sqlalchemy_event.remove(engine.sync_engine, "before_cursor_execute", count_payload_selects)
    rows = await broker.claim_batch("inventory", batch_size=10, consumer_name="c1")

    assert sorted(row["payload"] for row in rows) == sorted(payloads)
    # 5 sources at 2 ids per page: three payload-bearing reads, not one.
    assert payload_selects == 3
    assert await _row_count(engine, table=retained) == 0
    assert await _row_count(engine, table=delivery) == 0


async def test_replay_commits_each_page_so_a_crash_between_pages_resumes_on_restart(
    engine: Any,
    monkeypatch: Any,
) -> None:
    import modulith.adapters.db_broker as db_broker_module

    monkeypatch.setattr(db_broker_module, "_RETAINED_ID_CHUNK", 2)
    broker = DatabaseBroker(engine=engine, no_subscriber_policy="store")
    _, subscription, _ = broker_schema()
    target = "fakeapp.orders.WidgetCreated"
    payloads = [f"payload-{index}".encode() for index in range(5)]
    for payload in payloads:
        await broker.publish(target, payload, {"event_type": target})

    fan_out = broker._fan_out_retained
    calls = 0

    async def crash_on_second_page(conn: Any, sources: list[Any], groups: list[str]) -> int:
        nonlocal calls
        calls += 1
        if calls == 2:
            raise RuntimeError("process died between pages")
        return int(await fan_out(conn, sources, groups))

    monkeypatch.setattr(broker, "_fan_out_retained", crash_on_second_page)
    with pytest.raises(RuntimeError, match="died between pages"):
        await broker.subscribe([target], "g")

    # The subscription and the first page were committed on their own.
    assert await _row_count(engine, table=subscription) == 1
    assert await _row_count(engine) == 2

    monkeypatch.setattr(broker, "_fan_out_retained", fan_out)
    await broker.subscribe([target], "g")

    rows = await broker.claim_batch("g", batch_size=10, consumer_name="c1")
    assert sorted(row["payload"] for row in rows) == sorted(payloads)


async def _retained_sources(engine: Any, broker: DatabaseBroker, count: int) -> list[Any]:
    """Store ``count`` retained messages (no subscriber yet) and read them back."""
    from sqlalchemy import select

    target = "fakeapp.orders.WidgetCreated"
    retained = broker_schema()[0].tables["broker_retained_message"]
    for index in range(count):
        await broker.publish(target, f"payload-{index}".encode(), {"event_type": target})
    async with engine.connect() as conn:
        return [dict(row) for row in (await conn.execute(select(retained))).mappings()]


async def test_fan_out_retained_repeated_page_inserts_no_duplicate_ledger_rows(
    engine: Any,
) -> None:
    broker = DatabaseBroker(engine=engine, no_subscriber_policy="store")
    _, _, message = broker_schema()
    delivery = broker_schema()[0].tables["broker_retained_delivery"]
    sources = await _retained_sources(engine, broker, 3)

    async def fan_out(groups: list[str]) -> int:
        async with engine.begin() as conn:
            return int(await broker._fan_out_retained(conn, sources, groups))

    assert await fan_out(["g1"]) == 3
    # A page replayed after a partial earlier run fills only the missing pairs.
    assert await fan_out(["g1", "g2"]) == 3
    assert await fan_out(["g1", "g2"]) == 0
    assert await fan_out(["g2", "g1", "g1"]) == 0

    assert await _row_count(engine, table=delivery) == 6
    assert await _row_count(engine, table=message) == 6


async def test_fan_out_retained_queries_once_per_page_not_once_per_source(engine: Any) -> None:
    from sqlalchemy import event as sqlalchemy_event

    broker = DatabaseBroker(engine=engine, no_subscriber_policy="store")
    sources = await _retained_sources(engine, broker, 6)

    statements: list[str] = []

    def record(_conn: Any, _cursor: Any, statement: str, *_: Any) -> None:
        statements.append(statement)

    async with engine.begin() as conn:
        sqlalchemy_event.listen(engine.sync_engine, "before_cursor_execute", record)
        try:
            assert await broker._fan_out_retained(conn, sources, ["g1", "g2"]) == 12
        finally:
            sqlalchemy_event.remove(engine.sync_engine, "before_cursor_execute", record)

    ledger_selects = [
        s for s in statements if s.startswith("SELECT") and "broker_retained_delivery" in s
    ]
    clock_reads = [s for s in statements if "strftime" in s]
    assert len(ledger_selects) == 1
    assert len(clock_reads) == 1
    # One ledger SELECT, one clock read, one ledger insert, one queue insert.
    assert len(statements) == 4


async def test_retained_expiry_uses_database_clock(
    engine: Any,
    monkeypatch: Any,
) -> None:
    import modulith.adapters.db_broker as db_broker_module

    broker = DatabaseBroker(
        engine=engine,
        no_subscriber_policy="store",
        orphan_retention_seconds=60,
    )
    target = "fakeapp.orders.WidgetCreated"
    await broker.publish(target, b"payload", {"event_type": target})

    real_datetime = datetime

    class SkewedDateTime:
        fromisoformat = staticmethod(real_datetime.fromisoformat)

        @staticmethod
        def now(tz: Any = None) -> datetime:
            return real_datetime.now(tz) + timedelta(days=365)

    monkeypatch.setattr(db_broker_module, "datetime", SkewedDateTime)
    await broker.subscribe([target], "late")

    assert len(await broker.claim_batch("late", batch_size=10, consumer_name="c1")) == 1


def test_no_subscriber_and_orphan_policy_defaults() -> None:
    broker = DatabaseBroker(engine=object())

    assert broker._no_subscriber_policy == "error"
    assert broker._no_subscriber_wait_timeout_s == 30.0
    assert broker._no_subscriber_wait_poll_interval_s == 0.1
    assert broker._orphan_replay_policy == "ttl_all_groups"
    assert broker._orphan_retention_seconds == 86400.0
    assert broker._expected_consumer_groups == {}


def test_broker_schema_keeps_public_shape_and_adds_replay_tables() -> None:
    schema = broker_schema()

    assert len(schema) == 3
    metadata, _, _ = schema
    retained_message = metadata.tables["broker_retained_message"]
    retained_delivery = metadata.tables["broker_retained_delivery"]

    assert set(retained_message.c.keys()) == {
        "id",
        "target",
        "event_type",
        "payload",
        "headers",
        "created_at",
        "expires_at",
    }
    assert set(retained_delivery.c.keys()) == {
        "retained_message_id",
        "consumer_group",
        "broker_message_id",
        "delivered_at",
    }
    assert [column.name for column in retained_delivery.primary_key.columns] == [
        "retained_message_id",
        "consumer_group",
    ]


def test_payload_columns_compile_to_longblob_for_mysql_and_mariadb() -> None:
    """A payload column must hold anything publish() accepts, on every dialect.

    ``LargeBinary`` compiles to MySQL/MariaDB ``BLOB``, which caps at 65,535
    bytes — a fraction of the broker's payload limit — so a payload that passes
    publish()'s own check dies at INSERT with error 1406 ("Data too long for
    column"). The migrations that create these tables must render the same type
    as the runtime schema or the two drift apart on MySQL only.
    """
    import importlib

    from sqlalchemy.dialects.mysql import dialect as mysql_dialect
    from sqlalchemy.dialects.mysql import mariadb
    from sqlalchemy.dialects.sqlite import dialect as sqlite_dialect
    from sqlalchemy.schema import CreateTable

    metadata, _, _ = broker_schema()
    revision_0002 = importlib.import_module(
        "modulith.adapters.migrations.versions.0002_broker_message"
    )
    revision_0004 = importlib.import_module(
        "modulith.adapters.migrations.versions.0004_broker_retained_messages"
    )
    payload_tables = ("broker_message", "broker_retained_message")

    for dialect in (mysql_dialect(), mariadb.MariaDBDialect()):
        for table_name in payload_tables:
            ddl = str(CreateTable(metadata.tables[table_name]).compile(dialect=dialect))
            assert "payload LONGBLOB NOT NULL" in ddl, ddl
        assert revision_0002._PAYLOAD.compile(dialect=dialect) == "LONGBLOB"
        assert revision_0004._PAYLOAD.compile(dialect=dialect) == "LONGBLOB"

    # The variant is inert everywhere else — SQLite BLOB is already unbounded.
    for table_name in payload_tables:
        ddl = str(CreateTable(metadata.tables[table_name]).compile(dialect=sqlite_dialect()))
        assert "payload BLOB NOT NULL" in ddl, ddl


@pytest.mark.parametrize(
    ("kwargs", "option_name"),
    [
        ({"no_subscriber_policy": "drop"}, "no_subscriber_policy"),
        ({"orphan_replay_policy": "all"}, "orphan_replay_policy"),
        ({"no_subscriber_wait_timeout_seconds": 0}, "no_subscriber_wait_timeout_seconds"),
        (
            {"no_subscriber_wait_timeout_seconds": float("inf")},
            "no_subscriber_wait_timeout_seconds",
        ),
        (
            {"no_subscriber_wait_poll_interval_ms": float("nan")},
            "no_subscriber_wait_poll_interval_ms",
        ),
        ({"no_subscriber_wait_poll_interval_ms": -1}, "no_subscriber_wait_poll_interval_ms"),
        ({"orphan_retention_seconds": True}, "orphan_retention_seconds"),
        ({"orphan_retention_seconds": 0}, "orphan_retention_seconds"),
        ({"orphan_retention_seconds": 100 * 365 * 86400.0 + 1}, "orphan_retention_seconds"),
        ({"orphan_retention_seconds": 1e12}, "orphan_retention_seconds"),
    ],
)
def test_broker_rejects_invalid_policy_options(kwargs: dict[str, Any], option_name: str) -> None:
    from modulith import ConfigurationError

    with pytest.raises(ConfigurationError, match=option_name):
        DatabaseBroker(engine=object(), **kwargs)


@pytest.mark.parametrize(
    "expected_groups",
    [
        [],
        {"": ["group-a"]},
        {"target-a": []},
        {"target-a": [""]},
        {"target-a": ["group-a", 3]},
    ],
)
def test_broker_rejects_invalid_expected_consumer_groups(expected_groups: Any) -> None:
    from modulith import ConfigurationError

    with pytest.raises(ConfigurationError, match="expected_consumer_groups"):
        DatabaseBroker(engine=object(), expected_consumer_groups=expected_groups)


@pytest.mark.parametrize("key", ["", "  ", "database:", " database:  ", "database: "])
def test_broker_rejects_an_expected_consumer_groups_key_with_no_target(key: str) -> None:
    from modulith import ConfigurationError

    with pytest.raises(ConfigurationError, match="expected_consumer_groups"):
        DatabaseBroker(engine=object(), expected_consumer_groups={key: ["group-a"]})


def test_broker_normalizes_expected_consumer_groups_keys_like_consumer_targets() -> None:
    broker = DatabaseBroker(
        engine=object(),
        expected_consumer_groups={
            " orders.Placed ": ["billing"],
            "database:orders.Shipped": ["billing"],
            " database: orders.Paid ": ["billing"],
            "other:orders.Kept": ["billing"],
        },
    )

    assert broker.expected_consumer_groups == {
        "orders.Placed": ["billing"],
        "orders.Shipped": ["billing"],
        "orders.Paid": ["billing"],
        "other:orders.Kept": ["billing"],
    }


def test_broker_merges_expected_consumer_groups_keys_that_normalize_alike() -> None:
    broker = DatabaseBroker(
        engine=object(),
        expected_consumer_groups={
            "orders.Placed": ["billing", "audit"],
            "database:orders.Placed": ["audit", "shipping"],
        },
    )

    assert broker.expected_consumer_groups == {"orders.Placed": ["billing", "audit", "shipping"]}


def test_expected_consumer_groups_env_json_keys_are_normalized() -> None:
    parsed = _parse_expected_consumer_groups('{" database:orders.Placed ": ["billing"]}')

    assert parsed == {"orders.Placed": ["billing"]}


def test_expected_consumer_groups_accessor_is_a_read_only_copy() -> None:
    broker = DatabaseBroker(engine=object(), expected_consumer_groups={"orders.Placed": ["a"]})

    view = broker.expected_consumer_groups
    view["orders.Placed"].append("b")
    view["other"] = ["c"]

    assert broker.expected_consumer_groups == {"orders.Placed": ["a"]}


async def test_store_expected_groups_publish_matches_a_padded_or_scheme_qualified_key(
    engine: Any,
) -> None:
    target = "fakeapp.orders.WidgetCreated"
    broker = DatabaseBroker(
        engine=engine,
        no_subscriber_policy="store",
        orphan_replay_policy="expected_groups",
        expected_consumer_groups={f" database:{target} ": ["inventory"]},
    )

    await broker.publish(target, b"payload", {"event_type": target})

    assert len(await broker.claim_batch("inventory", batch_size=10, consumer_name="c1")) == 1


def _consumer_with_options(**options: Any) -> DatabaseConsumer:
    return DatabaseConsumer(
        broker=DatabaseBroker(engine=object()),
        bus=InMemoryEventBus(),
        serializer=JsonEventSerializer(),
        consumer_name="inventory:1",
        group="modulith-inventory",
        targets=["fakeapp.orders.WidgetCreated"],
        **options,
    )


@pytest.mark.parametrize(
    ("options", "option_name"),
    [
        ({"poll_interval_s": 0}, "poll_interval_s"),
        ({"poll_interval_s": float("inf")}, "poll_interval_s"),
        ({"poll_interval_s": True}, "poll_interval_s"),
        ({"reclaim_stale_seconds": 0}, "reclaim_stale_seconds"),
        ({"reclaim_stale_seconds": float("nan")}, "reclaim_stale_seconds"),
        ({"batch_size": 0}, "batch_size"),
        ({"batch_size": True}, "batch_size"),
        ({"batch_size": 1.0}, "batch_size"),
        ({"dispatch_concurrency": 0}, "dispatch_concurrency"),
        ({"dispatch_concurrency": True}, "dispatch_concurrency"),
        ({"dispatch_concurrency": 1.0}, "dispatch_concurrency"),
        ({"max_attempts": 0}, "max_attempts"),
        ({"max_attempts": True}, "max_attempts"),
        ({"max_attempts": 1.0}, "max_attempts"),
        ({"retention_age_seconds": 0}, "retention_age_seconds"),
        ({"retention_age_seconds": float("inf")}, "retention_age_seconds"),
        ({"retention_count": -1}, "retention_count"),
        ({"retention_count": True}, "retention_count"),
        ({"prune_interval_s": -1}, "prune_interval_s"),
        ({"prune_interval_s": float("nan")}, "prune_interval_s"),
        ({"prune_interval_s": True}, "prune_interval_s"),
    ],
)
def test_consumer_rejects_invalid_numeric_options(
    options: dict[str, Any], option_name: str
) -> None:
    from modulith import ConfigurationError

    with pytest.raises(ConfigurationError, match=option_name):
        _consumer_with_options(**options)


def test_consumer_accepts_documented_numeric_boundaries() -> None:
    consumer = _consumer_with_options(
        batch_size=1,
        dispatch_concurrency=1,
        max_attempts=1,
        retention_count=0,
        prune_interval_s=0,
    )

    assert consumer._batch_size == 1
    assert consumer._dispatch_concurrency == 1
    assert consumer._max_attempts == 1
    assert consumer._retention_count == 0
    assert consumer._prune_interval_s == 0


# ---------------------------------------------------------------------------
# Subscription upsert idempotency
# ---------------------------------------------------------------------------


async def test_subscription_upsert_is_idempotent(engine: Any) -> None:
    broker = DatabaseBroker(engine=engine)
    _, subscription, _ = broker_schema()

    await broker.subscribe(["fakeapp.orders.WidgetCreated"], "modulith-inventory")
    await broker.subscribe(["fakeapp.orders.WidgetCreated"], "modulith-inventory")  # restart
    await broker.subscribe(["fakeapp.orders.WidgetCreated"], "modulith-inventory")  # restart again

    assert await _row_count(engine, table=subscription) == 1  # never duplicated


def test_mariadb_subscription_upsert_compiles_idempotent_statement() -> None:
    """MariaDB subscriptions must update an existing composite-key row."""
    from sqlalchemy.dialects.mysql import mariadb

    dialect = mariadb.MariaDBDialect()
    broker = DatabaseBroker(engine=SimpleNamespace(dialect=dialect))
    _, subscription, _ = broker_schema()
    rows = [
        {
            "target": "fakeapp.orders.WidgetCreated",
            "consumer_group": "modulith-inventory",
            "updated_at": datetime.now(UTC),
        }
    ]

    statement = broker._upsert_subscription(subscription, rows)
    sql = str(statement.compile(dialect=dialect))

    assert "ON DUPLICATE KEY UPDATE" in sql


# ---------------------------------------------------------------------------
# Claim -> dispatch -> ack, end to end through the real consumer loop
# ---------------------------------------------------------------------------


async def test_claim_dispatch_ack_delivers_event_and_deletes_row(engine: Any) -> None:
    delivered: list[str] = []

    async def handler(evt: WidgetCreated) -> None:
        delivered.append(evt.name)

    bus = InMemoryEventBus()
    bus.register(WidgetCreated, handler)
    serializer = JsonEventSerializer(allowed_event_types=[WidgetCreated])

    broker = DatabaseBroker(engine=engine)  # default completion_mode="delete"
    target = f"{WidgetCreated.__module__}.{WidgetCreated.__qualname__}"
    consumer = DatabaseConsumer(
        broker=broker,
        bus=bus,
        serializer=serializer,
        consumer_name="inventory:1",
        group="modulith-inventory",
        targets=[target],
        poll_interval_s=0.01,
    )
    await consumer.start()
    try:
        payload = serializer.serialize(WidgetCreated(name="w1"))
        await broker.publish(target, payload, {"event_type": target})

        await _until_async(lambda: _delivered(delivered))
        assert delivered == ["w1"]
        await _until_async(lambda: _zero_rows(engine))  # deleted on completion
    finally:
        await consumer.stop()


async def _delivered(delivered: list[str]) -> bool:
    return delivered == ["w1"]


async def _zero_rows(engine: Any) -> bool:
    return await _row_count(engine) == 0


async def test_completion_mode_mark_keeps_row_marked_done(engine: Any) -> None:
    delivered: list[str] = []

    async def handler(evt: WidgetCreated) -> None:
        delivered.append(evt.name)

    bus = InMemoryEventBus()
    bus.register(WidgetCreated, handler)
    serializer = JsonEventSerializer(allowed_event_types=[WidgetCreated])

    broker = DatabaseBroker(engine=engine, completion_mode="mark")
    target = f"{WidgetCreated.__module__}.{WidgetCreated.__qualname__}"
    consumer = DatabaseConsumer(
        broker=broker,
        bus=bus,
        serializer=serializer,
        consumer_name="inventory:1",
        group="modulith-inventory",
        targets=[target],
        poll_interval_s=0.01,
    )
    await consumer.start()
    try:
        payload = serializer.serialize(WidgetCreated(name="w2"))
        await broker.publish(target, payload, {"event_type": target})

        async def _done() -> bool:
            statuses = await _fetch_statuses(engine)
            return statuses == ["done"]

        await _until_async(_done)
        assert delivered == ["w2"]
    finally:
        await consumer.stop()


# ---------------------------------------------------------------------------
# Claim-once semantics
# ---------------------------------------------------------------------------


async def test_claimed_row_not_redelivered_to_second_claim_same_group(engine: Any) -> None:
    broker = DatabaseBroker(engine=engine)
    target = "fakeapp.orders.WidgetCreated"
    await broker.subscribe([target], "modulith-inventory")
    serializer = JsonEventSerializer()
    payload = serializer.serialize(WidgetCreated(name="w1"))
    await broker.publish(target, payload, {"event_type": target})

    first = await broker.claim_batch("modulith-inventory", batch_size=10, consumer_name="c1")
    second = await broker.claim_batch("modulith-inventory", batch_size=10, consumer_name="c2")

    assert len(first) == 1
    assert second == []  # already claimed — not pending anymore


# ---------------------------------------------------------------------------
# Claim renewal (in-flight heartbeat): batch size decoupled from the reclaim
# window. Owner-guarded like ack/fail; renewal keeps a slow batch from being
# reclaimed and double-dispatched by a peer.
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("shared_engine", [False, True])
async def test_concurrent_dispatch_starts_on_injected_sqlite_static_pool(
    shared_engine: bool,
) -> None:
    engine = create_async_engine("sqlite+aiosqlite:///:memory:", poolclass=StaticPool)
    try:
        broker = DatabaseBroker(engine=engine)
        peer = DatabaseBroker(engine=engine) if shared_engine else broker
        await broker.subscribe(["A"], "g")
        for _ in range(2):
            await broker.publish("A", b"{}", {"event_type": "A"})
        rows = await broker.claim_batch("g", batch_size=2, consumer_name="worker")
        assert len(rows) == 2
        starts = await asyncio.gather(
            *(
                owner.renew_claims([row["id"]], consumer_name="worker", start_dispatch=True)
                for owner, row in zip((broker, peer), rows, strict=True)
            ),
            return_exceptions=True,
        )
        assert starts == [1, 1]
        ids = [row["id"] for row in rows]
        assert await broker.release_claims(ids, consumer_name="worker") == 0
        assert await broker.renew_claims(ids, consumer_name="worker") == 2
    finally:
        await engine.dispose()


async def test_renew_claims_is_owner_guarded(engine: Any) -> None:
    """Only the claiming consumer can extend its own claims; a peer's renewal
    is a no-op (returns 0), exactly like the ack/fail owner-guards."""
    broker = DatabaseBroker(engine=engine)
    target = "fakeapp.orders.WidgetCreated"
    await broker.subscribe([target], "modulith-inventory")
    await broker.publish(target, b"{}", {"event_type": target})

    rows = await broker.claim_batch("modulith-inventory", batch_size=10, consumer_name="c1")
    assert len(rows) == 1
    ids = [rows[0]["id"]]

    assert await broker.renew_claims(ids, consumer_name="c2") == 0  # not the owner
    assert await broker.renew_claims(ids, consumer_name="c1") == 1  # owner extends
    assert await broker.renew_claims([], consumer_name="c1") == 0  # empty = no-op


@pytest.mark.parametrize(
    ("dialect", "clock"),
    [
        ("postgresql", "clock_timestamp()"),
        ("mysql", "UTC_TIMESTAMP(6)"),
        ("mariadb", "UTC_TIMESTAMP(6)"),
    ],
)
async def test_server_renewal_locks_the_rows_before_reading_the_clock(
    dialect: str, clock: str
) -> None:
    statements: list[str] = []

    async def execute(statement: Any) -> Any:
        statements.append(str(statement))
        return SimpleNamespace(rowcount=1)

    @contextlib.asynccontextmanager
    async def begin() -> AsyncIterator[Any]:
        yield SimpleNamespace(execute=execute)

    broker = DatabaseBroker(
        engine=SimpleNamespace(dialect=SimpleNamespace(name=dialect), begin=begin)
    )
    assert await broker.renew_claims(["r1"], consumer_name="a", start_dispatch=True) == 1
    lock, renewal = statements
    assert "FOR UPDATE" in lock
    assert clock in renewal
    assert all("claimed_by" in stmt and "status" in stmt for stmt in statements)


async def test_release_claims_hands_an_unstarted_claim_to_a_peer_at_once(engine: Any) -> None:
    broker = DatabaseBroker(engine=engine)
    await broker._ensure_schema()
    await _insert_ex(engine, id="r1", status="pending")
    await broker.claim_batch("g", batch_size=10, consumer_name="c0")

    assert await broker.release_claims(["r1"], consumer_name="c0") == 1
    peer = await broker.claim_batch(
        "g", batch_size=10, consumer_name="c1", reclaim_stale_seconds=3600.0
    )

    assert [(row["id"], row["attempts"]) for row in peer] == [("r1", 0)]


async def test_release_claims_leaves_started_and_foreign_claims_alone(engine: Any) -> None:
    """A row whose listener started keeps its claim, so its stale reclaim still
    charges the attempt; a consumer cannot release a peer's claim."""
    broker = DatabaseBroker(engine=engine)
    await broker._ensure_schema()
    await _insert_ex(engine, id="started", status="pending")
    await _insert_ex(engine, id="unstarted", status="pending")
    await broker.claim_batch("g", batch_size=10, consumer_name="c0")
    await broker.renew_claims(["started"], consumer_name="c0", start_dispatch=True)

    assert await broker.release_claims(["unstarted"], consumer_name="c1") == 0
    assert await broker.release_claims(["started", "unstarted"], consumer_name="c0") == 1
    assert await broker.release_claims([], consumer_name="c0") == 0

    assert await _fetch_row(engine, "started") == ("claimed", 0, "c0")
    assert await _fetch_row(engine, "unstarted") == ("pending", 0, None)


async def test_renewed_claim_is_not_reclaimed_by_peer(engine: Any) -> None:
    """A renewal re-stamps claimed_at to server-now, so a peer claiming with a
    stale window that WOULD have reclaimed the original claim gets nothing."""
    broker = DatabaseBroker(engine=engine)
    target = "fakeapp.orders.WidgetCreated"
    await broker.subscribe([target], "modulith-inventory")
    await broker.publish(target, b"{}", {"event_type": target})

    first = await broker.claim_batch(
        "modulith-inventory", batch_size=10, consumer_name="c1", reclaim_stale_seconds=100.0
    )
    assert len(first) == 1

    # Age the claim two hours past the peer's 60s window, then renew it. The
    # renewal stamp goes stale for the peer only once the window has passed,
    # so a stamp written into the past leaves the runner a full minute between
    # renewing and the peer's claim, where sleeping past a short window left
    # it the window alone.
    from sqlalchemy import update

    _, _, message = broker_schema()
    long_ago = datetime.now(UTC) - timedelta(hours=2)
    async with engine.begin() as conn:
        await conn.execute(
            update(message).where(message.c.id == first[0]["id"]).values(claimed_at=long_ago)
        )
    assert await broker.renew_claims([first[0]["id"]], consumer_name="c1") == 1

    # The peer's cutoff (now - 60s) predates the renewal stamp (~now), so the
    # row is NOT handed out — without the renewal this claim would win (see
    # test_orphaned_claim_is_reclaimed_after_visibility_timeout).
    stolen = await broker.claim_batch(
        "modulith-inventory", batch_size=10, consumer_name="c2", reclaim_stale_seconds=60.0
    )
    assert stolen == []


async def test_heartbeat_keeps_slow_batch_from_peer_reclaim(engine: Any) -> None:
    """End to end through the consumer loop: a listener slower than the
    reclaim window does NOT get its row stolen (and double-dispatched),
    because the batch heartbeat renews the claim at reclaim/3 cadence."""
    delivered: list[str] = []
    release = asyncio.Event()
    handler_started = asyncio.Event()

    async def slow_handler(evt: WidgetCreated) -> None:
        handler_started.set()
        await asyncio.wait_for(release.wait(), timeout=60.0)
        delivered.append(evt.name)

    bus = InMemoryEventBus()
    bus.register(WidgetCreated, slow_handler)
    serializer = JsonEventSerializer(allowed_event_types=[WidgetCreated])

    broker = DatabaseBroker(engine=engine)
    target = f"{WidgetCreated.__module__}.{WidgetCreated.__qualname__}"
    consumer = DatabaseConsumer(
        broker=broker,
        bus=bus,
        serializer=serializer,
        consumer_name="inventory:1",
        group="modulith-inventory",
        targets=[target],
        poll_interval_s=0.01,
        reclaim_stale_seconds=1.0,  # heartbeat ticks every ~0.33s
    )
    await consumer.start()
    try:
        payload = serializer.serialize(WidgetCreated(name="w1"))
        await broker.publish(target, payload, {"event_type": target})

        # Wait until THIS consumer owns the row and is dispatching, then hold
        # past the reclaim window. Without handler_started a late claim could
        # still look fresh even with no heartbeat.
        await asyncio.wait_for(handler_started.wait(), timeout=60.0)
        await asyncio.sleep(1.5)
        stolen = await broker.claim_batch(
            "modulith-inventory",
            batch_size=10,
            consumer_name="peer",
            reclaim_stale_seconds=1.0,
        )
        assert stolen == []  # never reclaimed mid-dispatch

        release.set()
        await _until_async(lambda: _delivered(delivered))
        assert delivered == ["w1"]  # exactly once — no duplicate dispatch
        await _until_async(lambda: _zero_rows(engine))  # acked + deleted
    finally:
        release.set()
        await consumer.stop()


async def test_lease_cap_releases_rows_of_wedged_listener(engine: Any) -> None:
    """A listener that never returns must NOT pin its rows forever: after
    ``_MAX_LEASE_EXTENSION_FACTOR`` reclaim windows the heartbeat stops, the
    claim goes stale, and a peer reclaims the row (at-least-once liveness).
    Lower-bound timing only — a slow runner just waits longer."""
    wedged = asyncio.Event()  # never set — the listener hangs forever
    handler_started = asyncio.Event()

    async def wedged_handler(evt: WidgetCreated) -> None:
        handler_started.set()
        await wedged.wait()

    bus = InMemoryEventBus()
    bus.register(WidgetCreated, wedged_handler)
    serializer = JsonEventSerializer(allowed_event_types=[WidgetCreated])

    broker = DatabaseBroker(engine=engine)
    target = f"{WidgetCreated.__module__}.{WidgetCreated.__qualname__}"
    consumer = DatabaseConsumer(
        broker=broker,
        bus=bus,
        serializer=serializer,
        consumer_name="inventory:1",
        group="modulith-inventory",
        targets=[target],
        poll_interval_s=0.01,
        reclaim_stale_seconds=0.1,  # cap = 10 x 0.1s = ~1s of renewal
        # The wedged listener holds the only slot, so this consumer stops
        # claiming and the reclaim is left to the peer.
        dispatch_concurrency=1,
    )
    await consumer.start()
    try:
        payload = serializer.serialize(WidgetCreated(name="w1"))
        await broker.publish(target, payload, {"event_type": target})

        # Prove the original consumer claimed and entered the handler before
        # any peer reclaim — otherwise the peer could win the first claim.
        await asyncio.wait_for(handler_started.wait(), timeout=60.0)
        early = await broker.claim_batch(
            "modulith-inventory",
            batch_size=10,
            consumer_name="peer",
            reclaim_stale_seconds=0.1,
        )
        assert early == []  # still owned + renewed

        async def _peer_reclaims() -> bool:
            rows = await broker.claim_batch(
                "modulith-inventory",
                batch_size=10,
                consumer_name="peer",
                reclaim_stale_seconds=0.1,
            )
            return len(rows) == 1

        # Renewal keeps the row for ~1s (the cap), then stops; once the claim
        # ages past 0.1s the peer wins.
        await _until_async(_peer_reclaims, interval=0.1)
    finally:
        wedged.set()
        await consumer.stop()


async def test_dispatch_concurrency_fans_out_within_batch(engine: Any) -> None:
    """With dispatch_concurrency=2 and four rows, at most two handlers run at
    once and all four eventually complete — proves both the fan-out and the
    semaphore ceiling (concurrency=4 with four rows would not catch a missing
    semaphore)."""
    started = 0
    max_inflight = 0
    gate = asyncio.Event()
    delivered: list[str] = []

    async def gated_handler(evt: WidgetCreated) -> None:
        nonlocal started, max_inflight
        started += 1
        max_inflight = max(max_inflight, started)
        await asyncio.wait_for(gate.wait(), timeout=60.0)
        started -= 1
        delivered.append(evt.name)

    bus = InMemoryEventBus()
    bus.register(WidgetCreated, gated_handler)
    serializer = JsonEventSerializer(allowed_event_types=[WidgetCreated])

    broker = DatabaseBroker(engine=engine)
    target = f"{WidgetCreated.__module__}.{WidgetCreated.__qualname__}"
    consumer = DatabaseConsumer(
        broker=broker,
        bus=bus,
        serializer=serializer,
        consumer_name="inventory:1",
        group="modulith-inventory",
        targets=[target],
        poll_interval_s=0.01,
        batch_size=10,
        dispatch_concurrency=2,
    )
    await broker.subscribe([target], "modulith-inventory")
    for i in range(4):
        payload = serializer.serialize(WidgetCreated(name=f"w{i}"))
        await broker.publish(target, payload, {"event_type": target})

    await consumer.start()
    try:
        # Wait until the concurrency ceiling is visibly hit.
        async def _ceiling_hit() -> bool:
            return max_inflight >= 2

        await _until_async(_ceiling_hit)
        assert max_inflight == 2
        gate.set()

        async def _all_delivered() -> bool:
            return sorted(delivered) == ["w0", "w1", "w2", "w3"]

        await _until_async(_all_delivered)
        await _until_async(lambda: _zero_rows(engine))
    finally:
        gate.set()
        await consumer.stop()


async def test_stop_mid_batch_hands_the_rows_it_never_started_to_a_peer_at_once(
    engine: Any,
) -> None:
    """Rows a stop keeps from their listeners are released uncharged, so a peer
    claims them now instead of after ``reclaim_stale_seconds``."""
    running, finish = asyncio.Event(), asyncio.Event()
    delivered: list[str] = []

    async def handler(evt: WidgetCreated) -> None:
        running.set()
        await finish.wait()
        delivered.append(evt.name)

    bus = InMemoryEventBus()
    bus.register(WidgetCreated, handler)
    serializer = JsonEventSerializer(allowed_event_types=[WidgetCreated])
    broker = DatabaseBroker(engine=engine)
    target = f"{WidgetCreated.__module__}.{WidgetCreated.__qualname__}"
    consumer = DatabaseConsumer(
        broker=broker,
        bus=bus,
        serializer=serializer,
        consumer_name="inventory:1",
        group="modulith-inventory",
        targets=[target],
        poll_interval_s=0.01,
        batch_size=10,
        dispatch_concurrency=1,
    )
    await broker.subscribe([target], "modulith-inventory")
    for i in range(3):
        payload = serializer.serialize(WidgetCreated(name=f"w{i}"))
        await broker.publish(target, payload, {"event_type": target})

    await consumer.start()
    try:
        await asyncio.wait_for(running.wait(), timeout=60.0)
        stop_task = asyncio.create_task(consumer.stop())

        async def _stopping() -> bool:
            return consumer._stopping

        await _until_async(_stopping)
        finish.set()
        await asyncio.wait_for(stop_task, timeout=5.0)
    finally:
        finish.set()
        await consumer.stop()

    peer = await broker.claim_batch(
        "modulith-inventory",
        batch_size=10,
        consumer_name="inventory:2",
        reclaim_stale_seconds=3600.0,
    )
    released = [serializer.deserialize(row["payload"], row["event_type"]).name for row in peer]
    assert len(delivered) == 1
    assert sorted(delivered + released) == ["w0", "w1", "w2"]
    assert [row["attempts"] for row in peer] == [0, 0]


async def _stop_consumer_mid_listener(
    engine: Any, *, consumer_name: str, reclaim_stale_seconds: float, run_s: float
) -> None:
    """Start a consumer whose listener never returns, let it run ``run_s``, then stop it."""
    running = asyncio.Event()

    async def handler(evt: WidgetCreated) -> None:
        running.set()
        await asyncio.sleep(3600)

    bus = InMemoryEventBus()
    bus.register(WidgetCreated, handler)
    consumer = DatabaseConsumer(
        broker=DatabaseBroker(engine=engine),
        bus=bus,
        serializer=JsonEventSerializer(allowed_event_types=[WidgetCreated]),
        consumer_name=consumer_name,
        group="modulith-inventory",
        targets=[f"{WidgetCreated.__module__}.{WidgetCreated.__qualname__}"],
        poll_interval_s=0.01,
        batch_size=1,
        # One slot, held by the hung listener, so the consumer claims nothing
        # until the stop and never reclaims the row itself.
        dispatch_concurrency=1,
        max_attempts=3,
        reclaim_stale_seconds=reclaim_stale_seconds,
    )
    await consumer.start()
    try:
        await asyncio.wait_for(running.wait(), timeout=60.0)
        await asyncio.sleep(run_s)
    finally:
        await consumer.stop()


async def _publish_one_widget(engine: Any) -> str:
    broker = DatabaseBroker(engine=engine)
    target = f"{WidgetCreated.__module__}.{WidgetCreated.__qualname__}"
    await broker.subscribe([target], "modulith-inventory")
    payload = JsonEventSerializer().serialize(WidgetCreated(name="w1"))
    await broker.publish(target, payload, {"event_type": target})
    (row_id,) = await _all_ids(engine)
    return row_id


async def test_graceful_stops_of_a_running_listener_never_charge_its_row_an_attempt(
    engine: Any,
) -> None:
    """A stop cancels a healthy listener; that is no listener failure. Three
    restarts must not spend the row's three attempts, and a peer claims the row
    at once instead of after ``reclaim_stale_seconds``."""
    row_id = await _publish_one_widget(engine)

    for stop in range(1, 4):
        await _stop_consumer_mid_listener(
            engine, consumer_name=f"inventory:{stop}", reclaim_stale_seconds=0.6, run_s=0.0
        )
        _, attempts, _ = await _fetch_row(engine, row_id)
        assert attempts == 0, f"stop {stop} charged an attempt"

    peer = await DatabaseBroker(engine=engine).claim_batch(
        "modulith-inventory", batch_size=10, consumer_name="peer", reclaim_stale_seconds=3600.0
    )
    assert [(row["id"], row["attempts"]) for row in peer] == [(row_id, 0)]


async def test_graceful_stop_after_the_stuck_dispatch_threshold_still_charges_the_row(
    engine: Any,
) -> None:
    """A listener that ran past ``reclaim_stale_seconds * 10`` is hung, not
    healthy: its row stays claimed so the reclaim charges it, and a listener
    that hangs on every delivery still ends dead-lettered."""
    row_id = await _publish_one_widget(engine)

    await _stop_consumer_mid_listener(
        engine, consumer_name="inventory:1", reclaim_stale_seconds=0.05, run_s=0.6
    )

    assert tuple(await _fetch_row(engine, row_id)) == ("claimed", 0, "inventory:1")
    peer = await DatabaseBroker(engine=engine).claim_batch(
        "modulith-inventory", batch_size=10, consumer_name="peer", reclaim_stale_seconds=0.0
    )
    assert peer == []
    assert tuple(await _fetch_row(engine, row_id)) == ("pending", 1, None)


async def test_release_interrupted_claims_hands_back_started_claims_it_owns(engine: Any) -> None:
    from sqlalchemy import select

    broker = DatabaseBroker(engine=engine)
    await broker._ensure_schema()
    await _insert_ex(
        engine, id="mine", status="claimed", attempts=1, claimed_by="c0", dispatch_started=True
    )
    await _insert_ex(engine, id="foreign", status="claimed", claimed_by="c1", dispatch_started=True)
    await _insert_ex(engine, id="pending", status="pending")

    released = await broker.release_interrupted_claims(
        ["mine", "foreign", "pending"], consumer_name="c0"
    )

    assert released == 1
    assert await broker.release_interrupted_claims([], consumer_name="c0") == 0
    assert tuple(await _fetch_row(engine, "mine")) == ("pending", 1, None)
    assert tuple(await _fetch_row(engine, "foreign")) == ("claimed", 0, "c1")
    _, _, message = broker_schema()
    async with engine.connect() as conn:
        started = (
            await conn.execute(select(message.c.dispatch_started).where(message.c.id == "mine"))
        ).scalar_one()
    assert started is False


async def test_orphaned_claim_is_reclaimed_after_visibility_timeout(engine: Any) -> None:
    """A row claimed but never ack'd (consumer crashed mid-dispatch) must be
    reclaimed once its claim goes stale — otherwise it is lost forever, breaking
    the at-least-once guarantee. Within the window it stays claimed; past it, the
    next claim picks the SAME row up again."""
    broker = DatabaseBroker(engine=engine)
    target = "fakeapp.orders.WidgetCreated"
    await broker.subscribe([target], "modulith-inventory")
    serializer = JsonEventSerializer()
    payload = serializer.serialize(WidgetCreated(name="w1"))
    await broker.publish(target, payload, {"event_type": target})

    # Consumer c1 claims but "crashes" before ack — the row is now 'claimed'.
    first = await broker.claim_batch(
        "modulith-inventory", batch_size=10, consumer_name="c1", reclaim_stale_seconds=100.0
    )
    assert len(first) == 1

    # Still within the reclaim window: not handed out again.
    within = await broker.claim_batch(
        "modulith-inventory", batch_size=10, consumer_name="c2", reclaim_stale_seconds=100.0
    )
    assert within == []

    # Past the window: the orphaned row is reclaimed (same id) by another
    # consumer. Generous margin (0.2s slept vs a 0.02s stale window = 10x) so a
    # slow/loaded runner can't make this race — there is no upper bound on the
    # elapsed time, only a lower one.
    await asyncio.sleep(0.2)
    reclaimed = await broker.claim_batch(
        "modulith-inventory", batch_size=10, consumer_name="c2", reclaim_stale_seconds=0.02
    )
    assert len(reclaimed) == 1
    assert reclaimed[0]["id"] == first[0]["id"]


async def test_two_consumers_of_one_group_on_one_sqlite_file_never_claim_the_same_row(
    tmp_path: Path,
) -> None:
    """SQLite has no row locks, so the claim's SELECT and its UPDATEs must run
    in one write transaction; otherwise both consumers read the same pending
    rows before either marks them claimed (6 to 8 of 8 rounds duplicated)."""
    url = f"sqlite+aiosqlite:///{tmp_path / 'claim-race.db'}"
    target = "fakeapp.orders.WidgetCreated"
    rounds, backlog = 8, 100
    groups = [f"g{i}" for i in range(rounds)]
    first, second = DatabaseBroker(url=url), DatabaseBroker(url=url)
    try:
        for group in groups:
            await first.subscribe([target], group)
        for i in range(backlog):
            await first.publish(target, f"p{i}".encode(), {"event_type": target})

        for group in groups:
            rows_a, rows_b = await asyncio.gather(
                first.claim_batch(group, batch_size=backlog, consumer_name="c1"),
                second.claim_batch(group, batch_size=backlog, consumer_name="c2"),
            )
            ids_a = {row["id"] for row in rows_a}
            ids_b = {row["id"] for row in rows_b}
            assert ids_a.isdisjoint(ids_b), group
            assert len(ids_a) + len(ids_b) == backlog, group
    finally:
        await asyncio.gather(first.close(), second.close(), return_exceptions=True)


async def test_sqlite_claim_orders_a_stale_claim_ahead_of_newer_pending_rows(
    engine: Any,
) -> None:
    """Off MySQL a claim is one select ordered by ``available_at``, so an
    orphaned claim older than a full batch of pending rows is reclaimed in
    that batch instead of waiting for the backlog to drain."""
    broker = DatabaseBroker(engine=engine)
    await broker._ensure_schema()
    from sqlalchemy import update

    _, _, message = broker_schema()
    await _insert_ex(engine, id="stale", status="claimed", claimed_by="crashed")
    for i in range(5):
        await _insert_ex(engine, id=f"p{i}", status="pending")
    long_ago = datetime.now(UTC) - timedelta(hours=2)
    async with engine.begin() as conn:
        await conn.execute(
            update(message)
            .where(message.c.id == "stale")
            .values(available_at=long_ago, claimed_at=long_ago)
        )

    rows = await broker.claim_batch(
        "g", batch_size=5, consumer_name="c1", reclaim_stale_seconds=60.0
    )

    assert "stale" in {r["id"] for r in rows}
    assert len(rows) == 5


async def _row_times(engine: Any, row_id: str) -> Any:
    from sqlalchemy import select

    _, _, message = broker_schema()
    async with engine.connect() as conn:
        return (await conn.execute(select(message).where(message.c.id == row_id))).one()


async def test_failed_row_stays_unclaimable_until_its_backoff_has_passed(engine: Any) -> None:
    """``fail`` pushes ``available_at`` into the future; ``claim_batch`` must not
    hand the row out before the claim's own clock reaches it, and must once it
    has. Attempt 5 backs off 16 hours, which no stall of the test outlasts;
    moving ``available_at`` back by that much stands for waiting it out."""
    from sqlalchemy import update

    backoff = timedelta(hours=16)
    broker = DatabaseBroker(
        engine=engine,
        retry_backoff_base_seconds=3600,
        retry_backoff_cap_seconds=backoff.total_seconds(),
    )
    await broker._ensure_schema()
    await _insert_ex(engine, id="r1", status="claimed", attempts=4, claimed_by="c1")

    # SQLite's clock, which stamps the row, keeps milliseconds.
    before = datetime.now(UTC) - timedelta(milliseconds=1)
    await broker.fail("r1", "boom", consumer_name="c1", max_attempts=100)
    after = datetime.now(UTC)
    row = await _row_times(engine, "r1")
    assert row.status == "pending" and row.attempts == 5
    available_at = row.available_at.replace(tzinfo=UTC)
    assert before + backoff <= available_at <= after + backoff  # 3600 s * 2 ** (5 - 1)

    assert await broker.claim_batch("g", batch_size=10, consumer_name="c2") == []

    _, _, message = broker_schema()
    async with engine.begin() as conn:
        await conn.execute(
            update(message).where(message.c.id == "r1").values(available_at=available_at - backoff)
        )
    claimed = await broker.claim_batch("g", batch_size=10, consumer_name="c2")
    assert [r["id"] for r in claimed] == ["r1"]
    claimed_at = (await _row_times(engine, "r1")).claimed_at.replace(tzinfo=UTC)
    assert claimed_at >= available_at - backoff


async def test_reclaim_of_a_started_dispatch_counts_as_a_delivery_attempt(engine: Any) -> None:
    """A consumer that dies (or wedges) after handing a row to its listener
    and before ack never reaches ``fail()``, so the reclaim itself has to burn
    an attempt — otherwise the row is handed out forever with ``attempts``
    frozen at 0 and never reaches the dead-letter cap. The charged row waits
    out the failure backoff, and the charge lands once per started dispatch:
    reclaiming again without a new start is free."""
    broker = DatabaseBroker(engine=engine)
    await broker._ensure_schema()
    await _insert_ex(engine, id="r1", status="pending")
    await broker.claim_batch("g", batch_size=10, consumer_name="c0")
    assert await broker.renew_claims(["r1"], consumer_name="c0", start_dispatch=True) == 1

    reclaimed = await broker.claim_batch(
        "g", batch_size=10, consumer_name="c1", reclaim_stale_seconds=0.0
    )
    assert reclaimed == []
    assert await _fetch_row(engine, "r1") == ("pending", 1, None)
    await asyncio.sleep(0.1)
    retried = await broker.claim_batch("g", batch_size=10, consumer_name="c1")
    again = await broker.claim_batch(
        "g", batch_size=10, consumer_name="c2", reclaim_stale_seconds=0.0
    )

    assert [(row["id"], row["attempts"]) for row in retried] == [("r1", 1)]
    assert [row["attempts"] for row in again] == [1]
    assert await _fetch_row(engine, "r1") == ("claimed", 1, "c2")


async def test_reclaim_of_a_never_started_row_keeps_its_retry_budget(engine: Any) -> None:
    """A row claimed in a batch whose listener never started — only the
    consumer's heartbeat renewed it — did not fail a delivery, so a reclaim
    must not charge it an attempt."""
    broker = DatabaseBroker(engine=engine)
    await broker._ensure_schema()
    await _insert_ex(engine, id="q1", status="pending")
    await broker.claim_batch("g", batch_size=10, consumer_name="c0")
    assert await broker.renew_claims(["q1"], consumer_name="c0") == 1

    reclaimed = await broker.claim_batch(
        "g", batch_size=10, consumer_name="c1", reclaim_stale_seconds=0.0, max_attempts=1
    )

    assert [(row["id"], row["attempts"]) for row in reclaimed] == [("q1", 0)]
    assert await _fetch_row(engine, "q1") == ("claimed", 0, "c1")


async def test_failure_after_a_started_dispatch_counts_once(engine: Any) -> None:
    """``fail()`` owns the charge for a dispatch that reported its failure:
    the started mark must not add a second attempt at the next claim."""
    broker = DatabaseBroker(engine=engine)
    await broker._ensure_schema()
    await _insert_ex(engine, id="x1", status="pending")
    await broker.claim_batch("g", batch_size=10, consumer_name="c0")
    await broker.renew_claims(["x1"], consumer_name="c0", start_dispatch=True)
    await broker.fail("x1", "boom", consumer_name="c0", max_attempts=5)
    assert await _fetch_row(engine, "x1") == ("pending", 1, None)

    from sqlalchemy import update

    _, _, message = broker_schema()
    async with engine.begin() as conn:
        await conn.execute(
            update(message)
            .where(message.c.id == "x1")
            .values(available_at=datetime.now(UTC) - timedelta(seconds=1))
        )
    rows = await broker.claim_batch("g", batch_size=10, consumer_name="c1")
    reclaimed = await broker.claim_batch(
        "g", batch_size=10, consumer_name="c2", reclaim_stale_seconds=0.0
    )

    assert [row["attempts"] for row in rows] == [1]
    assert [row["attempts"] for row in reclaimed] == [1]
    assert await _fetch_row(engine, "x1") == ("claimed", 1, "c2")


async def test_fresh_claim_does_not_count_as_a_delivery_attempt(engine: Any) -> None:
    """Only a reclaim burns an attempt: a first delivery of a pending row must
    leave the retry budget untouched."""
    broker = DatabaseBroker(engine=engine)
    await broker._ensure_schema()
    await _insert_ex(engine, id="f1", status="pending")

    claimed = await broker.claim_batch(
        "g", batch_size=10, consumer_name="c1", reclaim_stale_seconds=0.0
    )

    assert [row["id"] for row in claimed] == ["f1"]
    assert await _fetch_row(engine, "f1") == ("claimed", 0, "c1")


async def test_reclaim_dead_letters_the_row_that_burned_its_last_attempt(engine: Any) -> None:
    """A row whose reclaim exhausts ``max_attempts`` must be dead-lettered at
    claim time and withheld from the batch — nothing on the crash/wedge path
    ever calls ``fail()`` to apply the cap for it."""
    broker = DatabaseBroker(engine=engine)
    await broker._ensure_schema()
    await _insert_ex(
        engine, id="p1", status="claimed", attempts=4, claimed_by="c0", dispatch_started=True
    )
    await _insert_ex(engine, id="ok", status="pending")

    rows = await broker.claim_batch(
        "g", batch_size=10, consumer_name="c1", reclaim_stale_seconds=0.0, max_attempts=5
    )

    assert [row["id"] for row in rows] == ["ok"]
    assert await _fetch_row(engine, "p1") == ("dead", 5, None)


async def test_wedging_row_does_not_dead_letter_the_rows_claimed_behind_it(
    engine: Any,
) -> None:
    """A consumer restarted repeatedly while one listener wedges must spend
    attempts only on that row. The rows queued behind it in the same batch
    never reached their listener, so they must be delivered, not
    dead-lettered alongside it."""
    max_attempts = 3
    wedged = asyncio.Event()
    delivered: list[str] = []

    async def handler(evt: WidgetCreated) -> None:
        if evt.name == "poison":
            wedged.set()
            await asyncio.Event().wait()
        delivered.append(evt.name)

    bus = InMemoryEventBus()
    bus.register(WidgetCreated, handler)
    serializer = JsonEventSerializer(allowed_event_types=[WidgetCreated])
    broker = DatabaseBroker(engine=engine)
    target = f"{WidgetCreated.__module__}.{WidgetCreated.__qualname__}"
    await broker.subscribe([target], "modulith-inventory")
    await broker.publish(
        target, serializer.serialize(WidgetCreated(name="poison")), {"event_type": target}
    )
    (poison_id,) = await _all_ids(engine)
    benign = [f"b{index}" for index in range(4)]
    for name in benign:
        await asyncio.sleep(0.01)
        await broker.publish(
            target, serializer.serialize(WidgetCreated(name=name)), {"event_type": target}
        )

    def incarnation() -> DatabaseConsumer:
        return DatabaseConsumer(
            broker=broker,
            bus=bus,
            serializer=serializer,
            consumer_name="inventory:1",
            group="modulith-inventory",
            targets=[target],
            poll_interval_s=0.01,
            batch_size=10,
            dispatch_concurrency=1,
            max_attempts=max_attempts,
            # The 10 x 0.05s renew deadline must stay well under
            # PollingConsumer._stop_drain_grace_s, so every stop charges the
            # wedged row; asyncio may end that grace one clock tick early.
            reclaim_stale_seconds=0.05,
        )

    for _ in range(max_attempts):
        wedged.clear()
        consumer = incarnation()
        await consumer.start()
        try:
            await asyncio.wait_for(wedged.wait(), timeout=60.0)
        finally:
            await consumer.stop()
        await asyncio.sleep(0.15)

    consumer = incarnation()
    await consumer.start()
    try:
        await _until_async(lambda: _only_dead_row_left(engine))
    except AssertionError:
        pass
    finally:
        await consumer.stop()

    assert sorted(delivered) == benign
    assert await _fetch_statuses(engine) == ["dead"]
    assert await _fetch_row(engine, poison_id) == ("dead", max_attempts, None)


async def test_bootstrap_adds_dispatch_started_to_an_older_message_table(engine: Any) -> None:
    """A database the broker bootstrapped before ``dispatch_started`` existed
    keeps its ``broker_message`` table, which ``create_all`` never alters;
    the next bootstrap must add the column, or every claim fails."""
    from sqlalchemy import text

    await DatabaseBroker(engine=engine)._ensure_schema()
    async with engine.begin() as conn:
        await conn.execute(text("ALTER TABLE broker_message DROP COLUMN dispatch_started"))
    async with engine.begin() as conn:
        await conn.execute(
            text(
                "INSERT INTO broker_message (id, target, consumer_group, event_type, "
                "payload, status, attempts, available_at, created_at) VALUES "
                "('old', 'A', 'g', 'e', x'7b7d', 'pending', 0, :now, :now)"
            ),
            {"now": datetime.now(UTC) - timedelta(seconds=1)},
        )

    broker = DatabaseBroker(engine=engine)
    rows = await broker.claim_batch("g", batch_size=10, consumer_name="c1")
    assert [row["id"] for row in rows] == ["old"]
    assert await broker.renew_claims(["old"], consumer_name="c1", start_dispatch=True) == 1
    reclaimed = await broker.claim_batch(
        "g", batch_size=10, consumer_name="c2", reclaim_stale_seconds=0.0
    )
    assert reclaimed == []
    assert await _fetch_row(engine, "old") == ("pending", 1, None)


async def _only_dead_row_left(engine: Any) -> bool:
    return await _fetch_statuses(engine) == ["dead"]


# ---------------------------------------------------------------------------
# Process-death durability (real crash, not simulated)
# ---------------------------------------------------------------------------

_DB_EXIT_AFTER_CLAIM = 72
_DB_PROCESS_TIMEOUT_SECONDS = 60.0


def _spawn_db_claim_then_exit(
    db_url: str,
    claimed_row_queue: Any,
    claim_ready: Any,
    exit_now: Any,
) -> None:
    """Claim one real delivery from the database, report its id, then exit without ack.

    This function is at module scope so it can be pickled by the 'spawn' context."""

    async def run() -> None:
        # Open a fresh engine to the same file as the parent.
        broker = DatabaseBroker(url=db_url)
        try:
            rows = await broker.claim_batch(
                "modulith-inventory",
                batch_size=1,
                consumer_name="crasher",
                reclaim_stale_seconds=1.0,
            )
            if len(rows) != 1:
                raise AssertionError(f"expected one claim, got {len(rows)}")
            row = rows[0]
            claimed_row_queue.put({"id": row["id"]})
            # Flush before signaling so parent never races the queue feeder thread.
            claimed_row_queue.close()
            claimed_row_queue.join_thread()
            claim_ready.set()
            if not exit_now.wait(_DB_PROCESS_TIMEOUT_SECONDS):
                import os

                os._exit(79)  # timeout exit code
            import os

            os._exit(_DB_EXIT_AFTER_CLAIM)
        finally:
            # Close the broker's engine to clean up connections.
            await broker.close()

    asyncio.run(run())


class _PostgresSchemaOptionEngine:
    dialect = SimpleNamespace(name="postgresql")

    def execution_options(self, **_options: Any) -> _PostgresSchemaOptionEngine:
        return self


@pytest.mark.parametrize("from_env", [False, True])
def test_database_broker_rejects_invalid_schema_from_direct_options_and_env(
    monkeypatch: Any, from_env: bool
) -> None:
    options = {} if from_env else {"schema": "valid_name\n"}
    if from_env:
        monkeypatch.setenv("MODULITH_BROKER_SCHEMA", "valid_name\n")

    with pytest.raises(ConfigurationError, match="schema"):
        DatabaseBroker(engine=_PostgresSchemaOptionEngine(), engine_options=options)


def test_database_broker_schema_falls_back_to_the_migration_schema(monkeypatch: Any) -> None:
    """Migrations target ``MODULITH_DB_SCHEMA``; without a fallback an operator
    who sets only that knob gets a runtime broker pointed at ``public``,
    silently creating a second untracked table set beside the migrated one."""
    monkeypatch.delenv("MODULITH_BROKER_SCHEMA", raising=False)
    monkeypatch.setenv("MODULITH_DB_SCHEMA", "tenant_a")

    broker = DatabaseBroker(engine=_PostgresSchemaOptionEngine())

    assert broker._schema == "tenant_a"


def test_database_broker_schema_option_wins_over_the_migration_schema(monkeypatch: Any) -> None:
    monkeypatch.setenv("MODULITH_DB_SCHEMA", "tenant_a")
    monkeypatch.setenv("MODULITH_BROKER_SCHEMA", "tenant_b")

    broker = DatabaseBroker(engine=_PostgresSchemaOptionEngine())

    assert broker._schema == "tenant_b"


async def test_spawned_claimant_crash_preserves_durability(tmp_path: Path) -> None:
    """A real process death (HARD KILL, not simulated) while holding a claim must
    preserve the message in the durable store for reclaim after visibility timeout.

    This proves the at-least-once contract survives genuine OS-level process death,
    exercising real fsync/commit boundaries that simulated crashes (never-ack) cannot.
    Mirrors test_shm_scenarios.py::test_spawned_claimant_crash_preserves_lease_and_fences_stale_token
    but for the database broker."""
    import multiprocessing

    # Create parent engine with explicit file path.
    db_path = tmp_path / "crash-durability.db"
    db_url = f"sqlite+aiosqlite:///{db_path}"
    parent_engine = create_async_engine(db_url, poolclass=NullPool)

    try:
        # Publish one event and subscribe.
        broker = DatabaseBroker(engine=parent_engine)
        target = "fakeapp.orders.WidgetCreated"
        await broker.subscribe([target], "modulith-inventory")
        serializer = JsonEventSerializer()
        payload = serializer.serialize(WidgetCreated(name="crash-test"))
        await broker.publish(target, payload, {"event_type": target})

        # Spawn child to claim and crash.
        context = multiprocessing.get_context("spawn")
        claimed_row_queue = context.Queue()
        claim_ready = context.Event()
        exit_now = context.Event()
        process = context.Process(
            target=_spawn_db_claim_then_exit,
            args=(db_url, claimed_row_queue, claim_ready, exit_now),
        )

        try:
            process.start()
            # Wait for child to claim.
            assert claim_ready.wait(_DB_PROCESS_TIMEOUT_SECONDS), "child claim timed out"
            claimed_id = claimed_row_queue.get(timeout=_DB_PROCESS_TIMEOUT_SECONDS)["id"]

            # Signal child to exit without acking.
            exit_now.set()
            process.join(_DB_PROCESS_TIMEOUT_SECONDS)
            assert not process.is_alive(), "spawned process did not exit"
            assert process.exitcode == _DB_EXIT_AFTER_CLAIM, (
                f"expected exit code {_DB_EXIT_AFTER_CLAIM}, got {process.exitcode}"
            )
        finally:
            exit_now.set()
            if process.is_alive():
                process.terminate()
                process.join(_DB_PROCESS_TIMEOUT_SECONDS)
            if process.is_alive():
                process.kill()
                process.join(_DB_PROCESS_TIMEOUT_SECONDS)
            claimed_row_queue.close()
            claimed_row_queue.join_thread()

        # Close the parent broker.
        await broker.close()

        # Reopen the broker with a fresh engine on the same file.
        # The claimed message must still be present and reclaimable after timeout.
        fresh_engine = create_async_engine(db_url, poolclass=NullPool)
        try:
            fresh_broker = DatabaseBroker(engine=fresh_engine)
            try:
                # Before visibility timeout: message is still claimed, not available.
                not_yet = await fresh_broker.claim_batch(
                    "modulith-inventory",
                    batch_size=10,
                    consumer_name="recovery",
                    reclaim_stale_seconds=100.0,
                )
                assert not_yet == [], "message should still be claimed by crashed process"

                # After visibility timeout: message is reclaimed.
                await asyncio.sleep(0.15)
                reclaimed = await fresh_broker.claim_batch(
                    "modulith-inventory",
                    batch_size=10,
                    consumer_name="recovery",
                    reclaim_stale_seconds=0.02,
                )
                assert len(reclaimed) == 1, f"expected 1 reclaimed message, got {len(reclaimed)}"
                assert reclaimed[0]["id"] == claimed_id, (
                    f"reclaimed message id {reclaimed[0]['id']} != original {claimed_id}"
                )

                # Ack the reclaimed message to mark success.
                await fresh_broker.ack(reclaimed[0]["id"], consumer_name="recovery")

                # Verify no more messages.
                final = await fresh_broker.claim_batch(
                    "modulith-inventory",
                    batch_size=10,
                    consumer_name="recovery",
                    reclaim_stale_seconds=0.0,
                )
                assert final == [], "no more messages should be available after ack"
            finally:
                await fresh_broker.close()
        finally:
            await fresh_engine.dispose()
    finally:
        await parent_engine.dispose()


# ---------------------------------------------------------------------------
# Poison messages
# ---------------------------------------------------------------------------


async def test_poison_bad_payload_dead_letters_immediately(engine: Any) -> None:
    async def handler(evt: WidgetCreated) -> None:
        pass

    bus = InMemoryEventBus()
    bus.register(WidgetCreated, handler)
    serializer = JsonEventSerializer(allowed_event_types=[WidgetCreated])
    broker = DatabaseBroker(engine=engine)
    target = "fakeapp.orders.WidgetCreated"
    event_type = f"{WidgetCreated.__module__}.{WidgetCreated.__qualname__}"
    consumer = DatabaseConsumer(
        broker=broker,
        bus=bus,
        serializer=serializer,
        consumer_name="inventory:1",
        group="modulith-inventory",
        targets=[target],
        poll_interval_s=0.01,
    )
    await consumer.start()
    try:
        await broker.publish(target, b"not-valid-json{{{", {"event_type": event_type})

        async def _dead() -> bool:
            statuses = await _fetch_statuses(engine)
            return statuses == ["dead"]

        await _until_async(_dead)
    finally:
        await consumer.stop()


async def test_poison_missing_event_type_dead_letters_immediately(engine: Any) -> None:
    bus = InMemoryEventBus()
    serializer = JsonEventSerializer(allowed_event_types=[WidgetCreated])
    broker = DatabaseBroker(engine=engine)
    target = "fakeapp.orders.WidgetCreated"
    consumer = DatabaseConsumer(
        broker=broker,
        bus=bus,
        serializer=serializer,
        consumer_name="inventory:1",
        group="modulith-inventory",
        targets=[target],
        poll_interval_s=0.01,
    )
    await consumer.start()
    try:
        payload = serializer.serialize(WidgetCreated(name="w1"))
        # No "event_type" header at all -> stored event_type is "" (falsy) -> poison.
        await broker.publish(target, payload, {})

        async def _dead() -> bool:
            statuses = await _fetch_statuses(engine)
            return statuses == ["dead"]

        await _until_async(_dead)
    finally:
        await consumer.stop()


# ---------------------------------------------------------------------------
# Dispatch failure -> attempts++ -> dead after cap
# ---------------------------------------------------------------------------


async def test_dispatch_failure_increments_attempts_then_dead_after_cap(engine: Any) -> None:
    calls = {"n": 0}

    async def flaky_handler(evt: WidgetCreated) -> None:
        calls["n"] += 1
        raise RuntimeError("listener broken")

    bus = InMemoryEventBus()
    bus.register(WidgetCreated, flaky_handler)
    serializer = JsonEventSerializer(allowed_event_types=[WidgetCreated])
    broker = DatabaseBroker(engine=engine)
    target = f"{WidgetCreated.__module__}.{WidgetCreated.__qualname__}"
    consumer = DatabaseConsumer(
        broker=broker,
        bus=bus,
        serializer=serializer,
        consumer_name="inventory:1",
        group="modulith-inventory",
        targets=[target],
        poll_interval_s=0.01,
        max_attempts=2,
    )
    await consumer.start()
    try:
        payload = serializer.serialize(WidgetCreated(name="w1"))
        await broker.publish(target, payload, {"event_type": target})

        async def _dead() -> bool:
            statuses = await _fetch_statuses(engine)
            return statuses == ["dead"]

        await _until_async(_dead)
        assert calls["n"] >= 2  # failed at least twice before the cap dead-lettered it

        _, _, message = broker_schema()
        from sqlalchemy import select

        async with engine.connect() as conn:
            result = await conn.execute(select(message.c.attempts, message.c.last_error))
            row = result.one()
            assert row.attempts >= 2
            assert row.last_error is not None
    finally:
        await consumer.stop()


async def test_dispatch_failure_stores_at_most_500_characters_of_the_error(engine: Any) -> None:
    async def handler(evt: WidgetCreated) -> None:
        raise RuntimeError("x" * 10_000)

    bus = InMemoryEventBus()
    bus.register(WidgetCreated, handler)
    serializer = JsonEventSerializer(allowed_event_types=[WidgetCreated])
    broker = DatabaseBroker(engine=engine)
    target = f"{WidgetCreated.__module__}.{WidgetCreated.__qualname__}"
    consumer = DatabaseConsumer(
        broker=broker,
        bus=bus,
        serializer=serializer,
        consumer_name="inventory:1",
        group="modulith-inventory",
        targets=[target],
        poll_interval_s=0.01,
        max_attempts=1,
    )
    await consumer.start()
    try:
        payload = serializer.serialize(WidgetCreated(name="w1"))
        await broker.publish(target, payload, {"event_type": target})

        async def _dead() -> bool:
            return await _fetch_statuses(engine) == ["dead"]

        await _until_async(_dead)

        _, _, message = broker_schema()
        from sqlalchemy import select

        async with engine.connect() as conn:
            row = (await conn.execute(select(message.c.last_error))).one()
        assert row.last_error == ("RuntimeError: " + "x" * 500)[:500]
    finally:
        await consumer.stop()


# ---------------------------------------------------------------------------
# stop() safety
# ---------------------------------------------------------------------------


async def test_stop_before_start_does_not_raise(engine: Any) -> None:
    broker = DatabaseBroker(engine=engine)
    consumer = DatabaseConsumer(
        broker=broker,
        bus=InMemoryEventBus(),
        serializer=JsonEventSerializer(),
        consumer_name="inventory:1",
        group="modulith-inventory",
        targets=["fakeapp.orders.WidgetCreated"],
    )
    await consumer.stop()  # never started — must not raise


async def test_double_stop_does_not_raise(engine: Any) -> None:
    broker = DatabaseBroker(engine=engine)
    consumer = DatabaseConsumer(
        broker=broker,
        bus=InMemoryEventBus(),
        serializer=JsonEventSerializer(),
        consumer_name="inventory:1",
        group="modulith-inventory",
        targets=["fakeapp.orders.WidgetCreated"],
        poll_interval_s=0.01,
    )
    await consumer.start()
    await consumer.stop()
    await consumer.stop()  # second stop — must not raise


async def test_database_consumer_idle_wait_retains_asyncio_sleep_timing(engine: Any) -> None:
    consumer = DatabaseConsumer(
        broker=DatabaseBroker(engine=engine),
        bus=InMemoryEventBus(),
        serializer=JsonEventSerializer(),
        consumer_name="inventory:1",
        group="modulith-inventory",
        targets=["fakeapp.orders.WidgetCreated"],
    )

    started_at = asyncio.get_running_loop().time()
    await consumer._wait_when_idle(0.03)

    assert asyncio.get_running_loop().time() - started_at >= 0.025


async def test_database_consumer_backs_off_while_idle(engine: Any) -> None:
    """Consecutive empty claims must widen the wait, not hammer the database.

    Every poll here is a network round-trip AND a write transaction
    (``SELECT ... FOR UPDATE SKIP LOCKED``), so polling the 20ms default
    forever costs ~50 claim transactions per second per worker on a system
    with nothing to deliver. The wait doubles per empty poll up to the shared
    cap; jitter (up to 25% of the base) spreads a fleet's polls apart, so each
    observed delay sits in ``[base, base * 1.25]``.
    """

    class ObservedIdleConsumer(DatabaseConsumer):
        def __init__(self, **options: Any) -> None:
            super().__init__(**options)
            self.delays: list[float] = []

        async def _wait_when_idle(self, safety_timeout: float) -> None:
            self.delays.append(safety_timeout)
            if len(self.delays) == 4:
                self._stopping = True

    broker = DatabaseBroker(engine=engine)
    target = "fakeapp.orders.WidgetCreated"
    await broker.subscribe([target], "modulith-inventory")
    consumer = ObservedIdleConsumer(
        broker=broker,
        bus=InMemoryEventBus(),
        serializer=JsonEventSerializer(),
        consumer_name="modulith-inventory",
        group="modulith-inventory",
        targets=[target],
        poll_interval_s=0.01,
    )

    await asyncio.wait_for(consumer._run(), timeout=5.0)

    assert len(consumer.delays) == 4
    for delay, base in zip(consumer.delays, [0.01, 0.02, 0.04, 0.08], strict=True):
        assert base <= delay <= base * 1.25, consumer.delays


async def test_stop_propagates_cancellation_of_the_stopping_task(engine: Any) -> None:
    child_is_unwinding = asyncio.Event()
    release_child = asyncio.Event()

    async def child() -> None:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            child_is_unwinding.set()
            await release_child.wait()
            raise

    async def prune() -> None:
        await asyncio.Event().wait()

    consumer = DatabaseConsumer(
        broker=DatabaseBroker(engine=engine),
        bus=InMemoryEventBus(),
        serializer=JsonEventSerializer(),
        consumer_name="inventory:1",
        group="modulith-inventory",
        targets=["fakeapp.orders.WidgetCreated"],
    )
    consumer._stop_drain_grace_s = 0.0
    child_task = asyncio.create_task(child())
    prune_task = asyncio.create_task(prune())
    consumer._task = child_task
    consumer._prune_task = prune_task
    stop_task = asyncio.create_task(consumer.stop())
    await asyncio.wait_for(child_is_unwinding.wait(), timeout=60.0)
    stop_task.cancel()

    try:
        with pytest.raises(asyncio.CancelledError):
            await stop_task
        assert consumer._task is None
        assert consumer._prune_task is None
        assert child_task.done()
        assert prune_task.done()
        assert consumer.health() == ConsumerHealth(ready=False, status="stopped")
    finally:
        release_child.set()
        for task in (child_task, prune_task, stop_task):
            if not task.done():
                task.cancel()
        await asyncio.wait_for(
            asyncio.gather(child_task, prune_task, stop_task, return_exceptions=True),
            timeout=1.0,
        )


async def test_no_targets_start_is_noop(engine: Any) -> None:
    """A leaf module with no @listener has no targets — start() must not
    launch a background task, and stop() must still be safe."""
    broker = DatabaseBroker(engine=engine)
    consumer = DatabaseConsumer(
        broker=broker,
        bus=InMemoryEventBus(),
        serializer=JsonEventSerializer(),
        consumer_name="inventory:1",
        group="modulith-inventory",
        targets=[],
    )
    await consumer.start()
    assert consumer._task is None
    assert consumer.health() == ConsumerHealth(ready=True, status="ready")
    await consumer.stop()


# ---------------------------------------------------------------------------
# Consumer health
# ---------------------------------------------------------------------------


async def test_database_consumer_health_tracks_start_ready_and_stop(engine: Any) -> None:
    class BlockingSubscribeBroker(DatabaseBroker):
        def __init__(self, **kwargs: Any) -> None:
            super().__init__(**kwargs)
            self.starting = asyncio.Event()
            self.release = asyncio.Event()

        async def subscribe(self, targets: Any, consumer_group: str) -> None:
            self.starting.set()
            await self.release.wait()
            await super().subscribe(targets, consumer_group)

    broker = BlockingSubscribeBroker(engine=engine)
    consumer = DatabaseConsumer(
        broker=broker,
        bus=InMemoryEventBus(),
        serializer=JsonEventSerializer(),
        consumer_name="inventory:1",
        group="modulith-inventory",
        targets=["fakeapp.orders.WidgetCreated"],
        poll_interval_s=0.01,
    )
    assert consumer.health() == ConsumerHealth(ready=False, status="stopped")

    start_task = asyncio.create_task(consumer.start())
    await broker.starting.wait()
    assert consumer.health() == ConsumerHealth(ready=False, status="starting")

    broker.release.set()
    await start_task
    assert consumer.health() == ConsumerHealth(ready=True, status="ready")

    await consumer.stop()
    assert consumer.health() == ConsumerHealth(ready=False, status="stopped")


async def test_database_consumer_health_reports_startup_failure(engine: Any) -> None:
    class FailingSubscribeBroker(DatabaseBroker):
        async def subscribe(self, targets: Any, consumer_group: str) -> None:
            raise RuntimeError("subscription setup failed")

    consumer = DatabaseConsumer(
        broker=FailingSubscribeBroker(engine=engine),
        bus=InMemoryEventBus(),
        serializer=JsonEventSerializer(),
        consumer_name="inventory:1",
        group="modulith-inventory",
        targets=["fakeapp.orders.WidgetCreated"],
    )

    with pytest.raises(RuntimeError, match="subscription setup failed"):
        await consumer.start()

    health = consumer.health()
    assert health.ready is False
    assert health.status == "failed"
    assert health.detail == "subscription setup failed"


async def test_database_consumer_health_reports_unexpected_task_exit(engine: Any) -> None:
    consumer = DatabaseConsumer(
        broker=DatabaseBroker(engine=engine),
        bus=InMemoryEventBus(),
        serializer=JsonEventSerializer(),
        consumer_name="inventory:1",
        group="modulith-inventory",
        targets=["fakeapp.orders.WidgetCreated"],
        prune_interval_s=60,
        retention_count=100,
    )

    async def crash() -> None:
        raise RuntimeError("database poll loop crashed")

    consumer._run = crash  # type: ignore[method-assign]
    try:
        await consumer.start()

        async def _failed() -> bool:
            return consumer.health().status == "failed"

        await _until_async(_failed)
        health = consumer.health()
        assert health.ready is False
        assert health.detail == "database poll loop crashed"
        failed_task = consumer._task
        stale_prune_task = consumer._prune_task
        assert failed_task is not None and failed_task.done()
        assert stale_prune_task is not None and not stale_prune_task.done()

        async def run_after_restart() -> None:
            await asyncio.Event().wait()

        consumer._run = run_after_restart  # type: ignore[method-assign]
        await consumer.start()
        await asyncio.sleep(0)

        assert consumer._task is not failed_task
        assert consumer._task is not None and not consumer._task.done()
        assert stale_prune_task.done()
        assert consumer._prune_task is not stale_prune_task
        assert consumer.health() == ConsumerHealth(ready=True, status="ready")
    finally:
        await consumer.stop()


class _UnprintableError(Exception):
    """An exception whose ``__str__`` raises, as a third-party one that skips
    ``super().__init__`` and formats a missing attribute does."""

    def __str__(self) -> str:
        return str(self.message)  # type: ignore[attr-defined]


def _inventory_consumer(broker: DatabaseBroker) -> DatabaseConsumer:
    return DatabaseConsumer(
        broker=broker,
        bus=InMemoryEventBus(),
        serializer=JsonEventSerializer(),
        consumer_name="inventory:1",
        group="modulith-inventory",
        targets=["fakeapp.orders.WidgetCreated"],
    )


async def test_database_consumer_health_reports_a_startup_failure_whose_text_cannot_be_produced(
    engine: Any,
) -> None:
    """Formatting the health detail raised instead, replacing the broker's
    error and leaving the health at "starting"."""

    class FailingSubscribeBroker(DatabaseBroker):
        async def subscribe(self, targets: Any, consumer_group: str) -> None:
            raise _UnprintableError(7)

    consumer = _inventory_consumer(FailingSubscribeBroker(engine=engine))

    with pytest.raises(_UnprintableError):
        await consumer.start()

    assert consumer.health() == ConsumerHealth(
        ready=False, status="failed", detail="_UnprintableError(7)"
    )


async def test_database_consumer_health_reports_a_task_exit_whose_text_cannot_be_produced(
    engine: Any,
) -> None:
    """Formatting the health detail raised inside the task's done callback,
    so the health stayed "ready" after the poll loop died."""
    consumer = _inventory_consumer(DatabaseBroker(engine=engine))

    async def crash() -> None:
        raise _UnprintableError(7)

    consumer._run = crash  # type: ignore[method-assign]
    try:
        await consumer.start()

        async def _failed() -> bool:
            return consumer.health().status == "failed"

        await _until_async(_failed)
        assert consumer.health().detail == "_UnprintableError(7)"
    finally:
        await consumer.stop()


async def test_database_consumer_keeps_polling_after_a_claim_failure_whose_text_cannot_be_produced(
    engine: Any,
) -> None:
    """Recording the failure for the health check raised inside the claim's
    error handling, so the poll loop died instead of backing off and retrying."""

    class UnprintableClaimBroker(DatabaseBroker):
        claims = 0

        async def claim_batch(self, *args: Any, **kwargs: Any) -> list[dict[str, Any]]:
            self.claims += 1
            raise _UnprintableError(7)

    broker = UnprintableClaimBroker(engine=engine)
    consumer = _inventory_consumer(broker)
    try:
        await consumer.start()

        async def _retried() -> bool:
            return broker.claims >= 2

        await _until_async(_retried)
        assert consumer.health() == ConsumerHealth(
            ready=False, status="degraded", detail="_UnprintableError(7)"
        )
    finally:
        await consumer.stop()


async def test_database_consumer_write_failures_recover_independently(engine: Any) -> None:
    class CompletionFlakyBroker(DatabaseBroker):
        def __init__(self, **kwargs: Any) -> None:
            super().__init__(**kwargs)
            self.failures = {"ack", "fail", "dead_letter"}
            self.claim_started = asyncio.Event()
            self.allow_claim = asyncio.Event()

        async def claim_batch(self, *args: Any, **kwargs: Any) -> list[dict[str, Any]]:
            self.claim_started.set()
            await self.allow_claim.wait()
            return await super().claim_batch(*args, **kwargs)

        async def ack(self, row_id: str, *, consumer_name: str) -> None:
            if "ack" in self.failures:
                raise RuntimeError("ack unavailable")
            await super().ack(row_id, consumer_name=consumer_name)

        async def fail(
            self,
            row_id: str,
            error: str,
            *,
            consumer_name: str,
            max_attempts: int,
        ) -> bool:
            if "fail" in self.failures:
                raise RuntimeError("fail unavailable")
            return await super().fail(
                row_id,
                error,
                consumer_name=consumer_name,
                max_attempts=max_attempts,
            )

        async def dead_letter(
            self,
            row_id: str,
            reason: str,
            *,
            consumer_name: str,
        ) -> None:
            if "dead_letter" in self.failures:
                raise RuntimeError("dead-letter unavailable")
            await super().dead_letter(row_id, reason, consumer_name=consumer_name)

    class ObservedConsumer(DatabaseConsumer):
        def __init__(self, **kwargs: Any) -> None:
            super().__init__(**kwargs)
            self.claim_recovered = asyncio.Event()

        def _mark_broker_recovered(self, operation: str, target: str) -> None:
            super()._mark_broker_recovered(operation, target)
            if operation == "claim":
                self.claim_recovered.set()

    listener_fails = False

    async def handler(_event: WidgetCreated) -> None:
        if listener_fails:
            raise RuntimeError("listener unavailable")

    broker = CompletionFlakyBroker(engine=engine)
    bus = InMemoryEventBus()
    bus.register(WidgetCreated, handler)
    serializer = JsonEventSerializer(allowed_event_types=[WidgetCreated])
    target = f"{WidgetCreated.__module__}.{WidgetCreated.__qualname__}"
    consumer = ObservedConsumer(
        broker=broker,
        bus=bus,
        serializer=serializer,
        consumer_name="inventory:1",
        group="modulith-inventory",
        targets=[target],
    )
    valid_row = {
        "id": "ack-row",
        "target": target,
        "event_type": target,
        "payload": serializer.serialize(WidgetCreated(name="w1")),
        "attempts": 0,
    }
    poison_row = {
        "id": "dead-row",
        "target": target,
        "event_type": None,
        "payload": b"{}",
        "attempts": 0,
    }

    await consumer.start()
    try:
        await broker.claim_started.wait()
        await consumer._dispatch_one(valid_row)

        listener_fails = True
        with pytest.raises(RuntimeError, match="fail unavailable"):
            await consumer._dispatch_one({**valid_row, "id": "fail-row"})
        with pytest.raises(RuntimeError, match="dead-letter unavailable"):
            await consumer._dispatch_one(poison_row)
        assert consumer.health().status == "degraded"

        # A healthy claim is unrelated to the failed completion writes.
        broker.allow_claim.set()
        await consumer.claim_recovered.wait()
        assert consumer.health().status == "degraded"

        broker.failures.remove("ack")
        listener_fails = False
        await consumer._dispatch_one({**valid_row, "id": "ack-recovery"})
        assert consumer.health().status == "degraded"

        broker.failures.remove("fail")
        listener_fails = True
        await consumer._dispatch_one({**valid_row, "id": "fail-recovery"})
        assert consumer.health().status == "degraded"

        broker.failures.remove("dead_letter")
        await consumer._dispatch_one({**poison_row, "id": "dead-recovery"})
        assert consumer.health() == ConsumerHealth(ready=True, status="ready")
    finally:
        await consumer.stop()


async def test_database_consumer_completion_failure_clears_after_reclaim_window(
    engine: Any,
) -> None:
    """A failed fail() write stops degrading health once its row is reclaimable.

    By then the row is redelivered (here or on a peer replica); a write that
    still fails on the retry records a fresh failure, so it stays visible.
    """

    class FailWriteDownBroker(DatabaseBroker):
        async def fail(
            self,
            row_id: str,
            error: str,
            *,
            consumer_name: str,
            max_attempts: int,
        ) -> bool:
            raise RuntimeError("server closed the connection unexpectedly")

    async def handler(_event: WidgetCreated) -> None:
        raise RuntimeError("listener unavailable")

    broker = FailWriteDownBroker(engine=engine)
    bus = InMemoryEventBus()
    bus.register(WidgetCreated, handler)
    serializer = JsonEventSerializer(allowed_event_types=[WidgetCreated])
    event_type = f"{WidgetCreated.__module__}.{WidgetCreated.__qualname__}"
    consumer = DatabaseConsumer(
        broker=broker,
        bus=bus,
        serializer=serializer,
        consumer_name="inventory:1",
        group="modulith-inventory",
        targets=[event_type],
        reclaim_stale_seconds=0.3,
    )

    async def blocked_run() -> None:
        await asyncio.Event().wait()

    consumer._run = blocked_run  # type: ignore[method-assign]
    row = {
        "id": "fail-row",
        "target": event_type,
        "event_type": event_type,
        "payload": serializer.serialize(WidgetCreated(name="w1")),
        "attempts": 0,
    }

    await consumer.start()
    try:
        with pytest.raises(RuntimeError, match="server closed"):
            await consumer._dispatch_one(row)
        assert consumer.health() == ConsumerHealth(
            ready=False, status="degraded", detail="server closed the connection unexpectedly"
        )

        await asyncio.sleep(0.35)
        assert consumer.health() == ConsumerHealth(ready=True, status="ready")

        with pytest.raises(RuntimeError, match="server closed"):
            await consumer._dispatch_one(row)
        assert consumer.health().status == "degraded"
    finally:
        await consumer.stop()


@pytest.mark.parametrize("watched", ["ack", "fail", "dead_letter", "renew"])
async def test_database_consumer_late_completion_failure_does_not_degrade_recovered_health(
    engine: Any, watched: str
) -> None:
    """Two rows complete concurrently: the first write blocks, the second
    succeeds, then the first fails. That write started before the recovery, so
    the consumer that already recovered stays ready."""

    class ObservedConsumer(DatabaseConsumer):
        def __init__(self, **kwargs: Any) -> None:
            super().__init__(**kwargs)
            self.recovered = asyncio.Event()
            self.failure_handled = asyncio.Event()

        def _mark_broker_recovered(self, operation: str, target: str) -> None:
            super()._mark_broker_recovered(operation, target)
            if operation == watched:
                self.recovered.set()

        def _mark_broker_failure(self, operation: str, *args: Any, **kwargs: Any) -> None:
            super()._mark_broker_failure(operation, *args, **kwargs)
            if operation == watched:
                self.failure_handled.set()

    method = "renew_claims" if watched == "renew" else watched
    broker = DatabaseBroker(engine=engine)
    real_write = getattr(broker, method)
    entered, release = asyncio.Event(), asyncio.Event()
    calls = 0

    async def first_call_blocks_then_fails(*args: Any, **kwargs: Any) -> Any:
        nonlocal calls
        calls += 1
        if calls > 1:
            return await real_write(*args, **kwargs)
        entered.set()
        await release.wait()
        raise RuntimeError(f"{watched} unavailable")

    setattr(broker, method, first_call_blocks_then_fails)

    async def handler(_event: WidgetCreated) -> None:
        if watched == "fail":
            raise RuntimeError("listener unavailable")

    bus = InMemoryEventBus()
    bus.register(WidgetCreated, handler)
    serializer = JsonEventSerializer(allowed_event_types=[WidgetCreated])
    target = f"{WidgetCreated.__module__}.{WidgetCreated.__qualname__}"
    consumer = ObservedConsumer(
        broker=broker,
        bus=bus,
        serializer=serializer,
        consumer_name="inventory:1",
        group="modulith-inventory",
        targets=[target],
        poll_interval_s=0.01,
        dispatch_concurrency=2,
    )
    await broker.subscribe([target], "modulith-inventory")
    for name in ("first", "second"):
        payload = (
            b"not json"
            if watched == "dead_letter"
            else serializer.serialize(WidgetCreated(name=name))
        )
        await broker.publish(target, payload, {"event_type": target})

    await consumer.start()
    try:
        await asyncio.wait_for(entered.wait(), timeout=60.0)
        await asyncio.wait_for(consumer.recovered.wait(), timeout=60.0)
        release.set()
        await asyncio.wait_for(consumer.failure_handled.wait(), timeout=60.0)
        assert consumer.health() == ConsumerHealth(ready=True, status="ready")
    finally:
        release.set()
        await consumer.stop()


async def test_database_consumer_completion_failure_after_a_recovery_still_degrades(
    engine: Any,
) -> None:
    """A write that starts after the last success of its operation and fails
    degrades health: only a failure older than the recovery is dropped."""

    class AckDownBroker(DatabaseBroker):
        ack_down = False

        async def ack(self, row_id: str, *, consumer_name: str) -> None:
            if self.ack_down:
                raise RuntimeError("ack unavailable")
            await super().ack(row_id, consumer_name=consumer_name)

    async def handler(_event: WidgetCreated) -> None:
        return None

    broker = AckDownBroker(engine=engine)
    bus = InMemoryEventBus()
    bus.register(WidgetCreated, handler)
    serializer = JsonEventSerializer(allowed_event_types=[WidgetCreated])
    target = f"{WidgetCreated.__module__}.{WidgetCreated.__qualname__}"
    consumer = DatabaseConsumer(
        broker=broker,
        bus=bus,
        serializer=serializer,
        consumer_name="inventory:1",
        group="modulith-inventory",
        targets=[target],
    )

    async def blocked_run() -> None:
        await asyncio.Event().wait()

    consumer._run = blocked_run  # type: ignore[method-assign]
    row = {
        "id": "ack-row",
        "target": target,
        "event_type": target,
        "payload": serializer.serialize(WidgetCreated(name="w1")),
        "attempts": 0,
    }

    await consumer.start()
    try:
        await consumer._dispatch_one(row)
        assert consumer.health() == ConsumerHealth(ready=True, status="ready")

        broker.ack_down = True
        await consumer._dispatch_one({**row, "id": "ack-after-recovery"})
        assert consumer.health() == ConsumerHealth(
            ready=False, status="degraded", detail="ack unavailable"
        )
    finally:
        await consumer.stop()


async def test_database_consumer_dispatch_fires_the_per_listener_lifecycle_hooks(
    engine: Any,
) -> None:
    """A worker process consuming from the database must not be a blind spot.

    ``modulith_on_listener_dispatch`` / ``_error`` / ``_complete`` are scoped by
    the hookspec to every ``(event, listener)`` pair unconditionally. Handing a
    consumed message straight to ``bus.publish`` bypasses the runtime, so every
    listener invocation in a worker goes untraced and a plugin alerting on
    ``modulith_on_listener_error`` never sees a cross-process failure. The
    *publish* hooks stay out: this process did not publish the event, and
    re-routing it to the target it was just consumed from would redeliver
    forever.
    """

    class _Capture:
        def __init__(self) -> None:
            self.dispatched: list[str] = []
            self.errored: list[str] = []
            self.completed: list[str] = []
            self.published: list[Any] = []

        @hookimpl
        def modulith_on_listener_dispatch(
            self, event: Any, listener_name: str, publication: Any
        ) -> None:
            self.dispatched.append(listener_name)

        @hookimpl
        def modulith_on_listener_error(
            self, event: Any, listener_name: str, publication: Any, exception: Any
        ) -> None:
            self.errored.append(listener_name)

        @hookimpl
        def modulith_on_listener_complete(
            self, event: Any, listener_name: str, publication: Any, exception: Any
        ) -> None:
            self.completed.append(listener_name)

        @hookimpl
        def modulith_after_event_published(self, event: Any, publication: Any) -> None:
            self.published.append(event)

    listener_fails = False

    async def handler(_event: WidgetCreated) -> None:
        if listener_fails:
            raise RuntimeError("listener unavailable")

    capture = _Capture()
    configure(package="dbhooktest", auto_discover=False)
    _runtime._extra_plugins.append(capture)
    _runtime.ensure_bootstrapped()

    broker = DatabaseBroker(engine=engine)
    bus = InMemoryEventBus()
    bus.register(WidgetCreated, handler)
    serializer = JsonEventSerializer(allowed_event_types=[WidgetCreated])
    target = f"{WidgetCreated.__module__}.{WidgetCreated.__qualname__}"
    await broker.subscribe([target], "modulith-inventory")
    consumer = DatabaseConsumer(
        broker=broker,
        bus=bus,
        serializer=serializer,
        consumer_name="modulith-inventory",
        group="modulith-inventory",
        targets=[target],
    )
    row = {
        "id": "hook-row",
        "target": target,
        "event_type": target,
        "payload": serializer.serialize(WidgetCreated(name="w1")),
        "attempts": 0,
    }

    await consumer._dispatch_one(row)
    listener_fails = True
    await consumer._dispatch_one({**row, "id": "hook-row-failure"})

    assert [name.split(".")[-1] for name in capture.dispatched] == ["handler", "handler"]
    assert [name.split(".")[-1] for name in capture.completed] == ["handler", "handler"]
    assert [name.split(".")[-1] for name in capture.errored] == ["handler"]
    # Consuming is not publishing: the publish hooks must stay silent, or the
    # event would be re-routed to the broker it was just read from.
    assert capture.published == []


async def test_database_consumer_health_recovery_is_scoped_to_target(engine: Any) -> None:
    class TargetFlakyBroker(DatabaseBroker):
        def __init__(self, **kwargs: Any) -> None:
            super().__init__(**kwargs)
            self.fail_acks = True

        async def ack(self, row_id: str, *, consumer_name: str) -> None:
            if self.fail_acks:
                raise RuntimeError("ack unavailable")
            await super().ack(row_id, consumer_name=consumer_name)

    async def handler(_event: WidgetCreated) -> None:
        pass

    broker = TargetFlakyBroker(engine=engine)
    bus = InMemoryEventBus()
    bus.register(WidgetCreated, handler)
    serializer = JsonEventSerializer(allowed_event_types=[WidgetCreated])
    event_type = f"{WidgetCreated.__module__}.{WidgetCreated.__qualname__}"
    consumer = DatabaseConsumer(
        broker=broker,
        bus=bus,
        serializer=serializer,
        consumer_name="inventory:1",
        group="modulith-inventory",
        targets=["target-a", "target-b"],
    )
    run_blocker = asyncio.Event()

    async def blocked_run() -> None:
        await run_blocker.wait()

    consumer._run = blocked_run  # type: ignore[method-assign]

    def row(row_id: str, target: str) -> dict[str, Any]:
        return {
            "id": row_id,
            "target": target,
            "event_type": event_type,
            "payload": serializer.serialize(WidgetCreated(name=row_id)),
            "attempts": 0,
        }

    await consumer.start()
    try:
        await consumer._dispatch_one(row("a-failure", "target-a"))
        assert consumer.health().status == "degraded"

        # A successful ACK for target B must not hide target A's failure.
        broker.fail_acks = False
        await consumer._dispatch_one(row("b-success", "target-b"))
        assert consumer.health().status == "degraded"

        await consumer._dispatch_one(row("a-recovery", "target-a"))
        assert consumer.health() == ConsumerHealth(ready=True, status="ready")
    finally:
        await consumer.stop()


# ---------------------------------------------------------------------------
# Protocol conformance
# ---------------------------------------------------------------------------


def test_database_broker_satisfies_broker_protocol() -> None:
    broker = DatabaseBroker(engine=object())
    assert isinstance(broker, Broker)


def test_database_consumer_satisfies_consumer_protocol() -> None:
    consumer = DatabaseConsumer(
        broker=DatabaseBroker(engine=object()),
        bus=InMemoryEventBus(),
        serializer=JsonEventSerializer(),
        consumer_name="inventory:1",
        group="modulith-inventory",
        targets=["fakeapp.orders.WidgetCreated"],
    )
    assert isinstance(consumer, Consumer)


def test_missing_url_and_engine_raises_configuration_error() -> None:
    from modulith import ConfigurationError

    with pytest.raises(ConfigurationError, match="requires a SQLAlchemy URL"):
        DatabaseBroker()


# ---------------------------------------------------------------------------
# Consumer factory / registry wiring (handoff: broker registry -> consumer)
# ---------------------------------------------------------------------------


def test_consumer_factory_reuses_registered_broker_object() -> None:
    """The consumer factory pulls its backend from the broker registry rather
    than opening a second engine — one backend serves both halves."""
    broker = DatabaseBroker(engine=object())
    broker_registry = BrokerRegistry()
    broker_registry.register("database", broker)

    spec = ConsumerSpec(
        scheme="database",
        module_name="inventory",
        group="modulith-inventory",
        consumer_name="inventory:123",
        targets=("fakeapp.orders.WidgetCreated",),
        bus=InMemoryEventBus(),
        serializer=JsonEventSerializer(),
        broker_registry=broker_registry,
    )
    consumer = _make_db_consumer(spec)

    assert isinstance(consumer, DatabaseConsumer)
    assert consumer._broker is broker  # same object — no new engine


def test_consumer_registry_build_wires_the_db_consumer() -> None:
    """Full plumbing through ConsumerRegistry.build, mirroring the worker's
    call path (modulith._worker._build_consumer -> consumer_registry.build)."""
    broker = DatabaseBroker(engine=object())
    broker_registry = BrokerRegistry()
    broker_registry.register("database", broker)
    registry = ConsumerRegistry()
    registry.register("database", _make_db_consumer)

    spec = ConsumerSpec(
        scheme="database",
        module_name="inventory",
        group="modulith-inventory",
        consumer_name="inventory:123",
        targets=("fakeapp.orders.WidgetCreated",),
        bus=InMemoryEventBus(),
        serializer=JsonEventSerializer(),
        broker_registry=broker_registry,
    )
    consumer = registry.build("database", spec)

    assert isinstance(consumer, DatabaseConsumer)
    assert consumer._broker is broker


# ---------------------------------------------------------------------------
# Bootstrap wiring (builtin plugin, gated on cfg.broker == "database")
# ---------------------------------------------------------------------------


def test_register_brokers_noop_when_broker_not_database(make_fake_app: Any) -> None:
    make_fake_app({"orders": ""})
    from modulith import configure
    from modulith.adapters.db_broker import modulith_register_brokers

    configure(package="fakeapp", broker="memory")
    _runtime.ensure_bootstrapped()

    registry = BrokerRegistry()
    modulith_register_brokers(registry=registry)
    assert "database" not in registry.schemes()


def test_register_brokers_registers_when_configured(make_fake_app: Any) -> None:
    make_fake_app({"orders": ""})
    from modulith import configure
    from modulith.adapters.db_broker import modulith_register_brokers

    configure(
        package="fakeapp",
        broker="database",
        broker_options={"url": "sqlite+aiosqlite:///:memory:"},
    )
    _runtime.ensure_bootstrapped()

    registry = BrokerRegistry()
    modulith_register_brokers(registry=registry)
    assert "database" in registry.schemes()


def test_register_broker_reads_policy_options(make_fake_app: Any) -> None:
    make_fake_app({"orders": ""})
    from modulith import configure

    expected_groups = {"fakeapp.orders.WidgetCreated": ["inventory", "billing"]}
    configure(
        package="fakeapp",
        broker="database",
        broker_options={
            "url": "sqlite+aiosqlite:///:memory:",
            "no_subscriber_policy": "wait",
            "no_subscriber_wait_timeout_seconds": 2.5,
            "no_subscriber_wait_poll_interval_ms": 25,
            "orphan_replay_policy": "first_groups",
            "orphan_retention_seconds": 90,
            "expected_consumer_groups": expected_groups,
        },
    )
    _runtime.ensure_bootstrapped()

    assert _runtime.broker_registry is not None
    broker = _runtime.broker_registry.get("database")
    assert isinstance(broker, DatabaseBroker)
    assert broker._no_subscriber_policy == "wait"
    assert broker._no_subscriber_wait_timeout_s == 2.5
    assert broker._no_subscriber_wait_poll_interval_s == 0.025
    assert broker._orphan_replay_policy == "first_groups"
    assert broker._orphan_retention_seconds == 90.0
    assert broker._expected_consumer_groups == expected_groups


def test_register_broker_reads_retry_backoff_options_and_environment(
    make_fake_app: Any, monkeypatch: Any
) -> None:
    make_fake_app({"orders": ""})
    from modulith import configure

    monkeypatch.setenv("MODULITH_BROKER_RETRY_BACKOFF_CAP_SECONDS", "40")
    configure(
        package="fakeapp",
        broker="database",
        broker_options={
            "url": "sqlite+aiosqlite:///:memory:",
            "retry_backoff_base_seconds": 2.5,
            "retry_backoff_cap_seconds": 30,
        },
    )
    _runtime.ensure_bootstrapped()

    assert _runtime.broker_registry is not None
    broker = _runtime.broker_registry.get("database")
    assert isinstance(broker, DatabaseBroker)
    assert (broker._retry_backoff_base_s, broker._retry_backoff_cap_s) == (2.5, 40.0)


def test_database_broker_rejects_a_retry_backoff_base_above_its_cap() -> None:
    with pytest.raises(ConfigurationError, match="must not exceed"):
        DatabaseBroker(
            "sqlite+aiosqlite:///:memory:",
            retry_backoff_base_seconds=10,
            retry_backoff_cap_seconds=5,
        )


def test_policy_env_options_override_broker_options(make_fake_app: Any, monkeypatch: Any) -> None:
    make_fake_app({"orders": ""})
    from modulith import configure

    monkeypatch.setenv("MODULITH_BROKER_NO_SUBSCRIBER_POLICY", "wait")
    monkeypatch.setenv("MODULITH_BROKER_NO_SUBSCRIBER_WAIT_TIMEOUT_SECONDS", "3.5")
    monkeypatch.setenv("MODULITH_BROKER_NO_SUBSCRIBER_WAIT_POLL_INTERVAL_MS", "40")
    monkeypatch.setenv("MODULITH_BROKER_ORPHAN_REPLAY_POLICY", "expected_groups")
    monkeypatch.setenv("MODULITH_BROKER_ORPHAN_RETENTION_SECONDS", "120")
    monkeypatch.setenv(
        "MODULITH_BROKER_EXPECTED_CONSUMER_GROUPS",
        '{"fakeapp.orders.WidgetCreated":["inventory"]}',
    )
    configure(
        package="fakeapp",
        broker="database",
        broker_options={
            "url": "sqlite+aiosqlite:///:memory:",
            "no_subscriber_policy": "error",
            "no_subscriber_wait_timeout_seconds": 30,
            "no_subscriber_wait_poll_interval_ms": 100,
            "orphan_replay_policy": "ttl_all_groups",
            "orphan_retention_seconds": 86400,
            "expected_consumer_groups": {"ignored": ["ignored"]},
        },
    )
    _runtime.ensure_bootstrapped()

    assert _runtime.broker_registry is not None
    broker = _runtime.broker_registry.get("database")
    assert isinstance(broker, DatabaseBroker)
    assert broker._no_subscriber_policy == "wait"
    assert broker._no_subscriber_wait_timeout_s == 3.5
    assert broker._no_subscriber_wait_poll_interval_s == 0.04
    assert broker._orphan_replay_policy == "expected_groups"
    assert broker._orphan_retention_seconds == 120.0
    assert broker._expected_consumer_groups == {"fakeapp.orders.WidgetCreated": ["inventory"]}


@pytest.mark.parametrize(
    "invalid_option",
    [
        {"no_subscriber_policy": "drop"},
        {"no_subscriber_wait_timeout_seconds": 0},
        {"no_subscriber_wait_poll_interval_ms": 0},
        {"orphan_replay_policy": "all"},
        {"orphan_retention_seconds": 0},
        {"expected_consumer_groups": {"target": []}},
    ],
)
def test_register_broker_rejects_invalid_policy_config(
    make_fake_app: Any, invalid_option: dict[str, Any]
) -> None:
    make_fake_app({"orders": ""})
    from modulith import ConfigurationError, configure

    configure(
        package="fakeapp",
        broker="database",
        broker_options={
            "url": "sqlite+aiosqlite:///:memory:",
            **invalid_option,
        },
    )

    with pytest.raises(ConfigurationError):
        _runtime.ensure_bootstrapped()


def test_expected_consumer_groups_env_requires_valid_json(
    make_fake_app: Any, monkeypatch: Any
) -> None:
    make_fake_app({"orders": ""})
    from modulith import ConfigurationError, configure

    monkeypatch.setenv("MODULITH_BROKER_EXPECTED_CONSUMER_GROUPS", "not-json")
    configure(
        package="fakeapp",
        broker="database",
        broker_options={"url": "sqlite+aiosqlite:///:memory:"},
    )

    with pytest.raises(ConfigurationError, match="EXPECTED_CONSUMER_GROUPS"):
        _runtime.ensure_bootstrapped()


@pytest.mark.parametrize(
    "url",
    [
        "sqlite+aiosqlite://",
        "sqlite://",
        "sqlite+aiosqlite:///:memory:",
        "sqlite+aiosqlite:///file::memory:?cache=shared&uri=true",
        "sqlite+aiosqlite:///file:shared_mem?mode=memory&cache=shared&uri=true",
    ],
)
def test_process_topology_rejects_all_in_memory_sqlite_urls(make_fake_app: Any, url: str) -> None:
    make_fake_app({"orders": ""})
    from modulith import ConfigurationError, configure

    configure(
        package="fakeapp",
        topology="processes",
        broker="database",
        broker_options={"url": url},
    )

    with pytest.raises(
        ConfigurationError,
        match=r"in-memory SQLite.*topology='processes'",
    ):
        _runtime.ensure_bootstrapped()


@pytest.mark.parametrize("topology", ["single", "processes"])
@pytest.mark.parametrize("url", ["postgres://app:s3cret@db/app", "not a url app:s3cret"])
def test_bootstrap_reports_an_unusable_broker_url_without_its_password(
    make_fake_app: Any, topology: str, url: str
) -> None:
    make_fake_app({"orders": ""})
    from modulith import ConfigurationError, configure

    configure(package="fakeapp", topology=topology, broker="database", broker_options={"url": url})

    with pytest.raises(
        ConfigurationError,
        match=r"^the database broker url .+ MODULITH_BROKER_URL\) (.+ cannot be used: |is not a )",
    ) as caught:
        _runtime.ensure_bootstrapped()
    assert "s3cret" not in str(caught.value)


@pytest.mark.parametrize(
    "url",
    [
        "sqlite+aiosqlite:///./broker.db",
        "sqlite+aiosqlite:////tmp/modulith-broker.db",
        "sqlite+aiosqlite:///file:broker.db?mode=rwc&uri=true",
    ],
)
def test_process_topology_allows_file_backed_sqlite_urls(make_fake_app: Any, url: str) -> None:
    make_fake_app({"orders": ""})
    from modulith import configure

    configure(
        package="fakeapp",
        topology="processes",
        broker="database",
        broker_options={"url": url},
    )

    _runtime.ensure_bootstrapped()

    assert _runtime.broker_registry is not None
    assert "database" in _runtime.broker_registry.schemes()


@pytest.mark.parametrize(
    "url",
    [
        "sqlite+aiosqlite://",
        "sqlite+aiosqlite:///:memory:",
        "sqlite+aiosqlite:///file::memory:?cache=shared&uri=true",
        "sqlite+aiosqlite:///file:shared_mem?mode=memory&cache=shared&uri=true",
    ],
)
def test_single_topology_allows_in_memory_sqlite_urls(make_fake_app: Any, url: str) -> None:
    make_fake_app({"orders": ""})
    from modulith import configure

    configure(
        package="fakeapp",
        topology="single",
        broker="database",
        broker_options={"url": url},
    )

    _runtime.ensure_bootstrapped()

    assert _runtime.broker_registry is not None
    assert "database" in _runtime.broker_registry.schemes()


def test_runtime_bootstrap_registers_db_consumer_factory(make_fake_app: Any) -> None:
    """Normal bootstrap wires the DB consumer factory through the built-in
    plugin path, not just a direct hook call."""
    make_fake_app({"orders": ""})
    from modulith import configure

    configure(
        package="fakeapp",
        broker="database",
        broker_options={"url": "sqlite+aiosqlite:///:memory:"},
    )
    _runtime.ensure_bootstrapped()

    assert _runtime.consumer_registry is not None
    assert "database" in _runtime.consumer_registry.schemes()
    assert _runtime.broker_registry is not None
    assert "database" in _runtime.broker_registry.schemes()


# ---------------------------------------------------------------------------
# SKIP LOCKED dialect gate
# ---------------------------------------------------------------------------


_MYSQL_URL = "mysql+aiomysql://user@localhost/db"
_MARIADB_URL = "mariadb+aiomysql://user@localhost/db"


_SKIP_LOCKED_SERVERS = [
    (_MYSQL_URL, "5.5.5-10.6.12-MariaDB"),
    (_MYSQL_URL, "10.11.2-MariaDB-1:10.11.2+maria~ubu2204"),
    (_MARIADB_URL, "10.11.2-MariaDB-1:10.11.2+maria~ubu2204"),
    (_MYSQL_URL, "10.6.12-MariaDB-0ubuntu0.22.04.1"),
    (_MARIADB_URL, "11.4.2-MariaDB-ubu2404"),
    (_MYSQL_URL, "8.0.34-0ubuntu0.22.04.1"),
    (_MYSQL_URL, "8.0.mysql_aurora.3.04.0"),
    (_MYSQL_URL, "8.0.1-dmr"),
    (_MARIADB_URL, "10.6.0-MariaDB"),
    # MariaDB Enterprise Server puts a build number between the release and "MariaDB".
    (_MARIADB_URL, "10.6.12-8-MariaDB-enterprise"),
    (_MYSQL_URL, "10.6.16-11-MariaDB-enterprise-log"),
    (_MYSQL_URL, "5.5.5-10.6.12-8-MariaDB-enterprise-log"),
    (_MARIADB_URL, "11.4.2-1-MariaDB-enterprise"),
]

_PRE_SKIP_LOCKED_SERVERS = [
    (_MYSQL_URL, "10.5.23-MariaDB-1:10.5.23+maria~ubu2004"),
    (_MARIADB_URL, "10.5.23-MariaDB-1:10.5.23+maria~ubu2004"),
    (_MYSQL_URL, "10.3.39-MariaDB-0+deb10u1"),
    (_MYSQL_URL, "5.7.44-log"),
    (_MYSQL_URL, "5.7.42-0ubuntu0.18.04.1"),
    (_MYSQL_URL, "8.0.0-dmr"),
    (_MARIADB_URL, "10.5.27-MariaDB"),
    (_MARIADB_URL, "10.5.23-17-MariaDB-enterprise"),
    (_MYSQL_URL, "5.5.5-10.5.23-17-MariaDB-enterprise-log"),
    # Aurora MySQL 2 and TiDB strings, which the numeric parse reads as 5.7.2 and 5.7.25.
    (_MYSQL_URL, "5.7.mysql_aurora.2.11.2"),
    (_MYSQL_URL, "5.7.25-TiDB-v6.1.0"),
    # No version precedes the MariaDB token, so the server's version is unreadable.
    (_MYSQL_URL, "MariaDB-10.6.12"),
]


@pytest.mark.parametrize(("url", "version"), _SKIP_LOCKED_SERVERS)
def test_skip_locked_gate_accepts_servers_that_support_the_clause(url: str, version: str) -> None:
    pytest.importorskip("aiomysql", reason="needs the modupy[database] extra (aiomysql)")
    engine = create_async_engine(url)

    assert _supports_skip_locked(engine, version) is True
    _require_skip_locked(engine, version)


@pytest.mark.parametrize(("url", "version"), _PRE_SKIP_LOCKED_SERVERS)
def test_skip_locked_gate_refuses_servers_older_than_the_clause(url: str, version: str) -> None:
    """The refusal prints the server's own ``VERSION()`` and both families' minimums
    and names no family for the server: one string fits MySQL, MariaDB, Aurora and TiDB."""
    pytest.importorskip("aiomysql", reason="needs the modupy[database] extra (aiomysql)")
    from modulith import ConfigurationError

    engine = create_async_engine(url)

    assert _supports_skip_locked(engine, version) is False
    with pytest.raises(ConfigurationError) as refusal:
        _require_skip_locked(engine, version)
    message = str(refusal.value)
    assert repr(version) in message
    assert "MySQL 8.0.1 or newer" in message
    assert "MariaDB 10.6 or newer" in message
    assert "MySQL server" not in message
    assert "MariaDB server" not in message


@pytest.mark.parametrize(
    ("version", "parsed", "supported"),
    [
        ("10.6.12-8-MariaDB-enterprise", (6, 12, 8), True),
        ("10.5.23-MariaDB-1:10.5.23+maria~ubu2204", (11, 4, 2), False),
    ],
)
def test_skip_locked_gate_decides_from_the_reported_version_not_sqlalchemys_parse(
    version: str, parsed: tuple[int, ...], supported: bool
) -> None:
    """SQLAlchemy 2.1 keeps only the three numbers before the MariaDB token, so
    it reads ``10.6.12-8-MariaDB-enterprise`` as 6.12.8. The gate must judge the
    server by its own ``VERSION()``, whatever the dialect parsed."""
    pytest.importorskip("aiomysql", reason="needs the modupy[database] extra (aiomysql)")
    engine = create_async_engine(_MARIADB_URL)
    engine.dialect.server_version_info = parsed

    assert _supports_skip_locked(engine, version) is supported


def test_skip_locked_gate_refuses_a_mysql_server_whose_version_is_not_yet_known() -> None:
    pytest.importorskip("aiomysql", reason="needs the modupy[database] extra (aiomysql)")
    from modulith import ConfigurationError

    engine = create_async_engine(_MYSQL_URL)

    assert _supports_skip_locked(engine, None) is False
    with pytest.raises(ConfigurationError, match="version is unknown") as refusal:
        _require_skip_locked(engine, None)
    assert "MySQL 8.0.1 or newer" in str(refusal.value)
    assert "MariaDB 10.6 or newer" in str(refusal.value)


def test_skip_locked_gate_selects_lockable_dialects_only() -> None:
    pytest.importorskip("asyncpg", reason="needs the modupy[postgres] extra (asyncpg)")
    assert _supports_skip_locked(create_async_engine("postgresql+asyncpg://u@localhost/db"), None)
    assert not _supports_skip_locked(create_async_engine("sqlite+aiosqlite://"), None)


# ---------------------------------------------------------------------------
# Prune: by age, by count, and the never-touch-undelivered-rows guarantee
# ---------------------------------------------------------------------------


async def test_prune_no_retention_is_noop(engine: Any) -> None:
    broker = DatabaseBroker(engine=engine)
    await broker._ensure_schema()
    await _insert(engine, id="d", target="A", group="g", status="dead", age_seconds=99999)

    assert await broker.prune() == 0  # neither knob set -> deletes nothing
    assert await _all_ids(engine) == {"d"}


async def test_prune_by_age_deletes_old_terminal_rows_only(engine: Any) -> None:
    broker = DatabaseBroker(engine=engine)
    await broker._ensure_schema()
    await _insert(engine, id="old_done", target="A", group="g", status="done", age_seconds=100)
    await _insert(engine, id="old_dead", target="A", group="g", status="dead", age_seconds=100)
    # Undelivered rows must survive regardless of age — pruning them is loss.
    await _insert(
        engine, id="old_pending", target="A", group="g", status="pending", age_seconds=100
    )
    await _insert(
        engine, id="old_claimed", target="A", group="g", status="claimed", age_seconds=100
    )
    # A recent terminal row is younger than the cutoff -> kept.
    await _insert(engine, id="new_done", target="A", group="g", status="done", age_seconds=1)

    deleted = await broker.prune(retention_age_seconds=50)

    assert deleted == 2
    assert await _all_ids(engine) == {"old_pending", "old_claimed", "new_done"}


async def test_prune_by_count_keeps_newest_per_partition(engine: Any) -> None:
    broker = DatabaseBroker(engine=engine)
    await broker._ensure_schema()
    # Partition (A, g): 4 terminal rows, oldest -> newest.
    for i, age in enumerate((40, 30, 20, 10)):
        await _insert(engine, id=f"a{i}", target="A", group="g", status="done", age_seconds=age)
    # A different partition (B, g): 3 terminal rows — counted independently.
    for i, age in enumerate((25, 15, 5)):
        await _insert(engine, id=f"b{i}", target="B", group="g", status="dead", age_seconds=age)
    # A pending row in partition (A, g): not terminal -> never counted or pruned.
    await _insert(engine, id="pending", target="A", group="g", status="pending", age_seconds=99)

    deleted = await broker.prune(retention_count=2)

    assert deleted == 3  # A: 4 -> 2 (drop a0,a1); B: 3 -> 2 (drop b0)
    assert await _all_ids(engine) == {"a2", "a3", "b1", "b2", "pending"}


async def test_prune_age_then_count_compose(engine: Any) -> None:
    broker = DatabaseBroker(engine=engine)
    await broker._ensure_schema()
    # Three rows older than the age cutoff (age-pruned), three younger (survive
    # age; then count keeps the newest 2 of them).
    for i, age in enumerate((300, 290, 280)):
        await _insert(engine, id=f"old{i}", target="A", group="g", status="done", age_seconds=age)
    for i, age in enumerate((30, 20, 10)):
        await _insert(engine, id=f"new{i}", target="A", group="g", status="done", age_seconds=age)

    deleted = await broker.prune(retention_age_seconds=100, retention_count=2)

    # age drops old0/old1/old2 (3); count then drops new0 (oldest of the 3 left).
    assert deleted == 4
    assert await _all_ids(engine) == {"new1", "new2"}


async def test_prune_count_zero_deletes_all_terminal_but_keeps_undelivered(engine: Any) -> None:
    broker = DatabaseBroker(engine=engine)
    await broker._ensure_schema()
    await _insert(engine, id="done", target="A", group="g", status="done", age_seconds=5)
    await _insert(engine, id="dead", target="A", group="g", status="dead", age_seconds=5)
    await _insert(engine, id="pending", target="A", group="g", status="pending", age_seconds=5)
    await _insert(engine, id="claimed", target="A", group="g", status="claimed", age_seconds=5)

    deleted = await broker.prune(retention_count=0)  # keep zero terminal rows

    assert deleted == 2
    assert await _all_ids(engine) == {"pending", "claimed"}


# ---------------------------------------------------------------------------
# Consumer background prune loop
# ---------------------------------------------------------------------------


async def test_consumer_prune_loop_deletes_old_terminal_rows(engine: Any) -> None:
    broker = DatabaseBroker(engine=engine)
    await broker._ensure_schema()
    await _insert(
        engine, id="stale", target="A", group="modulith-inventory", status="dead", age_seconds=100
    )

    consumer = DatabaseConsumer(
        broker=broker,
        bus=InMemoryEventBus(),
        serializer=JsonEventSerializer(),
        consumer_name="inventory:1",
        group="modulith-inventory",
        targets=["A"],
        poll_interval_s=0.01,
        prune_interval_s=0.01,
        retention_age_seconds=1.0,
    )
    await consumer.start()
    try:
        assert consumer._prune_task is not None  # retention set -> loop running

        async def _pruned() -> bool:
            return "stale" not in await _all_ids(engine)

        await _until_async(_pruned)
    finally:
        await consumer.stop()
    assert consumer._prune_task is None  # cancelled and cleared by stop()


async def test_consumer_has_no_prune_task_without_retention(engine: Any) -> None:
    broker = DatabaseBroker(engine=engine)
    consumer = DatabaseConsumer(
        broker=broker,
        bus=InMemoryEventBus(),
        serializer=JsonEventSerializer(),
        consumer_name="inventory:1",
        group="modulith-inventory",
        targets=["A"],
        poll_interval_s=0.01,
    )
    await consumer.start()
    try:
        assert consumer._prune_task is None  # no retention -> no prune loop
    finally:
        await consumer.stop()


def test_prune_interval_zero_disables_even_with_retention() -> None:
    consumer = DatabaseConsumer(
        broker=DatabaseBroker(engine=object()),
        bus=InMemoryEventBus(),
        serializer=JsonEventSerializer(),
        consumer_name="c",
        group="g",
        targets=["A"],
        prune_interval_s=0.0,
        retention_age_seconds=60.0,
    )
    assert consumer._prune_enabled() is False


def test_prune_enabled_when_a_retention_knob_is_set() -> None:
    consumer = DatabaseConsumer(
        broker=DatabaseBroker(engine=object()),
        bus=InMemoryEventBus(),
        serializer=JsonEventSerializer(),
        consumer_name="c",
        group="g",
        targets=["A"],
        retention_count=100,
    )
    assert consumer._prune_enabled() is True


def test_make_db_consumer_reads_prune_config_from_broker_options(make_fake_app: Any) -> None:
    """I4 config wiring: the factory lifts retention settings out of
    ``[tool.modulith.broker_options]`` onto the consumer."""
    make_fake_app({"orders": ""})
    from modulith import configure

    configure(
        package="fakeapp",
        broker="database",
        broker_options={
            "url": "sqlite+aiosqlite:///:memory:",
            "poll_interval_ms": 250,
            "batch_size": 42,
            "retention_age_seconds": 3600,
            "retention_count": 100,
            "prune_interval_seconds": 30,
        },
    )
    _runtime.ensure_bootstrapped()

    assert _runtime.broker_registry is not None
    spec = ConsumerSpec(
        scheme="database",
        module_name="inventory",
        group="modulith-inventory",
        consumer_name="inventory:1",
        targets=("fakeapp.orders.WidgetCreated",),
        bus=InMemoryEventBus(),
        serializer=JsonEventSerializer(),
        broker_registry=_runtime.broker_registry,
    )
    consumer = _make_db_consumer(spec)

    assert isinstance(consumer, DatabaseConsumer)
    assert consumer._poll_interval_s == 0.25  # 250 ms -> seconds
    assert consumer._batch_size == 42
    assert consumer._retention_age_seconds == 3600.0
    assert consumer._retention_count == 100
    assert consumer._prune_interval_s == 30.0
    assert consumer._prune_enabled() is True


def test_make_db_consumer_uses_defaults_when_unconfigured(make_fake_app: Any) -> None:
    """No cadence/retention keys -> library defaults; prune ON via the 3-day
    terminal-row retention default (dead letters must not grow unboundedly)."""
    make_fake_app({"orders": ""})
    from modulith import configure
    from modulith.adapters.db_broker import (
        _DEFAULT_BATCH_SIZE,
        _DEFAULT_POLL_INTERVAL_S,
        _DEFAULT_RECLAIM_STALE_S,
        _DEFAULT_RETENTION_AGE_S,
        _MAX_DELIVERY_ATTEMPTS,
    )

    configure(
        package="fakeapp",
        broker="database",
        broker_options={"url": "sqlite+aiosqlite:///:memory:"},
    )
    _runtime.ensure_bootstrapped()

    assert _runtime.broker_registry is not None
    spec = ConsumerSpec(
        scheme="database",
        module_name="inventory",
        group="modulith-inventory",
        consumer_name="inventory:1",
        targets=("fakeapp.orders.WidgetCreated",),
        bus=InMemoryEventBus(),
        serializer=JsonEventSerializer(),
        broker_registry=_runtime.broker_registry,
    )
    consumer = _make_db_consumer(spec)

    assert isinstance(consumer, DatabaseConsumer)
    assert consumer._poll_interval_s == _DEFAULT_POLL_INTERVAL_S
    assert consumer._batch_size == _DEFAULT_BATCH_SIZE
    assert consumer._reclaim_stale_seconds == _DEFAULT_RECLAIM_STALE_S
    assert consumer._max_attempts == _MAX_DELIVERY_ATTEMPTS
    assert consumer._retention_age_seconds == _DEFAULT_RETENTION_AGE_S
    assert consumer._prune_enabled() is True


@pytest.mark.parametrize(
    "invalid_option",
    [
        {"poll_interval_ms": 0},
        {"poll_interval_ms": True},
        {"reclaim_stale_seconds": float("inf")},
        {"reclaim_stale_seconds": True},
        {"batch_size": True},
        {"batch_size": 1.5},
        {"dispatch_concurrency": True},
        {"dispatch_concurrency": 1.5},
        {"max_delivery_attempts": True},
        {"retention_age_seconds": 0},
        {"retention_age_seconds": True},
        {"retention_count": True},
        {"prune_interval_seconds": -1},
        {"prune_interval_seconds": True},
    ],
)
def test_make_db_consumer_rejects_invalid_numeric_config(
    make_fake_app: Any, invalid_option: dict[str, Any]
) -> None:
    make_fake_app({"orders": ""})
    from modulith import ConfigurationError, configure

    configure(
        package="fakeapp",
        broker="database",
        broker_options={
            "url": "sqlite+aiosqlite:///:memory:",
            **invalid_option,
        },
    )
    _runtime.ensure_bootstrapped()

    assert _runtime.broker_registry is not None
    spec = ConsumerSpec(
        scheme="database",
        module_name="inventory",
        group="modulith-inventory",
        consumer_name="inventory:1",
        targets=("fakeapp.orders.WidgetCreated",),
        bus=InMemoryEventBus(),
        serializer=JsonEventSerializer(),
        broker_registry=_runtime.broker_registry,
    )

    with pytest.raises(ConfigurationError):
        _make_db_consumer(spec)


@pytest.mark.parametrize(
    ("key", "value", "written"),
    [
        ("poll_interval_ms", -250, "-250"),
        ("poll_interval_ms", "-250", "'-250'"),
        ("poll_interval_ms", "abc", "'abc'"),
        ("reclaim_stale_seconds", -5, "-5"),
        ("prune_interval_seconds", -1, "-1"),
        ("retention_age_seconds", 0, "0"),
        ("batch_size", 0, "0"),
        ("batch_size", "abc", "'abc'"),
        ("dispatch_concurrency", -2, "-2"),
        ("max_delivery_attempts", 0, "0"),
        ("retention_count", -3, "-3"),
    ],
)
@pytest.mark.parametrize("from_env", [False, True])
def test_make_db_consumer_names_the_option_variable_and_value_it_rejects(
    make_fake_app: Any,
    monkeypatch: Any,
    key: str,
    value: Any,
    written: str,
    from_env: bool,
) -> None:
    """A bad value fails in the user's own unit, naming the option and its variable,
    not the seconds-based argument the consumer converts it into."""
    make_fake_app({"orders": ""})
    from modulith import ConfigurationError, configure

    options: dict[str, Any] = {"url": "sqlite+aiosqlite:///:memory:"}
    if from_env:
        monkeypatch.setenv(f"MODULITH_BROKER_{key.upper()}", str(value))
    else:
        options[key] = value
    configure(package="fakeapp", broker="database", broker_options=options)
    _runtime.ensure_bootstrapped()

    assert _runtime.broker_registry is not None
    spec = ConsumerSpec(
        scheme="database",
        module_name="inventory",
        group="modulith-inventory",
        consumer_name="inventory:1",
        targets=("fakeapp.orders.WidgetCreated",),
        bus=InMemoryEventBus(),
        serializer=JsonEventSerializer(),
        broker_registry=_runtime.broker_registry,
    )

    with pytest.raises(ConfigurationError) as rejected:
        _make_db_consumer(spec)

    message = str(rejected.value)
    assert f"{key} (MODULITH_BROKER_{key.upper()})" in message
    if not from_env:
        assert f"got {written}" in message


# ---------------------------------------------------------------------------
# I5a: engine factory — pooling (pg/mysql) + SQLite WAL/busy_timeout
# ---------------------------------------------------------------------------


def test_is_sqlite_url_classifies_backends() -> None:
    assert _is_sqlite_url("sqlite+aiosqlite:///x.db") is True
    assert _is_sqlite_url("sqlite:///:memory:") is True
    assert _is_sqlite_url("postgresql+asyncpg://u:p@h/db") is False
    assert _is_sqlite_url("mysql+aiomysql://u:p@h/db") is False


async def test_sqlite_engine_enables_wal_and_busy_timeout(tmp_path: Path) -> None:
    from sqlalchemy import text

    url = f"sqlite+aiosqlite:///{tmp_path / 'wal.db'}"
    engine = _create_engine(url, {"busy_timeout_ms": 1234})
    try:
        async with engine.connect() as conn:
            journal = (await conn.execute(text("PRAGMA journal_mode"))).scalar_one()
            busy = (await conn.execute(text("PRAGMA busy_timeout"))).scalar_one()
        assert str(journal).lower() == "wal"
        assert int(busy) == 1234
    finally:
        await engine.dispose()


async def test_sqlite_busy_timeout_defaults_when_unset(tmp_path: Path) -> None:
    from sqlalchemy import text

    from modulith.adapters.db_broker import _DEFAULT_SQLITE_BUSY_TIMEOUT_MS

    url = f"sqlite+aiosqlite:///{tmp_path / 'wal2.db'}"
    engine = _create_engine(url, {})
    try:
        async with engine.connect() as conn:
            busy = (await conn.execute(text("PRAGMA busy_timeout"))).scalar_one()
        assert int(busy) == _DEFAULT_SQLITE_BUSY_TIMEOUT_MS
    finally:
        await engine.dispose()


async def test_pool_options_applied_for_non_sqlite() -> None:
    pytest.importorskip("asyncpg", reason="needs the modupy[postgres] extra (asyncpg)")
    # No connection is opened (create_async_engine is lazy) — inspect the pool.
    engine = _create_engine(
        "postgresql+asyncpg://user:pass@localhost/db", {"pool_size": 7, "max_overflow": 3}
    )
    try:
        assert engine.sync_engine.pool.size() == 7
    finally:
        await engine.dispose()


async def test_sqlite_file_pool_defaults_to_single_connection(tmp_path: Path) -> None:
    """File-backed SQLite defaults to pool_size=1 / max_overflow=0 — a wider
    pool only amplifies SQLITE_BUSY under concurrent dispatch."""
    from sqlalchemy import text

    url = f"sqlite+aiosqlite:///{tmp_path / 'nopool.db'}"
    engine = _create_engine(url, {})
    try:
        assert engine.sync_engine.pool.size() == 1
        assert engine.sync_engine.pool._max_overflow == 0
        async with engine.connect() as conn:
            assert (await conn.execute(text("SELECT 1"))).scalar_one() == 1
    finally:
        await engine.dispose()


# ---------------------------------------------------------------------------
# I5b: env-override resolution
# ---------------------------------------------------------------------------


def test_broker_opt_prefers_env_over_options(monkeypatch: Any) -> None:
    monkeypatch.setenv("MODULITH_BROKER_URL", "sqlite+aiosqlite:///env.db")
    assert (
        _broker_opt({"url": "sqlite+aiosqlite:///file.db"}, "url", "URL")
        == "sqlite+aiosqlite:///env.db"
    )


def test_broker_opt_blank_env_is_treated_as_unset(monkeypatch: Any) -> None:
    monkeypatch.setenv("MODULITH_BROKER_URL", "")
    assert _broker_opt({"url": "from-options"}, "url", "URL") == "from-options"


@pytest.mark.parametrize("blank", [" ", "   ", "\t", " \n "])
def test_broker_opt_whitespace_only_env_is_treated_as_unset(monkeypatch: Any, blank: str) -> None:
    monkeypatch.setenv("MODULITH_BROKER_URL", blank)
    assert _broker_opt({"url": "from-options"}, "url", "URL") == "from-options"


def test_broker_opt_falls_back_to_none(monkeypatch: Any) -> None:
    monkeypatch.delenv("MODULITH_BROKER_POOL_SIZE", raising=False)
    assert _broker_opt({}, "pool_size", "POOL_SIZE") is None


async def test_pool_size_env_override_reaches_engine(monkeypatch: Any) -> None:
    """``MODULITH_BROKER_POOL_SIZE`` sizes the pool with no subtable value — the
    engine factory must resolve pool options env>subtable like every other
    broker option (the module docstring documents these as env-resolvable, and
    pool sizing is a per-deployment value operators tune without editing
    pyproject)."""
    pytest.importorskip("asyncpg", reason="needs the modupy[postgres] extra (asyncpg)")
    monkeypatch.setenv("MODULITH_BROKER_POOL_SIZE", "9")
    engine = _create_engine("postgresql+asyncpg://user:pass@localhost/db", {})
    try:
        assert engine.sync_engine.pool.size() == 9
    finally:
        await engine.dispose()


async def test_max_overflow_env_override_reaches_engine(monkeypatch: Any) -> None:
    """``MODULITH_BROKER_MAX_OVERFLOW`` overrides overflow with no subtable value."""
    pytest.importorskip("asyncpg", reason="needs the modupy[postgres] extra (asyncpg)")
    monkeypatch.setenv("MODULITH_BROKER_MAX_OVERFLOW", "4")
    engine = _create_engine("postgresql+asyncpg://user:pass@localhost/db", {})
    try:
        assert engine.sync_engine.pool._max_overflow == 4
    finally:
        await engine.dispose()


@pytest.mark.parametrize(
    ("options", "env", "pre_ping"),
    [
        ({}, None, True),
        ({"pool_pre_ping": True}, None, True),
        ({"pool_pre_ping": False}, None, False),
        ({}, "false", False),
        ({}, "False", False),  # how `modulith run` hands a TOML false to its workers
        ({"pool_pre_ping": False}, " YES ", True),  # the environment wins
    ],
)
async def test_pool_pre_ping_turns_the_connection_check_off(
    monkeypatch: Any, options: dict[str, Any], env: str | None, pre_ping: bool
) -> None:
    """A server URL's engine tests a pooled connection at checkout unless
    ``pool_pre_ping`` or ``MODULITH_BROKER_POOL_PRE_PING`` is false. Before,
    both were ignored and only an engine of one's own could turn it off."""
    pytest.importorskip("asyncpg", reason="needs the modupy[postgres] extra (asyncpg)")
    if env is None:
        monkeypatch.delenv("MODULITH_BROKER_POOL_PRE_PING", raising=False)
    else:
        monkeypatch.setenv("MODULITH_BROKER_POOL_PRE_PING", env)
    engine = _create_engine("postgresql+asyncpg://user:pass@localhost/db", options)
    try:
        assert engine.sync_engine.pool._pre_ping is pre_ping
    finally:
        await engine.dispose()


async def test_pool_pre_ping_does_not_apply_to_sqlite(tmp_path: Path) -> None:
    engine = _create_engine(f"sqlite+aiosqlite:///{tmp_path / 'b.db'}", {"pool_pre_ping": True})
    try:
        assert engine.sync_engine.pool._pre_ping is False
    finally:
        await engine.dispose()


@pytest.mark.parametrize("value", ["maybe", "on", 1, 0, 1.0])
def test_pool_pre_ping_rejects_a_non_boolean_naming_the_option(
    monkeypatch: Any, value: object
) -> None:
    from modulith import ConfigurationError

    pytest.importorskip("asyncpg", reason="needs the modupy[postgres] extra (asyncpg)")
    monkeypatch.delenv("MODULITH_BROKER_POOL_PRE_PING", raising=False)
    match = r"pool_pre_ping \(MODULITH_BROKER_POOL_PRE_PING\) must be true or false"
    with pytest.raises(ConfigurationError, match=match):
        _create_engine("postgresql+asyncpg://user:pass@localhost/db", {"pool_pre_ping": value})
    if isinstance(value, str):
        monkeypatch.setenv("MODULITH_BROKER_POOL_PRE_PING", value)
        with pytest.raises(ConfigurationError, match=match):
            _create_engine("postgresql+asyncpg://user:pass@localhost/db", {})


@pytest.mark.parametrize("driver", ["aiomysql", "asyncmy"])
async def test_the_mysql_connection_check_passes_reconnect_false(driver: str) -> None:
    """SQLAlchemy before 2.0.50 adapts the driver's ping as ``ping(reconnect)``
    with no default, and its own check calls ``ping()`` once PyMySQL 1.2 is
    installed: every check of a pooled MySQL connection raised ``TypeError``,
    so most broker calls failed. modupy's check passes ``reconnect=False``."""
    pytest.importorskip(driver, reason=f"needs the {driver} driver")

    class Adapter:  # SQLAlchemy 2.0.49's aiomysql and asyncmy connection adapters
        def __init__(self) -> None:
            self.reconnects: list[bool] = []

        def ping(self, reconnect: bool) -> None:
            self.reconnects.append(reconnect)

    engine = _create_server_engine(f"mysql+{driver}://user:pass@localhost/db", True)
    try:
        adapter = Adapter()
        dialect: Any = engine.dialect
        assert dialect.do_ping(adapter) is True
        assert adapter.reconnects == [False]
    finally:
        await engine.dispose()


@pytest.fixture
def fresh_pool_class() -> Any:
    """``_checkin_safe_pool`` built again for this test, and again after it."""
    _checkin_safe_pool.cache_clear()
    yield
    _checkin_safe_pool.cache_clear()


def _invalidate_without_soft(self: Any, e: BaseException | None = None) -> None:
    """A ``_ConnectionRecord.invalidate`` whose release dropped ``soft``."""


def _invalidate_with_a_reason(
    self: Any, e: BaseException | None = None, soft: bool = False, reason: str = ""
) -> None:
    """A ``_ConnectionRecord.invalidate`` whose release added a parameter the
    pool passes, which the override would refuse with ``TypeError``."""


def _checkin_failed_keyword_only(
    self: Any, *, err: BaseException, _fairy_was_created: bool = True
) -> None:
    """A ``_ConnectionRecord._checkin_failed`` whose release made its
    parameters keyword-only."""


_BASE = "sqlalchemy.pool.base."


@pytest.mark.parametrize(
    ("internal", "replacement", "named"),
    [
        (_BASE + "_ConnectionRecord", None, "no " + _BASE + "_ConnectionRecord"),
        (_BASE + "Pool._create_connection", None, "no Pool._create_connection"),
        (_BASE + "_ConnectionFairy", None, "no " + _BASE + "_ConnectionFairy"),
        (_BASE + "_ConnectionRecord.fairy_ref", None, "no _ConnectionRecord.fairy_ref"),
        (
            _BASE + "_ConnectionRecord.dbapi_connection",
            None,
            "no _ConnectionRecord.dbapi_connection",
        ),
        (_BASE + "_ConnectionFairy.dbapi_connection", None, "no _ConnectionFairy.dbapi_connection"),
        (
            _BASE + "_ConnectionFairy._connection_record",
            None,
            "no _ConnectionFairy._connection_record",
        ),
        (
            _BASE + "_ConnectionRecord.invalidate",
            _invalidate_without_soft,
            "_ConnectionRecord.invalidate(self, e=None), "
            "where modupy's pool needs (self, e=None, soft=False)",
        ),
        (
            _BASE + "_ConnectionRecord.invalidate",
            _invalidate_with_a_reason,
            "_ConnectionRecord.invalidate(self, e=None, soft=False, reason=''), "
            "where modupy's pool needs (self, e=None, soft=False)",
        ),
        (
            _BASE + "_ConnectionRecord._checkin_failed",
            _checkin_failed_keyword_only,
            "_ConnectionRecord._checkin_failed(self, *, err, _fairy_was_created=True), "
            "where modupy's pool needs (self, err, _fairy_was_created=True)",
        ),
        (_BASE + "_ConnectionRecord.checkin", None, "no _ConnectionRecord.checkin"),
        (_BASE + "_ConnectionRecord._checkin_failed", None, "no _ConnectionRecord._checkin_failed"),
    ],
)
async def test_without_the_sqlalchemy_internals_the_engine_uses_sqlalchemys_pool(
    monkeypatch: Any,
    caplog: Any,
    fresh_pool_class: Any,
    internal: str,
    replacement: Any,
    named: str,
) -> None:
    """A SQLAlchemy release without an internal the pool fix needs, or with
    a method that takes other arguments, gets SQLAlchemy's own pool and a
    WARNING naming the release and the internal. Before, every PostgreSQL and
    MySQL broker refused to start with an error that blamed its URL. The
    WARNING said a method that takes other arguments was missing; it now
    shows the method's parameters and the ones the pool needs."""
    import sqlalchemy
    from sqlalchemy.pool import AsyncAdaptedQueuePool

    pytest.importorskip("asyncpg", reason="needs the modupy[postgres] extra (asyncpg)")
    if replacement is None:
        monkeypatch.delattr(internal)
    else:
        monkeypatch.setattr(internal, replacement)
    with caplog.at_level(logging.WARNING, logger="modulith.adapters.db"):
        broker = DatabaseBroker("postgresql+asyncpg://user:pass@localhost/db")
    try:
        assert type(broker.engine.sync_engine.pool) is AsyncAdaptedQueuePool
        assert [record.getMessage() for record in caplog.records] == [
            f"SQLAlchemy {sqlalchemy.__version__} has {named}, so the database broker "
            "and outbox engines use SQLAlchemy's own pool: a call cancelled while that pool "
            "closes a connection can keep the connection's pool slot until garbage collection"
        ]
    finally:
        await broker.close()


def test_the_installed_sqlalchemy_has_every_internal_the_pool_fix_uses() -> None:
    from modulith.adapters.db_broker import _missing_pool_internal

    assert _missing_pool_internal() is None


def _interrupt_the_close(pool: Any) -> None:
    """Make the pool's next connection close end as a cancel delivered inside
    the asyncpg or aiomysql close does: closed, then ``CancelledError``."""
    from sqlalchemy import event

    def close(dbapi_connection: Any, _record: Any) -> None:
        event.remove(pool, "close", close)
        dbapi_connection.close()
        raise asyncio.CancelledError

    event.listen(pool, "close", close)


async def test_a_server_engine_takes_the_callers_pool_class() -> None:
    engine = _create_server_engine(
        "postgresql+asyncpg://user:pass@localhost/db", True, poolclass=NullPool
    )

    assert isinstance(engine.sync_engine.pool, NullPool)


async def test_the_pool_logs_under_sqlalchemys_name(caplog: pytest.LogCaptureFixture) -> None:
    """An application that logs at INFO does not see the pool's own lines."""
    caplog.set_level(logging.INFO)
    engine = _create_server_engine("postgresql+asyncpg://user:pass@localhost/db", True)

    await engine.dispose()

    assert caplog.messages == []
    assert engine.sync_engine.pool.logger.name == "sqlalchemy.pool.impl.AsyncAdaptedQueuePool"


async def test_the_pool_frees_the_slot_when_a_cancel_interrupts_dropping_a_closed_connection(
    tmp_path: Path,
) -> None:
    """The check finds a pooled connection closed and a cancel interrupts its
    close: the slot is free at once, though the cancel's traceback still holds
    the call's connection. SQLAlchemy's own pool, on every release up to 2.1.8
    at least, keeps the slot until that connection is garbage collected, so
    this fails if SQLAlchemy stops building modupy's connection records."""
    engine = _create_server_engine(
        f"sqlite+aiosqlite:///{tmp_path / 'p.db'}", True, pool_size=1, max_overflow=0
    )
    pool = engine.sync_engine.pool
    dialect: Any = engine.dialect
    try:
        async with engine.connect():  # a new connection skips the check
            pass
        dialect.do_ping = lambda _dbapi_connection: False
        _interrupt_the_close(pool)
        with pytest.raises(asyncio.CancelledError) as cancelled:
            async with engine.connect():
                pass
        assert pool.checkedout() == 0
        del cancelled
    finally:
        await engine.dispose()


async def test_the_pool_frees_the_slot_when_a_cancel_interrupts_a_calls_invalidate(
    tmp_path: Path,
) -> None:
    """A cancelled query makes SQLAlchemy drop the call's connection, and the
    cancel arrives again inside that close: the slot is free at once, and the
    call's connection no longer refers to it. On SQLAlchemy before 2.0.55 and
    2.1.5 its own pool kept the slot (on aiomysql until garbage collection)."""
    from sqlalchemy import text

    engine = _create_server_engine(
        f"sqlite+aiosqlite:///{tmp_path / 'p.db'}", False, pool_size=1, max_overflow=0
    )
    pool = engine.sync_engine.pool
    try:
        async with engine.connect() as conn:
            _interrupt_the_close(pool)
            with pytest.raises(asyncio.CancelledError):
                await conn.invalidate()
            assert pool.checkedout() == 0
        async with engine.connect() as conn:
            assert (await conn.execute(text("SELECT 1"))).scalar_one() == 1
            assert pool.checkedout() == 1
    finally:
        await engine.dispose()


async def test_busy_timeout_env_override_reaches_sqlite(tmp_path: Path, monkeypatch: Any) -> None:
    """A configured wait larger than the write budget is capped."""
    from sqlalchemy import text

    from modulith.adapters.db_broker import _SQLITE_BUSY_TOTAL_BUDGET_S

    monkeypatch.setenv("MODULITH_BROKER_BUSY_TIMEOUT_MS", "99999")
    url = f"sqlite+aiosqlite:///{tmp_path / 'envbusy.db'}"
    engine = _create_engine(url, {})
    try:
        async with engine.connect() as conn:
            busy = (await conn.execute(text("PRAGMA busy_timeout"))).scalar_one()
        assert int(busy) == int(_SQLITE_BUSY_TOTAL_BUDGET_S * 1000)
    finally:
        await engine.dispose()


def test_sqlite_busy_timeout_must_be_positive(tmp_path: Path) -> None:
    from modulith import ConfigurationError

    with pytest.raises(ConfigurationError, match="busy_timeout_ms"):
        _create_engine(
            f"sqlite+aiosqlite:///{tmp_path / 'invalid-busy.db'}",
            {"busy_timeout_ms": 0},
        )


# ---------------------------------------------------------------------------
# I5c: subscribe upsert refreshes updated_at (proves ON CONFLICT DO UPDATE ran)
# ---------------------------------------------------------------------------


async def test_subscribe_upsert_refreshes_updated_at(engine: Any) -> None:
    from sqlalchemy import select

    broker = DatabaseBroker(engine=engine)
    _, subscription, _ = broker_schema()

    async def _updated_at() -> Any:
        async with engine.connect() as conn:
            result = await conn.execute(select(subscription.c.updated_at))
            return result.scalar_one()

    await broker.subscribe(["A"], "g")
    first = await _updated_at()
    await asyncio.sleep(0.01)
    await broker.subscribe(["A"], "g")  # conflict -> DO UPDATE, not a crash
    second = await _updated_at()

    assert await _row_count(engine, table=subscription) == 1  # still one row
    assert second > first  # updated_at advanced -> the update branch ran


# ---------------------------------------------------------------------------
# I5d: SQLITE_BUSY retry wrapper
# ---------------------------------------------------------------------------


def test_is_sqlite_locked_detects_locked_operational_error() -> None:
    from sqlalchemy.exc import IntegrityError, OperationalError

    locked = OperationalError("stmt", {}, Exception("database is locked"))
    other = OperationalError("stmt", {}, Exception("no such table: x"))
    integrity = IntegrityError("stmt", {}, Exception("database is locked"))

    assert _is_sqlite_locked(locked) is True
    assert _is_sqlite_locked(other) is False
    # Only OperationalError is retryable, even if the text mentions a lock.
    assert _is_sqlite_locked(integrity) is False
    assert _is_sqlite_locked(RuntimeError("database is locked")) is False


class _FlakyBegin:
    def __init__(self, engine: _FlakyEngine) -> None:
        self._engine = engine

    async def __aenter__(self) -> object:
        self._engine.begins += 1
        if self._engine.begins <= self._engine.fail_times:
            from sqlalchemy.exc import OperationalError

            raise OperationalError("stmt", {}, Exception(self._engine.error_text))
        return object()  # a stand-in "connection" the op never touches

    async def __aexit__(self, *_: Any) -> bool:
        return False


class _FlakyEngine:
    """Minimal async-engine stand-in whose begin() raises a chosen error the
    first ``fail_times`` calls, then succeeds — for deterministic retry tests."""

    def __init__(self, *, fail_times: int, error_text: str = "database is locked") -> None:
        self.fail_times = fail_times
        self.error_text = error_text
        self.begins = 0
        self.dialect = SimpleNamespace(name="sqlite")

    def begin(self) -> _FlakyBegin:
        return _FlakyBegin(self)


async def test_write_retries_transient_sqlite_lock_then_succeeds() -> None:
    broker = DatabaseBroker(engine=_FlakyEngine(fail_times=2))
    ran = {"n": 0}

    async def op(_conn: Any) -> str:
        ran["n"] += 1
        return "ok"

    result = await broker._write(op)

    assert result == "ok"
    assert ran["n"] == 1  # op ran exactly once, after two failed begins
    assert broker._engine.begins == 3  # two lock failures + one success


async def test_write_gives_up_after_max_retries() -> None:
    from sqlalchemy.exc import OperationalError

    broker = DatabaseBroker(engine=_FlakyEngine(fail_times=99))

    async def op(_conn: Any) -> None:
        pass

    with pytest.raises(OperationalError):
        await broker._write(op)
    assert broker._engine.begins == _SQLITE_BUSY_MAX_RETRIES  # bounded, not infinite


async def test_write_reports_budget_exhaustion_as_a_timeout_wherever_the_lock_hits(
    monkeypatch: Any,
) -> None:
    """A driver may defer BEGIN, so the same contention surfaces either on the
    transaction or on the first statement inside it. Exhausting the wall budget
    must look the same to the caller either way — otherwise the error type
    depends on how warm the connection pool happened to be — while the driver's
    own error stays reachable as the cause."""
    from sqlalchemy.exc import OperationalError

    import modulith.adapters.db_broker as db_broker_module

    monkeypatch.setattr(db_broker_module, "_SQLITE_BUSY_TOTAL_BUDGET_S", 0.05)
    broker = DatabaseBroker(engine=_FlakyEngine(fail_times=0))

    async def locked_op(_conn: Any) -> None:
        await asyncio.sleep(0.06)
        raise OperationalError("stmt", {}, Exception("database is locked"))

    with pytest.raises(TimeoutError) as excinfo:
        await broker._write(locked_op)

    assert broker._engine.begins == 1  # the budget stops it, not the retry cap
    assert isinstance(excinfo.value.__cause__, OperationalError)


async def test_write_does_not_retry_non_lock_errors() -> None:
    from sqlalchemy.exc import OperationalError

    broker = DatabaseBroker(engine=_FlakyEngine(fail_times=99, error_text="no such table: x"))

    async def op(_conn: Any) -> None:
        pass

    with pytest.raises(OperationalError):
        await broker._write(op)
    assert broker._engine.begins == 1  # non-lock error propagates on first try


class _BlockedBegin:
    def __init__(self, entered: asyncio.Event) -> None:
        self._entered = entered
        self._release = asyncio.Event()

    async def __aenter__(self) -> object:
        self._entered.set()
        await self._release.wait()
        return object()

    async def __aexit__(self, *_: Any) -> bool:
        return False


class _BlockedEngine:
    def __init__(self, dialect: str = "sqlite") -> None:
        self.entered = asyncio.Event()
        self._begin = _BlockedBegin(self.entered)
        self.dialect = SimpleNamespace(name=dialect)

    def begin(self) -> _BlockedBegin:
        return self._begin


# Liveness budget for "this must finish on its own". Deliberately enormous
# relative to every write budget under test: it exists only to turn a hang into
# a failure, never to measure one, so no amount of machine load can trip it.
_MUST_SETTLE_SECONDS = 30.0


async def _settled(coro: Any, what: str) -> asyncio.Task[Any]:
    """Run ``coro`` to completion, failing the test if it hangs instead.

    Returns the finished task so the caller can assert on its outcome. This is
    not ``asyncio.wait_for``: wait_for raises ``TimeoutError`` itself, which is
    indistinguishable from the ``TimeoutError`` a write budget raises, so a
    test asserting "the budget fired" would pass just as happily when the
    budget never fired at all.
    """
    task = asyncio.ensure_future(coro)
    _done, pending = await asyncio.wait({task}, timeout=_MUST_SETTLE_SECONDS)
    if pending:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        pytest.fail(f"{what} never settled within {_MUST_SETTLE_SECONDS}s")
    return task


async def test_write_deadline_bounds_a_blocked_operation(monkeypatch: Any) -> None:
    """A write that never gets its connection is bounded by the connection
    wait, which is kept apart from the lock budget."""
    import modulith.adapters.db_broker as db_broker_module

    monkeypatch.setattr(db_broker_module, "_SQLITE_CONNECTION_WAIT_S", 0.05)
    broker = DatabaseBroker(engine=_BlockedEngine())

    async def op(_conn: Any) -> None:
        pytest.fail("a blocked transaction must not enter the operation")

    task = await _settled(broker._write(op), "a write blocked on begin()")

    with pytest.raises(TimeoutError, match="no connection from the broker's pool"):
        task.result()


class _FakeMySQLConnection:
    """Records GET_LOCK/RELEASE_LOCK and answers from a scripted contention."""

    def __init__(self, engine: _FakeMySQLEngine) -> None:
        self._engine = engine
        self._in_transaction = False
        self.invalidated = False

    async def __aenter__(self) -> _FakeMySQLConnection:
        self._engine.checked_out += 1
        self._engine.peak_checked_out = max(self._engine.peak_checked_out, self._engine.checked_out)
        return self

    async def __aexit__(self, *_: Any) -> bool:
        self._engine.checked_out -= 1
        return False

    async def begin(self) -> Any:
        self._in_transaction = True
        return SimpleNamespace(
            is_active=True,
            commit=self._end,
            rollback=self._end,
        )

    async def _end(self) -> None:
        self._in_transaction = False

    rollback = _end

    def in_transaction(self) -> bool:
        return self._in_transaction

    async def execute(self, statement: Any, parameters: Any = None) -> Any:
        sql = str(statement)
        if "GET_LOCK" in sql:
            self._engine.lock_calls.append(parameters["name"])
            granted = self._engine.grant_after <= 0
            self._engine.grant_after -= 1
            # Nothing is held across the boundary of a refused attempt, so the
            # connection this attempt used goes straight back to the pool.
            assert self._engine.checked_out == 1, "a retry must not stack connections"
            return SimpleNamespace(scalar_one=lambda: 1 if granted else 0)
        if "RELEASE_LOCK" in sql:
            self._engine.released.append(parameters["name"])
            return SimpleNamespace(scalar_one=lambda: 1)
        raise AssertionError(f"unexpected statement: {sql}")


class _FakeMySQLEngine:
    def __init__(self, grant_after: int) -> None:
        self.dialect = SimpleNamespace(name="mysql")
        self.grant_after = grant_after
        self.checked_out = 0
        self.peak_checked_out = 0
        self.lock_calls: list[str] = []
        self.released: list[str] = []

    def connect(self) -> _FakeMySQLConnection:
        return _FakeMySQLConnection(self)


async def test_mysql_target_lock_hands_its_connection_back_between_attempts() -> None:
    """A publisher queueing on a contended target must not hoard a connection.

    MySQL named locks are connection-scoped, so waiting inside a single
    ``GET_LOCK`` for the whole target-lock budget keeps that pooled connection
    checked out for the entire wait. A handful of publishers contending on one
    target then occupy every slot in the pool, and unrelated claims, acks and
    prunes start failing with a QueuePool timeout against a perfectly healthy
    database. Each attempt must therefore wait only its own short slice and
    return the connection before retrying.
    """
    import modulith.adapters.db_broker as db_broker_module

    engine = _FakeMySQLEngine(grant_after=2)
    broker = DatabaseBroker(engine=engine)
    calls: list[Any] = []

    async def operation(conn: Any) -> str:
        calls.append(conn)
        return "done"

    result = await broker._write_target_locked(["fakeapp.orders.WidgetCreated"], operation)

    assert result == "done"
    assert len(calls) == 1
    # Three attempts: refused, refused, granted — each on its own connection.
    assert len(engine.lock_calls) == 3
    assert engine.peak_checked_out == 1
    assert engine.checked_out == 0
    # Only the winning attempt holds a lock, and it releases it.
    assert engine.released == [engine.lock_calls[-1]]
    # The per-attempt wait is a slice of the budget, never the whole thing.
    assert db_broker_module._TARGET_LOCK_ATTEMPT_WAIT_S < db_broker_module._TARGET_LOCK_TIMEOUT_S


async def test_mysql_target_lock_gives_up_at_the_overall_budget(monkeypatch: Any) -> None:
    """The retry loop is bounded by the total budget, not by attempt count."""
    import modulith.adapters.db_broker as db_broker_module

    monkeypatch.setattr(db_broker_module, "_TARGET_LOCK_TIMEOUT_S", 0.0)
    engine = _FakeMySQLEngine(grant_after=10**6)  # never granted
    broker = DatabaseBroker(engine=engine)

    async def operation(_conn: Any) -> None:
        pytest.fail("the operation must not run without the lock")

    with pytest.raises(RuntimeError, match="timed out acquiring database broker target lock"):
        await broker._write_target_locked(["fakeapp.orders.WidgetCreated"], operation)

    assert engine.checked_out == 0
    assert engine.released == []


async def test_real_sqlite_write_lock_times_out_without_late_mutation(
    tmp_path: Path,
    monkeypatch: Any,
) -> None:
    """A write that loses the database lock must give up, not land later.

    Against a real file held by another connection's BEGIN IMMEDIATE, the
    budget must raise rather than block forever — and once the holder releases,
    the abandoned INSERT must not still appear.
    """
    import sqlite3

    from sqlalchemy import insert

    import modulith.adapters.db_broker as db_broker_module

    monkeypatch.setattr(db_broker_module, "_SQLITE_BUSY_TOTAL_BUDGET_S", 0.1)
    db_path = tmp_path / "real-write-deadline.db"
    broker = DatabaseBroker(
        url=f"sqlite+aiosqlite:///{db_path}",
        engine_options={"busy_timeout_ms": 10},
    )
    lock = sqlite3.connect(db_path, timeout=0.1, isolation_level=None)
    try:
        await broker._ensure_schema()
        _, subscription, _ = broker_schema()
        lock.execute("BEGIN IMMEDIATE")

        async def insert_subscription(conn: Any) -> None:
            await conn.execute(
                insert(subscription).values(
                    target="late.Event",
                    consumer_group="late-group",
                    updated_at=datetime.now(UTC),
                )
            )

        task = await _settled(
            broker._write(insert_subscription),
            "a write blocked by another connection's BEGIN IMMEDIATE",
        )
        with pytest.raises(TimeoutError):
            task.result()

        lock.rollback()
        await asyncio.sleep(0.1)
        row = lock.execute(
            "SELECT COUNT(*) FROM broker_subscription "
            "WHERE target='late.Event' AND consumer_group='late-group'"
        ).fetchone()
        assert row == (0,)
    finally:
        if lock.in_transaction:
            lock.rollback()
        lock.close()
        await broker.close()


async def test_write_budget_does_not_abort_an_operation_already_in_progress(
    engine: Any,
    monkeypatch: Any,
    skip_loop_time: Callable[[float], None],
) -> None:
    """The budget bounds waiting for the transaction, never the work itself.

    A bulk delete over a large table legitimately outruns it, and cancelling
    that mid-flight raised a ``TimeoutError`` — which ``_is_sqlite_locked``
    cannot match, so it was never retried — while the database may already have
    committed the transaction being abandoned.
    """
    import modulith.adapters.db_broker as db_broker_module

    monkeypatch.setattr(db_broker_module, "_SQLITE_BUSY_TOTAL_BUDGET_S", 60.0)
    broker = DatabaseBroker(engine=engine)
    await broker._ensure_schema()
    _, subscription, _ = broker_schema()

    async def slow_insert(conn: Any) -> str:
        from sqlalchemy import insert

        skip_loop_time(61.0)
        await asyncio.sleep(0.01)
        await conn.execute(
            insert(subscription).values(
                target="slow.Event",
                consumer_group="slow-group",
                updated_at=datetime.now(UTC),
            )
        )
        return "committed"

    assert await broker._write(slow_insert) == "committed"
    assert await _row_count(engine, table=subscription) == 1


@pytest.mark.parametrize("dialect", ["postgresql", "mysql"])
async def test_write_preserves_server_database_blocking_semantics(
    monkeypatch: Any,
    dialect: str,
) -> None:
    import modulith.adapters.db_broker as db_broker_module

    monkeypatch.setattr(db_broker_module, "_SQLITE_BUSY_TOTAL_BUDGET_S", 0.01)
    engine = _BlockedEngine(dialect)
    broker = DatabaseBroker(engine=engine)

    async def op(_conn: Any) -> str:
        return "ok"

    task = asyncio.create_task(broker._write(op))
    await asyncio.wait_for(engine.entered.wait(), timeout=60.0)
    await asyncio.sleep(0.03)
    engine._begin._release.set()

    assert await asyncio.wait_for(task, timeout=1.0) == "ok"


async def test_write_propagates_external_cancellation() -> None:
    engine = _BlockedEngine()
    broker = DatabaseBroker(engine=engine)

    async def op(_conn: Any) -> None:
        pytest.fail("a blocked transaction must not enter the operation")

    task = asyncio.create_task(broker._write(op))
    await asyncio.wait_for(engine.entered.wait(), timeout=60.0)
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task


# ---------------------------------------------------------------------------
# HIGH-1: owner/status guard on ack / fail / dead_letter
#
# Without the guard, a late write from a healthy-but-slow consumer whose row
# was already reclaimed (and possibly dead-lettered) by a peer can resurrect a
# terminal row or steal another owner's row. Every completion path must be a
# compare-and-swap on ``status='claimed' AND claimed_by=:consumer_name``.
# ---------------------------------------------------------------------------


async def test_fail_on_terminal_dead_row_is_noop(engine: Any) -> None:
    """A late fail() on an already-dead row (a peer reclaimed it, hit the cap,
    and dead-lettered it) must NOT resurrect it to 'pending'."""
    broker = DatabaseBroker(engine=engine)
    await broker._ensure_schema()
    await _insert_ex(engine, id="r1", status="dead", attempts=5, claimed_by=None)

    assert await broker.fail("r1", "late failure", consumer_name="c1", max_attempts=5) is False

    assert await _fetch_row(engine, "r1") == ("dead", 5, None)  # unchanged


async def test_fail_on_row_owned_by_peer_is_noop(engine: Any) -> None:
    """A late fail() from c1 on a row currently claimed by c2 must not touch
    c2's in-flight row."""
    broker = DatabaseBroker(engine=engine)
    await broker._ensure_schema()
    await _insert_ex(engine, id="r1", status="claimed", attempts=0, claimed_by="c2")

    assert await broker.fail("r1", "late failure", consumer_name="c1", max_attempts=5) is False

    assert await _fetch_row(engine, "r1") == ("claimed", 0, "c2")  # still c2's


async def test_fail_derives_attempts_from_db_not_caller(engine: Any) -> None:
    """The new attempt count is read from the row inside the txn, not from a
    caller snapshot — so it is correct even after a reclaim changed it."""
    broker = DatabaseBroker(engine=engine)
    await broker._ensure_schema()
    await _insert_ex(engine, id="below", status="claimed", attempts=3, claimed_by="c1")
    await _insert_ex(engine, id="atcap", status="claimed", attempts=4, claimed_by="c1")

    assert await broker.fail("below", "boom", consumer_name="c1", max_attempts=5) is True
    assert await broker.fail("atcap", "boom", consumer_name="c1", max_attempts=5) is True

    below = await _fetch_row(engine, "below")
    atcap = await _fetch_row(engine, "atcap")
    assert below[0] == "pending" and below[1] == 4 and below[2] is None
    assert atcap[0] == "dead" and atcap[1] == 5 and atcap[2] is None  # 4+1 hits cap


async def test_claim_leaves_the_stale_claims_of_rows_its_caller_still_runs(engine: Any) -> None:
    """A consumer's claim skips the lapsed claim of a row its listener still runs,
    so it never starts a second copy of it, and reclaims the other stale claims."""
    broker = DatabaseBroker(engine=engine)
    await broker._ensure_schema()
    await _insert_ex(engine, id="running", status="claimed", claimed_by="c0", dispatch_started=True)
    await _insert_ex(engine, id="orphan", status="claimed", claimed_by="c9")

    rows = await broker.claim_batch(
        "g", batch_size=10, consumer_name="c0", reclaim_stale_seconds=0.0, exclude_ids=["running"]
    )

    assert [row["id"] for row in rows] == ["orphan"]
    assert await _fetch_row(engine, "running") == ("claimed", 0, "c0")


async def test_ack_on_terminal_dead_row_is_noop_delete_mode(engine: Any) -> None:
    """A late ack() (delete mode) on an already-dead row must NOT delete it —
    the peer that dead-lettered it owns its terminal state."""
    broker = DatabaseBroker(engine=engine)  # completion_mode="delete"
    await broker._ensure_schema()
    await _insert_ex(engine, id="r1", status="dead", attempts=5, claimed_by=None)

    await broker.ack("r1", consumer_name="c1")

    assert await _fetch_row(engine, "r1") == ("dead", 5, None)  # not deleted


async def test_ack_on_row_owned_by_peer_is_noop(engine: Any) -> None:
    broker = DatabaseBroker(engine=engine)
    await broker._ensure_schema()
    await _insert_ex(engine, id="r1", status="claimed", attempts=0, claimed_by="c2")

    await broker.ack("r1", consumer_name="c1")

    assert await _fetch_row(engine, "r1") == ("claimed", 0, "c2")  # untouched


async def test_ack_completes_owned_row_delete_and_mark(engine: Any) -> None:
    """The owner's ack still works in both completion modes."""
    delete_broker = DatabaseBroker(engine=engine)  # delete
    await delete_broker._ensure_schema()
    await _insert_ex(engine, id="d1", status="claimed", claimed_by="c1")
    await delete_broker.ack("d1", consumer_name="c1")
    assert await _fetch_row(engine, "d1") is None  # deleted

    mark_broker = DatabaseBroker(engine=engine, completion_mode="mark")
    await _insert_ex(engine, id="m1", status="claimed", claimed_by="c1")
    await mark_broker.ack("m1", consumer_name="c1")
    assert (await _fetch_row(engine, "m1"))[0] == "done"


async def test_dead_letter_on_row_owned_by_peer_is_noop(engine: Any) -> None:
    broker = DatabaseBroker(engine=engine)
    await broker._ensure_schema()
    await _insert_ex(engine, id="r1", status="claimed", attempts=0, claimed_by="c2")

    await broker.dead_letter("r1", "poison", consumer_name="c1")

    assert await _fetch_row(engine, "r1") == ("claimed", 0, "c2")  # not dead-lettered


async def test_dead_letter_marks_owned_row_dead(engine: Any) -> None:
    broker = DatabaseBroker(engine=engine)
    await broker._ensure_schema()
    await _insert_ex(engine, id="r1", status="claimed", claimed_by="c1")

    await broker.dead_letter("r1", "poison", consumer_name="c1")

    assert (await _fetch_row(engine, "r1"))[0] == "dead"


# ---------------------------------------------------------------------------
# MEDIUM-4: completion_mode is validated at construction
# ---------------------------------------------------------------------------


def test_invalid_completion_mode_raises() -> None:
    from modulith import ConfigurationError

    engine = create_async_engine("sqlite+aiosqlite:///:memory:", poolclass=NullPool)
    with pytest.raises(ConfigurationError, match="completion_mode"):
        DatabaseBroker(engine=engine, completion_mode="bogus")


# ---------------------------------------------------------------------------
# HIGH-2: _make_db_consumer wires reclaim_stale_seconds + max_delivery_attempts
# ---------------------------------------------------------------------------


def test_make_db_consumer_reads_reclaim_and_max_attempts(make_fake_app: Any) -> None:
    make_fake_app({"orders": ""})
    from modulith import configure

    configure(
        package="fakeapp",
        broker="database",
        broker_options={
            "url": "sqlite+aiosqlite:///:memory:",
            "reclaim_stale_seconds": 12.5,
            "max_delivery_attempts": 9,
            "dispatch_concurrency": 7,
        },
    )
    _runtime.ensure_bootstrapped()

    assert _runtime.broker_registry is not None
    spec = ConsumerSpec(
        scheme="database",
        module_name="inventory",
        group="modulith-inventory",
        consumer_name="inventory:1",
        targets=("fakeapp.orders.WidgetCreated",),
        bus=InMemoryEventBus(),
        serializer=JsonEventSerializer(),
        broker_registry=_runtime.broker_registry,
    )
    consumer = _make_db_consumer(spec)

    assert isinstance(consumer, DatabaseConsumer)
    assert consumer._reclaim_stale_seconds == 12.5
    assert consumer._max_attempts == 9
    assert consumer._dispatch_concurrency == 7


def test_registration_defaults_to_sqlite_file_url(
    make_fake_app: Any, monkeypatch: Any, tmp_path: Any
) -> None:
    """The implicit database file lives in private package-namespaced state."""
    state_home = tmp_path / "state-home"
    monkeypatch.setenv("XDG_STATE_HOME", str(state_home))
    make_fake_app({"orders": ""})
    from modulith import configure

    configure(package="fakeapp", topology="processes", broker="database")  # explicit db broker
    _runtime.ensure_bootstrapped()

    assert _runtime.broker_registry is not None
    broker = _runtime.broker_registry.get("database")
    assert isinstance(broker, DatabaseBroker)
    db_path = state_home / "modulith" / _namespace("fakeapp") / ".modulith-broker.db"
    assert str(broker.engine.url) == f"sqlite+aiosqlite:///{db_path}"
    assert db_path.is_file()
    assert not db_path.is_symlink()
    assert (db_path.stat().st_mode & 0o777) == 0o600


async def test_default_url_preserves_question_mark_in_state_home(
    make_fake_app: Any, monkeypatch: Any, tmp_path: Any
) -> None:
    """A state directory containing '?' must not truncate the SQLite path."""
    weird = tmp_path / "state?review"
    monkeypatch.setenv("XDG_STATE_HOME", str(weird))
    make_fake_app({"orders": ""})
    from modulith import configure

    configure(package="fakeapp", topology="processes", broker="database")
    _runtime.ensure_bootstrapped()

    assert _runtime.broker_registry is not None
    broker = _runtime.broker_registry.get("database")
    assert isinstance(broker, DatabaseBroker)
    # Engine must open the real path, not the truncated '/.../modupy' prefix.
    from sqlalchemy import text

    async with broker.engine.connect() as conn:
        assert (await conn.execute(text("SELECT 1"))).scalar_one() == 1
    db_path = weird / "modulith" / _namespace("fakeapp") / ".modulith-broker.db"
    assert db_path.is_file()
    assert broker.engine.url.database == str(db_path)


def test_implicit_database_rejects_symlink_final_path(
    make_fake_app: Any, monkeypatch: Any, tmp_path: Path
) -> None:
    from modulith import ConfigurationError, configure

    state_home = tmp_path / "state-home"
    make_fake_app({"orders": ""})
    state_dir = state_home / "modulith" / _namespace("fakeapp")
    state_dir.mkdir(parents=True, mode=0o700)
    target = tmp_path / "target.db"
    target.write_bytes(b"unchanged")
    (state_dir / ".modulith-broker.db").symlink_to(target)
    monkeypatch.setenv("XDG_STATE_HOME", str(state_home))
    configure(package="fakeapp", topology="processes", broker="database")

    with pytest.raises(ConfigurationError, match="symlink"):
        _runtime.ensure_bootstrapped()

    assert target.read_bytes() == b"unchanged"


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX mode bits")
def test_implicit_database_below_a_loose_ancestor_names_the_settings_that_move_it(
    make_fake_app: Any, monkeypatch: Any, tmp_path: Path
) -> None:
    """The database broker has no sqlite_path setting, which the refusal named."""
    from modulith import ConfigurationError, configure

    make_fake_app({"orders": ""})
    monkeypatch.delenv("MODULITH_BROKER_STATE_DIR", raising=False)
    loose = tmp_path / "loose"
    loose.mkdir()
    loose.chmod(0o777)
    configure(
        package="fakeapp",
        topology="processes",
        broker="database",
        broker_options={"state_dir": str(loose / "state")},
    )

    with pytest.raises(ConfigurationError) as excinfo:
        _runtime.ensure_bootstrapped()

    message = str(excinfo.value)
    assert str(loose) in message
    assert "[tool.modulith.broker_options].state_dir or MODULITH_BROKER_STATE_DIR" in message
    assert "[tool.modulith.broker_options].url or MODULITH_BROKER_URL" in message
    assert "sqlite_path" not in message


async def test_ensure_schema_survives_concurrent_sqlite_bootstrap(tmp_path: Path) -> None:
    """Multiple consumers racing create_all on a fresh file must all succeed."""
    url = f"sqlite+aiosqlite:///{tmp_path / 'race.db'}"
    brokers = [DatabaseBroker(url=url) for _ in range(4)]
    try:
        results = await asyncio.gather(
            *(broker.subscribe(["app.Event"], f"g-{i}") for i, broker in enumerate(brokers)),
            return_exceptions=True,
        )
        assert not [r for r in results if isinstance(r, BaseException)], results
    finally:
        await asyncio.gather(*(broker.close() for broker in brokers), return_exceptions=True)


class _TwoLoopSchemaConn:
    async def run_sync(self, _fn: Any) -> None:
        await asyncio.sleep(0.05)


class _TwoLoopSchemaBegin:
    def __init__(self, conn: _TwoLoopSchemaConn) -> None:
        self._conn = conn

    async def __aenter__(self) -> _TwoLoopSchemaConn:
        return self._conn

    async def __aexit__(self, *_: Any) -> bool:
        return False


class _TwoLoopSchemaEngine:
    """Minimal async-engine stand-in with no real connection pool, so the
    only cross-loop hazard it can exercise is ``DatabaseBroker._schema_lock``
    itself. A real SQLAlchemy engine's connection pool binds its own internal
    ``asyncio.Queue`` to whichever loop first checks out a connection and is
    not itself safe to share across loops — using one here would mask this
    test's target behavior behind that unrelated, separate hang."""

    def __init__(self) -> None:
        self._conn = _TwoLoopSchemaConn()
        self.dialect = SimpleNamespace(name="sqlite")

    def begin(self) -> _TwoLoopSchemaBegin:
        return _TwoLoopSchemaBegin(self._conn)


async def test_ensure_schema_from_two_event_loops_does_not_deadlock() -> None:
    """DatabaseBroker._schema_lock must not bind to a single event loop.
    _ensure_schema() is reachable from a second loop (mirroring
    sync.publish_sync's persistent daemon-thread loop), which previously
    raised a cross-loop RuntimeError on whichever side lost the race to bind
    the plain ``asyncio.Lock()`` created in __init__ — or wedged that side
    forever, since the winner's release() sets the loser's waiter future
    directly rather than via call_soon_threadsafe."""
    broker = DatabaseBroker(engine=_TwoLoopSchemaEngine())

    other_loop = asyncio.new_event_loop()
    other_ready = threading.Event()

    def run_other_loop() -> None:
        asyncio.set_event_loop(other_loop)
        other_ready.set()
        other_loop.run_forever()

    other_thread = threading.Thread(target=run_other_loop, daemon=True)
    other_thread.start()
    try:
        assert other_ready.wait(2.0)

        other_future = asyncio.run_coroutine_threadsafe(broker._ensure_schema(), other_loop)
        await asyncio.wait_for(broker._ensure_schema(), timeout=10.0)
        await asyncio.wait_for(asyncio.wrap_future(other_future), timeout=10.0)

        assert broker._schema_ready is True
    finally:
        other_loop.call_soon_threadsafe(other_loop.stop)
        other_thread.join(timeout=5.0)
        other_loop.close()


async def test_broker_tables_present_requires_retained_tables(engine: Any) -> None:
    metadata, subscription, message = broker_schema()
    broker = DatabaseBroker(engine=engine)

    async with engine.begin() as conn:
        await conn.run_sync(
            lambda sync_conn: metadata.create_all(
                sync_conn,
                tables=[subscription, message],
            )
        )

    assert await broker._broker_tables_present() is False
    await broker._ensure_schema()
    assert await broker._broker_tables_present() is True


class _BlockedSchemaConn:
    def __init__(self) -> None:
        self.entered = asyncio.Event()
        self.release = asyncio.Event()

    async def run_sync(self, _fn: Any) -> None:
        self.entered.set()
        await self.release.wait()


class _BlockedSchemaEngine:
    def __init__(self, dialect: str = "sqlite") -> None:
        self.conn = _BlockedSchemaConn()
        self.dialect = SimpleNamespace(name=dialect)

    def begin(self) -> _RaceBegin:
        return _RaceBegin(self.conn)  # type: ignore[arg-type]


async def test_schema_deadline_does_not_cache_readiness(monkeypatch: Any) -> None:
    import modulith.adapters.db_broker as db_broker_module

    monkeypatch.setattr(db_broker_module, "_SQLITE_SCHEMA_BUSY_BUDGET_S", 0.05)
    broker = DatabaseBroker(engine=_BlockedSchemaEngine())

    with pytest.raises(TimeoutError):
        await broker._ensure_schema()

    assert broker._schema_ready is False


async def test_real_sqlite_schema_lock_times_out_without_late_creation(
    tmp_path: Path,
    monkeypatch: Any,
) -> None:
    import sqlite3

    import modulith.adapters.db_broker as db_broker_module

    monkeypatch.setattr(db_broker_module, "_SQLITE_SCHEMA_BUSY_BUDGET_S", 0.1)
    db_path = tmp_path / "real-schema-deadline.db"
    lock = sqlite3.connect(db_path, timeout=0.1, isolation_level=None)
    lock.execute("BEGIN IMMEDIATE")
    broker = DatabaseBroker(
        url=f"sqlite+aiosqlite:///{db_path}",
        engine_options={"busy_timeout_ms": 10},
    )
    try:
        started = asyncio.get_running_loop().time()
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(broker._ensure_schema(), timeout=1.0)
        assert asyncio.get_running_loop().time() - started < 0.5
        assert broker._schema_ready is False

        lock.rollback()
        await asyncio.sleep(0.1)
        tables = lock.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'broker_%'"
        ).fetchall()
        assert tables == []
        assert broker._schema_ready is False
    finally:
        if lock.in_transaction:
            lock.rollback()
        lock.close()
        await broker.close()


async def test_schema_timeout_leaves_no_statement_running_on_the_worker_thread(
    tmp_path: Path,
    monkeypatch: Any,
    skip_loop_time: Callable[[float], None],
) -> None:
    """A statement already handed to the aiosqlite worker thread when the schema
    deadline fires must have finished before ``TimeoutError`` surfaces; otherwise
    it runs after the caller released its lock and takes the file with it."""
    import aiosqlite.core as aiosqlite_core

    import modulith.adapters.db_broker as db_broker_module

    monkeypatch.setattr(db_broker_module, "_SQLITE_SCHEMA_BUSY_BUDGET_S", 60.0)
    loop = asyncio.get_running_loop()
    original_execute = aiosqlite_core.Connection._execute
    in_worker = threading.Event()
    finished = threading.Event()

    async def starved_execute(self: Any, fn: Any, *args: Any, **kwargs: Any) -> Any:
        sql = args[0] if args and isinstance(args[0], str) else ""

        def run(*call_args: Any, **call_kwargs: Any) -> Any:
            if not sql.startswith("PRAGMA journal_mode") or in_worker.is_set():
                return fn(*call_args, **call_kwargs)
            in_worker.set()
            loop.call_soon_threadsafe(skip_loop_time, 61.0)
            try:
                time.sleep(0.25)
                return fn(*call_args, **call_kwargs)
            finally:
                finished.set()

        return await original_execute(self, run, *args, **kwargs)

    monkeypatch.setattr(aiosqlite_core.Connection, "_execute", starved_execute)

    db_path = tmp_path / "worker-thread-deadline.db"
    lock = sqlite3.connect(db_path, timeout=0.1, isolation_level=None)
    lock.execute("BEGIN IMMEDIATE")
    broker = DatabaseBroker(
        url=f"sqlite+aiosqlite:///{db_path}",
        engine_options={"busy_timeout_ms": 10},
    )
    try:
        with pytest.raises(TimeoutError):
            await broker._ensure_schema()
        assert in_worker.is_set()
        assert finished.is_set()
    finally:
        if lock.in_transaction:
            lock.rollback()
        lock.close()
        await broker.close()


@pytest.mark.parametrize("dialect", ["postgresql", "mysql"])
async def test_schema_creation_preserves_server_database_blocking_semantics(
    monkeypatch: Any,
    dialect: str,
) -> None:
    import modulith.adapters.db_broker as db_broker_module

    monkeypatch.setattr(db_broker_module, "_SQLITE_SCHEMA_BUSY_BUDGET_S", 0.01)
    engine = _BlockedSchemaEngine(dialect)
    broker = DatabaseBroker(engine=engine)

    task = asyncio.create_task(broker._ensure_schema())
    await asyncio.wait_for(engine.conn.entered.wait(), timeout=60.0)
    await asyncio.sleep(0.03)
    engine.conn.release.set()
    await asyncio.wait_for(task, timeout=1.0)

    assert broker._schema_ready is True


# ---------------------------------------------------------------------------
# MEDIUM-3: _ensure_schema tolerates a cross-process CREATE TABLE race
# ---------------------------------------------------------------------------


class _RaceConn:
    def __init__(self, error_text: str | None, *, persistent: bool = False) -> None:
        self._error_text = error_text
        self._persistent = persistent
        self.run_sync_calls = 0

    async def run_sync(self, _fn: Any) -> None:
        self.run_sync_calls += 1
        if self._error_text is not None and (self._persistent or self.run_sync_calls == 1):
            from sqlalchemy.exc import OperationalError

            raise OperationalError("CREATE TABLE ...", {}, Exception(self._error_text))


class _RaceBegin:
    def __init__(self, conn: _RaceConn) -> None:
        self._conn = conn

    async def __aenter__(self) -> _RaceConn:
        return self._conn

    async def __aexit__(self, *_: Any) -> bool:
        return False


class _SchemaRaceEngine:
    """Minimal async-engine stand-in whose create_all (run_sync) raises a
    chosen DDL error — for deterministically exercising the schema-race path."""

    def __init__(self, *, error_text: str | None, persistent: bool = False) -> None:
        self._conn = _RaceConn(error_text, persistent=persistent)
        self.dialect = SimpleNamespace(name="sqlite")

    def begin(self) -> _RaceBegin:
        return _RaceBegin(self._conn)


class _PostgresNamespaceRaceError(Exception):
    sqlstate = "23505"
    diag = SimpleNamespace(constraint_name="pg_namespace_nspname_index")


class _PostgresNamespaceRaceConn:
    def __init__(self) -> None:
        self.schema_attempts = 0
        self.create_all_calls = 0

    async def execute(self, _statement: Any) -> None:
        self.schema_attempts += 1
        if self.schema_attempts == 1:
            from sqlalchemy.exc import IntegrityError

            raise IntegrityError("CREATE SCHEMA", {}, _PostgresNamespaceRaceError())

    async def run_sync(self, _fn: Any) -> None:
        self.create_all_calls += 1


class _PostgresNamespaceRaceEngine:
    dialect = SimpleNamespace(name="postgresql")

    def __init__(self) -> None:
        self.conn = _PostgresNamespaceRaceConn()

    def execution_options(self, **_options: Any) -> _PostgresNamespaceRaceEngine:
        return self

    def begin(self) -> _PostgresNamespaceRaceBegin:
        return _PostgresNamespaceRaceBegin(self.conn)


class _PostgresNamespaceRaceBegin:
    def __init__(self, conn: _PostgresNamespaceRaceConn) -> None:
        self._conn = conn

    async def __aenter__(self) -> _PostgresNamespaceRaceConn:
        return self._conn

    async def __aexit__(self, *_args: Any) -> bool:
        return False


def test_is_already_exists_matches_concurrent_create_errors() -> None:
    from sqlalchemy.exc import OperationalError, ProgrammingError

    assert _is_already_exists(
        OperationalError("s", {}, Exception("table broker_message already exists"))
    )
    assert _is_already_exists(
        ProgrammingError("s", {}, Exception('relation "broker_message" already exists'))
    )
    assert not _is_already_exists(OperationalError("s", {}, Exception("no such table: x")))
    assert not _is_already_exists(ValueError("unrelated"))


class _LockConflictEngine:
    """An engine whose every transaction fails with a chosen error."""

    dialect = SimpleNamespace(name="mysql")

    def __init__(self) -> None:
        self.transactions = 0

    def begin(self) -> _LockConflictEngine:
        return self

    async def __aenter__(self) -> _LockConflictEngine:
        self.transactions += 1
        return self

    async def __aexit__(self, *_: Any) -> bool:
        return False


@pytest.mark.parametrize(("code", "transactions"), [(1213, 8), (1205, 1), (1062, 1)])
async def test_mysql_lock_conflicts_are_retried_a_bounded_number_of_times(
    code: int, transactions: int
) -> None:
    from sqlalchemy.exc import OperationalError

    engine = _LockConflictEngine()
    broker = DatabaseBroker(engine=engine)
    broker._is_sqlite = False
    committed: list[None] = []

    async def fail(_conn: Any) -> None:
        raise OperationalError("UPDATE", {}, Exception(code, "refused"))

    with pytest.raises(OperationalError, match="refused"):
        await broker._write(fail, on_commit=lambda: committed.append(None))

    assert engine.transactions == transactions
    assert committed == []


@pytest.mark.parametrize(
    "index",
    ["pg_namespace_nspname_index", "pg_type_typname_nsp_index", "pg_class_relname_nsp_index"],
)
def test_a_peers_unfinished_create_counts_as_already_exists(index: str) -> None:
    from sqlalchemy.exc import IntegrityError, OperationalError

    violation = type(
        "UniqueViolation", (Exception,), {"sqlstate": "23505", "constraint_name": index}
    )
    assert _is_already_exists(IntegrityError("CREATE TABLE", {}, violation()))
    skipped = Exception(1684, "Table 'x' was skipped since its definition is being modified")
    assert _is_already_exists(OperationalError("SHOW CREATE TABLE", {}, skipped))


def test_pg_catalog_unique_race_classifier_is_exact() -> None:
    from sqlalchemy.exc import IntegrityError

    namespace_race = IntegrityError("s", {}, _PostgresNamespaceRaceError())
    asyncpg_error = _PostgresNamespaceRaceError()
    asyncpg_wrapper = type("AsyncpgIntegrityError", (Exception,), {"sqlstate": "23505"})()
    asyncpg_wrapper.__cause__ = asyncpg_error
    wrapped_namespace_race = IntegrityError("s", {}, asyncpg_wrapper)
    other_constraint = IntegrityError(
        "s",
        {},
        type(
            "OtherUniqueViolation",
            (Exception,),
            {
                "sqlstate": "23505",
                "diag": SimpleNamespace(constraint_name="application_table_key"),
            },
        )(),
    )
    other_code = IntegrityError(
        "s",
        {},
        type(
            "OtherIntegrityError",
            (Exception,),
            {
                "sqlstate": "23503",
                "diag": SimpleNamespace(constraint_name="pg_namespace_nspname_index"),
            },
        )(),
    )

    assert _is_pg_catalog_unique_race(namespace_race) is True
    assert _is_pg_catalog_unique_race(wrapped_namespace_race) is True
    for index in ("pg_type_typname_nsp_index", "pg_class_relname_nsp_index"):
        table_race = type(
            "UniqueViolation", (Exception,), {"sqlstate": "23505", "constraint_name": index}
        )()
        assert _is_pg_catalog_unique_race(IntegrityError("s", {}, table_race)) is True
    assert _is_pg_catalog_unique_race(other_constraint) is False
    assert _is_pg_catalog_unique_race(other_code) is False
    assert _is_pg_catalog_unique_race(RuntimeError("pg_namespace_nspname_index")) is False


async def test_ensure_schema_reconciles_postgres_namespace_unique_race() -> None:
    engine = _PostgresNamespaceRaceEngine()
    broker = DatabaseBroker(engine=engine, engine_options={"schema": "mod_test"})

    await broker._ensure_schema()

    assert engine.conn.schema_attempts == 2
    assert engine.conn.create_all_calls == 1
    assert broker._schema_ready is True


async def test_ensure_schema_tolerates_concurrent_create() -> None:
    """A peer that wins the CREATE race leaves us an 'already exists' error;
    a second create_all pass verifies every required table before marking ready."""
    broker = DatabaseBroker(
        engine=_SchemaRaceEngine(error_text="table broker_message already exists")
    )
    await broker._ensure_schema()  # must not raise
    assert broker._engine._conn.run_sync_calls == 2
    assert broker._schema_ready is True


async def test_ensure_schema_never_marks_ready_when_reconciliation_fails() -> None:
    from sqlalchemy.exc import OperationalError

    broker = DatabaseBroker(
        engine=_SchemaRaceEngine(
            error_text="table broker_message already exists",
            persistent=True,
        )
    )

    with pytest.raises(OperationalError):
        await broker._ensure_schema()

    # create_all + reconcile (+ busy/already-exists retries); never marks ready
    # when the probe cannot confirm tables exist.
    assert broker._engine._conn.run_sync_calls >= 2
    assert broker._schema_ready is False


async def test_ensure_schema_propagates_other_ddl_errors() -> None:
    from sqlalchemy.exc import OperationalError

    broker = DatabaseBroker(engine=_SchemaRaceEngine(error_text="disk I/O error"))
    with pytest.raises(OperationalError):
        await broker._ensure_schema()
    assert broker._schema_ready is False  # genuine failure is not masked


class _SequencedRaceConn:
    """``run_sync`` raises one OperationalError per scripted text, then succeeds."""

    def __init__(self, error_texts: list[str]) -> None:
        self._error_texts = list(error_texts)
        self.run_sync_calls = 0

    async def run_sync(self, _fn: Any) -> None:
        self.run_sync_calls += 1
        if self._error_texts:
            from sqlalchemy.exc import OperationalError

            raise OperationalError("CREATE TABLE ...", {}, Exception(self._error_texts.pop(0)))


class _SequencedSchemaEngine:
    def __init__(self, error_texts: list[str]) -> None:
        self._conn = _SequencedRaceConn(error_texts)
        self.dialect = SimpleNamespace(name="sqlite")

    def begin(self) -> _RaceBegin:
        return _RaceBegin(self._conn)  # type: ignore[arg-type]


async def test_ensure_schema_raises_the_reconciling_passes_own_error() -> None:
    from sqlalchemy.exc import OperationalError

    broker = DatabaseBroker(
        engine=_SequencedSchemaEngine(["table broker_message already exists", "disk I/O error"])
    )

    with pytest.raises(OperationalError, match="disk I/O error"):
        await broker._ensure_schema()

    assert broker._engine._conn.run_sync_calls == 2
    assert broker._schema_ready is False


async def test_ensure_schema_retries_when_the_reconciling_pass_finds_the_database_locked() -> None:
    broker = DatabaseBroker(
        engine=_SequencedSchemaEngine(["table broker_message already exists", "database is locked"])
    )

    await broker._ensure_schema()

    assert broker._engine._conn.run_sync_calls == 3
    assert broker._schema_ready is True


async def test_ensure_schema_locked_past_its_deadline_raises_timeout_chained_from_the_lock(
    monkeypatch: Any,
) -> None:
    from sqlalchemy.exc import OperationalError

    import modulith.adapters.db_broker as db_broker_module

    monkeypatch.setattr(db_broker_module, "_SQLITE_SCHEMA_BUSY_BUDGET_S", 0.0)
    broker = DatabaseBroker(
        engine=_SchemaRaceEngine(error_text="database is locked", persistent=True)
    )

    with pytest.raises(TimeoutError, match="schema") as raised:
        await broker._ensure_schema()

    assert isinstance(raised.value.__cause__, OperationalError)
    assert "database is locked" in str(raised.value.__cause__)
    assert broker._schema_ready is False


async def _old_broker_message_sqlite_file(path: Path) -> None:
    """A SQLite file whose broker tables predate ``broker_message.dispatch_started``."""
    broker = DatabaseBroker(url=f"sqlite+aiosqlite:///{path}")
    await broker._ensure_schema()
    await broker.close()
    with sqlite3.connect(path) as raw:
        raw.execute("ALTER TABLE broker_message DROP COLUMN dispatch_started")


@pytest.mark.parametrize(
    ("error_type", "driver_text"),
    [
        ("ProgrammingError", "must be owner of table broker_message"),
        ("OperationalError", "(1142, \"ALTER command denied to user 'app'@'%' for table 'x'\")"),
    ],
)
async def test_ensure_schema_names_the_migration_when_the_role_cannot_add_the_column(
    tmp_path: Path, monkeypatch: Any, error_type: str, driver_text: str
) -> None:
    import sqlalchemy.exc
    from sqlalchemy.engine import Connection

    path = tmp_path / "old-broker.db"
    await _old_broker_message_sqlite_file(path)
    error = getattr(sqlalchemy.exc, error_type)
    real_exec = Connection.exec_driver_sql

    def deny_alter(self: Any, statement: str, *args: Any, **kwargs: Any) -> Any:
        if statement.startswith("ALTER TABLE"):
            raise error(statement, {}, Exception(driver_text))
        return real_exec(self, statement, *args, **kwargs)

    monkeypatch.setattr(Connection, "exec_driver_sql", deny_alter)
    broker = DatabaseBroker(url=f"sqlite+aiosqlite:///{path}")
    try:
        with pytest.raises(ConfigurationError) as raised:
            await broker._ensure_schema()
        assert broker._schema_ready is False
    finally:
        await broker.close()

    message = str(raised.value)
    assert "dispatch_started" in message
    assert "modulith migrate" in message
    assert "0006_broker_dispatch_started" in message
    assert isinstance(raised.value.__cause__, sqlalchemy.exc.DBAPIError)


async def test_ensure_schema_does_not_rename_other_alter_failures(
    tmp_path: Path, monkeypatch: Any
) -> None:
    from sqlalchemy.engine import Connection
    from sqlalchemy.exc import OperationalError

    path = tmp_path / "old-broker-io.db"
    await _old_broker_message_sqlite_file(path)
    real_exec = Connection.exec_driver_sql

    def fail_alter(self: Any, statement: str, *args: Any, **kwargs: Any) -> Any:
        if statement.startswith("ALTER TABLE"):
            raise OperationalError(statement, {}, Exception("disk I/O error"))
        return real_exec(self, statement, *args, **kwargs)

    monkeypatch.setattr(Connection, "exec_driver_sql", fail_alter)
    broker = DatabaseBroker(url=f"sqlite+aiosqlite:///{path}")
    try:
        with pytest.raises(OperationalError, match="disk I/O error"):
            await broker._ensure_schema()
    finally:
        await broker.close()


@pytest.mark.integration
async def test_postgres_non_owner_role_gets_a_configuration_error_naming_the_migration(
    postgres_url: str,
) -> None:
    from sqlalchemy import text
    from sqlalchemy.engine import make_url
    from sqlalchemy.exc import SQLAlchemyError

    role = f"modupy_app_{uuid4().hex[:12]}"
    admin = DatabaseBroker(url=postgres_url)
    app: DatabaseBroker | None = None
    try:
        await admin._ensure_schema()
        async with admin.engine.begin() as conn:
            await conn.execute(text("ALTER TABLE broker_message DROP COLUMN dispatch_started"))
            try:
                await conn.execute(text(f"CREATE ROLE {role} LOGIN PASSWORD 'pw'"))
            except SQLAlchemyError as exc:
                pytest.skip(f"cannot create a non-owner role ({type(exc).__name__})")
            await conn.execute(
                text(
                    f"GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO {role}"
                )
            )
        app_url = make_url(postgres_url).set(username=role, password="pw")
        app = DatabaseBroker(url=app_url.render_as_string(hide_password=False))

        with pytest.raises(ConfigurationError) as raised:
            await app.subscribe(["t.owner"], "g")

        message = str(raised.value)
        assert "dispatch_started" in message
        assert "modulith migrate" in message
        assert "0006_broker_dispatch_started" in message
        assert app._schema_ready is False
    finally:
        if app is not None:
            await app.close()
        async with admin.engine.begin() as conn:
            await conn.execute(text(f"DROP OWNED BY {role}"))
            await conn.execute(text(f"DROP ROLE IF EXISTS {role}"))
            # postgres_url is one database for the whole session.
            await conn.run_sync(broker_schema()[0].drop_all)
        await admin.close()


# ---------------------------------------------------------------------------
# LOW: _opt_float / _opt_int raise ConfigurationError on a non-numeric value
# ---------------------------------------------------------------------------


def test_opt_int_rejects_non_integer_naming_the_option() -> None:
    from modulith import ConfigurationError

    assert _opt_int(None, "pool_size") is None
    assert _opt_int("7", "pool_size") == 7
    with pytest.raises(ConfigurationError, match=r"pool_size \(MODULITH_BROKER_POOL_SIZE\)"):
        _opt_int("10.0", "pool_size")  # a float string is not a valid int — loud, not silent
    with pytest.raises(ConfigurationError, match=r"pool_size \(MODULITH_BROKER_POOL_SIZE\)"):
        _opt_int("abc", "pool_size")
    with pytest.raises(ConfigurationError, match=r"pool_size \(MODULITH_BROKER_POOL_SIZE\)"):
        _opt_int(1.5, "pool_size")


# ---------------------------------------------------------------------------
# LOW: DatabaseConsumer.start() is idempotent (no orphaned second poll loop)
# ---------------------------------------------------------------------------


async def test_start_is_idempotent(engine: Any) -> None:
    broker = DatabaseBroker(engine=engine)
    consumer = DatabaseConsumer(
        broker=broker,
        bus=InMemoryEventBus(),
        serializer=JsonEventSerializer(),
        consumer_name="c1",
        group="g",
        targets=["t"],
        poll_interval_s=0.01,
    )
    await consumer.start()
    try:
        first_task = consumer._task
        assert first_task is not None
        await consumer.start()  # second start must be a no-op
        assert consumer._task is first_task  # same task — the first was not orphaned
    finally:
        await consumer.stop()


async def test_poll_loop_skips_malformed_row_ids_and_dispatches_valid_rows(engine: Any) -> None:
    class MalformedBatchBroker(DatabaseBroker):
        injected = False

        async def claim_batch(self, *args: Any, **kwargs: Any) -> list[dict[str, Any]]:
            rows = await super().claim_batch(*args, **kwargs)
            if rows and not self.injected:
                self.injected = True
                return [{}, {"id": None}, {"id": 7}, {"id": ""}, *rows]
            return rows

    delivered: list[str] = []

    async def handle(event: WidgetCreated) -> None:
        delivered.append(event.name)

    bus = InMemoryEventBus()
    bus.register(WidgetCreated, handle)
    serializer = JsonEventSerializer(allowed_event_types=[WidgetCreated])
    broker = MalformedBatchBroker(engine=engine)
    target = f"{WidgetCreated.__module__}.{WidgetCreated.__qualname__}"
    await broker.subscribe([target], "modulith-inventory")
    await broker.publish(
        target,
        serializer.serialize(WidgetCreated(name="valid")),
        {"event_type": target},
    )
    consumer = DatabaseConsumer(
        broker=broker,
        bus=bus,
        serializer=serializer,
        consumer_name="c1",
        group="modulith-inventory",
        targets=[target],
        poll_interval_s=0.01,
    )

    try:
        await consumer.start()

        async def _valid_delivered() -> bool:
            return delivered == ["valid"]

        await _until_async(_valid_delivered)

        assert delivered == ["valid"]
        assert consumer.health() == ConsumerHealth(ready=True, status="ready")
    finally:
        await consumer.stop()


# ---------------------------------------------------------------------------
# CRITICAL-7: the poll loop survives a transient claim_batch failure
# MEDIUM-10:  the prune loop survives a transient prune failure
# ---------------------------------------------------------------------------


class _ClaimFlakyBroker(DatabaseBroker):
    """DatabaseBroker whose first ``fail_claims`` claim_batch calls raise, then
    delegate to the real implementation — to prove the poll loop backs off and
    retries rather than dying on a transient backend error."""

    fail_claims = 1

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.claim_calls = 0

    async def claim_batch(self, *args: Any, **kwargs: Any) -> list[dict[str, Any]]:
        self.claim_calls += 1
        if self.claim_calls <= self.fail_claims:
            raise RuntimeError("transient claim failure")
        return await super().claim_batch(*args, **kwargs)


async def test_run_survives_claim_failure_and_retries(engine: Any) -> None:
    delivered: list[str] = []

    async def handler(evt: WidgetCreated) -> None:
        delivered.append(evt.name)

    bus = InMemoryEventBus()
    bus.register(WidgetCreated, handler)
    serializer = JsonEventSerializer(allowed_event_types=[WidgetCreated])
    broker = _ClaimFlakyBroker(engine=engine)
    target = f"{WidgetCreated.__module__}.{WidgetCreated.__qualname__}"
    consumer = DatabaseConsumer(
        broker=broker,
        bus=bus,
        serializer=serializer,
        consumer_name="c1",
        group="modulith-inventory",
        targets=[target],
        poll_interval_s=0.01,
    )
    await consumer.start()
    try:

        async def _degraded() -> bool:
            return consumer.health().status == "degraded"

        await _until_async(_degraded)
        assert consumer.health().detail == "transient claim failure"

        await broker.publish(
            target, serializer.serialize(WidgetCreated(name="w1")), {"event_type": target}
        )
        await _until_async(lambda: _delivered(delivered))
        assert delivered == ["w1"]
        assert broker.claim_calls >= 2  # failed once, retried, then delivered
        assert consumer.health() == ConsumerHealth(ready=True, status="ready")
    finally:
        await consumer.stop()


class _PruneFlakyBroker(DatabaseBroker):
    """DatabaseBroker whose first prune call raises, then no-ops — to prove the
    background prune loop logs and continues rather than dying."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.prune_calls = 0

    async def prune(self, **kwargs: Any) -> int:
        self.prune_calls += 1
        if self.prune_calls == 1:
            raise RuntimeError("transient prune failure")
        return 0


async def test_prune_loop_survives_prune_failure(engine: Any) -> None:
    broker = _PruneFlakyBroker(engine=engine)
    consumer = DatabaseConsumer(
        broker=broker,
        bus=InMemoryEventBus(),
        serializer=JsonEventSerializer(),
        consumer_name="c1",
        group="g",
        targets=["t"],
        poll_interval_s=0.01,
        prune_interval_s=0.01,
        retention_count=100,  # a retention knob so the prune loop starts
    )
    await consumer.start()
    try:
        assert consumer._prune_task is not None  # prune loop is running

        async def _pruned_twice() -> bool:
            return broker.prune_calls >= 2

        await _until_async(_pruned_twice)  # survived the first failure, kept pruning
    finally:
        await consumer.stop()


# ---------------------------------------------------------------------------
# Cross-event-loop usage: calls run on the loop that owns the engine
# ---------------------------------------------------------------------------


def _run_on_new_loop(coro_factory: Any) -> Any:
    loop = asyncio.new_event_loop()
    try:
        return loop.run_until_complete(coro_factory())
    finally:
        loop.close()


_CROSS_LOOP_MSG = "runs them on that loop"


async def test_broker_used_from_two_loops_warns_once(engine: Any, caplog: Any) -> None:
    broker = DatabaseBroker(engine=engine)
    with caplog.at_level(logging.WARNING, logger="modulith.adapters.db"):
        await broker.subscribe(["t1"], "g1")
        await asyncio.to_thread(_run_on_new_loop, lambda: broker.subscribe(["t2"], "g2"))

    warnings = [r for r in caplog.records if _CROSS_LOOP_MSG in r.getMessage()]
    assert len(warnings) == 1, f"expected exactly one cross-loop warning, got: {caplog.records}"


async def test_calls_from_another_loop_execute_on_the_loop_that_owns_the_engine(
    engine: Any,
) -> None:
    from sqlalchemy import event as sa_event

    statement_threads: list[int] = []

    def record(*_args: Any) -> None:
        statement_threads.append(threading.get_ident())

    broker = DatabaseBroker(engine=engine)
    await broker.subscribe(["t1"], "g1")
    owner_thread = threading.get_ident()
    sa_event.listen(engine.sync_engine, "before_cursor_execute", record)
    try:
        await asyncio.to_thread(
            _run_on_new_loop, lambda: broker.publish("t1", b"p", {"event_type": "t1"})
        )
        rows = await asyncio.to_thread(
            _run_on_new_loop,
            lambda: broker.claim_batch("g1", batch_size=10, consumer_name="other-loop"),
        )
    finally:
        sa_event.remove(engine.sync_engine, "before_cursor_execute", record)

    assert [row["payload"] for row in rows] == [b"p"]
    assert statement_threads, "expected the publish and claim to issue statements"
    assert set(statement_threads) == {owner_thread}


async def test_close_from_another_loop_disposes_on_the_owning_loop(
    engine: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    from sqlalchemy.ext.asyncio import AsyncEngine

    broker = DatabaseBroker(engine=engine)
    await broker.subscribe(["t1"], "g1")
    disposed_on: list[int] = []
    real_dispose = AsyncEngine.dispose

    async def dispose(self: AsyncEngine, close: bool = True) -> None:
        disposed_on.append(threading.get_ident())
        await real_dispose(self, close)

    monkeypatch.setattr(AsyncEngine, "dispose", dispose)
    await asyncio.to_thread(_run_on_new_loop, broker.close)

    assert disposed_on == [threading.get_ident()]


async def test_takeover_drops_the_stopped_owners_pool_without_closing_it(
    engine: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    broker = DatabaseBroker(engine=engine)
    disposals: list[bool] = []
    real_dispose = engine.sync_engine.dispose

    def dispose(close: bool = True) -> None:
        disposals.append(close)
        real_dispose(close=close)

    monkeypatch.setattr(engine.sync_engine, "dispose", dispose)

    async def two_calls(tag: str) -> None:
        await broker.subscribe([f"{tag}1"], f"{tag}1")
        await broker.subscribe([f"{tag}2"], f"{tag}2")

    await asyncio.to_thread(_run_on_new_loop, lambda: two_calls("a"))
    assert disposals == []
    await asyncio.to_thread(_run_on_new_loop, lambda: two_calls("b"))
    assert disposals == [False]


class _SlowElectionBroker(DatabaseBroker):
    """Widens the window between reading and assigning the owner loop, and
    records what the first election on each thread returned."""

    def __init__(self, **kwargs: Any) -> None:
        self._stored_ref: Any = None
        self.first_election: dict[int, asyncio.AbstractEventLoop | None] = {}
        super().__init__(**kwargs)

    @property
    def _used_loop_ref(self) -> Any:  # type: ignore[override]
        ref = self._stored_ref
        time.sleep(0.02)
        return ref

    @_used_loop_ref.setter
    def _used_loop_ref(self, value: Any) -> None:
        self._stored_ref = value

    def _check_cross_loop_usage(self) -> asyncio.AbstractEventLoop | None:
        owner = super()._check_cross_loop_usage()
        self.first_election.setdefault(threading.get_ident(), owner)
        return owner


async def test_concurrent_first_calls_from_two_loops_elect_exactly_one_owner(engine: Any) -> None:
    from sqlalchemy import select

    def one_round(round_no: int) -> tuple[_SlowElectionBroker, list[BaseException]]:
        broker = _SlowElectionBroker(engine=engine)
        start = threading.Barrier(2, timeout=60)
        end = threading.Barrier(2, timeout=60)
        errors: list[BaseException] = []

        def worker(n: int) -> None:
            async def call() -> None:
                loop = asyncio.get_running_loop()
                await loop.run_in_executor(None, start.wait)
                await broker.subscribe([f"t{round_no}.{n}"], f"g{round_no}.{n}")
                await loop.run_in_executor(None, end.wait)

            try:
                _run_on_new_loop(call)
            except BaseException as exc:
                errors.append(exc)
                end.abort()

        threads = [threading.Thread(target=worker, args=(n,)) for n in range(2)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        return broker, errors

    _, subscription, _ = broker_schema()
    for round_no in range(3):
        broker, errors = await asyncio.to_thread(one_round, round_no)
        elected = list(broker.first_election.values())
        assert len(elected) == 2
        assert elected.count(None) == 1, "both loops ran their first call as the owner"
        assert errors == []

    async with engine.connect() as conn:
        groups = {row[0] for row in await conn.execute(select(subscription.c.consumer_group))}
    assert groups == {f"g{r}.{n}" for r in range(3) for n in range(2)}


def _start_owner_loop(
    broker: DatabaseBroker, linger: threading.Event | None = None
) -> tuple[asyncio.AbstractEventLoop, threading.Thread]:
    """A thread whose loop uses the broker first (so it owns the engine), then
    runs until stopped. A stopped loop stays open, with its pending tasks
    uncancelled, until ``linger`` is set."""
    ready = threading.Event()
    box: list[asyncio.AbstractEventLoop] = []

    def run() -> None:
        loop = asyncio.new_event_loop()
        try:
            loop.run_until_complete(broker.subscribe(["t"], "g"))
            box.append(loop)
            ready.set()
            loop.run_forever()
            if linger is not None:
                linger.wait(10)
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


@pytest.mark.parametrize("owner_lingers", [False, True])
async def test_call_to_an_owner_that_stops_before_serving_it_fails_fast(
    engine: Any, monkeypatch: pytest.MonkeyPatch, owner_lingers: bool
) -> None:
    broker = DatabaseBroker(engine=engine)
    linger = threading.Event()
    if not owner_lingers:
        linger.set()
    owner, thread = _start_owner_loop(broker, linger)
    blocked, release = threading.Event(), threading.Event()

    def block() -> None:
        blocked.set()
        release.wait(10)

    owner.call_soon_threadsafe(block)
    assert await asyncio.to_thread(blocked.wait, 10)
    owner.call_soon_threadsafe(owner.stop)
    submit = owner.call_soon_threadsafe

    def submit_then_release(callback: Any, *args: Any, **kwargs: Any) -> Any:
        handle = submit(callback, *args, **kwargs)
        release.set()
        return handle

    monkeypatch.setattr(owner, "call_soon_threadsafe", submit_then_release)
    try:
        with pytest.raises(RuntimeError, match="stopped"):
            await asyncio.wait_for(broker.publish("t", b"p", {"event_type": "t"}), timeout=5)
    finally:
        release.set()
        linger.set()
        await asyncio.to_thread(thread.join, 10)


async def test_call_to_an_owner_that_closed_before_the_submit_fails_fast(
    engine: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    broker = DatabaseBroker(engine=engine)
    owner, thread = _start_owner_loop(broker)

    def closed_loop(*_args: Any, **_kwargs: Any) -> None:
        raise RuntimeError("Event loop is closed")

    monkeypatch.setattr(owner, "call_soon_threadsafe", closed_loop)
    try:
        with pytest.raises(RuntimeError, match="stopped"):
            await broker.publish("t", b"p", {"event_type": "t"})
    finally:
        monkeypatch.undo()
        owner.call_soon_threadsafe(owner.stop)
        await asyncio.to_thread(thread.join, 10)


async def test_call_to_a_running_owner_that_never_serves_it_times_out_and_is_cancelled(
    engine: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    import modulith.adapters.db_broker as db_broker_module

    monkeypatch.setattr(db_broker_module, "_CROSS_LOOP_WAIT_SECONDS", 0.3)
    broker = DatabaseBroker(engine=engine)
    owner, thread = _start_owner_loop(broker)
    blocked, release = threading.Event(), threading.Event()

    def block() -> None:
        blocked.set()
        release.wait(10)

    owner.call_soon_threadsafe(block)
    assert await asyncio.to_thread(blocked.wait, 10)
    try:
        with pytest.raises(TimeoutError, match="did not serve"):
            await asyncio.wait_for(broker.publish("t", b"p", {"event_type": "t"}), timeout=5)
    finally:
        release.set()
        owner.call_soon_threadsafe(owner.stop)
        await asyncio.to_thread(thread.join, 10)

    assert await _row_count(engine) == 0


async def test_broker_used_twice_same_loop_logs_nothing(engine: Any, caplog: Any) -> None:
    broker = DatabaseBroker(engine=engine)
    with caplog.at_level(logging.WARNING, logger="modulith.adapters.db"):
        await broker.subscribe(["t1"], "g1")
        await broker.subscribe(["t1"], "g1")

    warnings = [r for r in caplog.records if _CROSS_LOOP_MSG in r.getMessage()]
    assert warnings == []


async def test_broker_cross_loop_warning_fires_once_per_instance(engine: Any, caplog: Any) -> None:
    broker = DatabaseBroker(engine=engine)
    with caplog.at_level(logging.WARNING, logger="modulith.adapters.db"):
        await broker.subscribe(["t0"], "g0")
        for i in range(2):
            await asyncio.to_thread(
                _run_on_new_loop, lambda i=i: broker.subscribe([f"t{i + 1}"], f"g{i + 1}")
            )

    warnings = [r for r in caplog.records if _CROSS_LOOP_MSG in r.getMessage()]
    assert len(warnings) == 1, f"expected exactly one cross-loop warning, got: {caplog.records}"


async def test_drop_group_removes_a_retired_groups_subscription_and_undelivered_rows(
    engine: Any,
) -> None:
    from sqlalchemy import select

    broker = DatabaseBroker(engine=engine)
    await broker.subscribe(["t.A", "t.B"], "modulith-retired")
    await broker.subscribe(["t.A"], "modulith-orders")
    for _ in range(3):
        await broker.publish("t.A", b"x", {"event_type": "t.A"})
    await broker.publish("t.B", b"y", {"event_type": "t.B"})
    claimed = await broker.claim_batch("modulith-retired", batch_size=1, consumer_name="r1")
    assert len(claimed) == 1

    assert await broker.group_backlog() == {"modulith-orders": 3, "modulith-retired": 4}
    assert await broker.drop_group("modulith-retired") == (2, 4)
    assert await broker.group_backlog() == {"modulith-orders": 3}

    _, subscription, message = broker_schema()
    async with engine.connect() as conn:
        groups = {row[0] for row in await conn.execute(select(subscription.c.consumer_group))}
        message_groups = {row[0] for row in await conn.execute(select(message.c.consumer_group))}
    assert groups == {"modulith-orders"}
    assert message_groups == {"modulith-orders"}
    assert await broker.drop_group("modulith-retired") == (0, 0)


async def test_list_dead_letters_reports_each_dead_delivery_with_its_error(engine: Any) -> None:
    broker = DatabaseBroker(engine=engine)
    await broker.subscribe(["t.A"], "modulith-orders")
    await broker.publish("t.A", b"x", {"event_type": "t.A"})
    (row,) = await broker.claim_batch("modulith-orders", batch_size=5, consumer_name="c1")
    await broker.fail(row["id"], "boom", consumer_name="c1", max_attempts=1)

    dead = await broker.list_dead_letters()

    assert dead == [
        DeadLetter(
            id=row["id"],
            target="t.A",
            consumer_group="modulith-orders",
            event_type="t.A",
            attempts=1,
            last_error="boom",
            created_at=dead[0].created_at,
        )
    ]
    assert dead[0].cursor == (dead[0].created_at, row["id"])


async def test_list_dead_letters_skips_rows_that_are_not_dead(engine: Any) -> None:
    broker = DatabaseBroker(engine=engine)
    await broker.subscribe(["t.A"], "modulith-orders")
    await broker.publish("t.A", b"x", {"event_type": "t.A"})
    await broker.publish("t.A", b"y", {"event_type": "t.A"})
    assert len(await broker.claim_batch("modulith-orders", batch_size=1, consumer_name="c1")) == 1

    assert await broker.list_dead_letters() == []


async def test_list_dead_letters_pages_by_keyset_without_gaps_or_repeats(engine: Any) -> None:
    broker = DatabaseBroker(engine=engine)
    await broker.subscribe(["t.A"], "modulith-orders")
    ids = [
        await _insert(
            engine,
            id=f"m{i}",
            target="t.A",
            group="modulith-orders",
            status="dead",
            age_seconds=10 - i,
        )
        for i in range(5)
    ]
    await _insert(
        engine, id="alive", target="t.A", group="modulith-orders", status="pending", age_seconds=1
    )

    seen: list[str] = []
    after = None
    while page := await broker.list_dead_letters(after=after, limit=2):
        assert len(page) <= 2
        seen.extend(entry.id for entry in page)
        after = page[-1].cursor

    assert seen == ids


async def test_retry_dead_letters_resubmits_only_the_group_whose_delivery_died(
    engine: Any,
) -> None:
    broker = DatabaseBroker(engine=engine, completion_mode="mark")
    await broker.subscribe(["t.A"], "modulith-orders")
    await broker.subscribe(["t.A"], "modulith-billing")
    await broker.publish("t.A", b"x", {"event_type": "t.A"})
    (orders,) = await broker.claim_batch("modulith-orders", batch_size=5, consumer_name="o1")
    (billing,) = await broker.claim_batch("modulith-billing", batch_size=5, consumer_name="b1")
    await broker.fail(orders["id"], "boom", consumer_name="o1", max_attempts=1)
    await broker.ack(billing["id"], consumer_name="b1")

    assert await broker.retry_dead_letters() == 1

    assert await broker.list_dead_letters() == []
    assert await broker.claim_batch("modulith-billing", batch_size=5, consumer_name="b2") == []
    (again,) = await broker.claim_batch("modulith-orders", batch_size=5, consumer_name="o2")
    assert (again["id"], again["attempts"], again["last_error"]) == (orders["id"], 0, None)
    assert await _fetch_statuses(engine) == ["claimed", "done"]


async def test_retry_dead_letters_clears_claim_fields_and_makes_the_row_due_now(
    engine: Any,
) -> None:
    from sqlalchemy import select

    broker = DatabaseBroker(engine=engine)
    await broker.subscribe(["t.A"], "modulith-orders")
    await broker.publish("t.A", b"x", {"event_type": "t.A"})
    (row,) = await broker.claim_batch("modulith-orders", batch_size=5, consumer_name="c1")
    await broker.renew_claims([row["id"]], consumer_name="c1", start_dispatch=True)
    await broker.fail(row["id"], "boom", consumer_name="c1", max_attempts=1)

    await broker.retry_dead_letters()

    _, _, message = broker_schema()
    async with engine.connect() as conn:
        (stored,) = (await conn.execute(select(message))).mappings().all()
    assert (
        stored["status"],
        stored["attempts"],
        stored["last_error"],
        stored["claimed_at"],
        stored["claimed_by"],
        stored["dispatch_started"],
    ) == ("pending", 0, None, None, None, False)
    assert len(await broker.claim_batch("modulith-orders", batch_size=5, consumer_name="c2")) == 1


async def test_retry_dead_letters_with_nothing_dead_returns_zero(engine: Any) -> None:
    broker = DatabaseBroker(engine=engine)
    await broker.subscribe(["t.A"], "modulith-orders")
    await broker.publish("t.A", b"x", {"event_type": "t.A"})

    assert await broker.retry_dead_letters() == 0
    assert await _fetch_statuses(engine) == ["pending"]


async def test_group_backlog_reports_undelivered_rows_of_an_unsubscribed_group(
    engine: Any,
) -> None:
    from sqlalchemy import delete

    broker = DatabaseBroker(engine=engine)
    await broker.subscribe(["t.A"], "modulith-live")
    await broker.subscribe(["t.A"], "modulith-old")
    await broker.publish("t.A", b"x", {"event_type": "t.A"})
    await broker.publish("t.A", b"y", {"event_type": "t.A"})
    await broker.claim_batch("modulith-old", batch_size=1, consumer_name="old:w")
    _, subscription, _ = broker_schema()
    async with engine.begin() as conn:
        await conn.execute(
            delete(subscription).where(subscription.c.consumer_group == "modulith-old")
        )

    assert await broker.group_backlog() == {"modulith-live": 2, "modulith-old": 2}


async def test_group_backlog_with_targets_counts_what_drop_group_with_those_targets_deletes(
    engine: Any,
) -> None:
    from sqlalchemy import delete

    broker = DatabaseBroker(engine=engine, completion_mode="mark")
    await broker.subscribe(["t.Stale", "t.Live"], "modulith-orders")
    await broker.subscribe(["t.Stale"], "modulith-other")
    await broker.subscribe(["t.Stale"], "modulith-old")
    for target in ("t.Stale", "t.Stale", "t.Stale", "t.Live"):
        await broker.publish(target, b"x", {"event_type": target})
    done_id, dead_id = [
        row["id"]
        for row in await broker.claim_batch(
            "modulith-orders", batch_size=2, consumer_name="o:w", targets=["t.Stale"]
        )
    ]
    await broker.ack(done_id, consumer_name="o:w")
    await broker.dead_letter(dead_id, "boom", consumer_name="o:w")
    await broker.claim_batch("modulith-other", batch_size=1, consumer_name="x:w")
    _, subscription, _ = broker_schema()
    async with engine.begin() as conn:
        await conn.execute(
            delete(subscription).where(subscription.c.consumer_group == "modulith-old")
        )

    assert await broker.group_backlog() == {
        "modulith-orders": 2,
        "modulith-other": 3,
        "modulith-old": 3,
    }
    assert await broker.group_backlog(targets=["t.Stale"]) == {
        "modulith-orders": 1,
        "modulith-other": 3,
        "modulith-old": 3,
    }
    assert await broker.group_backlog(targets=("t.Live",)) == {"modulith-orders": 1}
    assert await broker.group_backlog(targets=["t.none"]) == {}
    assert await broker.group_backlog(targets=[]) == {}

    counted = (await broker.group_backlog(targets=["t.Stale"]))["modulith-orders"]
    assert await broker.drop_group("modulith-orders", targets=["t.Stale"]) == (1, counted)


async def test_active_groups_counts_only_recent_subscription_touches(engine: Any) -> None:
    from datetime import UTC, datetime, timedelta

    from sqlalchemy import event as sa_event
    from sqlalchemy import update

    broker = DatabaseBroker(engine=engine)
    for group in ("modulith-subscribed", "modulith-claiming", "modulith-idle"):
        await broker.subscribe(["t.A"], group)
    await broker.publish("t.A", b"x", {"event_type": "t.A"})
    await broker.claim_batch("modulith-claiming", batch_size=1, consumer_name="c:w")
    _, subscription, _ = broker_schema()
    long_ago = datetime.now(UTC) - timedelta(days=30)
    async with engine.begin() as conn:
        await conn.execute(
            update(subscription)
            .where(subscription.c.consumer_group != "modulith-subscribed")
            .values(updated_at=long_ago)
        )
    statements: list[str] = []

    def record(_conn: Any, _cursor: Any, statement: str, *_rest: Any) -> None:
        statements.append(statement)

    sa_event.listen(engine.sync_engine, "before_cursor_execute", record)
    try:
        live = await broker.active_groups(within_seconds=3600)
    finally:
        sa_event.remove(engine.sync_engine, "before_cursor_execute", record)

    # A claim no longer keeps a group live: every consumer touches its
    # subscriptions hourly, and a claimed_at scan has no index to ride on.
    assert live == {"modulith-subscribed"}
    assert not any("broker_message" in statement for statement in statements), statements


async def test_touch_subscriptions_stamps_only_the_named_rows(engine: Any) -> None:
    from datetime import UTC, datetime, timedelta

    from sqlalchemy import select, update

    broker = DatabaseBroker(engine=engine)
    await broker.subscribe(["t.A", "t.B"], "modulith-g")
    await broker.subscribe(["t.A"], "modulith-other")
    _, subscription, _ = broker_schema()
    long_ago = datetime.now(UTC) - timedelta(days=30)
    async with engine.begin() as conn:
        await conn.execute(update(subscription).values(updated_at=long_ago))

    await broker.touch_subscriptions(["t.A"], "modulith-g")

    async with engine.connect() as conn:
        rows = await conn.execute(
            select(subscription.c.target, subscription.c.consumer_group, subscription.c.updated_at)
        )
        touched = {
            (row[0], row[1]) for row in rows if row[2].replace(tzinfo=UTC) > long_ago + timedelta(1)
        }
    assert touched == {("t.A", "modulith-g")}


async def test_running_consumer_keeps_an_idle_group_live(engine: Any) -> None:
    from datetime import UTC, datetime, timedelta

    from sqlalchemy import update

    broker = DatabaseBroker(engine=engine)
    consumer = DatabaseConsumer(
        broker=broker,
        bus=InMemoryEventBus(),
        serializer=JsonEventSerializer(),
        consumer_name="idle:1",
        group="modulith-idle",
        targets=["t.A"],
        poll_interval_s=0.01,
    )
    consumer._subscription_refresh_s = 0.05
    _, subscription, _ = broker_schema()
    await consumer.start()
    try:
        async with engine.begin() as conn:
            await conn.execute(
                update(subscription).values(updated_at=datetime.now(UTC) - timedelta(days=30))
            )
        await asyncio.sleep(0.3)

        assert await broker.active_groups(within_seconds=3600) == {"modulith-idle"}
    finally:
        await consumer.stop()


async def test_has_schema_is_false_without_creating_tables(tmp_path: Path) -> None:
    missing = tmp_path / "missing.db"
    broker = DatabaseBroker(url=f"sqlite+aiosqlite:///{missing}")
    try:
        assert await broker.has_schema() is False
        assert not missing.exists()
    finally:
        await broker.close()

    empty = tmp_path / "empty.db"
    sqlite3.connect(empty).close()
    broker = DatabaseBroker(url=f"sqlite+aiosqlite:///{empty}")
    try:
        assert await broker.has_schema() is False
        tables = sqlite3.connect(empty).execute("SELECT name FROM sqlite_master").fetchall()
        assert tables == []
        await broker.subscribe(["t.A"], "g")
        assert await broker.has_schema() is True
    finally:
        await broker.close()


def test_store_location_masks_the_password() -> None:
    # SQLAlchemy rejects a SQLite URL that carries a user or host, so only a
    # server driver gives the URL a password to mask.
    pytest.importorskip("asyncpg", reason="needs the modupy[postgres] extra (asyncpg)")
    broker = DatabaseBroker(url="postgresql+asyncpg://app:s3cret@db.internal:5432/shop")

    assert broker.store_location == "postgresql+asyncpg://***@db.internal:5432/shop"


async def test_subscriber_groups_names_every_group_of_each_target(engine: Any) -> None:
    broker = DatabaseBroker(engine=engine)
    await broker.subscribe(["t.Only", "t.Shared", "t.Unasked"], "modulith-orders")
    await broker.subscribe(["t.Shared"], "warehouse")

    assert await broker.subscriber_groups(["t.Only", "t.Shared", "t.Nobody"]) == {
        "t.Only": {"modulith-orders"},
        "t.Shared": {"modulith-orders", "warehouse"},
    }


async def test_sole_subscriber_targets_lists_targets_no_other_group_holds(engine: Any) -> None:
    broker = DatabaseBroker(engine=engine)
    await broker.subscribe(["t.Only", "t.Shared", "t.Also"], "modulith-retired")
    await broker.subscribe(["t.Shared"], "modulith-orders")

    assert await broker.sole_subscriber_targets("modulith-retired") == ["t.Also", "t.Only"]
    assert await broker.sole_subscriber_targets("modulith-orders") == []


async def test_listener_that_never_returns_degrades_database_consumer_health(
    engine: Any, caplog: pytest.LogCaptureFixture
) -> None:
    async def hang(evt: WidgetCreated) -> None:
        await asyncio.Event().wait()

    bus = InMemoryEventBus()
    bus.register(WidgetCreated, hang)
    serializer = JsonEventSerializer(allowed_event_types=[WidgetCreated])
    broker = DatabaseBroker(engine=engine)
    target = f"{WidgetCreated.__module__}.{WidgetCreated.__qualname__}"
    consumer = DatabaseConsumer(
        broker=broker,
        bus=bus,
        serializer=serializer,
        consumer_name="inventory:1",
        group="modulith-inventory",
        targets=[target],
        poll_interval_s=0.01,
        reclaim_stale_seconds=0.05,
    )
    caplog.set_level(logging.ERROR, logger="modulith")
    await consumer.start()
    try:
        await broker.publish(
            target, serializer.serialize(WidgetCreated(name="w")), {"event_type": target}
        )

        async def _degraded() -> bool:
            return consumer.health().status == "degraded"

        await _until_async(_degraded)
        assert target in (consumer.health().detail or "")

        async def _logged() -> bool:
            return any(
                record.levelno == logging.ERROR and target in record.getMessage()
                for record in caplog.records
            )

        await _until_async(_logged)
    finally:
        await consumer.stop()


@event
@dataclass(frozen=True)
class SiblingNoteSent:
    text: str


async def _statuses_by_target(engine: Any) -> dict[str, list[str]]:
    from sqlalchemy import select

    _, _, message = broker_schema()
    async with engine.connect() as conn:
        result = await conn.execute(select(message.c.target, message.c.status))
        out: dict[str, list[str]] = {}
        for target, status in result:
            out.setdefault(target, []).append(status)
        return out


async def _statuses_equal(engine: Any, expected: dict[str, list[str]]) -> bool:
    return await _statuses_by_target(engine) == expected


async def test_consumer_leaves_rows_for_a_target_it_no_longer_consumes_pending(
    engine: Any, caplog: pytest.LogCaptureFixture
) -> None:
    delivered: list[str] = []

    async def handler(evt: WidgetCreated) -> None:
        delivered.append(evt.name)

    bus = InMemoryEventBus()
    bus.register(WidgetCreated, handler)
    serializer = JsonEventSerializer(allowed_event_types=[WidgetCreated])
    broker = DatabaseBroker(engine=engine, completion_mode="mark")
    live = f"{WidgetCreated.__module__}.{WidgetCreated.__qualname__}"
    stale = f"{SiblingNoteSent.__module__}.{SiblingNoteSent.__qualname__}"
    await broker.subscribe([stale], "modulith-inventory")
    consumer = DatabaseConsumer(
        broker=broker,
        bus=bus,
        serializer=serializer,
        consumer_name="inventory:1",
        group="modulith-inventory",
        targets=[live],
        poll_interval_s=0.01,
    )
    await consumer.start()
    try:
        sibling_payload = JsonEventSerializer().serialize(SiblingNoteSent(text="n"))
        await broker.publish(stale, sibling_payload, {"event_type": stale})
        await broker.publish(
            live, serializer.serialize(WidgetCreated(name="w1")), {"event_type": live}
        )
        await _until_async(lambda: _delivered(delivered))
        await _until_async(lambda: _statuses_equal(engine, {stale: ["pending"], live: ["done"]}))
    finally:
        await consumer.stop()
    assert not [r for r in caplog.records if r.levelno >= logging.ERROR]


async def test_consumer_completes_a_foreign_type_on_a_target_it_consumes_without_dead_lettering(
    engine: Any, caplog: pytest.LogCaptureFixture
) -> None:
    delivered: list[str] = []

    async def handler(evt: WidgetCreated) -> None:
        delivered.append(evt.name)

    bus = InMemoryEventBus()
    bus.register(WidgetCreated, handler)
    serializer = JsonEventSerializer(allowed_event_types=[WidgetCreated])
    broker = DatabaseBroker(engine=engine, completion_mode="mark")
    live = f"{WidgetCreated.__module__}.{WidgetCreated.__qualname__}"
    foreign_type = f"{SiblingNoteSent.__module__}.{SiblingNoteSent.__qualname__}"
    consumer = DatabaseConsumer(
        broker=broker,
        bus=bus,
        serializer=serializer,
        consumer_name="inventory:1",
        group="modulith-inventory",
        targets=[live],
        poll_interval_s=0.01,
    )
    caplog.set_level(logging.DEBUG, logger="modulith")
    await consumer.start()
    try:
        # An undecodable payload proves the foreign row is never deserialized.
        await broker.publish(live, b"not json", {"event_type": foreign_type})
        await broker.publish(
            live, serializer.serialize(WidgetCreated(name="w1")), {"event_type": live}
        )
        await _until_async(lambda: _statuses_equal(engine, {live: ["done", "done"]}))
    finally:
        await consumer.stop()
    assert delivered == ["w1"]
    assert [r.levelno for r in caplog.records if foreign_type in r.getMessage()] == [logging.DEBUG]
    assert not [r for r in caplog.records if r.levelno >= logging.WARNING]


@pytest.mark.parametrize(
    "event_type", [None, "nonexistent.module.Ghost"], ids=["missing", "unknown-class"]
)
async def test_consumer_dead_letters_a_row_whose_event_type_names_no_loaded_class(
    engine: Any, event_type: str | None
) -> None:
    serializer = JsonEventSerializer(allowed_event_types=[WidgetCreated])
    broker = DatabaseBroker(engine=engine, completion_mode="mark")
    live = f"{WidgetCreated.__module__}.{WidgetCreated.__qualname__}"
    consumer = DatabaseConsumer(
        broker=broker,
        bus=InMemoryEventBus(),
        serializer=serializer,
        consumer_name="inventory:1",
        group="modulith-inventory",
        targets=[live],
        poll_interval_s=0.01,
    )
    await consumer.start()
    try:
        await broker.publish(live, b"{}", {} if event_type is None else {"event_type": event_type})
        await _until_async(lambda: _statuses_equal(engine, {live: ["dead"]}))
    finally:
        await consumer.stop()


def _stale_warnings(caplog: pytest.LogCaptureFixture, target: str) -> list[str]:
    return [
        r.getMessage()
        for r in caplog.records
        if r.levelno == logging.WARNING
        and "drop-group" in r.getMessage()
        and target in r.getMessage()
    ]


async def test_consumer_warns_once_at_start_about_a_stale_subscription(
    engine: Any, caplog: pytest.LogCaptureFixture
) -> None:
    delivered: list[str] = []

    async def handler(evt: WidgetCreated) -> None:
        delivered.append(evt.name)

    bus = InMemoryEventBus()
    bus.register(WidgetCreated, handler)
    serializer = JsonEventSerializer(allowed_event_types=[WidgetCreated])
    broker = DatabaseBroker(engine=engine)
    live = f"{WidgetCreated.__module__}.{WidgetCreated.__qualname__}"
    stale = f"{SiblingNoteSent.__module__}.{SiblingNoteSent.__qualname__}"
    await broker.subscribe([stale, live], "modulith-inventory")
    sibling_payload = JsonEventSerializer().serialize(SiblingNoteSent(text="n"))
    for _ in range(2):
        await broker.publish(stale, sibling_payload, {"event_type": stale})
    consumer = DatabaseConsumer(
        broker=broker,
        bus=bus,
        serializer=serializer,
        consumer_name="inventory:1",
        group="modulith-inventory",
        targets=[live],
        poll_interval_s=0.01,
    )
    caplog.set_level(logging.WARNING)
    await consumer.start()
    try:
        for name in ("w1", "w2", "w3"):
            await broker.publish(stale, sibling_payload, {"event_type": stale})
            await broker.publish(
                live, serializer.serialize(WidgetCreated(name=name)), {"event_type": live}
            )
        await _until_async(lambda: _async_true(sorted(delivered) == ["w1", "w2", "w3"]))
    finally:
        await consumer.stop()

    warnings = _stale_warnings(caplog, stale)
    assert len(warnings) == 1
    assert "2 undelivered" in warnings[0]
    assert f"modulith broker drop-group modulith-inventory --target {stale}" in warnings[0]
    assert _stale_warnings(caplog, live) == []


async def test_consumer_without_targets_warns_about_its_groups_leftover_subscriptions(
    engine: Any, caplog: pytest.LogCaptureFixture
) -> None:
    broker = DatabaseBroker(engine=engine)
    stale = f"{SiblingNoteSent.__module__}.{SiblingNoteSent.__qualname__}"
    await broker.subscribe([stale], "modulith-inventory")
    await broker.publish(stale, b"{}", {"event_type": stale})
    consumer = DatabaseConsumer(
        broker=broker,
        bus=InMemoryEventBus(),
        serializer=JsonEventSerializer(),
        consumer_name="inventory:1",
        group="modulith-inventory",
        targets=[],
        poll_interval_s=0.01,
    )
    caplog.set_level(logging.WARNING)
    await consumer.start()
    await consumer.stop()

    warnings = _stale_warnings(caplog, stale)
    assert len(warnings) == 1
    assert "1 undelivered" in warnings[0]


async def _async_true(value: bool) -> bool:
    return value


async def test_drop_group_with_targets_removes_only_those_targets(engine: Any) -> None:
    broker = DatabaseBroker(engine=engine)
    await broker.subscribe(["t.Stale", "t.Live"], "modulith-orders")
    await broker.subscribe(["t.Stale"], "modulith-billing")
    for target in ("t.Stale", "t.Stale", "t.Live"):
        await broker.publish(target, b"x", {"event_type": target})

    assert await broker.drop_group("modulith-orders", targets=["t.Stale"]) == (1, 2)

    assert await broker.stale_targets("modulith-orders", []) == {"t.Live": 1}
    assert await broker.stale_targets("modulith-billing", []) == {"t.Stale": 2}
    await broker.publish("t.Stale", b"x", {"event_type": "t.Stale"})
    assert await broker.stale_targets("modulith-orders", []) == {"t.Live": 1}


# ---------------------------------------------------------------------------
# Server-database transactions: retry only what the server rolled back
# ---------------------------------------------------------------------------


class _ScriptedTransactionEngine:
    """A server-database engine whose transactions fail where the test says.

    ``statement_errors`` are raised by the operation's statement, one per
    transaction, and ``commit_errors`` when the transaction commits.
    """

    def __init__(
        self,
        dialect: str,
        *,
        statement_errors: tuple[Exception, ...] = (),
        commit_errors: tuple[Exception, ...] = (),
    ) -> None:
        self.dialect = SimpleNamespace(name=dialect)
        self.statement_errors = list(statement_errors)
        self.commit_errors = list(commit_errors)
        self.begins = 0
        self.committed: list[str] = []

    @contextlib.asynccontextmanager
    async def begin(self) -> Any:
        self.begins += 1
        yield self
        if self.commit_errors:
            raise self.commit_errors.pop(0)
        self.committed.append("row")

    async def insert(self) -> str:
        if self.statement_errors:
            raise self.statement_errors.pop(0)
        return "ok"


def _mysql_error(code: int, *, lost: bool = False) -> Exception:
    from sqlalchemy.exc import OperationalError

    return OperationalError("stmt", {}, Exception(code, "text"), connection_invalidated=lost)


def _postgres_error(sqlstate: str) -> Exception:
    from sqlalchemy.exc import DBAPIError

    return DBAPIError("stmt", {}, type("PgError", (Exception,), {"sqlstate": sqlstate})())


@pytest.mark.parametrize(
    ("dialect", "script"),
    [
        ("mysql", {"statement_errors": (_mysql_error(1213), _mysql_error(1213))}),
        ("mysql", {"commit_errors": (_mysql_error(1213),)}),
        ("postgresql", {"statement_errors": (_postgres_error("40P01"),)}),
        ("postgresql", {"commit_errors": (_postgres_error("40001"),)}),
        ("mysql", {"statement_errors": (_mysql_error(2013, lost=True),)}),
    ],
    ids=["deadlock", "deadlock-at-commit", "pg-deadlock", "pg-serialization", "idle-connection"],
)
async def test_a_transaction_the_server_rolled_back_is_run_again(
    dialect: str, script: dict[str, Any]
) -> None:
    engine = _ScriptedTransactionEngine(dialect, **script)
    broker = DatabaseBroker(engine=engine)
    failures = sum(len(errors) for errors in script.values())

    assert await broker._write(lambda conn: conn.insert()) == "ok"

    assert engine.begins == failures + 1
    assert engine.committed == ["row"]


@pytest.mark.parametrize(
    ("script", "why"),
    [
        ({"commit_errors": (_mysql_error(2013, lost=True),)}, "may have committed"),
        ({"statement_errors": (_mysql_error(1205),)}, "already waited for the lock"),
        ({"statement_errors": (_mysql_error(1146),)}, "fails the same way again"),
    ],
)
async def test_a_transaction_that_may_have_committed_or_cannot_succeed_runs_once(
    script: dict[str, Any], why: str
) -> None:
    from sqlalchemy.exc import OperationalError

    engine = _ScriptedTransactionEngine("mysql", **script)

    with pytest.raises(OperationalError):
        await DatabaseBroker(engine=engine)._write(lambda conn: conn.insert())

    assert engine.begins == 1, why


async def test_a_transaction_that_keeps_deadlocking_gives_up() -> None:
    from sqlalchemy.exc import OperationalError

    errors = tuple(_mysql_error(1213) for _ in range(99))
    engine = _ScriptedTransactionEngine("mysql", statement_errors=errors)

    with pytest.raises(OperationalError):
        await DatabaseBroker(engine=engine)._write(lambda conn: conn.insert())

    assert engine.begins == _SQLITE_BUSY_MAX_RETRIES


# ---------------------------------------------------------------------------
# A database server that stops answering
# ---------------------------------------------------------------------------


@pytest.fixture
def unanswering_broker(monkeypatch: Any) -> DatabaseBroker:
    """A broker whose Postgres server accepts a transaction and then says nothing."""
    import modulith.adapters.db_broker as db_broker_module

    monkeypatch.setattr(db_broker_module, "_SERVER_CALL_TIMEOUT_S", 0.05)
    monkeypatch.setattr(db_broker_module, "_CLAIM_TIMEOUT_FACTOR", 1.0)
    engine: Any = _BlockedEngine("postgresql")
    engine.url = make_url("postgresql+asyncpg://app:s3cret@db.internal/shop?password=s3cret")
    broker = DatabaseBroker(engine=engine)
    broker._schema_ready = True
    return broker


@pytest.mark.parametrize(
    "call",
    [
        lambda b: b.publish("t", b"{}", {"event_type": "t"}),
        lambda b: b.ack("r1", consumer_name="c1"),
        lambda b: b.fail("r1", "boom", consumer_name="c1", max_attempts=3),
        lambda b: b.dead_letter("r1", "boom", consumer_name="c1"),
        lambda b: b.renew_claims(["r1"], consumer_name="c1"),
        lambda b: b.release_claims(["r1"], consumer_name="c1"),
        lambda b: b.release_interrupted_claims(["r1"], consumer_name="c1"),
        lambda b: b.touch_subscriptions(["t"], "g"),
        lambda b: b.claim_batch("g", batch_size=1, consumer_name="c1", reclaim_stale_seconds=0.05),
    ],
    ids=[
        "publish",
        "ack",
        "fail",
        "dead_letter",
        "renew_claims",
        "release_claims",
        "release_interrupted_claims",
        "touch_subscriptions",
        "claim_batch",
    ],
)
async def test_a_call_the_database_never_answers_times_out_naming_it(
    unanswering_broker: DatabaseBroker, call: Any
) -> None:
    task = await _settled(call(unanswering_broker), "a call to a frozen server")

    with pytest.raises(TimeoutError) as raised:
        task.result()

    assert str(raised.value) == (
        "the database at postgresql+asyncpg://***@db.internal/shop?*** did not answer within 0.05s"
    )


async def test_a_claim_cut_off_gives_the_next_one_longer(monkeypatch: Any) -> None:
    """A claim slower than the limit on a huge table must finish in the end,
    while one on a dead connection must not wait that long."""
    import modulith.adapters.db_broker as db_broker_module

    monkeypatch.setattr(db_broker_module, "_SERVER_CALL_TIMEOUT_S", 0.05)
    engine: Any = _BlockedEngine("postgresql")
    engine.url = make_url("postgresql+asyncpg://db.internal/shop")
    broker = DatabaseBroker(engine=engine)
    broker._schema_ready = True

    async def unanswered_statement(_op: Any, **_kwargs: Any) -> None:
        await asyncio.Event().wait()

    monkeypatch.setattr(broker, "_write", unanswered_statement)

    async def limit_of_a_claim() -> str:
        claim = broker.claim_batch(
            "g", batch_size=1, consumer_name="c1", reclaim_stale_seconds=0.05
        )
        task = await _settled(claim, "a claim on a frozen server")
        return str(task.exception()).rpartition("within ")[2]

    assert [await limit_of_a_claim() for _ in range(6)] == [
        "0.05s", "0.1s", "0.2s", "0.4s", "0.5s", "0.5s"
    ]  # fmt: skip

    async def write(*_: Any, **__: Any) -> list[Any]:
        return []

    monkeypatch.setattr(broker, "_write", write)
    await broker.claim_batch("g", batch_size=1, consumer_name="c1", reclaim_stale_seconds=0.05)
    monkeypatch.undo()
    broker._call_timeout_s = 0.05
    assert await limit_of_a_claim() == "0.05s"


async def test_a_call_that_timed_out_drops_the_pools_idle_connections(
    tmp_path: Path, monkeypatch: Any
) -> None:
    """They may be as dead as the one it waited on, and each would cost the
    next call another such wait."""
    broker = DatabaseBroker(url=f"sqlite+aiosqlite:///{tmp_path / 'b.db'}")
    await broker.subscribe(["t"], "g")
    pool = broker.engine.sync_engine.pool
    assert pool.checkedin() == 1
    monkeypatch.setattr(broker, "_is_sqlite", False)  # SQLite calls have no limit
    try:
        async with broker._answer_within(5):
            pass
        with pytest.raises(TimeoutError, match=r"^the driver's own limit$"):
            async with broker._answer_within(5):
                raise TimeoutError("the driver's own limit")
        assert broker.engine.sync_engine.pool is pool

        with pytest.raises(TimeoutError, match=r"did not answer within 0\.05s"):
            async with broker._answer_within(0.05):
                await asyncio.Event().wait()
        assert broker.engine.sync_engine.pool is not pool
        assert pool.checkedin() == 0
        assert await broker.group_backlog() == {"g": 0}
    finally:
        await broker.close()


async def test_the_first_call_of_a_process_times_out_on_a_frozen_server(
    unanswering_broker: DatabaseBroker,
) -> None:
    unanswering_broker._schema_ready = False

    task = await _settled(
        unanswering_broker.publish("t", b"{}", {"event_type": "t"}), "creating the tables"
    )

    with pytest.raises(TimeoutError, match=r"did not answer within 0\.05s"):
        task.result()


@pytest.mark.parametrize("operation", ["cold-publish", "warm-publish", "subscribe", "start"])
async def test_server_timeout_covers_statements_after_connecting(
    unanswering_broker: DatabaseBroker, monkeypatch: pytest.MonkeyPatch, operation: str
) -> None:
    broker = unanswering_broker
    broker._schema_ready = operation != "cold-publish"
    entered = asyncio.Event()

    async def blocked(*args: Any) -> None:
        entered.set()
        await asyncio.Event().wait()

    @contextlib.asynccontextmanager
    async def begin() -> AsyncIterator[Any]:
        yield SimpleNamespace(run_sync=blocked, execute=blocked)

    monkeypatch.setattr(broker.engine, "begin", begin)
    consumer = _inventory_consumer(broker)
    if operation == "start":
        call = consumer.start()
    elif operation == "subscribe":
        call = broker.subscribe(["t"], "g")
    else:
        call = broker.publish("t", b"{}", {"event_type": "t"})
    task = asyncio.create_task(call)
    try:
        await asyncio.wait_for(entered.wait(), 5)
        done, _ = await asyncio.wait({task}, timeout=2)
        assert done, f"{operation} never timed out"
        with pytest.raises(TimeoutError, match=r"did not answer within 0\.05s"):
            task.result()
        assert broker._schema_ready == (operation != "cold-publish")
        if operation == "start":
            assert not consumer.health().ready
            assert consumer._task is None
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await consumer.stop()


async def test_cancelling_initial_schema_work_leaves_it_retryable() -> None:
    engine = _BlockedSchemaEngine("postgresql")
    broker = DatabaseBroker(engine=engine)
    publish = asyncio.create_task(broker.publish("t", b"{}"))
    await asyncio.wait_for(engine.conn.entered.wait(), 5)
    publish.cancel()
    with pytest.raises(asyncio.CancelledError):
        await publish
    assert not broker._schema_ready
    engine.conn.release.set()
    await asyncio.wait_for(broker._ensure_schema(), 5)
    assert broker._schema_ready


async def test_asking_who_subscribes_times_out_on_a_server_that_stops_in_a_statement(
    unanswering_broker: DatabaseBroker, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A worker asks this before it starts."""

    async def execute(_statement: Any) -> None:
        await asyncio.Event().wait()

    @contextlib.asynccontextmanager
    async def begin() -> AsyncIterator[Any]:
        yield SimpleNamespace(execute=execute)

    monkeypatch.setattr(unanswering_broker._engine, "begin", begin)

    task = await _settled(unanswering_broker.subscriber_groups(["t"]), "reading the subscribers")

    with pytest.raises(TimeoutError, match=r"did not answer within 0\.05s"):
        task.result()


async def test_reclaim_stale_seconds_raises_the_time_a_call_may_take() -> None:
    def limit(options: dict[str, Any]) -> float:
        engine = _BlockedEngine("postgresql")
        return DatabaseBroker(engine=engine, engine_options=options)._call_timeout_s

    assert limit({}) == limit({"reclaim_stale_seconds": 5}) == 60.0
    assert limit({"reclaim_stale_seconds": 300}) == 300.0
    # A process that only publishes starts with a value its consumers reject.
    assert limit({"reclaim_stale_seconds": "soon"}) == 60.0


# ---------------------------------------------------------------------------
# SQLite: one process's own writes take turns
# ---------------------------------------------------------------------------


async def test_a_write_that_never_gets_its_turn_says_what_to_use_instead(monkeypatch: Any) -> None:
    import modulith.adapters.db_broker as db_broker_module

    monkeypatch.setattr(db_broker_module, "_SQLITE_BUSY_TOTAL_BUDGET_S", 60.0)
    monkeypatch.setattr(db_broker_module, "_SQLITE_CONNECTION_WAIT_S", 0.05)
    engine = _BlockedEngine()
    broker = DatabaseBroker(engine=engine)

    async def op(_conn: Any) -> None:
        pytest.fail("neither write may enter its operation")

    first = asyncio.create_task(broker._write(op))
    await engine.entered.wait()
    try:
        task = await _settled(broker._write(op), "a write waiting for its turn")
        with pytest.raises(TimeoutError, match=r'busy with earlier writes.*broker = "shm"'):
            task.result()
    finally:
        first.cancel()
        await asyncio.gather(first, return_exceptions=True)


# ---------------------------------------------------------------------------
# Terminal rows age from the moment they became terminal
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("outcome", ["done", "failed", "poison", "crashed"])
async def test_prune_ages_a_row_from_when_it_finished_not_from_its_publish(
    engine: Any, outcome: str
) -> None:
    """A row that waited longer than the retention for its consumer would
    otherwise be deleted before anyone could see its dead letter."""
    broker = DatabaseBroker(engine=engine, completion_mode="mark")
    await broker._ensure_schema()
    await _insert(engine, id="late", target="A", group="g", status="pending", age_seconds=1000)
    claim: dict[str, Any] = {"batch_size": 1, "consumer_name": "c1"}
    [row] = await broker.claim_batch("g", **claim)
    if outcome == "done":
        await broker.ack(row["id"], consumer_name="c1")
    elif outcome == "failed":
        await broker.fail(row["id"], "boom", consumer_name="c1", max_attempts=1)
    elif outcome == "poison":
        await broker.dead_letter(row["id"], "boom", consumer_name="c1")
    else:
        await broker.renew_claims([row["id"]], consumer_name="c1", start_dispatch=True)
        await asyncio.sleep(0.01)
        assert await broker.claim_batch("g", **claim, reclaim_stale_seconds=0, max_attempts=1) == []

    assert await broker.prune(retention_age_seconds=100) == 0
    await asyncio.sleep(0.05)
    assert await broker.prune(retention_age_seconds=0.001) == 1


async def test_prune_by_count_keeps_the_rows_that_finished_last(engine: Any) -> None:
    broker = DatabaseBroker(engine=engine, completion_mode="mark")
    await broker._ensure_schema()
    for row_id, age in (("old", 1000), ("newer", 500)):
        await _insert(engine, id=row_id, target="A", group="g", status="pending", age_seconds=age)
    rows = await broker.claim_batch("g", batch_size=2, consumer_name="c1")
    assert [row["id"] for row in rows] == ["old", "newer"]
    await broker.fail("newer", "boom", consumer_name="c1", max_attempts=1)
    await asyncio.sleep(0.01)
    await broker.fail("old", "boom", consumer_name="c1", max_attempts=1)

    assert await broker.prune(retention_count=1) == 1

    assert [entry.id for entry in await broker.list_dead_letters()] == ["old"]


async def test_a_stored_publish_removes_a_bounded_number_of_expired_messages(
    engine: Any, monkeypatch: Any
) -> None:
    import modulith.adapters.db_broker as db_broker_module

    monkeypatch.setattr(db_broker_module, "_RETAINED_ID_CHUNK", 2)
    broker = DatabaseBroker(engine=engine, no_subscriber_policy="store")
    await broker._ensure_schema()
    retained, _ = db_broker_module._retained_tables()
    long_ago = datetime.now(UTC) - timedelta(days=2)
    async with engine.begin() as conn:
        await conn.execute(
            retained.insert(),
            [
                {
                    "id": f"expired-{i}",
                    "target": "t",
                    "event_type": "t",
                    "payload": b"{}",
                    "headers": None,
                    "created_at": long_ago,
                    "expires_at": long_ago,
                }
                for i in range(5)
            ],
        )

    async def left() -> int:
        from sqlalchemy import func, select

        async with engine.connect() as conn:
            query = select(func.count()).where(retained.c.id.like("expired-%"))
            return int((await conn.execute(query)).scalar_one())

    remaining = []
    for _ in range(3):
        await broker.publish("t", b"{}", {"event_type": "t"})
        remaining.append(await left())

    assert remaining == [3, 1, 0]


# ---------------------------------------------------------------------------
# A url the broker cannot use
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("url", "says"),
    [
        ("notaurl", "is not a database URL"),
        ("postgresql+asyncpg://app:s3cret@db:port/shop", "its port is not a number"),
        ("postgres://app:s3cret@db/shop", "Use postgresql+asyncpg://"),
        ("sqlite:///broker.db", "Use sqlite+aiosqlite://"),
        ("mysql+pymysql://app:s3cret@db/shop?password=s3cret", "Use mysql+aiomysql://"),
        ("mysql+nodriver://app:s3cret@db/shop", "Use mysql+aiomysql://"),
        ("nosuchdb://app:s3cret@db/shop", "Use one of mariadb+aiomysql"),
    ],
)
def test_an_unusable_url_names_the_setting_and_the_fix_but_no_password(url: str, says: str) -> None:
    from modulith import ConfigurationError

    with pytest.raises(ConfigurationError) as raised:
        DatabaseBroker(url=url)

    message = str(raised.value)
    assert "[tool.modulith.broker_options].url or MODULITH_BROKER_URL" in message
    assert says in message
    assert "s3cret" not in message


def test_a_missing_driver_names_the_extra(monkeypatch: Any) -> None:
    from modulith import ConfigurationError

    monkeypatch.setitem(sys.modules, "asyncpg", None)

    with pytest.raises(ConfigurationError, match=r"pip install 'modupy\[database\]'") as raised:
        DatabaseBroker(url="postgresql+asyncpg://app:s3cret@db/shop")

    assert "s3cret" not in str(raised.value)


@pytest.mark.parametrize("url", ["sqlite+aiosqlite:///broker.db", None])
def test_selecting_the_broker_without_sqlalchemy_names_the_extra(
    make_fake_app: Any, monkeypatch: Any, url: str | None
) -> None:
    from modulith import ConfigurationError, configure

    make_fake_app({"orders": ""})
    for name in [n for n in sys.modules if n.partition(".")[0] == "sqlalchemy"]:
        monkeypatch.delitem(sys.modules, name)
    monkeypatch.setitem(sys.modules, "sqlalchemy", None)
    options = {} if url is None else {"url": url}
    configure(package="fakeapp", topology="processes", broker="database", broker_options=options)

    with pytest.raises(ConfigurationError, match=r"pip install 'modupy\[database\]'"):
        _runtime.ensure_bootstrapped()


async def test_ensure_schema_waits_for_a_peer_that_is_still_creating_the_tables() -> None:
    from sqlalchemy.exc import OperationalError

    class _BusyPeerEngine(_SequencedSchemaEngine):
        """MySQL while another process runs its CREATE TABLE statements."""

        def __init__(self) -> None:
            super().__init__([])
            self.dialect = SimpleNamespace(name="mysql")
            self.refusals = 6

        def begin(self) -> _RaceBegin:
            if self.refusals:
                self.refusals -= 1
                raise OperationalError(
                    "SHOW", {}, Exception(1684, "skipped since its definition is being modified")
                )
            return super().begin()

    broker = DatabaseBroker(engine=_BusyPeerEngine())

    await broker._ensure_schema()

    assert broker._schema_ready is True
