"""What a failing listener leaves behind: a stored attempt, a log line, and a
sweep that goes on to the next event.

The tests run on SQLite and, as integration tests, on Postgres, whose text
columns refuse characters an error message can contain.
"""

from __future__ import annotations

import asyncio
import logging
import traceback
from collections.abc import AsyncIterator, Callable, Iterator
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import Any
from uuid import UUID

import pytest
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from modulith import event, publish
from modulith.adapters import postgres_outbox
from modulith.adapters.postgres_outbox import Base, EventPublicationRow, PostgresPublicationStore
from modulith.builtin import outbox
from modulith.builtin.outbox import transaction
from modulith.runtime import _runtime
from modulith.serializers import JsonEventSerializer

ATTEMPTS = 3


@event
@dataclass(frozen=True)
class CardCharged:
    order_id: int


class Unprintable(Exception):
    def __str__(self) -> str:
        raise RuntimeError("no text")


failure: list[BaseException] = []
runs: list[int] = []
delivered: list[int] = []


async def send_receipt(event: CardCharged) -> None:
    """Fails for the first order and works for the others."""
    runs.append(event.order_id)
    if event.order_id == 0:
        raise failure[0]
    delivered.append(event.order_id)


@pytest.fixture(autouse=True)
def _reset() -> Iterator[None]:
    for log in (failure, runs, delivered):
        log.clear()
    for reset in (_runtime, outbox, postgres_outbox):
        reset._reset_for_testing()
    yield
    for reset in (_runtime, outbox, postgres_outbox):
        reset._reset_for_testing()


@pytest.fixture(params=["sqlite", pytest.param("postgres", marks=pytest.mark.integration)])
async def engine(request: pytest.FixtureRequest, tmp_path: Path) -> AsyncIterator[AsyncEngine]:
    if request.param == "postgres":
        eng = create_async_engine(str(request.getfixturevalue("postgres_url")))
    else:
        eng = create_async_engine(
            f"sqlite+aiosqlite:///{tmp_path / 'failures.db'}", poolclass=NullPool
        )
    async with eng.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
        await conn.run_sync(Base.metadata.create_all)
    yield eng
    await eng.dispose()


@pytest.fixture(params=["lease", "advisory_lock", "none"])
def strategy(request: pytest.FixtureRequest, engine: AsyncEngine) -> str:
    if request.param == "advisory_lock" and engine.dialect.name != "postgresql":
        pytest.skip("advisory locks need PostgreSQL")
    return str(request.param)


def _configure(engine: AsyncEngine, **settings: Any) -> None:
    settings.setdefault("start_loop", False)
    outbox.configure(
        PostgresPublicationStore(engine),
        JsonEventSerializer(allowed_event_types=[CardCharged]),
        dead_letter_after_attempts=ATTEMPTS,
        max_retry_backoff_seconds=0.001,
        **settings,
    )
    _runtime.configure(package="failuretest", auto_discover=False)
    _runtime.ensure_bootstrapped()
    assert _runtime.event_bus is not None
    _runtime.event_bus.register(CardCharged, send_receipt)


async def _publish_undelivered(engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch) -> None:
    """Commit one event whose listener fails and three behind it, as a crash
    right after the commits would leave them."""
    with monkeypatch.context() as crash:
        crash.setattr(PostgresPublicationStore, "_dispatch_after_commit", _crash)
        for order_id in range(4):
            async with transaction(async_sessionmaker(engine)):
                await publish(CardCharged(order_id))
        await asyncio.sleep(0)


async def _crash(store: PostgresPublicationStore, publication_id: UUID) -> None:
    pass


async def _row(engine: AsyncEngine) -> EventPublicationRow:
    """The row of the event whose listener fails."""
    async with async_sessionmaker(engine)() as session:
        rows = (
            await session.scalars(
                select(EventPublicationRow).order_by(EventPublicationRow.published_at)
            )
        ).all()
    assert len(rows) == 4
    return rows[0]


@pytest.mark.parametrize(
    ("error", "stored"),
    [
        (RuntimeError("card\x00declined"), "RuntimeError: card\\x00declined"),
        (RuntimeError("declined \ud83d"), "RuntimeError: declined \\ud83d"),
        (TimeoutError(), "TimeoutError"),
        (KeyError("customer"), "KeyError: 'customer'"),
        (Unprintable(), "Unprintable: "),
        (asyncio.CancelledError("client closed"), "CancelledError: client closed"),
    ],
    ids=["nul", "surrogate", "empty", "key", "unprintable", "cancelled"],
)
async def test_a_failure_is_stored_and_does_not_hold_up_the_events_behind_it(
    engine: AsyncEngine,
    strategy: str,
    monkeypatch: pytest.MonkeyPatch,
    error: BaseException,
    stored: str,
) -> None:
    failure.append(error)
    _configure(engine, claim_strategy=strategy)
    await _publish_undelivered(engine, monkeypatch)

    await outbox._guarded_sweep(timedelta(0))
    row = await _row(engine)
    assert row.attempt_count == 1
    assert row.last_error is not None and row.last_error.startswith(stored)
    assert delivered == [1, 2, 3]

    for _ in range(ATTEMPTS + 1):
        await asyncio.sleep(0.01)
        await outbox._guarded_sweep(timedelta(0))
    row = await _row(engine)
    assert (row.attempt_count, row.is_dead_lettered) == (ATTEMPTS, True)
    assert runs.count(0) == ATTEMPTS


async def test_the_retry_loop_outlives_a_listener_that_raises_cancelled_error(
    engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    failure.append(asyncio.CancelledError())
    _configure(engine, retry_interval_seconds=0.01, retry_stale_seconds=0.001)
    await _publish_undelivered(engine, monkeypatch)
    outbox.start()
    try:
        await _until(lambda: runs.count(0) == ATTEMPTS)
        assert outbox._retry_task is not None and not outbox._retry_task.done()
    finally:
        await outbox.shutdown()


async def test_stopping_the_loop_does_not_charge_the_delivery_it_interrupts(
    engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    started = asyncio.Event()

    async def hang(event: CardCharged) -> None:
        started.set()
        await asyncio.Event().wait()

    _configure(engine)
    monkeypatch.setattr(outbox, "_resolve_listener", lambda publication, event: hang)
    await _publish_undelivered(engine, monkeypatch)
    sweep = asyncio.create_task(outbox._guarded_sweep(timedelta(0)))
    await started.wait()
    sweep.cancel()
    with pytest.raises(asyncio.CancelledError):
        await sweep
    row = await _row(engine)
    assert (row.attempt_count, row.last_error, row.claim_token) == (0, None, None)


async def test_a_cancelled_error_from_the_completion_write_leaves_the_row_to_its_lease(
    engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """The listener ran, so releasing the row would deliver it again at once."""

    async def closed(*args: Any) -> bool:
        raise asyncio.CancelledError("connection closed")

    failure.append(RuntimeError())
    _configure(engine)
    await _publish_undelivered(engine, monkeypatch)
    monkeypatch.setattr(PostgresPublicationStore, "complete_claim", closed)

    assert await outbox._guarded_sweep(timedelta(0)) is False

    assert "outbox sweep failed" in caplog.text
    assert delivered == [1]
    async with async_sessionmaker(engine)() as session:
        rows = await session.scalars(
            select(EventPublicationRow).order_by(EventPublicationRow.published_at)
        )
        row = rows.all()[1]
    assert (row.completed_at, row.dispatch_started) == (None, True)
    assert row.claim_token is not None


async def _until(condition: Callable[[], bool]) -> None:
    async with asyncio.timeout(30):
        while not condition():
            await asyncio.sleep(0.01)


async def test_every_failed_attempt_is_logged_and_only_the_first_with_a_traceback(
    engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    failure.append(TimeoutError())
    _configure(engine)
    await _publish_undelivered(engine, monkeypatch)
    with caplog.at_level(logging.WARNING, logger="modulith"):
        for _ in range(ATTEMPTS + 1):
            await outbox._guarded_sweep(timedelta(0))
            await asyncio.sleep(0.01)

    listener = f"{__name__}.send_receipt"
    row_id = str((await _row(engine)).id)
    attempts = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(attempts) == ATTEMPTS
    for number, record in enumerate(attempts, start=1):
        message = record.getMessage()
        assert listener in message and "CardCharged" in message and row_id in message
        # Within the staleness threshold and one sweep interval, both 30 s here.
        next_try = "the last one" if number == ATTEMPTS else "next try within 60 s"
        assert f"attempt {number} of {ATTEMPTS}, {next_try}" in message
        assert message.endswith("TimeoutError")
        assert bool(record.exc_info) is (number == 1)
    assert attempts[0].exc_info
    frames = traceback.extract_tb(attempts[0].exc_info[2])
    assert [frame.name for frame in frames] == ["send_receipt"]

    [dead] = [r.getMessage() for r in caplog.records if r.levelno == logging.ERROR]
    assert f"dead-lettered after {ATTEMPTS} attempt(s)" in dead
    assert listener in dead and "CardCharged" in dead and "TimeoutError" in dead


async def test_a_database_that_refuses_the_error_text_gets_it_in_ascii(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """MySQL with a three-byte character set refuses an emoji, for one."""
    failure.append(RuntimeError("declined 💳"))
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'narrow.db'}")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
        await conn.execute(
            text(
                "CREATE TRIGGER narrow BEFORE UPDATE ON event_publications "
                "WHEN unicode(replace(NEW.last_error, 'RuntimeError: declined ', '')) > 65535 "
                "BEGIN SELECT RAISE(ABORT, 'incorrect string value'); END"
            )
        )
    _configure(engine)
    await _publish_undelivered(engine, monkeypatch)
    await outbox._guarded_sweep(timedelta(0))
    row = await _row(engine)
    assert (row.attempt_count, row.last_error) == (1, "RuntimeError: declined \\U0001f4b3")
    assert delivered == [1, 2, 3]
    await engine.dispose()


class ClosedBroker:
    async def publish(self, *args: Any, **kwargs: Any) -> None:
        raise asyncio.CancelledError("connection closed")

    async def close(self) -> None:
        pass


async def test_a_broker_send_that_raises_cancelled_error_is_charged(engine: AsyncEngine) -> None:
    _configure(engine)
    assert _runtime.broker_registry is not None
    _runtime.broker_registry.register("closed", ClosedBroker())
    async with transaction(async_sessionmaker(engine)):
        route = await outbox.persist_broker_route(CardCharged(1), "closed://orders")
    await postgres_outbox._store_stack[-1].wait_for_dispatch()
    async with async_sessionmaker(engine)() as session:
        row = await session.get(EventPublicationRow, route.id)
    assert row is not None
    assert (row.attempt_count, row.last_error) == (1, "CancelledError: connection closed")


class HangingBroker(ClosedBroker):
    def __init__(self) -> None:
        self.started = asyncio.Event()

    async def publish(self, *args: Any, **kwargs: Any) -> None:
        self.started.set()
        await asyncio.Event().wait()


async def test_stopping_the_loop_does_not_charge_the_broker_send_it_interrupts(
    engine: AsyncEngine,
) -> None:
    _configure(engine)
    broker = HangingBroker()
    assert _runtime.broker_registry is not None
    _runtime.broker_registry.register("hanging", broker)
    async with transaction(async_sessionmaker(engine)):
        route = await outbox.persist_broker_route(CardCharged(1), "hanging://orders")
    await broker.started.wait()
    [delivery] = postgres_outbox._store_stack[-1]._inflight
    delivery.cancel()
    with pytest.raises(asyncio.CancelledError):
        await delivery

    async with async_sessionmaker(engine)() as session:
        row = await session.get(EventPublicationRow, route.id)
    assert row is not None
    assert (row.attempt_count, row.last_error, row.claim_token) == (0, None, None)
