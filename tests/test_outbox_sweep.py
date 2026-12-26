"""How the retry loop works through a backlog, and what it says when it cannot.

The tests run on SQLite and, as integration tests, on Postgres and MySQL.
"""

from __future__ import annotations

import asyncio
import logging
from collections import Counter
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy import func, insert, select
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from sqlalchemy.pool import NullPool

from modulith import event
from modulith.adapters import postgres_outbox
from modulith.adapters.postgres_outbox import Base, EventPublicationRow, PostgresPublicationStore
from modulith.builtin import outbox
from modulith.runtime import _runtime
from modulith.serializers import JsonEventSerializer


@event
@dataclass(frozen=True)
class MailQueued:
    mail_id: int


sent: Counter[int] = Counter()
broken: list[bool] = []


async def send_mail(event: MailQueued) -> None:
    sent[event.mail_id] += 1
    if broken:
        raise ConnectionError("mail server down")


@pytest.fixture(autouse=True)
def _reset() -> Iterator[None]:
    sent.clear()
    broken.clear()
    for reset in (_runtime, outbox, postgres_outbox):
        reset._reset_for_testing()
    yield
    for reset in (_runtime, outbox, postgres_outbox):
        reset._reset_for_testing()


@pytest.fixture(
    params=[
        "sqlite",
        pytest.param("postgres", marks=pytest.mark.integration),
        pytest.param("mysql", marks=pytest.mark.integration),
    ]
)
async def empty_database(
    request: pytest.FixtureRequest, tmp_path: Path
) -> AsyncIterator[AsyncEngine]:
    """A database without the outbox tables."""
    if request.param == "sqlite":
        url = f"sqlite+aiosqlite:///{tmp_path / 'sweep.db'}"
    else:
        url = str(request.getfixturevalue(f"{request.param}_url"))
    engine = create_async_engine(url, poolclass=NullPool)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
    yield engine
    await outbox.shutdown()
    await engine.dispose()


async def _create_tables(engine: AsyncEngine) -> None:
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)


def _configure(engine: AsyncEngine, **settings: Any) -> None:
    outbox.configure(
        PostgresPublicationStore(engine),
        JsonEventSerializer(allowed_event_types=[MailQueued]),
        start_loop=False,
        **settings,
    )


def _bootstrap() -> None:
    _runtime.configure(package="sweeptest", auto_discover=False)
    _runtime.ensure_bootstrapped()
    assert _runtime.event_bus is not None
    _runtime.event_bus.register(MailQueued, send_mail)


async def _leave_behind(
    engine: AsyncEngine,
    count: int,
    attempts: int = 0,
    listener: str = "send_mail",
    last_attempt: timedelta | None = None,
) -> None:
    """Rows a crashed process committed a moment ago and never delivered, or,
    with ``last_attempt``, an hour ago and last tried that long ago."""
    now = datetime.now(UTC)
    rows = [
        {
            "id": uuid4(),
            "event_type": f"{__name__}.MailQueued",
            "payload": f'{{"mail_id": {mail_id}}}'.encode(),
            "listener": f"{__name__}.{listener}",
            "published_at": now - timedelta(hours=1 if last_attempt else 0),
            "attempt_count": attempts,
            "last_attempt_at": now - last_attempt if last_attempt else None,
            "is_dead_lettered": False,
            "dispatch_started": False,
        }
        for mail_id in range(count)
    ]
    async with engine.begin() as conn:
        await conn.execute(insert(EventPublicationRow), rows)


async def _count(engine: AsyncEngine, *conditions: Any) -> int:
    async with engine.connect() as conn:
        rows = select(func.count()).select_from(EventPublicationRow).where(*conditions)
        return (await conn.execute(rows)).scalar_one()


async def _idle() -> None:
    """Return once the retry loop waits for its interval."""
    task = outbox._retry_task
    assert task is not None
    async with asyncio.timeout(240):
        quiet = 0
        while quiet < 20:
            await asyncio.sleep(0.01)
            quiet = 0 if task in outbox._sweeping else quiet + 1
    assert not task.done()


@pytest.mark.parametrize(
    ("empty_database", "strategy"),
    [
        ("sqlite", "lease"),
        ("sqlite", "none"),
        pytest.param("postgres", "lease", marks=pytest.mark.integration),
        pytest.param("postgres", "advisory_lock", marks=pytest.mark.integration),
        pytest.param("postgres", "none", marks=pytest.mark.integration),
        pytest.param("mysql", "lease", marks=pytest.mark.integration),
        pytest.param("mysql", "none", marks=pytest.mark.integration),
    ],
    indirect=["empty_database"],
)
async def test_a_backlog_larger_than_one_batch_is_delivered_without_waiting(
    empty_database: AsyncEngine, strategy: str
) -> None:
    await _create_tables(empty_database)
    await _leave_behind(empty_database, 120)
    _configure(
        empty_database, claim_strategy=strategy, claim_batch_size=50, retry_interval_seconds=3600
    )
    _bootstrap()
    outbox.start()
    await _idle()
    assert sent == Counter(range(120))
    assert await _count(empty_database, EventPublicationRow.completed_at.is_(None)) == 0


async def test_a_backlog_that_keeps_failing_is_tried_once_and_then_waits(
    empty_database: AsyncEngine,
) -> None:
    await _create_tables(empty_database)
    await _leave_behind(empty_database, 25)
    broken.append(True)
    _configure(empty_database, claim_batch_size=10, retry_interval_seconds=3600)
    _bootstrap()
    outbox.start()
    await _idle()
    assert await _count(empty_database, EventPublicationRow.attempt_count == 0) == 0
    runs = sent.total()
    await asyncio.sleep(0.5)
    assert sent.total() == runs


async def test_rows_over_a_lowered_limit_are_dead_lettered_in_one_go(
    empty_database: AsyncEngine,
) -> None:
    await _create_tables(empty_database)
    await _leave_behind(empty_database, 25, attempts=5)
    _configure(
        empty_database,
        claim_batch_size=10,
        dead_letter_after_attempts=3,
        retry_interval_seconds=3600,
    )
    _bootstrap()
    outbox.start()
    await _idle()
    assert await _count(empty_database, EventPublicationRow.is_dead_lettered.is_(True)) == 25
    assert not sent


async def send_invoice(event: MailQueued) -> None: ...


@pytest.mark.parametrize(
    ("empty_database", "strategy"),
    [
        ("sqlite", "none"),
        pytest.param("postgres", "advisory_lock", marks=pytest.mark.integration),
        pytest.param("mysql", "none", marks=pytest.mark.integration),
    ],
    indirect=["empty_database"],
)
async def test_a_worker_gets_its_rows_past_the_backlog_of_a_stopped_sibling(
    empty_database: AsyncEngine, strategy: str
) -> None:
    await _create_tables(empty_database)
    await _leave_behind(empty_database, 120, listener="send_invoice")
    await _leave_behind(empty_database, 3)
    _configure(empty_database, claim_strategy=strategy, retry_interval_seconds=3600)
    _bootstrap()
    assert _runtime.event_bus is not None
    _runtime.event_bus.register(MailQueued, send_invoice)
    _runtime._listener_owners[send_invoice] = "sweeptest.billing"
    _runtime.host_module("sweeptest.mail")
    outbox.start()
    await _idle()
    assert sent == Counter(range(3))
    billing = EventPublicationRow.listener.endswith("send_invoice")
    assert await _count(empty_database, billing, EventPublicationRow.attempt_count == 0) == 120


@pytest.mark.parametrize(
    ("empty_database", "strategy"),
    [
        ("sqlite", "lease"),
        ("sqlite", "none"),
        pytest.param("postgres", "lease", marks=pytest.mark.integration),
        pytest.param("postgres", "advisory_lock", marks=pytest.mark.integration),
        pytest.param("postgres", "none", marks=pytest.mark.integration),
        pytest.param("mysql", "lease", marks=pytest.mark.integration),
        pytest.param("mysql", "none", marks=pytest.mark.integration),
    ],
    indirect=["empty_database"],
)
async def test_due_rows_are_delivered_past_a_backlog_that_waits_for_its_backoff(
    empty_database: AsyncEngine, strategy: str
) -> None:
    await _create_tables(empty_database)
    waiting = EventPublicationRow.attempt_count >= 9
    # 256 s after the ninth attempt, and the capped wait of a tenth.
    await _leave_behind(empty_database, 60, attempts=9, last_attempt=timedelta(seconds=200))
    await _leave_behind(empty_database, 60, attempts=10, last_attempt=timedelta(seconds=250))
    await _leave_behind(empty_database, 2)
    await _leave_behind(empty_database, 3, attempts=2, last_attempt=timedelta(seconds=5))
    _configure(
        empty_database,
        claim_strategy=strategy,
        dead_letter_after_attempts=20,
        max_retry_backoff_seconds=260,
        retry_interval_seconds=3600,
    )
    _bootstrap()
    outbox.start()
    await _idle()
    assert sent == Counter([0, 1, 0, 1, 2])
    assert await _count(empty_database, waiting, EventPublicationRow.completed_at.is_(None)) == 120


async def test_a_backoff_limit_longer_than_any_date_does_not_stop_the_sweep(
    empty_database: AsyncEngine,
) -> None:
    await _create_tables(empty_database)
    await _leave_behind(empty_database, 1, attempts=2000, last_attempt=timedelta(minutes=59))
    await _leave_behind(empty_database, 2, attempts=3, last_attempt=timedelta(minutes=59))
    _configure(
        empty_database,
        dead_letter_after_attempts=3000,
        max_retry_backoff_seconds=float("inf"),
        retry_interval_seconds=3600,
    )
    _bootstrap()
    outbox.start()
    await _idle()
    assert sent == Counter([0, 1])


def _messages(caplog: pytest.LogCaptureFixture, level: int) -> list[str]:
    return [r.getMessage() for r in caplog.records if r.levelno == level]


async def test_missing_tables_are_reported_once_with_the_command_that_creates_them(
    empty_database: AsyncEngine, caplog: pytest.LogCaptureFixture
) -> None:
    _configure(empty_database, retry_interval_seconds=0.01)
    _bootstrap()
    outbox.start()
    async with asyncio.timeout(60):
        while not _messages(caplog, logging.ERROR):
            await asyncio.sleep(0.01)
    await asyncio.sleep(1)
    [message] = _messages(caplog, logging.ERROR)
    assert "modulith migrate" in message
    assert "Traceback" not in caplog.text

    await _create_tables(empty_database)
    await _leave_behind(empty_database, 1)
    outbox._retry_stale_seconds = 0.01
    async with asyncio.timeout(60):
        while not sent:
            await asyncio.sleep(0.01)


async def test_a_loop_without_a_bootstrapped_runtime_says_what_to_call(
    empty_database: AsyncEngine, caplog: pytest.LogCaptureFixture
) -> None:
    await _create_tables(empty_database)
    await _leave_behind(empty_database, 2)
    _configure(empty_database, retry_interval_seconds=0.01, retry_stale_seconds=0.01)
    outbox.start()
    async with asyncio.timeout(60):
        while not _messages(caplog, logging.WARNING):
            await asyncio.sleep(0.01)
    await asyncio.sleep(0.5)
    [message] = _messages(caplog, logging.WARNING)
    assert "modulith.bootstrap()" in message and "2" in message
    _bootstrap()
    async with asyncio.timeout(60):
        while sent.total() < 2:
            await asyncio.sleep(0.01)
    assert await _count(empty_database, EventPublicationRow.attempt_count > 0) == 0
