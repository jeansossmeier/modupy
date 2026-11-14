"""Regression tests for outbox sweep and dispatch failures that stalled delivery.

Each test's docstring states the contract it pins. They run the real outbox
against ``PostgresPublicationStore`` on a file-backed aiosqlite database (see
tests/test_postgres_outbox_adapter.py's ``engine`` fixture for why NullPool).
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from modulith import EventPublication, event
from modulith.adapters import postgres_outbox
from modulith.adapters.postgres_outbox import Base, PostgresPublicationStore
from modulith.builtin import outbox
from modulith.runtime import _runtime
from modulith.serializers import JsonEventSerializer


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
