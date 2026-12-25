"""Whose row is it, and what if nobody's: events saved for a listener that a
deploy renamed, moved to another module or removed before they were delivered.

The tests run on SQLite and, as integration tests, on Postgres.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy import insert, select
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from sqlalchemy.pool import NullPool

from modulith import ConfigurationError, event
from modulith.adapters import postgres_outbox
from modulith.adapters.postgres_outbox import Base, EventPublicationRow, PostgresPublicationStore
from modulith.builtin import outbox
from modulith.runtime import _runtime
from modulith.serializers import JsonEventSerializer


@event
@dataclass(frozen=True)
class OrderPlaced:
    order_id: str


charged: list[str] = []


async def charge_card(event: OrderPlaced) -> None:
    charged.append(event.order_id)


CHARGE_CARD = f"{__name__}.charge_card"
OLD_ID = "shop.payments.charge"


@pytest.fixture(autouse=True)
def _reset() -> Iterator[None]:
    charged.clear()
    for reset in (_runtime, outbox, postgres_outbox):
        reset._reset_for_testing()
    yield
    for reset in (_runtime, outbox, postgres_outbox):
        reset._reset_for_testing()


@pytest.fixture(params=["sqlite", pytest.param("postgres", marks=pytest.mark.integration)])
async def database(request: pytest.FixtureRequest, tmp_path: Path) -> AsyncIterator[AsyncEngine]:
    if request.param == "sqlite":
        url = f"sqlite+aiosqlite:///{tmp_path / 'renamed.db'}"
    else:
        url = str(request.getfixturevalue("postgres_url"))
    engine = create_async_engine(url, poolclass=NullPool)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
        await conn.run_sync(Base.metadata.create_all)
    yield engine
    await outbox.shutdown()
    await engine.dispose()


def _configure(engine: AsyncEngine, **settings: Any) -> None:
    settings = {
        "retry_interval_seconds": 0.02,
        "retry_stale_seconds": 0.02,
        "max_retry_backoff_seconds": 0.05,
        "start_loop": False,
        **settings,
    }
    outbox.configure(
        PostgresPublicationStore(engine),
        JsonEventSerializer(allowed_event_types=[OrderPlaced]),
        **settings,
    )


def _bootstrap(hosted_module: str | None = None) -> None:
    """Register ``charge_card``, in the worker of ``hosted_module`` if given."""
    _runtime.configure(package="shop", auto_discover=False)
    _runtime.ensure_bootstrapped()
    assert _runtime.event_bus is not None
    _runtime.event_bus.register(OrderPlaced, charge_card)
    if hosted_module is not None:
        _runtime.host_module(hosted_module)
        _runtime._listener_owners[charge_card] = hosted_module


async def _save(engine: AsyncEngine, order_id: str, listener: str, **columns: Any) -> None:
    """A row an earlier version of the application committed an hour ago."""
    row = {
        "id": uuid4(),
        "event_type": f"{__name__}.OrderPlaced",
        "payload": f'{{"order_id": "{order_id}"}}'.encode(),
        "listener": listener,
        "published_at": datetime.now(UTC) - timedelta(hours=1),
        **columns,
    }
    async with engine.begin() as conn:
        await conn.execute(insert(EventPublicationRow), [row])


async def _rows(engine: AsyncEngine) -> dict[str, tuple[bool, int, bool]]:
    """Per listener: delivered, attempts, dead-lettered."""
    row = EventPublicationRow
    columns = select(row.listener, row.completed_at, row.attempt_count, row.is_dead_lettered)
    async with engine.connect() as conn:
        return {
            listener: (completed_at is not None, attempts, dead)
            for listener, completed_at, attempts, dead in await conn.execute(columns)
        }


async def _until(condition: Any) -> None:
    async with asyncio.timeout(60):
        while not condition():
            await asyncio.sleep(0.02)


def _warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [r.getMessage() for r in caplog.records if r.levelno >= logging.WARNING]


@pytest.mark.parametrize("strategy", ["lease", "none"])
async def test_a_renamed_listener_receives_the_events_saved_under_its_old_name(
    database: AsyncEngine, strategy: str
) -> None:
    await _save(database, "o-1", OLD_ID)
    _bootstrap()
    _configure(database, claim_strategy=strategy, renamed_listeners={OLD_ID: CHARGE_CARD})

    await outbox._sweep(timedelta(0))

    assert charged == ["o-1"]
    assert await _rows(database) == {OLD_ID: (True, 0, False)}


async def test_a_dead_letter_names_the_setting_that_recovers_it(
    database: AsyncEngine, caplog: pytest.LogCaptureFixture
) -> None:
    await _save(database, "o-1", OLD_ID)
    _bootstrap()
    _configure(database, dead_letter_after_attempts=1)

    await outbox._sweep(timedelta(0))

    assert await _rows(database) == {OLD_ID: (False, 1, True)}
    [failure, dead_letter] = _warnings(caplog)
    for message in (failure, dead_letter):
        assert f"no registered listener '{OLD_ID}'" in message
        assert f'renamed_listeners = {{ "{OLD_ID}" = "{CHARGE_CARD}" }}' in message
        assert "[tool.modulith.outbox_options]" in message

    _configure(database, renamed_listeners={OLD_ID: CHARGE_CARD})
    assert await outbox.retry_all_dead_lettered() == 1

    assert charged == ["o-1"]
    assert await _rows(database) == {OLD_ID: (True, 0, False)}


async def test_a_new_name_that_nothing_registers_is_named_in_the_failure(
    database: AsyncEngine, caplog: pytest.LogCaptureFixture
) -> None:
    await _save(database, "o-1", OLD_ID)
    _bootstrap()
    _configure(database, renamed_listeners={OLD_ID: "shop.payments.charge_crad"})

    await outbox._sweep(timedelta(0))

    [failure] = _warnings(caplog)
    assert f"renamed_listeners sends '{OLD_ID}' to 'shop.payments.charge_crad'" in failure
    assert CHARGE_CARD in failure
    assert await _rows(database) == {OLD_ID: (False, 1, False)}


async def test_a_listener_registered_under_an_old_name_keeps_its_own_events(
    database: AsyncEngine,
) -> None:
    """A leftover entry must not redirect the events of a listener that exists."""
    await _save(database, "o-1", CHARGE_CARD)
    _bootstrap()
    _configure(database, renamed_listeners={CHARGE_CARD: "shop.payments.other"})

    await outbox._sweep(timedelta(0))

    assert charged == ["o-1"]


@pytest.mark.parametrize("strategy", ["lease", "none"])
async def test_a_worker_takes_the_events_of_a_listener_that_moved_into_its_module(
    database: AsyncEngine, strategy: str
) -> None:
    await _save(database, "o-1", OLD_ID)
    await _save(database, "o-2", "shop.inventory.reserve")
    _bootstrap(hosted_module="shop.billing")
    _configure(database, claim_strategy=strategy, renamed_listeners={OLD_ID: CHARGE_CARD})

    await outbox._sweep(timedelta(0))

    assert charged == ["o-1"]
    assert await _rows(database) == {
        OLD_ID: (True, 0, False),
        "shop.inventory.reserve": (False, 0, False),
    }


@pytest.mark.parametrize("renamed", [None, {OLD_ID: "shop.payments.charge_crad"}])
async def test_a_worker_reports_events_that_no_process_takes(
    database: AsyncEngine, caplog: pytest.LogCaptureFixture, renamed: dict[str, str] | None
) -> None:
    await _save(database, "o-1", OLD_ID)
    await _save(database, "o-2", OLD_ID)
    await _save(database, "o-3", "shop.inventory.reserve", attempt_count=2)
    _bootstrap(hosted_module="shop.billing")
    _configure(database, renamed_listeners=renamed)
    outbox._ensure_retry_loop()

    await _until(lambda: len(_warnings(caplog)) >= 2)
    await asyncio.sleep(1.5)

    warnings = _warnings(caplog)
    assert len(warnings) == 2, "each listener is reported once"
    [payments] = [w for w in warnings if OLD_ID in w]
    [inventory] = [w for w in warnings if "shop.inventory.reserve" in w]
    assert "2 saved event(s)" in payments
    assert "1 saved event(s)" in inventory
    for message in (payments, inventory):
        assert "renamed_listeners" in message
        assert "[tool.modulith.outbox_options]" in message
    assert ("'shop.payments.charge_crad'" in payments) == (renamed is not None)
    assert await _rows(database) == {
        OLD_ID: (False, 0, False),
        "shop.inventory.reserve": (False, 2, False),
    }


async def test_events_another_process_works_on_are_not_reported(
    database: AsyncEngine, caplog: pytest.LogCaptureFixture
) -> None:
    now = datetime.now(UTC)
    busy = "shop.inventory.reserve"
    await _save(database, "o-1", busy)
    await _save(database, "o-2", busy, claim_until=now + timedelta(minutes=5), claim_token="t")
    await _save(database, "o-3", "shop.payments.charge", published_at=now + timedelta(minutes=5))
    await _save(database, "o-4", "shop.shipping.book", completed_at=now)
    await _save(database, "o-5", "shop.shipping.label", is_dead_lettered=True)
    await _save(database, "o-6", "__modulith.broker_route__:redis://orders", claim_until=now)
    _bootstrap(hosted_module="shop.billing")
    _configure(database)

    assert _runtime._hosted_module == "shop.billing"
    outbox._ensure_retry_loop()
    await asyncio.sleep(2)

    assert [w for w in _warnings(caplog) if "saved event(s)" in w] == []


@pytest.mark.parametrize(
    "value",
    [
        "shop.payments.charge",
        {"shop": {"payments": {"charge": "shop.payments.charge_card"}}},
        {"shop.payments.charge": ""},
        {"": "shop.payments.charge_card"},
        {"shop.payments.charge": 1},
    ],
)
async def test_a_malformed_setting_is_refused_with_the_form_that_works(
    tmp_path: Path, value: Any
) -> None:
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'unused.db'}")
    with pytest.raises(ConfigurationError) as refused:
        _configure(engine, renamed_listeners=value)
    await engine.dispose()

    assert '"shop.old.listener" = "shop.new.listener"' in str(refused.value)
    assert "quotes" in str(refused.value)
