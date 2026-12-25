"""Delivery right after a commit: from a thread, of many events at once, and
from a session on another database than the one the outbox reads.

The tests run on SQLite and, as integration tests, on Postgres.
"""

from __future__ import annotations

import asyncio
import logging
from collections import Counter
from collections.abc import AsyncIterator, Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import create_engine, func, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker, create_async_engine
from sqlalchemy.orm import sessionmaker

from modulith import event, publish, publish_sync
from modulith.adapters import postgres_outbox
from modulith.adapters.postgres_outbox import Base, EventPublicationRow, PostgresPublicationStore
from modulith.builtin import outbox
from modulith.builtin.outbox import transaction
from modulith.runtime import _runtime
from modulith.serializers import JsonEventSerializer


@event
@dataclass(frozen=True)
class ItemImported:
    item_id: int


delivered: Counter[int] = Counter()


async def index_item(event: ItemImported) -> None:
    await asyncio.sleep(0)
    delivered[event.item_id] += 1


@pytest.fixture(autouse=True)
def _reset() -> Iterator[None]:
    delivered.clear()
    for reset in (_runtime, outbox, postgres_outbox):
        reset._reset_for_testing()
    yield
    for reset in (_runtime, outbox, postgres_outbox):
        reset._reset_for_testing()


@pytest.fixture(params=["sqlite", pytest.param("postgres", marks=pytest.mark.integration)])
async def database_url(request: pytest.FixtureRequest, tmp_path: Path) -> str:
    if request.param == "postgres":
        url = str(request.getfixturevalue("postgres_url"))
    else:
        url = f"sqlite+aiosqlite:///{tmp_path / 'app.db'}"
    await _migrate(url)
    return url


async def _migrate(url: str) -> None:
    engine = create_async_engine(url)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
        await conn.run_sync(Base.metadata.create_all)
    await engine.dispose()


@pytest.fixture
async def engines() -> AsyncIterator[Callable[..., AsyncEngine]]:
    """``create_async_engine``, with every engine disposed at the end."""
    opened: list[AsyncEngine] = []

    def create(url: str, **options: Any) -> AsyncEngine:
        opened.append(create_async_engine(url, **options))
        return opened[-1]

    yield create
    await outbox.shutdown()
    for store in list(postgres_outbox._store_stack):
        await store.dispose()
    for engine in opened:
        await engine.dispose()


def _configure(engine: AsyncEngine, **settings: Any) -> PostgresPublicationStore:
    """An outbox whose sweeps cannot deliver anything while a test runs."""
    store = PostgresPublicationStore(engine)
    outbox.configure(
        store,
        JsonEventSerializer(allowed_event_types=[ItemImported]),
        retry_interval_seconds=3600,
        retry_stale_seconds=3600,
        **settings,
    )
    _runtime.configure(package="aftercommit", auto_discover=False)
    _runtime.ensure_bootstrapped()
    assert _runtime.event_bus is not None
    _runtime.event_bus.register(ItemImported, index_item)
    return store


async def _until(condition: Callable[[], bool]) -> None:
    async with asyncio.timeout(30):
        while not condition():
            await asyncio.sleep(0.01)


async def _completed(engine: AsyncEngine) -> int:
    async with engine.connect() as conn:
        done = select(func.count()).where(EventPublicationRow.completed_at.is_not(None))
        return (await conn.execute(done)).scalar_one()


async def test_a_sync_session_delivers_after_its_commit_on_the_retry_loop(
    database_url: str,
    engines: Callable[..., AsyncEngine],
    caplog: pytest.LogCaptureFixture,
) -> None:
    engine = engines(database_url)
    store = _configure(engine)
    outbox.start()
    sync_url = make_url(database_url)
    driver = "sqlite" if sync_url.get_backend_name() == "sqlite" else "postgresql+psycopg"
    sync_engine = create_engine(sync_url.set(drivername=driver))

    def import_items() -> None:
        for item_id in range(3):
            with transaction(sessionmaker(sync_engine)):
                publish_sync(ItemImported(item_id))

    with caplog.at_level(logging.WARNING, logger="modulith"):
        await asyncio.to_thread(import_items)
        await _until(lambda: len(delivered) == 3)
        await store.wait_for_dispatch()
    assert await _completed(engine) == 3
    assert [r.getMessage() for r in caplog.records] == []
    sync_engine.dispose()


@pytest.mark.parametrize("strategy", ["lease", "advisory_lock", "none"])
async def test_a_commit_with_many_events_delivers_each_once_on_a_small_pool(
    database_url: str,
    engines: Callable[..., AsyncEngine],
    caplog: pytest.LogCaptureFixture,
    strategy: str,
) -> None:
    if strategy == "advisory_lock" and database_url.startswith("sqlite"):
        pytest.skip("advisory locks need PostgreSQL")
    engine = engines(database_url, pool_size=2, max_overflow=0, pool_timeout=1)
    store = _configure(engine, claim_strategy=strategy, start_loop=False)
    caplog.clear()
    with caplog.at_level(logging.WARNING, logger="modulith"):
        async with transaction(async_sessionmaker(engines(database_url))):
            for item_id in range(300):
                await publish(ItemImported(item_id))
        await store.wait_for_dispatch()
    assert [r.getMessage() for r in caplog.records] == []
    assert delivered == Counter(range(300))
    assert await _completed(engine) == 300


def _errors(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [r.getMessage() for r in caplog.records if r.levelno == logging.ERROR]


@pytest.mark.parametrize("completion_mode", ["update", "delete"])
async def test_a_session_on_another_database_is_reported_once_with_both_names(
    tmp_path: Path,
    engines: Callable[..., AsyncEngine],
    caplog: pytest.LogCaptureFixture,
    completion_mode: str,
) -> None:
    business, events = (
        f"sqlite+aiosqlite:///{tmp_path / name}" for name in ("app.db", "events.db")
    )
    await _migrate(business)
    await _migrate(events)
    store = _configure(engines(events), completion_mode=completion_mode)
    for item_id in range(3):
        async with transaction(async_sessionmaker(engines(business))):
            await publish(ItemImported(item_id))
    await store.wait_for_dispatch()

    [message] = _errors(caplog)
    assert str(tmp_path / "app.db") in message and str(tmp_path / "events.db") in message
    assert "outbox_url" in message
    assert not delivered


@pytest.mark.integration
async def test_a_session_on_another_schema_is_reported_without_the_password(
    postgres_url: str, engines: Callable[..., AsyncEngine], caplog: pytest.LogCaptureFixture
) -> None:
    await _migrate(postgres_url)
    payments = engines(postgres_url).execution_options(schema_translate_map={None: "payments"})
    async with payments.begin() as conn:
        await conn.execute(text("CREATE SCHEMA payments"))
        await conn.run_sync(Base.metadata.create_all)
    store = _configure(engines(postgres_url))
    async with transaction(async_sessionmaker(payments)):
        await publish(ItemImported(1))
    await store.wait_for_dispatch()

    [message] = _errors(caplog)
    assert "schema payments" in message
    url = make_url(postgres_url)
    assert str(url.database) in message
    assert f"{url.username}:" not in message


@pytest.mark.integration
async def test_two_spellings_of_one_database_are_not_reported(
    postgres_url: str, engines: Callable[..., AsyncEngine], caplog: pytest.LogCaptureFixture
) -> None:
    await _migrate(postgres_url)
    url = make_url(postgres_url)
    other = "localhost" if url.host == "127.0.0.1" else "127.0.0.1"
    store = _configure(engines(postgres_url))
    respelled = engines(url.set(host=other).render_as_string(hide_password=False))
    async with transaction(async_sessionmaker(respelled)):
        await publish(ItemImported(1))
    await store.wait_for_dispatch()
    async with respelled.begin() as conn:  # a row deleted later is no other database
        await conn.execute(text("DELETE FROM event_publications"))
    assert _errors(caplog) == []
    assert delivered == Counter([1])


async def test_a_commit_inside_an_open_outer_transaction_says_what_it_waits_for(
    tmp_path: Path, engines: Callable[..., AsyncEngine], caplog: pytest.LogCaptureFixture
) -> None:
    url = f"sqlite+aiosqlite:///{tmp_path / 'app.db'}"
    await _migrate(url)
    engine = engines(url)
    store = _configure(engine, start_loop=False)
    async with engine.connect() as conn, conn.begin() as outer:
        async with transaction(async_sessionmaker(bind=conn)):
            await publish(ItemImported(1))
        await store.wait_for_dispatch()
        await outer.commit()
    [message] = [r.getMessage() for r in caplog.records if "found no row" in r.getMessage()]
    assert "has not committed yet" in message
    assert _errors(caplog) == []
