"""Delivery right after a commit: from a thread, of many events at once, and
from a session on another database than the one the outbox reads.

The tests run on SQLite and, as integration tests, on Postgres.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections import Counter
from collections.abc import AsyncIterator, Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import anyio.to_thread
import pytest
from sqlalchemy import create_engine, func, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import Session, sessionmaker

from modulith import EventPublication, _outbox_cli, event, publish, publish_sync
from modulith.adapters import postgres_outbox
from modulith.adapters.postgres_outbox import Base, EventPublicationRow, PostgresPublicationStore
from modulith.builtin import outbox
from modulith.builtin.outbox import bind_session, transaction, unbind_session
from modulith.runtime import _runtime
from modulith.serializers import JsonEventSerializer


@event
@dataclass(frozen=True)
class ItemImported:
    item_id: int


delivered: Counter[int] = Counter()
delivered_on: set[asyncio.AbstractEventLoop] = set()


async def index_item(event: ItemImported) -> None:
    await asyncio.sleep(0)
    delivered[event.item_id] += 1
    delivered_on.add(asyncio.get_running_loop())


@pytest.fixture(autouse=True)
def _reset() -> Iterator[None]:
    delivered.clear()
    delivered_on.clear()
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
    """An outbox whose retry loop sweeps when it starts, and not again during a test."""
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


@pytest.fixture
def import_items(database_url: str) -> Iterator[Callable[[], None]]:
    """Saves and publishes three items through a sync session."""
    sync_url = make_url(database_url)
    driver = "sqlite" if sync_url.get_backend_name() == "sqlite" else "postgresql+psycopg"
    sync_engine = create_engine(sync_url.set(drivername=driver))

    def import_items() -> None:
        for item_id in range(3):
            with transaction(sessionmaker(sync_engine)):
                publish_sync(ItemImported(item_id))

    yield import_items
    sync_engine.dispose()


async def test_a_sync_session_delivers_after_its_commit_on_the_retry_loop(
    database_url: str,
    engines: Callable[..., AsyncEngine],
    import_items: Callable[[], None],
    caplog: pytest.LogCaptureFixture,
) -> None:
    engine = engines(database_url)
    store = _configure(engine)
    outbox.start()

    with caplog.at_level(logging.WARNING, logger="modulith"):
        await asyncio.to_thread(import_items)
        await _until(lambda: len(delivered) == 3)
        await store.wait_for_dispatch()
    assert await _completed(engine) == 3
    assert [r.getMessage() for r in caplog.records] == []


async def test_a_def_route_that_publishes_first_starts_the_retry_loop_on_the_servers_loop(
    database_url: str, engines: Callable[..., AsyncEngine], import_items: Callable[[], None]
) -> None:
    """A server without ``outbox.start()`` in its lifespan: an async engine
    works on one event loop only, and the async routes use the server's."""
    engine = engines(database_url)

    def first_request() -> None:
        _configure(engine)
        import_items()

    await anyio.to_thread.run_sync(first_request)  # how Starlette runs a def route
    await _until(lambda: len(delivered) == 3)
    async with transaction(async_sessionmaker(engine)):
        await publish(ItemImported(3))
    await _until(lambda: len(delivered) == 4)

    assert delivered_on == {asyncio.get_running_loop()}
    await postgres_outbox._store_stack[-1].wait_for_dispatch()
    assert await _completed(engine) == 4


def test_without_a_server_the_retry_loop_runs_on_the_loop_of_publish_sync(
    database_url: str, import_items: Callable[[], None]
) -> None:
    engine = create_async_engine(database_url)
    _configure(engine)
    import_items()
    deadline = time.monotonic() + 30
    while len(delivered) < 3 and time.monotonic() < deadline:
        time.sleep(0.01)
    assert delivered == Counter(range(3))

    async def stop() -> None:
        await outbox.shutdown()
        await postgres_outbox._store_stack[-1].dispose()
        await engine.dispose()

    asyncio.run_coroutine_threadsafe(stop(), delivered_on.pop()).result(30)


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


@pytest.mark.parametrize("retry_all", [False, True])
async def test_a_retry_command_ends_after_the_deliveries_its_listener_set_off(
    database_url: str, engines: Callable[..., AsyncEngine], retry_all: bool
) -> None:
    """They run on the command's event loop, which would cut them off when it ends."""
    engine = engines(database_url)
    store = _configure(engine, start_loop=False)

    async def import_the_next(event: ItemImported) -> None:
        if event.item_id == 1:
            async with transaction(async_sessionmaker(engine)):
                await publish(ItemImported(2))
        else:
            await asyncio.sleep(0.2)
        delivered[event.item_id] += 1

    assert _runtime.event_bus is not None
    _runtime.event_bus.register(ItemImported, import_the_next)
    dead = EventPublication(
        id=uuid4(),
        payload=b'{"item_id": 1}',
        event_type=f"{ItemImported.__module__}.{ItemImported.__qualname__}",
        listener=outbox._listener_id(import_the_next),
        published_at=datetime.now(UTC),
        attempt_count=10,
    )
    await store.save(dead)

    if retry_all:
        await _outbox_cli.retry_dead_letters(event=None, listener=None, echo=lambda line: None)
    else:
        await _outbox_cli.retry_one(dead.id)

    assert delivered == Counter({1: 1, 2: 2})  # the second one has two listeners
    assert await _completed(engine) == 3


def _errors(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [r.getMessage() for r in caplog.records if r.levelno == logging.ERROR]


def _routing_sessions(
    engine: AsyncEngine, *, fails_after_the_commit: bool = False
) -> async_sessionmaker[AsyncSession]:
    """Sessions with a ``get_bind()`` like the one SQLAlchemy's documentation shows
    for routing by mapper."""

    class RoutingSession(Session):
        def get_bind(self, mapper: Any = None, **kwargs: Any) -> Any:
            if mapper and issubclass(mapper.class_, EventPublicationRow):
                if fails_after_the_commit and not self._flushing:
                    raise LookupError("no tenant")
                return engine.sync_engine
            return super().get_bind(mapper, **kwargs)

    return async_sessionmaker(sync_session_class=RoutingSession)


@pytest.mark.parametrize("sessions_for", [async_sessionmaker, _routing_sessions])
@pytest.mark.parametrize("completion_mode", ["update", "delete"])
async def test_a_session_on_another_database_is_reported_once_with_both_names(
    tmp_path: Path,
    engines: Callable[..., AsyncEngine],
    caplog: pytest.LogCaptureFixture,
    completion_mode: str,
    sessions_for: Callable[[AsyncEngine], async_sessionmaker[AsyncSession]],
) -> None:
    business, events = (
        f"sqlite+aiosqlite:///{tmp_path / name}" for name in ("app.db", "events.db")
    )
    await _migrate(business)
    await _migrate(events)
    store = _configure(engines(events), completion_mode=completion_mode, start_loop=False)
    for item_id in range(3):
        async with transaction(sessions_for(engines(business))):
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
    store = _configure(engines(postgres_url), start_loop=False)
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
    store = _configure(engines(postgres_url), start_loop=False)
    respelled = engines(url.set(host=other).render_as_string(hide_password=False))
    async with transaction(async_sessionmaker(respelled)):
        await publish(ItemImported(1))
    await store.wait_for_dispatch()
    async with respelled.begin() as conn:  # a row deleted later is no other database
        await conn.execute(text("DELETE FROM event_publications"))
    assert _errors(caplog) == []
    assert delivered == Counter([1])


@pytest.mark.parametrize("fails_after_the_commit", [False, True])
async def test_a_session_that_routes_by_mapper_commits_and_delivers(
    database_url: str, engines: Callable[..., AsyncEngine], fails_after_the_commit: bool
) -> None:
    """The routing is the application's code, so whatever it does with a question
    asked after the commit, the caller of ``commit()`` must not see an error."""
    engine = engines(database_url)
    store = _configure(engine, start_loop=False)
    sessions = _routing_sessions(engine, fails_after_the_commit=fails_after_the_commit)
    async with transaction(sessions):
        await publish(ItemImported(1))
    await store.wait_for_dispatch()

    assert delivered == Counter([1])
    assert await _completed(engine) == 1


async def test_a_delivery_that_cannot_start_does_not_fail_the_commit(
    database_url: str, engines: Callable[..., AsyncEngine], caplog: pytest.LogCaptureFixture
) -> None:
    engine = engines(database_url)
    _configure(engine, start_loop=False)
    loop = asyncio.get_running_loop()

    def refuse(loop: asyncio.AbstractEventLoop, coroutine: Any, **kwargs: Any) -> Any:
        coroutine.close()
        raise RuntimeError("no tasks now")

    async with async_sessionmaker(engine)() as session, session.begin():
        token = bind_session(session)
        await publish(ItemImported(1))
        await session.flush()
        loop.set_task_factory(refuse)
        try:
            await session.commit()
        finally:
            loop.set_task_factory(None)
            unbind_session(token)

    [message] = _errors(caplog)
    assert "could not start the delivery of 1 publication(s)" in message
    assert not delivered
    await outbox._sweep(timedelta(0))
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


def _hang(monkeypatch: pytest.MonkeyPatch) -> asyncio.Event:
    """Make the listener wait for something that never comes; returns the event
    that says it started."""
    started = asyncio.Event()

    async def hang(event: ItemImported) -> None:
        started.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(outbox, "_resolve_listener", lambda publication, event: hang)
    monkeypatch.setattr(outbox, "_shutdown_grace_seconds", 0.5)
    return started


async def _held_rows(engine: AsyncEngine) -> list[tuple[int, str | None]]:
    async with engine.connect() as conn:
        columns = select(EventPublicationRow.attempt_count, EventPublicationRow.claim_token)
        return [(attempts, token) for attempts, token in await conn.execute(columns)]


@pytest.mark.parametrize("owner", ["modulith", "application"])
async def test_shutdown_cancels_a_delivery_that_hangs_and_leaves_its_row_uncharged(
    database_url: str,
    engines: Callable[..., AsyncEngine],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    owner: str,
) -> None:
    engine = engines(database_url)
    if owner == "application":
        _configure(engine, start_loop=False)
    else:
        _runtime.configure(
            package="aftercommit", auto_discover=False, outbox="postgres", outbox_url=database_url
        )
        _runtime.ensure_bootstrapped()
        assert _runtime.event_bus is not None
        _runtime.event_bus.register(ItemImported, index_item)
        _runtime.bind_configured_outbox()
        await asyncio.sleep(0)
        # The row is the commit's to deliver. The set can also hold a sweep that
        # another test left on a stopped loop, so only this one is asked about.
        await _until(lambda: outbox._retry_task not in outbox._sweeping)
    started = _hang(monkeypatch)
    async with transaction(async_sessionmaker(engine)):
        await publish(ItemImported(1))
    await started.wait()

    async with asyncio.timeout(20):
        await _runtime.shutdown()
    [(attempts, token)] = await _held_rows(engine)
    assert (attempts, token) == (0, None)
    [message] = [r.getMessage() for r in caplog.records if "did not finish" in r.getMessage()]
    assert "delivered again" in message


async def test_disposing_a_store_waits_for_a_slow_delivery_and_not_for_a_hung_one(
    database_url: str, engines: Callable[..., AsyncEngine], monkeypatch: pytest.MonkeyPatch
) -> None:
    engine = engines(database_url)
    store = _configure(engine, start_loop=False)
    async with transaction(async_sessionmaker(engine)):
        await publish(ItemImported(1))
    await store.dispose()
    assert delivered == Counter([1])

    outbox._reset_for_testing()
    _runtime._reset_for_testing()
    store = _configure(engine, start_loop=False)
    started = _hang(monkeypatch)
    async with transaction(async_sessionmaker(engine)):
        await publish(ItemImported(2))
    await started.wait()
    async with asyncio.timeout(20):
        await store.dispose(timeout=0.2)
    assert (0, None) in await _held_rows(engine)
