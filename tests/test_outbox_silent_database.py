"""The outbox against a database server that stops answering.

A connection that died without closing, as when a network path is lost or the
server's machine is gone, never fails: a call on it waits for good. Each test
puts a proxy between the store and a real server and strands its connections.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest
from sqlalchemy import select, text, update
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker, create_async_engine

from modulith import EventPublication, event, publish
from modulith.adapters import postgres_outbox
from modulith.adapters.postgres_outbox import Base, EventPublicationRow, PostgresPublicationStore
from modulith.builtin import outbox
from modulith.runtime import _runtime
from modulith.serializers import JsonEventSerializer
from tests.test_db_broker_integration import _Proxy

pytestmark = [pytest.mark.integration]

_LIMIT_S = 3.0  # a loaded machine answers a healthy call within it


@event
@dataclass(frozen=True)
class Parcel:
    number: int


received: list[int] = []
ENDLESS = 100


async def deliver(parcel: Parcel) -> None:
    """Gets a parcel numbered ``ENDLESS`` or higher and never finishes with it."""
    received.append(parcel.number)
    if parcel.number >= ENDLESS:
        await asyncio.Event().wait()


def _publication(number: int, **overrides: Any) -> EventPublication:
    values: dict[str, Any] = {
        "id": uuid4(),
        "payload": JsonEventSerializer().serialize(Parcel(number)),
        "event_type": f"{Parcel.__module__}.{Parcel.__qualname__}",
        "listener": outbox._listener_id(deliver),
        "published_at": datetime.now(UTC) - timedelta(minutes=1) + timedelta(seconds=number),
    }
    return EventPublication(**{**values, **overrides})


@pytest.fixture(autouse=True)
def _wiring(monkeypatch: pytest.MonkeyPatch) -> Any:
    def reset() -> None:
        received.clear()
        _runtime._reset_for_testing()
        outbox._reset_for_testing()
        postgres_outbox._reset_for_testing()

    reset()
    monkeypatch.setattr(postgres_outbox, "_ANSWER_TIMEOUT_S", _LIMIT_S)
    monkeypatch.setattr(postgres_outbox, "_CLOSE_TIMEOUT_S", 0.5)
    _runtime.configure(package="silentdb", auto_discover=False)
    _runtime.ensure_bootstrapped()
    assert _runtime.event_bus is not None
    _runtime.event_bus.register(Parcel, deliver)
    yield
    reset()


@pytest.fixture(params=["asyncpg", "psycopg", "aiomysql"])
async def direct(request: pytest.FixtureRequest) -> AsyncIterator[AsyncEngine]:
    """An engine that reaches the server without the proxy, over empty tables."""
    mysql = request.param == "aiomysql"
    url = make_url(request.getfixturevalue("mysql_url" if mysql else "postgres_url"))
    if not mysql:
        url = url.set(drivername=f"postgresql+{request.param}")
    engine = create_async_engine(url)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
        await conn.run_sync(Base.metadata.create_all)
    yield engine
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
    await engine.dispose()


@pytest.fixture
async def proxy(direct: AsyncEngine) -> AsyncIterator[_Proxy]:
    assert direct.url.host is not None and direct.url.port is not None
    async with _Proxy(direct.url.host, direct.url.port) as running:
        yield running


@pytest.fixture
async def store(direct: AsyncEngine, proxy: _Proxy) -> AsyncIterator[PostgresPublicationStore]:
    """A store whose every connection goes through the proxy."""
    engine = create_async_engine(proxy.url(direct.url))
    through_proxy = PostgresPublicationStore(engine=engine)
    yield through_proxy
    await outbox.shutdown()
    await through_proxy.dispose()
    await postgres_outbox._close_engine(engine)


async def _insert(direct: AsyncEngine, *publications: EventPublication) -> None:
    async with async_sessionmaker(direct).begin() as session:
        session.add_all(postgres_outbox._pub_to_row(pub, dead=False) for pub in publications)


async def _until_received(number: int) -> None:
    async with asyncio.timeout(60):
        while number not in received:
            await asyncio.sleep(0.05)


@pytest.mark.parametrize("strategy", ["lease", "advisory_lock"])
async def test_the_retry_loop_goes_on_after_its_connections_die(
    direct: AsyncEngine, proxy: _Proxy, store: PostgresPublicationStore, strategy: str
) -> None:
    if strategy == "advisory_lock" and not store.supports_advisory_lock:
        strategy = "none"
    await _insert(direct, _publication(1))
    outbox.configure(
        store,
        JsonEventSerializer(),
        retry_interval_seconds=0.1,
        retry_stale_seconds=0.1,
        max_retry_backoff_seconds=0.1,
        claim_strategy=strategy,
        claim_lease_seconds=1.0,
    )
    await _until_received(1)
    proxy.strand()
    await _insert(direct, _publication(2))
    await _until_received(2)


async def test_an_after_commit_delivery_ends_when_its_connection_dies(
    direct: AsyncEngine,
    proxy: _Proxy,
    store: PostgresPublicationStore,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Its event stays saved, and the next event is delivered at once."""
    outbox.configure(store, JsonEventSerializer(), start_loop=False)
    committed = async_sessionmaker(direct)

    async def commit(number: int) -> None:
        async with outbox.transaction(committed):
            await publish(Parcel(number))
        async with asyncio.timeout(60):
            await store.wait_for_dispatch()

    await commit(1)
    proxy.strand()
    await commit(2)
    await commit(3)
    assert received == [1, 3]
    assert "did not answer within 3s" in caplog.text
    undelivered = select(EventPublicationRow.payload).where(
        EventPublicationRow.completed_at.is_(None)
    )
    async with direct.connect() as conn:
        rows = (await conn.execute(undelivered)).scalars().all()
    assert rows == [JsonEventSerializer().serialize(Parcel(2))]


async def test_a_sweep_that_is_cut_off_gives_the_next_one_twice_the_time(
    store: PostgresPublicationStore,
) -> None:
    """A sweep over a large table may take longer than the limit and has to
    finish in the end. A quick one brings the limit back."""
    mysql = store._engine.dialect.name == "mysql"
    slow = text("SELECT SLEEP(3.2)" if mysql else "SELECT pg_sleep(3.2)")

    async def sweep(statement: Any) -> None:
        async with store._open_sweep_session() as session:
            await session.execute(statement)

    with pytest.raises(TimeoutError, match=r"did not answer within 3s"):
        await sweep(slow)
    await sweep(slow)
    await sweep(slow)
    await sweep(text("SELECT 1"))
    with pytest.raises(TimeoutError, match=r"did not answer within 3s"):
        await sweep(slow)


async def test_a_dead_connection_does_not_hold_up_the_shutdown(
    direct: AsyncEngine, proxy: _Proxy, caplog: pytest.LogCaptureFixture
) -> None:
    """asyncpg waits for the server's answer to close an idle connection."""
    engine = create_async_engine(proxy.url(direct.url))
    store = PostgresPublicationStore(engine=engine)
    publication = _publication(1)
    await store.save(publication)
    if store.supports_advisory_lock:
        handle = await store.try_lock_publication(publication.id)
        assert handle is not None
        await store.unlock_publication(handle, publication.id)
    outbox._owned_resources = (store, engine)
    proxy.strand()
    async with asyncio.timeout(10):
        await outbox.shutdown()
    dropped = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    if engine.dialect.driver == "asyncpg":  # the engine's pool and the lock pool
        assert len(dropped) == 2
        assert all("by dropping them: the database did not answer" in line for line in dropped)
        password = direct.url.password
        assert password is not None and f":{password}@" not in caplog.text
    else:
        assert dropped == []


@pytest.mark.parametrize("strategy", ["lease", "advisory_lock"])
async def test_a_silent_server_does_not_hold_up_the_shutdown_of_deliveries_in_flight(
    direct: AsyncEngine, proxy: _Proxy, monkeypatch: pytest.MonkeyPatch, strategy: str
) -> None:
    """One from the retry loop and two from a commit. Each is cancelled after the
    grace period and then releases its row, which is a new call to the server."""
    monkeypatch.setattr(postgres_outbox, "_ANSWER_TIMEOUT_S", 60.0)
    monkeypatch.setattr(outbox, "_shutdown_grace_seconds", 0.5)
    engine = create_async_engine(proxy.url(direct.url))
    store = PostgresPublicationStore(engine=engine)
    if strategy == "advisory_lock" and not store.supports_advisory_lock:
        strategy = "none"
    an_hour_ago = datetime.now(UTC) - timedelta(hours=1)
    await _insert(direct, _publication(ENDLESS, published_at=an_hour_ago))
    outbox.configure(store, JsonEventSerializer(), claim_strategy=strategy)
    outbox._owned_resources = (store, engine)
    await _until_received(ENDLESS)
    async with outbox.transaction(async_sessionmaker(direct)):
        await publish(Parcel(ENDLESS + 1))
        await publish(Parcel(ENDLESS + 2))
    await _until_received(ENDLESS + 1)
    await _until_received(ENDLESS + 2)
    proxy.hold()
    try:
        async with asyncio.timeout(15):
            await outbox.shutdown()
    finally:
        proxy.release()
    async with direct.connect() as conn:
        saved = (await conn.execute(select(EventPublicationRow.completed_at))).scalars().all()
    assert saved == [None] * 3


async def test_a_cancelled_call_does_not_wait_for_the_rest_of_the_limit(
    proxy: _Proxy, store: PostgresPublicationStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A shutdown cancels the retry loop, and SQLAlchemy closes the session of the
    call in flight before it lets the cancel through."""
    monkeypatch.setattr(postgres_outbox, "_ANSWER_TIMEOUT_S", 60.0)
    closing = asyncio.Event()

    async def call() -> None:
        async with store._open_session() as session:
            await session.execute(text("SELECT 1"))
            proxy.strand()
            closing.set()

    task = asyncio.create_task(call())
    await closing.wait()
    await asyncio.sleep(0.1)
    task.cancel()
    async with asyncio.timeout(10):
        with pytest.raises(asyncio.CancelledError):
            await task


async def test_a_claim_passes_over_the_rows_a_dead_claim_still_locks(
    direct: AsyncEngine, store: PostgresPublicationStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The server keeps a session that died inside its claim, and the locks of
    a whole batch with it, until its own timeout ends it hours later."""
    monkeypatch.setattr(postgres_outbox, "_ANSWER_TIMEOUT_S", 60.0)
    publications = [_publication(number) for number in range(1, 6)]
    await _insert(direct, *publications)
    ids = [pub.id for pub in publications]

    async def claim() -> list[UUID]:
        async with asyncio.timeout(40):  # MySQL itself gives up on a lock after 50 s
            claimed = await store.claim_batch(
                owner="sweeper", batch_size=2, lease_seconds=60, older_than=timedelta(0)
            )
        return [pub.id for pub in claimed]

    async with direct.connect() as dead:
        await dead.execute(
            update(EventPublicationRow)
            .where(EventPublicationRow.id.in_(ids[:2]))
            .values(claim_owner="dead")
        )
        assert await claim() == ids[2:4]
        assert await claim() == ids[4:]
        assert await claim() == []
        await dead.rollback()
    assert await claim() == ids[:2]
    async with direct.connect() as conn:
        tokens = (await conn.execute(select(EventPublicationRow.claim_token))).scalars().all()
    assert None not in tokens
