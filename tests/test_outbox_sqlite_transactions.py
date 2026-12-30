"""The application owns SQLite's transaction through the outer commit or rollback."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

import pytest
from sqlalchemy import event as sa_event
from sqlalchemy import text
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_scoped_session,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.pool import StaticPool

from modulith import event
from modulith.adapters import postgres_outbox
from modulith.adapters.postgres_outbox import Base, PostgresPublicationStore
from modulith.builtin import outbox
from modulith.runtime import _runtime
from modulith.serializers import JsonEventSerializer


@event
@dataclass(frozen=True)
class OrderSaved:
    number: int


Database = tuple[AsyncEngine, PostgresPublicationStore, list[int]]


@pytest.fixture
async def database() -> AsyncIterator[Database]:
    _runtime._reset_for_testing()
    postgres_outbox._reset_for_testing()
    engine = create_async_engine("sqlite+aiosqlite://", poolclass=StaticPool)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
        await conn.exec_driver_sql("CREATE TABLE orders (number INTEGER)")
    store = PostgresPublicationStore(engine)
    delivered: list[int] = []

    async def deliver(order: OrderSaved) -> None:
        delivered.append(order.number)

    _runtime.configure(package="sqlitetest", auto_discover=False)
    _runtime.ensure_bootstrapped()
    assert _runtime.event_bus is not None
    _runtime.event_bus.register(OrderSaved, deliver)
    outbox.configure(store, JsonEventSerializer(allowed_event_types=[OrderSaved]), start_loop=False)
    try:
        yield engine, store, delivered
    finally:
        await outbox.shutdown()
        await store.dispose(timeout=0)
        await engine.dispose()
        _runtime._reset_for_testing()
        postgres_outbox._reset_for_testing()


async def _write_in_savepoint(session: AsyncSession | async_scoped_session[AsyncSession]) -> None:
    async with session.begin_nested():
        await session.execute(text("INSERT INTO orders VALUES (1)"))
        await outbox.persist(OrderSaved(1))


async def _assert_rolled_back(database: Database) -> None:
    engine, store, delivered = database
    await store.wait_for_dispatch()
    await outbox._sweep(timedelta(0))
    async with engine.connect() as conn:
        assert await conn.scalar(text("SELECT count(*) FROM orders")) == 0
        assert await conn.scalar(text("SELECT count(*) FROM event_publications")) == 0
    assert delivered == []


async def test_scoped_session_first_savepoint_stays_inside_outer_transaction(
    database: Database,
) -> None:
    engine, _, _ = database
    scoped = async_scoped_session(async_sessionmaker(engine), scopefunc=asyncio.current_task)
    try:
        with pytest.raises(ValueError, match="abort"):
            async with outbox.transaction(scoped):
                await _write_in_savepoint(scoped)
                raise ValueError("abort")
    finally:
        await scoped.remove()
    await _assert_rolled_back(database)


@pytest.mark.parametrize("bind_after_checkout", [False, True])
async def test_sweep_cannot_commit_a_released_savepoint_on_static_pool(
    database: Database, bind_after_checkout: bool
) -> None:
    engine, _, _ = database
    started = asyncio.Event()
    checked_out = asyncio.Event()

    async def sweep() -> None:
        started.set()
        await outbox._sweep(timedelta(0))

    async with async_sessionmaker(engine)() as session:
        if bind_after_checkout:
            await session.execute(text("SELECT 1"))
        token = outbox.bind_session(session)
        try:
            await _write_in_savepoint(session)
        finally:
            outbox.unbind_session(token)

        @sa_event.listens_for(engine.sync_engine, "checkout")
        def checkout(*args: Any) -> None:
            checked_out.set()

        pending = asyncio.create_task(sweep())
        await started.wait()
        premature_checkout = checked_out.is_set()
        await session.rollback()
    async with asyncio.timeout(30):
        await pending
    assert not premature_checkout
    assert checked_out.is_set()
    await _assert_rolled_back(database)


async def test_same_task_store_call_cannot_wait_for_its_own_transaction(database: Database) -> None:
    engine, store, delivered = database
    async with outbox.transaction(async_sessionmaker(engine)) as session:
        await session.execute(text("INSERT INTO orders VALUES (1)"))
        async with asyncio.timeout(5):
            with pytest.raises(RuntimeError, match="SQLite"):
                await store.find_incomplete(timedelta(0))
        [publication] = await outbox.persist(OrderSaved(1))
        with pytest.raises(RuntimeError, match="SQLite"):
            await store.claim_publication(publication.id, owner="peer", lease_seconds=60)
    async with asyncio.timeout(30):
        await store.wait_for_dispatch()
    assert delivered == [1]
    async with engine.connect() as conn:
        assert await conn.scalar(text("SELECT count(*) FROM orders")) == 1
