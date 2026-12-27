"""``transaction()`` and what a wiring mistake around the session does.

An event the application meant to save is either saved, or its loss is
reported when it happens. The database tests run on SQLite and, as integration
tests, on Postgres.
"""

from __future__ import annotations

import asyncio
import gc
import logging
import threading
import weakref
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from fastapi import Depends, FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import Column, Integer, MetaData, String, Table, create_engine, func, select
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_scoped_session,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import Session, registry, scoped_session, sessionmaker
from sqlalchemy.pool import NullPool

from modulith import event, publish, publish_sync
from modulith.adapters import postgres_outbox
from modulith.adapters.postgres_outbox import Base, EventPublicationRow, PostgresPublicationStore
from modulith.builtin import outbox
from modulith.builtin.outbox import bind_session, transaction, unbind_session
from modulith.config import ConfigurationError
from modulith.runtime import _runtime
from modulith.serializers import JsonEventSerializer


@event
@dataclass(frozen=True)
class OrderPlaced:
    order_id: int


@event
@dataclass(frozen=True)
class OrderShipped:
    order_id: int


orders = Table(
    "orders", MetaData(), Column("id", Integer, primary_key=True), Column("status", String(20))
)


class Order:
    def __init__(self, order_id: int) -> None:
        self.id = order_id
        self.status = "open"


registry().map_imperatively(Order, orders)
delivered: list[int] = []


async def reserve_stock(event: OrderPlaced) -> None:
    delivered.append(event.order_id)


@pytest.fixture(autouse=True)
def _reset() -> Iterator[None]:
    delivered.clear()
    for reset in (_runtime, outbox, postgres_outbox):
        reset._reset_for_testing()
    yield
    for reset in (_runtime, outbox, postgres_outbox):
        reset._reset_for_testing()


@pytest.fixture(params=["sqlite", pytest.param("postgres", marks=pytest.mark.integration)])
def database_url(request: pytest.FixtureRequest, tmp_path: Path) -> str:
    if request.param == "postgres":
        return str(request.getfixturevalue("postgres_url"))
    return f"sqlite+aiosqlite:///{tmp_path / 'wiring.db'}"


@pytest.fixture
async def engine(database_url: str) -> AsyncIterator[AsyncEngine]:
    """The application's database, with the outbox tables and an ``orders`` table."""
    eng = create_async_engine(database_url, poolclass=NullPool)
    async with eng.begin() as conn:
        for metadata in (Base.metadata, orders.metadata):
            await conn.run_sync(metadata.drop_all)
            await conn.run_sync(metadata.create_all)
    yield eng
    await eng.dispose()


@pytest.fixture
def store(engine: AsyncEngine) -> PostgresPublicationStore:
    bound = PostgresPublicationStore(engine)
    outbox.configure(
        bound, JsonEventSerializer(allowed_event_types=[OrderPlaced]), start_loop=False
    )
    _bootstrap()
    return bound


def _bootstrap() -> None:
    _runtime.configure(package="wiringtest", auto_discover=False)
    _runtime.ensure_bootstrapped()
    assert _runtime.event_bus is not None
    _runtime.event_bus.register(OrderPlaced, reserve_stock)


async def _count(engine: AsyncEngine, table: Any) -> int:
    async with engine.connect() as conn:
        return int((await conn.execute(select(func.count()).select_from(table))).scalar_one())


def _outbox_messages(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        r.getMessage()
        for r in caplog.records
        if r.levelno >= logging.WARNING and r.name in ("modulith", "modulith.adapters.postgres")
    ]


# ---------------------------------------------------------------------------
# transaction()
# ---------------------------------------------------------------------------


async def test_transaction_commits_the_rows_and_the_event_together(
    engine: AsyncEngine, store: PostgresPublicationStore, caplog: pytest.LogCaptureFixture
) -> None:
    seen_inside: list[int] = []

    async with transaction(async_sessionmaker(engine)) as session:
        await session.execute(orders.insert().values(id=1))
        await publish(OrderPlaced(1))
        seen_inside.extend(delivered)
    await store.wait_for_dispatch()

    assert (seen_inside, delivered) == ([], [1])
    assert (await _count(engine, orders), await _count(engine, EventPublicationRow)) == (1, 1)
    assert not session.in_transaction()
    assert outbox._bound_session() is None
    gc.collect()
    assert _outbox_messages(caplog) == []


async def test_an_event_class_defined_in_a_function_is_refused_before_it_is_saved(
    engine: AsyncEngine, store: PostgresPublicationStore
) -> None:
    @event
    @dataclass(frozen=True)
    class OrderHeld:
        order_id: int

    assert _runtime.event_bus is not None
    _runtime.event_bus.register(OrderHeld, reserve_stock)

    with pytest.raises(TypeError) as excinfo:
        async with transaction(async_sessionmaker(engine)) as session:
            await session.execute(orders.insert().values(id=1))
            await publish(OrderHeld(1))
    await store.wait_for_dispatch()

    message = str(excinfo.value)
    assert "OrderHeld: the class is defined inside a function" in message
    assert "top level of a module" in message
    assert (await _count(engine, orders), await _count(engine, EventPublicationRow)) == (0, 0)
    # Without a transaction nothing has to read it back.
    await publish(OrderHeld(2))
    assert delivered == [2]


async def test_transaction_rolls_back_the_event_with_the_rows(
    engine: AsyncEngine, store: PostgresPublicationStore
) -> None:
    with pytest.raises(ValueError, match="card declined"):
        async with transaction(async_sessionmaker(engine)) as session:
            await session.execute(orders.insert().values(id=1))
            await publish(OrderPlaced(1))
            raise ValueError("card declined")
    await store.wait_for_dispatch()

    assert delivered == []
    assert (await _count(engine, orders), await _count(engine, EventPublicationRow)) == (0, 0)
    assert outbox._bound_session() is None


async def test_transaction_commits_a_session_it_is_given_and_leaves_it_open(
    engine: AsyncEngine, store: PostgresPublicationStore
) -> None:
    async with async_sessionmaker(engine, expire_on_commit=False)() as session:
        async with transaction(session) as same:
            assert same is session
            await session.execute(orders.insert().values(id=1))
            await publish(OrderPlaced(1))
        await store.wait_for_dispatch()
        assert delivered == [1]
        # The caller's session is still usable, and no longer bound.
        assert (await session.execute(select(orders.c.id))).scalar_one() == 1
        assert outbox._bound_session() is None

    with pytest.raises(ValueError, match="no"):
        async with async_sessionmaker(engine)() as session, transaction(session):
            await session.execute(orders.insert().values(id=2))
            raise ValueError("no")
    assert await _count(engine, orders) == 1


async def test_nested_transactions_restore_the_outer_session(
    engine: AsyncEngine, store: PostgresPublicationStore
) -> None:
    maker = async_sessionmaker(engine)
    async with transaction(maker) as outer:
        async with transaction(maker) as inner:
            assert outbox._bound_session() is inner
        assert outbox._bound_session() is outer


async def test_transaction_works_with_a_scoped_session(
    engine: AsyncEngine, store: PostgresPublicationStore
) -> None:
    scoped = async_scoped_session(async_sessionmaker(engine), scopefunc=asyncio.current_task)

    async with transaction(scoped) as session:
        await session.execute(orders.insert().values(id=1))
        await publish(OrderPlaced(1))
    await store.wait_for_dispatch()
    await scoped.remove()

    assert delivered == [1]


async def test_transaction_opens_a_session_class_like_a_sessionmaker(
    engine: AsyncEngine, store: PostgresPublicationStore
) -> None:
    class AppSession(AsyncSession):
        def __init__(self) -> None:
            super().__init__(engine)

    async with transaction(AppSession) as session:
        session.add(Order(1))
        await publish(OrderPlaced(1))
    await store.wait_for_dispatch()

    assert isinstance(session, AppSession)
    assert await _count(engine, orders) == 1
    assert delivered == [1]


async def test_the_wrong_with_statement_names_the_right_one(
    engine: AsyncEngine, store: PostgresPublicationStore, tmp_path: Path
) -> None:
    sync_engine = create_engine(f"sqlite:///{tmp_path / 'sync.db'}")

    with pytest.raises(TypeError, match=r"use `async with transaction\(\.\.\.\)`"):
        with transaction(async_sessionmaker(engine)):
            pass
    with pytest.raises(TypeError, match=r"use `with transaction\(\.\.\.\)`"):
        async with transaction(sessionmaker(sync_engine)):
            pass


async def test_what_is_no_sessionmaker_is_refused_with_what_to_pass(
    engine: AsyncEngine, store: PostgresPublicationStore, tmp_path: Path
) -> None:
    async def get_session() -> AsyncIterator[AsyncSession]:
        async with async_sessionmaker(engine)() as session:
            yield session

    for given, named in [(engine, "AsyncEngine"), (get_session, "async_generator")]:
        with pytest.raises(TypeError) as refused:
            async with transaction(given):
                pass
        assert "takes a sessionmaker, such as async_sessionmaker(engine)" in str(refused.value)
        assert str(refused.value).endswith(f"got {named}")
    with pytest.raises(TypeError, match=r"takes a sessionmaker, .* got Engine$"):
        with transaction(create_engine(f"sqlite:///{tmp_path / 'sync.db'}")):
            pass


async def test_one_transaction_call_runs_one_block(
    engine: AsyncEngine, store: PostgresPublicationStore
) -> None:
    block = transaction(async_sessionmaker(engine))
    async with block:
        pass
    with pytest.raises(RuntimeError, match=r"write transaction\(\.\.\.\) in each `with`"):
        async with block:
            pass


@contextmanager
def _loop_in_a_thread() -> Iterator[asyncio.AbstractEventLoop]:
    """The server's event loop, as a sync route in a worker thread sees it."""
    loop = asyncio.new_event_loop()
    thread = threading.Thread(target=loop.run_forever)
    thread.start()
    try:
        yield loop
    finally:
        loop.call_soon_threadsafe(loop.stop)
        thread.join()
        loop.close()


def _sync_outbox(tmp_path: Path) -> tuple[Any, PostgresPublicationStore]:
    """A sync engine for the application and the outbox store beside it."""
    path = tmp_path / "sync.db"
    sync_engine = create_engine(f"sqlite:///{path}")
    for metadata in (Base.metadata, orders.metadata):
        metadata.create_all(sync_engine)
    store = PostgresPublicationStore(
        create_async_engine(f"sqlite+aiosqlite:///{path}", poolclass=NullPool)
    )
    outbox.configure(
        store, JsonEventSerializer(allowed_event_types=[OrderPlaced]), start_loop=False
    )
    _bootstrap()
    return sync_engine, store


def _rows(sync_engine: Any) -> tuple[int, int]:
    """How many orders and how many publications are committed."""
    with sync_engine.connect() as conn:
        return tuple(  # type: ignore[return-value]
            conn.execute(select(func.count()).select_from(table)).scalar_one()
            for table in (orders, EventPublicationRow)
        )


def test_transaction_with_a_sync_session(tmp_path: Path) -> None:
    sync_engine, _ = _sync_outbox(tmp_path)

    with transaction(sessionmaker(sync_engine)) as session:
        session.execute(orders.insert().values(id=1))
        publish_sync(OrderPlaced(1))
    assert _rows(sync_engine) == (1, 1)

    with pytest.raises(ValueError, match="no"):
        with transaction(scoped_session(sessionmaker(sync_engine))) as session:
            session.execute(orders.insert().values(id=2))
            publish_sync(OrderPlaced(2))
            raise ValueError("no")
    assert _rows(sync_engine) == (1, 1)


# ---------------------------------------------------------------------------
# FastAPI dependencies on a sync session
# ---------------------------------------------------------------------------


def _bind_then_commit(session: Session) -> Iterator[Session]:
    token = bind_session(session)
    try:
        yield session
        session.commit()
    finally:
        unbind_session(token)
        session.close()


def test_a_def_yield_dependency_that_binds_is_refused_with_the_working_form(
    tmp_path: Path,
) -> None:
    """FastAPI runs its setup in another context than the route, so the route's
    events would bypass the outbox: delivered even when the order rolls back."""
    sync_engine, _ = _sync_outbox(tmp_path)
    app = FastAPI()

    def bound_session() -> Iterator[Session]:
        yield from _bind_then_commit(Session(sync_engine))

    def transaction_session() -> Iterator[Session]:
        with transaction(sessionmaker(sync_engine)) as session:
            yield session

    @app.post("/bound")
    def bound(session: Session = Depends(bound_session)) -> None:  # noqa: B008
        publish_sync(OrderPlaced(1))

    @app.post("/transaction")
    def in_transaction(session: Session = Depends(transaction_session)) -> None:  # noqa: B008
        publish_sync(OrderPlaced(1))

    client = TestClient(app)
    for path in ("/bound", "/transaction"):
        with pytest.raises(ConfigurationError, match="`async def`") as refused:
            client.post(path)
        assert "with transaction(session):" in str(refused.value)
    assert delivered == []


def test_the_two_forms_the_refusal_names_save_the_event(tmp_path: Path) -> None:
    sync_engine, _ = _sync_outbox(tmp_path)
    app = FastAPI()

    async def bound_session() -> AsyncIterator[Session]:
        for session in _bind_then_commit(Session(sync_engine)):
            yield session

    def plain_session() -> Iterator[Session]:
        with Session(sync_engine) as session:
            yield session

    @app.post("/async-dependency")
    def async_dependency(session: Session = Depends(bound_session)) -> None:  # noqa: B008
        session.execute(orders.insert().values(id=1))
        publish_sync(OrderPlaced(1))
        session.commit()

    @app.post("/transaction")
    def in_route(session: Session = Depends(plain_session)) -> None:  # noqa: B008
        with transaction(session):
            session.execute(orders.insert().values(id=2))
            publish_sync(OrderPlaced(2))

    client = TestClient(app)
    assert client.post("/async-dependency").status_code == 200
    assert _rows(sync_engine) == (1, 1)
    assert client.post("/transaction").status_code == 200
    assert _rows(sync_engine) == (2, 2)


async def test_a_bind_in_a_worker_threads_with_block_is_accepted(
    engine: AsyncEngine, store: PostgresPublicationStore
) -> None:
    """Only a context manager the thread pool itself entered is refused; a job
    that enters one with a ``with`` statement publishes in the same context."""

    @contextmanager
    def bound() -> Iterator[None]:
        token = bind_session(session)
        try:
            yield
        finally:
            unbind_session(token)

    def job() -> bool:
        with bound():
            return outbox._bound_session() is session

    async with async_sessionmaker(engine)() as session:
        assert await asyncio.to_thread(job)


async def test_unbinding_in_another_context_explains_itself(
    engine: AsyncEngine, store: PostgresPublicationStore
) -> None:
    async with async_sessionmaker(engine)() as session:

        async def bind() -> Any:
            return bind_session(session)

        token = await asyncio.create_task(bind())
        with pytest.raises(ValueError, match="ran in another context") as raised:
            unbind_session(token)
    assert "transaction(session)" in str(raised.value)


# ---------------------------------------------------------------------------
# A session nobody commits
# ---------------------------------------------------------------------------


async def test_publishing_into_a_closed_session_reports_the_loss(
    engine: AsyncEngine, store: PostgresPublicationStore, caplog: pytest.LogCaptureFixture
) -> None:
    async def publishes_after_the_block() -> None:
        async with async_sessionmaker(engine)() as session:
            token = bind_session(session)
            await session.execute(orders.insert().values(id=1))
            await session.commit()
        await publish(OrderPlaced(1))
        unbind_session(token)

    await publishes_after_the_block()
    gc.collect()

    [message] = _outbox_messages(caplog)
    assert "lost 1 outbox publication(s) of test_outbox_wiring.OrderPlaced" in message
    assert "after the session closed" in message
    assert "transaction(session_maker)" in message


async def test_a_forgotten_unbind_does_not_swallow_later_publishes(
    engine: AsyncEngine, store: PostgresPublicationStore, caplog: pytest.LogCaptureFixture
) -> None:
    async def forgets_to_unbind() -> None:
        async with async_sessionmaker(engine)() as session:
            bind_session(session)
            await publish(OrderPlaced(1))
            await session.commit()

    await forgets_to_unbind()
    await store.wait_for_dispatch()
    gc.collect()

    await publish(OrderPlaced(2))
    await publish(OrderPlaced(3))

    assert delivered == [1, 2, 3]
    [message] = _outbox_messages(caplog)
    assert "test_outbox_wiring.OrderPlaced was not saved in the outbox" in message
    assert "unbind_session() was never called" in message


async def test_a_reused_session_reports_only_what_it_loses(
    engine: AsyncEngine, store: PostgresPublicationStore, caplog: pytest.LogCaptureFixture
) -> None:
    """Dropping a session after commits and a reported rollback adds nothing."""
    session = async_sessionmaker(engine)()
    token = bind_session(session)
    for order_id in (1, 2):
        await publish(OrderPlaced(order_id))
        await session.commit()
    await publish(OrderPlaced(3))
    await session.rollback()
    unbind_session(token)
    await store.wait_for_dispatch()
    await session.close()
    del session
    gc.collect()

    assert sorted(delivered) == [1, 2]
    [message] = _outbox_messages(caplog)
    assert "discarded 1 outbox publication(s)" in message


async def test_the_error_of_a_publish_without_the_tables_names_modulith_migrate(
    engine: AsyncEngine, store: PostgresPublicationStore
) -> None:
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)

    with pytest.raises(DBAPIError) as raised:
        async with transaction(async_sessionmaker(engine)) as session:
            await session.execute(orders.insert())
            await publish(OrderPlaced(1))

    [note] = raised.value.__notes__
    assert "Run `modulith migrate` against that database" in note
    assert await _count(engine, orders) == 0


async def test_the_error_of_another_missing_table_does_not_name_modulith_migrate(
    engine: AsyncEngine, store: PostgresPublicationStore
) -> None:
    async with engine.begin() as conn:
        await conn.run_sync(orders.metadata.drop_all)

    with pytest.raises(DBAPIError) as raised:
        await _count(engine, orders)

    assert not hasattr(raised.value, "__notes__")


# ---------------------------------------------------------------------------
# Rows the application expunges
# ---------------------------------------------------------------------------


async def test_expunge_all_between_publish_and_commit_keeps_the_event(
    engine: AsyncEngine, store: PostgresPublicationStore, caplog: pytest.LogCaptureFixture
) -> None:
    """Bulk code calls ``expunge_all()`` to free memory. The order commits, so
    its event must too."""
    async with transaction(async_sessionmaker(engine)) as session:
        await session.execute(orders.insert().values(id=1))
        await publish(OrderPlaced(1))
        session.expunge_all()
        await publish(OrderPlaced(2))
        await session.flush()
        session.expunge_all()
        await publish(OrderPlaced(3))
        session.expunge_all()
    await store.wait_for_dispatch()

    assert sorted(delivered) == [1, 2, 3]
    assert await _count(engine, EventPublicationRow) == 3
    assert _outbox_messages(caplog) == []


async def test_expunge_all_does_not_bring_back_a_rolled_back_savepoints_event(
    engine: AsyncEngine, store: PostgresPublicationStore, caplog: pytest.LogCaptureFixture
) -> None:
    async with transaction(async_sessionmaker(engine)) as session:
        await publish(OrderPlaced(1))
        savepoint = await session.begin_nested()
        await publish(OrderPlaced(2))
        await savepoint.rollback()
        session.expunge_all()
    await store.wait_for_dispatch()

    assert delivered == [1]
    assert await _count(engine, EventPublicationRow) == 1
    assert _outbox_messages(caplog) == []


async def _place(session: AsyncSession) -> None:
    session.add(Order(2))


async def _change(session: AsyncSession) -> None:
    order = await session.get(Order, 1)
    assert order is not None
    order.status = "paid"


async def _delete(session: AsyncSession) -> None:
    await session.delete(await session.get(Order, 1))


@pytest.mark.parametrize("write", [_place, _change, _delete])
async def test_expunge_all_drops_an_event_with_the_unsaved_change_it_reports(
    engine: AsyncEngine,
    store: PostgresPublicationStore,
    caplog: pytest.LogCaptureFixture,
    write: Callable[[AsyncSession], Awaitable[None]],
) -> None:
    """``expunge_all()`` forgets both, so delivering the event would report what
    never happened."""
    maker = async_sessionmaker(engine)
    async with maker() as setup:
        setup.add(Order(1))
        await setup.commit()

    async with transaction(maker) as session:
        await write(session)
        await publish(OrderPlaced(2))
        session.expunge_all()
        session.add(Order(3))
        await publish(OrderPlaced(3))
    await store.wait_for_dispatch()

    assert delivered == [3]
    assert await _count(engine, EventPublicationRow) == 1
    async with engine.connect() as conn:
        saved = (await conn.execute(select(orders).order_by(orders.c.id))).all()
    assert [tuple(order) for order in saved] == [(1, "open"), (3, "open")]
    [message] = _outbox_messages(caplog)
    assert "dropped 1 outbox publication(s) of test_outbox_wiring.OrderPlaced" in message
    assert "Call session.flush() before session.expunge_all()" in message


async def test_expunge_all_loses_only_the_events_that_leave_with_unsaved_rows(
    engine: AsyncEngine, store: PostgresPublicationStore, caplog: pytest.LogCaptureFixture
) -> None:
    async with transaction(async_sessionmaker(engine)) as session:
        session.add(Order(1))
        await session.flush()
        await publish(OrderPlaced(1))
        session.expunge_all()  # order 1 is written
        forgotten = Order(2)
        session.add(forgotten)
        await publish(OrderPlaced(2))
        session.expunge_all()
        back_again = Order(3)
        session.add(back_again)
        await publish(OrderPlaced(3))
        session.expunge_all()
        session.add(back_again)
    await store.wait_for_dispatch()

    assert sorted(delivered) == [1, 3]
    assert await _count(engine, orders) == 2
    [message] = _outbox_messages(caplog)
    assert "dropped 1 outbox publication(s)" in message


async def test_closing_a_session_reports_its_unsaved_events_once(
    engine: AsyncEngine, store: PostgresPublicationStore, caplog: pytest.LogCaptureFixture
) -> None:
    """``close()`` calls ``expunge_all()``; the session works as before afterwards."""
    async with async_sessionmaker(engine)() as session:
        token = bind_session(session)
        session.add(Order(1))
        await publish(OrderPlaced(1))
        await session.close()
        [message] = _outbox_messages(caplog)
        assert "discarded 1 outbox publication(s)" in message
        assert "expunge_all" not in vars(session.sync_session)
        session.add(Order(2))
        await publish(OrderPlaced(2))
        await session.commit()
        unbind_session(token)
    await store.wait_for_dispatch()

    assert delivered == [2]
    assert len(_outbox_messages(caplog)) == 1


async def test_flushed_publications_are_not_kept_in_memory(
    engine: AsyncEngine, store: PostgresPublicationStore
) -> None:
    async with transaction(async_sessionmaker(engine)) as session:
        await publish(OrderPlaced(1))
        assert len(session.info[postgres_outbox._UNFLUSHED_ROWS]) == 1
        await session.flush()
        assert session.info[postgres_outbox._UNFLUSHED_ROWS] == {}
        await session.execute(orders.insert().values(id=1))
        await session.flush()


# ---------------------------------------------------------------------------
# What bind_session refuses, and the publish nobody bound
# ---------------------------------------------------------------------------


async def test_bind_session_names_what_it_takes(
    engine: AsyncEngine, store: PostgresPublicationStore
) -> None:
    maker = async_sessionmaker(engine)
    async with engine.connect() as connection:
        for wrong, name in ((connection, "AsyncConnection"), (maker, "async_sessionmaker")):
            with pytest.raises(TypeError, match=f"Session or AsyncSession, got {name}"):
                bind_session(wrong)
    async with maker() as session:
        unbind_session(bind_session(session))


async def test_binding_none_steps_out_of_the_transaction(
    engine: AsyncEngine, store: PostgresPublicationStore, caplog: pytest.LogCaptureFixture
) -> None:
    async with transaction(async_sessionmaker(engine)) as session:
        token = bind_session(None)
        await publish(OrderPlaced(1))
        assert delivered == [1]
        unbind_session(token)
        await publish(OrderPlaced(2))
        assert delivered == [1]
        await session.execute(orders.insert())
    await store.wait_for_dispatch()

    assert delivered == [1, 2]
    [message] = _outbox_messages(caplog)
    assert "it was published with no session bound" in message


class UnitOfWork:
    """An application's own wrapper around the session it commits."""

    def __init__(self, session: AsyncSession) -> None:
        self.add = session.add
        self.info = session.info


async def test_a_wrapper_stays_bound_when_only_the_binding_holds_it(
    engine: AsyncEngine, store: PostgresPublicationStore, caplog: pytest.LogCaptureFixture
) -> None:
    async with async_sessionmaker(engine)() as session:
        token = bind_session(UnitOfWork(session))
        wrapper = weakref.ref(outbox._bound_session())
        gc.collect()
        await publish(OrderPlaced(1))
        assert delivered == []
        await session.commit()
        unbind_session(token)
    gc.collect()
    assert wrapper() is None
    await store.wait_for_dispatch()

    assert delivered == [1]
    assert _outbox_messages(caplog) == []


async def test_an_unbound_publish_warns_once_per_event_type(
    engine: AsyncEngine, store: PostgresPublicationStore, caplog: pytest.LogCaptureFixture
) -> None:
    async def ship(event: OrderShipped) -> None:
        delivered.append(-event.order_id)

    assert _runtime.event_bus is not None
    await publish(OrderShipped(0))  # no listener: nothing is delivered, nothing to say
    _runtime.event_bus.register(OrderShipped, ship)

    for order_id in (1, 2):
        await publish(OrderPlaced(order_id))
        await publish(OrderShipped(order_id))

    assert delivered == [1, -1, 2, -2]
    placed, shipped = _outbox_messages(caplog)
    assert "test_outbox_wiring.OrderPlaced was not saved in the outbox" in placed
    assert "with no session bound" in placed
    assert "transaction(session_maker)" in placed
    assert "test_outbox_wiring.OrderShipped was not saved" in shipped


async def test_a_listeners_own_unbound_publish_is_quiet(
    engine: AsyncEngine, store: PostgresPublicationStore, caplog: pytest.LogCaptureFixture
) -> None:
    async def ship(event: OrderPlaced) -> None:
        await publish(OrderShipped(event.order_id))

    async def notify(event: OrderShipped) -> None:
        delivered.append(-event.order_id)

    assert _runtime.event_bus is not None
    _runtime.event_bus.register(OrderPlaced, ship)
    _runtime.event_bus.register(OrderShipped, notify)

    async with transaction(async_sessionmaker(engine)):
        await publish(OrderPlaced(1))
    await store.wait_for_dispatch()

    assert sorted(delivered) == [-1, 1]
    assert _outbox_messages(caplog) == []
