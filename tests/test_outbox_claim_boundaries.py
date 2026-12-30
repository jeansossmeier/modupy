"""Ownership and cancellation at the boundary between claiming and dispatch."""

from __future__ import annotations

import asyncio
import contextlib
import sqlite3
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
from sqlalchemy import create_engine, text, update
from sqlalchemy import event as sa_event
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker, create_async_engine
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import NullPool
from sqlalchemy.util import await_only

from modulith import event
from modulith.adapters import postgres_outbox
from modulith.adapters.postgres_outbox import Base, EventPublicationRow, PostgresPublicationStore
from modulith.builtin import outbox
from modulith.runtime import _runtime
from modulith.serializers import JsonEventSerializer


@event
@dataclass(frozen=True)
class Shipment:
    number: int


Database = tuple[AsyncEngine, PostgresPublicationStore]


@pytest.fixture
async def database(tmp_path: Path) -> AsyncIterator[Database]:
    _runtime._reset_for_testing()
    postgres_outbox._reset_for_testing()
    engine = create_async_engine(
        f"sqlite+aiosqlite:///{tmp_path / 'claims.db'}", poolclass=NullPool
    )
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
        await conn.exec_driver_sql("CREATE TABLE business (number INTEGER)")
    store = PostgresPublicationStore(engine, dead_letter_after_attempts=1)
    _runtime.configure(package="claimtest", auto_discover=False)
    _runtime.ensure_bootstrapped()
    try:
        yield engine, store
    finally:
        await outbox.shutdown()
        await store.dispose(timeout=0)
        await engine.dispose()
        _runtime._reset_for_testing()
        postgres_outbox._reset_for_testing()


def _configure(
    store: PostgresPublicationStore, handler: Callable[[Shipment], Awaitable[None]]
) -> None:
    assert _runtime.event_bus is not None
    _runtime.event_bus.register(Shipment, handler)
    outbox.configure(store, JsonEventSerializer(allowed_event_types=[Shipment]), start_loop=False)


async def _reclaim(store: PostgresPublicationStore) -> set[tuple[UUID, int]]:
    rows = await store.claim_batch(
        owner="peer", batch_size=10, lease_seconds=60, older_than=timedelta(0)
    )
    return {(row.id, row.attempt_count) for row in rows}


@contextlib.contextmanager
def _pause_commit(phase: str) -> Iterator[tuple[asyncio.Event, asyncio.Event]]:
    """Pause the next real commit inside SQLAlchemy, independent of task ownership."""
    entered, resume = asyncio.Event(), asyncio.Event()

    def pause(session: Session) -> None:
        if not entered.is_set():
            entered.set()
            await_only(resume.wait())

    sa_event.listen(Session, phase, pause)
    try:
        yield entered, resume
    finally:
        resume.set()
        sa_event.remove(Session, phase, pause)


@pytest.mark.parametrize("phase", ["before_commit", "after_commit"])
async def test_stop_during_claim_commit_releases_before_returning(
    database: Database, phase: str
) -> None:
    _, store = database
    calls: list[int] = []

    async def deliver(event: Shipment) -> None:
        calls.append(event.number)

    _configure(store, deliver)
    [pub] = await outbox.persist(Shipment(1))
    async with asyncio.timeout(5):
        with _pause_commit(phase) as (entered, resume):
            dispatch = asyncio.create_task(store._dispatch_after_commit(pub.id))
            await entered.wait()
            dispatch.cancel()
            await asyncio.sleep(0)
            dispatch.cancel()
            resume.set()
            with pytest.raises(asyncio.CancelledError):
                await dispatch

    assert calls == []
    assert await _reclaim(store) == {(pub.id, 0)}


@pytest.mark.parametrize("state", ["expired", "replaced", "completed", "dead", "peer_completed"])
async def test_lost_claim_after_commit_never_reaches_listener(
    database: Database, state: str
) -> None:
    engine, store = database
    calls: list[int] = []

    async def deliver(event: Shipment) -> None:
        calls.append(event.number)

    _configure(store, deliver)
    [pub] = await outbox.persist(Shipment(1))
    async with asyncio.timeout(5):
        with _pause_commit("after_commit") as (entered, resume):
            dispatch = asyncio.create_task(store._dispatch_after_commit(pub.id))
            await entered.wait()
            if state == "completed":
                await store.mark_complete(pub.id)
            else:
                async with engine.begin() as conn:
                    change = update(EventPublicationRow).where(EventPublicationRow.id == pub.id)
                    if state == "dead":
                        await conn.execute(change.values(is_dead_lettered=True))
                    else:
                        await conn.execute(
                            change.values(claim_until=datetime.now(UTC) - timedelta(days=1))
                        )
            if state in {"replaced", "peer_completed"}:
                peer = await store.claim_publication(
                    pub.id, owner="peer", lease_seconds=60, take_lapsed=True
                )
                assert peer is not None and peer.claim_token
                if state == "peer_completed":
                    assert await store.complete_claim(pub.id, peer.claim_token, "update")
            resume.set()
            await dispatch
    assert calls == []
    if state == "expired":
        assert await _reclaim(store) == {(pub.id, 0)}
    if state == "replaced":
        assert peer is not None and peer.claim_token
        assert await store.complete_claim(pub.id, peer.claim_token, "update")


async def test_lease_clock_starts_after_sqlite_reader_leaves(
    database: Database, tmp_path: Path
) -> None:
    engine, store = database
    entered = asyncio.Event()
    deadlines: list[datetime] = []

    async def deliver(event: Shipment) -> None:
        async with async_sessionmaker(engine)() as session:
            row = await session.get(EventPublicationRow, pub.id)
            assert row is not None and row.claim_until is not None
            deadlines.append(row.claim_until.replace(tzinfo=UTC))

    _configure(store, deliver)
    [pub] = await outbox.persist(Shipment(1))

    @sa_event.listens_for(engine.sync_engine, "before_cursor_execute")
    def writing(conn: Any, cursor: Any, statement: str, *args: Any) -> None:
        if statement.startswith(("BEGIN EXCLUSIVE", "UPDATE")):
            entered.set()

    with contextlib.closing(sqlite3.connect(tmp_path / "claims.db")) as reader:
        reader.execute("BEGIN")
        reader.execute("SELECT * FROM event_publications").fetchall()
        async with asyncio.timeout(5):
            dispatch = asyncio.create_task(store._dispatch_after_commit(pub.id))
            await entered.wait()
            released = datetime.now(UTC)
            reader.rollback()
            await dispatch
    [deadline] = deadlines
    assert deadline >= released + timedelta(seconds=outbox._claim_lease_seconds)


async def test_pending_after_commit_claim_does_not_block_the_sweep_that_won(
    database: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    _, store = database
    claimed, competing, resume = asyncio.Event(), asyncio.Event(), asyncio.Event()
    calls: list[int] = []

    async def deliver(event: Shipment) -> None:
        calls.append(event.number)

    _configure(store, deliver)
    [pub] = await outbox.persist(Shipment(1))
    batch = store.claim_batch
    single = store.claim_publication

    async def pause_batch(**kwargs: Any) -> Any:
        rows = await batch(**kwargs)
        claimed.set()
        await competing.wait()
        return rows

    async def pause_single(publication_id: UUID, **kwargs: Any) -> Any:
        competing.set()
        await resume.wait()
        return await single(publication_id, **kwargs)

    monkeypatch.setattr(store, "claim_batch", pause_batch)
    monkeypatch.setattr(store, "claim_publication", pause_single)
    async with asyncio.timeout(15):
        sweep = asyncio.create_task(outbox._sweep(timedelta(0)))
        await claimed.wait()
        dispatch = asyncio.create_task(store._dispatch_after_commit(pub.id))
        try:
            await sweep
        finally:
            resume.set()
        await dispatch
    assert calls == [1]


async def test_after_commit_releases_its_token_if_another_local_dispatch_is_running(
    database: Database,
) -> None:
    _, store = database
    calls: list[int] = []

    async def deliver(event: Shipment) -> None:
        calls.append(event.number)

    _configure(store, deliver)
    [pub] = await outbox.persist(Shipment(1))
    with outbox._reserve_delivery(pub.id) as held:
        assert held
        await store._dispatch_after_commit(pub.id)
    assert calls == []
    assert await _reclaim(store) == {(pub.id, 0)}


async def test_nested_retry_of_a_lapsed_delivery_preserves_its_token(database: Database) -> None:
    engine, store = database
    nested: list[str] = []
    tokens: list[str | None] = []

    async def deliver(event: Shipment) -> None:
        async with async_sessionmaker(engine)() as session:
            row = await session.get(EventPublicationRow, pub.id)
            assert row is not None
            tokens.append(row.claim_token)
            row.claim_until = datetime.now(UTC) - timedelta(days=1)
            await session.commit()
        nested.append(await outbox.force_retry(pub.id))
        async with async_sessionmaker(engine)() as session:
            row = await session.get(EventPublicationRow, pub.id)
            assert row is not None
            tokens.append(row.claim_token)

    _configure(store, deliver)
    [pub] = await outbox.persist(Shipment(1))
    assert await outbox.force_retry(pub.id) == "retried"
    assert nested == ["held"]
    assert tokens[0] and tokens == [tokens[0], tokens[0]]
    assert await _reclaim(store) == set()


async def test_release_after_cancellation_limits_a_silent_connection_open(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    pytest.importorskip("asyncpg")
    started, connecting, resume = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def connect() -> None:
        connecting.set()
        await resume.wait()
        raise OSError("connection never opened")

    monkeypatch.setattr(postgres_outbox, "_CLOSE_TIMEOUT_S", 0.05)
    engine = create_async_engine("postgresql+asyncpg://", async_creator=connect)
    store = PostgresPublicationStore(engine)

    async def delivery() -> None:
        try:
            started.set()
            await asyncio.Event().wait()
        finally:
            await outbox._release_claim(store, uuid4(), "held")

    task = asyncio.create_task(delivery())
    try:
        await started.wait()
        task.cancel()
        done, _ = await asyncio.wait({task}, timeout=3)
        assert connecting.is_set() and task in done and task.cancelled()
        assert "did not answer within" in caplog.text
    finally:
        resume.set()
        await asyncio.gather(task, return_exceptions=True)
        await store.dispose()
        await engine.dispose()


@pytest.mark.parametrize("during_renewal", [True, False])
async def test_cancelled_sweep_releases_every_unused_token(
    database: Database, monkeypatch: pytest.MonkeyPatch, during_renewal: bool
) -> None:
    _, store = database
    started, releasing, resume = asyncio.Event(), asyncio.Event(), asyncio.Event()
    calls: list[int] = []

    async def deliver(event: Shipment) -> None:
        calls.append(event.number)
        started.set()
        await asyncio.Event().wait()

    _configure(store, deliver)
    rows = [(await outbox.persist(Shipment(i)))[0] for i in range(3)]
    renew = store.renew_claim

    async def pause(publication_id: UUID, token: str, lease_seconds: float) -> bool:
        if lease_seconds == 0 and publication_id == rows[1].id:
            releasing.set()
            await resume.wait()
        result = await renew(publication_id, token, lease_seconds)
        if during_renewal and lease_seconds > 0:
            started.set()
            await asyncio.Event().wait()
        return result

    monkeypatch.setattr(store, "renew_claim", pause)
    async with asyncio.timeout(5):
        sweep = asyncio.create_task(outbox._sweep(timedelta(0)))
        try:
            await started.wait()
            sweep.cancel()
            await releasing.wait()
            sweep.cancel()
        finally:
            resume.set()
        with pytest.raises(asyncio.CancelledError):
            await sweep
    assert calls == ([] if during_renewal else [0])
    assert await _reclaim(store) == {(row.id, 0) for row in rows}


@pytest.mark.parametrize("sync", [True, False])
@pytest.mark.parametrize("explicit_begin", [True, False])
async def test_rollback_after_first_savepoint_rolls_back_business_and_event(
    database: Database, tmp_path: Path, sync: bool, explicit_begin: bool
) -> None:
    engine, store = database
    calls: list[int] = []

    async def deliver(event: Shipment) -> None:
        calls.append(event.number)

    _configure(store, deliver)
    sync_engine = create_engine(f"sqlite:///{tmp_path / 'claims.db'}")
    if explicit_begin:
        sa_event.listen(
            sync_engine if sync else engine.sync_engine,
            "begin",
            lambda conn: conn.exec_driver_sql("BEGIN"),
        )
    insert = text("INSERT INTO business VALUES (1)")
    try:
        with pytest.raises(ValueError, match="abort"):
            if sync:
                with outbox.transaction(sessionmaker(sync_engine)) as session:
                    with session.begin_nested():
                        await outbox.persist(Shipment(1))
                    session.execute(insert)
                    raise ValueError("abort")
            else:
                async with outbox.transaction(async_sessionmaker(engine)) as async_session:
                    async with async_session.begin_nested():
                        await outbox.persist(Shipment(1))
                    await async_session.execute(insert)
                    raise ValueError("abort")
    finally:
        sync_engine.dispose()

    await store.wait_for_dispatch()
    await outbox._sweep(timedelta(0))
    assert calls == []
    async with engine.connect() as conn:
        for table in ("business", "event_publications"):
            assert await conn.scalar(text(f"SELECT count(*) FROM {table}")) == 0
