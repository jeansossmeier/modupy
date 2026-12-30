"""A sweep must still own the row when its dispatch starts."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID

import pytest
from sqlalchemy import event as sa_event
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from sqlalchemy.orm import Session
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


Database = tuple[AsyncEngine, PostgresPublicationStore, list[int]]


@pytest.fixture
async def database(tmp_path: Path) -> AsyncIterator[Database]:
    _runtime._reset_for_testing()
    postgres_outbox._reset_for_testing()
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'sweep.db'}", poolclass=NullPool)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    store = PostgresPublicationStore(engine, dead_letter_after_attempts=1)
    calls: list[int] = []

    async def deliver(event: Shipment) -> None:
        calls.append(event.number)

    _runtime.configure(package="sweeptest", auto_discover=False)
    _runtime.ensure_bootstrapped()
    assert _runtime.event_bus is not None
    _runtime.event_bus.register(Shipment, deliver)
    outbox.configure(store, JsonEventSerializer(allowed_event_types=[Shipment]), start_loop=False)
    try:
        yield engine, store, calls
    finally:
        await outbox.shutdown()
        await store.dispose(timeout=0)
        await engine.dispose()
        _runtime._reset_for_testing()
        postgres_outbox._reset_for_testing()


@contextmanager
def _pause_commit(
    number: int, *, fail: bool = False
) -> Iterator[tuple[asyncio.Event, asyncio.Event]]:
    """The batch commits first, then the first dispatch-start renewal."""
    entered, resume = asyncio.Event(), asyncio.Event()

    def after_commit(session: Session) -> None:
        nonlocal number
        number -= 1
        if number == 0:
            entered.set()
            await_only(resume.wait())
            if fail:
                raise OSError("lost commit response")

    sa_event.listen(Session, "after_commit", after_commit)
    try:
        yield entered, resume
    finally:
        resume.set()
        sa_event.remove(Session, "after_commit", after_commit)


async def _reclaim(store: PostgresPublicationStore) -> set[tuple[UUID, int]]:
    rows = await store.claim_batch(
        owner="peer", batch_size=10, lease_seconds=60, older_than=timedelta(0)
    )
    return {(row.id, row.attempt_count) for row in rows}


@pytest.mark.parametrize(
    "state", ["expired", "replaced", "peer_completed", "completed", "dead", "completed_before"]
)
async def test_sweep_rechecks_admission_after_commit(database: Database, state: str) -> None:
    engine, store, calls = database
    [pub] = await outbox.persist(Shipment(1))
    peer_token = None
    async with asyncio.timeout(60):
        with _pause_commit(1 if state == "completed_before" else 2) as (entered, resume):
            sweep = asyncio.create_task(outbox._sweep(timedelta(0)))
            await entered.wait()
            if state in {"completed", "completed_before"}:
                await store.mark_complete(pub.id)
            else:
                change = update(EventPublicationRow).where(EventPublicationRow.id == pub.id)
                if state == "dead":
                    change = change.values(is_dead_lettered=True)
                else:
                    change = change.values(claim_until=datetime.now(UTC) - timedelta(days=1))
                async with engine.begin() as conn:
                    await conn.execute(change)
            if state in {"replaced", "peer_completed"}:
                peer = await store.claim_publication(
                    pub.id, owner="peer", lease_seconds=60, take_lapsed=True
                )
                assert peer is not None and peer.claim_token
                peer_token = peer.claim_token
                if state == "peer_completed":
                    assert await store.complete_claim(pub.id, peer_token, "update")
            resume.set()
            await sweep

    assert calls == []
    if state == "expired":
        assert await _reclaim(store) == {(pub.id, 0)}
    if state == "replaced":
        assert peer_token and await store.complete_claim(pub.id, peer_token, "update")


async def test_failed_admission_does_not_spend_an_attempt(database: Database) -> None:
    _, store, calls = database
    [pub] = await outbox.persist(Shipment(1))
    async with asyncio.timeout(60):
        with _pause_commit(2, fail=True) as (entered, resume):
            sweep = asyncio.create_task(outbox._sweep(timedelta(0)))
            await entered.wait()
            resume.set()
            await sweep

    assert calls == []
    assert await _reclaim(store) == {(pub.id, 0)}


async def test_release_failure_leaves_only_the_failed_lease_for_expiry(
    database: Database, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    _, store, calls = database
    for i in range(2):
        await outbox.persist(Shipment(i))
    rows = await store.claim_batch(
        owner="sweeper", batch_size=2, lease_seconds=60, older_than=timedelta(0)
    )
    first, second = rows
    renew = store.renew_claim

    async def fail_first(publication_id: UUID, token: str, lease_seconds: float) -> bool:
        if publication_id == first.id:
            raise OSError("database temporarily unavailable")
        return await renew(publication_id, token, lease_seconds)

    monkeypatch.setattr(store, "renew_claim", fail_first)
    await outbox._release_claims(store, rows)
    assert f"could not release publication {first.id}" in caplog.text
    assert await _reclaim(store) == {(second.id, 0)}
    assert calls == []


async def test_cancel_during_batch_commit_releases_every_token(database: Database) -> None:
    _, store, calls = database
    rows = [(await outbox.persist(Shipment(i)))[0] for i in range(2)]
    async with asyncio.timeout(60):
        with _pause_commit(1) as (entered, resume):
            sweep = asyncio.create_task(outbox._sweep(timedelta(0)))
            await entered.wait()
            sweep.cancel()
            await asyncio.sleep(0)
            sweep.cancel()
            resume.set()
            with pytest.raises(asyncio.CancelledError):
                await sweep

    assert calls == []
    assert await _reclaim(store) == {(row.id, 0) for row in rows}


@pytest.mark.parametrize("error", [OSError, asyncio.CancelledError])
async def test_stop_wins_when_the_batch_claim_also_fails(
    database: Database, monkeypatch: pytest.MonkeyPatch, error: type[BaseException]
) -> None:
    _, store, calls = database
    entered, resume = asyncio.Event(), asyncio.Event()

    async def fail(**kwargs: Any) -> None:
        entered.set()
        await resume.wait()
        raise error("batch aborted")

    monkeypatch.setattr(store, "claim_batch", fail)
    async with asyncio.timeout(60):
        sweep = asyncio.create_task(outbox._sweep(timedelta(0)))
        await entered.wait()
        sweep.cancel("stopping")
        resume.set()
        with pytest.raises(asyncio.CancelledError, match="stopping"):
            await sweep
    assert calls == []


@pytest.mark.parametrize("cancel", [False, True])
async def test_local_retry_reserving_during_batch_claim_does_not_strand_the_row(
    database: Database, monkeypatch: pytest.MonkeyPatch, cancel: bool
) -> None:
    _, store, calls = database
    [pub] = await outbox.persist(Shipment(1))
    reserved, proceed = asyncio.Event(), asyncio.Event()
    claim = store.claim_publication

    async def pause_claim(publication_id: UUID, **kwargs: Any) -> Any:
        reserved.set()
        await proceed.wait()
        return await claim(publication_id, **kwargs)

    monkeypatch.setattr(store, "claim_publication", pause_claim)
    async with asyncio.timeout(60):
        with _pause_commit(1) as (entered, resume):
            sweep = asyncio.create_task(outbox._sweep(timedelta(0)))
            await entered.wait()
            retry = asyncio.create_task(outbox.force_retry(pub.id))
            try:
                await reserved.wait()
                if cancel:
                    sweep.cancel()
                    resume.set()
                    with pytest.raises(asyncio.CancelledError):
                        await sweep
                else:
                    resume.set()
                    await sweep
                reclaimed = await _reclaim(store)
            finally:
                proceed.set()
            assert await retry == "held"

    assert calls == []
    assert reclaimed == {(pub.id, 0)}
