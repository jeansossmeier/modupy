"""A listener id may belong to different workers for different events."""

from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import timedelta
from uuid import uuid4

import pytest

from modulith import configure
from modulith.adapters.postgres_outbox import EventPublicationRow
from modulith.builtin import outbox
from modulith.doctor import _outbox_backlog
from modulith.runtime import _runtime
from tests.test_outbox_worker_bindings import _configure, _row
from tests.test_outbox_worker_bindings import store as store
from tests.test_registration_routing import _CONTRACTS, _worker

_LEGACY = "fakeapp.contracts.send"
_BILLING = f"fakeapp.billing:{_LEGACY}"
_REFUND = "fakeapp.contracts.Refund"


def _app(make_fake_app, *, orders=True):
    make_fake_app(
        {
            "contracts": _CONTRACTS
            + """
@event
@dataclass(frozen=True)
class Refund:
    amount: int = 10
async def send(event: Placed, refund: Refund = None, *, channel):
    seen.append(channel)
""",
            "orders": """
                from functools import partial
                from modulith import listener
                from fakeapp.contracts import send
                listener(partial(send, channel="orders"))
            """
            if orders
            else """
                from fakeapp.contracts import Placed
                from modulith import listener
                @listener
                async def audit(event: Placed):
                    pass
            """,
            "billing": """
                from functools import partial
                from modulith import listener
                from fakeapp.contracts import Placed, send
                listener(partial(send, Placed(), channel="billing"))
            """,
            "empty": "",
        }
    )


@pytest.mark.parametrize("strategy", ["none", "advisory_lock", "lease"])
async def test_foreign_alias_cannot_fill_the_batch(make_fake_app, store, strategy):
    _app(make_fake_app)
    _worker("billing")
    from fakeapp.contracts import Refund, seen

    _configure(store, strategy, claim_batch_size=1)
    foreign = _row(_LEGACY)
    foreign.published_at -= timedelta(minutes=1)
    await store.save(foreign)
    (local,) = await outbox.persist(Refund())

    assert await outbox._sweep(timedelta(0))
    assert not await outbox._sweep(timedelta(0))
    assert seen == ["billing"]
    assert (await store.find_by_id(local.id)).completed_at is not None
    saved = await store.find_by_id(foreign.id)
    assert saved.attempt_count == 0 and saved.claim_token is None


async def test_expired_foreign_dispatch_is_not_charged(make_fake_app, store):
    _app(make_fake_app)
    _worker("billing")
    _configure(store, claim_batch_size=1)
    foreign = _row(_LEGACY)
    await store.save(foreign)
    expired = await store.claim_publication(foreign.id, owner="orders", lease_seconds=-1)

    assert not await outbox._sweep(timedelta(0))
    async with store._open_session() as session:
        row = await session.get(EventPublicationRow, foreign.id)
        assert row.claim_token == expired.claim_token and row.dispatch_started
        assert row.attempt_count == 0 and not row.is_dead_lettered


async def test_worker_with_no_bindings_can_still_select_broker_routes(make_fake_app, store):
    _app(make_fake_app)
    _worker("empty")
    _configure(store)
    await store.save(_row(_LEGACY))
    route = _row(outbox._BROKER_ROUTE_LISTENER_PREFIX + "memory://x")
    await store.save(route)

    (selected,) = await outbox._find_pending(timedelta(0), runtime_ready=True)
    assert selected.id == route.id


def test_doctor_counts_only_unbound_events_for_an_alias(make_fake_app, store):
    _app(make_fake_app, orders=False)
    configure(package="fakeapp", topology="processes", outbox="postgres")
    _configure(store, renamed_listeners={_LEGACY: _BILLING})
    _runtime.ensure_bootstrapped()
    assert _outbox_backlog(_runtime).status == "ok"
    placed = _row(_LEGACY)
    refund = replace(placed, id=uuid4(), event_type=_REFUND)
    asyncio.run(store.save(placed))
    asyncio.run(store.save(refund))
    asyncio.run(store.save(_row(_BILLING)))
    asyncio.run(store.save(_row(outbox._BROKER_ROUTE_LISTENER_PREFIX + "memory://x")))

    assert asyncio.run(outbox.unknown_listeners()) == {_LEGACY: 1, _BILLING: 1}
    check = _outbox_backlog(_runtime)
    assert check.status == "warn"
    for name in (_LEGACY, _BILLING):
        assert any(repr(name) in detail and "event type" in detail for detail in check.details)
    assert all("renamed_listeners" not in detail for detail in check.details)


@pytest.mark.parametrize(
    "strategy,tokenless",
    [("none", False), ("advisory_lock", False), ("lease", False), ("lease", True)],
)
async def test_id_only_store_still_gets_ids_and_rechecks_returned_rows(
    make_fake_app, store, monkeypatch, strategy, tokenless
):
    _app(make_fake_app)
    _worker("billing")
    _configure(store, strategy)
    foreign = _row(_LEGACY)
    await store.save(foreign)
    find, claim = store.find_incomplete, store.claim_batch
    received = []

    async def find_by_id_only(older_than, *, listeners):
        received.append(listeners)
        return await find(older_than, listeners=listeners)

    async def claim_by_id_only(*, owner, batch_size, lease_seconds, older_than, listeners):
        received.append(listeners)
        if tokenless:
            return [foreign]
        return await claim(
            owner=owner,
            batch_size=batch_size,
            lease_seconds=lease_seconds,
            older_than=older_than,
            listeners=listeners,
        )

    monkeypatch.setattr(store, "find_incomplete", find_by_id_only)
    monkeypatch.setattr(store, "claim_batch", claim_by_id_only)
    assert not await outbox._sweep(timedelta(0))
    assert received == [frozenset({_LEGACY, _BILLING})]
    saved = await store.find_by_id(foreign.id)
    assert saved.attempt_count == 0 and saved.claim_token is None


async def test_id_only_counter_keeps_its_positional_argument(make_fake_app, store, monkeypatch):
    _app(make_fake_app)
    configure(package="fakeapp", topology="processes", outbox="postgres")
    _configure(store)
    _runtime.ensure_bootstrapped()

    async def count(known, /):
        assert _BILLING in known
        return {"gone": 2}

    monkeypatch.setattr(store, "count_unknown_listeners", count)
    assert await outbox.unknown_listeners() == {"gone": 2}
