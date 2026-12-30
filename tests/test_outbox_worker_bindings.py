"""Stored listener ids must survive restarts and independent module imports."""

from __future__ import annotations

import asyncio
import json
import subprocess
import sys
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool
from typer.testing import CliRunner

from modulith import ConfigurationError, EventPublication, configure
from modulith.adapters.postgres_outbox import Base, PostgresPublicationStore
from modulith.builtin import outbox
from modulith.cli import app
from modulith.doctor import _outbox_backlog
from modulith.runtime import _runtime
from modulith.serializers import JsonEventSerializer
from tests.test_outbox_fixes import _stub_advisory_lock
from tests.test_registration_routing import _CONTRACTS, _restart, _worker

_ORDERS = """
from fakeapp.contracts import Placed, seen
async def send(event: Placed, *, channel="orders"):
    seen.append(channel)
"""
_MANIFEST = """
from modulith import listener
from . import send
listener(send)
"""
_BILLING = """
from functools import partial
from fakeapp.orders import send
from modulith import listener
listener(partial(send, channel="billing"))
"""
_OLD = "fakeapp.orders.send"
_NEW = "fakeapp.billing:fakeapp.orders.send"

_PROCESS = """
import asyncio, json, sys
from datetime import timedelta
sys.path.insert(0, sys.argv[1])
from modulith._worker import _bootstrap_worker, _load_worker_modules
from modulith.adapters.postgres_outbox import Base, PostgresPublicationStore
from modulith.builtin import outbox
from modulith.serializers import JsonEventSerializer
from sqlalchemy.ext.asyncio import create_async_engine

_bootstrap_worker("fakeapp")
_load_worker_modules("fakeapp", [sys.argv[2]])
from fakeapp.contracts import Placed, seen

async def run():
    engine = create_async_engine("sqlite+aiosqlite:///root.db")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    store = PostgresPublicationStore(engine)
    outbox.configure(store, JsonEventSerializer(allowed_event_types=[Placed]), start_loop=False)
    if sys.argv[3] == "persist":
        row, = await outbox.persist(Placed())
        print(json.dumps(row.listener))
    else:
        await outbox._sweep(timedelta(0))
        print(json.dumps([seen, await store.count_completed()]))
    await store.dispose()
    await engine.dispose()
asyncio.run(run())
"""


@pytest.mark.parametrize("first,second", [("orders", "billing"), ("billing", "orders")])
def test_root_partial_is_delivered_once_across_worker_processes(make_fake_app, first, second):
    make_fake_app(
        {"contracts": _CONTRACTS, "orders": _ORDERS, "billing": ""},
        extra_files={
            "__init__.py": _BILLING.replace('"billing"', '"root"'),
            "orders/_manifest.py": _MANIFEST,
        },
    )

    def worker(name, action):
        result = subprocess.run(
            [
                sys.executable,
                "-c",
                _PROCESS,
                str(Path(__file__).resolve().parents[1]),
                name,
                action,
            ],
            check=True,
            capture_output=True,
            text=True,
            timeout=45,
        )
        return json.loads(result.stdout.splitlines()[-1])

    assert worker("billing", "persist") == "fakeapp:fakeapp.orders.send"
    assert worker(first, "sweep") == [["root"], 1]
    assert worker(second, "sweep") == [[], 1]


def _row(listener, **kwargs):
    return EventPublication(
        id=uuid4(),
        event_type="fakeapp.contracts.Placed",
        payload=b'{"value": 1}',
        listener=listener,
        published_at=datetime.now(UTC),
        **kwargs,
    )


@pytest.fixture
async def store(tmp_path):
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'rows.db'}", poolclass=NullPool)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    storage = PostgresPublicationStore(engine, dead_letter_after_attempts=1)
    try:
        yield storage
    finally:
        await storage.dispose()
        await engine.dispose()


def _configure(store, strategy="lease", **kwargs):
    if strategy == "advisory_lock":
        _stub_advisory_lock(store)
    serializer = JsonEventSerializer(
        allowed_event_types=["fakeapp.contracts.Placed", "fakeapp.contracts.Refund"]
    )
    outbox.configure(store, serializer, start_loop=False, claim_strategy=strategy, **kwargs)


async def test_after_module_hook_cannot_persist_a_siblings_plain_listener_id(make_fake_app, store):
    from functools import partial

    from modulith import hookimpl, listener

    class BillingPlugin:
        @hookimpl
        def modulith_after_module_load(self, module):
            if module.name == "billing":
                from fakeapp.orders import send

                listener(partial(send, channel="billing"))

    make_fake_app(
        {"contracts": _CONTRACTS, "orders": _ORDERS, "billing": ""},
        extra_files={"orders/_manifest.py": _MANIFEST},
    )
    _runtime._extra_plugins.append(BillingPlugin())
    _worker("billing")
    import fakeapp.contracts as billing

    _configure(store)
    (row,) = await outbox.persist(billing.Placed())
    assert row.listener == _NEW
    await _restart()
    _runtime._extra_plugins.append(BillingPlugin())
    _worker("orders")
    import fakeapp.contracts as orders

    _configure(store)
    await outbox._sweep(timedelta(0))
    assert orders.seen == []
    assert await store.count_completed() == 0
    await _restart()
    _runtime._extra_plugins.append(BillingPlugin())
    _worker("billing")
    import fakeapp.contracts as restarted

    _configure(store)
    await outbox._sweep(timedelta(0))
    assert restarted.seen == ["billing"]
    assert await store.count_completed() == 1


async def test_colliding_current_ids_reject_persistence_and_delivery(make_fake_app, store):
    make_fake_app(
        {
            "contracts": _CONTRACTS,
            "orders": """
                from fakeapp.contracts import notify
                from functools import partial
                from modulith import listener
                listener(partial(notify, channel="one"))
                listener(partial(notify, channel="two"))
            """,
        }
    )
    _worker("orders")
    from fakeapp.contracts import Placed, seen

    _configure(store)
    with pytest.raises(ConfigurationError, match="share the outbox listener id"):
        await outbox.persist(Placed())
    row = _row("fakeapp.orders:fakeapp.contracts.notify")
    with pytest.raises(LookupError, match="more than one"):
        outbox._resolve_listener(row, Placed())
    await store.save(row)
    assert await outbox.force_retry(row.id) == "held"
    assert seen == []


async def test_direct_dispatch_returns_a_foreign_claim_without_spending_an_attempt(
    make_fake_app, store
):
    make_fake_app(
        {"contracts": _CONTRACTS, "orders": _ORDERS, "billing": _BILLING},
        extra_files={"orders/_manifest.py": _MANIFEST},
    )
    _worker("orders")
    import fakeapp.contracts as orders

    _configure(store)
    await store.save(_row(_NEW))
    (row,) = await store.claim_batch(
        owner="orders", batch_size=1, lease_seconds=60, older_than=timedelta(0)
    )
    assert row.claim_token
    await outbox._dispatch_publication(row)
    assert orders.seen == []
    (peer,) = await store.claim_batch(
        owner="billing", batch_size=1, lease_seconds=60, older_than=timedelta(0)
    )
    assert peer.id == row.id and peer.claim_token != row.claim_token
    assert peer.attempt_count == 0


@pytest.mark.parametrize("strategy", ["none", "advisory_lock", "lease"])
async def test_foreign_retries_preserve_live_and_dead_rows(make_fake_app, store, strategy):
    make_fake_app(
        {"contracts": _CONTRACTS, "orders": _ORDERS, "billing": _BILLING},
        extra_files={"orders/_manifest.py": _MANIFEST},
    )
    _worker("orders")
    import fakeapp.contracts as orders

    _configure(store, strategy)
    (live,) = await outbox.persist(orders.Placed())
    dead = replace(live, id=uuid4(), attempt_count=1, last_error="original")
    await store.save(dead)
    await _restart()
    _worker("billing")
    import fakeapp.contracts as billing

    _configure(store, strategy)
    assert await outbox.force_retry(live.id) == "held"
    assert await outbox.force_retry(dead.id) == "held"
    assert await outbox.retry_all_dead_lettered() == 0
    assert billing.seen == []
    saved = await store.find_by_id(live.id)
    assert saved.attempt_count == 0 and saved.claim_token is None
    saved = await store.find_by_id(dead.id)
    assert saved.is_dead_lettered and saved.last_error == "original" and saved.attempt_count == 1
    await _restart()
    _worker("orders")
    import fakeapp.contracts as owner

    _configure(store, strategy)
    await outbox._sweep(timedelta(0))
    assert owner.seen == ["orders"]
    assert await outbox.retry_all_dead_lettered() == 1
    assert owner.seen == ["orders", "orders"]


@pytest.mark.parametrize("strategy", ["none", "advisory_lock", "lease"])
async def test_legacy_alias_only_accepts_the_event_bound_by_this_worker(
    make_fake_app, store, strategy
):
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
            """,
            "billing": """
                from functools import partial
                from modulith import listener
                from fakeapp.contracts import Placed, send
                listener(partial(send, Placed(), channel="billing"))
            """,
        }
    )
    _worker("billing")
    import fakeapp.contracts as billing

    _configure(store, strategy)
    row = _row("fakeapp.contracts.send")
    await store.save(row)
    assert await outbox.force_retry(row.id) == "held"
    await outbox._dispatch_publication(row)
    assert row.attempt_count == 0
    for _ in range(2):
        await outbox._sweep(timedelta(0))
        saved = await store.find_by_id(row.id)
        assert saved.attempt_count == 0 and saved.claim_token is None
    assert billing.seen == []
    await _restart()
    _worker("orders")
    import fakeapp.contracts as orders

    _configure(store, strategy)
    await outbox._sweep(timedelta(0))
    assert orders.seen == ["orders"]
    assert await store.count_completed() == 1


async def test_unknown_event_for_current_local_id_still_fails_closed(make_fake_app, store):
    make_fake_app(
        {"contracts": _CONTRACTS, "orders": _ORDERS},
        extra_files={"orders/_manifest.py": _MANIFEST},
    )
    _worker("orders")
    _configure(store)
    row = replace(_row(_OLD), event_type="fakeapp.contracts.Removed")
    await store.save(row)
    await outbox._sweep(timedelta(0))
    saved = await store.find_by_id(row.id)
    assert saved.attempt_count == 1 and saved.is_dead_lettered
    assert "not a registered event type" in saved.last_error


def test_worker_before_bootstrap_leaves_listener_rows_for_their_owner():
    _runtime.host_module("fakeapp.orders")
    assert _runtime.event_bus is None
    assert outbox._foreign_to_this_worker(_OLD, "fakeapp.contracts.Placed")


def test_status_recognizes_a_legacy_name_when_both_bindings_share_one_worker(make_fake_app):
    make_fake_app({"contracts": _CONTRACTS, "orders": _ORDERS, "billing": _BILLING, "other": ""})
    configure(package="fakeapp", topology="processes", own_process=["other"])
    _runtime.ensure_bootstrapped()
    from fakeapp.contracts import Placed

    handlers = outbox._listener_bindings(Placed, for_workers=True)
    assert handlers[_OLD] is handlers[_NEW]


def test_repeated_subscriptions_of_the_same_function_resolve_to_its_binding(make_fake_app):
    make_fake_app(
        {
            "contracts": _CONTRACTS,
            "orders": _ORDERS
            + """
from modulith import listener
listener(broker_targets=["testbroker:one"])(send)
listener(broker_targets=["testbroker:two"])(send)
""",
        }
    )
    configure(package="fakeapp", broker="testbroker", subscription_source="listener")
    _worker("orders")
    from fakeapp.contracts import Placed
    from fakeapp.orders import send

    handler = outbox._resolve_listener(_row(_OLD), Placed())
    assert getattr(handler, "__modulith_sync_wrapped__", handler) is send


def test_status_and_doctor_report_an_alias_isolated_workers_cannot_claim(make_fake_app, store):
    make_fake_app({"contracts": _CONTRACTS, "orders": _ORDERS, "billing": _BILLING})
    configure(package="fakeapp", topology="processes", outbox="postgres")
    _configure(store)
    _runtime.ensure_bootstrapped()
    asyncio.run(store.save(_row(_OLD)))
    assert asyncio.run(outbox.unknown_listeners()) == {_OLD: 1}
    check = _outbox_backlog(_runtime)
    assert check.status == "warn"
    assert any(_NEW in line and "renamed_listeners" in line for line in check.details)
    result = CliRunner().invoke(app, ["outbox", "status"])
    assert result.exit_code == 0, result.output
    assert f"{_OLD}: 1" in result.output
    assert f'renamed_listeners = {{ "{_OLD}" = "{_NEW}" }}' in result.output
    _configure(store, renamed_listeners={_OLD: _NEW})
    assert asyncio.run(outbox.unknown_listeners()) == {}
    asyncio.run(_restart())
    _worker("billing")
    from fakeapp.contracts import seen

    _configure(store, renamed_listeners={_OLD: _NEW})
    asyncio.run(outbox._sweep(timedelta(0)))
    assert seen == ["billing"]
