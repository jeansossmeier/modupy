"""Listener identity at the boundary between independently bootstrapped workers."""

from __future__ import annotations

import sys
from dataclasses import replace

import pytest

from modulith import configure
from modulith._consumer import consumer_targets
from modulith._events import event_flows
from modulith._inspect import _event_consumers
from modulith._worker import _bootstrap_worker, _load_worker_modules
from modulith.builtin import outbox
from modulith.runtime import _PUBLISHER_MODULE_HEADER, _runtime
from modulith.serializers import JsonEventSerializer
from tests.test_cross_process import _DELIVERY_PATHS, Store, _deliver, _register_fake_broker

_CONTRACTS = """
from dataclasses import dataclass
from functools import partial
from modulith import event

@event
@dataclass(frozen=True)
class Placed:
    value: object = 1

seen = []
async def notify(event: Placed, *, channel="plain"):
    seen.append(channel)

bound = partial(notify, channel="partial")
"""


def _worker(*names: str) -> None:
    _bootstrap_worker("fakeapp")
    _load_worker_modules("fakeapp", list(names), None)


async def _restart() -> None:
    # The synchronous reset cannot close a worker's brokers on a running loop.
    await _runtime.shutdown()
    _runtime._reset_for_testing()
    for module in list(sys.modules):
        if module == "fakeapp" or module.startswith("fakeapp."):
            del sys.modules[module]


@pytest.mark.parametrize("path", _DELIVERY_PATHS)
@pytest.mark.parametrize("shared", [False, True])
async def test_retry_partial_from_unmarked_mixed_header(make_fake_app, path, shared) -> None:
    register = """
from fakeapp.contracts import bound
from modulith import listener
listener(bound)
"""
    make_fake_app(
        {
            "orders": "import fakeapp.shared" if shared else register + "\nimport fakeapp.shared",
            "billing": "",
            "contracts": _CONTRACTS,
        },
        extra_files={
            "shared.py": (register if shared else "")
            + """
from modulith import listener
from fakeapp.contracts import Placed, seen
@listener
async def audit(event: Placed):
    seen.append("audit")
"""
        },
    )
    _worker("orders", "billing")
    from fakeapp.contracts import Placed, seen

    # Before the marker, a failed partial was omitted but its package remained.
    # In the second case the partial succeeded and audit failed.
    done = "contracts.notify" if shared else "shared.audit"
    headers = {
        "event_type": "fakeapp.contracts.Placed",
        _PUBLISHER_MODULE_HEADER: f"fakeapp.orders,fakeapp.billing,fakeapp.{done}",
    }
    await _deliver(path, "placed", JsonEventSerializer().serialize(Placed()), headers)
    assert seen == (["audit"] if shared else ["partial"])


@pytest.mark.parametrize("path", _DELIVERY_PATHS)
@pytest.mark.parametrize("billing_ran", [False, True])
async def test_old_ack_for_shared_partial_on_an_isolated_worker(
    make_fake_app, path, billing_ran
) -> None:
    make_fake_app(
        {
            "orders": "import fakeapp.shared" if billing_ran else "import fakeapp.other",
            "billing": "import fakeapp.shared",
            "contracts": _CONTRACTS,
        },
        extra_files={
            "shared.py": """
            from fakeapp.contracts import bound
            from modulith import listener
            listener(bound)
        """,
            "other.py": """
            from fakeapp.contracts import notify
            from functools import partial
            from modulith import listener
            listener(partial(notify, channel="other"))
        """,
        },
    )
    _worker("billing")
    from fakeapp.contracts import Placed, seen

    owners = "fakeapp.orders,fakeapp.billing" if billing_ran else "fakeapp.orders"
    headers = {
        "event_type": "fakeapp.contracts.Placed",
        _PUBLISHER_MODULE_HEADER: f"{owners},fakeapp.contracts.notify",
    }
    await _deliver(path, "placed", JsonEventSerializer().serialize(Placed()), headers)
    # The helper's name alone cannot prove billing's binding succeeded.
    assert seen == ([] if billing_ran else ["partial"])


@pytest.mark.parametrize("path", _DELIVERY_PATHS)
async def test_root_listener_names_are_not_packages(make_fake_app, path) -> None:
    make_fake_app(
        {"orders": "", "billing": "", "contracts": _CONTRACTS},
        extra_files={
            "__init__.py": """
            from modulith import listener
            from fakeapp.contracts import Placed, seen
            @listener
            async def audit(event: Placed):
                seen.append("audit")
            @listener
            async def mail(event: Placed):
                seen.append("mail")
        """
        },
    )
    _worker("orders", "billing")
    from fakeapp.contracts import Placed, seen

    headers = {
        "event_type": "fakeapp.contracts.Placed",
        _PUBLISHER_MODULE_HEADER: "fakeapp.orders,fakeapp.billing,fakeapp.audit",
    }
    await _deliver(path, "placed", JsonEventSerializer().serialize(Placed()), headers)
    assert seen == ["mail"]


@pytest.mark.parametrize("discover", [False, True])
async def test_worker_cannot_use_its_legacy_alias_for_another_modules_row(
    make_fake_app, discover
) -> None:
    make_fake_app(
        {
            "contracts": _CONTRACTS,
            "orders": """
                from fakeapp.contracts import Placed, seen
                async def send(event: Placed, *, to="orders"):
                    seen.append(to)
            """,
            "billing": """
                from functools import partial
                from modulith import listener
                from fakeapp.orders import send
                listener(partial(send, to="billing"))
            """,
        },
        extra_files={
            "orders/_manifest.py": "from . import handlers",
            "orders/handlers.py": """
            from modulith import listener
            from . import send
            listener(send)
        """,
        },
    )
    store = Store()
    _worker("orders")
    import fakeapp.contracts as source

    outbox.configure(store, JsonEventSerializer(), start_loop=False)
    (row,) = await outbox.persist(source.Placed())
    assert row.listener == "fakeapp.orders.send"
    await _restart()
    if discover:
        configure(package="fakeapp")
        _runtime.ensure_bootstrapped()
        _runtime.host_module("fakeapp.billing")
    else:
        _worker("billing")
    import fakeapp.contracts as other

    outbox.configure(store, JsonEventSerializer(), start_loop=False)
    assert ("fakeapp.orders._manifest" in sys.modules) is discover
    assert outbox._foreign_to_this_worker(row.listener)
    with pytest.raises(LookupError):
        outbox._resolve_listener(row, other.Placed())
    # An old acknowledgment from billing still uses the defining function's id.
    assert _runtime.event_bus
    local = _runtime.local_listeners(_runtime.event_bus.listeners_for(other.Placed))
    assert len(local) == 1
    assert _runtime._remaining_listeners(local, {"fakeapp.billing", "fakeapp.orders.send"}) == []
    # This worker can still dispatch its own scoped row.
    billing_id = "fakeapp.billing:fakeapp.orders.send"
    assert not outbox._foreign_to_this_worker(billing_id)
    await outbox._dispatch_publication(replace(row, listener=billing_id))
    assert other.seen == ["billing"]


@pytest.mark.parametrize("worker", [False, True])
async def test_imported_listener_in_manifest(make_fake_app, worker) -> None:
    make_fake_app(
        {
            "contracts": _CONTRACTS,
            "orders": """
            from modulith import listener
            from fakeapp.contracts import notify
            listener(notify)
        """,
        },
        extra_files={
            "orders/_manifest.py": """
            from modulith import declare_module
            from . import notify
            declare_module(listeners=[notify])
        """
        },
    )
    if worker:
        _worker("orders")
    else:
        configure(package="fakeapp")
        _runtime.ensure_bootstrapped()
    from fakeapp.contracts import Placed, seen

    assert _runtime.event_bus is not None
    await _runtime.event_bus.publish(Placed())
    assert seen == ["plain"]


@pytest.mark.parametrize("helper", ["bound", "notify"])
@pytest.mark.parametrize("order", [("orders", "billing"), ("billing", "orders")])
async def test_reusing_a_helper_keeps_each_binding_and_targets(
    make_fake_app, helper, order
) -> None:
    make_fake_app(
        {
            "contracts": _CONTRACTS,
            **{
                name: f"""
            from fakeapp.contracts import {helper}
            from modulith import listener
            listener(broker_targets=["testbroker:{name}"])({helper})
        """
                for name in order
            },
        }
    )
    configure(package="fakeapp", broker="testbroker", subscription_source="listener")
    _worker(*order)
    from fakeapp.contracts import Placed, seen

    bus = _runtime.event_bus
    cfg = _runtime.config
    assert bus and cfg
    for name in order:
        package = f"fakeapp.{name}"
        local = _runtime.module_bus(bus, package)
        (handler,) = local.listeners_for(Placed)
        assert outbox._listener_id(handler) == f"{package}:fakeapp.contracts.notify"
        assert set(consumer_targets(local, cfg, name)) == {"fakeapp.contracts.Placed", name}
        await handler(Placed())
    assert seen == (["plain"] if helper == "notify" else ["partial"]) * 2


async def test_bare_partial_keeps_its_identity_when_a_sibling_adds_targets(make_fake_app) -> None:
    make_fake_app(
        {
            "contracts": _CONTRACTS,
            "orders": """
                from fakeapp.contracts import bound
                from modulith import listener
                listener(bound)
            """,
            "billing": """
                from fakeapp.contracts import bound
                from modulith import listener
                listener(broker_targets=["testbroker:billing"])(bound)
            """,
        }
    )
    configure(package="fakeapp", broker="testbroker", subscription_source="listener")
    _worker("orders", "billing")
    from fakeapp.contracts import Placed, bound, seen

    bus = _runtime.event_bus
    cfg = _runtime.config
    assert bus and cfg
    orders = _runtime.module_bus(bus, "fakeapp.orders")
    billing = _runtime.module_bus(bus, "fakeapp.billing")
    (first,) = orders.listeners_for(Placed)
    (second,) = billing.listeners_for(Placed)
    assert first is bound and second is not first
    assert set(consumer_targets(orders, cfg, "orders")) == {"fakeapp.contracts.Placed"}
    assert set(consumer_targets(billing, cfg, "billing")) == {"fakeapp.contracts.Placed", "billing"}
    assert outbox._listener_id(first) == "fakeapp.orders:fakeapp.contracts.notify"
    assert outbox._listener_id(second) == "fakeapp.billing:fakeapp.contracts.notify"
    await first(Placed())
    await second(Placed())
    assert seen == ["partial", "partial"]


@pytest.mark.parametrize("method", [False, True])
async def test_shared_instance_is_one_registration_across_workers(make_fake_app, method) -> None:
    make_fake_app(
        {
            "contracts": _CONTRACTS,
            "orders": "import fakeapp.shared",
            "billing": "import fakeapp.shared",
        },
        extra_files={
            "shared.py": """
            from modulith import listener
            from fakeapp.contracts import Placed, seen
            class Service:
                async def send(self, event: Placed):
                    seen.append("sent")
                __call__ = send
            listener(Service()"""
            + (".send" if method else "")
            + ")"
        },
    )
    _worker("orders")
    import fakeapp.contracts as source

    name = _runtime.publisher_modules(event_type=source.Placed)
    assert name
    payload = JsonEventSerializer().serialize(source.Placed())
    await _restart()
    _worker("billing")
    import fakeapp.contracts as other

    await _deliver(
        "polling-json-headers",
        "placed",
        payload,
        {"event_type": "fakeapp.contracts.Placed", _PUBLISHER_MODULE_HEADER: name},
    )
    assert other.seen == []
    await _deliver(
        "polling-json-headers", "placed", payload, {"event_type": "fakeapp.contracts.Placed"}
    )
    assert other.seen == ["sent"]


async def test_local_partial_does_not_require_broker_serialization(make_fake_app) -> None:
    make_fake_app(
        {
            "orders": """
        from fakeapp.contracts import bound
        from modulith import listener
        listener(bound)
    """,
            "billing": "",
            "contracts": _CONTRACTS,
        }
    )
    configure(package="fakeapp", topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    broker = _register_fake_broker("testbroker")
    from fakeapp.contracts import Placed, seen

    consumers = _event_consumers(_runtime, ["billing", "orders"])
    assert consumers == {"fakeapp.contracts.Placed": ["orders"]}
    _runtime.host_module(
        "fakeapp.orders", remote_event_types=[k for k, v in consumers.items() if "billing" in v]
    )
    await _runtime.publish(Placed(object()))
    assert seen == ["partial"] and broker.published == []


@pytest.mark.parametrize("helper", ["bound", "notify"])
def test_inventory_reports_both_registration_sites(make_fake_app, helper) -> None:
    register = f"from fakeapp.contracts import {helper}\nfrom modulith import listener\nlistener({helper})\n"
    make_fake_app({"orders": register, "billing": register, "contracts": _CONTRACTS})
    configure(package="fakeapp")
    _runtime.ensure_bootstrapped()
    (flow,) = event_flows(_runtime.modules, "contracts")
    assert [(s.module, s.function, s.location) for s in flow.listeners] == [
        (name, "notify", f"fakeapp/{name}/__init__.py:3") for name in ("billing", "orders")
    ]


def test_wrapped_listener_does_not_consume_another_modules_binding(make_fake_app) -> None:
    make_fake_app(
        {
            "contracts": _CONTRACTS,
            "billing": """
                from fakeapp.contracts import notify
                from modulith import listener
                listener(notify)
            """,
            "orders": """
                from fakeapp.contracts import Placed
                from modulith import listener
                def logged(fn):
                    async def wrapper(event: Placed):
                        return await fn(event)
                    return wrapper
                @listener
                @logged
                async def send(event: Placed): pass
            """,
        }
    )
    configure(package="fakeapp")
    _runtime.ensure_bootstrapped()
    (flow,) = event_flows(_runtime.modules, "contracts")
    assert [(s.module, s.function) for s in flow.listeners] == [
        ("billing", "notify"),
        ("orders", "send"),
    ]
