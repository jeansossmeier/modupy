"""Cross-process event routing (process-per-module topology).

In single-process topology, ``publish()`` dispatches in-memory. In
``topology="processes"``, an event with NO local listener is a cross-module
event: the runtime serializes it and routes it to the configured broker (so a
worker in another process can consume it). An event WITH a local listener stays
in-process. These tests drive that decision with a fake broker registered into
the runtime's broker registry — no real broker required.
"""

from __future__ import annotations

import asyncio
import json
from datetime import timedelta
from uuid import UUID

import pytest

from modulith import EventPublication, configure
from modulith._consumer import consumer_targets
from modulith.builtin import outbox
from modulith.runtime import _PUBLISHER_MODULE_HEADER, _runtime
from modulith.serializers import JsonEventSerializer
from tests.test_broker_consumer import FakePollingBroker, _make_polling_consumer
from tests.test_consumer import FakeConsumerBroker
from tests.test_consumer import _make_consumer as _make_redis_consumer


class FakeBroker:
    """Records publishes; satisfies the Broker protocol (publish + close)."""

    def __init__(self) -> None:
        self.published: list[tuple[str, bytes, dict[str, str] | None]] = []
        self.closed = False

    async def publish(
        self, target: str, payload: bytes, headers: dict[str, str] | None = None
    ) -> None:
        self.published.append((target, payload, headers))

    async def close(self) -> None:
        self.closed = True


class Store:
    """Minimal PublicationStore used to activate the transactional path."""

    def __init__(self) -> None:
        self.saved: list[EventPublication] = []

    async def save(self, publication: EventPublication) -> None:
        self.saved.append(publication)

    async def mark_complete(self, publication_id: UUID) -> None:
        pass

    async def find_incomplete(self, older_than: timedelta) -> list[EventPublication]:
        return []

    async def archive(self, publication_id: UUID) -> None:
        pass

    async def delete(self, publication_id: UUID) -> None:
        pass


class Session:
    """Only the outbox context binding matters for this runtime test."""

    def __init__(self) -> None:
        self.info: dict[str, object] = {}


def _register_fake_broker(scheme: str) -> FakeBroker:
    fake = FakeBroker()
    registry = _runtime.broker_registry
    assert registry is not None  # bootstrapped
    registry.register(scheme, fake)
    return fake


async def test_event_without_local_listener_routes_to_broker(make_fake_app) -> None:
    make_fake_app(
        {
            "orders": """
                from dataclasses import dataclass
                from modulith import event, publish

                @event
                @dataclass(frozen=True)
                class OrderPlaced:
                    order_id: str

                async def place(order_id: str) -> None:
                    await publish(OrderPlaced(order_id=order_id))
            """
        }
    )
    configure(package="fakeapp", topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    fake = _register_fake_broker("testbroker")

    import fakeapp.orders as orders

    await orders.place("o-1")

    assert len(fake.published) == 1
    # The registry strips the scheme (brokers.py: scheme:destination) and hands
    # the broker the destination — the FULLY-QUALIFIED event name (module +
    # qualname), matching the event_type header. Bare qualname would collide
    # across modules that share a class name (e.g. orders.Created vs
    # billing.Created → one stream).
    destination, payload, headers = fake.published[0]
    assert destination == "fakeapp.orders.OrderPlaced"
    assert b"o-1" in payload
    # The fully-qualified event type rides in headers so a consumer in another
    # process can resolve the class to deserialize.
    assert headers is not None
    assert headers["event_type"] == "fakeapp.orders.OrderPlaced"


async def test_transactional_event_without_local_listener_still_routes_to_broker(
    make_fake_app,
) -> None:
    """The durable local-listener outbox must not swallow remote-only events.

    This test used to assert the broker received
    the payload synchronously inside publish() — i.e. BEFORE the business
    transaction committed, which a rollback could not un-send. The fixed
    contract is commit-gated: publish() persists a broker-route publication
    row in the bound session (atomic with the business work) and the
    after-commit dispatch delivers it to the broker.
    """
    make_fake_app(
        {
            "orders": """
                from dataclasses import dataclass
                from modulith import event, publish

                @event
                @dataclass(frozen=True)
                class OrderPlaced:
                    order_id: str

                async def place(order_id: str) -> None:
                    await publish(OrderPlaced(order_id=order_id))
            """
        }
    )
    store = Store()
    outbox.configure(store, JsonEventSerializer(), start_loop=False)
    configure(package="fakeapp", topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    fake = _register_fake_broker("testbroker")

    import fakeapp.orders as orders

    token = outbox._current_session.set(Session())
    try:
        await orders.place("o-tx")
    finally:
        outbox._current_session.reset(token)

    # Commit-gated: nothing on the wire at publish() time — a rollback could
    # not un-send a broker message, so the send must wait for the commit.
    assert fake.published == []
    # No local listeners, so the only row is the deferred broker route,
    # enlisted in the bound session (atomic with the business transaction).
    assert len(store.saved) == 1
    route = store.saved[0]
    assert route.listener is not None
    assert route.listener.startswith(outbox._BROKER_ROUTE_LISTENER_PREFIX)

    # After-commit dispatch (driven by the adapter's after_commit hook).
    await outbox._dispatch_publication(route)

    assert len(fake.published) == 1
    destination, payload, headers = fake.published[0]
    assert destination == "fakeapp.orders.OrderPlaced"
    assert b"o-tx" in payload
    assert headers is not None
    assert headers["event_type"] == "fakeapp.orders.OrderPlaced"


async def test_event_with_local_listener_stays_in_process(make_fake_app) -> None:
    make_fake_app(
        {
            "orders": """
                from dataclasses import dataclass
                from modulith import event, listener, publish

                @event
                @dataclass(frozen=True)
                class OrderPlaced:
                    order_id: str

                seen = []

                @listener
                async def on_placed(evt: OrderPlaced) -> None:
                    seen.append(evt)

                async def place(order_id: str) -> None:
                    await publish(OrderPlaced(order_id=order_id))
            """
        }
    )
    configure(package="fakeapp", topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    fake = _register_fake_broker("testbroker")

    import fakeapp.orders as orders

    await orders.place("o-2")

    assert len(orders.seen) == 1  # dispatched locally
    assert fake.published == []  # NOT routed to broker


async def test_single_topology_never_routes_to_broker(make_fake_app) -> None:
    make_fake_app(
        {
            "orders": """
                from dataclasses import dataclass
                from modulith import event, publish

                @event
                @dataclass(frozen=True)
                class OrderPlaced:
                    order_id: str

                async def place(order_id: str) -> None:
                    await publish(OrderPlaced(order_id=order_id))
            """
        }
    )
    configure(package="fakeapp", topology="single", broker="testbroker")
    _runtime.ensure_bootstrapped()
    fake = _register_fake_broker("testbroker")

    import fakeapp.orders as orders

    await orders.place("o-3")  # no local listener, but single topology

    assert fake.published == []


# ---------------------------------------------------------------------------
# @externalized + dynamic routing (resolve_event_target hook)
# ---------------------------------------------------------------------------


async def test_externalized_event_with_local_listener_also_routes_to_broker(make_fake_app) -> None:
    """An @externalized event fans out: dispatched locally AND sent to the broker.

    Regression (#20/#22): routing used to fire only when there was NO local
    listener, so a fan-out event consumed both locally and cross-process
    silently lost its remote deliveries. @externalized now forces broker
    routing independent of local-listener presence.
    """
    make_fake_app(
        {
            "orders": """
                from dataclasses import dataclass
                from modulith import event, externalized, listener, publish

                @externalized
                @event
                @dataclass(frozen=True)
                class OrderPlaced:
                    order_id: str

                seen = []

                @listener
                async def on_placed(evt: OrderPlaced) -> None:
                    seen.append(evt)

                async def place(order_id: str) -> None:
                    await publish(OrderPlaced(order_id=order_id))
            """
        }
    )
    configure(package="fakeapp", topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    fake = _register_fake_broker("testbroker")

    import fakeapp.orders as orders

    await orders.place("o-9")

    assert len(orders.seen) == 1  # dispatched locally
    assert len(fake.published) == 1  # AND routed to the broker (fan-out)
    destination, _, _ = fake.published[0]
    assert destination == "fakeapp.orders.OrderPlaced"


_EXTERNALIZED_ORDERS = """
    from dataclasses import dataclass
    from modulith import event, externalized, listener, publish

    @externalized
    @event
    @dataclass(frozen=True)
    class OrderPlaced:
        order_id: str

    @listener
    async def on_placed(evt: OrderPlaced) -> None:
        pass

    async def place(order_id: str) -> None:
        await publish(OrderPlaced(order_id=order_id))
"""


async def test_direct_broker_send_names_the_publishing_module_in_a_header(make_fake_app) -> None:
    make_fake_app({"orders": _EXTERNALIZED_ORDERS})
    configure(package="fakeapp", topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    _runtime.host_module("fakeapp.orders")
    fake = _register_fake_broker("testbroker")

    import fakeapp.orders as orders

    await orders.place("o-1")

    assert [headers for _, _, headers in fake.published] == [
        {"event_type": "fakeapp.orders.OrderPlaced", _PUBLISHER_MODULE_HEADER: "fakeapp.orders"}
    ]


async def test_direct_broker_send_outside_any_module_carries_no_publisher_header(
    make_fake_app,
) -> None:
    make_fake_app({"orders": _EXTERNALIZED_ORDERS})
    configure(package="fakeapp", topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    fake = _register_fake_broker("testbroker")

    import fakeapp.orders as orders

    await orders.place("o-1")

    assert [headers for _, _, headers in fake.published] == [
        {"event_type": "fakeapp.orders.OrderPlaced"}
    ]


async def _publish_in_transaction(orders, store: Store) -> EventPublication:
    """Publish inside a bound session; return the broker-route row."""
    token = outbox._current_session.set(Session())
    try:
        await orders.place("o-tx")
    finally:
        outbox._current_session.reset(token)
    (route,) = [
        p
        for p in store.saved
        if (p.listener or "").startswith(outbox._BROKER_ROUTE_LISTENER_PREFIX)
    ]
    return route


async def test_outbox_broker_route_names_the_publishing_module_in_a_header(make_fake_app) -> None:
    make_fake_app({"orders": _EXTERNALIZED_ORDERS})
    store = Store()
    outbox.configure(store, JsonEventSerializer(), start_loop=False)
    configure(package="fakeapp", topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    _runtime.host_module("fakeapp.orders")
    fake = _register_fake_broker("testbroker")

    import fakeapp.orders as orders

    route = await _publish_in_transaction(orders, store)
    await outbox._dispatch_publication(route)

    assert [headers for _, _, headers in fake.published] == [
        {
            "event_type": "fakeapp.orders.OrderPlaced",
            "publication_id": str(route.id),
            _PUBLISHER_MODULE_HEADER: "fakeapp.orders",
        }
    ]


async def test_outbox_broker_route_keeps_the_publisher_when_a_sibling_worker_sends_it(
    make_fake_app,
) -> None:
    """Any worker may send a broker-route row, so the stamp lives in the row."""
    make_fake_app({"orders": _EXTERNALIZED_ORDERS})
    store = Store()
    outbox.configure(store, JsonEventSerializer(), start_loop=False)
    configure(package="fakeapp", topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    _runtime.host_module("fakeapp.orders")
    fake = _register_fake_broker("testbroker")

    import fakeapp.orders as orders

    route = await _publish_in_transaction(orders, store)
    _runtime.host_module("fakeapp.billing")
    await outbox._dispatch_publication(route)

    (_, _, headers) = fake.published[0]
    assert headers is not None
    assert headers[_PUBLISHER_MODULE_HEADER] == "fakeapp.orders"


async def test_outbox_broker_route_outside_any_module_carries_no_publisher_header(
    make_fake_app,
) -> None:
    make_fake_app({"orders": _EXTERNALIZED_ORDERS})
    store = Store()
    outbox.configure(store, JsonEventSerializer(), start_loop=False)
    configure(package="fakeapp", topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    fake = _register_fake_broker("testbroker")

    import fakeapp.orders as orders

    route = await _publish_in_transaction(orders, store)
    await outbox._dispatch_publication(route)

    assert [headers for _, _, headers in fake.published] == [
        {"event_type": "fakeapp.orders.OrderPlaced", "publication_id": str(route.id)}
    ]


_TWO_LISTENER_APP = {
    "orders": """
        from dataclasses import dataclass
        from modulith import event, externalized, listener, publish

        @externalized
        @event
        @dataclass(frozen=True)
        class OrderPlaced:
            order_id: str

        seen = []

        @listener
        async def on_placed(evt: OrderPlaced) -> None:
            seen.append(evt.order_id)

        async def place(order_id: str) -> None:
            await publish(OrderPlaced(order_id=order_id))
    """,
    "billing": """
        from modulith import listener
        from fakeapp.orders import OrderPlaced

        seen = []

        @listener
        async def bill(evt: OrderPlaced) -> None:
            seen.append(evt.order_id)
    """,
}

_DELIVERY_PATHS = ["redis", "polling-json-headers", "polling-dict-headers"]


async def _deliver(path: str, target: str, payload: bytes, headers: dict[str, str]) -> None:
    """Hand one broker message to the consumer that serves ``path``."""
    bus = _runtime.event_bus
    assert bus is not None  # bootstrapped
    if path == "redis":
        redis_fields = {b"data": payload}
        redis_fields.update({f"h:{k}".encode(): v.encode() for k, v in headers.items()})
        redis_consumer = _make_redis_consumer(FakeConsumerBroker(), bus, targets=[target])
        await redis_consumer._dispatch_one(target, b"1-0", redis_fields)
        return
    polling_consumer = _make_polling_consumer(
        FakePollingBroker(), poll_interval_s=1.0, max_attempts=3, idle_wait=asyncio.sleep, bus=bus
    )
    await polling_consumer._dispatch_one(
        {
            "id": "row-1",
            "target": target,
            "event_type": headers["event_type"],
            "payload": payload,
            "headers": json.dumps(headers) if path == "polling-json-headers" else dict(headers),
        }
    )


@pytest.mark.parametrize("path", _DELIVERY_PATHS)
async def test_externalized_event_does_not_rerun_the_publishers_own_listener(
    make_fake_app, path: str
) -> None:
    """The publisher's worker ran its own listener at publish; its consumer must not repeat it."""
    make_fake_app(_TWO_LISTENER_APP)
    configure(package="fakeapp", topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    _runtime.host_module("fakeapp.orders")
    fake = _register_fake_broker("testbroker")

    import fakeapp.orders as orders

    await orders.place("o-1")
    assert orders.seen == ["o-1"]
    ((target, payload, headers),) = fake.published
    assert headers is not None

    await _deliver(path, target, payload, headers)

    assert orders.seen == ["o-1"]


@pytest.mark.parametrize("path", _DELIVERY_PATHS)
async def test_delivery_without_a_publisher_header_runs_every_listener(
    make_fake_app, path: str
) -> None:
    """An unhosted publisher or a message sent before the header existed names no module."""
    make_fake_app(_TWO_LISTENER_APP)
    configure(package="fakeapp", topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    _runtime.host_module("fakeapp.orders")
    fake = _register_fake_broker("testbroker")

    import fakeapp.orders as orders

    await orders.place("o-1")
    ((target, payload, headers),) = fake.published
    assert headers is not None
    unstamped = {k: v for k, v in headers.items() if k != _PUBLISHER_MODULE_HEADER}

    await _deliver(path, target, payload, unstamped)

    assert orders.seen == ["o-1", "o-1"]


@pytest.mark.parametrize("path", _DELIVERY_PATHS)
async def test_sibling_replica_of_the_publisher_module_skips_its_own_listeners(
    make_fake_app, path: str
) -> None:
    """The header names the module, so a replica that never published skips too."""
    make_fake_app(_TWO_LISTENER_APP)
    configure(package="fakeapp", topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    _runtime.host_module("fakeapp.orders")
    fake = _register_fake_broker("testbroker")

    import fakeapp.orders as orders

    await orders.place("o-1")
    ((target, payload, headers),) = fake.published
    assert headers is not None
    orders.seen.clear()  # a replica's process has no record of the publisher's run

    await _deliver(path, target, payload, headers)

    assert orders.seen == []


@pytest.mark.parametrize("path", _DELIVERY_PATHS)
async def test_listeners_of_other_modules_still_run_from_the_broker_copy(
    make_fake_app, path: str
) -> None:
    """Only the publishing module's listeners are skipped; a process owning both runs the rest."""
    make_fake_app(_TWO_LISTENER_APP)
    configure(package="fakeapp", topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    fake = _register_fake_broker("testbroker")

    import fakeapp.billing as billing
    import fakeapp.orders as orders

    _runtime.host_module("fakeapp.orders")
    await orders.place("o-1")
    ((target, payload, headers),) = fake.published
    assert headers is not None
    orders.seen.clear()
    _runtime._hosted_module = None  # a consumer process owning both modules' listeners

    await _deliver(path, target, payload, headers)

    assert (orders.seen, billing.seen) == ([], ["o-1"])


_LISTENING_PUBLISHER_APP = {
    name: source.replace("@externalized\n        ", "").replace("event, externalized,", "event,")
    for name, source in _TWO_LISTENER_APP.items()
}


@pytest.mark.parametrize(
    ("remote", "sent"),
    [(None, 1), (("fakeapp.orders.OrderPlaced",), 1), ((), 0), (("fakeapp.orders.Other",), 0)],
)
async def test_a_worker_sends_an_event_it_listens_to_unless_told_nobody_else_does(
    make_fake_app, remote: tuple[str, ...] | None, sent: int
) -> None:
    """``billing`` runs in another process and listens too, so its copy must leave
    this one. Only the list of what other processes consume can rule that out."""
    make_fake_app(_LISTENING_PUBLISHER_APP)
    configure(package="fakeapp", topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    _runtime.host_module("fakeapp.orders", remote_event_types=remote)
    fake = _register_fake_broker("testbroker")

    import fakeapp.billing as billing
    import fakeapp.orders as orders

    await orders.place("o-1")

    assert orders.seen == ["o-1"]
    assert len(fake.published) == sent
    for target, payload, headers in fake.published:
        assert headers is not None
        await _deliver("polling-json-headers", target, payload, headers)
        _runtime.host_module("fakeapp.billing")
        await _deliver("polling-json-headers", target, payload, headers)
        assert (orders.seen, billing.seen) == (["o-1"], ["o-1"])


async def test_a_transactional_publish_sends_an_event_its_module_also_listens_to(
    make_fake_app,
) -> None:
    make_fake_app(_LISTENING_PUBLISHER_APP)
    store = Store()
    outbox.configure(store, JsonEventSerializer(), start_loop=False)
    configure(package="fakeapp", topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    _runtime.host_module("fakeapp.orders")
    _register_fake_broker("testbroker")

    import fakeapp.orders as orders

    route = await _publish_in_transaction(orders, store)

    assert route.listener == (
        f"{outbox._BROKER_ROUTE_LISTENER_PREFIX}testbroker:fakeapp.orders.OrderPlaced"
    )
    assert route.trace_context is not None
    assert route.trace_context[_PUBLISHER_MODULE_HEADER] == "fakeapp.orders"


@pytest.mark.parametrize("transactional", [False, True])
async def test_a_listener_no_module_owns_runs_once_for_an_event_that_crosses_processes(
    make_fake_app, transactional: bool
) -> None:
    """A plugin's listener is registered in every worker, and the publisher's ran it."""
    make_fake_app(_LISTENING_PUBLISHER_APP)
    store = Store()
    if transactional:
        outbox.configure(store, JsonEventSerializer(), start_loop=False)
    configure(package="fakeapp", topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    fake = _register_fake_broker("testbroker")

    import fakeapp.billing as billing
    import fakeapp.orders as orders

    audited: list[str] = []

    async def audit(evt: orders.OrderPlaced) -> None:
        audited.append(evt.order_id)

    _runtime.register_listener(orders.OrderPlaced, audit)
    _runtime.host_module("fakeapp.orders")
    if transactional:
        route = await _publish_in_transaction(orders, store)
        for row in store.saved:
            await outbox._dispatch_publication(row)
        assert route in store.saved
    else:
        await orders.place("o-tx")
    assert (orders.seen, audited) == (["o-tx"], ["o-tx"])
    ((target, payload, headers),) = fake.published
    assert headers is not None

    _runtime.host_module("fakeapp.billing")  # the other worker, which has the plugin too
    await _deliver("polling-json-headers", target, payload, headers)

    assert (billing.seen, audited) == (["o-tx"], ["o-tx"])


async def test_a_listener_in_a_shared_file_runs_once_for_an_event_that_crosses_processes(
    make_fake_app,
) -> None:
    """Every worker whose module imports the file has the listener as its own."""
    import importlib
    import sys

    shared = """
        from modulith import listener
        from fakeapp.orders import OrderPlaced

        seen = []

        @listener
        async def note(evt: OrderPlaced) -> None:
            seen.append(evt.order_id)
    """
    orders_source = """
        from dataclasses import dataclass
        from modulith import event, publish

        @event
        @dataclass(frozen=True)
        class OrderPlaced:
            order_id: str

        async def place(order_id: str) -> None:
            await publish(OrderPlaced(order_id=order_id))

        import fakeapp.shared
    """
    billing_source = _LISTENING_PUBLISHER_APP["billing"] + "\n        import fakeapp.shared"
    make_fake_app(
        {"orders": orders_source, "billing": billing_source},
        extra_files={"shared.py": shared},
    )
    configure(package="fakeapp", topology="processes", broker="testbroker", auto_discover=False)
    _runtime.ensure_bootstrapped()
    _runtime.host_module("fakeapp.orders")
    fake = _register_fake_broker("testbroker")
    orders = importlib.import_module("fakeapp.orders")
    shared_file = sys.modules["fakeapp.shared"]
    await orders.place("o-1")
    assert shared_file.seen == ["o-1"]
    ((target, payload, headers),) = fake.published
    assert headers is not None

    # The other worker, where billing's import was the first to load the file.
    billing = importlib.import_module("fakeapp.billing")
    _runtime._listener_owners[shared_file.note] = "fakeapp.billing"
    _runtime.host_module("fakeapp.billing")
    await _deliver("polling-json-headers", target, payload, headers)

    assert (billing.seen, shared_file.seen) == (["o-1"], ["o-1"])


@pytest.mark.parametrize("path", _DELIVERY_PATHS)
@pytest.mark.parametrize("kind", ["def", "async def"])
@pytest.mark.parametrize("shared_files", [False, True])
async def test_independent_bindings_of_a_shared_function_are_delivered_per_module(
    make_fake_app, path: str, kind: str, shared_files: bool
) -> None:
    registrations = {
        name: f"""
            from functools import partial
            from modulith import listener
            from fakeapp.contracts import deliver
            listener(partial(deliver, channel={name!r}))
        """
        for name in ("orders", "billing")
    }
    files = {}
    if shared_files:
        files = {f"{name}_handlers.py": code for name, code in registrations.items()}
        registrations = {name: f"import fakeapp.{name}_handlers" for name in registrations}
    make_fake_app(
        {
            "contracts": f"""
                from dataclasses import dataclass
                from modulith import event, externalized

                @externalized
                @event
                @dataclass(frozen=True)
                class Placed:
                    number: int

                seen = []
                {kind} deliver(event: Placed, *, channel):
                    seen.append((channel, event.number))
            """,
            **registrations,
        },
        extra_files=files,
    )
    configure(package="fakeapp", topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    fake = _register_fake_broker("testbroker")
    from fakeapp.contracts import Placed, seen

    _runtime.host_module("fakeapp.orders")
    await _runtime.publish(Placed(7))
    assert seen == [("orders", 7)]
    ((target, payload, headers),) = fake.published
    assert headers is not None
    await _deliver(path, target, payload, headers)
    _runtime.host_module("fakeapp.billing")
    await _deliver(path, target, payload, headers)
    assert seen == [("orders", 7), ("billing", 7)]
    # The previous release also sent this unscoped function id. It says
    # nothing about the independent registration in billing.
    seen.clear()
    headers[_PUBLISHER_MODULE_HEADER] = "fakeapp.orders,fakeapp.contracts.deliver"
    await _deliver(path, target, payload, headers)
    assert seen == [("billing", 7)]


@pytest.mark.parametrize("kind", ["def", "async def"])
@pytest.mark.parametrize("source", ["contracts", "orders"])
async def test_durable_partial_rows_go_to_the_worker_that_registered_the_binding(
    make_fake_app, kind: str, source: str
) -> None:
    modules = dict.fromkeys(("contracts", "orders", "billing"), "")
    modules[source] = f"""
from dataclasses import dataclass
from modulith import event

@event
@dataclass(frozen=True)
class Paid:
    number: int

seen = []
{kind} handle(event: Paid, *, channel):
    seen.append(channel)
"""
    for name in ("orders", "billing"):
        modules[name] += f"""
from functools import partial
from modulith import listener
from fakeapp.{source} import handle
listener(partial(handle, channel={name!r}))
"""
    make_fake_app(modules)
    store = Store()
    old_id = f"fakeapp.{source}.handle"
    outbox.configure(
        store,
        JsonEventSerializer(),
        start_loop=False,
        renamed_listeners={"previous.notify": old_id},
    )
    configure(package="fakeapp", topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    from importlib import import_module

    helper = import_module(f"fakeapp.{source}")

    _runtime.host_module("fakeapp.orders", "fakeapp.billing")
    rows = await outbox.persist(helper.Paid(7))
    assert len(rows) == 2
    assert rows[0].listener != rows[1].listener
    for owner in ("orders", "billing"):
        _runtime.host_module(f"fakeapp.{owner}")
        (row,) = [r for r in rows if not outbox._foreign_to_this_worker(r.listener)]
        await outbox._dispatch_publication(row)
        assert helper.seen.pop() == owner
    # A row stored before scoped ids still resolves on its original worker.
    for row.listener in (old_id, "previous.notify"):
        assert not outbox._foreign_to_this_worker(row.listener)
        assert outbox._resolve_listener(row, helper.Paid(8)) is not None
    _runtime.host_module("fakeapp.orders", "fakeapp.billing")
    with pytest.raises(LookupError, match="renamed_listeners"):
        outbox._resolve_listener(row, helper.Paid(8))


async def test_a_former_partial_id_cannot_claim_a_plain_listeners_current_row(
    make_fake_app,
) -> None:
    make_fake_app(
        {
            "orders": """
            from dataclasses import dataclass
            from modulith import event, listener
            @event
            @dataclass(frozen=True)
            class Paid: pass
            @listener
            async def send(event: Paid, *, channel="orders"): pass
        """,
            "billing": """
            from functools import partial
            from fakeapp.orders import send
            from modulith import listener
            listener(partial(send, channel="billing"))
        """,
        }
    )
    configure(package="fakeapp", topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    _runtime.host_module("fakeapp.billing")
    assert outbox._foreign_to_this_worker("fakeapp.orders.send")
    assert not outbox._foreign_to_this_worker("fakeapp.billing:fakeapp.orders.send")


@pytest.mark.parametrize("kind", ["def", "async def"])
async def test_shared_function_registered_in_two_modules_belongs_to_both(
    make_fake_app, kind: str
) -> None:
    from modulith.extract import listener_inventory

    register = """
        from fakeapp.common import notify
        from modulith import listener
        listener(notify)
    """
    make_fake_app(
        {"orders": register, "billing": register},
        extra_files={
            "common.py": f"""
            from dataclasses import dataclass
            from modulith import event
            @event
            @dataclass(frozen=True)
            class Paid: pass
            seen = []
            {kind} notify(event: Paid):
                seen.append(event)
        """
        },
    )
    configure(package="fakeapp")
    _runtime.ensure_bootstrapped()
    from fakeapp import common

    for module in ("fakeapp.orders", "fakeapp.billing"):
        assert listener_inventory(_runtime, module) == {
            f"{module}:fakeapp.common.notify for fakeapp.common.Paid": 1
        }
    evt = common.Paid()
    await _runtime.publish(evt)
    assert common.seen == [evt, evt]


@pytest.mark.parametrize("path", _DELIVERY_PATHS)
async def test_pre_marker_mixed_header_keeps_selective_retries(make_fake_app, path: str) -> None:
    make_fake_app({"orders": _EXTERNALIZED_ORDERS, "billing": ""})
    configure(package="fakeapp", topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    _runtime.host_module("fakeapp.orders", "fakeapp.billing")
    fake = _register_fake_broker("testbroker")
    from fakeapp import orders

    calls: list[str] = []

    async def audit(event):
        calls.append("audit")

    async def mail(event):
        calls.append("mail")

    for handler in (audit, mail):
        _runtime.register_listener(orders.OrderPlaced, handler)
    await orders.place("first")
    assert sorted(calls) == ["audit", "mail"]
    calls.clear()
    ((target, payload, headers),) = fake.published
    assert headers is not None
    headers[_PUBLISHER_MODULE_HEADER] = (
        f"fakeapp.orders,fakeapp.billing,{outbox._listener_id(audit)}"
    )
    await _deliver(path, target, payload, headers)
    assert calls == ["mail"]
    _runtime.host_module("fakeapp.billing")
    headers[_PUBLISHER_MODULE_HEADER] = (
        f"fakeapp.orders,{outbox._listener_id(audit)},{outbox._listener_id(mail)}"
    )
    await _deliver(path, target, payload, headers)
    assert calls == ["mail"]


async def test_legacy_module_header_and_selective_retry_of_a_shared_listener(make_fake_app) -> None:
    make_fake_app(
        {
            "orders": _EXTERNALIZED_ORDERS + "\n        import fakeapp.shared",
            "billing": "",
        },
        extra_files={
            "shared.py": """
                from modulith import listener
                from fakeapp.orders import OrderPlaced

                seen = []
                @listener
                async def note(evt: OrderPlaced):
                    seen.append(evt.order_id)
            """
        },
    )
    store = Store()
    outbox.configure(store, JsonEventSerializer(), start_loop=False)
    configure(package="fakeapp", topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    _runtime.host_module("fakeapp.orders", "fakeapp.billing")
    fake = _register_fake_broker("testbroker")
    from fakeapp import orders, shared

    route = await _publish_in_transaction(orders, store)
    assert route.trace_context is not None
    route.trace_context[_PUBLISHER_MODULE_HEADER] = "fakeapp.orders"
    await outbox._dispatch_publication(route)
    ((target, payload, headers),) = fake.published
    assert headers is not None
    await _deliver("polling-json-headers", target, payload, headers)
    assert shared.seen == []

    retry = _runtime.publisher_modules({"fakeapp.shared.note"}, event_type=orders.OrderPlaced)
    assert retry is not None
    await _deliver(
        "polling-json-headers", target, payload, {**headers, _PUBLISHER_MODULE_HEADER: retry}
    )
    assert shared.seen == ["o-tx"]


async def test_externalized_explicit_target_overrides_default(make_fake_app) -> None:
    """@externalized(target="scheme:dest") routes to that exact destination (#22)."""
    make_fake_app(
        {
            "orders": """
                from dataclasses import dataclass
                from modulith import event, externalized, publish

                @externalized(target="testbroker:custom.stream")
                @event
                @dataclass(frozen=True)
                class OrderPlaced:
                    order_id: str

                async def place(order_id: str) -> None:
                    await publish(OrderPlaced(order_id=order_id))
            """
        }
    )
    configure(package="fakeapp", topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    fake = _register_fake_broker("testbroker")

    import fakeapp.orders as orders

    await orders.place("o-10")

    assert len(fake.published) == 1
    destination, _, _ = fake.published[0]
    assert destination == "custom.stream"  # registry strips the "testbroker:" scheme


@pytest.mark.parametrize("subscription_source", ["manifest", "config", "listener"])
async def test_static_event_target_is_consumed_under_every_subscription_source(
    make_fake_app,
    subscription_source: str,
) -> None:
    make_fake_app(
        {
            "orders": """
                from dataclasses import dataclass
                from modulith import event, externalized, listener, publish

                @externalized(target="testbroker:custom.stream")
                @event
                @dataclass(frozen=True)
                class OrderPlaced:
                    order_id: str

                @listener
                async def on_placed(event: OrderPlaced) -> None:
                    pass

                async def place(order_id: str) -> None:
                    await publish(OrderPlaced(order_id=order_id))
            """
        }
    )
    configure(
        package="fakeapp",
        topology="processes",
        broker="testbroker",
        subscription_source=subscription_source,
    )
    _runtime.ensure_bootstrapped()
    fake = _register_fake_broker("testbroker")

    import fakeapp.orders as orders

    await orders.place("o-static")

    assert _runtime.event_bus is not None
    assert _runtime.config is not None
    assert consumer_targets(_runtime.event_bus, _runtime.config, "orders") == ["custom.stream"]
    assert [destination for destination, _, _ in fake.published] == ["custom.stream"]


async def test_resolve_event_target_hook_overrides_routing(make_fake_app) -> None:
    """A modulith_resolve_event_target plugin wins over the default target (#3/#5).

    The event is neither @externalized nor listener-less here, yet the dynamic
    hook routes it — proving the hook is consulted and takes priority.
    """
    from modulith import hookimpl

    class _Router:
        @hookimpl
        def modulith_resolve_event_target(self, event) -> str:
            return "testbroker:dynamic.dest"

    make_fake_app(
        {
            "orders": """
                from dataclasses import dataclass
                from modulith import event, publish

                @event
                @dataclass(frozen=True)
                class OrderPlaced:
                    order_id: str

                async def place(order_id: str) -> None:
                    await publish(OrderPlaced(order_id=order_id))
            """
        }
    )
    configure(package="fakeapp", topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    _runtime._plugin_manager.register(_Router(), name="dynamic-router")
    fake = _register_fake_broker("testbroker")

    import fakeapp.orders as orders

    await orders.place("o-11")

    assert len(fake.published) == 1
    destination, _, _ = fake.published[0]
    assert destination == "dynamic.dest"


async def test_whitespace_padded_hook_target_routes_to_normalized_destination(
    make_fake_app,
) -> None:
    from modulith import hookimpl

    class _Router:
        @hookimpl
        def modulith_resolve_event_target(self, event) -> str:
            return " testbroker : dynamic.dest "

    make_fake_app(
        {
            "orders": """
                from dataclasses import dataclass
                from modulith import event, publish

                @event
                @dataclass(frozen=True)
                class OrderPlaced:
                    order_id: str

                async def place(order_id: str) -> None:
                    await publish(OrderPlaced(order_id=order_id))
            """
        }
    )
    configure(package="fakeapp", topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    _runtime._plugin_manager.register(_Router(), name="padded-router")
    fake = _register_fake_broker("testbroker")

    import fakeapp.orders as orders

    await orders.place("o-12")

    assert [destination for destination, _, _ in fake.published] == ["dynamic.dest"]


# ---------------------------------------------------------------------------
# Broker publish failure — producer-side fake that CAN fail
# ---------------------------------------------------------------------------


class RaisingBroker:
    """Broker whose publish() always fails — e.g. Redis unreachable. Every
    other producer-side fake in this file unconditionally succeeds, so
    without this one the failure path of cross-process routing has no
    coverage."""

    def __init__(self, exc: Exception) -> None:
        self._exc = exc

    async def publish(
        self, target: str, payload: bytes, headers: dict[str, str] | None = None
    ) -> None:
        raise self._exc

    async def close(self) -> None:  # pragma: no cover - registry contract
        pass


async def test_broker_publish_failure_propagates_to_publisher(make_fake_app) -> None:
    """Pins the CURRENT (de-facto) contract: on the direct (non-durable)
    path, a broker publish failure propagates uncaught out of ``publish()``
    into the caller's own business logic — runtime._maybe_route_to_broker
    wraps ``registry.publish()`` in nothing (runtime.py:451). Whether that is
    the *intended* contract (vs. a modulith-specific BrokerPublishError or
    graceful degradation) is an OPEN design decision; this
    test makes the behavior visible so a deliberate change shows up here.
    """
    make_fake_app(
        {
            "orders": """
                from dataclasses import dataclass
                from modulith import event, publish

                @event
                @dataclass(frozen=True)
                class OrderPlaced:
                    order_id: str

                async def place(order_id: str) -> None:
                    await publish(OrderPlaced(order_id=order_id))
            """
        }
    )
    configure(package="fakeapp", topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    registry = _runtime.broker_registry
    assert registry is not None  # bootstrapped
    registry.register("testbroker", RaisingBroker(ConnectionError("redis unreachable")))

    import fakeapp.orders as orders

    with pytest.raises(ConnectionError, match="redis unreachable"):
        await orders.place("o-boom")  # the caller's business logic sees the failure
