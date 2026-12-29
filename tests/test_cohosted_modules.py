"""One worker process hosting several modules (``own_process``).

The modules a deployment does not give their own process share one worker.
Their listeners run in-process for that worker's publishes, an event a module
in another process consumes still crosses to the broker (every event, when the
supervisor did not say which those are), and each co-hosted module consumes the
broker through its own consumer group, so a consumer must see only its own
module's listeners. These tests drive that with
a fake broker, as ``test_cross_process`` does for one module per worker.
"""

from __future__ import annotations

import asyncio
import contextlib
import gc
import json
import logging
import sys
import weakref
from dataclasses import dataclass
from typing import Any, NoReturn

import pytest

from modulith import ConfigurationError, configure, event, hookimpl, listener
from modulith._consumer import consumer_targets
from modulith.adapters.db_broker import NoSubscribersError
from modulith.builtin import outbox
from modulith.runtime import _PUBLISHER_MODULE_HEADER, _runtime
from modulith.serializers import JsonEventSerializer
from modulith.supervisor import derive_specs_from_config
from tests.test_broker_consumer import FakePollingBroker, _make_polling_consumer
from tests.test_consumer import FakeConsumerBroker
from tests.test_consumer import _make_consumer as _make_redis_consumer
from tests.test_cross_process import Session, Store, _register_fake_broker

_APP = {
    "orders": """
        from dataclasses import dataclass
        from modulith import event, listener, publish

        @event
        @dataclass(frozen=True)
        class OrderPlaced:
            order_id: str

        @event
        @dataclass(frozen=True)
        class ShipmentBooked:
            order_id: str

        seen = []

        @listener
        async def on_shipped(evt: ShipmentBooked) -> None:
            seen.append(evt.order_id)

        async def place(order_id: str) -> None:
            await publish(OrderPlaced(order_id=order_id))
    """,
    "billing": """
        from modulith import listener
        from fakeapp.orders import OrderPlaced, ShipmentBooked

        seen = []
        shipped = []

        @listener
        async def bill(evt: OrderPlaced) -> None:
            seen.append(evt.order_id)

        @listener
        async def on_shipped(evt: ShipmentBooked) -> None:
            shipped.append(evt.order_id)
    """,
}

_COHOSTED = ("fakeapp.orders", "fakeapp.billing")

_FLAKY_BILLING = """
        from modulith import listener
        from fakeapp.orders import OrderPlaced

        attempts = []

        @listener
        async def bill(evt: OrderPlaced) -> None:
            attempts.append(evt.order_id)
            if len(attempts) == 1:
                raise RuntimeError("payment provider down")
    """


@event
@dataclass(frozen=True)
class AuditTrail:
    entry: str


def _host_orders_and_billing(make_fake_app):
    make_fake_app(_APP)
    configure(package="fakeapp", topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    _runtime.host_module(*_COHOSTED)
    import fakeapp.billing as billing
    import fakeapp.orders as orders

    return orders, billing


async def test_an_event_a_cohosted_module_listens_to_still_crosses_to_the_broker(
    make_fake_app,
) -> None:
    """One module per worker keeps such an event in-process; a shared worker
    cannot tell which of its modules published, so a module elsewhere would miss it."""
    orders, billing = _host_orders_and_billing(make_fake_app)
    fake = _register_fake_broker("testbroker")

    await orders.place("o-1")

    assert billing.seen == ["o-1"]
    assert [headers for _, _, headers in fake.published] == [
        {
            "event_type": "fakeapp.orders.OrderPlaced",
            _PUBLISHER_MODULE_HEADER: "fakeapp.orders,fakeapp.billing",
        }
    ]


async def test_transactional_route_names_every_cohosted_module(make_fake_app) -> None:
    make_fake_app(_APP)
    store = Store()
    outbox.configure(store, JsonEventSerializer(), start_loop=False)
    configure(package="fakeapp", topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    _runtime.host_module(*_COHOSTED)
    _register_fake_broker("testbroker")
    import fakeapp.billing  # noqa: F401
    import fakeapp.orders as orders

    token = outbox._current_session.set(Session())
    try:
        await orders.place("o-tx")
    finally:
        outbox._current_session.reset(token)

    route = next(
        p
        for p in store.saved
        if (p.listener or "").startswith(outbox._BROKER_ROUTE_LISTENER_PREFIX)
    )
    assert route.trace_context is not None
    assert route.trace_context[_PUBLISHER_MODULE_HEADER] == "fakeapp.orders,fakeapp.billing"
    listener_rows = [p.listener for p in store.saved if p is not route]
    assert listener_rows == ["fakeapp.billing.bill"]


@pytest.mark.parametrize(
    ("remote", "routed"), [((), False), (("fakeapp.orders.OrderPlaced",), True)]
)
async def test_transactional_publish_persists_a_route_only_for_an_event_consumed_elsewhere(
    make_fake_app, remote: tuple[str, ...], routed: bool
) -> None:
    make_fake_app(_APP)
    store = Store()
    outbox.configure(store, JsonEventSerializer(), start_loop=False)
    configure(package="fakeapp", topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    _runtime.host_module(*_COHOSTED, remote_event_types=remote)
    _register_fake_broker("testbroker")
    import fakeapp.billing  # noqa: F401
    import fakeapp.orders as orders

    token = outbox._current_session.set(Session())
    try:
        await orders.place("o-tx")
    finally:
        outbox._current_session.reset(token)

    route = f"{outbox._BROKER_ROUTE_LISTENER_PREFIX}testbroker:fakeapp.orders.OrderPlaced"
    expected = ["fakeapp.billing.bill", *([route] if routed else [])]
    assert [p.listener for p in store.saved] == expected


_LOCAL_ONLY_ORDERS = """
        from dataclasses import dataclass
        from modulith import event, listener, publish

        @event
        @dataclass(frozen=True)
        class Recalculated:
            handle: object

        seen = []

        @listener
        async def on_recalculated(evt: Recalculated) -> None:
            seen.append(evt.handle)

        async def recalculate(handle: object) -> None:
            await publish(Recalculated(handle=handle))
    """

_IDLE_BILLING = """
        seen = []
    """


class _OpaqueSerializer:
    """A storage serializer that stores anything, unlike the JSON wire format."""

    def serialize(self, event: object) -> bytes:
        return b"opaque"

    def deserialize(self, data: bytes, event_type: str) -> object:
        raise NotImplementedError


async def test_an_event_the_wire_cannot_carry_stays_with_its_cohosted_listeners(
    make_fake_app, caplog: pytest.LogCaptureFixture
) -> None:
    """One module per worker never routes an event its own listener handles,
    so such an event needs no JSON form; a shared worker routes it only when it has one."""
    make_fake_app({"orders": _LOCAL_ONLY_ORDERS, "billing": _IDLE_BILLING})
    configure(package="fakeapp", topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    _runtime.host_module(*_COHOSTED)
    fake = _register_fake_broker("testbroker")
    import fakeapp.billing  # noqa: F401
    import fakeapp.orders as orders

    handle = object()
    with caplog.at_level(logging.WARNING, logger="modulith"):
        await orders.recalculate(handle)
        await orders.recalculate(handle)

    assert orders.seen == [handle, handle]
    assert fake.published == []
    assert caplog.text.count("fakeapp.orders.Recalculated cannot be sent") == 1


async def test_a_transactional_event_the_wire_cannot_carry_stays_with_its_cohosted_listeners(
    make_fake_app,
) -> None:
    make_fake_app({"orders": _LOCAL_ONLY_ORDERS, "billing": _IDLE_BILLING})
    store = Store()
    outbox.configure(store, _OpaqueSerializer(), start_loop=False)
    configure(package="fakeapp", topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    _runtime.host_module(*_COHOSTED)
    _register_fake_broker("testbroker")
    import fakeapp.billing  # noqa: F401
    import fakeapp.orders as orders

    token = outbox._current_session.set(Session())
    try:
        await orders.recalculate(object())
    finally:
        outbox._current_session.reset(token)

    assert [p.listener for p in store.saved] == ["fakeapp.orders.on_recalculated"]


async def test_an_event_only_cohosted_modules_consume_needs_no_json_form(
    make_fake_app, caplog: pytest.LogCaptureFixture
) -> None:
    make_fake_app({"orders": _LOCAL_ONLY_ORDERS, "billing": _IDLE_BILLING})
    configure(package="fakeapp", topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    _runtime.host_module(*_COHOSTED, remote_event_types=())
    fake = _register_fake_broker("testbroker")
    import fakeapp.billing  # noqa: F401
    import fakeapp.orders as orders

    handle = object()
    with caplog.at_level(logging.WARNING, logger="modulith"):
        await orders.recalculate(handle)

    assert orders.seen == [handle]
    assert fake.published == []
    assert "cannot be sent" not in caplog.text


_REFUND_ORDERS = """
        from dataclasses import dataclass
        from enum import Enum
        from typing import Optional
        from modulith import event, listener, publish

        class Status(Enum):
            PAID = "paid"

        @event
        @dataclass(frozen=True)
        class Refunded:
            order_id: str
            status: Optional[Status]

        seen = []

        @listener
        async def on_refunded(evt: Refunded) -> None:
            seen.append(evt.status)

        async def refund(status: object) -> None:
            await publish(Refunded(order_id="o-1", status=status))
    """

_CONSUMED_ELSEWHERE = ("fakeapp.orders.Refunded",)


@pytest.mark.parametrize("status", ["refunded", object()], ids=["non-member", "no-json-form"])
async def test_an_event_consumed_elsewhere_the_wire_refuses_fails_its_cohosted_publish(
    make_fake_app, caplog: pytest.LogCaptureFixture, status: object
) -> None:
    """A module in another process listens to it, so keeping it here would lose it there."""
    make_fake_app({"orders": _REFUND_ORDERS, "billing": _IDLE_BILLING})
    configure(package="fakeapp", topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    _runtime.host_module(*_COHOSTED, remote_event_types=_CONSUMED_ELSEWHERE)
    fake = _register_fake_broker("testbroker")
    import fakeapp.billing  # noqa: F401
    import fakeapp.orders as orders

    with caplog.at_level(logging.WARNING, logger="modulith"), pytest.raises(TypeError) as excinfo:
        await orders.refund(status)

    assert "fakeapp.orders.Refunded.status" in str(excinfo.value)
    assert fake.published == []
    assert "cannot be sent" not in caplog.text


@pytest.mark.parametrize("remote", [None, _CONSUMED_ELSEWHERE], ids=["unknown", "elsewhere"])
async def test_only_a_known_consumer_elsewhere_makes_an_event_nobody_subscribes_to_an_error(
    make_fake_app, monkeypatch, remote: tuple[str, ...] | None
) -> None:
    """The database broker refuses a target without subscribers. A module elsewhere
    that consumes the event and has not subscribed yet would miss it."""
    make_fake_app({"orders": _REFUND_ORDERS, "billing": _IDLE_BILLING})
    configure(package="fakeapp", topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    _runtime.host_module(*_COHOSTED, remote_event_types=remote)
    fake = _register_fake_broker("testbroker")
    import fakeapp.billing  # noqa: F401
    import fakeapp.orders as orders

    async def refuse(target: str, *args: object) -> None:
        raise NoSubscribersError(target)

    monkeypatch.setattr(fake, "publish", refuse)

    with contextlib.nullcontext() if remote is None else pytest.raises(NoSubscribersError):
        await orders.refund(orders.Status.PAID)

    assert orders.seen == [orders.Status.PAID]


async def test_a_transactional_event_consumed_elsewhere_the_wire_refuses_fails_its_publish(
    make_fake_app,
) -> None:
    make_fake_app({"orders": _REFUND_ORDERS, "billing": _IDLE_BILLING})
    store = Store()
    outbox.configure(store, _OpaqueSerializer(), start_loop=False)
    configure(package="fakeapp", topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    _runtime.host_module(*_COHOSTED, remote_event_types=_CONSUMED_ELSEWHERE)
    _register_fake_broker("testbroker")
    import fakeapp.billing  # noqa: F401
    import fakeapp.orders as orders

    token = outbox._current_session.set(Session())
    try:
        with pytest.raises(TypeError, match=r"fakeapp\.orders\.Refunded\.status"):
            await orders.refund("refunded")
    finally:
        outbox._current_session.reset(token)

    route = outbox._BROKER_ROUTE_LISTENER_PREFIX
    assert not any((p.listener or "").startswith(route) for p in store.saved)


async def test_an_externalized_event_the_wire_cannot_carry_still_fails_its_cohosted_publish(
    make_fake_app,
) -> None:
    orders_module = """
        from dataclasses import dataclass
        from modulith import event, externalized, listener, publish

        @externalized
        @event
        @dataclass(frozen=True)
        class Recalculated:
            handle: object

        @listener
        async def on_recalculated(evt: Recalculated) -> None:
            pass

        async def recalculate(handle: object) -> None:
            await publish(Recalculated(handle=handle))
    """
    make_fake_app({"orders": orders_module, "billing": _IDLE_BILLING})
    configure(package="fakeapp", topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    _runtime.host_module(*_COHOSTED)
    _register_fake_broker("testbroker")
    import fakeapp.billing  # noqa: F401
    import fakeapp.orders as orders

    with pytest.raises(TypeError, match="cannot JSON-serialize"):
        await orders.recalculate(object())


_GUARDED_ORDERS = """
        from dataclasses import dataclass
        from enum import Enum
        from typing import Optional
        from modulith import event, externalized, listener, publish

        class Status(Enum):
            PAID = "paid"

        @event
        @dataclass(frozen=True)
        class Refunded:
            status: Optional[Status]

        @externalized
        @event
        @dataclass(frozen=True)
        class Voided:
            status: Optional[Status]

        seen = []
        fail = []

        @listener
        async def on_refunded(evt: Refunded) -> None:
            seen.append(evt)
            if fail:
                raise RuntimeError("listener boom")

        @listener
        async def on_voided(evt: Voided) -> None:
            seen.append(evt)
            if fail:
                raise RuntimeError("listener boom")
    """


@pytest.mark.parametrize("fail", [False, True], ids=["ok-listener", "failing-listener"])
@pytest.mark.parametrize(
    ("hosted", "event_name"),
    [(_COHOSTED, "Refunded"), (_COHOSTED, "Voided"), (("fakeapp.orders",), "Voided")],
    ids=["consumed-elsewhere", "externalized-shared-worker", "externalized-own-worker"],
)
async def test_a_publish_the_wire_refuses_fails_before_any_listener_runs(
    make_fake_app, hosted: tuple[str, ...], event_name: str, fail: bool
) -> None:
    """As in a transaction: a client retrying the failed publish must not repeat
    a listener's side effects, and a failing listener's error must not hide the refusal."""
    make_fake_app({"orders": _GUARDED_ORDERS, "billing": _IDLE_BILLING})
    configure(package="fakeapp", topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    _runtime.host_module(*hosted, remote_event_types=("fakeapp.orders.Refunded",))
    fake = _register_fake_broker("testbroker")
    import fakeapp.billing  # noqa: F401
    import fakeapp.orders as orders

    if fail:
        orders.fail.append(True)
    with pytest.raises(TypeError, match=rf"fakeapp\.orders\.{event_name}\.status"):
        await _runtime.publish(getattr(orders, event_name)(status="refunded"))

    assert orders.seen == []
    assert fake.published == []


@pytest.mark.parametrize("path", ["redis", "polling"])
async def test_the_broker_copy_of_its_own_publish_reruns_no_cohosted_listener(
    make_fake_app, path: str
) -> None:
    orders, billing = _host_orders_and_billing(make_fake_app)
    fake = _register_fake_broker("testbroker")
    await orders.place("o-1")
    ((target, payload, headers),) = fake.published
    assert headers is not None

    await _deliver(path, "fakeapp.billing", target, payload, headers)

    assert billing.seen == ["o-1"]


@pytest.mark.parametrize("remote", [None, ()])
@pytest.mark.parametrize("path", ["redis", "polling"])
async def test_a_cohosted_listener_that_fails_at_publish_is_retried_from_the_broker_copy(
    make_fake_app, path: str, remote: tuple[str, ...] | None
) -> None:
    """Without a transaction the publish runs a co-hosted module's listener
    in-process and raises its failure, as one process would. The broker copy
    then leaves that module out of its header, so the module's own consumer
    retries it, as it would were the module in a worker of its own. The copy
    is sent even when no module in another process consumes the event."""
    make_fake_app({**_APP, "billing": _FLAKY_BILLING})
    configure(package="fakeapp", topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    _runtime.host_module(*_COHOSTED, remote_event_types=remote)
    import fakeapp.billing as billing
    import fakeapp.orders as orders

    fake = _register_fake_broker("testbroker")

    with pytest.raises(RuntimeError, match="payment provider down"):
        await orders.place("o-1")
    ((target, payload, headers),) = fake.published
    assert headers is not None
    assert headers[_PUBLISHER_MODULE_HEADER] == "fakeapp.orders"

    await _deliver(path, "fakeapp.billing", target, payload, headers)

    assert billing.attempts == ["o-1", "o-1"]


class _CountingRouter:
    """Counts route resolutions; routes nothing itself."""

    def __init__(self) -> None:
        self.calls = 0

    @hookimpl
    def modulith_resolve_event_target(self, event: object) -> None:
        self.calls += 1


_HOSTINGS = {
    "own-worker": (("fakeapp.orders",), ()),
    "shared-worker-local-only": (_COHOSTED, ()),
    "shared-worker-unknown-remote": (_COHOSTED, None),
}


@pytest.mark.parametrize("status", [None, "refunded"], ids=["sendable", "wire-refused"])
@pytest.mark.parametrize("hosting", list(_HOSTINGS))
async def test_a_failing_listener_resolves_and_encodes_the_broker_route_once(
    make_fake_app, monkeypatch: pytest.MonkeyPatch, hosting: str, status: str | None
) -> None:
    """As in 0.13.2: whether a listener fails cannot ask the routing hook again."""
    hosted, remote = _HOSTINGS[hosting]
    make_fake_app({"orders": _GUARDED_ORDERS, "billing": _IDLE_BILLING})
    configure(package="fakeapp", topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    _runtime.host_module(*hosted, remote_event_types=remote)
    router = _CountingRouter()
    assert _runtime._plugin_manager is not None
    _runtime._plugin_manager.register(router, name="counting-router")
    _register_fake_broker("testbroker")
    import fakeapp.billing  # noqa: F401
    import fakeapp.orders as orders

    encodes: list[object] = []
    serialize = JsonEventSerializer.serialize

    def counting_serialize(self: JsonEventSerializer, evt: object) -> bytes:
        encodes.append(evt)
        return serialize(self, evt)

    monkeypatch.setattr(JsonEventSerializer, "serialize", counting_serialize)
    orders.fail.append(True)
    with pytest.raises(RuntimeError, match="listener boom"):
        await _runtime.publish(orders.Refunded(status=status))

    assert router.calls == 1
    assert len(encodes) == (0 if hosting == "own-worker" else 1)


_MUTATING_ORDERS = """
        from dataclasses import dataclass, field
        from modulith import event, externalized, listener

        @event
        @dataclass
        class Noted:
            note: str
            tags: list[str] = field(default_factory=list)

        @externalized
        @event
        @dataclass
        class Announced:
            note: str
            tags: list[str] = field(default_factory=list)

        fail = []

        async def _change(evt) -> None:
            evt.note = "changed by a listener"
            evt.tags.append("added by a listener")
            if fail:
                raise RuntimeError("listener boom")

        @listener
        async def on_noted(evt: Noted) -> None:
            await _change(evt)

        @listener
        async def on_announced(evt: Announced) -> None:
            await _change(evt)
    """


@pytest.mark.parametrize(
    ("hosted", "event_name", "fail"),
    [
        (("fakeapp.orders",), "Announced", False),
        (("fakeapp.orders",), "Announced", True),
        (_COHOSTED, "Noted", True),
    ],
    ids=["sent-regardless", "sent-regardless-failing-listener", "retry-of-a-failed-listener"],
)
async def test_every_broker_copy_of_a_direct_publish_is_the_event_before_its_listeners(
    make_fake_app, hosted: tuple[str, ...], event_name: str, fail: bool
) -> None:
    """One copy, encoded once before any listener runs, whichever route sends it."""
    make_fake_app({"orders": _MUTATING_ORDERS, "billing": _IDLE_BILLING})
    configure(package="fakeapp", topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    _runtime.host_module(*hosted, remote_event_types=())
    fake = _register_fake_broker("testbroker")
    import fakeapp.billing  # noqa: F401
    import fakeapp.orders as orders

    if fail:
        orders.fail.append(True)
    raised = None
    try:
        await _runtime.publish(getattr(orders, event_name)(note="as published"))
    except RuntimeError as exc:
        raised = exc

    assert (raised is not None) == fail
    assert [json.loads(payload) for _, payload, _ in fake.published] == [
        {"note": "as published", "tags": []}
    ]


_BIG_ORDERS = """
        from dataclasses import dataclass
        from modulith import event, externalized, listener

        @externalized
        @event
        @dataclass(frozen=True)
        class Big:
            blob: str

        ran = []

        @listener
        async def on_big(evt: Big) -> None:
            ran.append(evt)
    """


@pytest.mark.parametrize("cap_from", ["broker_options", "env"])
async def test_a_direct_publish_over_max_payload_bytes_fails_before_any_listener_runs(
    make_fake_app, monkeypatch: pytest.MonkeyPatch, cap_from: str
) -> None:
    """As inside a transaction, where the outbox refuses to save the row: every
    consumer refuses such a payload, and a retried publish must not repeat a listener."""
    make_fake_app({"orders": _BIG_ORDERS, "billing": _IDLE_BILLING})
    if cap_from == "env":
        monkeypatch.setenv("MODULITH_BROKER_MAX_PAYLOAD_BYTES", "64")
        configure(package="fakeapp", topology="processes", broker="testbroker")
    else:
        configure(
            package="fakeapp",
            topology="processes",
            broker="testbroker",
            broker_options={"max_payload_bytes": 64},
        )
    _runtime.ensure_bootstrapped()
    _runtime.host_module("fakeapp.orders", remote_event_types=())
    fake = _register_fake_broker("testbroker")
    import fakeapp.orders as orders

    with pytest.raises(ConfigurationError, match=r"publish payload is .* max_payload_bytes=64"):
        await _runtime.publish(orders.Big(blob="x" * 100))

    assert orders.ran == []
    assert fake.published == []


@pytest.mark.parametrize("problem", ["too-large", "no-broker", "no-json-form"])
async def test_the_retry_copy_fails_no_publish_whose_listeners_succeed(
    make_fake_app, caplog: pytest.LogCaptureFixture, problem: str
) -> None:
    """The shared worker sends that copy only when a listener fails, so what
    would stop it from being sent cannot fail or warn about any other publish."""
    make_fake_app({"orders": _REFUND_ORDERS, "billing": _IDLE_BILLING})
    configure(
        package="fakeapp",
        topology="processes",
        broker="testbroker",
        broker_options={"max_payload_bytes": 8 if problem == "too-large" else 1024},
    )
    _runtime.ensure_bootstrapped()
    _runtime.host_module(*_COHOSTED, remote_event_types=())
    fake = _register_fake_broker("elsewhere" if problem == "no-broker" else "testbroker")
    import fakeapp.billing  # noqa: F401
    import fakeapp.orders as orders

    with caplog.at_level(logging.WARNING, logger="modulith"):
        await orders.refund(object() if problem == "no-json-form" else None)

    assert len(orders.seen) == 1
    assert fake.published == []
    assert "cannot be sent" not in caplog.text


_ENCODE_ERROR_ORDERS = """
        import asyncio
        from dataclasses import dataclass
        from typing import Any
        from modulith import event, listener

        @event
        @dataclass
        class Deep:
            blob: Any

        seen = []
        failing = []
        hanging = []

        @listener
        async def on_deep(evt: Deep) -> None:
            seen.append(evt)
            if hanging:
                await asyncio.Event().wait()
            if failing:
                raise RuntimeError("listener failed")
    """


class _NotAnException(BaseException):
    pass


class _RaisingDict(dict[str, int]):
    """A dict whose ``items()`` raises, as user code the encode runs may."""

    def __init__(self, error: type[BaseException]) -> None:
        super().__init__(a=1)
        self.error = error

    def items(self) -> NoReturn:
        raise self.error("raised while encoding")


def _host_encode_error_orders(make_fake_app):
    make_fake_app({"orders": _ENCODE_ERROR_ORDERS, "billing": _IDLE_BILLING})
    configure(package="fakeapp", topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    _runtime.host_module(*_COHOSTED, remote_event_types=())
    fake = _register_fake_broker("testbroker")
    import fakeapp.billing  # noqa: F401
    import fakeapp.orders as orders

    return orders, fake


@pytest.mark.parametrize("listener_fails", [False, True], ids=["listeners-succeed", "one-fails"])
@pytest.mark.parametrize(
    ("problem", "error"),
    [
        ("past-the-recursion-limit", RecursionError),
        ("not-an-exception", _NotAnException),
        ("cancelled-error", asyncio.CancelledError),
    ],
)
async def test_an_encode_error_of_the_retry_copy_surfaces_only_once_a_listener_fails(
    make_fake_app, problem: str, error: type[BaseException], listener_fails: bool
) -> None:
    """Whatever the encode raises, not only the TypeError or ValueError of a value
    with no JSON form, and a BaseException user code raises while encoding too:
    a publish none of its listeners fails is one 0.13.2 completed."""
    orders, fake = _host_encode_error_orders(make_fake_app)
    if listener_fails:
        orders.failing.append(True)
    nested: list[object] = []
    for _ in range(sys.getrecursionlimit() * 2):
        nested = [nested]
    if problem == "past-the-recursion-limit":
        published = orders.Deep(nested)
    else:
        published = orders.Deep(_RaisingDict(error))

    if listener_fails:
        with pytest.raises(error):
            await _runtime.publish(published)
    else:
        await _runtime.publish(published)

    assert orders.seen == [published]
    assert fake.published == []


@pytest.mark.parametrize("error", [KeyboardInterrupt, SystemExit])
async def test_an_interrupt_while_encoding_the_retry_copy_stops_the_publish_at_once(
    make_fake_app, error: type[BaseException]
) -> None:
    """Those ask the process to stop, so the retry copy does not hold them."""
    orders, fake = _host_encode_error_orders(make_fake_app)

    with pytest.raises(error):
        await _runtime.publish(orders.Deep(_RaisingDict(error)))

    assert orders.seen == []
    assert fake.published == []


class _CancellingDict(dict[str, int]):
    """A dict whose ``items()`` cancels the task encoding it, then raises CancelledError."""

    def items(self) -> NoReturn:
        task = asyncio.current_task()
        assert task is not None
        task.cancel()
        raise asyncio.CancelledError


async def test_a_cancel_requested_while_encoding_the_retry_copy_still_cancels_the_publish(
    make_fake_app,
) -> None:
    """Encoding never awaits, so a cancel requested while it runs lands at the
    publish's next await: the retry copy holding the CancelledError the encode
    raised swallows no cancel."""
    orders, fake = _host_encode_error_orders(make_fake_app)

    task = asyncio.ensure_future(_runtime.publish(orders.Deep(_CancellingDict(a=1))))
    with pytest.raises(asyncio.CancelledError):
        await task

    assert task.cancelled()
    assert orders.seen == []
    assert fake.published == []


@pytest.mark.parametrize("ending", ["listeners-succeed", "one-fails", "cancelled"])
async def test_a_publish_frees_its_event_at_once_when_its_retry_copy_failed_to_encode(
    make_fake_app, caplog: pytest.LogCaptureFixture, ending: str
) -> None:
    """The kept encode error's traceback reaches the publish's own frames, so a
    frame still holding the error would keep the event alive until a gc cycle;
    0.13.2 freed it at once."""
    # pytest keeps each record, and the failed listener's holds a traceback to the event.
    caplog.set_level(logging.CRITICAL, logger="modulith")
    orders, _ = _host_encode_error_orders(make_fake_app)
    if ending == "one-fails":
        orders.failing.append(True)
    if ending == "cancelled":
        orders.hanging.append(True)
    published = orders.Deep(_RaisingDict(_NotAnException))
    freed = weakref.ref(published)

    gc.disable()
    try:
        task = asyncio.ensure_future(_runtime.publish(published))
        del published
        if ending == "cancelled":
            while not orders.seen:
                await asyncio.sleep(0)
            task.cancel()
        with contextlib.suppress(_NotAnException, asyncio.CancelledError):
            await task
        del task
        orders.seen.clear()
        for _ in range(3):  # the finished gather's done callbacks
            await asyncio.sleep(0)
        assert freed() is None
    finally:
        gc.enable()


async def test_a_failed_listener_no_module_owns_is_retried_alone_from_the_broker_copy(
    make_fake_app,
) -> None:
    orders, billing = _host_orders_and_billing(make_fake_app)
    attempts: list[str] = []

    async def audit(evt: Any) -> None:
        attempts.append(evt.order_id)
        if len(attempts) == 1:
            raise RuntimeError("audit log down")

    _runtime.register_listener(orders.OrderPlaced, audit)
    fake = _register_fake_broker("testbroker")

    with pytest.raises(RuntimeError, match="audit log down"):
        await orders.place("o-1")
    ((target, payload, headers),) = fake.published
    assert headers is not None
    # A legacy module-only header would also suppress the failed plugin.
    assert headers[_PUBLISHER_MODULE_HEADER] == "fakeapp.orders,fakeapp.billing,@listeners"

    await _deliver("polling", "fakeapp.orders", target, payload, headers)

    assert (attempts, billing.seen) == (["o-1", "o-1"], ["o-1"])


def test_only_a_shared_worker_leaves_a_failed_module_out_of_the_header() -> None:
    _runtime.host_module("fakeapp.orders")
    assert _runtime.publisher_modules({"fakeapp.orders"}) == "fakeapp.orders"

    _runtime.host_module(*_COHOSTED)
    assert _runtime.publisher_modules({"fakeapp.billing"}) == "fakeapp.orders"
    assert _runtime.publisher_modules(set(_COHOSTED)) is None


def test_a_shared_worker_refuses_a_zero_count_for_any_of_its_modules() -> None:
    config = {
        "package": "fakeapp",
        "modules": ["billing", "orders", "shipping"],
        "own_process": ["shipping"],
        "workers": {"billing": 2, "orders": 0},
    }
    with pytest.raises(ValueError, match="orders must be >= 1, got 0"):
        derive_specs_from_config(config)


def test_an_untagged_listener_belongs_to_the_first_cohosted_module_only(make_fake_app) -> None:
    """A listener no module package registered (a plugin's, say) counts as the
    first hosted module's, so exactly one co-hosted consumer group consumes it."""
    _host_orders_and_billing(make_fake_app)

    @listener
    async def audit(evt: AuditTrail) -> None:
        pass

    bus = _runtime.event_bus
    cfg = _runtime.config
    assert bus is not None and cfg is not None
    fqn = f"{AuditTrail.__module__}.{AuditTrail.__qualname__}"
    assert fqn in consumer_targets(_runtime.module_bus(bus, "fakeapp.orders"), cfg, "orders")
    assert fqn not in consumer_targets(_runtime.module_bus(bus, "fakeapp.billing"), cfg, "billing")


@pytest.mark.parametrize("path", ["redis", "polling"])
async def test_each_cohosted_consumer_runs_only_its_own_modules_listeners(
    make_fake_app, path: str
) -> None:
    orders, billing = _host_orders_and_billing(make_fake_app)
    payload = JsonEventSerializer().serialize(orders.ShipmentBooked(order_id="o-9"))
    headers = {
        "event_type": "fakeapp.orders.ShipmentBooked",
        _PUBLISHER_MODULE_HEADER: "fakeapp.shipping",
    }

    await _deliver(path, "fakeapp.orders", "testbroker:shipped", payload, headers)
    assert (orders.seen, billing.shipped) == (["o-9"], [])

    await _deliver(path, "fakeapp.billing", "testbroker:shipped", payload, headers)
    assert (orders.seen, billing.shipped) == (["o-9"], ["o-9"])


def test_a_cohosted_modules_subscriptions_cover_only_its_own_listeners(make_fake_app) -> None:
    _host_orders_and_billing(make_fake_app)
    bus = _runtime.event_bus
    cfg = _runtime.config
    assert bus is not None and cfg is not None

    orders_targets = consumer_targets(_runtime.module_bus(bus, "fakeapp.orders"), cfg, "orders")
    billing_targets = consumer_targets(_runtime.module_bus(bus, "fakeapp.billing"), cfg, "billing")

    assert sorted(orders_targets) == ["fakeapp.orders.ShipmentBooked"]
    assert sorted(billing_targets) == [
        "fakeapp.orders.OrderPlaced",
        "fakeapp.orders.ShipmentBooked",
    ]


def test_the_worker_owns_the_listeners_of_every_cohosted_module(make_fake_app) -> None:
    _host_orders_and_billing(make_fake_app)

    assert outbox._local_listener_ids() == frozenset(
        {"fakeapp.orders.on_shipped", "fakeapp.billing.bill", "fakeapp.billing.on_shipped"}
    )


async def _deliver(
    path: str, module_package: str, target: str, payload: bytes, headers: dict[str, str]
) -> None:
    """Hand one broker message to ``module_package``'s consumer in this worker."""
    bus = _runtime.event_bus
    assert bus is not None
    view = _runtime.module_bus(bus, module_package)
    if path == "redis":
        fields = {b"data": payload}
        fields.update({f"h:{k}".encode(): v.encode() for k, v in headers.items()})
        consumer = _make_redis_consumer(FakeConsumerBroker(), view, targets=[target])
        await consumer._dispatch_one(target, b"1-0", fields)
        return
    polling = _make_polling_consumer(
        FakePollingBroker(), poll_interval_s=1.0, max_attempts=3, idle_wait=asyncio.sleep, bus=view
    )
    await polling._dispatch_one(
        {
            "id": "row-1",
            "target": target,
            "event_type": headers["event_type"],
            "payload": payload,
            "headers": json.dumps(headers),
        }
    )
