"""Acknowledgements sent before registration sites became part of listener ids."""

from __future__ import annotations

import asyncio
import json
from unittest.mock import AsyncMock

import pytest

from modulith.runtime import _PUBLISHER_MODULE_HEADER, _runtime
from modulith.serializers import JsonEventSerializer
from tests.test_broker_consumer import FakePollingBroker, _make_polling_consumer
from tests.test_consumer import FakeConsumerBroker, _make_consumer
from tests.test_cross_process import _DELIVERY_PATHS
from tests.test_registration_routing import _CONTRACTS, _worker


async def _consume(path, module, header):
    from fakeapp.contracts import Placed

    bus = _runtime.module_bus(_runtime.event_bus, f"fakeapp.{module}")
    serializer = JsonEventSerializer(allowed_event_types=[Placed])
    payload = serializer.serialize(Placed())
    headers = {"event_type": "fakeapp.contracts.Placed", _PUBLISHER_MODULE_HEADER: header}
    if path == "redis":
        broker = FakeConsumerBroker()
        consumer = _make_consumer(broker, bus, targets=["placed"], serializer=serializer)
        fields = {f"h:{k}".encode(): v.encode() for k, v in headers.items()}
        await consumer._dispatch_one("placed", b"1-0", {b"data": payload, **fields})
        assert broker.acked == [("placed", "1-0")]
    else:

        class RecordingBroker(FakePollingBroker):
            ack = AsyncMock()

        polling = RecordingBroker()
        reader = _make_polling_consumer(
            polling,
            poll_interval_s=1,
            max_attempts=3,
            idle_wait=asyncio.sleep,
            bus=bus,
            serializer=serializer,
        )
        await reader._dispatch_one(
            {
                "id": "1",
                "target": "placed",
                "event_type": headers["event_type"],
                "headers": json.dumps(headers) if path == "polling-json-headers" else headers,
                "payload": payload,
            }
        )
        polling.ack.assert_awaited_once()


@pytest.mark.parametrize("path", _DELIVERY_PATHS)
async def test_root_ack_selects_failed_partial_in_another_module_view(make_fake_app, path):
    make_fake_app(
        {"contracts": _CONTRACTS, "orders": "", "billing": ""},
        extra_files={
            "__init__.py": """
                from fakeapp.contracts import Placed, seen
                from modulith import listener
                @listener
                async def audit(event: Placed):
                    seen.append("audit")
            """,
            "billing/_manifest.py": """
                from fakeapp.contracts import bound
                from modulith import listener
                listener(bound)
            """,
        },
    )
    _worker("orders", "billing")
    from fakeapp.contracts import seen

    header = "fakeapp.orders,fakeapp.billing,fakeapp.audit"
    await _consume(path, "orders", header)
    await _consume(path, "billing", header)
    assert seen == ["partial"]


async def test_root_ack_does_not_suppress_the_defining_modules_listener(make_fake_app):
    make_fake_app(
        {
            "contracts": _CONTRACTS,
            "orders": """
                from fakeapp.contracts import Placed, seen
                async def send(event: Placed, *, tag="orders"):
                    seen.append(tag)
            """,
            "billing": "",
        },
        extra_files={
            "__init__.py": """
                from functools import partial
                from fakeapp.orders import send
                from modulith import listener
                listener(partial(send, tag="root"))
            """,
            "orders/_manifest.py": "from . import send\nfrom modulith import listener\nlistener(send)",
        },
    )
    _worker("orders")
    from fakeapp.contracts import seen

    for header in (
        "fakeapp.billing,fakeapp.orders.send",
        "fakeapp.billing,@listeners,fakeapp.orders.send",
        "fakeapp.billing,@listeners,fakeapp:fakeapp.orders.send",
    ):
        await _consume("redis", "orders", header)
        assert seen == ["orders"]
        seen.clear()


@pytest.mark.parametrize("path", _DELIVERY_PATHS)
@pytest.mark.parametrize("failed", [False, True])
async def test_legacy_timeout_partial_uses_package_ack(make_fake_app, path, failed):
    make_fake_app(
        {
            "contracts": _CONTRACTS,
            "orders": """
                from functools import partial
                from fakeapp.contracts import Placed, seen
                from modulith import listener
                async def send(event: Placed, *, tag):
                    seen.append(tag)
                listener(timeout=2)(partial(send, tag="timed"))
                import fakeapp.shared
            """,
            "billing": "",
        },
        extra_files={
            "shared.py": """
                from fakeapp.contracts import Placed, seen
                from modulith import listener
                @listener
                async def audit(event: Placed):
                    seen.append("audit")
            """
        },
    )
    _worker("orders", "billing")
    from fakeapp.contracts import seen

    header = "fakeapp.billing,fakeapp.shared.audit"
    if not failed:
        header = f"fakeapp.orders,{header}"
    await _consume(path, "orders", header)
    assert seen == (["timed"] if failed else [])


_SERVICE = """
class Service:
    def __init__(self, tag):
        self.tag = tag
    async def send(self, event: Placed):
        seen.append(self.tag)
"""


@pytest.mark.parametrize("path", _DELIVERY_PATHS)
async def test_early_manifest_import_cannot_redirect_a_historical_method(make_fake_app, path):
    from modulith.builtin import outbox

    def register(tag):
        return f"""
            from fakeapp.contracts import Service
            from modulith import listener
            listener(Service({tag!r}).send)
        """

    make_fake_app(
        {
            "contracts": _CONTRACTS + _SERVICE,
            "billing": "",
            "orders": "import fakeapp.shared_a",
            "returns": "import fakeapp.shared_b",
        },
        extra_files={
            "shared_a.py": register("one"),
            "shared_b.py": register("two"),
            "billing/_manifest.py": "import fakeapp.shared_a",
            "orders/_manifest.py": "import fakeapp.shared_b",
        },
    )
    _worker("billing", "orders", "returns")
    from fakeapp.contracts import Placed, seen

    # The old worker loaded all three initializers first. Orders then owned
    # 'one'. Today's orders listener is 'two', which still needs its retry.
    old = "fakeapp.orders:fakeapp.contracts.Service.send"
    assert old not in outbox._listener_bindings(Placed)
    await _consume(path, "orders", f"fakeapp.billing,fakeapp.orders,@listeners,{old}")
    assert seen == ["two"]


@pytest.mark.parametrize("path", _DELIVERY_PATHS)
@pytest.mark.parametrize("same_owner", [True, False])
async def test_marked_method_alias_must_identify_one_binding(make_fake_app, path, same_owner):
    def register(tag):
        return f"""
            from fakeapp.contracts import Service
            from modulith import listener
            listener(Service({tag!r}).send)
        """

    make_fake_app(
        {
            "contracts": _CONTRACTS + _SERVICE,
            "orders": "import fakeapp.shared" + ("\nimport fakeapp.other" if same_owner else ""),
            "billing": "" if same_owner else "import fakeapp.other",
        },
        extra_files={"shared.py": register("one"), "other.py": register("two")},
    )
    _worker("orders", "billing")
    from fakeapp.contracts import seen

    old = "fakeapp.orders,fakeapp.billing,@listeners,fakeapp.orders:fakeapp.contracts.Service.send"
    await _consume(path, "orders", old)
    if not same_owner:
        await _consume(path, "billing", old)
    assert sorted(seen) == (["one", "two"] if same_owner else ["two"])

    seen.clear()
    current = old.replace("fakeapp.orders:", "fakeapp.shared:")
    await _consume(path, "orders", current)
    if not same_owner:
        await _consume(path, "billing", current)
    assert seen == ["two"]
