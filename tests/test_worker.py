"""Tests for the per-module worker factory (``modulith._worker.create_app``).

In process-per-module topology the supervisor spawns one uvicorn process per
module, each calling ``create_app()`` via ``--factory``. The defining property
is *selective import*: a worker imports ONLY its configured module (plus the
shared ``contracts`` module) — never its siblings — which is what gives each
worker its own process, import graph, and GIL.

These tests build a fake app on disk and drive ``create_app`` through a real
FastAPI ``TestClient``, asserting the health endpoint, router mounting, the
required-env contract, and the selective-import guarantee. Cross-process broker
routing is a separate concern (covered with the topology/proxy work).
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import os
import sqlite3
import subprocess
import sys
import time
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import httpx
import pytest
from fastapi.testclient import TestClient

import modulith._worker as worker_module
from modulith import (
    ConfigurationError,
    Consumer,
    ConsumerSpec,
    EventPublication,
    configure,
    publish,
)
from modulith._worker import (
    AccessLogQueryFilter,
    LogTargetQueryFilter,
    _build_consumer,
    create_app,
    health_identity,
    identity_proof,
    install_access_log_filter,
)
from modulith.adapters.db_broker import NoSubscribersError
from modulith.adapters.shm_broker import ShmBroker, ShmConsumer
from modulith.builtin import outbox
from modulith.config import DEFAULT_MAX_PAYLOAD_BYTES
from modulith.protocols import ConsumerHealth, ConsumerStatus
from modulith.proxy import RoutingRule, create_proxy_app
from modulith.runtime import _runtime
from modulith.serializers import JsonEventSerializer

from conftest import _free_port, _serve


class _NoopBroker:
    async def publish(
        self,
        target: str,
        payload: bytes,
        headers: dict[str, str] | None = None,
    ) -> None:
        pass

    async def close(self) -> None:
        pass


class _NoopConsumer:
    async def start(self) -> None:
        pass

    async def stop(self) -> None:
        pass


def _set_worker_env(monkeypatch, module: str, package: str = "fakeapp") -> None:
    monkeypatch.setenv("MODULITH_MODULE", module)
    monkeypatch.setenv("MODULITH_APP_PACKAGE", package)
    # create_app() configures topology="processes", which now (correctly)
    # requires a real cross-process broker — the in-memory default can't carry
    # events between worker processes. These tests exercise only HTTP app
    # construction (no publishing), so a non-memory broker *name* satisfies the
    # config invariant; no adapter claims this scheme, so it stays unregistered
    # and inert (no connection ever attempted). Cross-process broker routing is
    # covered in test_cross_process.py.
    monkeypatch.setenv("MODULITH_BROKER", "test-noop-broker")


# ---------------------------------------------------------------------------
# env contract
# ---------------------------------------------------------------------------


def test_a_worker_without_fastapi_names_the_command_that_installs_it(monkeypatch) -> None:
    _set_worker_env(monkeypatch, "orders")
    monkeypatch.setitem(sys.modules, "fastapi", None)

    with pytest.raises(ConfigurationError, match=r"needs fastapi.*pip install 'modupy\[fastapi\]'"):
        create_app()


def test_missing_env_raises(monkeypatch) -> None:
    monkeypatch.delenv("MODULITH_MODULE", raising=False)
    monkeypatch.delenv("MODULITH_APP_PACKAGE", raising=False)

    with pytest.raises(RuntimeError, match="MODULITH_MODULE"):
        create_app()


# ---------------------------------------------------------------------------
# uvicorn access log: no query strings
# ---------------------------------------------------------------------------

# uvicorn's access record: client, method, request target, HTTP version, status.
_ACCESS_MSG = '%s - "%s %s HTTP/%s" %d'


class _Lines(logging.Handler):
    def __init__(self) -> None:
        super().__init__()
        self.lines: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.lines.append(record.getMessage())


def _capturing(name: str) -> Iterator[_Lines]:
    logger = logging.getLogger(name)
    filters, handlers = logger.filters[:], logger.handlers[:]
    level, propagate = logger.level, logger.propagate
    capture = _Lines()
    logger.filters.clear()
    logger.handlers[:] = [capture]
    logger.setLevel(logging.INFO)
    logger.propagate = False
    yield capture
    logger.filters[:] = filters
    logger.handlers[:] = handlers
    logger.setLevel(level)
    logger.propagate = propagate


@pytest.fixture
def access_log() -> Iterator[_Lines]:
    """uvicorn's access logger with no filters and one capturing handler.

    Every ``create_app()`` in this module leaves the filters installed, so without
    the reset a test would see a filter an earlier test put there.
    """
    yield from _capturing("uvicorn.access")


@pytest.fixture
def error_log() -> Iterator[_Lines]:
    """The same for ``uvicorn.error``, which carries the WebSocket handshake lines."""
    yield from _capturing("uvicorn.error")


def _access_record(target: str) -> logging.LogRecord:
    args = ("127.0.0.1:51234", "GET", target, "1.1", 200)
    return logging.LogRecord("uvicorn.access", logging.INFO, __file__, 0, _ACCESS_MSG, args, None)


@pytest.mark.parametrize(
    ("target", "logged_target"),
    [
        ("/orders/42?token=hunter2&page=2", "/orders/42"),
        ("/orders/42", "/orders/42"),
        ("/orders?next=/a?b=c", "/orders"),
        ("/a%3Fb?token=hunter2", "/a%3Fb"),
    ],
    ids=[
        "with-query",
        "without-query",
        "question-mark-only-in-query",
        "encoded-question-mark-in-path",
    ],
)
def test_access_log_filter_drops_the_query_string_and_keeps_the_rest(
    target: str, logged_target: str
) -> None:
    record = _access_record(target)

    assert AccessLogQueryFilter().filter(record) is True
    assert record.getMessage() == f'127.0.0.1:51234 - "GET {logged_target} HTTP/1.1" 200'


def test_access_log_filter_leaves_a_record_that_is_not_an_access_line_alone() -> None:
    record = logging.LogRecord("uvicorn.access", logging.INFO, __file__, 0, "why?", (), None)

    assert AccessLogQueryFilter().filter(record) is True
    assert record.getMessage() == "why?"


def test_installing_the_access_log_filter_twice_keeps_one_filter_per_logger(
    access_log: _Lines, error_log: _Lines
) -> None:
    install_access_log_filter()
    install_access_log_filter()

    assert [type(f) for f in logging.getLogger("uvicorn.access").filters] == [AccessLogQueryFilter]
    assert [type(f) for f in logging.getLogger("uvicorn.error").filters] == [LogTargetQueryFilter]


async def test_the_supervisors_liveness_poll_leaves_no_access_line(
    make_fake_app, monkeypatch, access_log: _Lines
) -> None:
    import uvicorn

    from modulith.supervisor import _health_answer

    make_fake_app({"orders": ""})
    _set_worker_env(monkeypatch, "orders")
    port = _free_port()
    server = uvicorn.Server(
        uvicorn.Config(create_app(), host="127.0.0.1", port=port, log_config=None, log_level="info")
    )
    serving = asyncio.create_task(server.serve())
    try:
        while not server.started:
            assert not serving.done(), serving.exception()
            await asyncio.sleep(0.02)

        assert await _health_answer("127.0.0.1", port, 5.0) is True
        async with httpx.AsyncClient() as client:
            await client.get(f"http://127.0.0.1:{port}/health")
    finally:
        server.should_exit = True
        await serving

    assert [line.split(" - ", 1)[1] for line in access_log.lines] == ['"GET /health HTTP/1.1" 200']


def test_create_app_hides_query_strings_in_the_access_log(
    make_fake_app, monkeypatch, access_log: _Lines
) -> None:
    make_fake_app({"orders": ""})
    _set_worker_env(monkeypatch, "orders")

    create_app()
    logging.getLogger("uvicorn.access").info(
        _ACCESS_MSG, "127.0.0.1:51234", "GET", "/orders/42?token=hunter2", "1.1", 200
    )

    assert access_log.lines == ['127.0.0.1:51234 - "GET /orders/42 HTTP/1.1" 200']


# uvicorn's three WebSocket protocols log the handshake on ``uvicorn.error`` with
# these templates: client, request target and, for a rejection that carries a
# response, its status.
@pytest.mark.parametrize(
    ("message", "extra", "logged"),
    [
        ('%s - "WebSocket %s" [accepted]', (), '"WebSocket {target}" [accepted]'),
        ('%s - "WebSocket %s" 403', (), '"WebSocket {target}" 403'),
        ('%s - "WebSocket %s" %d', (404,), '"WebSocket {target}" 404'),
    ],
    ids=["accepted", "closed-403", "rejected-with-status"],
)
@pytest.mark.parametrize(
    ("target", "logged_target"),
    [
        ("/ws/42?token=hunter2&room=a", "/ws/42"),
        ("/ws/42", "/ws/42"),
        ("/ws?next=/a?b=c", "/ws"),
    ],
    ids=["with-query", "without-query", "question-mark-only-in-query"],
)
def test_websocket_handshake_lines_lose_the_query_string(
    error_log: _Lines,
    message: str,
    extra: tuple[int, ...],
    logged: str,
    target: str,
    logged_target: str,
) -> None:
    install_access_log_filter()

    logging.getLogger("uvicorn.error").info(message, "127.0.0.1:51234", target, *extra)

    assert error_log.lines == [f"127.0.0.1:51234 - {logged.format(target=logged_target)}"]


def test_other_uvicorn_error_lines_keep_their_question_marks(error_log: _Lines) -> None:
    install_access_log_filter()

    logging.getLogger("uvicorn.error").error(
        "ASGI callable should return None, but returned '%s'.", "what?x"
    )

    assert error_log.lines == ["ASGI callable should return None, but returned 'what?x'."]


def test_create_app_hides_query_strings_in_websocket_handshake_lines(
    make_fake_app, monkeypatch, error_log: _Lines
) -> None:
    make_fake_app({"orders": ""})
    _set_worker_env(monkeypatch, "orders")

    create_app()
    logging.getLogger("uvicorn.error").info(
        '%s - "WebSocket %s" [accepted]', "127.0.0.1:51234", "/orders/ws?token=hunter2"
    )

    assert error_log.lines == ['127.0.0.1:51234 - "WebSocket /orders/ws" [accepted]']


# ---------------------------------------------------------------------------
# health endpoint
# ---------------------------------------------------------------------------


def test_health_endpoint_reports_module(make_fake_app, monkeypatch) -> None:
    make_fake_app({"orders": "", "inventory": ""})
    _set_worker_env(monkeypatch, "orders")

    app = create_app()
    with TestClient(app) as client:
        resp = client.get("/health")

    assert resp.status_code == 200
    assert resp.json() == {"status": "ok", "module": "orders"}


@pytest.mark.parametrize("status", ["starting", "degraded", "failed", "stopped"])
def test_health_endpoint_returns_503_when_consumer_is_not_ready(
    make_fake_app,
    monkeypatch,
    status: ConsumerStatus,
) -> None:
    class UnreadyConsumer:
        async def start(self) -> None:
            pass

        async def stop(self) -> None:
            pass

        def health(self) -> ConsumerHealth:
            return ConsumerHealth(ready=False, status=status, detail="not ready")

    make_fake_app({"orders": ""})
    _set_worker_env(monkeypatch, "orders")
    monkeypatch.setattr(
        worker_module,
        "_build_consumer",
        lambda _module, _consumer_name: UnreadyConsumer(),
    )

    app = create_app()
    with TestClient(app) as client:
        response = client.get("/health")

    assert response.status_code == 503
    assert response.json() == {
        "status": status,
        "module": "orders",
        "ready": False,
        "detail": "not ready",
    }


def test_health_endpoint_returns_200_when_consumer_is_ready(make_fake_app, monkeypatch) -> None:
    class ReadyConsumer:
        async def start(self) -> None:
            pass

        async def stop(self) -> None:
            pass

        def health(self) -> ConsumerHealth:
            return ConsumerHealth(ready=True, status="ready")

    make_fake_app({"orders": ""})
    _set_worker_env(monkeypatch, "orders")
    monkeypatch.setattr(
        worker_module,
        "_build_consumer",
        lambda _module, _consumer_name: ReadyConsumer(),
    )

    app = create_app()
    with TestClient(app) as client:
        response = client.get("/health")

    assert response.status_code == 200
    assert response.json() == {
        "status": "ready",
        "module": "orders",
        "ready": True,
    }


def test_health_endpoint_keeps_legacy_consumer_usable(make_fake_app, monkeypatch, caplog) -> None:
    class LegacyConsumer:
        async def start(self) -> None:
            pass

        async def stop(self) -> None:
            pass

    make_fake_app({"orders": ""})
    _set_worker_env(monkeypatch, "orders")
    monkeypatch.setattr(
        worker_module,
        "_build_consumer",
        lambda _module, _consumer_name: LegacyConsumer(),
    )

    app = create_app()
    with TestClient(app) as client:
        response = client.get("/health")
        repeated_response = client.get("/health")

    assert response.status_code == 200
    assert response.json() == {
        "status": "unknown",
        "module": "orders",
        "warning": "consumer does not expose health",
    }
    assert repeated_response.json() == response.json()
    warnings = [
        record
        for record in caplog.records
        if record.name == "modulith.worker" and "readiness is unknown" in record.message
    ]
    assert len(warnings) == 1


def test_worker_identity_is_unique_per_app_construction(make_fake_app, monkeypatch) -> None:
    identities: list[str] = []

    def capture_identity(_module: str, consumer_name: str) -> None:
        identities.append(consumer_name)

    make_fake_app({"orders": ""})
    _set_worker_env(monkeypatch, "orders")
    monkeypatch.setattr(worker_module, "_build_consumer", capture_identity)

    first_app = create_app()
    with TestClient(first_app):
        pass

    _runtime._reset_for_testing()
    second_app = create_app()
    with TestClient(second_app):
        pass

    assert len(identities) == 2
    assert identities[0] != identities[1]
    for identity in identities:
        module_name, separator, unique_id = identity.partition(":")
        assert module_name == "orders"
        assert separator == ":"
        assert len(unique_id) == 32
        int(unique_id, 16)


def test_health_state_is_scoped_to_each_app_lifespan(make_fake_app, monkeypatch) -> None:
    class StatefulConsumer:
        def __init__(self, health: ConsumerHealth) -> None:
            self._health = health

        async def start(self) -> None:
            pass

        async def stop(self) -> None:
            pass

        def health(self) -> ConsumerHealth:
            return self._health

    consumers = iter(
        [
            StatefulConsumer(ConsumerHealth(ready=True, status="ready")),
            StatefulConsumer(
                ConsumerHealth(ready=False, status="degraded", detail="broker unavailable")
            ),
        ]
    )
    make_fake_app({"orders": ""})
    _set_worker_env(monkeypatch, "orders")
    monkeypatch.setattr(
        worker_module,
        "_build_consumer",
        lambda _module, _consumer_name: next(consumers),
    )

    first_app = create_app()
    _runtime._reset_for_testing()
    second_app = create_app()

    with TestClient(first_app) as first_client, TestClient(second_app) as second_client:
        assert second_client.get("/health").status_code == 503
        first_response = first_client.get("/health")

    assert first_response.status_code == 200
    assert first_response.json()["status"] == "ready"


class _FixedHealthConsumer:
    """Consumer that reports ``snapshot`` until a test replaces it."""

    def __init__(self, snapshot: ConsumerHealth) -> None:
        self.snapshot = snapshot

    async def start(self) -> None:
        pass

    async def stop(self) -> None:
        pass

    def health(self) -> ConsumerHealth:
        return self.snapshot


def _worker_with_consumer(make_fake_app, monkeypatch, consumer: _FixedHealthConsumer) -> Any:
    make_fake_app({"orders": ""})
    _set_worker_env(monkeypatch, "orders")
    monkeypatch.setattr(worker_module, "_build_consumer", lambda _module, _name: consumer)
    return create_app()


def test_health_cuts_a_huge_consumer_detail_and_logs_the_full_text(
    make_fake_app, monkeypatch, caplog
) -> None:
    error = "write failed: " + "x" * (200 * 1024)
    consumer = _FixedHealthConsumer(ConsumerHealth(ready=False, status="failed", detail=error))
    app = _worker_with_consumer(make_fake_app, monkeypatch, consumer)

    with caplog.at_level(logging.WARNING, logger="modulith.worker"):
        with TestClient(app) as client:
            caplog.clear()
            response = client.get("/health")

    body = response.json()
    assert response.status_code == 503
    assert body == {
        "status": "failed",
        "module": "orders",
        "ready": False,
        "detail": error[:1021] + "...",
    }
    assert len(response.content) < 2048
    logged = [r.getMessage() for r in caplog.records if r.name == "modulith.worker"]
    assert [error in message for message in logged] == [True]


@pytest.mark.parametrize(
    ("detail", "shown", "logged_count"),
    [
        pytest.param("a" * 1024, "a" * 1024, 0, id="at-the-bound"),
        pytest.param("b" * 1025, "b" * 1021 + "...", 1, id="one-past-the-bound"),
    ],
)
def test_health_cuts_a_detail_only_past_1024_characters(
    make_fake_app, monkeypatch, caplog, detail: str, shown: str, logged_count: int
) -> None:
    consumer = _FixedHealthConsumer(ConsumerHealth(ready=False, status="degraded", detail=detail))
    app = _worker_with_consumer(make_fake_app, monkeypatch, consumer)

    with caplog.at_level(logging.WARNING, logger="modulith.worker"):
        with TestClient(app) as client:
            caplog.clear()
            response = client.get("/health")

    assert response.json()["detail"] == shown
    logged = [r for r in caplog.records if r.name == "modulith.worker"]
    assert len(logged) == logged_count


def test_health_logs_a_cut_detail_once_however_often_it_is_polled(
    make_fake_app, monkeypatch, caplog
) -> None:
    first = "first " + "x" * 5000
    second = "second " + "y" * 5000
    consumer = _FixedHealthConsumer(ConsumerHealth(ready=False, status="failed", detail=first))
    app = _worker_with_consumer(make_fake_app, monkeypatch, consumer)

    with caplog.at_level(logging.WARNING, logger="modulith.worker"):
        with TestClient(app) as client:
            caplog.clear()
            for _ in range(3):
                client.get("/health")
            consumer.snapshot = ConsumerHealth(ready=False, status="failed", detail=second)
            for _ in range(2):
                client.get("/health")

    logged = [r.getMessage() for r in caplog.records if r.name == "modulith.worker"]
    assert len(logged) == 2
    assert first in logged[0] and second in logged[1]


async def test_the_proxy_still_verifies_a_worker_whose_consumer_failed_with_a_huge_error(
    make_fake_app, monkeypatch
) -> None:
    make_fake_app(
        {
            "orders": """
                from fastapi import APIRouter

                router = APIRouter()

                @router.get("/x")
                async def x():
                    return {"ok": True}
            """
        }
    )
    _set_worker_env(monkeypatch, "orders")
    monkeypatch.setenv("MODULITH_DEPLOYMENT_TOKEN", "tok")
    huge = "write failed: " + "x" * (200 * 1024)
    consumer = _FixedHealthConsumer(ConsumerHealth(ready=False, status="failed", detail=huge))
    monkeypatch.setattr(worker_module, "_build_consumer", lambda _module, _name: consumer)
    port = _free_port()
    server, task = await _serve(create_app(), port, "h11")
    url = f"http://127.0.0.1:{port}"
    rule = RoutingRule(prefix="/orders", backend_url=url)
    proxy_app = create_proxy_app([rule], deployment_token="tok")
    try:
        async with proxy_app.router.lifespan_context(proxy_app):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=proxy_app), base_url="http://proxy"
            ) as c:
                served = await c.get("/orders/x")
                verified = rule.is_verified(url)
                readiness = await c.get("/_modulith/health")
    finally:
        server.should_exit = True
        await task

    assert (served.status_code, served.json()) == (200, {"ok": True})
    assert verified
    assert (readiness.status_code, readiness.json()["backends"]) == (503, {"/orders": "unhealthy"})


# ---------------------------------------------------------------------------
# selective import — the core correctness property
# ---------------------------------------------------------------------------


def test_only_configured_module_is_imported(make_fake_app, monkeypatch) -> None:
    make_fake_app({"orders": "", "inventory": ""})
    _set_worker_env(monkeypatch, "orders")

    create_app()

    assert "fakeapp.orders" in sys.modules
    assert "fakeapp.inventory" not in sys.modules  # sibling NOT imported


_SIBLING_IMPORT_APP = {
    "contracts": """
        from dataclasses import dataclass
        from modulith import event

        RUNS: list[str] = []

        @event
        @dataclass(frozen=True)
        class PaymentReceived:
            payment_id: str

        @event
        @dataclass(frozen=True)
        class NoteSent:
            note_id: str

        @event
        @dataclass(frozen=True)
        class Audited:
            audit_id: str
    """,
    "orders": """
        from modulith import listener
        from fakeapp.contracts import RUNS, NoteSent, PaymentReceived

        def order_label(order_id: str) -> str:
            return f"order-{order_id}"

        @listener
        async def on_payment(event: PaymentReceived) -> None:
            RUNS.append("orders.on_payment")

        @listener
        async def on_note(event: NoteSent) -> None:
            RUNS.append("orders.on_note")
    """,
    "notifications": """
        from modulith import listener
        from fakeapp.contracts import RUNS, PaymentReceived
        from fakeapp.orders import order_label
        import fakeapp.shared_listeners

        @listener
        async def notify_payment(event: PaymentReceived) -> None:
            RUNS.append("notifications.notify_payment")
    """,
}

_SHARED_LISTENERS = {
    "shared_listeners.py": """
        from modulith import listener
        from fakeapp.contracts import RUNS, Audited

        @listener
        async def audit(event: Audited) -> None:
            RUNS.append("shared.audit")
    """
}


class _CapturingBroker(_NoopBroker):
    def __init__(self) -> None:
        self.targets: list[str] = []

    async def publish(
        self,
        target: str,
        payload: bytes,
        headers: dict[str, str] | None = None,
    ) -> None:
        self.targets.append(target)


def _sibling_importing_worker(make_fake_app, monkeypatch) -> tuple[Any, _CapturingBroker]:
    make_fake_app(_SIBLING_IMPORT_APP, extra_files=_SHARED_LISTENERS)
    _set_worker_env(monkeypatch, "notifications")
    create_app()
    broker = _CapturingBroker()
    assert _runtime.broker_registry is not None
    _runtime.broker_registry.register("test-noop-broker", broker)
    return sys.modules["fakeapp.contracts"], broker


def test_sibling_listener_imported_by_module_is_not_dispatched_by_worker(
    make_fake_app, monkeypatch
) -> None:
    contracts, _ = _sibling_importing_worker(make_fake_app, monkeypatch)
    assert "fakeapp.orders" in sys.modules  # the sibling really was imported

    asyncio.run(_runtime.dispatch_local(contracts.PaymentReceived("p1"), _runtime.event_bus))

    assert contracts.RUNS == ["notifications.notify_payment"]


def test_sibling_owned_event_published_by_worker_routes_to_broker(
    make_fake_app, monkeypatch
) -> None:
    contracts, broker = _sibling_importing_worker(make_fake_app, monkeypatch)

    asyncio.run(_runtime.publish(contracts.NoteSent("n1")))

    assert contracts.RUNS == []
    assert broker.targets == ["fakeapp.contracts.NoteSent"]


def test_worker_consumes_only_its_own_modules_event_types(make_fake_app, monkeypatch) -> None:
    contracts, _ = _sibling_importing_worker(make_fake_app, monkeypatch)
    specs: list[ConsumerSpec] = []

    def _capture(spec: ConsumerSpec) -> _NoopConsumer:
        specs.append(spec)
        return _NoopConsumer()

    assert _runtime.consumer_registry is not None
    _runtime.consumer_registry.register("test-noop-broker", _capture)

    assert _build_consumer("notifications") is not None

    assert sorted(specs[0].targets) == [
        "fakeapp.contracts.Audited",
        "fakeapp.contracts.PaymentReceived",
    ]
    serializer = specs[0].serializer
    note = serializer.serialize(contracts.NoteSent("n1"))
    with pytest.raises(Exception, match="NoteSent"):
        serializer.deserialize(note, "fakeapp.contracts.NoteSent")
    payment = serializer.serialize(contracts.PaymentReceived("p1"))
    assert serializer.deserialize(payment, "fakeapp.contracts.PaymentReceived") == (
        contracts.PaymentReceived("p1")
    )


def test_listener_outside_module_packages_still_runs_in_importing_worker(
    make_fake_app, monkeypatch
) -> None:
    contracts, _ = _sibling_importing_worker(make_fake_app, monkeypatch)

    async def plugin_listener(event: Any) -> None:
        contracts.RUNS.append("plugin")

    _runtime.register_listener(contracts.Audited, plugin_listener)
    asyncio.run(_runtime.dispatch_local(contracts.Audited("a1"), _runtime.event_bus))

    assert sorted(contracts.RUNS) == ["plugin", "shared.audit"]


def test_module_imported_by_entry_point_plugin_at_bootstrap_keeps_its_listeners(
    make_fake_app, monkeypatch, tmp_path
) -> None:
    dist_info = tmp_path / "fakeapp_routing-1.0.dist-info"
    dist_info.mkdir()
    (dist_info / "METADATA").write_text(
        "Metadata-Version: 2.1\nName: fakeapp-routing\nVersion: 1.0\n"
    )
    (dist_info / "entry_points.txt").write_text("[modulith]\nfakeapp_routing = fakeapp.routing\n")
    make_fake_app(
        {
            "contracts": """
                from dataclasses import dataclass
                from modulith import event

                RUNS: list[str] = []

                @event
                @dataclass(frozen=True)
                class OrderPlaced:
                    order_id: str
            """,
            "orders": """
                from modulith import listener
                from fakeapp.contracts import RUNS, OrderPlaced

                @listener
                async def on_placed(event: OrderPlaced) -> None:
                    RUNS.append("orders.on_placed")
            """,
            "inventory": """
                from modulith import listener
                from fakeapp.contracts import RUNS, OrderPlaced
                import fakeapp.orders

                @listener
                async def on_placed(event: OrderPlaced) -> None:
                    RUNS.append("inventory.on_placed")
            """,
        },
        extra_files={
            "routing.py": """
                from modulith import listener
                from fakeapp.contracts import RUNS, OrderPlaced
                import fakeapp.orders

                @listener
                async def audit(event: OrderPlaced) -> None:
                    RUNS.append("routing.audit")
            """
        },
    )
    _set_worker_env(monkeypatch, "inventory")

    create_app()

    assert _runtime.plugin_manager.has_plugin("fakeapp_routing")
    contracts = sys.modules["fakeapp.contracts"]
    asyncio.run(_runtime.dispatch_local(contracts.OrderPlaced("o1"), _runtime.event_bus))
    assert sorted(contracts.RUNS) == ["inventory.on_placed", "routing.audit"]


def _namespace_helper_worker(
    make_fake_app, monkeypatch, *, sibling_imports_helpers: bool = False
) -> Any:
    sibling_imports = (
        "import fakeapp.shared\n                import fakeapp.common.audit"
        if sibling_imports_helpers
        else ""
    )
    make_fake_app(
        {
            "contracts": """
                from dataclasses import dataclass
                from modulith import event

                RUNS: list[str] = []

                @event
                @dataclass(frozen=True)
                class OrderPlaced:
                    order_id: str

                @event
                @dataclass(frozen=True)
                class Audited:
                    audit_id: str
            """,
            "orders": f"""
                from modulith import listener
                from fakeapp.contracts import RUNS, OrderPlaced
                {sibling_imports}

                @listener
                async def on_placed(event: OrderPlaced) -> None:
                    RUNS.append("orders.on_placed")
            """,
            "notifications": """
                from modulith import listener
                from fakeapp.contracts import RUNS, OrderPlaced
                import fakeapp.orders
                import fakeapp.shared
                import fakeapp.common.audit

                @listener
                async def on_placed(event: OrderPlaced) -> None:
                    RUNS.append("notifications.on_placed")
            """,
        },
        extra_files={
            "common/audit.py": """
                from modulith import listener
                from fakeapp.contracts import RUNS, Audited, OrderPlaced

                @listener
                async def audit_placed(event: OrderPlaced) -> None:
                    RUNS.append("common.audit_placed")

                @listener
                async def audit(event: Audited) -> None:
                    RUNS.append("common.audit")
            """,
            "shared.py": """
                from modulith import listener
                from fakeapp.contracts import RUNS, OrderPlaced

                @listener
                async def share_placed(event: OrderPlaced) -> None:
                    RUNS.append("shared.share_placed")
            """,
        },
    )
    _set_worker_env(monkeypatch, "notifications")
    create_app()
    assert _runtime.broker_registry is not None
    _runtime.broker_registry.register("test-noop-broker", _NoopBroker())
    return sys.modules["fakeapp.contracts"]


def test_namespace_folder_listener_runs_in_importing_worker(make_fake_app, monkeypatch) -> None:
    contracts = _namespace_helper_worker(make_fake_app, monkeypatch)
    assert sys.modules["fakeapp.common"].__file__ is None  # a PEP 420 namespace folder
    assert "fakeapp.orders" in sys.modules  # the sibling really was imported

    asyncio.run(_runtime.dispatch_local(contracts.OrderPlaced("o1"), _runtime.event_bus))

    assert sorted(contracts.RUNS) == [
        "common.audit_placed",
        "notifications.on_placed",
        "shared.share_placed",
    ]


def test_helper_listener_belongs_to_sibling_whose_import_loaded_it_first(
    make_fake_app, monkeypatch
) -> None:
    contracts = _namespace_helper_worker(make_fake_app, monkeypatch, sibling_imports_helpers=True)
    audit = sys.modules["fakeapp.common.audit"]
    shared = sys.modules["fakeapp.shared"]
    notifications = sys.modules["fakeapp.notifications"]
    bus = _runtime.event_bus
    assert bus is not None

    assert _runtime._listener_owners[audit.audit_placed] == "fakeapp.orders"
    assert _runtime._listener_owners[shared.share_placed] == "fakeapp.orders"
    assert _runtime.local_listeners(bus.listeners_for(contracts.OrderPlaced)) == [
        notifications.on_placed
    ]
    assert _runtime.local_listeners(bus.listeners_for(contracts.Audited)) == []

    asyncio.run(_runtime.dispatch_local(contracts.OrderPlaced("o1"), bus))

    assert contracts.RUNS == ["notifications.on_placed"]


def test_worker_consumes_event_types_of_namespace_folder_listeners(
    make_fake_app, monkeypatch
) -> None:
    _namespace_helper_worker(make_fake_app, monkeypatch)
    specs: list[ConsumerSpec] = []

    def _capture(spec: ConsumerSpec) -> _NoopConsumer:
        specs.append(spec)
        return _NoopConsumer()

    assert _runtime.consumer_registry is not None
    _runtime.consumer_registry.register("test-noop-broker", _capture)

    assert _build_consumer("notifications") is not None

    assert sorted(specs[0].targets) == [
        "fakeapp.contracts.Audited",
        "fakeapp.contracts.OrderPlaced",
    ]


class _SessionScopedStore:
    def __init__(self) -> None:
        self.rows: dict[Any, EventPublication] = {}

    async def save(self, publication: EventPublication) -> None:
        self.rows[publication.id] = publication

    async def mark_complete(self, publication_id: Any) -> None:
        self.rows.pop(publication_id, None)


def test_transactional_publish_in_worker_skips_sibling_listeners(
    make_fake_app, monkeypatch
) -> None:
    contracts, _ = _sibling_importing_worker(make_fake_app, monkeypatch)
    store = _SessionScopedStore()
    outbox.configure(store, JsonEventSerializer(), start_loop=False)  # type: ignore[arg-type]
    orders_on_note = sys.modules["fakeapp.orders"].on_note
    persisted: list[str | None] = []

    async def scenario() -> None:
        token = outbox._current_session.set(object())
        try:
            await _runtime.publish(contracts.NoteSent("n1"))
        finally:
            outbox._current_session.reset(token)
        persisted.extend(row.listener for row in store.rows.values())
        sibling_row = EventPublication(
            id=uuid4(),
            payload=JsonEventSerializer().serialize(contracts.NoteSent("n2")),
            event_type="fakeapp.contracts.NoteSent",
            listener=outbox._listener_id(orders_on_note),
            published_at=datetime.now(UTC),
        )
        await outbox._dispatch_publication(sibling_row)

    asyncio.run(scenario())

    assert (persisted, contracts.RUNS) == (
        ["__modulith.broker_route__:test-noop-broker:fakeapp.contracts.NoteSent"],
        [],
    )


# ---------------------------------------------------------------------------
# router mounting
# ---------------------------------------------------------------------------


def test_module_router_is_mounted_under_module_prefix(make_fake_app, monkeypatch) -> None:
    make_fake_app(
        {
            "orders": """
                from fastapi import APIRouter

                router = APIRouter()

                @router.get("/ping")
                async def ping() -> dict[str, bool]:
                    return {"pong": True}
            """
        }
    )
    _set_worker_env(monkeypatch, "orders")

    app = create_app()
    with TestClient(app) as client:
        resp = client.get("/orders/ping")

    assert resp.status_code == 200
    assert resp.json() == {"pong": True}


def test_a_check_on_the_module_router_still_guards_its_routes_in_a_worker(
    make_fake_app, monkeypatch
) -> None:
    """A worker never runs main.py, so its middleware is gone; the README sends
    login checks to the module's router instead, which the worker mounts."""
    make_fake_app(
        {
            "orders": """
                from fastapi import APIRouter, Depends, Header, HTTPException

                async def require_user(authorization: str = Header(default="")) -> None:
                    if authorization != "Bearer alice":
                        raise HTTPException(status_code=401)

                router = APIRouter(dependencies=[Depends(require_user)])

                @router.get("/ping")
                async def ping() -> dict[str, bool]:
                    return {"pong": True}
            """
        }
    )
    _set_worker_env(monkeypatch, "orders")

    app = create_app()
    with TestClient(app) as client:
        anonymous = client.get("/orders/ping")
        signed_in = client.get("/orders/ping", headers={"authorization": "Bearer alice"})

    assert anonymous.status_code == 401
    assert signed_in.status_code == 200


def test_module_without_router_warns_naming_module_and_attribute(
    make_fake_app, monkeypatch, caplog
) -> None:
    """A module with no ``router`` attribute produced a worker that booted,
    reported healthy, and 404'd every request under its prefix without a word
    anywhere. The worker must say what it looked for and where, at WARNING:
    this module has no listener either, so nothing it does explains the gap."""
    make_fake_app({"orders": ""})
    _set_worker_env(monkeypatch, "orders")
    caplog.set_level("WARNING", logger="modulith.worker")

    app = create_app()
    with TestClient(app) as client:
        assert client.get("/orders/anything").status_code == 404

    warnings = [r.getMessage() for r in caplog.records if r.name == "modulith.worker"]
    assert any("'router'" in m and "fakeapp.orders" in m and "404" in m for m in warnings), (
        f"no diagnosable warning about the missing router: {warnings}"
    )


def test_module_with_router_does_not_warn(make_fake_app, monkeypatch, caplog) -> None:
    """The companion guard: a module that DOES expose a router must stay
    silent at WARNING, so the missing-router warning keeps its signal."""
    make_fake_app(
        {
            "orders": """
                from fastapi import APIRouter

                router = APIRouter()

                @router.get("/ping")
                async def ping() -> dict[str, bool]:
                    return {"pong": True}
            """
        }
    )
    _set_worker_env(monkeypatch, "orders")
    caplog.set_level("WARNING", logger="modulith.worker")

    create_app()

    assert [r.getMessage() for r in caplog.records if r.name == "modulith.worker"] == []


# ---------------------------------------------------------------------------
# docs / OpenAPI URLs
#
# The reverse proxy forwards /<module>/* to this worker and nothing else, so
# FastAPI's default doc paths are unreachable from the public port. The worker
# serves them under its own module prefix instead. tests/test_worker_docs_urls.py
# proves the same URLs answer through a real proxy on a real socket.
# ---------------------------------------------------------------------------


def test_docs_and_schema_are_served_under_the_module_prefix(make_fake_app, monkeypatch) -> None:
    """FastAPI defaults /docs, /redoc, /openapi.json and /docs/oauth2-redirect
    to app-root paths, all of which sit outside the /<module> prefix the proxy
    forwards — every one of them 404s on the public port. The worker serves all
    four under its own prefix instead, and moves rather than duplicates them:
    the root copies answer only on the internal port, where a second set of URLs
    for the same schema is just a way to document the wrong one."""
    make_fake_app(
        {
            "orders": """
                from fastapi import APIRouter

                router = APIRouter()

                @router.get("/ping")
                async def ping() -> dict[str, bool]:
                    return {"pong": True}
            """
        }
    )
    _set_worker_env(monkeypatch, "orders")

    app = create_app()
    with TestClient(app) as client:
        schema = client.get("/orders/openapi.json")
        prefixed = {
            path: client.get(path).status_code
            for path in ("/orders/docs", "/orders/redoc", "/orders/docs/oauth2-redirect")
        }
        unprefixed = {
            path: client.get(path).status_code
            for path in ("/openapi.json", "/docs", "/redoc", "/docs/oauth2-redirect")
        }

    assert schema.status_code == 200
    assert "/orders/ping" in schema.json()["paths"]
    assert prefixed == {
        "/orders/docs": 200,
        "/orders/redoc": 200,
        "/orders/docs/oauth2-redirect": 200,
    }
    assert unprefixed == {
        "/openapi.json": 404,
        "/docs": 404,
        "/redoc": 404,
        "/docs/oauth2-redirect": 404,
    }


def test_doc_pages_reference_prefixed_urls(make_fake_app, monkeypatch) -> None:
    """Reaching /<module>/docs is only half of it: the page is useless unless
    the URLs it embeds resolve from the public port too. Swagger UI fetches the
    schema from the openapi_url baked into the page and posts OAuth2 back to
    swagger_ui_oauth2_redirect_url, which FastAPI does NOT derive from docs_url
    — it defaults to the literal "/docs/oauth2-redirect"."""
    make_fake_app({"orders": ""})
    _set_worker_env(monkeypatch, "orders")

    app = create_app()
    with TestClient(app) as client:
        swagger = client.get("/orders/docs").text
        redoc = client.get("/orders/redoc").text

    assert "url: '/orders/openapi.json'" in swagger
    assert "'/orders/docs/oauth2-redirect'" in swagger
    assert 'spec-url="/orders/openapi.json"' in redoc


@pytest.mark.parametrize("module_name", ["orders", "docs"])
def test_module_route_wins_over_generated_doc_route(
    make_fake_app, monkeypatch, module_name: str
) -> None:
    """Serving docs under /<module> puts them inside the module's own URL
    namespace, where they can collide with the module's routes: a module named
    "docs" gets its UI at /docs/docs, and any module defining its own /docs
    route lands on the same path. The application's route must win — the
    reverse is a real route silently shadowed by a generated UI page."""
    make_fake_app(
        {
            module_name: """
                from fastapi import APIRouter

                router = APIRouter()

                @router.get("/docs")
                async def module_docs() -> dict[str, str]:
                    return {"served_by": "module"}
            """
        }
    )
    _set_worker_env(monkeypatch, module_name)

    app = create_app()
    with TestClient(app) as client:
        response = client.get(f"/{module_name}/docs")

    assert response.status_code == 200
    assert response.json() == {"served_by": "module"}


def test_path_parameter_route_does_not_capture_doc_paths(make_fake_app, monkeypatch) -> None:
    """GET /{item_id} matches /orders/openapi.json with item_id="openapi.json",
    so a doc route registered after the module's router never gets a request:
    the module's handler answers 404 instead. Most CRUD modules have such a
    route, which made their worker docs unreachable through the proxy."""
    make_fake_app(
        {
            "orders": """
                from fastapi import APIRouter, HTTPException

                router = APIRouter()

                @router.get("/{item_id}")
                async def get_item(item_id: str) -> dict[str, str]:
                    raise HTTPException(status_code=404, detail="no such item")
            """
        }
    )
    _set_worker_env(monkeypatch, "orders")

    app = create_app()
    with TestClient(app) as client:
        schema = client.get("/orders/openapi.json")
        swagger = client.get("/orders/docs")
        redoc = client.get("/orders/redoc")
        item = client.get("/orders/42")

    assert schema.status_code == 200
    assert "/orders/{item_id}" in schema.json()["paths"]
    assert swagger.status_code == 200
    assert "swagger-ui" in swagger.text
    assert redoc.status_code == 200
    assert "redoc" in redoc.text
    assert item.status_code == 404
    assert item.json() == {"detail": "no such item"}


@pytest.mark.parametrize("doc_path", ["openapi.json", "docs", "redoc"])
def test_exact_module_route_wins_over_doc_route_beside_path_parameter(
    make_fake_app, monkeypatch, doc_path: str
) -> None:
    """Registering the doc routes first must not hand them a path the module
    defines exactly: its own /<doc path> route still answers, while the other
    doc paths keep working next to the module's GET /{item_id}."""
    make_fake_app(
        {
            "orders": f"""
                from fastapi import APIRouter

                router = APIRouter()

                @router.get("/{doc_path}")
                async def module_doc() -> dict[str, str]:
                    return {{"served_by": "module"}}

                @router.get("/{{item_id}}")
                async def get_item(item_id: str) -> dict[str, str]:
                    return {{"item": item_id}}
            """
        }
    )
    _set_worker_env(monkeypatch, "orders")

    app = create_app()
    with TestClient(app) as client:
        own = client.get(f"/orders/{doc_path}")
        others = {
            other: client.get(f"/orders/{other}")
            for other in ("openapi.json", "docs", "redoc")
            if other != doc_path
        }

    assert own.json() == {"served_by": "module"}
    assert {name: response.status_code for name, response in others.items()} == {
        name: 200 for name in others
    }
    assert not any(
        "served_by" in response.text or '"item"' in response.text for response in others.values()
    )


# ---------------------------------------------------------------------------
# contracts module import
# ---------------------------------------------------------------------------


def test_contracts_module_imported_when_present(make_fake_app, monkeypatch) -> None:
    make_fake_app(
        {"orders": ""},
        extra_files={"contracts/__init__.py": "SHARED = 'event-types-live-here'\n"},
    )
    _set_worker_env(monkeypatch, "orders")

    create_app()

    assert "fakeapp.contracts" in sys.modules


def test_missing_contracts_module_is_tolerated(make_fake_app, monkeypatch) -> None:
    # No contracts package — create_app must not blow up.
    make_fake_app({"orders": ""})
    _set_worker_env(monkeypatch, "orders")

    app = create_app()  # should not raise
    assert app is not None


# ---------------------------------------------------------------------------
# selected-module manifest import
# ---------------------------------------------------------------------------


def test_manifest_only_target_builds_consumer(make_fake_app, monkeypatch) -> None:
    built_specs: list[ConsumerSpec] = []

    def build_consumer(spec: ConsumerSpec) -> Consumer:
        built_specs.append(spec)
        return _NoopConsumer()

    make_fake_app(
        {"orders": ""},
        extra_files={
            "orders/_manifest.py": """
                from modulith import declare_module

                declare_module(broker_targets=("test-noop-broker:events.orders",))
            """
        },
    )
    _set_worker_env(monkeypatch, "orders")

    app = create_app()
    assert _runtime.broker_registry is not None
    assert _runtime.consumer_registry is not None
    _runtime.broker_registry.register("test-noop-broker", _NoopBroker())
    _runtime.consumer_registry.register("test-noop-broker", build_consumer)

    with TestClient(app):
        pass

    assert [spec.targets for spec in built_specs] == [("events.orders",)]


def test_consumer_serializer_defaults_to_default_max_payload_bytes(
    make_fake_app, monkeypatch
) -> None:
    """A consumer built with no cap configured must still carry the same
    16 MiB default the broker adapters fall back to — never an unbounded
    serializer that silently disagrees with the broker's own default."""
    built_specs: list[ConsumerSpec] = []

    def build_consumer(spec: ConsumerSpec) -> Consumer:
        built_specs.append(spec)
        return _NoopConsumer()

    make_fake_app(
        {"orders": ""},
        extra_files={
            "orders/_manifest.py": """
                from modulith import declare_module

                declare_module(broker_targets=("test-noop-broker:events.orders",))
            """
        },
    )
    _set_worker_env(monkeypatch, "orders")
    monkeypatch.delenv("MODULITH_BROKER_MAX_PAYLOAD_BYTES", raising=False)

    app = create_app()
    assert _runtime.broker_registry is not None
    assert _runtime.consumer_registry is not None
    _runtime.broker_registry.register("test-noop-broker", _NoopBroker())
    _runtime.consumer_registry.register("test-noop-broker", build_consumer)

    with TestClient(app):
        pass

    (spec,) = built_specs
    assert spec.serializer._max_payload_bytes == DEFAULT_MAX_PAYLOAD_BYTES


def test_consumer_serializer_carries_configured_broker_options_cap(
    make_fake_app, monkeypatch
) -> None:
    """A deployment whose broker cap is raised via broker_options must reach
    the consumer's deserializer too — otherwise the broker accepts a payload
    the consumer then dead-letters as oversized."""
    built_specs: list[ConsumerSpec] = []

    def build_consumer(spec: ConsumerSpec) -> Consumer:
        built_specs.append(spec)
        return _NoopConsumer()

    make_fake_app(
        {"orders": ""},
        extra_files={
            "orders/_manifest.py": """
                from modulith import declare_module

                declare_module(broker_targets=("test-noop-broker:events.orders",))
            """
        },
    )
    _set_worker_env(monkeypatch, "orders")
    monkeypatch.delenv("MODULITH_BROKER_MAX_PAYLOAD_BYTES", raising=False)
    configure(broker_options={"max_payload_bytes": 33554432})

    app = create_app()
    assert _runtime.broker_registry is not None
    assert _runtime.consumer_registry is not None
    _runtime.broker_registry.register("test-noop-broker", _NoopBroker())
    _runtime.consumer_registry.register("test-noop-broker", build_consumer)

    with TestClient(app):
        pass

    (spec,) = built_specs
    assert spec.serializer._max_payload_bytes == 33554432


def test_consumer_serializer_carries_env_override_cap(make_fake_app, monkeypatch) -> None:
    """MODULITH_BROKER_MAX_PAYLOAD_BYTES must reach the consumer's
    deserializer with the same precedence it has for every broker adapter:
    highest priority, overriding any broker_options value."""
    built_specs: list[ConsumerSpec] = []

    def build_consumer(spec: ConsumerSpec) -> Consumer:
        built_specs.append(spec)
        return _NoopConsumer()

    make_fake_app(
        {"orders": ""},
        extra_files={
            "orders/_manifest.py": """
                from modulith import declare_module

                declare_module(broker_targets=("test-noop-broker:events.orders",))
            """
        },
    )
    _set_worker_env(monkeypatch, "orders")
    monkeypatch.setenv("MODULITH_BROKER_MAX_PAYLOAD_BYTES", "1048576")
    configure(broker_options={"max_payload_bytes": 33554432})

    app = create_app()
    assert _runtime.broker_registry is not None
    assert _runtime.consumer_registry is not None
    _runtime.broker_registry.register("test-noop-broker", _NoopBroker())
    _runtime.consumer_registry.register("test-noop-broker", build_consumer)

    with TestClient(app):
        pass

    (spec,) = built_specs
    assert spec.serializer._max_payload_bytes == 1048576


@pytest.mark.parametrize("missing_adapter", ["broker", "consumer"])
def test_manifest_only_target_requires_adapters(
    make_fake_app,
    monkeypatch,
    missing_adapter: str,
) -> None:
    make_fake_app(
        {"orders": ""},
        extra_files={
            "orders/_manifest.py": """
                from modulith import declare_module

                declare_module(broker_targets=("test-noop-broker:events.orders",))
            """
        },
    )
    _set_worker_env(monkeypatch, "orders")

    app = create_app()
    assert _runtime.broker_registry is not None
    assert _runtime.consumer_registry is not None
    if missing_adapter == "broker":
        _runtime.consumer_registry.register(
            "test-noop-broker",
            lambda _spec: _NoopConsumer(),
        )
    else:
        _runtime.broker_registry.register("test-noop-broker", _NoopBroker())

    with pytest.raises(ConfigurationError, match=f"{missing_adapter} adapter"):
        with TestClient(app):
            pass


def test_selected_manifest_nested_import_failure_propagates(make_fake_app, monkeypatch) -> None:
    make_fake_app(
        {"orders": ""},
        extra_files={"orders/_manifest.py": "import missing_manifest_dependency\n"},
    )
    _set_worker_env(monkeypatch, "orders")

    with pytest.raises(ModuleNotFoundError, match="missing_manifest_dependency"):
        create_app()


# ---------------------------------------------------------------------------
# consumer adapter requirements
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("missing_adapter", ["broker", "consumer"])
def test_listener_worker_requires_broker_and_consumer_adapters(
    make_fake_app,
    monkeypatch,
    missing_adapter: str,
) -> None:
    make_fake_app(
        {
            "orders": """
                from dataclasses import dataclass
                from modulith import event, listener

                @event
                @dataclass(frozen=True)
                class OrderPlaced:
                    order_id: str

                @listener
                async def on_placed(event: OrderPlaced) -> None:
                    pass
            """
        }
    )
    _set_worker_env(monkeypatch, "orders")
    create_app()

    assert _runtime.broker_registry is not None
    assert _runtime.consumer_registry is not None
    if missing_adapter == "broker":
        _runtime.consumer_registry.register("test-noop-broker", lambda _spec: _NoopConsumer())
    else:
        _runtime.broker_registry.register("test-noop-broker", _NoopBroker())

    with pytest.raises(ConfigurationError, match=missing_adapter):
        _build_consumer("orders")


def test_listener_free_worker_does_not_require_broker_adapters(
    make_fake_app,
    monkeypatch,
) -> None:
    make_fake_app({"orders": ""})
    _set_worker_env(monkeypatch, "orders")
    create_app()

    assert _build_consumer("orders") is None


def test_shm_worker_broker_applies_forwarded_orphan_retention(
    make_fake_app,
    monkeypatch,
    tmp_path,
) -> None:
    make_fake_app({"orders": ""})
    _set_worker_env(monkeypatch, "orders")
    database_path = tmp_path / "worker.db"
    monkeypatch.setenv("MODULITH_BROKER", "shm")
    monkeypatch.setenv("MODULITH_BROKER_SQLITE_PATH", str(database_path))
    monkeypatch.setenv("MODULITH_BROKER_HINT_PATH", str(tmp_path / "worker.hints"))
    monkeypatch.setenv("MODULITH_BROKER_ORPHAN_RETENTION_SECONDS", "900")

    create_app()
    assert _runtime.broker_registry is not None
    broker = _runtime.broker_registry.get("shm")
    assert isinstance(broker, ShmBroker)
    asyncio.run(broker.publish("events.Created", b"{}"))

    connection = sqlite3.connect(database_path)
    try:
        windows = connection.execute(
            "SELECT retained_until - created_at FROM shm_publication"
        ).fetchall()
    finally:
        connection.close()
    assert windows == [(pytest.approx(900.0),)]


def test_shm_worker_without_listeners_reconciles_previous_deployment(
    make_fake_app,
    monkeypatch,
    tmp_path,
) -> None:
    make_fake_app({"orders": ""})
    _set_worker_env(monkeypatch, "orders")
    database_path = tmp_path / "worker.db"
    monkeypatch.setenv("MODULITH_BROKER", "shm")
    monkeypatch.setenv("MODULITH_BROKER_SQLITE_PATH", str(database_path))
    monkeypatch.setenv("MODULITH_BROKER_HINT_PATH", str(tmp_path / "worker.hints"))

    app = create_app()
    assert _runtime.broker_registry is not None
    broker = _runtime.broker_registry.get("shm")
    assert isinstance(broker, ShmBroker)
    asyncio.run(broker._cold.get_subscriptions())
    connection = sqlite3.connect(database_path)
    connection.execute(
        """
        INSERT INTO shm_subscription (target, consumer_group)
        VALUES ('events.PreviousListener', 'modulith-orders')
        """
    )
    connection.commit()
    connection.close()

    # Starting the listener-free redeployment must reconcile the stale set.
    # It needs no poll task because there are no current delivery targets.
    with TestClient(app):
        (consumer,) = app.state.consumers
        assert isinstance(consumer, ShmConsumer)
        assert consumer._task is None
        connection = sqlite3.connect(database_path)
        try:
            subscriptions = connection.execute(
                "SELECT target, consumer_group FROM shm_subscription"
            ).fetchall()
        finally:
            connection.close()
        assert subscriptions == []


def test_database_worker_without_listeners_warns_about_its_previous_subscriptions(
    make_fake_app,
    monkeypatch,
    tmp_path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    from sqlalchemy.ext.asyncio import create_async_engine
    from sqlalchemy.pool import NullPool

    from modulith.adapters.db_broker import DatabaseBroker, DatabaseConsumer

    url = f"sqlite+aiosqlite:///{tmp_path / 'worker.db'}"

    async def _previous_deployment() -> None:
        engine = create_async_engine(url, poolclass=NullPool)
        try:
            previous = DatabaseBroker(engine=engine)
            await previous.subscribe(["events.PreviousListener"], "modulith-orders")
            await previous.publish("events.PreviousListener", b"{}", {"event_type": "x"})
        finally:
            await engine.dispose()

    asyncio.run(_previous_deployment())
    make_fake_app({"orders": ""})
    _set_worker_env(monkeypatch, "orders")
    monkeypatch.setenv("MODULITH_BROKER", "database")
    monkeypatch.setenv("MODULITH_BROKER_URL", url)
    caplog.set_level("WARNING")

    app = create_app()
    with TestClient(app):
        assert [type(c) for c in app.state.consumers] == [DatabaseConsumer]

    warnings = [
        r.getMessage()
        for r in caplog.records
        if "modulith broker drop-group modulith-orders --target events.PreviousListener"
        in r.getMessage()
    ]
    assert len(warnings) == 1
    assert "1 undelivered" in warnings[0]


async def _db_rows(url: str, group: str) -> list[tuple[str, str]]:
    from sqlalchemy import select
    from sqlalchemy.ext.asyncio import create_async_engine
    from sqlalchemy.pool import NullPool

    from modulith.adapters.db_broker import broker_schema

    _, _, message = broker_schema()
    engine = create_async_engine(url, poolclass=NullPool)
    try:
        async with engine.connect() as conn:
            result = await conn.execute(
                select(message.c.target, message.c.status)
                .where(message.c.consumer_group == group)
                .order_by(message.c.target)
            )
            return [(str(row[0]), str(row[1])) for row in result]
    finally:
        await engine.dispose()


def test_upgraded_database_worker_leaves_a_siblings_stale_target_to_explicit_cleanup(
    make_fake_app,
    monkeypatch,
    tmp_path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The earlier release subscribed notifications to the sibling-owned NoteSent."""
    from sqlalchemy.ext.asyncio import create_async_engine
    from sqlalchemy.pool import NullPool
    from typer.testing import CliRunner

    from modulith.adapters.db_broker import DatabaseBroker, DatabaseConsumer
    from modulith.cli import app as cli_app

    url = f"sqlite+aiosqlite:///{tmp_path / 'upgrade.db'}"
    note = "fakeapp.contracts.NoteSent"
    payment = "fakeapp.contracts.PaymentReceived"
    group = "modulith-notifications"

    async def _previous_release_subscribes() -> None:
        engine = create_async_engine(url, poolclass=NullPool)
        try:
            previous = DatabaseBroker(engine=engine)
            await previous.subscribe([note, payment, "fakeapp.contracts.Audited"], group)
            await previous.subscribe([note], "modulith-orders")
        finally:
            await engine.dispose()

    asyncio.run(_previous_release_subscribes())
    make_fake_app(_SIBLING_IMPORT_APP, extra_files=_SHARED_LISTENERS)
    _set_worker_env(monkeypatch, "notifications")
    monkeypatch.setenv("MODULITH_BROKER", "database")
    monkeypatch.setenv("MODULITH_BROKER_URL", url)
    monkeypatch.setenv("MODULITH_BROKER_POLL_INTERVAL_MS", "10")
    caplog.set_level("WARNING")

    app = create_app()
    contracts = sys.modules["fakeapp.contracts"]
    serializer = JsonEventSerializer()
    with TestClient(app):
        assert [type(c) for c in app.state.consumers] == [DatabaseConsumer]
        assert _runtime.broker_registry is not None
        broker = _runtime.broker_registry.get("database")

        async def _publish_after_upgrade() -> None:
            for index in range(3):
                await broker.publish(
                    note,
                    serializer.serialize(contracts.NoteSent(f"n{index}")),
                    {"event_type": note},
                )
            await broker.publish(
                payment,
                serializer.serialize(contracts.PaymentReceived("p1")),
                {"event_type": payment},
            )

        asyncio.run(_publish_after_upgrade())
        deadline = time.monotonic() + 60.0
        while contracts.RUNS != ["notifications.notify_payment"]:
            assert time.monotonic() < deadline, contracts.RUNS
            time.sleep(0.02)
        time.sleep(0.2)  # several more polls over the pending NoteSent rows
        rows = asyncio.run(_db_rows(url, group))

    assert [status for target, status in rows if target == note] == ["pending"] * 3
    assert "dead" not in {status for _target, status in rows}
    assert [r for r in caplog.records if r.levelno >= logging.ERROR] == []
    warnings = [
        r.getMessage()
        for r in caplog.records
        if f"modulith broker drop-group {group} --target {note}" in r.getMessage()
    ]
    assert len(warnings) == 1
    assert "0 undelivered" in warnings[0]  # counted at start, before these publishes

    _runtime._reset_for_testing()
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    dropped = CliRunner().invoke(
        cli_app, ["broker", "drop-group", group, "--target", note, "--yes"]
    )
    assert dropped.exit_code == 0, dropped.output
    assert "1 subscription(s)" in dropped.output
    assert "3 pending or claimed delivery(ies)" in dropped.output

    async def _publish_after_cleanup() -> None:
        engine = create_async_engine(url, poolclass=NullPool)
        try:
            await DatabaseBroker(engine=engine).publish(note, b"{}", {"event_type": note})
        finally:
            await engine.dispose()

    asyncio.run(_publish_after_cleanup())
    assert [row for row in asyncio.run(_db_rows(url, group)) if row[0] == note] == []
    assert asyncio.run(_db_rows(url, "modulith-orders")) == [(note, "pending")] * 4


# ---------------------------------------------------------------------------
# Module lifecycle fires for the isolated worker's own module, and lifespan
# teardown always reaches runtime/broker shutdown
# ---------------------------------------------------------------------------


def test_worker_fires_after_module_load_for_its_own_module(make_fake_app, monkeypatch) -> None:
    """The monolith's bootstrap fires
    modulith_after_module_load once per discovered module (see
    test_runtime_hooks.py::test_bootstrap_fires_after_module_load_once_per_module).
    A process-per-module worker bootstraps with auto_discover=False, so that
    same loop in Runtime._bootstrap() sees an EMPTY module list and never
    fires the hook for the module the worker actually imports — plugins that
    rely on it (startup metrics, module-scoped resources) silently never ran
    for ANY process-topology worker. The worker must fire it itself for its
    own isolated module."""
    from modulith import ModuleInfo, hookimpl
    from modulith.runtime import _runtime

    seen: list[ModuleInfo] = []

    class _Recorder:
        @hookimpl
        def modulith_after_module_load(self, module: ModuleInfo) -> None:
            seen.append(module)

    make_fake_app({"orders": ""})
    _set_worker_env(monkeypatch, "orders")
    _runtime._extra_plugins.append(_Recorder())

    create_app()

    assert [m.name for m in seen] == ["orders"]
    assert seen[0].package == "fakeapp.orders"


async def test_lifespan_teardown_runs_runtime_shutdown_when_consumer_stop_fails(
    make_fake_app, monkeypatch
) -> None:
    """A consumer.stop() failure during
    lifespan teardown must not skip runtime.shutdown() — otherwise every
    broker connection the worker registered leaks whenever the consumer
    fails to stop cleanly (a very ordinary shutdown-race occurrence, not an
    exotic edge case)."""

    class _FailingStopConsumer:
        async def start(self) -> None:
            pass

        async def stop(self) -> None:
            raise RuntimeError("consumer refused to stop")

    make_fake_app({"orders": ""})
    _set_worker_env(monkeypatch, "orders")
    monkeypatch.setattr(
        worker_module,
        "_build_consumer",
        lambda _module, _consumer_name: _FailingStopConsumer(),
    )

    app = create_app()

    shutdown_called = False
    original_shutdown = _runtime.shutdown

    async def _tracking_shutdown() -> None:
        nonlocal shutdown_called
        shutdown_called = True
        await original_shutdown()

    monkeypatch.setattr(_runtime, "shutdown", _tracking_shutdown)

    with pytest.raises(RuntimeError, match="consumer refused to stop"):
        with TestClient(app):
            pass

    assert shutdown_called, "runtime.shutdown() was skipped because consumer.stop() raised"


async def test_a_shared_worker_stops_its_consumers_together(make_fake_app, monkeypatch) -> None:
    """Each consumer's stop has its own budget, so a worker that stopped its
    modules' consumers one after another could outlast the supervisor's kill
    deadline and never reach runtime.shutdown(). Each stop here waits for the
    other module's stop to begin, which only happens when they run together."""
    started: dict[str, asyncio.Event] = {}
    saw_the_other: list[str] = []

    class _WaitingConsumer:
        def __init__(self, module: str) -> None:
            self.module = module
            started[module] = asyncio.Event()

        async def start(self) -> None:
            pass

        async def stop(self) -> None:
            started[self.module].set()
            other = "billing" if self.module == "orders" else "orders"
            try:
                await asyncio.wait_for(started[other].wait(), timeout=60)
            except TimeoutError:
                return
            saw_the_other.append(self.module)

    make_fake_app({"orders": "", "billing": ""})
    _set_worker_env(monkeypatch, "orders,billing")
    monkeypatch.setattr(
        worker_module, "_build_consumer", lambda module, _consumer_name: _WaitingConsumer(module)
    )

    with TestClient(create_app()):
        pass

    assert sorted(saw_the_other) == ["billing", "orders"]


async def test_lifespan_teardown_combines_both_failures_into_exception_group(
    make_fake_app, monkeypatch
) -> None:
    """When both sides fail —
    consumer.stop() AND runtime.shutdown() — neither error may
    silently displace the other. A bare re-raise of whichever failed last
    would hide the first failure from whoever is debugging the teardown."""

    class _FailingStopConsumer:
        async def start(self) -> None:
            pass

        async def stop(self) -> None:
            raise RuntimeError("consumer refused to stop")

    make_fake_app({"orders": ""})
    _set_worker_env(monkeypatch, "orders")
    monkeypatch.setattr(
        worker_module,
        "_build_consumer",
        lambda _module, _consumer_name: _FailingStopConsumer(),
    )

    app = create_app()

    async def _failing_shutdown() -> None:
        raise RuntimeError("runtime shutdown also failed")

    monkeypatch.setattr(_runtime, "shutdown", _failing_shutdown)

    with pytest.raises(ExceptionGroup) as exc_info:
        with TestClient(app):
            pass

    messages = {str(exc) for exc in exc_info.value.exceptions}
    assert messages == {"consumer refused to stop", "runtime shutdown also failed"}


async def test_lifespan_startup_failure_still_runs_runtime_shutdown(
    make_fake_app, monkeypatch
) -> None:
    """A consumer.start() failure (broker down, group creation denied, bad
    credentials) must still reach runtime.shutdown(). uvicorn exits the
    process on a lifespan-startup error so the OS reclaims the sockets, but
    an embedder that keeps the process alive — a test harness, a retry loop —
    leaks every broker client the runtime registered on each attempt."""

    class _FailingStartConsumer:
        def __init__(self) -> None:
            self.stopped = False

        async def start(self) -> None:
            raise RuntimeError("broker unreachable at startup")

        async def stop(self) -> None:
            self.stopped = True

    consumer = _FailingStartConsumer()
    make_fake_app({"orders": ""})
    _set_worker_env(monkeypatch, "orders")
    monkeypatch.setattr(
        worker_module,
        "_build_consumer",
        lambda _module, _consumer_name: consumer,
    )

    app = create_app()

    shutdown_called = False
    original_shutdown = _runtime.shutdown

    async def _tracking_shutdown() -> None:
        nonlocal shutdown_called
        shutdown_called = True
        await original_shutdown()

    monkeypatch.setattr(_runtime, "shutdown", _tracking_shutdown)

    with pytest.raises(RuntimeError, match="broker unreachable at startup"):
        with TestClient(app):
            pass

    assert shutdown_called, "runtime.shutdown() was skipped because consumer.start() raised"
    assert consumer.stopped, "consumer.stop() was skipped because consumer.start() raised"


async def test_lifespan_consumer_build_failure_still_runs_runtime_shutdown(
    make_fake_app, monkeypatch
) -> None:
    """Same leak, one step earlier: _build_consumer() raising (a missing
    broker/consumer adapter for the configured scheme) must not bypass
    runtime.shutdown() either — bootstrap has already run by then, so the
    runtime owns registrations that need releasing."""
    make_fake_app({"orders": ""})
    _set_worker_env(monkeypatch, "orders")

    def _explode(_module, _consumer_name):
        raise ConfigurationError("no consumer adapter registered")

    monkeypatch.setattr(worker_module, "_build_consumer", _explode)

    app = create_app()

    shutdown_called = False
    original_shutdown = _runtime.shutdown

    async def _tracking_shutdown() -> None:
        nonlocal shutdown_called
        shutdown_called = True
        await original_shutdown()

    monkeypatch.setattr(_runtime, "shutdown", _tracking_shutdown)

    with pytest.raises(ConfigurationError, match="no consumer adapter registered"):
        with TestClient(app):
            pass

    assert shutdown_called, "runtime.shutdown() was skipped because _build_consumer() raised"


def test_health_endpoint_never_returns_the_deployment_token(make_fake_app, monkeypatch) -> None:
    make_fake_app({"orders": ""})
    _set_worker_env(monkeypatch, "orders")
    monkeypatch.setenv("MODULITH_DEPLOYMENT_TOKEN", "deployment-b")

    app = create_app()
    with TestClient(app) as client:
        plain = client.get("/health")
        challenged = client.get("/health", headers={"x-modulith-nonce": "n-1"})

    assert (plain.status_code, plain.json()) == (200, {"status": "ok", "module": "orders"})
    assert "deployment-b" not in plain.text
    assert "deployment-b" not in challenged.text
    assert "deployment" not in challenged.json()


def test_health_answers_a_nonce_with_an_hmac_over_nonce_module_and_arrival_port(
    make_fake_app, monkeypatch
) -> None:
    make_fake_app({"orders": ""})
    _set_worker_env(monkeypatch, "orders")
    monkeypatch.setenv("MODULITH_DEPLOYMENT_TOKEN", "deployment-b")

    app = create_app()
    with TestClient(app, base_url="http://testserver:8123") as client:
        resp = client.get(
            "/health",
            headers={
                "x-modulith-nonce": "n-1",
                # Headers a client controls must not move the port the proof binds.
                "x-forwarded-port": "9999",
                "x-forwarded-host": "evil.example:9999",
            },
        )

    expected = hmac.new(b"deployment-b", b"n-1\norders\n8123", hashlib.sha256).hexdigest()
    assert resp.json() == {"status": "ok", "module": "orders", "proof": expected}


def test_identity_proof_differs_per_token_nonce_module_and_port() -> None:
    base = identity_proof("deployment-b", "n-1", "orders", 8123)

    assert base == identity_proof("deployment-b", "n-1", "orders", 8123)
    others = {
        identity_proof("deployment-a", "n-1", "orders", 8123),
        identity_proof("deployment-b", "n-2", "orders", 8123),
        identity_proof("deployment-b", "n-1", "inventory", 8123),
        identity_proof("deployment-b", "n-1", "orders", 8124),
    }
    assert base not in others and len(others) == 4


@pytest.mark.parametrize("server", [None, ("testserver", None), ("/run/worker.sock", None)])
def test_health_identity_offers_no_proof_without_a_tcp_port(server) -> None:
    assert health_identity("orders", "deployment-b", "n-1", server) == {"module": "orders"}


def test_health_without_a_token_still_serves_and_offers_no_proof(
    make_fake_app, monkeypatch
) -> None:
    make_fake_app({"orders": ""})
    _set_worker_env(monkeypatch, "orders")
    monkeypatch.delenv("MODULITH_DEPLOYMENT_TOKEN", raising=False)

    app = create_app()
    with TestClient(app) as client:
        resp = client.get("/health", headers={"x-modulith-nonce": "n-1"})

    assert (resp.status_code, resp.json()) == (200, {"status": "ok", "module": "orders"})


def test_health_without_a_nonce_offers_no_proof(make_fake_app, monkeypatch) -> None:
    make_fake_app({"orders": ""})
    _set_worker_env(monkeypatch, "orders")
    monkeypatch.setenv("MODULITH_DEPLOYMENT_TOKEN", "deployment-b")

    app = create_app()
    with TestClient(app) as client:
        resp = client.get("/health")

    assert resp.json() == {"status": "ok", "module": "orders"}


def test_a_module_named_health_cannot_shadow_the_workers_own_health(
    make_fake_app, monkeypatch
) -> None:
    make_fake_app(
        {
            "health": """
                from fastapi import APIRouter

                router = APIRouter()

                @router.get("")
                async def root():
                    return {"module_says": "hi"}

                @router.get("/detail")
                async def detail():
                    return {"module_says": "detail"}
            """
        }
    )
    _set_worker_env(monkeypatch, "health")
    monkeypatch.setenv("MODULITH_DEPLOYMENT_TOKEN", "deployment-b")

    app = create_app()
    with TestClient(app) as client:
        own = client.get("/health")
        module_route = client.get("/health/detail")

    assert own.json() == {"status": "ok", "module": "health"}
    assert module_route.json() == {"module_says": "detail"}


def test_a_module_route_the_workers_own_health_hides_is_warned_about_at_startup(
    make_fake_app, monkeypatch, caplog
) -> None:
    make_fake_app(
        {
            "health": """
                from fastapi import APIRouter

                router = APIRouter()

                @router.get("")
                async def root():
                    return {"module_says": "hi"}

                @router.get("/detail")
                async def detail():
                    return {"module_says": "detail"}
            """
        }
    )
    _set_worker_env(monkeypatch, "health")

    with caplog.at_level(logging.WARNING, logger="modulith.worker"):
        create_app()

    shadowed = [r.getMessage() for r in caplog.records if "unreachable" in r.getMessage()]
    assert len(shadowed) == 1
    assert "GET /health" in shadowed[0]
    assert "/health/detail" not in shadowed[0]


# ---------------------------------------------------------------------------
# durable outbox wiring
# ---------------------------------------------------------------------------

_MODULE_WIRING_OUTBOX = """
    from datetime import timedelta

    from modulith.builtin import outbox
    from modulith.serializers import JsonEventSerializer

    SWEEPS: list[timedelta] = []

    class Store:
        async def save(self, publication):
            pass

        async def find_incomplete(self, older_than):
            SWEEPS.append(older_than)
            return []

    outbox.configure(Store(), JsonEventSerializer(), retry_interval_seconds=60)
"""


@pytest.fixture
def _fresh_outbox() -> Any:
    outbox._reset_for_testing()
    yield
    outbox._reset_for_testing()


def _refusal(exc_info: pytest.ExceptionInfo[SystemExit]) -> str:
    """What the server prints as it exits with code 1: a SystemExit's text."""
    assert isinstance(exc_info.value.code, str)
    return exc_info.value.code


def test_worker_refuses_durable_outbox_without_a_bound_store(
    make_fake_app, monkeypatch, _fresh_outbox
) -> None:
    make_fake_app({"orders": ""})
    _set_worker_env(monkeypatch, "orders")
    monkeypatch.setenv("MODULITH_OUTBOX", "postgres")

    with pytest.raises(SystemExit) as exc_info:
        create_app()

    message = _refusal(exc_info)
    assert message.startswith("ERROR:    outbox is 'postgres' but no outbox store"), message
    assert len(message.splitlines()) == 1, message
    assert ("'postgres'" in message, "main.py" in message, "MODULITH_OUTBOX_URL" in message) == (
        True,
        True,
        True,
    )


@pytest.mark.parametrize(
    ("url", "error"),
    [
        # SQLite would create the decoded file empty beside the one as written.
        ("sqlite+aiosqlite:///{}/w%40.db", "ERROR:    the SQLite file "),
        (
            "nosuchdialect+nosuchdriver://db/app",
            "ERROR:    MODULITH_OUTBOX_URL uses nosuchdialect+nosuchdriver://, which ",
        ),
    ],
)
def test_worker_refuses_an_outbox_url_its_engine_cannot_use_in_one_line(
    make_fake_app, monkeypatch, tmp_path, _fresh_outbox, url: str, error: str
) -> None:
    make_fake_app({"orders": ""})
    _set_worker_env(monkeypatch, "orders")
    data = tmp_path / "data"
    data.mkdir()
    (data / "w%40.db").write_bytes(b"")
    monkeypatch.setenv("MODULITH_OUTBOX", "postgres")
    monkeypatch.setenv("MODULITH_OUTBOX_URL", url.format(data))

    with pytest.raises(SystemExit) as exc_info:
        create_app()

    message = _refusal(exc_info)
    assert message.startswith(error), message
    assert len(message.splitlines()) == 1, message
    assert sorted(p.name for p in data.iterdir()) == ["w%40.db"]


@pytest.mark.parametrize(
    ("broker", "url", "error"),
    [
        # SQLite would create the decoded file empty beside the one as written.
        ("database", "sqlite+aiosqlite:///{}/w%40.db", "ERROR:    the SQLite file "),
        (
            "database",
            "nosuchdialect+nosuchdriver://app:SECa@db/app",
            "ERROR:    the database broker url ([tool.modulith.broker_options].url or "
            "MODULITH_BROKER_URL) nosuchdialect+nosuchdriver://***@db/app cannot be used: ",
        ),
        (
            "database",
            "postgresql+nosuchdriver://app:SECa@127.0.0.1/app",
            "ERROR:    the database broker url ([tool.modulith.broker_options].url or "
            "MODULITH_BROKER_URL) postgresql+nosuchdriver://***@127.0.0.1/app cannot be used: ",
        ),
        (
            "redis-streams",
            "redis://:SECa[b@127.0.0.1:1/0",
            "ERROR:    MODULITH_BROKER_URL is not a valid Redis URL: ",
        ),
    ],
)
def test_worker_refuses_a_broker_url_its_adapter_cannot_use_in_one_line(
    make_fake_app, monkeypatch, tmp_path, broker: str, url: str, error: str
) -> None:
    """Under plain uvicorn, as the Dockerfile ``modulith extract`` writes runs
    it, a broker URL the adapter refused at bootstrap printed a traceback of
    80 to 110 lines, ending without a hint for a raw ``[`` in a Redis
    password. It is now one line and exit 1, as the CLI prints it."""
    make_fake_app({"orders": "raise AssertionError('orders was imported')\n"})
    _set_worker_env(monkeypatch, "orders")
    data = tmp_path / "data"
    data.mkdir()
    (data / "w%40.db").write_bytes(b"")
    monkeypatch.setenv("MODULITH_BROKER", broker)
    monkeypatch.setenv("MODULITH_BROKER_URL", url.format(data))

    with pytest.raises(SystemExit) as exc_info:
        create_app()

    message = _refusal(exc_info)
    assert message.startswith(error), message
    assert len(message.splitlines()) == 1, message
    assert "SEC" not in message
    assert sorted(p.name for p in data.iterdir()) == ["w%40.db"]


def test_worker_refuses_a_misread_url_in_one_line_before_importing_its_module(
    make_fake_app, monkeypatch
) -> None:
    """Under plain uvicorn, as the Dockerfile ``modulith extract`` writes runs
    it, the refusal is one line and exit 1, as under ``modulith run``."""
    make_fake_app({"orders": "raise AssertionError('orders was imported')\n"})
    _set_worker_env(monkeypatch, "orders")
    monkeypatch.setenv("MODULITH_OUTBOX", "postgres")
    monkeypatch.setenv("MODULITH_OUTBOX_URL", "postgresql+asyncpg://app:SECa@SECb@127.0.0.1:1/a")

    with pytest.raises(SystemExit) as exc_info:
        create_app()

    message = _refusal(exc_info)
    assert message.startswith("ERROR:    outbox_url (env MODULITH_OUTBOX_URL) cannot be read"), (
        message
    )
    assert len(message.splitlines()) == 1, message
    assert "SEC" not in message


def test_worker_keeps_the_traceback_of_a_configuration_error_its_module_raises(
    make_fake_app, monkeypatch
) -> None:
    make_fake_app(
        {
            "orders": (
                "from modulith.config import ConfigurationError\n"
                "raise ConfigurationError('orders: PAYMENT_API_KEY is not set')\n"
            )
        }
    )
    _set_worker_env(monkeypatch, "orders")

    with pytest.raises(ConfigurationError, match="PAYMENT_API_KEY"):
        create_app()


def test_worker_binds_store_from_outbox_url_for_its_module_events(
    make_fake_app, monkeypatch, tmp_path, _fresh_outbox
) -> None:
    from modulith.adapters import postgres_outbox

    make_fake_app(_SIBLING_IMPORT_APP)
    _set_worker_env(monkeypatch, "orders")
    monkeypatch.setenv("MODULITH_OUTBOX", "postgres")
    monkeypatch.setenv("MODULITH_OUTBOX_URL", f"sqlite+aiosqlite:///{tmp_path / 'app.db'}")

    create_app()
    serializer = outbox._serializer
    store_type = type(outbox._store).__name__
    asyncio.run(_runtime.shutdown())

    assert (
        store_type,
        sorted(serializer._allowed_event_types),
        postgres_outbox._active_store,
    ) == (
        "PostgresPublicationStore",
        ["fakeapp.contracts.NoteSent", "fakeapp.contracts.PaymentReceived"],
        None,
    )


def test_worker_starts_retry_loop_for_store_bound_at_module_import(
    make_fake_app, monkeypatch, _fresh_outbox
) -> None:
    make_fake_app({"orders": _MODULE_WIRING_OUTBOX})
    _set_worker_env(monkeypatch, "orders")
    monkeypatch.setenv("MODULITH_OUTBOX", "postgres")

    app = create_app()
    sweeps = sys.modules["fakeapp.orders"].SWEEPS
    before_startup = list(sweeps)
    with TestClient(app):
        deadline = time.monotonic() + 60.0
        while not sweeps and time.monotonic() < deadline:
            time.sleep(0.01)

    assert (before_startup, sweeps[:1]) == ([], [timedelta(0)])


_SHARED_LISTENER_CLASS_APP = {
    "contracts": """
        from dataclasses import dataclass

        from modulith import event

        RUNS: list[tuple[str, str]] = []

        @event
        @dataclass(frozen=True)
        class OrderPlaced:
            order_id: str

        class Notifier:
            def __init__(self, name: str) -> None:
                self.name = name

            async def __call__(self, evt: OrderPlaced) -> None:
                RUNS.append((self.name, evt.order_id))
    """,
    "orders": """
        from modulith import listener
        from fakeapp.contracts import Notifier

        listener(Notifier("orders"))
    """,
    "billing": """
        from modulith import listener
        from fakeapp.contracts import RUNS, Notifier, OrderPlaced

        listener(Notifier("billing"))

        @listener
        async def on_placed(evt: OrderPlaced) -> None:
            RUNS.append(("billing.on_placed", evt.order_id))
    """,
}


@pytest.mark.parametrize("claim_strategy", ["lease", "none"])
def test_worker_sweep_delivers_only_rows_its_module_owns(
    make_fake_app, monkeypatch, tmp_path, _fresh_outbox, claim_strategy
) -> None:
    from sqlalchemy.ext.asyncio import create_async_engine

    from modulith.adapters import postgres_outbox

    make_fake_app(_SHARED_LISTENER_CLASS_APP)
    _set_worker_env(monkeypatch, "orders")
    create_app()
    contracts = sys.modules["fakeapp.contracts"]
    payload = JsonEventSerializer().serialize(contracts.OrderPlaced("o1"))
    listeners = [
        "fakeapp.billing:fakeapp.contracts.Notifier",
        "fakeapp.billing.on_placed",
        "fakeapp.orders:fakeapp.contracts.Notifier",
    ]

    async def scenario() -> list[tuple[str, bool, int]]:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'shared.db'}")
        async with engine.begin() as conn:
            await conn.run_sync(postgres_outbox.Base.metadata.create_all)
        store = postgres_outbox.PostgresPublicationStore(engine)
        outbox.configure(
            store,
            JsonEventSerializer(allowed_event_types=[contracts.OrderPlaced]),
            start_loop=False,
            claim_strategy=claim_strategy,
        )
        for listener_id in listeners:
            await store.save(
                EventPublication(
                    id=uuid4(),
                    payload=payload,
                    event_type="fakeapp.contracts.OrderPlaced",
                    listener=listener_id,
                    published_at=datetime.now(UTC),
                )
            )
        await outbox._sweep(timedelta(0))
        rows = await store.find_incomplete(timedelta(0))
        await store.dispose()
        await engine.dispose()
        return sorted((p.listener or "", p.completed_at is None, p.attempt_count) for p in rows)

    pending = asyncio.run(scenario())

    assert (pending, contracts.RUNS) == (
        [
            ("fakeapp.billing.on_placed", True, 0),
            ("fakeapp.billing:fakeapp.contracts.Notifier", True, 0),
        ],
        [("orders", "o1")],
    )


_LATE_LISTENER_APP = {
    "orders": """
        from dataclasses import dataclass
        from modulith import event, listener

        @event
        @dataclass(frozen=True)
        class Early:
            order_id: str

        @event
        @dataclass(frozen=True)
        class Late:
            order_id: str

        @listener
        async def on_early(event: Early) -> None:
            pass
    """
}


def _warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [r.getMessage() for r in caplog.records if r.levelno >= logging.WARNING]


def _late_listener_worker(make_fake_app, monkeypatch) -> tuple[Any, Any]:
    make_fake_app(_LATE_LISTENER_APP)
    _set_worker_env(monkeypatch, "orders")
    app = create_app()
    assert _runtime.broker_registry is not None
    assert _runtime.consumer_registry is not None
    _runtime.broker_registry.register("test-noop-broker", _LedgerBroker(set()))
    _runtime.consumer_registry.register("test-noop-broker", lambda _spec: _NoopConsumer())
    return app, sys.modules["fakeapp.orders"]


def test_listener_registered_after_the_consumer_is_built_warns_that_it_is_local_only(
    make_fake_app, monkeypatch, caplog
) -> None:
    app, orders = _late_listener_worker(make_fake_app, monkeypatch)

    with caplog.at_level(logging.WARNING):
        with TestClient(app):
            assert not [w for w in _warnings(caplog) if "on_early" in w or "Early" in w]
            caplog.clear()

            async def on_late(event: Any) -> None:
                pass

            _runtime.register_listener(orders.Late, on_late)

    warnings = _warnings(caplog)
    assert len(warnings) == 1
    assert "on_late" in warnings[0]
    assert "fakeapp.orders.Late" in warnings[0]
    assert "only events published in this process" in warnings[0]
    assert "broker" in warnings[0]


def test_listener_registered_after_the_consumer_is_built_still_runs_locally(
    make_fake_app, monkeypatch
) -> None:
    app, orders = _late_listener_worker(make_fake_app, monkeypatch)
    ran: list[str] = []

    with TestClient(app):

        async def on_late(event: Any) -> None:
            ran.append(event.order_id)

        _runtime.register_listener(orders.Late, on_late)
        asyncio.run(_runtime.dispatch_local(orders.Late("o1"), _runtime.event_bus))

    assert ran == ["o1"]


# ---------------------------------------------------------------------------
# a worker several modules share (own_process)
# ---------------------------------------------------------------------------

_SHARED_WORKER_APP = {
    "contracts": """
        from dataclasses import dataclass
        from modulith import event

        @event
        @dataclass(frozen=True)
        class OrderPlaced:
            order_id: str

        @event
        @dataclass(frozen=True)
        class Triaged:
            order_id: str
    """,
    "orders": """
        from fastapi import APIRouter
        from modulith import listener
        from fakeapp.contracts import Triaged

        router = APIRouter()
        triaged = []

        @router.get("/ping")
        async def ping() -> dict[str, str]:
            return {"from": "orders"}

        @listener
        async def on_triaged(event: Triaged) -> None:
            triaged.append(event.order_id)
    """,
    "billing": """
        from fastapi import APIRouter
        from modulith import listener
        from fakeapp.contracts import OrderPlaced

        router = APIRouter()

        @router.get("/ping")
        async def ping() -> dict[str, str]:
            return {"from": "billing"}

        @listener
        async def bill(event: OrderPlaced) -> None:
            pass
    """,
    "agent": """
        from modulith import listener
        from fakeapp.contracts import OrderPlaced

        @listener
        async def triage(event: OrderPlaced) -> None:
            pass
    """,
}


def _register_noop_transport(build: Any = lambda _spec: _NoopConsumer()) -> None:
    assert _runtime.broker_registry is not None and _runtime.consumer_registry is not None
    _runtime.broker_registry.register("test-noop-broker", _NoopBroker())
    _runtime.consumer_registry.register("test-noop-broker", build)


def test_shared_worker_imports_and_mounts_every_module_it_hosts(make_fake_app, monkeypatch) -> None:
    make_fake_app(_SHARED_WORKER_APP)
    _set_worker_env(monkeypatch, "billing,orders")

    app = create_app()
    _register_noop_transport()
    with TestClient(app) as client:
        assert client.get("/billing/ping").json() == {"from": "billing"}
        assert client.get("/orders/ping").json() == {"from": "orders"}
        assert client.get("/health").json()["module"] == "billing,orders"
        assert client.get("/orders/docs").status_code == 404
        paths = client.get("/billing/openapi.json").json()["paths"]

    assert "fakeapp.agent" not in sys.modules
    assert sorted(paths) == ["/billing/ping", "/health", "/orders/ping"]


def test_shared_worker_consumes_each_module_in_its_own_group(make_fake_app, monkeypatch) -> None:
    make_fake_app(_SHARED_WORKER_APP)
    _set_worker_env(monkeypatch, "billing,orders")
    app = create_app()
    specs: list[ConsumerSpec] = []

    def _capture(spec: ConsumerSpec) -> _NoopConsumer:
        specs.append(spec)
        return _NoopConsumer()

    _register_noop_transport(_capture)

    with TestClient(app):
        assert len(app.state.consumers) == 2

    assert [(s.module_name, s.group, s.targets) for s in specs] == [
        ("billing", "modulith-billing", ("fakeapp.contracts.OrderPlaced",)),
        ("orders", "modulith-orders", ("fakeapp.contracts.Triaged",)),
    ]
    assert [s.consumer_name.partition(":")[0] for s in specs] == ["billing", "orders"]
    assert [sorted(s.serializer._allowed_event_types) for s in specs] == [
        ["fakeapp.contracts.OrderPlaced"],
        ["fakeapp.contracts.Triaged"],
    ]


def test_shared_worker_is_not_ready_while_any_of_its_consumers_is_not(
    make_fake_app, monkeypatch
) -> None:
    ready = _FixedHealthConsumer(ConsumerHealth(ready=True, status="ready"))
    starting = _FixedHealthConsumer(
        ConsumerHealth(ready=False, status="starting", detail="orders is catching up")
    )
    make_fake_app(_SHARED_WORKER_APP)
    _set_worker_env(monkeypatch, "billing,orders")
    monkeypatch.setattr(
        worker_module,
        "_build_consumer",
        lambda module, _name: ready if module == "billing" else starting,
    )

    app = create_app()
    with TestClient(app) as client:
        response = client.get("/health")

    assert response.status_code == 503
    assert response.json() == {
        "status": "starting",
        "module": "billing,orders",
        "ready": False,
        "detail": "orders: orders is catching up",
    }


@pytest.mark.parametrize(
    ("billing", "orders", "code", "expected"),
    [
        (
            ConsumerHealth(ready=True, status="ready"),
            ConsumerHealth(ready=True, status="degraded", detail="lagging"),
            200,
            {"status": "degraded", "ready": True, "detail": "orders: lagging"},
        ),
        (
            ConsumerHealth(ready=False, status="starting"),
            ConsumerHealth(ready=False, status="failed", detail="group denied"),
            503,
            {"status": "failed", "ready": False, "detail": "orders: group denied"},
        ),
        (
            ConsumerHealth(ready=True, status="ready"),
            ConsumerHealth(ready=False, status="stopped"),
            503,
            {"status": "stopped", "ready": False, "detail": "orders: stopped"},
        ),
    ],
)
def test_shared_worker_reports_its_worst_consumer_and_names_its_module(
    make_fake_app, monkeypatch, billing, orders, code, expected
) -> None:
    consumers = {"billing": _FixedHealthConsumer(billing), "orders": _FixedHealthConsumer(orders)}
    make_fake_app(_SHARED_WORKER_APP)
    _set_worker_env(monkeypatch, "billing,orders")
    monkeypatch.setattr(worker_module, "_build_consumer", lambda module, _name: consumers[module])

    app = create_app()
    with TestClient(app) as client:
        response = client.get("/health")

    assert response.status_code == code
    assert response.json() == {"module": "billing,orders", **expected}


def test_shared_worker_readiness_is_unknown_while_any_consumer_lacks_health(
    make_fake_app, monkeypatch
) -> None:
    ready = _FixedHealthConsumer(ConsumerHealth(ready=True, status="ready"))
    make_fake_app(_SHARED_WORKER_APP)
    _set_worker_env(monkeypatch, "billing,orders")
    monkeypatch.setattr(
        worker_module,
        "_build_consumer",
        lambda module, _name: ready if module == "billing" else _NoopConsumer(),
    )

    app = create_app()
    with TestClient(app) as client:
        response = client.get("/health")

    assert response.status_code == 200
    assert response.json()["status"] == "unknown"


def test_shared_worker_stops_every_consumer_it_started(make_fake_app, monkeypatch) -> None:
    stopped: list[str] = []

    class _Recording(_NoopConsumer):
        def __init__(self, module: str) -> None:
            self.module = module

        async def stop(self) -> None:
            stopped.append(self.module)

    make_fake_app(_SHARED_WORKER_APP)
    _set_worker_env(monkeypatch, "billing,orders")
    monkeypatch.setattr(worker_module, "_build_consumer", lambda module, _name: _Recording(module))

    with TestClient(create_app()):
        pass

    assert stopped == ["billing", "orders"]


def test_shared_worker_loads_the_manifest_and_fires_the_hook_for_every_module(
    make_fake_app, monkeypatch
) -> None:
    from modulith import ModuleInfo, hookimpl

    seen: list[str] = []

    class _Recorder:
        @hookimpl
        def modulith_after_module_load(self, module: ModuleInfo) -> None:
            seen.append(module.package)

    make_fake_app(
        _SHARED_WORKER_APP,
        extra_files={"billing/_manifest.py": "", "orders/_manifest.py": ""},
    )
    _set_worker_env(monkeypatch, "billing,orders")
    _runtime._extra_plugins.append(_Recorder())

    create_app()

    assert seen == ["fakeapp.billing", "fakeapp.orders"]
    assert {"fakeapp.billing._manifest", "fakeapp.orders._manifest"} <= set(sys.modules)


def test_worker_strips_and_deduplicates_the_modules_it_hosts(make_fake_app, monkeypatch) -> None:
    make_fake_app(_SHARED_WORKER_APP)
    _set_worker_env(monkeypatch, " billing , orders,billing")
    app = create_app()
    _register_noop_transport()

    with TestClient(app) as client:
        assert client.get("/health").json()["module"] == "billing,orders"
        assert client.get("/orders/ping").json() == {"from": "orders"}


class _DownBroker(_NoopBroker):
    def __init__(self) -> None:
        self.attempts: list[str] = []

    async def publish(
        self, target: str, payload: bytes, headers: dict[str, str] | None = None
    ) -> None:
        self.attempts.append(target)
        raise ConnectionError("broker unreachable")


def _shared_worker_on_a_down_broker(monkeypatch, remote: str | None) -> _DownBroker:
    _set_worker_env(monkeypatch, "billing,orders")
    if remote is None:
        monkeypatch.delenv("MODULITH_REMOTE_EVENT_TYPES", raising=False)
    else:
        monkeypatch.setenv("MODULITH_REMOTE_EVENT_TYPES", remote)
    create_app()
    broker = _DownBroker()
    assert _runtime.broker_registry is not None
    _runtime.broker_registry.register("test-noop-broker", broker)
    return broker


@pytest.mark.parametrize("remote", ["", "fakeapp.contracts.OrderPlaced"])
async def test_shared_worker_keeps_an_event_only_its_modules_consume_off_the_broker(
    make_fake_app, monkeypatch, remote: str
) -> None:
    """Only ``orders``, which this worker hosts, listens to ``Triaged``, so its
    publish succeeds while the broker is down, as it would in one process."""
    make_fake_app(_SHARED_WORKER_APP)
    broker = _shared_worker_on_a_down_broker(monkeypatch, remote)
    from fakeapp import orders
    from fakeapp.contracts import Triaged

    await publish(Triaged(order_id="o-1"))

    assert orders.triaged == ["o-1"]
    assert broker.attempts == []


async def test_shared_worker_still_fails_an_event_a_module_elsewhere_consumes_on_a_down_broker(
    make_fake_app, monkeypatch
) -> None:
    make_fake_app(_SHARED_WORKER_APP)
    broker = _shared_worker_on_a_down_broker(monkeypatch, "fakeapp.contracts.OrderPlaced")
    from fakeapp.contracts import OrderPlaced

    with pytest.raises(ConnectionError, match="broker unreachable"):
        await publish(OrderPlaced(order_id="o-1"))

    assert broker.attempts == ["fakeapp.contracts.OrderPlaced"]


async def test_shared_worker_without_the_supervisors_list_sends_every_event(
    make_fake_app, monkeypatch
) -> None:
    """Started by hand, it cannot know that no module elsewhere listens."""
    make_fake_app(_SHARED_WORKER_APP)
    broker = _shared_worker_on_a_down_broker(monkeypatch, None)
    from fakeapp import orders
    from fakeapp.contracts import Triaged

    with pytest.raises(ConnectionError, match="broker unreachable"):
        await publish(Triaged(order_id="o-1"))

    assert orders.triaged == ["o-1"]
    assert broker.attempts == ["fakeapp.contracts.Triaged"]


def _set_event_consumers(monkeypatch, consumers: dict[str, list[str]]) -> None:
    """What ``modulith run`` tells every worker about ``_SHARED_WORKER_APP``."""
    known = {"modules": ["agent", "billing", "orders"], "consumers": consumers}
    monkeypatch.setenv("MODULITH_EVENT_CONSUMERS", json.dumps(known))


_CONSUMERS = {
    "fakeapp.contracts.OrderPlaced": ["agent", "billing"],
    "fakeapp.contracts.Triaged": ["orders"],
}


@pytest.mark.parametrize(
    ("hosted", "sent"),
    [("billing,orders", ["OrderPlaced"]), ("agent,billing", []), ("billing", ["OrderPlaced"])],
)
async def test_a_worker_sends_only_the_events_a_module_elsewhere_consumes(
    make_fake_app, monkeypatch, hosted: str, sent: list[str]
) -> None:
    make_fake_app(_SHARED_WORKER_APP)
    _set_worker_env(monkeypatch, hosted)
    _set_event_consumers(monkeypatch, _CONSUMERS)
    create_app()
    broker = _RecordingBroker()
    assert _runtime.broker_registry is not None
    _runtime.broker_registry.register("test-noop-broker", broker)
    from fakeapp.contracts import OrderPlaced, Triaged

    await publish(OrderPlaced(order_id="o-1"))
    if "orders" in hosted:
        await publish(Triaged(order_id="o-1"))

    assert broker.sent == [f"fakeapp.contracts.{name}" for name in sent]


class _RecordingBroker(_NoopBroker):
    def __init__(self) -> None:
        self.sent: list[str] = []

    async def publish(
        self, target: str, payload: bytes, headers: dict[str, str] | None = None
    ) -> None:
        self.sent.append(target)


class _LedgerBroker(_RecordingBroker):
    """A broker that can name the groups subscribed to a target."""

    def __init__(self, groups: set[str] | Exception) -> None:
        super().__init__()
        self.groups = groups

    async def subscriber_groups(self, targets: list[str]) -> dict[str, set[str]]:
        if isinstance(self.groups, Exception):
            raise self.groups
        return dict.fromkeys(targets, self.groups)


async def _publish_triaged_from_a_served_worker(
    monkeypatch,
    broker: _RecordingBroker,
    rounds: int = 1,
    *,
    hosted: str = "orders",
    consumers: dict[str, list[str]] | None = _CONSUMERS,
    build: Any = lambda _spec: _NoopConsumer(),
) -> None:
    """Serve ``orders``, the only module here that listens to ``Triaged``, and publish it."""
    _set_worker_env(monkeypatch, hosted)
    if consumers is not None:
        _set_event_consumers(monkeypatch, consumers)
    app = create_app()
    _register_noop_transport(build)
    assert _runtime.broker_registry is not None
    _runtime.broker_registry.unregister("test-noop-broker")
    _runtime.broker_registry.register("test-noop-broker", broker)
    from fakeapp.contracts import Triaged

    async with app.router.lifespan_context(app):
        for n in range(rounds):
            await publish(Triaged(order_id=f"o-{n}"))
            if n + 1 < rounds:
                await asyncio.sleep(0.2)


@pytest.mark.parametrize(
    ("groups", "sent"),
    [
        ({"modulith-orders"}, 0),
        ({"modulith-orders", "modulith-notifications"}, 1),
        # a service with the name of a module here, whose own code has no such listener
        ({"modulith-orders", "modulith-agent"}, 1),
        ({"warehouse"}, 1),
    ],
)
async def test_an_event_a_service_outside_the_application_subscribes_to_is_sent(
    make_fake_app, monkeypatch, groups: set[str], sent: int
) -> None:
    """``modulith run`` cannot see the listeners of an extracted service, only the
    broker can, so without this the service would never hear of the event."""
    make_fake_app(_SHARED_WORKER_APP)
    broker = _LedgerBroker(groups)

    await _publish_triaged_from_a_served_worker(monkeypatch, broker)

    from fakeapp import orders

    assert orders.triaged == ["o-0"]
    assert broker.sent == ["fakeapp.contracts.Triaged"] * sent


@pytest.mark.parametrize(("groups", "sent"), [({"modulith-orders"}, 0), ({"modulith-agent"}, 1)])
async def test_a_pod_told_of_no_event_consumed_elsewhere_still_asks_the_broker(
    make_fake_app, monkeypatch, groups: set[str], sent: int
) -> None:
    make_fake_app(_SHARED_WORKER_APP)
    monkeypatch.setenv("MODULITH_REMOTE_EVENT_TYPES", "")
    broker = _LedgerBroker(groups)

    await _publish_triaged_from_a_served_worker(monkeypatch, broker, consumers=None)

    assert broker.sent == ["fakeapp.contracts.Triaged"] * sent


async def test_the_groups_of_a_plugins_listener_are_no_service_outside_the_application(
    make_fake_app, monkeypatch
) -> None:
    """Every worker loads the plugin, so every module's group subscribes to the event."""
    make_fake_app(_SHARED_WORKER_APP)
    broker = _LedgerBroker({"modulith-orders", "modulith-agent"})

    _set_worker_env(monkeypatch, "orders")
    _set_event_consumers(monkeypatch, _CONSUMERS)
    app = create_app()
    _register_noop_transport()
    assert _runtime.broker_registry is not None and _runtime.event_bus is not None
    _runtime.broker_registry.unregister("test-noop-broker")
    _runtime.broker_registry.register("test-noop-broker", broker)
    from fakeapp.contracts import Triaged

    async def audit(event: Triaged) -> None:
        pass

    _runtime.event_bus.register(Triaged, audit)
    async with app.router.lifespan_context(app):
        await publish(Triaged(order_id="o-1"))

    assert broker.sent == []


async def test_a_worker_asks_who_else_subscribes_before_it_consumes_its_backlog(
    make_fake_app, monkeypatch
) -> None:
    """A listener that handles a waiting event can publish one the service wants."""
    make_fake_app(_SHARED_WORKER_APP)
    broker = _LedgerBroker({"modulith-orders", "warehouse"})

    class _Backlog(_NoopConsumer):
        async def start(self) -> None:
            from fakeapp.contracts import Triaged

            await publish(Triaged(order_id="waiting"))

    await _publish_triaged_from_a_served_worker(
        monkeypatch, broker, rounds=0, build=lambda _spec: _Backlog()
    )

    assert broker.sent == ["fakeapp.contracts.Triaged"]


async def test_a_service_that_subscribes_while_the_worker_runs_receives_the_next_events(
    make_fake_app, monkeypatch
) -> None:
    make_fake_app(_SHARED_WORKER_APP)
    monkeypatch.setattr(worker_module, "_SUBSCRIBER_POLL_SECONDS", 0.05)

    class _LateSubscriber(_LedgerBroker):
        async def subscriber_groups(self, targets: list[str]) -> dict[str, set[str]]:
            answer = await super().subscriber_groups(targets)
            self.groups = {"modulith-orders", "warehouse"}
            return answer

    broker = _LateSubscriber({"modulith-orders"})

    await _publish_triaged_from_a_served_worker(monkeypatch, broker, rounds=2)

    assert broker.sent == ["fakeapp.contracts.Triaged"]


async def test_a_worker_keeps_its_events_in_memory_while_the_broker_does_not_answer(
    make_fake_app, monkeypatch, caplog
) -> None:
    """A broker outage must not start failing events that only this worker consumes."""
    make_fake_app(_SHARED_WORKER_APP)
    monkeypatch.setattr(worker_module, "_SUBSCRIBER_POLL_SECONDS", 0.02)

    class _Outage(_LedgerBroker):
        async def subscriber_groups(self, targets: list[str]) -> dict[str, set[str]]:
            answer = await super().subscriber_groups(targets)
            self.groups = ConnectionError("connection refused")
            return answer

    broker = _Outage({"modulith-orders"})

    await _publish_triaged_from_a_served_worker(monkeypatch, broker, rounds=3)

    assert broker.sent == []
    assert caplog.text.count("cannot read who subscribes to this worker's events") == 1


async def test_a_worker_sends_every_event_when_the_broker_refuses_to_name_its_subscribers(
    make_fake_app, monkeypatch, caplog
) -> None:
    make_fake_app(_SHARED_WORKER_APP)
    broker = _LedgerBroker(PermissionError("no permission to run XINFO"))

    await _publish_triaged_from_a_served_worker(monkeypatch, broker)

    assert broker.sent == ["fakeapp.contracts.Triaged"]
    assert "no permission to run XINFO" in caplog.text


async def test_a_broker_nobody_can_reach_is_reported_once_by_the_failed_start(
    make_fake_app, monkeypatch, caplog
) -> None:
    make_fake_app(_SHARED_WORKER_APP)
    unreachable = ConnectionRefusedError("connect call failed")

    class _Unreachable(_NoopConsumer):
        async def start(self) -> None:
            raise unreachable

    with pytest.raises(RuntimeError, match="cannot use the test-noop-broker broker"):
        await _publish_triaged_from_a_served_worker(
            monkeypatch, _LedgerBroker(unreachable), build=lambda _spec: _Unreachable()
        )

    assert "connect call failed" not in caplog.text


class _QueueBroker(_RecordingBroker):
    """Someone's own broker, written from the extension guide."""

    def __init__(self) -> None:
        super().__init__()
        self.queues: dict[str, list[asyncio.Queue[Any]]] = {}

    async def publish(
        self, target: str, payload: bytes, headers: dict[str, str] | None = None
    ) -> None:
        await super().publish(target, payload, headers)
        for queue in self.queues.get(target, []):
            queue.put_nowait((payload, dict(headers or {})))


class _QueueConsumer:
    """Its consumer, which gives every event it receives to the module's bus."""

    def __init__(self, spec: ConsumerSpec) -> None:
        self.spec = spec
        self.queue: asyncio.Queue[Any] = asyncio.Queue()

    async def start(self) -> None:
        broker: Any = self.spec.broker_registry.get(self.spec.scheme)
        for target in self.spec.targets:
            broker.queues.setdefault(target, []).append(self.queue)

    def is_a_copy(self, headers: dict[str, str]) -> bool:
        return False

    async def stop(self) -> None:
        while not self.queue.empty():
            payload, headers = self.queue.get_nowait()
            if not self.is_a_copy(headers):
                event = self.spec.serializer.deserialize(payload, headers["event_type"])
                await self.spec.bus.publish(event)


@pytest.mark.parametrize(
    "consumers",
    [None, _CONSUMERS, {**_CONSUMERS, "fakeapp.contracts.Triaged": ["billing", "orders"]}],
    ids=["unknown", "nowhere-else", "billing-too"],
)
async def test_a_worker_keeps_its_events_with_a_broker_that_cannot_name_its_subscribers(
    make_fake_app, monkeypatch, caplog, consumers: dict[str, list[str]] | None
) -> None:
    """Such a plugin was written before its consumer had copies to skip, so an
    event that this worker sent too would reach the same listener twice."""
    make_fake_app(_SHARED_WORKER_APP)
    broker = _QueueBroker()

    await _publish_triaged_from_a_served_worker(
        monkeypatch, broker, rounds=2, consumers=consumers, build=_QueueConsumer
    )

    from fakeapp import orders

    assert orders.triaged == ["o-0", "o-1"]
    assert broker.sent == []
    (warning,) = (r for r in caplog.records if "subscriber_groups" in r.getMessage())
    assert warning.levelno == logging.WARNING
    assert "fakeapp.contracts.Triaged" in warning.getMessage()
    assert "publisher_module" in warning.getMessage()


async def test_a_consumer_that_skips_its_own_copies_can_share_an_event_with_a_service(
    make_fake_app, monkeypatch, caplog
) -> None:
    """The two things the warning above asks a plugin for."""
    make_fake_app(_SHARED_WORKER_APP)

    class _Broker(_QueueBroker):
        async def subscriber_groups(self, targets: list[str]) -> dict[str, set[str]]:
            return {target: {"modulith-orders", "warehouse"} for target in targets}

    class _Consumer(_QueueConsumer):
        def is_a_copy(self, headers: dict[str, str]) -> bool:
            module = f"{os.environ['MODULITH_APP_PACKAGE']}.{self.spec.module_name}"
            return module in headers.get("publisher_module", "").split(",")

    broker = _Broker()

    await _publish_triaged_from_a_served_worker(monkeypatch, broker, build=_Consumer)

    from fakeapp import orders

    assert orders.triaged == ["o-0"]
    assert broker.sent == ["fakeapp.contracts.Triaged"]
    assert "subscriber_groups" not in caplog.text


@pytest.mark.parametrize("listed", [True, False])
async def test_a_shared_worker_still_sends_what_others_may_consume_to_such_a_broker(
    make_fake_app, monkeypatch, listed: bool
) -> None:
    make_fake_app(_SHARED_WORKER_APP)
    broker = _RecordingBroker()
    elsewhere = {**_CONSUMERS, "fakeapp.contracts.Triaged": ["agent", "orders"]}

    await _publish_triaged_from_a_served_worker(
        monkeypatch, broker, hosted="billing,orders", consumers=elsewhere if listed else None
    )

    assert broker.sent == ["fakeapp.contracts.Triaged"]


async def test_an_event_only_a_listener_here_wants_is_published_although_nobody_subscribes(
    make_fake_app, monkeypatch
) -> None:
    """The database broker refuses a target without subscribers. A listener
    registered after the start, by a file a route imports, is no subscriber."""
    make_fake_app(_SHARED_WORKER_APP)

    class _DatabaseLike(_LedgerBroker):
        async def publish(
            self, target: str, payload: bytes, headers: dict[str, str] | None = None
        ) -> None:
            raise NoSubscribersError(target)

    _set_worker_env(monkeypatch, "orders")
    app = create_app()
    _register_noop_transport()
    assert _runtime.broker_registry is not None and _runtime.event_bus is not None
    _runtime.broker_registry.unregister("test-noop-broker")
    _runtime.broker_registry.register("test-noop-broker", _DatabaseLike(set()))
    from fakeapp.contracts import OrderPlaced

    async with app.router.lifespan_context(app):
        with pytest.raises(NoSubscribersError):
            await publish(OrderPlaced(order_id="nobody"))
        handled = []

        async def late(event: OrderPlaced) -> None:
            handled.append(event.order_id)

        _runtime.event_bus.register(OrderPlaced, late)
        await publish(OrderPlaced(order_id="late"))

    assert handled == ["late"]


@pytest.mark.parametrize(
    ("hosted", "listed", "missing"),
    [
        ("agent", ["billing"], True),
        ("agent", ["agent", "billing"], False),
        ("billing,orders", ["agent"], True),
    ],
)
def test_a_worker_reports_a_listener_modulith_run_did_not_know(
    make_fake_app, monkeypatch, caplog, hosted: str, listed: list[str], missing: bool
) -> None:
    """A worker restarted with new code can listen to an event that another
    worker, told who consumes it when ``modulith run`` started, keeps in memory."""
    make_fake_app(_SHARED_WORKER_APP)
    _set_worker_env(monkeypatch, hosted)
    _set_event_consumers(monkeypatch, {**_CONSUMERS, "fakeapp.contracts.OrderPlaced": listed})

    with caplog.at_level(logging.ERROR, logger="modulith.worker"):
        create_app()

    errors = [r.getMessage() for r in caplog.records if r.levelno == logging.ERROR]
    if missing:
        assert len(errors) == 1
        assert "fakeapp.contracts.OrderPlaced" in errors[0]
        assert "restart modulith run" in errors[0]
    else:
        assert errors == []


@pytest.mark.parametrize("value", ["billing,,orders", "billing,", " "])
def test_worker_refuses_an_empty_module_name(make_fake_app, monkeypatch, value: str) -> None:
    make_fake_app(_SHARED_WORKER_APP)
    _set_worker_env(monkeypatch, value)

    with pytest.raises(RuntimeError, match="names an empty module"):
        create_app()


@pytest.fixture
def server_log() -> Iterator[_Lines]:
    yield from _capturing("uvicorn.error")


async def _fail_to_start() -> None:
    """Run the worker's startup as uvicorn does, which logs why it failed."""
    import uvicorn
    from uvicorn.lifespan.on import LifespanOn

    config = uvicorn.Config(create_app(), log_config=None)
    config.load()
    lifespan = LifespanOn(config)
    await lifespan.startup()
    assert lifespan.should_exit


async def test_worker_names_a_broker_it_cannot_reach_in_one_line(
    make_fake_app, monkeypatch, server_log: _Lines
) -> None:
    pytest.importorskip("asyncpg", reason="needs the modupy[postgres] extra (asyncpg)")
    make_fake_app(_SHARED_WORKER_APP)
    _set_worker_env(monkeypatch, "agent")
    where = f"127.0.0.1:{_free_port()}/shop"
    monkeypatch.setenv("MODULITH_BROKER", "database")
    monkeypatch.setenv("MODULITH_BROKER_URL", f"postgresql+asyncpg://app:s3cret@{where}")

    await _fail_to_start()

    text = "\n".join(server_log.lines)
    assert "Traceback" not in text
    assert "s3cret" not in text
    named = [line for line in text.splitlines() if "database broker" in line]
    assert len(named) == 1
    assert named[0].startswith(
        f"cannot use the database broker at postgresql+asyncpg://***@{where}: "
    )


async def test_worker_reports_a_missing_broker_adapter_in_one_line(
    make_fake_app, monkeypatch, server_log: _Lines
) -> None:
    make_fake_app(_SHARED_WORKER_APP)
    _set_worker_env(monkeypatch, "agent")

    await _fail_to_start()

    text = "\n".join(server_log.lines)
    assert "Traceback" not in text
    assert "no broker adapter is registered for scheme 'test-noop-broker'" in text


@pytest.mark.parametrize(
    ("settings", "error"),
    [
        ({"MODULITH_OUTBOX": "postgres"}, "outbox is 'postgres' but no outbox store is bound"),
        ({"MODULITH_MODULE": ""}, "process-per-module worker requires the MODULITH_MODULE and"),
        ({"MODULITH_MODULE": "ordrs"}, "MODULITH_MODULE='ordrs': there is no module"),
        ({"MODULITH_APP_PACKAGE": "shopp"}, "MODULITH_APP_PACKAGE='shopp': there is no module"),
    ],
    ids=["outbox", "unset", "module", "package"],
)
def test_uvicorn_ends_with_one_line_for_a_mistake_in_the_settings(
    make_fake_app, monkeypatch, tmp_path: Path, settings: dict[str, str], error: str
) -> None:
    make_fake_app({"orders": ""})
    _set_worker_env(monkeypatch, "orders")
    serve = ["uvicorn", "modulith._worker:create_app", "--factory", "--port", str(_free_port())]

    done = subprocess.run(
        [sys.executable, "-m", *serve],
        env={**os.environ, "PYTHONPATH": str(tmp_path), **settings},
        capture_output=True,
        text=True,
        timeout=240,
    )

    assert done.returncode == 1
    [line] = [line for line in done.stderr.splitlines() if "ERROR" in line or "Traceback" in line]
    assert line.startswith(f"ERROR:    {error}")


def test_worker_keeps_the_error_of_an_import_inside_its_module(make_fake_app, monkeypatch) -> None:
    make_fake_app({"orders": "import not_installed_here"})
    _set_worker_env(monkeypatch, "orders")

    with pytest.raises(ModuleNotFoundError, match="not_installed_here"):
        create_app()


async def test_worker_keeps_the_traceback_of_a_bug_at_start(
    make_fake_app, monkeypatch, server_log: _Lines
) -> None:
    class BuggyConsumer(_NoopConsumer):
        async def start(self) -> None:
            raise KeyError("targets")

    make_fake_app(_SHARED_WORKER_APP)
    _set_worker_env(monkeypatch, "agent")
    monkeypatch.setattr(worker_module, "_build_consumer", lambda *_: BuggyConsumer())

    await _fail_to_start()

    text = "\n".join(server_log.lines)
    assert "Traceback" in text
    assert "KeyError: 'targets'" in text
