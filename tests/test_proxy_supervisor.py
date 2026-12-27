"""Regression tests for the reverse proxy and the supervisor that fronts it.

Each test states the behaviour it pins and why getting it wrong is harmful.
The proxy tests drive the real ASGI app through ``httpx.ASGITransport`` (no
sockets, no mocks of the code under test); supervisor lifecycle tests spawn
real subprocesses and are marked ``integration`` like the rest of the
lifecycle suite.
"""

from __future__ import annotations

import asyncio
import contextlib
import gzip
import json
import os
import re
import signal
import sys
import textwrap
import time
from collections.abc import AsyncIterator, Callable, MutableMapping
from http import HTTPStatus
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi import FastAPI, Request
from fastapi.testclient import TestClient

from modulith._worker import NONCE_HEADER, identity_proof
from modulith.proxy import RoutingRule, create_proxy_app
from modulith.supervisor import (
    Restart,
    Supervisor,
    WorkerSpec,
    _build_worker_env,
    _resolve_actuator,
    derive_specs_from_config,
    run_supervised,
)

from conftest import (
    _free_port,
    _free_port_block,
    _health_answer,
    _held_backend,
    _serve,
    _wait_for,
)

# ---------------------------------------------------------------------------
# Replica round-robin: every replica gets HTTP traffic and a health check
# ---------------------------------------------------------------------------


def _replica_upstream(served_by: str) -> FastAPI:
    up = FastAPI()

    @up.get("/orders/ping")
    async def ping() -> dict[str, str]:
        return {"served_by": served_by}

    @up.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    return up


async def test_proxy_round_robins_across_two_replicas() -> None:
    """`_rules_from_specs` used to emit only the first replica's port, so a
    module running two worker processes never got traffic on the second —
    the proxy must alternate requests across every replica of one module."""
    client = httpx.AsyncClient(
        mounts={
            "http://replica-a": httpx.ASGITransport(app=_replica_upstream("a")),
            "http://replica-b": httpx.ASGITransport(app=_replica_upstream("b")),
        }
    )
    rule = RoutingRule(
        prefix="/orders",
        backend_url="http://replica-a",
        backend_urls=("http://replica-a", "http://replica-b"),
    )
    proxy_app = create_proxy_app([rule], client=client)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=proxy_app), base_url="http://proxy"
    ) as proxy_client:
        served = [(await proxy_client.get("/orders/ping")).json()["served_by"] for _ in range(4)]

    assert served == ["a", "b", "a", "b"]


def _dead_transport() -> httpx.MockTransport:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused", request=request)

    return httpx.MockTransport(handler)


async def test_dead_replica_is_skipped_once_its_health_check_fails() -> None:
    """A replica that fails its own `/_modulith/health` probe must be
    skipped by the round-robin, not just reported — otherwise a module with
    one dead replica out of two still sends every other request into a 502."""
    client = httpx.AsyncClient(
        mounts={
            "http://replica-a": httpx.ASGITransport(app=_replica_upstream("a")),
            "http://replica-b": _dead_transport(),
        }
    )
    rule = RoutingRule(
        prefix="/orders",
        backend_url="http://replica-a",
        backend_urls=("http://replica-a", "http://replica-b"),
    )
    proxy_app = create_proxy_app([rule], client=client)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=proxy_app), base_url="http://proxy"
    ) as proxy_client:
        health = await proxy_client.get("/_modulith/health")
        served = [(await proxy_client.get("/orders/ping")).json()["served_by"] for _ in range(3)]

    assert health.json()["backends"]["/orders"] == "ok"  # replica-a keeps the module up
    assert served == ["a", "a", "a"]  # replica-b is dead, so every request lands on replica-a


async def test_down_marking_expires_after_retry_interval(monkeypatch: pytest.MonkeyPatch) -> None:
    """A replica marked down must be retried after the expiration window,
    even if other replicas are healthy — otherwise a restarted replica
    is excluded forever in a two-replica setup."""
    now = [1000.0]

    def mock_monotonic() -> float:
        return now[0]

    monkeypatch.setattr("time.monotonic", mock_monotonic)

    rule = RoutingRule(
        prefix="/orders",
        backend_url="http://replica-a",
        backend_urls=("http://replica-a", "http://replica-b"),
    )

    rule.mark_down("http://replica-b")

    backend = rule.next_backend()
    assert backend == "http://replica-a"

    backend = rule.next_backend()
    assert backend == "http://replica-a"

    now[0] = 1000.0 + 5.0 + 0.1

    backend = rule.next_backend()
    assert backend == "http://replica-b"


async def test_down_marking_during_retry_interval_skips_replica(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A replica marked down within the retry window must still be skipped."""
    now = [1000.0]

    def mock_monotonic() -> float:
        return now[0]

    monkeypatch.setattr("time.monotonic", mock_monotonic)

    rule = RoutingRule(
        prefix="/orders",
        backend_url="http://replica-a",
        backend_urls=("http://replica-a", "http://replica-b"),
    )

    rule.mark_down("http://replica-b")

    backend = rule.next_backend()
    assert backend == "http://replica-a"

    now[0] = 1000.0 + 2.0

    backend = rule.next_backend()
    assert backend == "http://replica-a"


async def test_all_replicas_down_still_returns_one() -> None:
    """Even when all replicas are marked down and all are expired,
    next_backend() must return one (fallback behavior)."""
    rule = RoutingRule(
        prefix="/orders",
        backend_url="http://replica-a",
        backend_urls=("http://replica-a", "http://replica-b"),
    )

    rule.mark_down("http://replica-a")
    rule.mark_down("http://replica-b")

    backend = rule.next_backend()
    assert backend in ("http://replica-a", "http://replica-b")


async def test_health_reports_failed_given_up_module_distinctly() -> None:
    """A module whose crash-loop breaker has permanently given up must read
    differently from one merely mid-restart-backoff — both otherwise report
    the same generic "unreachable" from a bare connection failure."""
    rules = [RoutingRule(prefix="/orders", backend_url="http://127.0.0.1:59999")]
    proxy_app = create_proxy_app(
        rules,
        client=httpx.AsyncClient(),
        failed_instances=lambda: frozenset({"orders"}),
    )

    with TestClient(proxy_app) as client:
        resp = client.get("/_modulith/health")

    assert resp.status_code == 503
    assert resp.json()["backends"]["/orders"] == "failed (given up)"


async def test_health_reports_unreachable_when_not_yet_given_up() -> None:
    """Companion: with no failed_instances wiring, the same unreachable
    backend stays the generic "unreachable" — the distinct state only fires
    once the breaker has actually given up."""
    rules = [RoutingRule(prefix="/orders", backend_url="http://127.0.0.1:59999")]
    proxy_app = create_proxy_app(rules, client=httpx.AsyncClient())

    with TestClient(proxy_app) as client:
        resp = client.get("/_modulith/health")

    assert resp.json()["backends"]["/orders"] == "unreachable"


# ---------------------------------------------------------------------------
# Body-size cap must be enforced while streaming, not after
# ---------------------------------------------------------------------------


async def test_proxy_aborts_oversized_chunked_body_before_buffering_it() -> None:
    """A chunked upload (no Content-Length) must be rejected with
    413 as soon as the accumulated size exceeds max_request_body_bytes —
    without first materializing the whole body in memory."""
    upstream = FastAPI()

    @upstream.post("/orders/echo")
    async def echo() -> dict[str, bool]:  # pragma: no cover - must not be hit
        return {"reached": True}

    proxy_app = create_proxy_app(
        [RoutingRule(prefix="/orders", backend_url="http://orders-worker")],
        client=httpx.AsyncClient(transport=httpx.ASGITransport(app=upstream)),
        max_request_body_bytes=64,
    )

    total_chunks = 1000
    consumed = 0

    async def body_gen() -> AsyncIterator[bytes]:
        nonlocal consumed
        for _ in range(total_chunks):
            consumed += 1
            yield b"x" * 32  # 32 KiB total, 512x over the 64-byte cap

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=proxy_app), base_url="http://proxy"
    ) as client:
        # An async-iterable body is sent chunked, with no Content-Length —
        # bypassing the header fast-path entirely.
        resp = await client.post("/orders/echo", content=body_gen())

    assert resp.status_code == 413
    # The cap (64 bytes) is crossed on the 3rd 32-byte chunk; the proxy must
    # stop reading there instead of buffering all 1000 chunks first.
    assert consumed < total_chunks


async def test_proxy_answers_an_upload_abandoned_mid_body_without_raising() -> None:
    """A client that disconnected mid-upload made ``request.stream()`` raise
    ``ClientDisconnect`` out of the proxy, which uvicorn logs as an ERROR with a
    full traceback. The truncated body must not reach the worker either."""
    reached: list[httpx.Request] = []

    def worker(request: httpx.Request) -> httpx.Response:
        reached.append(request)
        return httpx.Response(200)

    proxy_app = create_proxy_app(
        [RoutingRule(prefix="/orders", backend_url="http://orders-worker")],
        client=httpx.AsyncClient(transport=httpx.MockTransport(worker)),
    )
    scope = {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.3"},
        "http_version": "1.1",
        "method": "POST",
        "scheme": "http",
        "path": "/orders/echo",
        "raw_path": b"/orders/echo",
        "query_string": b"",
        "root_path": "",
        "headers": [(b"host", b"proxy"), (b"content-length", b"100000")],
        "client": ("127.0.0.1", 12345),
        "server": ("proxy", 80),
    }
    incoming: list[MutableMapping[str, Any]] = [
        {"type": "http.request", "body": b"a" * 100, "more_body": True}
    ]
    messages: list[MutableMapping[str, Any]] = []

    async def receive() -> MutableMapping[str, Any]:
        return incoming.pop(0) if incoming else {"type": "http.disconnect"}

    async def send(message: MutableMapping[str, Any]) -> None:
        messages.append(message)

    await proxy_app(scope, receive, send)

    assert reached == []
    assert next(m for m in messages if m["type"] == "http.response.start")["status"] == 499


# ---------------------------------------------------------------------------
# build_request failures must not escape as raw 500s
# ---------------------------------------------------------------------------


def _echo_upstream() -> FastAPI:
    up = FastAPI()

    @up.get("/orders/ping")
    async def ping() -> dict[str, bool]:
        return {"pong": True}

    return up


@pytest.mark.parametrize("encoded", ["%00", "%7f"])
async def test_proxy_forwards_percent_encoded_control_bytes_upstream(encoded: str) -> None:
    """Building the upstream URL from
    ``request.url.path`` (already percent-*decoded*) made httpx.build_request
    raise InvalidURL for a decoded non-printable byte — an uncaught 500. The
    proxy forwards the client's exact raw, still-encoded bytes
    (``scope["raw_path"]``) instead, so httpx never sees a decoded control
    byte and the request reaches the upstream intact — which is the correct
    reverse-proxy behavior (let the backend decide), not a 400 rejection."""
    proxy_app = create_proxy_app(
        [RoutingRule(prefix="/orders", backend_url="http://orders-worker")],
        client=httpx.AsyncClient(transport=httpx.ASGITransport(app=_echo_upstream())),
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=proxy_app), base_url="http://proxy"
    ) as client:
        # No exception may escape the app either way; the request is
        # genuinely forwarded, so the upstream's own 404 (no such route)
        # comes back — not the proxy's build-time 400.
        resp = await client.get(f"/orders/{encoded}")
        control = await client.get("/orders/ping")

    assert resp.status_code == 404
    assert control.status_code == 200  # the app keeps serving normally


async def test_proxy_maps_non_ascii_header_bytes_to_clean_400() -> None:
    """A forwarded header carrying a raw non-ASCII octet (latin-1
    decoded by the ASGI server) makes build_request raise UnicodeEncodeError
    outside the try/except — an unhandled 500. Must be a clean 400 instead."""
    proxy_app = create_proxy_app(
        [RoutingRule(prefix="/orders", backend_url="http://orders-worker")],
        client=httpx.AsyncClient(transport=httpx.ASGITransport(app=_echo_upstream())),
    )

    # httpx refuses to *send* non-ASCII headers, so drive the raw ASGI app
    # with a hand-built scope — exactly what a real HTTP/1.1 server hands the
    # app for a header line containing the octet 0xE9.
    scope = {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.3"},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": "/orders/ping",
        "raw_path": b"/orders/ping",
        "query_string": b"",
        "root_path": "",
        "headers": [(b"host", b"proxy"), (b"x-evil", b"\xe9value")],
        "client": ("127.0.0.1", 12345),
        "server": ("proxy", 80),
    }
    messages: list[MutableMapping[str, Any]] = []

    async def receive() -> MutableMapping[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(message: MutableMapping[str, Any]) -> None:
        messages.append(message)

    # The exception must not propagate out of the ASGI call...
    await proxy_app(scope, receive, send)
    # ...and the response the client sees must be the proxy's own 400, not
    # ServerErrorMiddleware's 500.
    start = next(m for m in messages if m["type"] == "http.response.start")
    assert start["status"] == 400


# ---------------------------------------------------------------------------
# /_modulith/health must fan out concurrently, not sequentially
# ---------------------------------------------------------------------------


async def test_health_actuator_checks_backends_concurrently() -> None:
    """The health fan-out awaited each backend in a plain for
    loop, so total latency scaled O(N * per-backend latency). Rendezvous
    barrier: every /health handler waits until ALL checks have arrived, then
    answers ok. Sequential checks can never rendezvous (the first would block
    forever); only a concurrent fan-out turns the overall status "ok"."""
    n_backends = 3
    arrived: list[int] = []
    all_arrived = asyncio.Event()

    upstream = FastAPI()

    @upstream.get("/health")
    async def health() -> dict[str, str]:
        arrived.append(1)
        if len(arrived) >= n_backends:
            all_arrived.set()
        # Bounded wait: under sequential dispatch this times out (ASGI
        # transport enforces no client timeout) instead of hanging the test.
        await asyncio.wait_for(all_arrived.wait(), timeout=60.0)
        return {"status": "ok"}

    rules = [
        RoutingRule(prefix=f"/mod{i}", backend_url=f"http://backend-{i}") for i in range(n_backends)
    ]
    proxy_app = create_proxy_app(
        rules, client=httpx.AsyncClient(transport=httpx.ASGITransport(app=upstream))
    )

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=proxy_app), base_url="http://proxy"
    ) as client:
        resp = await client.get("/_modulith/health")

    body = resp.json()
    assert body["status"] == "ok"
    assert all(state == "ok" for state in body["backends"].values())


# ---------------------------------------------------------------------------
# Actuator token comparison (behavioral regression)
# ---------------------------------------------------------------------------


def test_actuator_token_rejects_wrong_and_partial_tokens() -> None:
    """The comparison moved from `==` to hmac.compare_digest (the
    timing property itself is not testable deterministically); this pins the
    behavioral contract — wrong, prefix-matching, and absent tokens are all
    401, the exact token is 200."""
    proxy_app = create_proxy_app(
        [RoutingRule(prefix="/orders", backend_url="http://orders-worker")],
        client=httpx.AsyncClient(transport=httpx.ASGITransport(app=_echo_upstream())),
        actuator_token="secret-token",
    )
    with TestClient(proxy_app) as client:
        assert client.get("/_modulith/topology").status_code == 401
        assert (
            client.get(
                "/_modulith/topology", headers={"authorization": "Bearer secret-tokex"}
            ).status_code
            == 401
        )
        assert (
            client.get(
                "/_modulith/topology", headers={"authorization": "Bearer secret"}
            ).status_code
            == 401
        )
        assert (
            client.get(
                "/_modulith/topology", headers={"authorization": "Bearer secret-token"}
            ).status_code
            == 200
        )


# ---------------------------------------------------------------------------
# Actuator token must be reachable from a real config surface
# ---------------------------------------------------------------------------


class _NoopSupervisor(Supervisor):
    """Real Supervisor type (satisfies run_supervised's annotation) that
    skips subprocess management — these tests only inspect the proxy app."""

    async def start(self) -> None:
        pass

    async def stop(self) -> None:
        pass


async def test_run_supervised_wires_actuator_token_from_env(monkeypatch) -> None:
    """create_proxy_app's actuator_token existed but no production
    call path could ever set it — run_supervised built the proxy without it,
    leaving actuator endpoints permanently unauthenticated. The
    MODULITH_ACTUATOR_TOKEN env var must reach the proxy app."""
    monkeypatch.setenv("MODULITH_ACTUATOR_TOKEN", "env-secret")
    captured: dict[str, Any] = {}

    async def fake_serve(app: object, host: str, port: int) -> None:
        captured["app"] = app

    await run_supervised(
        [WorkerSpec("orders", "app", 9001)],
        "127.0.0.1",
        8000,
        supervisor=_NoopSupervisor([]),
        serve=fake_serve,
    )

    with TestClient(captured["app"]) as client:
        denied = client.get("/_modulith/topology")
        allowed = client.get("/_modulith/topology", headers={"authorization": "Bearer env-secret"})
    assert denied.status_code == 401
    assert allowed.status_code == 200


@pytest.mark.real_process
async def test_run_supervised_applies_proxy_max_connections_from_env(monkeypatch) -> None:
    """MODULITH_PROXY_MAX_CONNECTIONS bounds the proxy's upstream pool: at 1,
    a second concurrent request waits out the pool timeout and gets 503."""
    monkeypatch.setenv("MODULITH_PROXY_MAX_CONNECTIONS", "1")
    backend_port, proxy_port = _free_port(), _free_port()
    captured: dict[str, Any] = {}

    async def fake_serve(app: object, host: str, port: int) -> None:
        captured["app"] = app

    spec = WorkerSpec("orders", "app", backend_port)
    await run_supervised(
        [spec], "127.0.0.1", 8000, supervisor=_NoopSupervisor([]), serve=fake_serve
    )
    deployment = (spec.env or {})["MODULITH_DEPLOYMENT_TOKEN"]
    release, in_flight = asyncio.Event(), [0]
    servers = [
        await _serve(_held_backend(release, in_flight, deployment), backend_port, "h11"),
        await _serve(captured["app"], proxy_port, "h11"),
    ]
    try:
        async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{proxy_port}", timeout=30) as c:
            held = asyncio.create_task(c.get("/orders/slow"))
            await _wait_for(lambda: in_flight[0] >= 1, 10.0)
            exhausted = await c.get("/orders/fast")
            release.set()
            await held
    finally:
        release.set()
        for server, _ in servers:
            server.should_exit = True
        await asyncio.gather(*(task for _, task in servers))

    assert (exhausted.status_code, exhausted.json()) == (
        503,
        {"detail": "proxy connection pool exhausted"},
    )


def test_run_supervised_rejects_non_positive_proxy_max_connections(monkeypatch) -> None:
    from modulith.config import ConfigurationError

    monkeypatch.setenv("MODULITH_PROXY_MAX_CONNECTIONS", "0")
    with pytest.raises(ConfigurationError, match="MODULITH_PROXY_MAX_CONNECTIONS"):
        asyncio.run(
            run_supervised(
                [WorkerSpec("orders", "app", 9001)],
                "127.0.0.1",
                8000,
                supervisor=_NoopSupervisor([]),
                serve=lambda app, host, port: asyncio.sleep(0),
            )
        )


async def test_run_supervised_without_token_leaves_actuator_open(monkeypatch) -> None:
    """Companion: no env var, no kwarg → actuator stays open, the
    documented default."""
    monkeypatch.delenv("MODULITH_ACTUATOR_TOKEN", raising=False)
    captured: dict[str, Any] = {}

    async def fake_serve(app: object, host: str, port: int) -> None:
        captured["app"] = app

    await run_supervised(
        [WorkerSpec("orders", "app", 9001)],
        "127.0.0.1",
        8000,
        supervisor=_NoopSupervisor([]),
        serve=fake_serve,
    )

    with TestClient(captured["app"]) as client:
        assert client.get("/_modulith/topology").status_code == 200


# ---------------------------------------------------------------------------
# A 0/negative worker count must fail loudly, not collide ports
# ---------------------------------------------------------------------------


def test_derive_specs_rejects_zero_worker_count(make_fake_app) -> None:
    """derive_specs_from_config advanced the port counter by the
    raw (unclamped) count while _instance_plan clamps to max(1, count) — a
    workers.<module>=0 entry silently assigned two modules the same port.
    Loud-config-error contract: reject counts < 1 at derivation time."""
    make_fake_app({"orders": "", "inventory": "", "reports": ""})

    with pytest.raises(ValueError, match="orders"):
        derive_specs_from_config({"package": "fakeapp", "workers": {"default": 1, "orders": 0}})


def test_derive_specs_rejects_negative_worker_count(make_fake_app) -> None:
    """A negative count ran the port counter *backward*, assigning
    a later module a port before an earlier one. Must raise instead."""
    make_fake_app({"a": "", "b": "", "c": ""})

    with pytest.raises(ValueError, match="b"):
        derive_specs_from_config({"package": "fakeapp", "workers": {"b": -2}})


def test_derive_specs_rejects_non_positive_default_count(make_fake_app) -> None:
    """The shared `default` count gets the same >= 1 validation."""
    make_fake_app({"orders": ""})

    with pytest.raises(ValueError, match="default"):
        derive_specs_from_config({"package": "fakeapp", "workers": {"default": 0}})


# ---------------------------------------------------------------------------
# A deployment that exposes no router at all must say so before it starts
# ---------------------------------------------------------------------------


_ROUTER_IN_SUBMODULE = """
    from fastapi import APIRouter

    router = APIRouter()

    @router.get("/ping")
    async def ping() -> dict[str, bool]:
        return {"pong": True}
"""


def test_derive_specs_warns_when_no_module_exposes_a_router(make_fake_app, caplog) -> None:
    """Workers mount ``<module>.router`` and nothing else, so an app that keeps
    its APIRouter in ``<module>/api.py`` without re-exporting it starts a full
    set of healthy workers that 404 every request. This process is the only one
    that sees every module, so it is where "this deployment serves no HTTP"
    can be said — and it must be said at WARNING, since neither the CLI nor
    uvicorn gives the root logger a handler for INFO."""
    make_fake_app(
        {"orders": "", "inventory": ""},
        extra_files={"orders/api.py": _ROUTER_IN_SUBMODULE},
    )
    caplog.set_level("INFO", logger="modulith.supervisor")

    specs = derive_specs_from_config({"package": "fakeapp"})

    assert [s.module_name for s in specs] == ["inventory", "orders"]
    warnings = [
        r.getMessage()
        for r in caplog.records
        if r.name == "modulith.supervisor" and r.levelname == "WARNING"
    ]
    assert any("'router'" in m and "orders" in m and "404" in m for m in warnings), (
        f"a deployment with no HTTP surface started silently: {caplog.text}"
    )


def test_derive_specs_does_not_warn_when_a_module_exposes_a_router(make_fake_app, caplog) -> None:
    """A listener-only module alongside a routed one is a legitimate shape —
    reporting it at WARNING would train operators to ignore the warning that
    matters. It stays at INFO, naming both sides."""
    make_fake_app({"orders": _ROUTER_IN_SUBMODULE, "inventory": ""})
    caplog.set_level("INFO", logger="modulith.supervisor")

    derive_specs_from_config({"package": "fakeapp"})

    supervisor_logs = [r for r in caplog.records if r.name == "modulith.supervisor"]
    assert [r.getMessage() for r in supervisor_logs if r.levelname == "WARNING"] == []
    assert any(
        "inventory" in r.getMessage() and "orders" in r.getMessage()
        for r in supervisor_logs
        if r.levelname == "INFO"
    ), caplog.text


# ---------------------------------------------------------------------------
# Completed log-forwarder tasks must not accumulate until stop()
# ---------------------------------------------------------------------------


@pytest.mark.real_process
async def test_log_forwarder_tasks_are_pruned_when_worker_exits() -> None:
    """Every (re)spawn appended two log-forwarder tasks to
    Supervisor._log_tasks and nothing removed finished entries outside
    stop() — a crash-looping worker grew the list without bound. Completed
    forwarders must drop out of the tracking collection on their own."""
    spec = WorkerSpec("orders", "fakeapp", 9001)
    sup = Supervisor([spec], command_builder=lambda s, p: [sys.executable, "-c", "print('bye')"])

    proc = await sup._spawn("orders", spec, 9001)
    await proc.wait()
    # Both forwarders (stdout + stderr) hit EOF once the process is gone;
    # drain them, give done-callbacks one loop tick, then the tracking
    # collection must be empty — no stop() involved.
    await asyncio.gather(*list(sup._log_tasks), return_exceptions=True)
    await asyncio.sleep(0)

    assert len(sup._log_tasks) == 0


# ---------------------------------------------------------------------------
# A worker respawned during stop() must still get SIGTERM
# ---------------------------------------------------------------------------


@pytest.mark.real_process
async def test_worker_respawned_during_stop_still_gets_sigterm() -> None:
    """stop()'s SIGTERM cascade is a one-shot snapshot of
    self._processes. A monitor that is *inside* _spawn (respawning a crashed
    worker) when stop() runs registers its process after the snapshot — that
    worker was never SIGTERM'd, the monitor blocked on it for the full
    shutdown_timeout, and the final reap SIGKILLed it. The respawned worker
    must exit via SIGTERM, gracefully."""
    spawn_entered = asyncio.Event()
    spawn_gate = asyncio.Event()
    spawn_calls: list[int] = []

    class _GatedSupervisor(Supervisor):
        """Real Supervisor whose respawn path can be held at a barrier so the
        test can run stop()'s cascade at exactly the racy moment."""

        async def _spawn(
            self, name: str, spec: WorkerSpec, port: int
        ) -> asyncio.subprocess.Process:
            spawn_calls.append(1)
            if len(spawn_calls) >= 2:  # the respawn, not the initial spawn
                spawn_entered.set()
                await spawn_gate.wait()
            return await super()._spawn(name, spec, port)

    def builder(spec: WorkerSpec, port: int) -> list[str]:
        if len(spawn_calls) <= 1:  # initial worker crashes immediately
            return [sys.executable, "-c", "import sys; sys.exit(7)"]
        return [sys.executable, "-c", "import time; time.sleep(30)"]

    sup = _GatedSupervisor(
        [WorkerSpec("orders", "fakeapp", 9001)],
        command_builder=builder,
        restart_initial_delay=0.01,
        restart_max_delay=0.01,
        shutdown_timeout=5.0,
    )
    await sup.start()
    # Deterministic rendezvous: the monitor saw the crash, slept its backoff,
    # and is now held inside the respawn — before process registration.
    await asyncio.wait_for(spawn_entered.wait(), timeout=60.0)

    stop_task = asyncio.create_task(sup.stop())
    await asyncio.sleep(0)  # let stop() run its synchronous SIGTERM pass
    assert sup._stopping
    spawn_gate.set()  # respawn proceeds and registers AFTER the cascade
    await stop_task

    proc = sup._processes["orders"]
    # Graceful shutdown: SIGTERM (-15), never only the SIGKILL (-9) reap.
    assert proc.returncode == -signal.SIGTERM


# ---------------------------------------------------------------------------
# SIGKILL of the supervisor must not orphan worker processes
# ---------------------------------------------------------------------------


@pytest.mark.real_process
@pytest.mark.skipif(sys.platform != "linux", reason="PR_SET_PDEATHSIG is Linux-only")
async def test_workers_die_when_supervisor_is_sigkilled(tmp_path: Path) -> None:
    """Workers were spawned with no parent-death signal, so a
    SIGKILL'd (OOM-killed) supervisor orphaned them; the orphan kept its
    statically-assigned port bound and permanently blocked the module's
    restart under a fresh supervisor. With PR_SET_PDEATHSIG the worker must
    exit shortly after its supervisor dies."""
    runner = tmp_path / "runner.py"
    runner.write_text(
        textwrap.dedent(
            """
            import asyncio, sys
            from modulith.supervisor import Supervisor, WorkerSpec

            async def main():
                sup = Supervisor(
                    [WorkerSpec("w", "pkg", 9001)],
                    command_builder=lambda s, p: [
                        sys.executable, "-c", "import time; time.sleep(60)",
                    ],
                )
                await sup.start()
                proc = next(iter(sup._processes.values()))
                print(proc.pid, flush=True)
                await asyncio.sleep(60)

            asyncio.run(main())
            """
        )
    )
    worker_pid: int | None = None
    runner_proc = await asyncio.create_subprocess_exec(
        sys.executable,
        str(runner),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        assert runner_proc.stdout is not None
        line = await asyncio.wait_for(runner_proc.stdout.readline(), timeout=15.0)
        worker_pid = int(line)
        os.kill(worker_pid, 0)  # worker is alive under the live supervisor

        runner_proc.kill()  # SIGKILL: Supervisor.stop() never runs
        await runner_proc.wait()

        # PDEATHSIG delivers SIGTERM to the worker; bounded poll (max 5s)
        # for it to vanish rather than sleeping a fixed interval.
        for _ in range(200):
            try:
                os.kill(worker_pid, 0)
            except ProcessLookupError:
                break
            await asyncio.sleep(0.025)
        else:
            pytest.fail(f"worker {worker_pid} survived the supervisor's SIGKILL — orphaned")
    finally:
        if runner_proc.returncode is None:
            runner_proc.kill()
            await runner_proc.wait()
        if worker_pid is not None:
            try:
                os.kill(worker_pid, signal.SIGKILL)
            except ProcessLookupError:
                pass


# ---------------------------------------------------------------------------
# Socket-level proxy tests
#
# Every other proxy test drives the ASGI app in-process via ASGITransport,
# which never exercises a real HTTP/1.1 wire parser. These tests run the
# proxy AND its upstream as real uvicorn servers talking over real loopback
# TCP sockets, so header duplication and raw path encoding survive an actual
# wire round-trip (h11's request parsing), not just Starlette's in-process
# Request object.
# ---------------------------------------------------------------------------


async def _serve_app_over_socket(app: Any, port: int) -> asyncio.Task[None]:
    """Bind ``app`` to a real loopback socket via uvicorn; block until reachable."""
    import uvicorn

    config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning")
    server = uvicorn.Server(config)
    task = asyncio.create_task(server.serve())

    deadline = time.monotonic() + 60.0
    async with httpx.AsyncClient() as probe:
        while True:
            try:
                await probe.get(f"http://127.0.0.1:{port}/", timeout=1.0)
                break
            except httpx.TransportError:
                assert not task.done(), f"server on port {port} died: {task.exception()!r}"
                assert time.monotonic() < deadline, f"server on port {port} never came up"
                await asyncio.sleep(0.05)
    return task


async def _stop_socket_server(task: asyncio.Task[None]) -> None:
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task


def _raw_echo_upstream() -> Any:
    """A raw ASGI app (no FastAPI routing) that echoes exactly what it received.

    Bypassing FastAPI/Starlette's own request parsing on the upstream side
    means the response reports precisely the bytes h11 handed to the ASGI
    scope — the ground truth for what actually crossed the wire.
    """

    async def app(scope: MutableMapping[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] != "http":
            return
        body_chunks: list[bytes] = []
        while True:
            message = await receive()
            body_chunks.append(message.get("body", b""))
            if not message.get("more_body", False):
                break
        import json

        payload = json.dumps(
            {
                "raw_path": scope["raw_path"].decode("latin-1"),
                "query_string": scope["query_string"].decode("latin-1"),
                "headers": [
                    [k.decode("latin-1"), v.decode("latin-1")] for k, v in scope["headers"]
                ],
            }
        ).encode()
        await send(
            {
                "type": "http.response.start",
                "status": 200,
                "headers": [(b"content-type", b"application/json")],
            }
        )
        await send({"type": "http.response.body", "body": payload})

    return app


@pytest.mark.real_process
async def test_proxy_preserves_duplicate_headers_and_raw_path_over_real_sockets() -> None:
    """Real end-to-end proof (not ASGITransport) that the proxy (a)
    preserves every occurrence of a repeated header name and (b) forwards an
    encoded-slash path segment (``%2F``) as the exact bytes the client sent,
    rather than the decoded (and therefore re-segmented) path."""
    upstream_port = _free_port()
    proxy_port = _free_port()

    upstream_task = await _serve_app_over_socket(_raw_echo_upstream(), upstream_port)
    try:
        proxy_app = create_proxy_app(
            [RoutingRule(prefix="/orders", backend_url=f"http://127.0.0.1:{upstream_port}")],
        )
        proxy_task = await _serve_app_over_socket(proxy_app, proxy_port)
        try:
            async with httpx.AsyncClient() as client:
                resp = await client.get(
                    f"http://127.0.0.1:{proxy_port}/orders/a%2Fb?x=1",
                    headers=[("cookie", "a=1"), ("cookie", "b=2")],
                )
        finally:
            await _stop_socket_server(proxy_task)
    finally:
        await _stop_socket_server(upstream_task)

    assert resp.status_code == 200
    body = resp.json()
    # The encoded slash must survive as one segment ("a%2Fb"), not be
    # decoded into "a/b" (which would look like two path segments upstream).
    assert body["raw_path"] == "/orders/a%2Fb"
    assert body["query_string"] == "x=1"
    cookie_values = [v for k, v in body["headers"] if k.lower() == "cookie"]
    assert cookie_values == ["a=1", "b=2"]  # both occurrences forwarded, not just one


@pytest.mark.real_process
async def test_proxy_actuator_reachable_over_real_sockets() -> None:
    """Sanity check that the actuator endpoints themselves — not just
    the catch-all proxy route — work over a genuine TCP round trip."""
    proxy_port = _free_port()
    proxy_app = create_proxy_app([RoutingRule(prefix="/orders", backend_url="http://127.0.0.1:1")])
    task = await _serve_app_over_socket(proxy_app, proxy_port)
    try:
        async with httpx.AsyncClient() as client:
            live = await client.get(f"http://127.0.0.1:{proxy_port}/_modulith/live")
    finally:
        await _stop_socket_server(task)

    assert live.status_code == 200
    assert live.json() == {"status": "ok"}


# ---------------------------------------------------------------------------
# Liveness vs readiness must be genuinely distinct
# ---------------------------------------------------------------------------


async def test_liveness_stays_ok_while_readiness_reports_degraded() -> None:
    """/_modulith/live must answer 200 regardless of backend health —
    it only asserts "this proxy process is up" — while /_modulith/health (the
    readiness contract) reports 503 for the exact same unreachable backend.
    A single combined endpoint could never express both contracts at once."""
    rules = [RoutingRule(prefix="/orders", backend_url="http://127.0.0.1:59999")]
    proxy_app = create_proxy_app(rules, client=httpx.AsyncClient())

    with TestClient(proxy_app) as client:
        live = client.get("/_modulith/live")
        health = client.get("/_modulith/health")

    assert live.status_code == 200
    assert live.json() == {"status": "ok"}
    assert health.status_code == 503
    assert health.json()["status"] == "degraded"


# ---------------------------------------------------------------------------
# _resolve_actuator: every actuator_mode branch
# ---------------------------------------------------------------------------


def test_resolve_actuator_disabled_ignores_token() -> None:
    enabled, token = _resolve_actuator(mode="disabled", production=True, host="0.0.0.0", token="t")
    assert (enabled, token) == (False, None)


def test_resolve_actuator_open_ignores_missing_token() -> None:
    enabled, token = _resolve_actuator(mode="open", production=True, host="0.0.0.0", token=None)
    assert (enabled, token) == (True, None)


def test_resolve_actuator_token_mode_requires_token() -> None:
    from modulith.config import ConfigurationError

    with pytest.raises(ConfigurationError, match="requires a bearer token"):
        _resolve_actuator(mode="token", production=False, host="127.0.0.1", token=None)


def test_resolve_actuator_token_mode_accepts_token_even_on_loopback() -> None:
    enabled, token = _resolve_actuator(
        mode="token", production=False, host="127.0.0.1", token="secret"
    )
    assert (enabled, token) == (True, "secret")


def test_resolve_actuator_auto_stays_open_on_loopback_dev() -> None:
    enabled, token = _resolve_actuator(mode="auto", production=False, host="127.0.0.1", token=None)
    assert (enabled, token) == (True, None)


@pytest.mark.parametrize("host", ["0.0.0.0", "10.0.0.5"])
def test_resolve_actuator_auto_unmounts_on_non_loopback_host_without_token(
    host: str, caplog: Any
) -> None:
    """``auto`` never serves an unauthenticated actuator off-machine — but it
    leaves it unmounted instead of refusing the whole application a start:
    ``modulith run`` binds 0.0.0.0 by default, so raising here made every
    documented production invocation unstartable. Nothing is exposed either
    way; ``actuator_mode='token'`` is the opt-in to a hard failure."""
    caplog.set_level("WARNING", logger="modulith.supervisor")

    enabled, token = _resolve_actuator(mode="auto", production=False, host=host, token=None)

    assert (enabled, token) == (False, None)
    assert "MODULITH_ACTUATOR_TOKEN" in caplog.text


def test_resolve_actuator_auto_unmounts_in_production_even_on_loopback(caplog: Any) -> None:
    caplog.set_level("WARNING", logger="modulith.supervisor")

    enabled, token = _resolve_actuator(mode="auto", production=True, host="127.0.0.1", token=None)

    assert (enabled, token) == (False, None)
    assert "MODULITH_ACTUATOR_TOKEN" in caplog.text


def test_resolve_actuator_auto_accepts_token_in_production() -> None:
    enabled, token = _resolve_actuator(mode="auto", production=True, host="0.0.0.0", token="secret")
    assert (enabled, token) == (True, "secret")


# ---------------------------------------------------------------------------
# Oversized worker log lines must not silence log forwarding
# ---------------------------------------------------------------------------


@pytest.mark.real_process
async def test_forward_logs_drains_oversized_line_without_dying(caplog: Any) -> None:
    """A single log line longer than StreamReader's buffer limit
    raises ValueError from readline() — _forward_logs must log a truncation
    notice and keep forwarding subsequent lines, not silently stop forwarding
    forever after the first oversized line."""
    caplog.set_level("INFO", logger="modulith.supervisor")
    spec = WorkerSpec("orders", "fakeapp", 9001)
    # A line far past the default 64 KiB StreamReader limit, followed by a
    # normal line — proves the loop resumes cleanly at the next line. The
    # sleep+flush between writes forces two separate pipe reads: StreamReader
    # clears its *entire* buffer on overrun (not just up to the oversized
    # line), so the second line must arrive in a later read to be preserved —
    # exactly how real streaming log output behaves, unlike a single burst
    # write that lands both lines in the same buffer fill.
    command = [
        sys.executable,
        "-c",
        "import sys, time; sys.stdout.write('x' * 200_000 + '\\n'); sys.stdout.flush(); "
        "time.sleep(0.2); sys.stdout.write('after-oversized-line\\n'); sys.stdout.flush()",
    ]
    sup = Supervisor([spec], command_builder=lambda s, p: command)

    proc = await sup._spawn("orders", spec, 9001)
    await proc.wait()
    await asyncio.gather(*list(sup._log_tasks), return_exceptions=True)

    assert "buffer limit" in caplog.text
    assert "after-oversized-line" in caplog.text


# ---------------------------------------------------------------------------
# Worker environment precedence
# ---------------------------------------------------------------------------


def test_build_worker_env_spec_env_overrides_inherited_but_not_identity_vars(
    monkeypatch,
) -> None:
    """Precedence must be inherited os.environ < spec.env < the three
    reserved identity vars — spec.env can override an inherited var, but can
    never override MODULITH_MODULE/MODULITH_APP_PACKAGE/MODULITH_TOPOLOGY."""
    monkeypatch.setenv("SHARED_VAR", "from-os-environ")
    spec = WorkerSpec(
        module_name="orders",
        package="myapp",
        port=9001,
        env={
            "SHARED_VAR": "from-spec-env",
            "MODULITH_MODULE": "attempted-override",
        },
    )

    env = _build_worker_env(spec)

    assert env["SHARED_VAR"] == "from-spec-env"  # spec.env beats inherited os.environ
    assert env["MODULITH_MODULE"] == "orders"  # identity vars always win
    assert env["MODULITH_APP_PACKAGE"] == "myapp"
    assert env["MODULITH_TOPOLOGY"] == "processes"


def test_build_worker_env_redis_aliases_do_not_override_explicit_specific_names() -> None:
    """Companion to the alias-forwarding behavior: an explicitly-set specific
    name (e.g. REDIS_URL) is the user's deliberate override and must not be
    clobbered by the generic MODULITH_BROKER_URL alias."""
    spec = WorkerSpec(
        module_name="orders",
        package="myapp",
        port=9001,
        env={
            "MODULITH_BROKER": "redis-streams",
            "MODULITH_BROKER_URL": "redis://generic:6379",
            "REDIS_URL": "redis://explicit-override:6379",
        },
    )

    env = _build_worker_env(spec)

    assert env["REDIS_URL"] == "redis://explicit-override:6379"


def test_build_worker_env_does_not_alias_consumer_group(monkeypatch) -> None:
    """Module workers join modulith-<module>; a configured Redis consumer group
    must not be mirrored onto MODULITH_CONSUMER_GROUP, which they never read."""
    monkeypatch.delenv("MODULITH_CONSUMER_GROUP", raising=False)
    spec = WorkerSpec(
        module_name="orders",
        package="myapp",
        port=9001,
        env={
            "MODULITH_BROKER": "redis-streams",
            "MODULITH_BROKER_URL": "redis://generic:6379",
            "MODULITH_BROKER_CONSUMER_GROUP": "workers",
        },
    )

    env = _build_worker_env(spec)

    assert "MODULITH_CONSUMER_GROUP" not in env
    assert env["REDIS_URL"] == "redis://generic:6379"  # the other aliases still apply


def test_build_worker_env_preserves_inherited_broker_url(monkeypatch) -> None:
    """Inherited MODULITH_BROKER_URL beats a pyproject URL forwarded in spec.env
    — matches adapter env > broker_options precedence."""
    monkeypatch.setenv("MODULITH_BROKER_URL", "postgresql+asyncpg://db/prod")
    spec = WorkerSpec(
        module_name="orders",
        package="myapp",
        port=9001,
        env={
            "MODULITH_BROKER": "database",
            "MODULITH_BROKER_URL": "sqlite+aiosqlite:///dev.db",
        },
    )

    env = _build_worker_env(spec)

    assert env["MODULITH_BROKER_URL"] == "postgresql+asyncpg://db/prod"


@pytest.mark.parametrize(
    "key",
    [
        "MODULITH_BROKER_STATE_DIR",
        "MODULITH_BROKER_SQLITE_PATH",
        "MODULITH_BROKER_HINT_PATH",
    ],
)
def test_build_worker_env_preserves_nonempty_inherited_state_paths(
    monkeypatch: pytest.MonkeyPatch, key: str
) -> None:
    monkeypatch.setenv(key, "/deployment/state")
    spec = WorkerSpec(
        module_name="orders",
        package="myapp",
        port=9001,
        env={key: "/parent/resolved/state"},
    )

    assert _build_worker_env(spec)[key] == "/deployment/state"


def test_build_worker_env_does_not_inherit_forwarded_allow_ips(monkeypatch) -> None:
    """A supervisor's FORWARDED_ALLOW_IPS is for the proxy only and must not
    reach workers. Workers should trust forwarded headers only from the local
    proxy at 127.0.0.1, which is uvicorn's default when the variable is unset."""
    monkeypatch.setenv("FORWARDED_ALLOW_IPS", "192.168.1.0/24")
    spec = WorkerSpec(
        module_name="orders",
        package="myapp",
        port=9001,
    )

    env = _build_worker_env(spec)

    assert "FORWARDED_ALLOW_IPS" not in env


@pytest.mark.real_process
@pytest.mark.parametrize(
    ("allowed", "worker_sees"),
    [(None, ("127.0.0.1", "http")), ("127.0.0.1", ("6.6.6.6", "https"))],
)
async def test_proxy_server_trusts_forwarded_headers_only_from_forwarded_allow_ips(
    monkeypatch, allowed: str | None, worker_sees: tuple[str, str]
) -> None:
    """uvicorn trusts X-Forwarded-For/-Proto from 127.0.0.1 unless told otherwise,
    so any client on the proxy's host (an SSH tunnel, ``kubectl port-forward``,
    an nginx that does not overwrite them) chose the address and scheme every
    worker saw. The proxy is the edge: it trusts them only from the
    ``FORWARDED_ALLOW_IPS`` an operator sets for an ingress."""
    from modulith.supervisor import _serve_uvicorn

    if allowed is None:
        monkeypatch.delenv("FORWARDED_ALLOW_IPS", raising=False)
    else:
        monkeypatch.setenv("FORWARDED_ALLOW_IPS", allowed)
    worker = FastAPI()

    @worker.get("/orders/whoami")
    async def whoami(request: Request) -> list[str]:
        return [request.headers["x-forwarded-for"], request.headers["x-forwarded-proto"]]

    @worker.get("/orders/items/")
    async def items() -> None: ...

    worker_port, proxy_port = _free_port(), _free_port()
    worker_server, worker_task = await _serve(worker, worker_port, "h11")
    proxy_app = create_proxy_app([RoutingRule("/orders", f"http://127.0.0.1:{worker_port}")])
    proxy_task = asyncio.create_task(_serve_uvicorn(proxy_app, "127.0.0.1", proxy_port))
    try:
        async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{proxy_port}") as client:
            deadline = time.monotonic() + 15.0
            while True:
                try:
                    await client.get("/_modulith/live")
                    break
                except httpx.TransportError:
                    assert not proxy_task.done(), f"proxy died: {proxy_task.exception()!r}"
                    assert time.monotonic() < deadline, "the proxy never became reachable"
                    await asyncio.sleep(0.05)
            forwarded = {"x-forwarded-for": "6.6.6.6", "x-forwarded-proto": "https"}
            resp = await client.get("/orders/whoami", headers=forwarded)
            redirect = await client.get("/orders/items", headers=forwarded)
    finally:
        proxy_task.cancel()
        worker_server.should_exit = True
        await asyncio.gather(proxy_task, worker_task, return_exceptions=True)

    assert tuple(resp.json()) == worker_sees
    # Starlette builds its trailing-slash redirect on the scheme it was told, so
    # behind a TLS ingress the worker names itself https://127.0.0.1:<port>.
    assert redirect.headers["location"] == "/orders/items/"


# ---------------------------------------------------------------------------
# Deployment identity: a proxy never vouches for another deployment's worker
# ---------------------------------------------------------------------------


def _health_upstream(body: Any) -> FastAPI:
    up = FastAPI()

    @up.get("/health")
    async def health() -> Any:
        return body

    return up


@pytest.mark.parametrize(
    "foreign_body",
    [
        {"status": "ok", "module": "orders", "deployment": "deployment-a"},
        {"status": "ok", "module": "orders", "deployment": "deployment-b"},
        {"status": "ok", "module": "orders"},
        "not a worker",
    ],
)
async def test_health_rejects_a_backend_answering_for_another_deployment(foreign_body) -> None:
    ours = FastAPI()

    @ours.get("/health")
    async def ours_health(request: Request) -> Any:
        return _health_answer(request, "deployment-b", "inventory")

    client = httpx.AsyncClient(
        mounts={
            "http://theirs": httpx.ASGITransport(app=_health_upstream(foreign_body)),
            "http://ours": httpx.ASGITransport(app=ours),
        }
    )
    rules = [
        RoutingRule(prefix="/orders", backend_url="http://theirs", backend_urls=("http://theirs",)),
        RoutingRule(prefix="/inventory", backend_url="http://ours", backend_urls=("http://ours",)),
    ]
    proxy_app = create_proxy_app(rules, client=client, deployment_token="deployment-b")

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=proxy_app), base_url="http://proxy"
    ) as proxy_client:
        resp = await proxy_client.get("/_modulith/health")

    assert resp.status_code == 503
    assert resp.json()["backends"] == {"/orders": "foreign deployment", "/inventory": "ok"}


@pytest.mark.real_process
async def test_run_supervised_hands_one_deployment_token_to_its_workers_and_proxy(
    make_fake_app, tmp_path
) -> None:
    """The token run_supervised generates has to reach both ends: a worker
    that never received it is reported foreign, and a proxy that never
    received it vouches for any listener."""
    make_fake_app({"orders": ""})
    port = _free_port()
    specs = [
        WorkerSpec(
            "orders",
            "fakeapp",
            port,
            env={
                "MODULITH_BROKER": "test-noop-broker",
                "PYTHONPATH": f"{tmp_path}{os.pathsep}{Path(__file__).resolve().parents[1]}",
            },
        )
    ]
    seen: dict[str, Any] = {}

    async def probe(app: Any, host: str, proxy_port: int) -> None:
        async with (
            httpx.AsyncClient(timeout=5.0) as direct,
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://proxy"
            ) as proxy_client,
        ):
            deadline = time.monotonic() + 60.0
            while True:
                try:
                    seen["worker"] = (await direct.get(f"http://127.0.0.1:{port}/health")).json()
                    break
                except httpx.TransportError:
                    assert time.monotonic() < deadline, "worker never came up"
                    await asyncio.sleep(0.1)
            seen["proxy"] = (await proxy_client.get("/_modulith/health")).json()

    await run_supervised(specs, "127.0.0.1", _free_port(), serve=probe)

    token = (specs[0].env or {})["MODULITH_DEPLOYMENT_TOKEN"]
    assert len(token) >= 32
    assert token not in json.dumps(seen["worker"])
    assert seen["proxy"] == {"status": "ok", "backends": {"/orders": "ok"}}


async def test_run_supervised_generates_a_distinct_token_per_deployment() -> None:
    tokens = []
    for _ in range(2):
        specs = [WorkerSpec("orders", "app", 9001)]
        await run_supervised(specs, "127.0.0.1", 8000, supervisor=_NoopSupervisor([]), serve=_noop)
        assert specs[0].env is not None
        tokens.append(specs[0].env["MODULITH_DEPLOYMENT_TOKEN"])
    assert tokens[0] != tokens[1]


async def _noop(app: Any, host: str, port: int) -> None:
    return None


def _identified_upstream(name: str, token: str, hits: list[str]) -> FastAPI:
    up = FastAPI()

    @up.get("/orders/ping")
    async def ping() -> dict[str, str]:
        hits.append("/orders/ping")
        return {"served_by": name}

    @up.get("/health")
    async def health(request: Request) -> dict[str, str]:
        hits.append("/health")
        return _health_answer(request, token)

    return up


async def test_proxy_never_forwards_a_request_to_another_deployments_worker() -> None:
    """Whether or not readiness has probed it yet, a backend answering for
    another deployment never receives a request — the request carries the
    client's cookies and auth headers."""
    theirs_hits: list[str] = []
    client = httpx.AsyncClient(
        mounts={
            "http://theirs": httpx.ASGITransport(
                app=_identified_upstream("theirs", "deployment-a", theirs_hits)
            )
        }
    )
    rule = RoutingRule(prefix="/orders", backend_url="http://theirs")
    proxy_app = create_proxy_app([rule], client=client, deployment_token="deployment-b")

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=proxy_app), base_url="http://proxy"
    ) as proxy_client:
        before_probe = await proxy_client.get("/orders/ping", headers={"cookie": "s=1"})
        await proxy_client.get("/_modulith/health")
        after_probe = await proxy_client.get("/orders/ping", headers={"cookie": "s=1"})

    assert (before_probe.status_code, after_probe.status_code) == (503, 503)
    assert "/orders/ping" not in theirs_hits


async def test_proxy_routes_only_to_its_own_replica_when_one_port_is_foreign() -> None:
    """Round-robin lands on the foreign replica first; the request must be
    served by this deployment's replica instead, before readiness has run."""
    ours_hits: list[str] = []
    theirs_hits: list[str] = []
    client = httpx.AsyncClient(
        mounts={
            "http://theirs": httpx.ASGITransport(
                app=_identified_upstream("theirs", "deployment-a", theirs_hits)
            ),
            "http://ours": httpx.ASGITransport(
                app=_identified_upstream("ours", "deployment-b", ours_hits)
            ),
        }
    )
    rule = RoutingRule(
        prefix="/orders",
        backend_url="http://theirs",
        backend_urls=("http://theirs", "http://ours"),
    )
    proxy_app = create_proxy_app([rule], client=client, deployment_token="deployment-b")

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=proxy_app), base_url="http://proxy"
    ) as proxy_client:
        served = [(await proxy_client.get("/orders/ping")).json()["served_by"] for _ in range(3)]
        identity_probes = ours_hits.count("/health")
        health = await proxy_client.get("/_modulith/health")

    assert served == ["ours", "ours", "ours"]
    assert "/orders/ping" not in theirs_hits
    assert health.json()["backends"] == {"/orders": "ok"}
    # Identity is checked once per backend, not once per request.
    assert identity_probes == 1


# ---------------------------------------------------------------------------
# Replica failover: a bad replica never fails a request another one can serve
# ---------------------------------------------------------------------------

_REPLICA_A = "http://orders-a"
_REPLICA_B = "http://orders-b"
_Hit = tuple[str, str, str]


def _replica_fleet(
    behaviours: dict[str, str], on_request: Exception | None = None
) -> tuple[httpx.AsyncClient, list[_Hit]]:
    """One injected client in front of fake replicas, keyed by URL in ``behaviours``.

    ``dead`` refuses connections, ``foreign`` answers /health without the
    proof, ``stalled`` never answers /health, ``garbage`` breaks the HTTP
    framing of /health, ``gzip`` answers /health with a valid proof inside a
    gzip-encoded body, ``nested`` answers /health with JSON nested far past the
    interpreter's recursion limit, ``resets`` verifies and then fails the
    request itself with ``on_request``; anything else is a healthy worker.
    ``behaviours`` is read per call, so a test can change a replica
    mid-request.
    """
    hits: list[_Hit] = []

    async def handler(request: httpx.Request) -> httpx.Response:
        host, path = request.url.host, request.url.path
        kind = behaviours[f"http://{host}"]
        hits.append((host, request.method, path))
        if kind == "dead":
            raise httpx.ConnectError("refused", request=request)
        if path == "/health":
            if kind == "foreign":
                return httpx.Response(200, json={"status": "ok", "module": "orders"})
            if kind == "stalled":
                await asyncio.sleep(30)
            if kind == "garbage":
                raise httpx.RemoteProtocolError("illegal status line", request=request)
            if kind == "nested":
                return httpx.Response(200, content=b"[" * 30_000)
            proof = identity_proof("tok", request.headers[NONCE_HEADER], "orders", 80)
            if kind == "gzip":
                body = gzip.compress(json.dumps({"status": "ok", "proof": proof}).encode())
                return httpx.Response(200, headers={"Content-Encoding": "gzip"}, content=body)
            return httpx.Response(200, json={"status": "ok", "proof": proof})
        if kind == "resets":
            assert on_request is not None
            raise on_request
        return httpx.Response(
            200, stream=httpx.ByteStream(json.dumps({"served_by": host}).encode())
        )

    return httpx.AsyncClient(transport=httpx.MockTransport(handler)), hits


def _failover_proxy(
    client: httpx.AsyncClient,
    rule: RoutingRule,
    *,
    starting: Callable[[], frozenset[str]] | None = None,
) -> httpx.AsyncClient:
    app = create_proxy_app(
        [rule],
        client=client,
        deployment_token="tok",
        identity_probe_timeout=0.2,
        connect_retry_attempts=2,
        connect_retry_backoff=0.0 if starting is None else 0.01,
        starting_instances=starting,
    )
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://proxy")


def _two_replicas() -> RoutingRule:
    return RoutingRule("/orders", _REPLICA_A, (_REPLICA_A, _REPLICA_B))


@pytest.mark.parametrize(
    ("bad", "marked_down", "marked_foreign"),
    [
        ("dead", True, False),
        ("foreign", False, True),
        ("gzip", False, True),
        ("nested", False, True),
        ("garbage", True, False),
        ("stalled", False, False),
    ],
)
async def test_a_request_is_served_by_the_healthy_replica_when_the_first_is_bad(
    bad: str, marked_down: bool, marked_foreign: bool
) -> None:
    client, hits = _replica_fleet({_REPLICA_A: bad, _REPLICA_B: "healthy"})
    rule = _two_replicas()
    async with _failover_proxy(client, rule) as proxy_client:
        first = await proxy_client.get("/orders/ping")
        hits_on_a_after_first = [h for h in hits if h[0] == "orders-a"]
        second = await proxy_client.get("/orders/ping")

    assert (first.status_code, first.json().get("served_by")) == (200, "orders-b")
    assert (second.status_code, second.json().get("served_by")) == (200, "orders-b")
    assert (_REPLICA_A in rule._down, _REPLICA_A in rule._foreign) == (marked_down, marked_foreign)
    assert not rule.is_verified(_REPLICA_A)
    assert ("orders-a", "GET", "/orders/ping") not in hits
    if bad != "stalled":
        # A marked replica is skipped by later requests, as before failover existed.
        assert [h for h in hits if h[0] == "orders-a"] == hits_on_a_after_first


@pytest.mark.parametrize(
    ("bad", "status", "detail"),
    [
        ("dead", 502, "backend unreachable"),
        ("garbage", 502, "backend unreachable"),
        ("foreign", 503, "no worker of this deployment serves /orders"),
        ("gzip", 503, "no worker of this deployment serves /orders"),
        ("nested", 503, "no worker of this deployment serves /orders"),
        ("stalled", 504, "worker identity check timed out"),
    ],
)
async def test_a_request_keeps_its_status_when_every_replica_is_bad(
    bad: str, status: int, detail: str
) -> None:
    client, hits = _replica_fleet({_REPLICA_A: bad, _REPLICA_B: bad})
    async with _failover_proxy(client, _two_replicas()) as proxy_client:
        resp = await proxy_client.get("/orders/ping")

    assert (resp.status_code, resp.json()) == (status, {"detail": detail})
    assert {h[0] for h in hits} == {"orders-a", "orders-b"}


async def test_a_replica_turning_foreign_between_the_two_checks_does_not_fail_the_request() -> None:
    behaviours = {_REPLICA_A: "healthy", _REPLICA_B: "healthy"}

    class _TurnsForeignAfterItsFirstCheck(RoutingRule):
        """A respawn forgets the verified replica; another process takes its port."""

        def mark_verified(self, url: str) -> None:
            super().mark_verified(url)
            if url == _REPLICA_A:
                behaviours[url] = "foreign"
                self.forget_identity(url)

    client, hits = _replica_fleet(behaviours)
    rule = _TurnsForeignAfterItsFirstCheck("/orders", _REPLICA_A, (_REPLICA_A, _REPLICA_B))
    async with _failover_proxy(client, rule) as proxy_client:
        resp = await proxy_client.get("/orders/ping")

    assert (resp.status_code, resp.json().get("served_by")) == (200, "orders-b")
    assert ("orders-a", "GET", "/orders/ping") not in hits


async def test_a_probe_answering_after_forget_identity_does_not_verify_the_replica() -> None:
    """A respawn forgets the replica while its identity probe is in flight; the
    answer then comes from the process that was replaced, so it proves nothing
    about whatever holds the port now."""
    probing, answer = asyncio.Event(), asyncio.Event()
    served: list[str] = []

    async def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/health":
            probing.set()
            await answer.wait()
            proof = identity_proof("tok", request.headers[NONCE_HEADER], "orders", 80)
            return httpx.Response(200, json={"proof": proof})
        served.append(request.url.path)
        return httpx.Response(200, stream=httpx.ByteStream(b"{}"))

    rule = RoutingRule("/orders", _REPLICA_A)
    app = create_proxy_app(
        [rule],
        client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        deployment_token="tok",
        identity_probe_timeout=5.0,
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://proxy"
    ) as proxy_client:
        in_flight = asyncio.create_task(proxy_client.get("/orders/ping"))
        await asyncio.wait_for(probing.wait(), 5.0)
        rule.forget_identity(_REPLICA_A)
        answer.set()
        stale = await in_flight
        verified_by_stale_probe = rule.is_verified(_REPLICA_A)
        served_for_stale = list(served)
        fresh = await proxy_client.get("/orders/ping")

    assert not verified_by_stale_probe
    assert (stale.status_code, served_for_stale) == (503, [])
    assert (fresh.status_code, rule.is_verified(_REPLICA_A)) == (200, True)


async def test_the_health_probe_asks_for_an_uncompressed_answer() -> None:
    """The 64 KiB cap counts bytes read, so the probe must never be handed a
    body that expands past it."""
    sent: list[str | None] = []

    async def handler(request: httpx.Request) -> httpx.Response:
        sent.append(request.headers.get("accept-encoding"))
        return httpx.Response(200, json={"status": "ok"})

    rule = RoutingRule("/orders", _REPLICA_A)
    app = create_proxy_app(
        [rule],
        client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        deployment_token="tok",
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://proxy"
    ) as proxy_client:
        await proxy_client.get("/_modulith/health")

    assert sent == ["identity"]


@pytest.mark.parametrize("failure", [httpx.ConnectError("refused"), httpx.ConnectTimeout("slow")])
async def test_a_post_that_never_connected_moves_to_the_next_replica_intact(
    failure: httpx.TransportError,
) -> None:
    sent: list[tuple[str, str]] = []

    async def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/health":
            proof = identity_proof("tok", request.headers[NONCE_HEADER], "orders", 80)
            return httpx.Response(200, json={"proof": proof})
        sent.append((request.url.host, request.content.decode()))
        if request.url.host == "orders-a":
            raise failure
        return httpx.Response(
            200, stream=httpx.ByteStream(json.dumps({"served_by": request.url.host}).encode())
        )

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    async with _failover_proxy(client, _two_replicas()) as proxy_client:
        resp = await proxy_client.post("/orders/pay", content=b"amount=5")

    assert (resp.status_code, resp.json().get("served_by")) == (200, "orders-b")
    assert sent[-1] == ("orders-b", "amount=5")


@pytest.mark.parametrize(
    "failure",
    [
        httpx.ReadTimeout("no answer"),
        httpx.ReadError("reset"),
        httpx.RemoteProtocolError("closed mid-response"),
        httpx.WriteError("broken pipe"),
    ],
)
async def test_a_post_that_may_have_reached_a_replica_is_never_sent_to_another(
    failure: httpx.TransportError,
) -> None:
    client, hits = _replica_fleet({_REPLICA_A: "resets", _REPLICA_B: "healthy"}, failure)
    rule = _two_replicas()
    async with _failover_proxy(client, rule) as proxy_client:
        resp = await proxy_client.post("/orders/pay", content=b"amount=5")

    assert (resp.status_code, resp.json()) == (502, {"detail": "backend unreachable"})
    assert [h for h in hits if h[1] == "POST"] == [("orders-a", "POST", "/orders/pay")]
    assert _REPLICA_A in rule._down


# ---------------------------------------------------------------------------
# A worker on its way up: its requests wait, for a bounded time
# ---------------------------------------------------------------------------


async def test_a_request_waits_for_a_worker_that_is_starting(caplog: Any) -> None:
    behaviours = {_REPLICA_A: "dead", _REPLICA_B: "dead"}
    client, hits = _replica_fleet(behaviours)
    async with _failover_proxy(
        client, _two_replicas(), starting=lambda: frozenset({"orders-1"})
    ) as proxy_client:
        waiting = asyncio.create_task(proxy_client.post("/orders/pay", content=b"amount=5"))
        await asyncio.sleep(0.3)
        assert not waiting.done()
        behaviours[_REPLICA_B] = "healthy"
        resp = await asyncio.wait_for(waiting, 10.0)

    assert (resp.status_code, resp.json()) == (200, {"served_by": "orders-b"})
    assert [h for h in hits if h[1] == "POST"] == [("orders-b", "POST", "/orders/pay")]
    assert caplog.records == []


async def test_a_worker_that_takes_too_long_to_start_answers_503_with_retry_after(
    caplog: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("modulith.proxy._STARTING_WAIT_SECONDS", 0.3)
    client, _ = _replica_fleet({_REPLICA_A: "dead", _REPLICA_B: "dead"})
    async with _failover_proxy(
        client, _two_replicas(), starting=lambda: frozenset({"orders-0"})
    ) as proxy_client:
        started = time.monotonic()
        resp = await proxy_client.get("/orders/ping")
        waited = time.monotonic() - started

    assert (resp.status_code, resp.headers["retry-after"]) == (503, "2")
    assert resp.json() == {"detail": "module 'orders' is still starting; try again in a moment"}
    assert waited >= 0.3
    assert caplog.records == []


async def test_a_request_stops_waiting_once_the_worker_is_not_expected_any_more() -> None:
    """A crash loop, or one that just gave up: the 502 comes at once, for every request."""
    starting = {"orders-0"}
    client, _ = _replica_fleet({_REPLICA_A: "dead", _REPLICA_B: "dead"})
    async with _failover_proxy(
        client, _two_replicas(), starting=lambda: frozenset(starting)
    ) as proxy_client:
        waiting = asyncio.create_task(proxy_client.get("/orders/ping"))
        await asyncio.sleep(0.2)
        assert not waiting.done()
        starting.clear()
        resp = await asyncio.wait_for(waiting, 5.0)

    assert (resp.status_code, resp.json()) == (502, {"detail": "backend unreachable"})


# ---------------------------------------------------------------------------
# What a request the proxy cannot finish looks like, in the log and to the client
# ---------------------------------------------------------------------------


class _RawWorker(_NoopSupervisor):
    """One worker on a plain socket, which can stop in the middle of a response."""

    def __init__(self, spec: WorkerSpec) -> None:
        super().__init__([])
        self.spec = spec
        self.asked: list[str] = []
        self.connections: list[asyncio.StreamWriter] = []  # a forgotten one would close itself

    async def start(self) -> None:
        self.server = await asyncio.start_server(self.answer, "127.0.0.1", self.spec.port)

    async def stop(self) -> None:
        self.server.close()
        for writer in self.connections:
            writer.close()

    async def answer(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        head = (await reader.readuntil(b"\r\n\r\n")).decode()
        path = head.split(" ")[1]
        if path == "/health":
            [nonce] = re.findall(rf"(?i){NONCE_HEADER}: (\S+)", head)
            token = (self.spec.env or {})["MODULITH_DEPLOYMENT_TOKEN"]
            proof = identity_proof(token, nonce, "orders", self.spec.port)
            body = json.dumps({"module": "orders", "proof": proof})
            writer.write(
                f"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {len(body)}"
                f"\r\n\r\n{body}".encode()
            )
            await writer.drain()
            writer.close()
            return
        self.connections.append(writer)
        self.asked.append(path)
        if "chunked" in path:
            writer.write(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n4\r\npart\r\n")
        elif "sized" in path:
            writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\npart")
        await writer.drain()
        if "dies" in path:
            await asyncio.sleep(0.2)
            writer.transport.abort()


async def _exchange(port: int, path: str, *headers: str, answered: asyncio.Event) -> bytes:
    """Everything the client of one request receives, until the connection closes."""
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    writer.write("\r\n".join([f"GET {path} HTTP/1.1", "Host: x", *headers, "", ""]).encode())
    received = b""
    while data := await reader.read(65536):
        received += data
        if b"part" in received:
            answered.set()
    writer.close()
    return received


@pytest.mark.real_process
@pytest.mark.parametrize(
    ("path", "logged"),
    [
        ("/orders/chunked/dies", "backend stream interrupted: GET /orders/chunked/dies (orders): "),
        ("/orders/sized/dies", "backend stream interrupted: GET /orders/sized/dies (orders): "),
        ("/orders/chunked", "cut off by the proxy's shutdown: GET /orders/chunked (orders)"),
        (
            "/orders/silent",
            "cut off by the proxy's shutdown: GET /orders/silent (orders did not answer)",
        ),
    ],
)
async def test_a_request_cut_short_is_one_line_and_never_looks_complete(
    path: str,
    logged: str,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr("modulith.supervisor._RESTART_TIMEOUT", 0.5)
    port, answered, restart = _free_port(), asyncio.Event(), Restart()
    worker = _RawWorker(WorkerSpec("orders", "app", _free_port()))
    serving = asyncio.create_task(
        run_supervised([worker.spec], "127.0.0.1", port, supervisor=worker, restart=restart)
    )
    async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}") as c:
        await _reachable(c)
    asking = asyncio.create_task(_exchange(port, f"{path}?token=hunter2", answered=answered))
    if "silent" in path:
        await _wait_for(lambda: bool(worker.asked), 15.0)
    else:
        await asyncio.wait_for(answered.wait(), 15.0)
    if "dies" in path:
        received = await asyncio.wait_for(asking, 15.0)
    restart.set()
    received = await asyncio.wait_for(asking, 15.0)
    await serving

    if "silent" in path:
        assert received.startswith(b"HTTP/1.1 500 ")
    else:
        assert received.startswith(b"HTTP/1.1 200 ")
        assert received.endswith(b"4\r\npart\r\n" if "chunked" in path else b"\r\n\r\npart")
    [line] = [r.getMessage() for r in caplog.records if r.name == "modulith.proxy"]
    assert line.startswith(logged)
    assert "hunter2" not in line
    assert capsys.readouterr().err == ""


@pytest.mark.real_process
@pytest.mark.parametrize("library", [True, False], ids=["with a library", "without one"])
async def test_a_websocket_handshake_is_refused_with_or_without_a_websocket_library(
    library: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    from uvicorn.protocols.websockets import auto

    if not library:  # what uvicorn finds then
        monkeypatch.setattr(auto, "AutoWebSocketsProtocol", None)
    elif auto.AutoWebSocketsProtocol is None:
        pytest.skip("no WebSocket library is installed")
    port, restart = _free_port(), Restart()
    worker = _RawWorker(WorkerSpec("orders", "app", _free_port()))
    serving = asyncio.create_task(
        run_supervised([worker.spec], "127.0.0.1", port, supervisor=worker, restart=restart)
    )
    async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}") as c:
        await _reachable(c)
    handshake = (
        "Connection: keep-alive, Upgrade",
        "Upgrade: websocket",
        "Sec-WebSocket-Version: 13",
        "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==",
    )
    asking = asyncio.create_task(
        _exchange(port, "/orders/ws", *handshake, answered=asyncio.Event())
    )
    await asyncio.wait({asking}, timeout=2.0)
    restart.set()
    received = await asyncio.wait_for(asking, 15.0)
    await serving

    assert received.startswith(b"HTTP/1.1 403 ")
    assert worker.asked == []


# ---------------------------------------------------------------------------
# One access line per request, naming the module that answered
# ---------------------------------------------------------------------------


@pytest.mark.real_process
async def test_the_access_line_names_the_worker_that_answered(
    capsys: pytest.CaptureFixture[str], caplog: Any
) -> None:
    caplog.set_level("INFO")
    port, workers = _free_port(), _free_port_block(3)
    orders = WorkerSpec("orders", "app", workers, worker_count=2)
    stock = WorkerSpec("stock", "app", workers + 2)
    backends: list[tuple[Any, asyncio.Task[None]]] = []

    class _OrdersOnly(_NoopSupervisor):
        async def start(self) -> None:
            token = (orders.env or {})["MODULITH_DEPLOYMENT_TOKEN"]
            for i in range(2):
                app = _held_backend(asyncio.Event(), [0], token)
                backends.append(await _serve(app, workers + i, "h11"))

    restart = Restart()
    serving = asyncio.create_task(
        run_supervised(
            [orders, stock], "127.0.0.1", port, supervisor=_OrdersOnly([]), restart=restart
        )
    )
    try:
        async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}", timeout=30) as c:
            await _reachable(c)
            capsys.readouterr()
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            writer.write(
                b"POST /orders/fast HTTP/1.1\r\nHost: x\r\nContent-Length: 11534336\r\n\r\n"
            )
            assert b" 413 " in await reader.readline()
            writer.close()
            for path in ("/orders/fast?token=hunter2", "/orders/fast", "/stock/x", "/nothing"):
                await c.get(path)
    finally:
        restart.set()
        await serving
        for server, task in backends:
            server.should_exit = True
            await task

    lines = capsys.readouterr().out.splitlines()
    client = lines[-1].partition(" - ")[0]  # the backends of this process write theirs here too
    requests = [line.partition(" - ")[2] for line in lines if line.startswith(client)]
    assert sorted(requests[:2]) == [
        f'"GET /orders/fast HTTP/1.1" 200 OK (orders-{i})' for i in range(2)
    ]
    assert requests[2:] == [
        '"GET /stock/x HTTP/1.1" 502 Bad Gateway (stock did not answer)',
        '"GET /nothing HTTP/1.1" 404 Not Found',
    ]
    refused = f'"POST /orders/fast HTTP/1.1" 413 {HTTPStatus(413).phrase}'  # by the proxy itself
    assert [line.partition(" - ")[2] for line in lines if "POST" in line] == [refused]


async def _reachable(client: httpx.AsyncClient) -> None:
    deadline = time.monotonic() + 15.0
    while True:
        try:
            await client.get("/_modulith/live")
            return
        except httpx.TransportError:
            assert time.monotonic() < deadline, "the proxy never became reachable"
            await asyncio.sleep(0.05)
