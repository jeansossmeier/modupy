"""Reverse proxy for the process-per-module topology.

A FastAPI ASGI app that routes incoming requests to per-module worker
processes by URL prefix. The supervisor runs this on the public port;
workers run on internal ports.

Routing model:
    /orders/*       → http://127.0.0.1:9001
    /inventory/*    → http://127.0.0.1:9002
    /reports/*      → http://127.0.0.1:9003
    /_modulith/*    → handled by the proxy itself (actuator)

``/_modulith/*`` is the only prefix the proxy keeps for itself; it publishes no
OpenAPI schema and no docs UI, so ``/openapi.json``, ``/docs`` and ``/redoc``
are proxied or 404 like any other path (see ``create_proxy_app``).

Uses ``httpx.AsyncClient`` for streaming proxying. Hop-by-hop headers are
stripped per RFC 7230. WebSocket requests are not proxied: the proxy speaks HTTP only,
and a handshake is answered 403.
"""

from __future__ import annotations

import asyncio
import hmac
import http.cookiejar
import logging
import re
import secrets
import time
from collections.abc import AsyncIterator, Callable, Coroutine, Iterator
from contextlib import asynccontextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from itertools import cycle
from typing import Any, TypeVar
from urllib.parse import quote, unquote, urlsplit

# These are imported at module level (not lazily) so FastAPI's get_type_hints
# can resolve the route handlers' string annotations against this module's
# globals. proxy.py is itself only imported lazily (process-per-module mode),
# so the fastapi/httpx dependency stays opt-in.
import httpx
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse, StreamingResponse
from starlette.convertors import PathConvertor, register_url_convertor
from starlette.datastructures import Headers
from starlette.requests import ClientDisconnect
from starlette.types import ASGIApp, Receive, Scope, Send

from ._worker import NONCE_HEADER, identity_proof

logger = logging.getLogger("modulith.proxy")
DEFAULT_MAX_REQUEST_BODY_BYTES = 10 * 1024 * 1024
DEFAULT_MAX_CONNECTIONS = 1000
_DOWN_RETRY_SECONDS = 5.0
# Longest a request waits for a worker that is starting.
_STARTING_WAIT_SECONDS = 10.0
# What the access line of the current request says about the worker behind it.
answered_by: ContextVar[str] = ContextVar("answered_by", default="")
DEFAULT_IDENTITY_PROBE_TIMEOUT = 30.0
_BODY_CHUNK_TIMEOUT_S = 30.0
# How long a readiness poll waits on each worker's /health.
_READINESS_PROBE_TIMEOUT = 2.0
_MAX_HEALTH_BODY_BYTES = 64 * 1024
_PROBE_MAX_CONNECTIONS = 100
# Under the 5 s keep-alive uvicorn gives a server by default, and well under the
# 30 s the supervisor gives its workers, so the proxy does not reuse an idle
# connection just as its worker closes it.
_KEEPALIVE_EXPIRY = 4.0
# httpcore polls every idle connection of a pool twice per request, so idle ones
# left from a burst slow each later request down.
_MAX_IDLE_CONNECTIONS = 20
_T = TypeVar("_T")


def _probe_pool_size(rules: list[RoutingRule]) -> int:
    """One readiness poll probes every replica at once, so the pool must hold
    them all: a stalled replica would otherwise queue the rest behind it past
    the poll's own deadline."""
    return max(_PROBE_MAX_CONNECTIONS, sum(len(rule.backend_urls) for rule in rules))


class _AnyCharPathConvertor(PathConvertor):
    """Starlette's ``path`` convertor (``.*``) does not match a newline, so a path
    holding ``%0A`` would 404 in Starlette instead of reaching the worker."""

    regex = "(?s:.*)"


register_url_convertor("any_path", _AnyCharPathConvertor())


def _cookieless_jar() -> http.cookiejar.CookieJar:
    """A cookie jar that refuses every cookie, so none is stored or replayed.

    Returned as a bare ``CookieJar``: httpx adopts one as-is, but copies an
    ``httpx.Cookies`` into a new jar with the default, storing policy.
    """
    return http.cookiejar.CookieJar(policy=http.cookiejar.DefaultCookiePolicy(allowed_domains=[]))


def _empty_backend_cycle() -> Iterator[str]:
    return iter(())


@dataclass(frozen=True)
class RoutingRule:
    """One URL-prefix → backend-port mapping, one entry per module replica.

    ``backend_url`` is always the first replica: single-replica construction
    (``RoutingRule(prefix, backend_url)``) and the
    ``/_modulith/topology`` listing use it. ``backend_urls`` holds
    every replica (defaults to just ``backend_url`` when omitted);
    ``next_backend()`` round-robins across whichever of them aren't
    currently marked down — no weights, no stickiness.
    """

    prefix: str  # e.g. "/orders"
    backend_url: str  # e.g. "http://127.0.0.1:9001" (first replica)
    backend_urls: tuple[str, ...] = ()
    # The worker the backends run, when several modules share it ("billing,orders").
    worker: str = ""
    # The module is named in ``own_process``: readiness reports it down as
    # ``degraded`` without failing, so it never takes the rest out of rotation.
    own_process: bool = False
    _cycle: Iterator[str] = field(default_factory=_empty_backend_cycle, repr=False, compare=False)
    _down: dict[str, float] = field(default_factory=dict, repr=False, compare=False)
    _foreign: dict[str, float] = field(default_factory=dict, repr=False, compare=False)
    _verified: set[str] = field(default_factory=set, repr=False, compare=False)
    _outage_logged: set[str] = field(default_factory=set, repr=False, compare=False)
    _identity_epoch: dict[str, int] = field(default_factory=dict, repr=False, compare=False)

    def __post_init__(self) -> None:
        urls = self.backend_urls or (self.backend_url,)
        object.__setattr__(self, "backend_urls", urls)
        object.__setattr__(self, "_cycle", cycle(urls))

    @property
    def worker_name(self) -> str:
        """The name the backends' workers prove their identity under."""
        return self.worker or self.prefix.strip("/")

    def next_backend(self) -> str | None:
        """Round-robin over every replica not currently marked down or foreign.

        Falls back to the replicas not marked foreign once every one is
        marked down — proxying a doomed request (which still answers 502)
        beats a proxy that permanently refuses a module the moment its whole
        fleet blips. A foreign replica (its port answered for another
        deployment) is never returned while its mark is fresh; ``None`` means
        every replica is foreign. An expired foreign mark only makes the
        replica eligible for the identity check that precedes any request.
        """
        now = time.monotonic()
        for _ in range(len(self.backend_urls)):
            candidate = next(self._cycle)
            if self._is_foreign(candidate, now):
                continue
            if candidate in self._down:
                marked_at = self._down[candidate]
                if now - marked_at < _DOWN_RETRY_SECONDS:
                    continue
                del self._down[candidate]
            return candidate
        for _ in range(len(self.backend_urls)):
            candidate = next(self._cycle)
            if not self._is_foreign(candidate, now):
                return candidate
        return None

    def _is_foreign(self, url: str, now: float) -> bool:
        marked_at = self._foreign.get(url)
        return marked_at is not None and now - marked_at < _DOWN_RETRY_SECONDS

    def mark_down(self, url: str) -> None:
        self._down[url] = time.monotonic()
        # Whatever answers on this port next may be a different process.
        self._verified.discard(url)

    def mark_up(self, url: str) -> None:
        self._down.pop(url, None)
        self._outage_logged.discard(url)

    def outage_level(self, url: str) -> int:
        """The level for a request ``url`` did not take: a warning for the first one
        of an outage. The access line tells of every request that failed."""
        level = logging.DEBUG if url in self._outage_logged else logging.WARNING
        self._outage_logged.add(url)
        return level

    def mark_foreign(self, url: str) -> None:
        self._foreign[url] = time.monotonic()
        self._verified.discard(url)

    def mark_verified(self, url: str) -> None:
        self._verified.add(url)
        self._foreign.pop(url, None)

    def forget_identity(self, url: str) -> None:
        self._verified.discard(url)
        self._identity_epoch[url] = self.identity_epoch(url) + 1

    def identity_epoch(self, url: str) -> int:
        """Counts ``forget_identity`` calls for ``url``: a probe that started
        in an earlier epoch answers for a process that may no longer hold the
        port."""
        return self._identity_epoch.get(url, 0)

    def is_verified(self, url: str) -> bool:
        return url in self._verified


def _next_untried(rule: RoutingRule, tried: set[str]) -> str | None:
    """The next round-robin replica not in ``tried``, or ``None`` when the
    replicas ``next_backend()`` still offers have all been tried."""
    for _ in rule.backend_urls:
        candidate = rule.next_backend()
        if candidate is None:
            return None
        if candidate not in tried:
            return candidate
    return None


def _match_rule(path: str, rules: list[RoutingRule]) -> RoutingRule | None:
    """Find the rule whose prefix matches the path (longest prefix wins).

    Matching is on path boundaries: ``/orders`` matches ``/orders`` and
    ``/orders/x`` but not ``/ordersX``. Trailing slashes are normalized.
    """
    normalized = path.rstrip("/") or "/"
    for rule in sorted(rules, key=lambda r: len(r.prefix), reverse=True):
        prefix = rule.prefix.rstrip("/")
        if normalized == prefix or normalized.startswith(prefix + "/"):
            return rule
    return None


def create_proxy_app(
    rules: list[RoutingRule],
    *,
    client: Any | None = None,
    max_request_body_bytes: int | None = DEFAULT_MAX_REQUEST_BODY_BYTES,
    actuator_token: str | None = None,
    actuator_enabled: bool = True,
    timeout: httpx.Timeout | None = None,
    connect_retry_attempts: int = 5,
    connect_retry_backoff: float = 0.2,
    failed_instances: Callable[[], frozenset[str]] | None = None,
    starting_instances: Callable[[], frozenset[str]] | None = None,
    deployment_token: str | None = None,
    max_connections: int = DEFAULT_MAX_CONNECTIONS,
    identity_probe_timeout: float = DEFAULT_IDENTITY_PROBE_TIMEOUT,
) -> FastAPI:
    """Build the reverse-proxy ASGI app.

    ``client`` (an ``httpx.AsyncClient``) may be injected — for tests, or to
    share a connection pool — and is then used for every upstream call,
    worker ``/health`` probes included. When omitted, the app creates two
    clients and closes them with its lifespan: one for proxied requests, with
    a pool of its own per backend URL, each capped at ``max_connections``
    concurrent upstream connections (each held until its response finishes
    streaming), so a backend that stops answering can fill only its own pool
    and never delays a request to another; and a separate one for ``/health``
    probes, so a saturated request pool cannot fail readiness. The probe pool
    holds 100 connections, or one per worker replica when there are more, so
    one readiness poll never queues behind it. Concurrent readiness polls share
    one in-flight check per worker.
    A request that finds either pool full for the pool timeout gets 503
    ``"proxy connection pool exhausted"``, logged with the pool's name; the
    backend is not marked down.
    Both clients ignore ``HTTP_PROXY``/``ALL_PROXY`` and related environment
    variables and always connect to the worker directly, and close a connection
    left idle for 4 s, before a worker's own keep-alive timeout can close it
    just as it is reused: uvicorn's default is 5 s, and the workers
    ``modulith run`` starts get 30 s whatever ``UVICORN_TIMEOUT_KEEP_ALIVE`` says.

    ``timeout`` configures the httpx client's request timeout. Defaults to
    ``httpx.Timeout(30.0, read=None, pool=5.0)``: a loopback port accepts or
    refuses a connection at once, so a short connect or write timeout would
    only measure this process's own delay under load and report a live worker
    unreachable, while ``read=None`` disables the
    read timeout to support long-polling, streaming responses, and slow
    upstreams. Ignored if ``client`` is injected (the caller owns the client's
    configuration). Without a read timeout a request waits on its backend for
    as long as its client does: a client that disconnects before the response
    starts cancels the upstream request, which frees its connection.

    ``connect_retry_attempts`` and ``connect_retry_backoff`` configure bounded
    retry on ``httpx.ConnectError`` (worker port not yet bound during startup/
    respawn). Total worst-case added latency before a truly-dead backend returns
    502 ≈ ``connect_retry_backoff * (connect_retry_attempts - 1)`` ≈ 0.8s with
    defaults, per replica. Retries ONLY ConnectError (TCP connection never
    completed, safe to retry any HTTP method); other TransportError types
    (ConnectTimeout, ReadError, etc.) are not retried against the same replica.
    Heavy/slow-starting apps can raise the budget.

    A request tries each replica of its module at most once, so one bad replica
    does not fail a request another can serve. It moves on to the next replica
    when this one is refused as another deployment's, does not answer its
    identity probe in time (the replica stays unmarked), or fails before it can
    have received the request: its identity probe failed, its connection was
    refused (after the connect retries above) or timed out. Replicas refused or
    failed this way are marked foreign or down (not the one whose identity probe
    timed out), so later requests skip them; any HTTP method may move on
    because none of the request was sent. A failure after the request was sent
    (ReadError, ReadTimeout, WriteError, RemoteProtocolError) answers 502
    straight away, whatever the method: the replica may have acted on the
    request, so it is never repeated on another. Only when every replica was
    tried does the request fail, with the status of the last failure: 502
    ``"backend unreachable"`` (down), 503 ``"no worker of this deployment
    serves ..."`` (another deployment's port) or 504 (identity check timed out).
    With several replicas down, the connect retries add up per replica.

    ``actuator_enabled=False`` (``actuator_mode="disabled"``, resolved by
    ``run_supervised``) unmounts ``/_modulith/*`` entirely — those paths fall
    through to the catch-all proxy handler and answer the same 404 as any
    other unmatched path, so the actuator's existence isn't even revealed.

    ``failed_instances`` (optional) is a callable returning the instance
    names a supervisor's crash-loop breaker has permanently given up on
    (e.g. ``Supervisor.failed_instances``) — ``/_modulith/health`` uses it to
    report such a module as ``"failed (given up)"`` instead of the generic
    ``"unreachable"`` a worker mid-restart-backoff also produces.

    ``starting_instances`` (optional) returns the instance names whose worker
    is on its way up (``Supervisor.starting_instances``). A request that no
    replica of its module accepted waits while one of them is, 10 seconds at
    most, and then gets 503 with ``Retry-After`` and ``"module 'orders' is
    still starting; ..."`` instead of the 502.

    ``deployment_token`` (set by ``run_supervised``) is the secret this
    deployment's workers hold; no worker response contains it. Each identity
    probe sends a fresh random nonce in the ``x-modulith-nonce`` header of its
    ``/health`` request, and a worker answers with ``"proof"``: an HMAC-SHA256
    keyed by the token over the nonce, its module name and the port the probe
    arrived on (``modulith._worker.identity_proof``). The proxy accepts only
    the proof it computes itself for that backend's module and port. A backend
    answering without it — another deployment's worker, a listener that cannot
    compute it, or any other process holding the port — is reported
    ``"foreign deployment"`` and marked foreign: skipped by routing, including
    the all-down fallback, until re-verified. Because the proof binds the
    nonce, module and port, an answer relayed from another live worker or
    replayed from an earlier probe does not match. Identity is checked before
    a backend's first request, again after it was marked down or foreign, and
    after ``forget_identity`` (which ``run_supervised`` calls whenever the
    supervisor respawns that worker); between checks a verified port is
    trusted; a probe still in flight when ``forget_identity`` runs is
    discarded, and the request waiting on it gets 503. The check tells this
    deployment's workers from other listeners
    on loopback ports; it does not authenticate individual connections. Each
    identity probe is bounded by
    ``identity_probe_timeout`` seconds in total and 64 KiB of body (the probe
    asks for an uncompressed one; a ``Content-Encoding`` answer is read as
    empty, so the backend counts as foreign); past the
    deadline the request gets 504 and the backend is not marked down.
    Concurrent requests to one unverified backend wait on a single shared
    probe, so a stalled backend holds one probe connection however many
    requests are waiting for it; a waiting request that is cancelled leaves
    that probe running for the others.

    The proxy never follows a backend redirect, whatever the client's own
    ``follow_redirects`` setting: the redirect reaches the caller with its
    ``Set-Cookie`` and its ``Location``, which loses the deployment's own address
    (see ``_relativize_location``). A worker's ``Date`` and ``Server`` headers are
    not forwarded: the server running the proxy adds its own.

    No client stores upstream cookies: both owned clients, and an injected
    ``client`` (whose jar is replaced), refuse every ``Set-Cookie``, so one
    user's cookie is never replayed for another or sent on a probe.
    """
    owns_client = client is None
    if timeout is None:
        timeout = httpx.Timeout(30.0, read=None, pool=5.0)
    # trust_env=False: httpx would otherwise route loopback traffic through an
    # HTTP_PROXY/ALL_PROXY from the environment (NO_PROXY=localhost does not
    # cover 127.0.0.1), handing the client's credentials to that proxy.
    http_client: Any = (
        client
        if client is not None
        else httpx.AsyncClient(
            timeout=timeout,
            mounts=_backend_pools(rules, max_connections),
            trust_env=False,
        )
    )
    # Worker /health probes get their own pool so request traffic that fills
    # the main pool cannot fail readiness or identity checks.
    probe_max_connections = _probe_pool_size(rules)
    probe_client: Any = (
        client
        if client is not None
        else httpx.AsyncClient(
            timeout=_READINESS_PROBE_TIMEOUT,
            limits=httpx.Limits(
                max_connections=probe_max_connections, keepalive_expiry=_KEEPALIVE_EXPIRY
            ),
            trust_env=False,
        )
    )
    # One jar serves every end user's requests and every probe; a stored
    # upstream Set-Cookie would be replayed for other users. Replacing an
    # injected client's jar is part of the ``client`` contract (docstring).
    http_client.cookies = _cookieless_jar()
    probe_client.cookies = _cookieless_jar()
    if isinstance(http_client, httpx.AsyncClient):
        http_client.event_hooks["response"].append(_leave_redirect_unread)

    async def read_health(url: str, nonce: str | None = None) -> httpx.Response:
        """GET ``url``/health with ``nonce`` as the identity challenge, keeping at
        most ``_MAX_HEALTH_BODY_BYTES`` of the answer.

        An oversized body, or one with a ``Content-Encoding`` (the request
        asks for none, and decoding would expand it past the cap), is replaced
        by an empty one, which answers for no deployment. Only the wait for
        the pool is timed here: the caller bounds the total time.
        """
        headers = {"Accept-Encoding": "identity"}
        if nonce:
            headers[NONCE_HEADER] = nonce
        async with probe_client.stream(
            "GET",
            url + "/health",
            headers=headers,
            timeout=httpx.Timeout(None, pool=5.0),
        ) as resp:
            if resp.headers.get("content-encoding", "identity").strip().lower() != "identity":
                return httpx.Response(resp.status_code)
            body = bytearray()
            async for chunk in resp.aiter_bytes():
                body += chunk
                if len(body) > _MAX_HEALTH_BODY_BYTES:
                    return httpx.Response(resp.status_code)
            return httpx.Response(resp.status_code, content=bytes(body))

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        yield
        if owns_client:
            await http_client.aclose()
            await probe_client.aclose()

    # ``openapi_url=None`` unregisters FastAPI's own /openapi.json, /docs,
    # /docs/oauth2-redirect and /redoc. A reverse proxy must not claim paths it
    # cannot answer for the application: those routes are registered ahead of
    # the catch-all below, so /openapi.json would serve a schema holding only
    # this proxy's actuator routes (never the application's), /docs would render
    # a Swagger UI over that empty schema, and a module actually named ``docs``
    # would have its own routes shadowed outright. Unregistered, the four paths
    # fall through to the catch-all and behave like any other path — proxied
    # when a rule matches, 404 otherwise. Each worker serves its own schema on
    # its internal port; the proxy publishes no aggregate one. A caller that
    # wants the proxy's own schema can build it in-process with
    # ``app.openapi()``.
    app = FastAPI(title="modulith-proxy", lifespan=lifespan, openapi_url=None)
    app.add_middleware(_RejectUnsafeTargets)
    app.add_middleware(_RejectMalformedHost)
    app.add_middleware(_NameInterruptedRequests)

    def _actuator_auth_response(request: Request) -> JSONResponse | None:
        if actuator_token is None:
            return None
        expected = f"Bearer {actuator_token}"
        supplied = request.headers.get("authorization", "")
        # Constant-time comparison: a plain `==` short-circuits on the first
        # mismatched byte, leaking token prefixes through a timing
        # side-channel. Compare as bytes — compare_digest rejects non-ASCII str.
        if hmac.compare_digest(supplied.encode("utf-8"), expected.encode("utf-8")):
            return None
        return JSONResponse({"detail": "unauthorized"}, status_code=401)

    def new_challenge() -> str | None:
        return None if deployment_token is None else secrets.token_hex(16)

    def record_identity(
        rule: RoutingRule, url: str, health: httpx.Response, nonce: str | None, epoch: int
    ) -> bool:
        """Mark ``url`` verified or foreign from its ``/health`` answer to ``nonce``.

        ``epoch`` is ``rule.identity_epoch(url)`` from before the probe was
        sent. An answer from an earlier epoch is neither recorded nor trusted:
        the worker was respawned while the probe was in flight.
        """
        if deployment_token is None or nonce is None:
            return True
        if rule.identity_epoch(url) != epoch:
            return False
        if _answers_for(health, deployment_token, nonce, rule.worker_name, _port(url)):
            rule.mark_verified(url)
            return True
        rule.mark_foreign(url)
        logger.warning(
            "%s answers /health for another deployment (or is not a modulith "
            "worker): another process holds this worker port; not routing to it",
            url,
        )
        return False

    async def probe_identity(rule: RoutingRule, url: str) -> bool:
        nonce = new_challenge()
        epoch = rule.identity_epoch(url)
        health = await asyncio.wait_for(read_health(url, nonce), identity_probe_timeout)
        return record_identity(rule, url, health, nonce, epoch)

    identity_probes: dict[tuple[str, str], asyncio.Task[bool]] = {}
    health_checks: dict[tuple[str, str], asyncio.Task[str]] = {}

    def single_flight(
        flights: dict[tuple[str, str], asyncio.Task[_T]],
        key: tuple[str, str],
        start: Callable[[], Coroutine[Any, Any, _T]],
    ) -> asyncio.Task[_T]:
        """The task running for ``key``, started by ``start`` when none is."""
        flight = flights.get(key)
        if flight is None or flight.done():
            flight = asyncio.create_task(start())
            flights[key] = flight
            flight.add_done_callback(lambda done: forget_flight(flights, key, done))
        return flight

    def forget_flight(
        flights: dict[tuple[str, str], asyncio.Task[_T]],
        key: tuple[str, str],
        flight: asyncio.Task[_T],
    ) -> None:
        if flights.get(key) is flight:
            del flights[key]
        if not flight.cancelled():
            # Retrieved here so a flight whose every waiter was cancelled does
            # not log "exception was never retrieved".
            flight.exception()

    async def confirm_identity(rule: RoutingRule, url: str) -> bool:
        """Probe an unverified backend before it is sent any request.

        Concurrent callers for one backend share a single probe and its
        verdict; the probe is shielded, so a cancelled caller does not cancel
        it for the rest. Transport errors propagate so the caller's
        connect-retry and 502 handling apply to the probe exactly as to the
        request itself. A probe still unanswered ``identity_probe_timeout``
        after it started raises ``TimeoutError`` in every caller and leaves the
        backend unverified but not down.
        """
        if deployment_token is None or rule.is_verified(url):
            return True
        probe = single_flight(
            identity_probes, (rule.prefix, url), lambda: probe_identity(rule, url)
        )
        return await asyncio.shield(probe)

    def pool_exhausted(pool: str, limit: int, upstream: str) -> JSONResponse:
        # The backend is fine; this proxy is at capacity.
        logger.warning(
            "proxy %s pool exhausted (%s) for %s",
            pool,
            f"all {limit} connections in use" if owns_client else "injected client's limit",
            upstream,
        )
        return JSONResponse({"detail": "proxy connection pool exhausted"}, status_code=503)

    def identity_timed_out(url: str) -> JSONResponse:
        logger.warning(
            "%s did not answer /health within %ss; identity unverified",
            url,
            identity_probe_timeout,
        )
        return JSONResponse({"detail": "worker identity check timed out"}, status_code=504)

    def is_starting(rule: RoutingRule) -> bool:
        return starting_instances is not None and _has_instance_in(
            rule.worker_name, starting_instances()
        )

    def still_starting(module: str) -> JSONResponse:
        answered_by.set(f" ({module} is starting)")
        return JSONResponse(
            {"detail": f"module {module!r} is still starting; try again in a moment"},
            status_code=503,
            headers={"retry-after": "2"},
        )

    def no_worker(rule: RoutingRule) -> JSONResponse:
        return JSONResponse(
            {"detail": f"no worker of this deployment serves {rule.prefix}"}, status_code=503
        )

    # Actuator routes are registered before the catch-all so they win for
    # /_modulith/* paths. Skipped entirely when disabled — see docstring.
    if actuator_enabled:

        @app.get("/_modulith/topology", response_model=None)
        async def topology(request: Request) -> dict[str, Any] | JSONResponse:
            denied = _actuator_auth_response(request)
            if denied is not None:
                return denied
            return {
                "routes": [
                    {
                        "prefix": r.prefix,
                        "backend": r.backend_url,
                        "replicas": list(r.backend_urls),
                    }
                    for r in rules
                ]
            }

        @app.get("/_modulith/live", response_model=None)
        async def live(request: Request) -> dict[str, Any] | JSONResponse:
            """Liveness: this proxy process is up and serving requests.

            Deliberately independent of backend reachability — an
            orchestrator must not restart the healthy proxy process just
            because one worker is degraded; that's what readiness
            (``/_modulith/health``) is for.
            """
            denied = _actuator_auth_response(request)
            if denied is not None:
                return denied
            return {"status": "ok"}

        @app.get("/_modulith/health", response_model=None)
        async def health(request: Request) -> dict[str, Any] | JSONResponse:
            """Readiness: aggregates every replica's own ``/health``.

            A module is ``ok`` if at least one of its replicas answers
            healthy (the proxy already round-robins request traffic to only
            the surviving ones); it's ``unhealthy``/``unreachable`` only once
            every replica is down. A module whose crash-loop breaker has
            given up on all its replicas (``failed_instances``) is reported
            as ``"failed (given up)"`` instead of the generic
            ``"unreachable"`` a worker mid-restart-backoff also produces.

            Returns 503 when any module is not ``ok`` — a standard readiness
            contract (orchestrators stop routing traffic to a 503 instance)
            that a constant 200 could never express. A module in its own
            process (``RoutingRule.own_process``) is the exception: when only
            such modules are down the body still says ``"degraded"``, but the
            status is 200, so one isolated module never takes the modules that
            still serve out of rotation.
            """
            denied = _actuator_auth_response(request)
            if denied is not None:
                return denied

            async def check_backend(rule: RoutingRule, url: str) -> str:
                nonce = new_challenge()
                epoch = rule.identity_epoch(url)
                try:
                    resp = await asyncio.wait_for(read_health(url, nonce), _READINESS_PROBE_TIMEOUT)
                except Exception:
                    rule.mark_down(url)
                    return "unreachable"
                if not record_identity(rule, url, resp, nonce, epoch):
                    return "foreign deployment"
                if resp.status_code == 200:
                    rule.mark_up(url)
                    return "ok"
                rule.mark_down(url)
                return "unhealthy"

            async def check_shared(rule: RoutingRule, url: str) -> str:
                # Concurrent polls share one probe per worker, so a stalled
                # worker holds one probe connection however many polls arrive;
                # a cancelled poll leaves the probe running for the others.
                check = single_flight(
                    health_checks, (rule.prefix, url), lambda: check_backend(rule, url)
                )
                return await asyncio.shield(check)

            async def check_one(rule: RoutingRule) -> tuple[str, str]:
                statuses = await asyncio.gather(
                    *(check_shared(rule, url) for url in rule.backend_urls)
                )
                if "ok" in statuses:
                    return rule.prefix, "ok"
                if "foreign deployment" in statuses:
                    return rule.prefix, "foreign deployment"
                if "unhealthy" in statuses:
                    return rule.prefix, "unhealthy"
                if failed_instances is not None and _has_instance_in(
                    rule.worker_name, failed_instances()
                ):
                    return rule.prefix, "failed (given up)"
                return rule.prefix, "unreachable"

            # Concurrent fan-out: total latency ~max(per-backend latency), not
            # the sum — a sequential loop scales O(N * per-backend timeout).
            states = await asyncio.gather(*(check_one(rule) for rule in rules))
            backends = dict(states)
            overall = "ok" if all(state == "ok" for state in backends.values()) else "degraded"
            body = {"status": overall, "backends": backends}
            if any(
                state != "ok" and not rule.own_process
                for rule, (_, state) in zip(rules, states, strict=True)
            ):
                return JSONResponse(body, status_code=503)
            return body

    # ``methods=[]``: a route with no methods matches every one, so PROPFIND,
    # QUERY or any other method but CONNECT reaches the worker, whose own route
    # decides; ``operation_id`` spares FastAPI deriving one, which needs a method.
    # ``include_in_schema=False``: a catch-all that forwards opaque bytes has
    # nothing to describe.
    @app.api_route(
        "/{path:any_path}",
        methods=[],
        operation_id="proxy",
        include_in_schema=False,
    )
    async def proxy(request: Request, path: str) -> Response:
        if request.method == "CONNECT":
            # A tunnel the proxy cannot open: a worker route's 2xx would leave
            # the client an empty response.
            return JSONResponse({"detail": "Method Not Allowed"}, status_code=405)
        if _is_websocket_handshake(request.headers):
            # Without a WebSocket library the server passes a handshake on as a
            # plain request; with one it answers this status itself.
            return JSONResponse({"detail": "WebSockets are not proxied"}, status_code=403)
        # scope["raw_path"]/["query_string"] carry the exact bytes the client
        # sent, still percent-encoded. request.url.path/.query are built from
        # scope["path"] — already percent-*decoded* per the ASGI spec — so an
        # encoded separator inside a segment (e.g. "%2F" meaning a literal
        # slash within one segment, not a path boundary) would be silently
        # turned into a real "/" and change how many segments the upstream
        # sees. Forwarding the raw bytes preserves the client's exact request.
        # Rule matching runs on the decoding of those same bytes, so the rule
        # that matched and the path that is forwarded cannot disagree.
        # _RejectUnsafeTargets has already answered 400 for any target that
        # does not start with "/" or holds a dot segment.
        raw_path = _raw_path(request.scope)
        target = unquote(raw_path.decode("latin-1"))
        rule = _match_rule(target, rules)
        # A module named "health" matches /health, which is the worker's own
        # health route (consumer error text included), not one of the module's.
        if rule is None or target == "/health":
            return JSONResponse({"detail": f"no worker route for {target!r}"}, status_code=404)

        module = rule.prefix.strip("/")
        answered_by.set(f" ({module} did not answer)")
        # Replicas are taken round-robin (skipping any marked down by a failed
        # health check or a prior connect failure — see
        # RoutingRule.next_backend()), each at most once per request.
        tried: set[str] = set()
        backend = _next_untried(rule, tried)
        # Skip past replicas whose port answers for another deployment, or
        # does not answer in time, before any request bytes (cookies, auth
        # headers) reach them. An unreachable probe leaves the backend
        # unverified; the send loop re-probes it.
        refusal: JSONResponse | None = None
        while backend is not None:
            try:
                if await confirm_identity(rule, backend):
                    break
                refusal = no_worker(rule)
            except TimeoutError:
                refusal = identity_timed_out(backend)
            except httpx.PoolTimeout:
                return pool_exhausted(
                    "health-probe", probe_max_connections, backend + raw_path.decode("latin-1")
                )
            except httpx.HTTPError:
                break
            tried.add(backend)
            backend = _next_untried(rule, tried)
        if backend is None:
            return refusal or no_worker(rule)
        query_string = request.scope.get("query_string", b"")

        def too_large() -> JSONResponse:
            answered_by.set("")
            logger.warning(
                "refused %s %s with 413: the request body is over the proxy's limit of "
                "%d bytes; set MODULITH_PROXY_MAX_BODY_BYTES to raise it",
                request.method,
                raw_path.decode("latin-1"),
                max_request_body_bytes,
            )
            return JSONResponse({"detail": "request body too large"}, status_code=413)

        if _declared_too_large(request, max_request_body_bytes):
            return too_large()
        # The Content-Length check above is only a fast path — chunked and
        # streamed uploads carry no length header. Enforce the cap while
        # consuming the stream so an oversized body is rejected as soon as
        # the running total crosses the limit, never fully buffered first
        # (single-request unbounded-memory DoS otherwise).
        chunks: list[bytes] = []
        received = 0
        answered_by.set(" (client did not finish sending the request)")
        try:
            stream = request.stream()
            while True:
                try:
                    async with asyncio.timeout(_BODY_CHUNK_TIMEOUT_S):
                        chunk = await anext(stream)
                except StopAsyncIteration:
                    break
                received += len(chunk)
                if max_request_body_bytes is not None and received > max_request_body_bytes:
                    return too_large()
                chunks.append(chunk)
        except TimeoutError:
            answered_by.set("")
            logger.warning(
                "refused %s %s with 408: client stalled sending the request body for %gs",
                request.method,
                raw_path.decode("latin-1"),
                _BODY_CHUNK_TIMEOUT_S,
            )
            return JSONResponse({"detail": "request body timed out"}, status_code=408)
        except ClientDisconnect:
            # Never sent: the client that would read the answer is gone.
            return Response(status_code=499)
        body = b"".join(chunks)
        answered_by.set(f" ({module} did not answer)")
        # Build from .raw (a list, not a dict) so a client sending the same
        # header twice (e.g. two Cookie lines) forwards both — dict(request.
        # headers) keeps only one of any repeated name and silently drops the
        # rest.
        fwd_headers = _filter_headers(_header_pairs(request.headers.raw))
        # The worker gets the Host this app would see in a single process, so
        # request.url and url_for build the same public URLs there. It comes
        # from this connection only: request.url falls back to the listening
        # address when the header is absent or unusable, never to
        # X-Forwarded-Host.
        # Drop any client-supplied forwarding headers: workers spawned by
        # the supervisor bind loopback-only and trust X-Forwarded-* from that
        # peer unconditionally (uvicorn's proxy_headers/forwarded_allow_ips
        # defaults), so an unfiltered client value would let any caller spoof
        # its own IP, scheme, host and port to every module. Overwrite with
        # values the proxy itself observed on this connection instead. Only the
        # host is the client's own (its Host header, which _RejectMalformedHost
        # has already vetted); the scheme and port come from the ASGI scope, so
        # no client-supplied text is parsed to produce them.
        # The client's Content-Length goes too: httpx derives it from the
        # buffered body, and a stale one beside Transfer-Encoding makes the
        # upstream writer raise (a 500) on a request that is valid HTTP/1.1.
        fwd_headers = [
            (k, v)
            for k, v in fwd_headers
            if k.lower() not in _DROPPED_FORWARDING_HEADERS and k.lower() != "content-length"
        ]
        client_host = request.client.host if request.client is not None else ""
        public_host = request.url.netloc
        fwd_headers.extend(
            [
                ("host", public_host),
                ("x-forwarded-for", client_host),
                ("x-forwarded-proto", request.scope.get("scheme", "http")),
                ("x-forwarded-host", request.headers.get("host", "")),
                ("x-forwarded-port", str(_listening_port(request.scope))),
            ]
        )
        # httpx merges its client's own defaults (User-Agent, Accept,
        # Accept-Encoding, Connection) into every request it builds; the worker
        # gets only these headers, plus the framing httpx derives.
        forwarded_names = {k.lower() for k, _ in fwd_headers} | {
            "content-length",
            "transfer-encoding",
        }
        attempts = max(1, connect_retry_attempts)
        waits_until = time.monotonic() + _STARTING_WAIT_SECONDS
        while True:
            # Log-only rendering; never parsed. The request itself is built from
            # components by _upstream_url.
            upstream = backend + raw_path.decode("latin-1")
            try:
                upstream_req = http_client.build_request(
                    method=request.method,
                    url=_upstream_url(backend, raw_path, query_string),
                    headers=fwd_headers,
                    content=body,
                )
            except Exception as exc:
                # build_request failures share no httpx base class the send()
                # guard below could catch: httpx.InvalidURL (percent-encoded
                # non-printable ASCII in the path) subclasses Exception directly,
                # and a header carrying a raw non-ASCII octet raises
                # UnicodeEncodeError. Both mean the *client's* request cannot be
                # forwarded — answer 400, honoring the "never an uncaught 500"
                # contract documented on the TransportError handler.
                logger.warning(
                    "cannot build upstream request for %s: %r",
                    upstream,
                    exc,
                )
                return JSONResponse({"detail": "invalid request"}, status_code=400)
            for name in set(upstream_req.headers) - forwarded_names:
                del upstream_req.headers[name]
            # Answer given when this replica fails before it can have received
            # the request and no other replica is left.
            failover = JSONResponse({"detail": "backend unreachable"}, status_code=502)
            starting = False
            for attempt in range(attempts):
                probing = True
                try:
                    if not await confirm_identity(rule, backend):
                        failover = no_worker(rule)
                        break
                    probing = False
                    upstream_resp = await _send_unless_disconnected(
                        http_client, upstream_req, request.receive
                    )
                    if upstream_resp is None:
                        # Never sent: the client that would read it is gone.
                        return Response(status_code=499)
                except TimeoutError:
                    failover = identity_timed_out(backend)
                    break
                except httpx.ConnectError as exc:
                    # Worker port not bound yet (initial start or crash-respawn
                    # window). The TCP connection never completed, so no request
                    # bytes were sent — safe to retry any method. Bounded budget,
                    # then the next replica, then 502, or another round while
                    # the supervisor still expects a replica to come up.
                    if attempt + 1 >= attempts:
                        rule.mark_down(backend)
                        starting = is_starting(rule)
                        if starting:
                            break
                        logger.log(
                            rule.outage_level(backend),
                            "backend %s unreachable after %d connect attempts for %s: %r",
                            backend,
                            attempts,
                            upstream,
                            exc,
                        )
                        break
                    await asyncio.sleep(connect_retry_backoff)
                    continue
                except httpx.PoolTimeout:
                    if probing:
                        return pool_exhausted("health-probe", probe_max_connections, upstream)
                    return pool_exhausted("request", max_connections, upstream)
                except httpx.ConnectTimeout as exc:
                    # The connection was never established, so no request bytes
                    # were sent: another replica may take any method.
                    rule.mark_down(backend)
                    logger.log(
                        rule.outage_level(backend),
                        "backend %s unreachable for %s: %r",
                        backend,
                        upstream,
                        exc,
                    )
                    break
                except httpx.TransportError as exc:
                    # The rest of the transport tree — ReadError/ReadTimeout/
                    # WriteError/RemoteProtocolError (worker died mid-request or
                    # mid-handshake) — all mean "backend unavailable" → 502,
                    # never an uncaught 500. Once the request itself was sent the
                    # replica may have acted on it, so it is not repeated
                    # elsewhere; a failed identity probe sent none of it.
                    rule.mark_down(backend)
                    logger.warning(
                        "backend %s unreachable for %s: %r",
                        backend,
                        upstream,
                        exc,
                    )
                    if probing:
                        break
                    return JSONResponse({"detail": "backend unreachable"}, status_code=502)
                except httpx.RequestError as exc:
                    # RequestError siblings outside the TransportError subtree,
                    # such as httpx.DecodingError, mean "no valid response could
                    # be obtained from the backend" → 502, honoring the
                    # never-an-uncaught-500 contract documented above.
                    logger.warning(
                        "backend %s returned no usable response for %s: %r",
                        backend,
                        upstream,
                        exc,
                    )
                    return JSONResponse({"detail": "backend error"}, status_code=502)
                # success: this backend answered — clear any prior down-marking.
                rule.mark_up(backend)
                replica = (
                    f"-{rule.backend_urls.index(backend)}" if len(rule.backend_urls) > 1 else ""
                )
                answered_by.set(f" ({module}{replica})")
                response = StreamingResponse(
                    _safe_stream(upstream_resp),
                    status_code=upstream_resp.status_code,
                )
                # Passing headers= to StreamingResponse builds a plain dict internally
                # (Response.init_headers), which loses duplicates the same way as on
                # the request side (e.g. multiple Set-Cookie). Setting raw_headers
                # directly after construction preserves every occurrence.
                response.raw_headers = [
                    (k.lower().encode("latin-1"), v.encode("latin-1"))
                    for k, v in _relativize_location(
                        _filter_headers(_header_pairs(upstream_resp.headers.raw)),
                        f"{request.url.scheme}://{public_host}",
                        backend,
                    )
                    if k.lower() not in _SERVER_ADDED_HEADERS
                ]
                return response
            tried.add(backend)
            following = _next_untried(rule, tried)
            if following is None and starting:
                if time.monotonic() >= waits_until:
                    return still_starting(module)
                await asyncio.sleep(connect_retry_backoff)
                tried.clear()
                following = _next_untried(rule, tried)
            if following is None:
                return failover
            backend = following

    return app


# ---------------------------------------------------------------------------
# Hop-by-hop headers — stripped during proxying
# ---------------------------------------------------------------------------

# Per RFC 7230. These are connection-specific and should not be forwarded.
HOP_BY_HOP_HEADERS = frozenset(
    {
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
    }
)

# Client-supplied forwarding/identity headers, dropped and re-derived from the
# proxy's own view of the connection (see the comment in ``proxy()``) — a
# worker must never see a value an external caller chose for these.
_DROPPED_FORWARDING_HEADERS = frozenset(
    {
        "host",
        "x-forwarded-for",
        "x-forwarded-proto",
        "x-forwarded-host",
        "x-forwarded-port",
        "forwarded",
        "x-real-ip",
    }
)


# The server running the proxy adds its own to every response, as the worker's
# did; forwarding the worker's would send the client two of each.
_SERVER_ADDED_HEADERS = frozenset({"date", "server"})


class _UnreadRedirect(httpx.Response):
    """A redirect whose ``Location`` httpx does not look at.

    httpx parses it even when told not to follow it, and answers one it cannot
    read with the error of a worker that broke the connection.
    """

    @property
    def has_redirect_location(self) -> bool:
        return False


async def _leave_redirect_unread(response: httpx.Response) -> None:
    if response.has_redirect_location:
        response.__class__ = _UnreadRedirect


def _header_pairs(raw: list[tuple[bytes, bytes]]) -> list[tuple[str, str]]:
    """Decode a raw ASGI/httpx header list into (name, value) pairs.

    Kept as a list (not a dict) so repeated header names survive — building
    a dict from an iterable of pairs keeps only one occurrence per key.
    """
    return [(k.decode("latin-1"), v.decode("latin-1")) for k, v in raw]


def _filter_headers(headers: list[tuple[str, str]]) -> list[tuple[str, str]]:
    """Strip hop-by-hop headers (RFC 7230 §6.1) before forwarding.

    Beyond the fixed well-known set, RFC 7230 requires treating any header
    *named inside a Connection header's value* as connection-specific for
    that hop too (e.g. ``Connection: X-Custom-Header``) — those names are
    only meaningful to this hop and must not be forwarded either.
    """
    connection_named = {
        token.strip().lower()
        for name, value in headers
        if name.lower() == "connection"
        for token in value.split(",")
        if token.strip()
    }
    drop = HOP_BY_HOP_HEADERS | connection_named
    return [(k, v) for k, v in headers if k.lower() not in drop]


def _relativize_location(
    headers: list[tuple[str, str]], public_origin: str, backend_url: str
) -> list[tuple[str, str]]:
    """Strip the public address the worker was told, or its own, off a ``Location``.

    A worker builds absolute URLs from the forwarded scheme and Host, most
    commonly in Starlette's trailing-slash redirect. Behind a front that
    terminates TLS or rewrites Host without being trusted those two are not the
    client's, while a relative Location resolves against the address the client
    asked for. No client can follow the worker's own address, whatever its
    scheme: code that reads the socket's address instead of ``Host`` names it. A
    redirect to anywhere else, the public host's other scheme included, is left
    alone.
    """
    private = backend_url.rstrip("/").partition("://")[2]

    def relative(location: str) -> str:
        for origin in (public_origin, f"http://{private}", f"https://{private}"):
            rest = location.removeprefix(origin)
            if rest != location and rest[:1] in ("", "/", "?", "#"):
                return _same_authority_path(rest)
        return location

    return [
        (name, relative(value) if name.lower() == "location" else value) for name, value in headers
    ]


def _same_authority_path(rest: str) -> str:
    """``rest``, what follows an authority in a URL, as a reference to that authority.

    A path a browser would read as another host once it stands alone
    (``//host``, or ``/\\host``, since browsers read ``\\`` as ``/`` and skip a
    tab between them) gets a ``/.`` prefix, which resolves to the same path.
    """
    if not rest.startswith("/"):
        return "/" + rest
    return "/." + rest if re.match(r"/[\t\r\n]*[/\\]", rest) else rest


def _declared_too_large(request: Request, limit: int | None) -> bool:
    """Whether the Content-Length already exceeds ``limit``, before any buffering."""
    content_length = request.headers.get("content-length")
    if limit is None or content_length is None:
        return False
    try:
        return int(content_length) > limit
    except ValueError:
        return False


def _raw_path(scope: Scope) -> bytes:
    """The client's still-encoded path; rebuilt from ``path`` if the server omits it."""
    raw: bytes | None = scope.get("raw_path")
    if raw:
        return raw.partition(b"?")[0]
    return quote(scope["path"]).encode("ascii")


class _RejectUnsafeTargets:
    """Answer 400 for a request-target the proxy must not route or forward.

    Runs ahead of routing, so it covers the actuator routes as well as the
    catch-all. A target that does not start with ``/`` (which uvicorn's h11
    parser passes through) would otherwise either miss every route or name a
    different authority once appended to a backend URL.
    """

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http":
            raw_path = _raw_path(scope)
            if not raw_path.startswith(b"/") or _has_dot_segment(
                unquote(raw_path.decode("latin-1"))
            ):
                response = JSONResponse({"detail": "invalid request target"}, status_code=400)
                await response(scope, receive, send)
                return
        await self.app(scope, receive, send)


class _RejectMalformedHost:
    """Answer 400 for a Host header whose port is not a number from 0 to 65535,
    and for a second Host header, which uvicorn's httptools parser lets through.

    The header reaches workers as ``X-Forwarded-Host``, and parsing it (as
    ``request.url`` does) raises on such a port. Of two, a front proxy may have
    checked the one this app does not read. Runs ahead of routing, like
    ``_RejectUnsafeTargets``, so no route, actuators included, sees the request.
    """

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        hosts = Headers(scope=scope).getlist("host") if scope["type"] == "http" else []
        if len(hosts) > 1 or not all(map(_host_is_well_formed, hosts)):
            response = JSONResponse({"detail": "invalid Host header"}, status_code=400)
            await response(scope, receive, send)
            return
        await self.app(scope, receive, send)


class _NameInterruptedRequests:
    """Log one line for a request that ends early with its worker or with the proxy.

    The exception goes on to the server, which answers 500 or, once a response
    has begun, closes the connection without ending it, so that the client sees
    what is missing. ``InterruptedRequestFilter`` drops the traceback the server
    logs with that.
    """

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        try:
            await self.app(scope, receive, send)
        except _INTERRUPTIONS as exc:
            if scope["type"] == "http":
                stopped = isinstance(exc, asyncio.CancelledError)
                logger.warning(
                    "%s: %s %s%s%s",
                    "cut off by the proxy's shutdown" if stopped else "backend stream interrupted",
                    scope["method"],
                    _raw_path(scope).decode("latin-1"),
                    answered_by.get(),
                    "" if stopped else f": {exc!r}",
                )
            raise


# What reaches the server when a request is cut short: the server's cancel at the
# end of a shutdown's grace period, and the end of a worker's connection within a
# response. Before the response, the latter is a 502.
_INTERRUPTIONS = (asyncio.CancelledError, httpx.TransportError)


class InterruptedRequestFilter(logging.Filter):
    """Drop what uvicorn logs about a request ``_NameInterruptedRequests`` has named."""

    def filter(self, record: logging.LogRecord) -> bool:
        if record.exc_info and isinstance(record.exc_info[1], _INTERRUPTIONS):
            return False
        return not str(record.msg).startswith("Cancel %s running task(s)")


def _is_websocket_handshake(headers: Headers) -> bool:
    connection = ",".join(headers.getlist("connection")).lower().split(",")
    return (
        "upgrade" in [token.strip() for token in connection]
        and headers.get("upgrade", "").lower() == "websocket"
    )


def _host_is_well_formed(host: str) -> bool:
    """Whether ``host`` is a host name or address with an optional port in 0-65535."""
    try:
        _ = urlsplit(f"//{host}").port
    except ValueError:
        return False
    return True


def _listening_port(scope: Scope) -> int:
    """The port of the socket the request arrived on, never one the client named.

    ``server`` is absent, or ``(path, None)``, for a Unix socket; the scheme's
    default port stands in then.
    """
    server = scope.get("server")
    port: int | None = server[1] if server else None
    return port or (443 if scope.get("scheme") == "https" else 80)


def _has_dot_segment(path: str) -> bool:
    """Whether the decoded ``path`` has a ``.`` or ``..`` segment.

    URL normalization (httpx's included) removes such segments, so a request
    matched on ``/orders/..`` would reach the worker as something outside
    ``/orders``. Checking the fully decoded path also covers ``%2e`` and
    ``%2F``-joined forms.
    """
    return any(segment in (".", "..") for segment in path.split("/"))


def _upstream_url(backend: str, raw_path: bytes, query: bytes) -> httpx.URL:
    """The backend URL with the client's raw path and query as components.

    Built from components rather than concatenated text, so no request-target
    can change the scheme, host or port; the check below enforces that.
    """
    base = httpx.URL(backend)
    raw = base.raw_path.rstrip(b"/") + raw_path
    if query:
        raw += b"?" + query
    url = base.copy_with(raw_path=raw)
    if (url.scheme, url.host, url.port) != (base.scheme, base.host, base.port):
        raise httpx.InvalidURL(f"upstream URL left backend {backend}")
    return url


def _port(url: str) -> int:
    base = httpx.URL(url)
    return base.port or (443 if base.scheme == "https" else 80)


def _backend_pools(rules: list[RoutingRule], limit: int) -> dict[str, httpx.AsyncHTTPTransport]:
    """One transport, and so one connection pool of ``limit``, per backend URL.

    A pool holding more than ``_MAX_IDLE_CONNECTIONS`` connections closes each one
    whose response has finished, rather than keep it for reuse, and an idle one is
    closed after ``_KEEPALIVE_EXPIRY``.

    Every pool shares one TLS context: building one per transport loads the CA
    bundle each time, about 0.1 s per backend.
    """
    tls = httpx.create_ssl_context()
    limits = httpx.Limits(
        max_connections=limit,
        max_keepalive_connections=min(limit, _MAX_IDLE_CONNECTIONS),
        keepalive_expiry=_KEEPALIVE_EXPIRY,
    )
    return {
        url: httpx.AsyncHTTPTransport(verify=tls, limits=limits)
        for url in {url for rule in rules for url in rule.backend_urls}
    }


async def _until_disconnected(receive: Receive) -> None:
    while (await receive())["type"] != "http.disconnect":
        pass


async def _send_unless_disconnected(
    client: Any, request: httpx.Request, receive: Receive
) -> httpx.Response | None:
    """Send ``request`` upstream, or give it up once the proxy's own client leaves.

    Returns ``None`` when the client disconnected first. The upstream request
    is cancelled then, which closes its connection and returns it to the pool:
    otherwise every client that gave up on a backend that never answers would
    leave a connection held for as long as that backend stays silent. Called
    only once the request body has been read, so ``receive`` has nothing left
    to deliver but the disconnect.
    """
    sending = asyncio.ensure_future(client.send(request, stream=True, follow_redirects=False))
    leaving = asyncio.ensure_future(_until_disconnected(receive))
    try:
        done, _ = await asyncio.wait((sending, leaving), return_when=asyncio.FIRST_COMPLETED)
    except BaseException:
        sending.cancel()
        leaving.cancel()
        raise
    leaving.cancel()
    if sending in done:
        response: httpx.Response = sending.result()
        return response
    sending.cancel()
    # The cancelled send closes its connection before this request ends.
    await asyncio.wait((sending,))
    if not sending.cancelled() and sending.exception() is None:
        # It answered just as the client left.
        await sending.result().aclose()
    return None


def _answers_for(
    resp: httpx.Response, deployment_token: str, nonce: str, module: str, port: int
) -> bool:
    """Whether a worker ``/health`` response proves this deployment's token.

    The proof must be the HMAC this proxy computes itself for the ``nonce`` it
    just sent, the ``module`` the backend serves and the ``port`` it dialed, so
    an answer lifted from another worker, module, port or probe does not match.
    """
    try:
        proof = resp.json().get("proof")
    except (ValueError, AttributeError, RecursionError):
        return False
    expected = identity_proof(deployment_token, nonce, module, port)
    return isinstance(proof, str) and hmac.compare_digest(
        proof.encode("utf-8"), expected.encode("utf-8")
    )


def _has_instance_in(worker: str, instances: frozenset[str]) -> bool:
    """Whether any instance of ``worker`` is among ``instances``, a set the supervisor gave.

    Only consulted once the live probe or connection to every replica has
    failed, so an abandoned or starting instance never masks a healthy one.
    """
    return any(name == worker or name.startswith(f"{worker}-") for name in instances)


async def _safe_stream(resp: Any) -> AsyncIterator[bytes]:
    """Stream the upstream body; abort rather than fake a complete response.

    Once headers are sent the status code can't change, so a worker dying
    mid-stream can't become a 502 — but ending the stream "cleanly" here
    would let the client believe it received a complete, successful 200 when
    bytes are silently missing. The error aborts the ASGI response instead
    (the connection drops without a valid terminator), which is the only way
    an HTTP client can detect the truncation.

    Closes ``resp`` itself (not via a background task) — the
    exception unwinds straight out of StreamingResponse.__call__, which only
    runs its background task after the body iterator finishes normally.
    """
    try:
        async for chunk in resp.aiter_raw():
            yield chunk
    finally:
        await resp.aclose()


__all__ = [
    "RoutingRule",
    "create_proxy_app",
]
