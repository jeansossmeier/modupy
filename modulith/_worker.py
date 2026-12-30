"""Per-module worker: a FastAPI app containing only one module's surface.

Used by uvicorn in process-per-module mode. The supervisor spawns one
of these per module; uvicorn calls create_app() to get the ASGI app. With
``own_process`` configured, the modules it does not name share one worker,
which hosts each of them the way a one-module worker hosts its module.

Invoked as:
    uvicorn modulith._worker:create_app --factory \
        --host 127.0.0.1 --port 9001

with MODULITH_MODULE / MODULITH_APP_PACKAGE in the worker's environment.

Critical correctness: the worker imports the modules it hosts (plus the
contracts module) and never walks the other modules. This is what gives each
worker its own GIL — it has its own process, its own import graph, its own
event loop, its own memory. A sibling module a hosted module imports through
its public API is imported too, but the listeners registered while importing
it are ignored here (``Runtime.host_module``): the worker subscribes to,
dispatches and persists outbox records only for its hosted modules' listeners
and for listeners registered outside any module import, such as plugins'.
Each sibling listener runs in its owner's worker.

Cross-module events flow through the broker, not in-memory dispatch. This
factory wires BOTH halves: the runtime routes cross-module *publishes* to the
broker, and the worker's lifespan starts a ``BrokerConsumer`` (see
``modulith._consumer``) per hosted module that *subscribes* to that module's
consumed-event streams, deserializes each message via its ``event_type``
header, and dispatches it to that module's local listeners. A module's
consumer is skipped in single topology, when no broker is registered, or when
the module consumes nothing; a worker with no consumer serves HTTP only. SHM
is the exception: it starts a task-free consumer once to remove subscriptions
left by an earlier deployment.
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import importlib
import importlib.util
import json
import logging
import os
import re
import signal
import sys
from collections.abc import AsyncIterator, Iterable, Iterator
from contextlib import asynccontextmanager, contextmanager
from types import ModuleType
from typing import TYPE_CHECKING, Any
from uuid import uuid4

from .config import ConfigurationError, _mute_broker_default_announcements, broker_name_advice

if TYPE_CHECKING:
    from fastapi import FastAPI
    from starlette.types import Message, Receive, Scope, Send

    from .config import Configuration
    from .runtime import Runtime

logger = logging.getLogger("modulith.worker")

NONCE_HEADER = "x-modulith-nonce"

# The proxy reads at most ``_MAX_HEALTH_BODY_BYTES`` (modulith/proxy.py) of a
# worker's /health answer and takes a longer one for another deployment's, so a
# consumer's error text must not be able to push the body past that.
MAX_HEALTH_DETAIL_CHARS = 1024

# Worst first; a status a consumer invents counts as the worst.
_HEALTH_SEVERITY = {
    status: rank
    for rank, status in enumerate(("failed", "stopped", "starting", "unknown", "degraded", "ready"))
}


def module_router(module: object) -> Any | None:
    """The ``router`` a module package serves, or ``None``.

    Python sets every imported submodule as an attribute of its package, so
    ``orders/router.py`` shows up as ``orders.router`` when the package does not
    re-export the ``APIRouter`` in it. That is no router.
    """
    router = getattr(module, "router", None)
    return None if isinstance(router, ModuleType) else router


def unexported_router_hint(module: ModuleType) -> str:
    """How to serve a ``router.py`` that ``module`` does not re-export from, else ``""``."""
    router = getattr(module, "router", None)
    if not isinstance(router, ModuleType):
        return ""
    return (
        f"{module.__name__}.router is a submodule, not an APIRouter: add "
        f"'from {router.__name__} import router as router' to "
        f"{module.__name__.replace('.', '/')}/__init__.py"
    )


def identity_proof(token: str, nonce: str, module: str, port: int) -> str:
    """HMAC-SHA256, keyed by the deployment token, over a challenge nonce, the
    answering module and the port the challenge arrived on. The proxy computes the
    same value for the backend it probed and accepts only that."""
    message = f"{nonce}\n{module}\n{port}".encode()
    return hmac.new(token.encode("utf-8"), message, hashlib.sha256).hexdigest()


def health_identity(
    module: str, token: str | None, nonce: str | None, server: Any
) -> dict[str, str]:
    """The identity fields of a worker's ``/health`` answer.

    ``server`` is the ASGI scope's ``server`` entry, the address of the socket the
    request arrived on. It is the only source of the port: a header would let a
    process that relays a challenge to another worker choose the port it is
    proven for. The token never appears in the answer, only a proof of it, and
    only when the caller sent a nonce.
    """
    identity = {"module": module}
    if token and nonce and server and isinstance(server[1], int):
        identity["proof"] = identity_proof(token, nonce, module, server[1])
    return identity


# The request target of the supervisor's liveness poll, which polls every few
# seconds, so its access lines are dropped rather than logged.
LIVENESS_PROBE_TARGET = "/health?liveness"


class AccessLogQueryFilter(logging.Filter):
    """Cut the query string out of the request target in uvicorn's access lines.

    uvicorn logs ``'%s - "%s %s HTTP/%s" %d'`` with the client, method, request
    target, HTTP version and status as arguments, and its ``AccessFormatter``
    unpacks all five, so only the target is replaced and the tuple keeps its
    shape. The target is percent-encoded, which makes the first ``?`` in it the
    start of the query. The line of a ``LIVENESS_PROBE_TARGET`` request is
    dropped. A record of any other shape passes through untouched.
    """

    def filter(self, record: logging.LogRecord) -> bool:
        args = record.args
        if isinstance(args, tuple) and len(args) == 5 and isinstance(args[2], str):
            if args[2] == LIVENESS_PROBE_TARGET:
                return False
            record.args = (*args[:2], args[2].partition("?")[0], *args[3:])
        return True


class LogTargetQueryFilter(logging.Filter):
    """Cut the query string out of the request target a log record carries as an argument.

    A record is picked by the start of its message template, and its target is
    the argument at ``target_index``: a ``str``, or an object whose ``str()`` is
    the target, such as httpx's ``URL``. A record with another template passes
    through untouched.
    """

    def __init__(self, message_prefix: str, target_index: int) -> None:
        super().__init__()
        self.message_prefix = message_prefix
        self.target_index = target_index

    def filter(self, record: logging.LogRecord) -> bool:
        args = record.args
        if (
            isinstance(record.msg, str)
            and record.msg.startswith(self.message_prefix)
            and isinstance(args, tuple)
            and self.target_index < len(args)
        ):
            target = str(args[self.target_index]).partition("?")[0]
            record.args = (*args[: self.target_index], target, *args[self.target_index + 1 :])
        return True


class DebugFilter(logging.Filter):
    """Take the INFO records whose message template matches ``pattern`` down to DEBUG.

    A higher level for the logger instead would also silence what an application
    logs through it, which is common for ``uvicorn.error``.
    """

    def __init__(self, pattern: str = "") -> None:
        super().__init__()
        self.pattern = re.compile(pattern)

    def filter(self, record: logging.LogRecord) -> bool:
        if record.levelno != logging.INFO or not self.pattern.match(str(record.msg)):
            return True
        record.levelno, record.levelname = logging.DEBUG, logging.getLevelName(logging.DEBUG)
        return logging.getLogger(record.name).isEnabledFor(logging.DEBUG)


def install_filter_once(logger_name: str, new_filter: logging.Filter) -> None:
    """Add the filter to the named logger unless it already has one of that class."""
    target = logging.getLogger(logger_name)
    if not any(type(f) is type(new_filter) for f in target.filters):
        target.addFilter(new_filter)


# uvicorn's WebSocket protocols (all three it ships) log a handshake on
# ``uvicorn.error`` as ``'%s - "WebSocket %s" [accepted]'``, ``... 403`` or
# ``... %d``, with the client and the request target as the first two arguments.
_WEBSOCKET_LINE = '%s - "WebSocket %s"'


def install_access_log_filter() -> None:
    """Keep query strings out of uvicorn's request lines, once per process.

    HTTP access lines go to ``uvicorn.access`` and WebSocket handshake lines to
    ``uvicorn.error``. Both halves of process-per-module mode call this:
    ``create_app`` for each worker, however it was launched, and the supervisor
    for the proxy's server.
    """
    install_filter_once("uvicorn.access", AccessLogQueryFilter())
    install_filter_once("uvicorn.error", LogTargetQueryFilter(_WEBSOCKET_LINE, 1))


# What httpx logs for each request it sends: method, URL, HTTP version, status
# and reason phrase.
_HTTPX_REQUEST_LINE = 'HTTP Request: %s %s "%s %d %s"'


def quiet_httpx() -> None:
    """Log the requests httpx sends only when debugging, without their query strings.

    httpx logs each one at INFO. A level the application gave the ``httpx``
    logger stays.
    """
    install_filter_once("httpx", LogTargetQueryFilter(_HTTPX_REQUEST_LINE, 1))
    httpx_logger = logging.getLogger("httpx")
    if httpx_logger.level == logging.NOTSET and logging.getLogger().level > logging.DEBUG:
        httpx_logger.setLevel(logging.WARNING)


def _name_levels_in_unhandled_logs() -> None:
    """Start each record that reaches no handler, which Python prints bare, with
    its level, which the supervisor reads off the line."""
    from uvicorn.logging import DefaultFormatter

    if logging.lastResort is not None:
        logging.lastResort.setFormatter(
            DefaultFormatter("%(levelprefix)s %(name)s: %(message)s", use_colors=False)
        )


def _apply_server_log_level() -> None:
    """Show the application's and modulith's records at uvicorn's log level.

    uvicorn sets up only its own loggers, so without this a worker drops
    everything below WARNING whatever ``--log-level`` says. An application that
    gave the root logger a handler keeps its own setup, and one that does so
    later replaces this one.
    """
    root = logging.getLogger()
    if root.handlers or logging.lastResort is None:
        return
    level = logging.getLogger("uvicorn.error").getEffectiveLevel()
    root.setLevel(level)
    logging.lastResort.setLevel(level)
    quiet_httpx()


# What uvicorn logs on every start and stop. Its lines that explain a delay or
# an early end, such as the one about open connections, are not among them.
_UVICORN_LIFECYCLE = (
    r"(Started|Finished) server process \[|Uvicorn running on "
    r"|(Shutting down|Waiting for application (startup|shutdown)\."
    r"|Application (startup|shutdown) complete\.)$"
)


def quiet_uvicorn_lifecycle() -> None:
    """Take uvicorn's start and stop lines down to DEBUG, once per process.

    For the processes of one deployment, where the supervisor says once for all
    of them that they are up or gone.
    """
    install_filter_once("uvicorn.error", DebugFilter(_UVICORN_LIFECYCLE))


def _quiet_consumer_starts() -> None:
    """Take the line each broker's consumer logs when it starts down to DEBUG."""
    for name in ("modulith.consumer", "modulith.adapters.db", "modulith.adapters.shm"):
        install_filter_once(name, DebugFilter(r"(%s )?consumer %r \(group %r\) subscribed to %d "))


# How long a worker whose supervisor died gets to finish the shutdown the
# parent-death SIGTERM started before it exits hard: what the supervisor's own
# stop() waits by default before it SIGKILLs a worker.
_ORPHAN_GRACE_SECONDS = 30.0
_PARENT_POLL_SECONDS = 1.0


def _start_parent_watchdog() -> None:
    """Exit this worker once the supervisor that spawned it has died.

    On Linux the supervisor's death sends the worker a SIGTERM, but a worker
    whose event loop is blocked never acts on it, and other platforms send
    nothing; the orphan would keep its port, so the next supervisor's worker
    could not bind it. A daemon thread watches ``os.getppid()`` instead: once
    it no longer names the supervisor, the thread sends this process the
    SIGTERM itself, waits ``_ORPHAN_GRACE_SECONDS`` for the worker to exit on
    its own, then ends the process with ``os._exit``. It works wherever an
    orphan is reparented
    (Linux, macOS), not on Windows. It starts only in the supervisor's own
    child, the process ``MODULITH_SUPERVISOR_PID`` names as parent, so a worker
    that a Kubernetes manifest, a Dockerfile or a test starts never watches
    its parent.
    """
    import threading
    import time

    supervisor_pid = os.environ.get("MODULITH_SUPERVISOR_PID", "")
    if not supervisor_pid.isdigit() or int(supervisor_pid) != os.getppid():
        return

    def watch() -> None:
        while os.getppid() == int(supervisor_pid):
            time.sleep(_PARENT_POLL_SECONDS)
        os.kill(os.getpid(), signal.SIGTERM)
        time.sleep(_ORPHAN_GRACE_SECONDS)
        logger.error(
            "worker %s outlived its supervisor (pid %s) by %gs; exiting",
            os.environ.get("MODULITH_MODULE"),
            supervisor_pid,
            _ORPHAN_GRACE_SECONDS,
        )
        os._exit(1)

    threading.Thread(target=watch, name="modulith-parent-watchdog", daemon=True).start()


class _WorkerConfigurationError(ConfigurationError, RuntimeError, SystemExit):
    """A mistake in the settings that keeps the worker from starting.

    As a SystemExit it ends the server that called the factory with this one
    line and exit code 1, where any other exception prints the server's whole
    call stack. A test that builds the app still catches a ConfigurationError.
    """

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.code = f"ERROR:    {message}"


@contextmanager
def _mistakes_in_one_line() -> Iterator[None]:
    """For the steps that read settings, never for an import of the application's:
    an error its own code raises keeps the traceback that names the file."""
    from ._bootstrap_failure import bootstrap_failure

    try:
        yield
    except Exception as exc:
        message = bootstrap_failure(exc)
        if message is None:
            raise
        raise _WorkerConfigurationError(message) from exc


def _import_named(dotted: str, variable: str) -> ModuleType:
    """Import the module that ``variable`` names, blaming the variable when there is none."""
    try:
        return importlib.import_module(dotted)
    except ModuleNotFoundError as exc:
        if exc.name is None or not f"{dotted}.".startswith(f"{exc.name}."):
            raise  # something the module itself imports
        raise _WorkerConfigurationError(
            f"{variable}={os.environ.get(variable)!r}: there is no module {dotted!r}. Check "
            "the name, and that the application is installed or in the working directory"
        ) from exc


def _verify_hosted_manifests(rt: Runtime, packages: list[str]) -> None:
    """Bootstrap ran before these imports. Check what each consumer can dispatch."""
    from .manifest import get_manifest, verify_manifest

    if rt.config is None or not rt.config.verify_manifests:
        return
    bus = rt.event_bus
    assert bus is not None  # bootstrapped
    registered = rt.manifest_listeners(bus)
    errors = []
    for package in packages:
        manifest = get_manifest(package)
        if manifest is None:
            continue
        errors.extend(verify_manifest(manifest, registered.get(package, ())))
    if errors:
        raise ConfigurationError("Manifest verification failed: " + "; ".join(errors))


def _bootstrap_worker(app_package: str) -> None:
    """Apply the worker's configuration before loading any hosted module."""
    from . import bootstrap, configure

    # Import first so the worker settings win over any package overrides.
    _import_named(app_package, "MODULITH_APP_PACKAGE")
    with _mistakes_in_one_line():
        configure(package=app_package, auto_discover=False, topology="processes")
        bootstrap()


def _load_worker_modules(
    app_package: str, names: list[str], remote_event_types: list[str] | None = None
) -> list[ModuleType]:
    """Load just the hosted modules, in the same order for workers and extraction."""
    from . import ModuleInfo
    from .runtime import _after_module_load, _runtime

    assert _runtime.config is not None  # bootstrapped with auto_discover=False
    contracts = _runtime.config.contracts_module
    contract_package = f"{app_package}.{contracts}"
    packages = [f"{app_package}.{name}" for name in names]
    _runtime.host_module(*packages, remote_event_types=remote_event_types)
    # Match discovery: an import shared by a manifest and a sibling's
    # initializer belongs to the first package that loads it. Preserve the
    # requested order for routing, hooks and the returned module list.
    loaded = {}
    # Discovery visits a contracts package in lexical order. A single-file
    # contracts module is loaded only on demand, so load it last if unused.
    spec = None if contract_package in sys.modules else importlib.util.find_spec(contract_package)
    load_contracts = spec is not None and spec.submodule_search_locations is not None
    for package in sorted(packages):
        if load_contracts and contract_package < package:
            _import_contracts(app_package, contracts)
            load_contracts = False
        loaded[package] = _import_named(package, "MODULITH_MODULE")
        _import_manifest(package)
    if contract_package not in sys.modules:
        _import_contracts(app_package, contracts)
    with _mistakes_in_one_line():
        _verify_hosted_manifests(_runtime, packages)
    # With discovery off, bootstrap did not fire these hooks. As in discovery,
    # each hook sees all listeners and event types, after manifest verification.
    if _runtime.plugin_manager is not None:
        for name, package in zip(names, packages, strict=True):
            _after_module_load(_runtime.plugin_manager, ModuleInfo(name=name, package=package))
    return [loaded[package] for package in packages]


def create_app() -> FastAPI:
    """Build a FastAPI app exposing only this worker's module.

    Called by uvicorn via ``--factory``. Reads configuration from env vars so
    each worker process has its own context:

      * ``MODULITH_MODULE``       — the module this worker hosts, or the
        modules it hosts together, comma-separated (required)
      * ``MODULITH_APP_PACKAGE``  — the application package (required)
      * ``MODULITH_EVENT_CONSUMERS`` — the modules of the application and which
        of them consume each event type, as JSON, which ``modulith run`` sets
        for every worker. The worker then keeps an event that only its own
        modules consume in memory, unless the broker names a subscriber
        outside the application (see ``_follow_outside_subscribers``)
      * ``MODULITH_REMOTE_EVENT_TYPES`` — the event types, fully qualified and
        comma-separated, that something outside this worker consumes, for a
        worker started by hand. With neither variable the worker sends every
        event it publishes to the broker (see ``Runtime.host_module``)

    Configures modulith with ``auto_discover=False`` so bootstrap imports no
    modules, then selectively imports the contracts module (shared event types,
    if present) and this worker's module. Siblings that module imports may be
    imported with it, but their listeners are ignored in this worker. Mounts
    the module's ``router`` under
    ``/<module>`` and adds a ``/health`` endpoint; a module that exposes no
    ``router`` still starts (listener-only workers are legitimate) but says so,
    because otherwise its 404s have no explanation anywhere: at INFO when the
    module has listeners, at WARNING when it has none, and at DEBUG under a
    supervisor, which has said it for every module.

    A setting that keeps the worker from starting is one line and exit 1; an
    error the application's own code raises keeps its traceback.

    The OpenAPI schema and doc UIs are served under the module prefix too
    (``/<module>/openapi.json``, ``/<module>/docs``, ``/<module>/redoc``), which
    is what makes them reachable through the reverse proxy on the public port.
    A worker hosting several modules mounts each one's ``router`` under its own
    prefix and serves one schema for all of them under the first module's
    prefix. It runs one consumer per module, in that module's own consumer
    group, and its ``/health`` is ready only while every consumer is.

    It also calls ``install_access_log_filter``, so a worker's access lines and
    WebSocket handshake lines never carry a query string, whoever launched
    uvicorn: the supervisor, a Kubernetes manifest or the Dockerfile
    ``modulith extract`` writes.

    Logs reach stderr at uvicorn's ``--log-level``, each line starting with its
    level, unless the application configures the root logger itself.
    """
    module_name = os.environ.get("MODULITH_MODULE")
    app_package = os.environ.get("MODULITH_APP_PACKAGE")
    if not module_name or not app_package:
        raise _WorkerConfigurationError(
            "process-per-module worker requires the MODULITH_MODULE and "
            "MODULITH_APP_PACKAGE environment variables to be set"
        )
    names = list(dict.fromkeys(name.strip() for name in module_name.split(",")))
    if not all(names):
        raise _WorkerConfigurationError(
            f"MODULITH_MODULE={module_name!r} names an empty module: expected a "
            "module name, or module names separated by commas"
        )
    module_name = ",".join(names)

    install_access_log_filter()
    _name_levels_in_unhandled_logs()
    _start_parent_watchdog()
    supervised = bool(os.environ.get("MODULITH_SUPERVISOR_PID"))
    if supervised:
        # The command that started it and the proxy's access line have said all this.
        _mute_broker_default_announcements()
        quiet_uvicorn_lifecycle()
        _quiet_consumer_starts()
        install_filter_once("uvicorn.access", DebugFilter())

    try:
        from fastapi import FastAPI, Request
        from fastapi.responses import JSONResponse
    except ModuleNotFoundError as exc:
        raise _WorkerConfigurationError(
            f"a worker needs {exc.name}, which is not installed. Run: pip install 'modupy[fastapi]'"
        ) from None

    from ._shutdown import DEFAULT_STOP_TIMEOUT_S, cancel_and_wait
    from .builtin import outbox
    from .protocols import HealthAwareConsumer
    from .runtime import _runtime

    _bootstrap_worker(app_package)

    known = json.loads(os.environ.get("MODULITH_EVENT_CONSUMERS") or "null")
    remote = os.environ.get("MODULITH_REMOTE_EVENT_TYPES")
    remote_event_types: list[str] | None = None
    if known is not None:
        remote_event_types = [t for t, users in known["consumers"].items() if set(users) - {*names}]
    elif remote is not None:
        remote_event_types = [t for t in remote.split(",") if t]
    modules = _load_worker_modules(app_package, names, remote_event_types)
    # After everything of the application's that may configure logging.
    _apply_server_log_level()
    if known is not None:
        _report_unlisted_listeners(app_package, names, known["consumers"])
    with _mistakes_in_one_line():
        _runtime.bind_configured_outbox()
        _require_outbox_store()
    instance = uuid4().hex

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        # Startup: subscribe to this module's consumed-event streams so
        # cross-process events actually get delivered (the consumer half of the
        # process-per-module topology). Teardown: stop the consumer and release
        # the runtime's broker connections so the worker doesn't leak its client.
        #
        # Startup runs INSIDE the guarded region: building or starting the
        # consumer can fail (broker unreachable, group creation denied, bad
        # credentials), and outside the try that failure would skip the
        # finally, leaking every broker client the runtime already registered.
        # stop() before a successful start() is safe by the Consumer protocol.
        consumers: list[Any] = []
        owners: list[str] = []
        follower: asyncio.Task[None] | None = None
        _app.state.consumers = consumers
        _app.state.consumer_modules = owners
        _app.state.legacy_health_warning_emitted = False
        _app.state.logged_cut_detail = None
        try:
            # Before the consumers: a listener that handles their backlog
            # publishes at once.
            follower, caveat = await _follow_outside_subscribers(
                names, known["modules"] if known else names
            )
            for name in names:
                consumer = _build_consumer(name, f"{name}:{instance}")
                if consumer is not None:
                    consumers.append(consumer)
                    owners.append(name)
                    await _start_consumer(consumer, name)
            if caveat:
                logger.warning("%s", caveat)
            outbox.start()
            yield
        finally:
            # consumer.stop() and _runtime.shutdown() must both be attempted
            # regardless of each other's outcome — otherwise a stop() failure
            # skips shutdown() entirely, leaking every broker connection the
            # runtime registered on every ordinary stop-time error.
            # The consumers stop together: one after another, a worker hosting
            # several modules could outlast the supervisor's kill deadline.
            stops = [consumer.stop() for consumer in consumers]
            if follower is not None:
                stops.append(
                    cancel_and_wait(
                        follower,
                        timeout_s=DEFAULT_STOP_TIMEOUT_S,
                        logger=logger,
                        what="the check for subscribers outside the application",
                    )
                )
            consumer_error: BaseException | None = None
            try:
                results = await asyncio.gather(*stops, return_exceptions=True)
                consumer_error = next((r for r in results if isinstance(r, BaseException)), None)
            except BaseException as exc:
                consumer_error = exc
            _app.state.consumers = []
            _app.state.consumer_modules = []
            try:
                await _runtime.shutdown()
            except BaseException as shutdown_error:
                if consumer_error is not None:
                    if isinstance(consumer_error, Exception) and isinstance(
                        shutdown_error, Exception
                    ):
                        raise ExceptionGroup(
                            "worker teardown failed: consumer.stop() and "
                            "runtime.shutdown() both failed",
                            [consumer_error, shutdown_error],
                        ) from None
                    # Prefer propagating BaseException (e.g. CancelledError).
                    raise (
                        consumer_error
                        if not isinstance(consumer_error, Exception)
                        else shutdown_error
                    ) from None
                raise
            if consumer_error is not None:
                raise consumer_error

    class WorkerApp(FastAPI):
        """Logs an exception raised after a complete response instead of raising it.

        A route's unhandled exception reaches the server after Starlette's 500
        went out, and a background task's after its route's own response.
        uvicorn then closes the connection unannounced, while the supervisor's
        proxy may already have given it to another client's request.
        """

        async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
            complete = False

            async def watch(message: Message) -> None:
                nonlocal complete
                await send(message)
                complete = message["type"] == "http.response.body" and not message.get("more_body")

            try:
                await super().__call__(scope, receive, watch)
            except Exception:
                if not complete:
                    raise
                # uvicorn's own line for an exception that reaches it.
                logging.getLogger("uvicorn.error").exception("Exception in ASGI application\n")

    # Docs are registered below, before the module's router, and under the
    # module prefix — see the comment on that block.
    app = WorkerApp(
        title=f"modulith-{module_name}",
        lifespan=lifespan,
        openapi_url=None,
        docs_url=None,
        redoc_url=None,
    )
    _report_a_failed_start_in_one_line(app)

    # /health proves this worker's deployment to the supervisor's proxy, which
    # sends a fresh nonce with each probe; see ``health_identity``.
    deployment_token = os.environ.get("MODULITH_DEPLOYMENT_TOKEN")

    # Registered BEFORE include_router: Starlette matches in registration
    # order, and the proxy's identity check reads this route, so a module named
    # "health" with a root route must not be able to answer it instead.
    async def health(request: Request) -> Any:
        identity = health_identity(
            module_name,
            deployment_token,
            request.headers.get(NONCE_HEADER),
            request.scope.get("server"),
        )
        consumers = getattr(app.state, "consumers", [])
        if not consumers:
            return {"status": "ok", **identity}
        if not all(isinstance(consumer, HealthAwareConsumer) for consumer in consumers):
            warning = "consumer does not expose health"
            if not app.state.legacy_health_warning_emitted:
                logger.warning("worker %r readiness is unknown: %s", module_name, warning)
                app.state.legacy_health_warning_emitted = True
            return {"status": "unknown", **identity, "warning": warning}

        # A shared worker reports its worst consumer and names that module.
        owner, snapshot = min(
            zip(app.state.consumer_modules, (c.health() for c in consumers), strict=True),
            key=lambda pair: (pair[1].ready, _HEALTH_SEVERITY.get(pair[1].status, -1)),
        )
        response: dict[str, Any] = {
            "status": snapshot.status,
            **identity,
            "ready": snapshot.ready,
        }
        detail = snapshot.detail
        if len(consumers) > 1 and (detail is not None or snapshot.status != "ready"):
            detail = f"{owner}: {detail or snapshot.status}"
        if detail is not None:
            if len(detail) > MAX_HEALTH_DETAIL_CHARS:
                # A failed consumer reports the same text on every poll.
                if app.state.logged_cut_detail != detail:
                    app.state.logged_cut_detail = detail
                    logger.warning(
                        "worker %r /health cut the consumer's detail from %d to %d "
                        "characters; full text: %s",
                        module_name,
                        len(detail),
                        MAX_HEALTH_DETAIL_CHARS,
                        detail,
                    )
                detail = detail[: MAX_HEALTH_DETAIL_CHARS - 3] + "..."
            response["detail"] = detail
        if snapshot.ready:
            return response
        return JSONResponse(status_code=503, content=response)

    # This module's ``from __future__ import annotations`` leaves the annotation
    # a string that FastAPI cannot resolve against the function-local import, so
    # it would read ``request`` as a query parameter and answer 422.
    health.__annotations__["request"] = Request
    app.get("/health")(health)
    _mount_worker_routers(names, modules, app=app, supervised=supervised)
    logger.debug("worker app built for module %r (package %r)", module_name, app_package)
    return app


def _mount_worker_routers(
    names: list[str],
    modules: list[ModuleType],
    *,
    app: FastAPI | None = None,
    supervised: bool = False,
) -> None:
    """Mount the same routes during extraction, without starting a worker or its lifespan."""
    routers = [module_router(module) for module in modules]
    if app is None:
        if all(router is None for router in routers):
            return  # listener-only extraction needs no FastAPI installation
        from fastapi import FastAPI

        app = FastAPI(openapi_url=None, docs_url=None, redoc_url=None)
    from starlette.routing import Match

    # Docs live UNDER the module prefix. The supervisor's reverse proxy
    # forwards /<module>/* to this worker verbatim and nothing else, so
    # FastAPI's defaults (/docs, /openapi.json, /redoc) are unreachable from
    # the public port. swagger_ui_oauth2_redirect_url has to be set too: it
    # defaults to the literal "/docs/oauth2-redirect" and does not follow
    # docs_url, so leaving it alone would hand the Swagger UI an OAuth2
    # redirect URI outside this worker's prefix.
    #
    # Registered BEFORE include_router: Starlette matches routes in
    # registration order, so a top-level path-parameter route such as
    # GET /{item_id} would otherwise capture /<module>/openapi.json and answer
    # 404 for it. A path the module defines EXACTLY is dropped again below, so
    # a module named "docs" (prefix /docs, doc UI at /docs/docs) or one exposing
    # its own /docs, /redoc or /openapi.json route keeps that route. FastAPI
    # registers its doc routes from setup(), which __init__ already called
    # while all three URLs were None — a no-op then, so this call registers
    # each of them exactly once.
    docs_prefix = names[0]
    app.openapi_url = f"/{docs_prefix}/openapi.json"
    app.docs_url = f"/{docs_prefix}/docs"
    app.redoc_url = f"/{docs_prefix}/redoc"
    app.swagger_ui_oauth2_redirect_url = f"/{docs_prefix}/docs/oauth2-redirect"
    app.setup()
    module_owned = {
        f"/{name}{route.path}"
        for name, router in zip(names, routers, strict=True)
        for route in getattr(router, "routes", ())
    }
    doc_paths = {
        app.openapi_url,
        app.docs_url,
        app.redoc_url,
        app.swagger_ui_oauth2_redirect_url,
    }
    superseded = module_owned & doc_paths
    app.router.routes[:] = [
        route for route in app.router.routes if getattr(route, "path", None) not in superseded
    ]

    for name, module, router in zip(names, modules, routers, strict=True):
        if router is not None:
            mounted = len(app.router.routes)
            app.include_router(router, prefix=f"/{name}")
            logger.debug("mounted router for module %r under /%s", name, name)
            # Asks each route whether it would answer GET /health, because FastAPI
            # may keep an included router as one wrapper route rather than
            # flattening its routes into app.routes.
            probe_scope = {
                "type": "http",
                "path": "/health",
                "root_path": "",
                "method": "GET",
                "headers": [],
                "query_string": b"",
            }
            for route in app.router.routes[mounted:]:
                if route.matches(probe_scope)[0] is Match.FULL:
                    logger.warning(
                        "module %r route GET /health is unreachable: the worker's own "
                        "/health answers that path first. Serve it from another path, "
                        "such as /health/.",
                        name,
                    )
        else:
            # A worker mounts nothing but each module package's `router`.
            # Without it the worker still boots and still reports healthy, so an
            # APIRouter defined in a submodule (orders/api.py) and never
            # re-exported turns into a 404 on every path under /<module> with
            # nothing to explain it. A module with listeners has a purpose
            # without a router, so only one without any is worth a WARNING. Under
            # a supervisor, _log_http_surface has said so for every module.
            package = module.__name__
            alone = logging.INFO if _listens(package) else logging.WARNING
            logger.log(
                logging.DEBUG if supervised else alone,
                "module %r exposes no 'router' attribute — this worker serves no "
                "HTTP routes, so every request to /%s/... returns 404. Expected "
                "for a listener-only module; otherwise %s.",
                name,
                name,
                unexported_router_hint(module)
                or f"re-export the APIRouter from {package} "
                "(e.g. 'from .api import router' in its __init__.py)",
            )


def consumer_group(module_name: str) -> str:
    """The broker consumer group a module's workers share."""
    return f"modulith-{module_name}"


def _listens(package: str) -> bool:
    """Whether the module ``package`` registered any listener."""
    from .runtime import _runtime

    bus = _runtime.event_bus
    assert bus is not None  # bootstrapped
    return any(
        _runtime._listener_owners.get(handler) == package
        for event_type in bus.registered_event_types()
        for handler in bus.listeners_for(event_type)
    )


def _report_unlisted_listeners(
    app_package: str, names: list[str], known: dict[str, list[str]]
) -> None:
    """Log the event types these modules listen to that ``known`` lacks them for.

    The supervisor builds the list once, when ``modulith run`` starts. A
    worker restarted since with new code can listen to an event another
    worker, going by that list, keeps in memory. A listener with no owning
    module counts for none, as in ``modulith._inspect``.
    """
    from .runtime import _runtime

    bus = _runtime.event_bus
    assert bus is not None  # bootstrapped
    for name in names:
        package = f"{app_package}.{name}"
        consumed = {
            f"{event_type.__module__}.{event_type.__qualname__}"
            for event_type in bus.registered_event_types()
            for handler in bus.listeners_for(event_type)
            if _runtime._listener_owners.get(handler) == package
        }
        missing = sorted(fqn for fqn in consumed if name not in known.get(fqn, ()))
        if missing:
            logger.error(
                "%s listens to %s, which it did not when modulith run started: its code "
                "changed since. A worker that listens to such an event too may keep it in "
                "memory, so this worker would never receive it; restart modulith run (or "
                "modulith dev).",
                package,
                ", ".join(missing),
            )


# How often a worker asks the broker who else subscribes to its in-memory events.
_SUBSCRIBER_POLL_SECONDS = 5.0


async def _follow_outside_subscribers(
    hosted: list[str], application: list[str]
) -> tuple[asyncio.Task[None] | None, str]:
    """Send on every event that a service outside this application subscribes to.

    A worker told which modules consume what keeps the events only its own
    modules consume in memory. A service extracted from the application, or
    one written apart from it, is in no such list; it shows in the broker, as
    a subscribed group that none of the event's listeners here accounts for: a
    listener of a module has that module's group, one of a plugin runs in every
    worker of the ``application``. This looks once before the worker serves,
    then keeps looking in the returned task. The text beside it, if any, is a
    WARNING for once the consumers started: a broker that nobody can reach
    fails their start, which says all there is to say.

    A broker that refuses the first look cannot rule such a service out, so the
    worker sends every event. One without ``subscriber_groups`` belongs to a
    plugin whose consumer may not skip the copies this worker sent, and a
    listener here would handle each event twice. A worker that hosts one module
    then keeps every event it listens to itself.
    """
    from ._error_text import error_text
    from .runtime import _runtime

    cfg, registry = _runtime.config, _runtime.broker_registry
    assert cfg is not None and registry is not None  # bootstrapped
    if cfg.broker not in registry.schemes():
        return None, ""  # _build_consumer refuses it, if the worker listens to anything
    broker: Any = registry.get(cfg.broker)
    followed = hasattr(broker, "subscriber_groups")
    if not followed and len(hosted) == 1:
        _runtime.keep_events_in_memory()
    kept = _runtime.in_memory_event_types()
    if not kept:
        return None, ""
    if not followed:
        return None, (
            f"this worker keeps {', '.join(sorted(kept))} in memory, because it listens to that "
            f"itself and the {cfg.broker!r} broker cannot say who else does, so a listener in "
            "another process may miss it. Mark such an event @externalized, or have the broker's "
            "plugin implement subscriber_groups() and skip, in its consumer, the copies whose "
            "publisher_module header names the consumer's own module (docs/COOKBOOK.md, section "
            "11)."
        )

    async def look() -> None:
        kept = _runtime.in_memory_event_types()
        subscribers = await broker.subscriber_groups(list(kept))
        for event_type, owners in sorted(kept.items()):
            modules = application if None in owners else {o.rpartition(".")[2] for o in owners if o}
            known = {consumer_group(module) for module in modules}
            if outside := sorted(set(subscribers.get(event_type, ())) - known):
                _runtime.add_remote_event_types([event_type])
                logger.info(
                    "%s now goes to the broker too: %s subscribes to it there, and no module of "
                    "this application with that name listens to it",
                    event_type,
                    ", ".join(outside),
                )

    try:
        await look()
    except Exception as exc:
        _runtime.forget_remote_event_types()
        return None, (
            f"this worker sends every event it publishes to the {cfg.broker} broker, even those "
            "only its own modules consume: it cannot read who subscribes to them there "
            f"({error_text(exc).splitlines()[0]})"
        )

    async def keep_looking() -> None:
        failing = False
        while True:
            await asyncio.sleep(_SUBSCRIBER_POLL_SECONDS)
            try:
                await look()
                failing = False
            except Exception as exc:
                if not failing:
                    logger.warning(
                        "cannot read who subscribes to this worker's events on the %s broker "
                        "(%s: %s); a service that starts listening to one now misses it "
                        "until this succeeds",
                        cfg.broker,
                        type(exc).__name__,
                        exc,
                    )
                failing = True

    return asyncio.create_task(keep_looking()), ""


class _BrokerUnusable(RuntimeError):
    """The consumer's broker store cannot be used; the message is the whole report."""


async def _start_consumer(consumer: Any, module_name: str) -> None:
    from ._error_text import store_failure
    from .runtime import _runtime

    try:
        await consumer.start()
    except Exception as exc:
        assert _runtime.config is not None
        broker = getattr(consumer, "_broker", None)
        unusable = store_failure(_runtime.config.broker, broker, exc)
        if unusable is None:
            raise
        logger.debug("the consumer of module %r could not start", module_name, exc_info=exc)
        raise _BrokerUnusable(unusable) from None


def _report_a_failed_start_in_one_line(app: FastAPI) -> None:
    """Starlette hands the server a whole traceback when startup fails, which
    buries the reason a wrong password or a stopped server gives."""
    serve_lifespan = app.router.lifespan

    async def lifespan(scope: Any, receive: Any, send: Any) -> None:
        async def send_brief(message: Any) -> None:
            failure = sys.exception()
            if message["type"] == "lifespan.startup.failed" and isinstance(
                failure, _BrokerUnusable | ConfigurationError
            ):
                message = {**message, "message": str(failure)}
            await send(message)

        await serve_lifespan(scope, receive, send_brief)

    app.router.lifespan = lifespan  # type: ignore[method-assign]


def unbound_outbox(cfg: Configuration) -> tuple[str, str] | None:
    """Why no worker of ``cfg`` starts for want of an outbox store, and the fix.

    For a process whose bootstrap imported every module, and built the store from
    ``outbox_url`` if that is set: a worker finds none either.
    """
    from .builtin import outbox

    if cfg.outbox == "memory" or outbox._store is not None:
        return None
    return (
        f"outbox is {cfg.outbox!r} and no outbox_url is set, so no worker starts: a "
        "worker does not run your main file",
        "set outbox_url in [tool.modulith], or MODULITH_OUTBOX_URL, to the async SQLAlchemy URL "
        "of your database",
    )


def startup_problems(rt: Runtime, names: Iterable[str]) -> Iterator[str]:
    """The configuration mistakes that would end the workers of ``names`` as they start.

    For a process that has imported those modules, before any worker runs.
    """
    from ._consumer import consumer_targets

    cfg, bus = rt.config, rt.event_bus
    assert cfg is not None and bus is not None  # bootstrapped
    if unbound := unbound_outbox(cfg):
        yield ". To fix it, ".join(unbound)
    listening = []
    for name in names:
        try:
            if consumer_targets(rt.module_bus(bus, f"{cfg.package}.{name}"), cfg, name):
                listening.append(name)
        except ConfigurationError as exc:
            yield f"the worker of {name!r} cannot start: {exc}"
    adapters = (rt.broker_registry, rt.consumer_registry)
    if listening and not all(found and cfg.broker in found.schemes() for found in adapters):
        yield (
            f"nothing installed delivers broker = {cfg.broker!r}, so no worker with a listener "
            f"starts ({', '.join(listening)}). {broker_name_advice(cfg.broker)}"
        )


def _build_consumer(module_name: str, consumer_name: str | None = None) -> Any:
    """Build this worker's cross-process consumer, or None when there's nothing to do.

    Returns None — and the worker runs HTTP-only — when topology is not
    ``processes`` or a module on another broker has no subscription targets.
    SHM and the database broker still build an empty consumer, without a poll
    task, so startup can warn about subscriptions and backlog the group still
    holds from an earlier release (SHM also removes the stale subscriptions,
    never their deliveries). A worker that needs a consumer requires both broker
    and consumer adapters so delivery cannot be silently disabled.

    The concrete consumer is built by the scheme's registered factory
    (``modulith_register_consumers``), not hardcoded here — the redis-streams
    factory wraps ``BrokerConsumer``; a DB broker registers its own polling
    consumer.
    """
    from ._consumer import consumer_targets
    from .brokers import ConsumerSpec
    from .runtime import _runtime
    from .serializers import JsonEventSerializer, _resolve_max_payload_bytes

    cfg = _runtime.config
    bus = _runtime.event_bus
    broker_registry = _runtime.broker_registry
    consumer_registry = _runtime.consumer_registry
    if cfg is None or bus is None:
        return None
    if cfg.topology == "single":
        return None
    if _runtime._cohosted_modules:
        bus = _runtime.module_bus(bus, f"{cfg.package}.{module_name}")

    targets = consumer_targets(bus, cfg, module_name)
    _runtime.mark_consumer_built()
    if not targets and cfg.broker not in ("shm", "database"):
        return None
    if broker_registry is None or cfg.broker not in broker_registry.schemes():
        raise ConfigurationError(
            f"module {module_name!r} has broker targets, but no broker adapter "
            f"is registered for scheme {cfg.broker!r}"
        )
    if consumer_registry is None or cfg.broker not in consumer_registry.schemes():
        raise ConfigurationError(
            f"module {module_name!r} has broker targets, but no consumer adapter "
            f"is registered for scheme {cfg.broker!r}"
        )
    if consumer_name is None:
        consumer_name = f"{module_name}:{uuid4().hex}"

    spec = ConsumerSpec(
        scheme=cfg.broker,
        module_name=module_name,
        consumer_name=consumer_name,
        group=consumer_group(module_name),
        targets=tuple(targets),
        bus=bus,
        serializer=JsonEventSerializer(
            allowed_event_types=_runtime.local_event_types(bus),
            max_payload_bytes=_resolve_max_payload_bytes(cfg.broker_options),
        ),
        broker_registry=broker_registry,
    )
    return consumer_registry.build(cfg.broker, spec)


def _require_outbox_store() -> None:
    """Refuse to start a worker whose durable outbox has no store bound.

    The application's ``main.py`` never runs in a worker, so an
    ``outbox.configure()`` placed there leaves the worker publishing straight
    to the broker, without the transactional guarantee the configuration
    names. Runs after the module import and ``modulith_after_module_load``,
    either of which may bind the store.
    """
    from .builtin import outbox
    from .runtime import _runtime

    cfg = _runtime.config
    if cfg is None or cfg.outbox == "memory" or outbox._store is not None:
        return
    raise ConfigurationError(
        f"outbox is {cfg.outbox!r} but no outbox store is bound in this worker: "
        "the application's main.py (its lifespan, middleware and outbox wiring) "
        "does not run under --topology processes. Set [tool.modulith].outbox_url "
        "(env MODULITH_OUTBOX_URL) to the business database's async SQLAlchemy "
        "URL, call modulith.builtin.outbox.configure() from the module's import "
        "or a modulith_after_module_load hook, or set outbox = 'memory'."
    )


def _import_contracts(app_package: str, contracts_module: str = "contracts") -> None:
    """Import ``<app_package>.<contracts_module>`` if it exists; tolerate absence.

    Only swallows the "no contracts package" case — a ModuleNotFoundError for
    something the contracts module itself imports must still surface.
    """
    contracts = f"{app_package}.{contracts_module}"
    try:
        importlib.import_module(contracts)
    except ModuleNotFoundError as exc:
        if exc.name == contracts:
            logger.debug("no contracts module under %s", app_package)
            return
        raise


def _import_manifest(module_package: str) -> None:
    """Import the selected module's optional manifest without hiding its failures."""
    manifest_module = f"{module_package}._manifest"
    try:
        importlib.import_module(manifest_module)
    except ModuleNotFoundError as exc:
        if exc.name == manifest_module:
            logger.debug("no manifest module under %s", module_package)
            return
        raise


__all__ = ["create_app"]
