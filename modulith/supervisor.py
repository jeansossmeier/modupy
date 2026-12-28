"""Process supervisor for the process-per-module topology.

Spawns one subprocess per module, monitors them, restarts crashed
workers, and re-emits their output through the supervisor's own logger
(``modulith.supervisor``) so one terminal carries the whole deployment.
Where those lines actually land — stderr, a file, a collector — is
whatever the supervisor process configured logging to do; nothing here
writes to stdout directly.

Mental model:

    ┌─────────────────────────────────────────────────────┐
    │  modulith supervisor (port 8000)                    │
    │  - Reverse proxy (modulith.proxy)                   │
    │  - Process supervisor (this module)                 │
    │  - Actuator endpoints                               │
    └────────┬────────────────────┬───────────────────────┘
             │                    │
    ┌────────┴────┐      ┌────────┴────┐
    │ Worker:     │      │ Worker:     │  ...
    │ orders      │      │ inventory   │
    │ (uvicorn    │      │ (uvicorn    │
    │  :9001)     │      │  :9002)     │
    └─────────────┘      └─────────────┘
             │                    │
             └────────┬───────────┘
                      │
            ┌─────────┴─────────┐
            │ Broker (Redis,    │
            │ Kafka, etc.) for  │
            │ event IPC         │
            └───────────────────┘

The supervisor itself is just a Python process running asyncio. It does
not replace systemd or supervisord for production — that's the user's
existing infrastructure. It's the dev experience and an optional
production runtime for users who don't want a separate orchestrator.
"""

from __future__ import annotations

import asyncio
import contextlib
import copy
import errno
import functools
import importlib.util
import json
import logging
import os
import secrets
import signal
import socket
import subprocess
import sys
import time
from collections.abc import Awaitable, Callable, Iterable, Iterator
from dataclasses import dataclass
from types import FrameType
from typing import TYPE_CHECKING, Any

from ._uvicorn import KEEP_ALIVE_S
from ._worker import (
    LIVENESS_PROBE_TARGET,
    install_access_log_filter,
    install_filter_once,
    module_router,
    quiet_httpx,
    quiet_uvicorn_lifecycle,
    unexported_router_hint,
)

if TYPE_CHECKING:
    from .proxy import RoutingRule

logger = logging.getLogger("modulith.supervisor")

# Level names a worker line can carry, mapped to the level the supervisor
# re-emits it at. uvicorn's default formatter prefixes every record with one
# of these plus a colon ("INFO:     Started server process [123]"), so a
# worker's real severity is readable straight off the line.
_LEVEL_TOKENS = {
    "DEBUG": logging.DEBUG,
    "INFO": logging.INFO,
    "WARNING": logging.WARNING,
    "ERROR": logging.ERROR,
    "CRITICAL": logging.CRITICAL,
}
_MAX_LEVEL_TOKEN_LEN = max(len(name) for name in _LEVEL_TOKENS)

# Bound on how long stop() waits for log forwarders to drain naturally (pipe
# EOF) after their process is confirmed dead, before cancelling stragglers.
# Draining is expected to be near-instant — this is a safety backstop, not a
# tunable, so it isn't threaded through Supervisor.__init__.
_LOG_DRAIN_TIMEOUT = 5.0
# A forwarder that has received nothing for this long after its process died
# is waiting on a pipe a surviving descendant holds open, not on unread output:
# it is cancelled then rather than waiting out _LOG_DRAIN_TIMEOUT.
_LOG_QUIET_PERIOD = 0.5
# Longest worker line forwarded whole, and the size of each pipe read. It
# equals asyncio's default StreamReader limit, so the reader's own buffer
# never overruns first.
_LOG_LINE_LIMIT = 2**16
# How often a waiter re-checks a worker's returncode (see _exited).
_EXIT_POLL_INTERVAL = 0.05
# How long stop() lets workers exit after SIGTERM before it SIGKILLs them, by
# default, and how long the proxy lets in-flight requests finish after a
# shutdown signal before it cancels them: a request to a worker that never
# answers would otherwise keep the proxy, and so the workers, up for good.
_SHUTDOWN_TIMEOUT = 30
# The same two bounds when a source change restarts the workers in development:
# nobody waits for the old code's answers.
_RESTART_TIMEOUT = 3
# Longest gap between two liveness polls of one worker (see _watch_liveness):
# each poll is a line in that worker's access log.
_LIVENESS_POLL_INTERVAL = 10.0
# How often a worker that is starting is asked whether it answers, and how long
# each time.
_START_POLL_INTERVAL = 0.1
_START_POLL_TIMEOUT = 5.0
# How long a start, and a stop, may take before the workers it waits for are named.
_SLOW_START = 10.0
_SLOW_STOP = 5.0


async def _health_answer(host: str, port: int, timeout: float) -> bool | None:
    """Whether ``GET /health`` on ``host:port`` gets any HTTP answer within ``timeout``.

    ``False`` when the port is open but nothing answered, ``None`` when
    nothing listens on it. A bare socket rather than httpx, which would log
    every poll at INFO, and the worker leaves the poll out of its access log.
    """

    async def status_line() -> bytes:
        reader, writer = await asyncio.open_connection(host, port)
        try:
            writer.write(
                b"GET %b HTTP/1.1\r\nHost: %b\r\nConnection: close\r\n\r\n"
                % (LIVENESS_PROBE_TARGET.encode(), host.encode())
            )
            return await reader.readline()
        finally:
            writer.close()

    try:
        # Not wait_for: on Python 3.11 it drops a cancel landing as the poll ends.
        async with asyncio.timeout(timeout):
            return (await status_line()).startswith(b"HTTP/")
    except TimeoutError:  # an OSError too, so caught first
        return False
    except OSError:
        return None


async def _exited(proc: asyncio.subprocess.Process) -> int:
    """Return ``proc``'s exit code as soon as the process has exited.

    ``Process.wait()`` resolves only after the process has exited AND every
    pipe to it has closed (``asyncio.base_subprocess``'s ``_try_finish``). A
    descendant that inherited the worker's stdout or stderr would hold it off
    until that descendant exits, possibly never. ``returncode`` is set by the
    child watcher at exit, whatever holds the pipes, so it is polled alongside
    ``wait()``; ``wait()`` still answers first when nothing else holds them.
    """
    wait = asyncio.ensure_future(proc.wait())
    try:
        while proc.returncode is None and not wait.done():
            await asyncio.wait({wait}, timeout=_EXIT_POLL_INTERVAL)
    finally:
        if not wait.done():
            wait.cancel()
            try:
                await wait
            except asyncio.CancelledError:
                # A cancel aimed at this task while it awaits `wait` reaches
                # it only through `wait`; swallowing that would lose it.
                task = asyncio.current_task()
                if task is not None and task.cancelling():
                    raise
    code = proc.returncode
    return code if code is not None else wait.result()


# asyncio's create_server, which uvicorn binds the worker with, sets
# SO_REUSEADDR by default on exactly these platforms
# (asyncio.base_events.BaseEventLoop.create_server). The port probe mirrors it,
# so it fails exactly when the worker's own bind would: on POSIX a TIME_WAIT
# leftover does not count as held, and on Windows, where SO_REUSEADDR lets a
# bind succeed on a port in use, it is not set.
_REUSE_ADDRESS = os.name == "posix" and sys.platform != "cygwin"
# The address every worker binds (see _default_command) and the proxy routes to.
_WORKER_HOST = "127.0.0.1"
# Well past the proxy's 4 s idle expiry (proxy._KEEPALIVE_EXPIRY), so the proxy
# does not reuse a connection its worker is closing. A command-line flag, so an
# inherited UVICORN_TIMEOUT_KEEP_ALIVE cannot shorten it.
_WORKER_KEEPALIVE_SECONDS = 30
# How often a start or a respawn waiting for a port re-probes it.
_PORT_POLL_INTERVAL = 0.1
# How long a start waits for a worker port to be released. The workers of a
# killed supervisor end by themselves: one that still answers notices within a
# second, one whose event loop is blocked is ended after 30 s more (see
# ``modulith._worker._start_parent_watchdog``).
_ANSWERING_HOLDER_SECONDS = 3.0
_SILENT_HOLDER_SECONDS = 35.0


def _port_held(port: int) -> bool:
    """Whether a worker's bind to ``port`` would fail because it is in use.

    Any other failure to probe (no descriptor left, a port out of range) reads
    as free, with one warning: the respawn then goes ahead, and its own error
    handling and the crash-loop breaker report the problem instead of the
    monitor task dying.
    """
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
            if _REUSE_ADDRESS:
                probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            probe.bind((_WORKER_HOST, port))
    except OSError as exc:
        if exc.errno == errno.EADDRINUSE:
            return True
        failure: Exception = exc
    except OverflowError as exc:
        failure = exc
    else:
        return False
    logger.warning("cannot probe port %d: %s; taking it as free", port, failure)
    return False


def _proxy_port_in_use(host: str, port: int) -> bool:
    """Whether binding the proxy to ``(host, port)`` would fail with EADDRINUSE.

    Every address ``host`` resolves to is tried, as asyncio's ``create_server``
    binds them all (``localhost`` is both ``::1`` and ``127.0.0.1``). A probe
    that fails any other way (an unresolvable host, an address family this
    machine lacks) reads as free and is left for the real bind to report.
    """
    try:
        addresses = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM, flags=socket.AI_PASSIVE)
    except (OSError, OverflowError):
        return False
    for family, kind, proto, _, address in addresses:
        try:
            with socket.socket(family, kind, proto) as probe:
                if _REUSE_ADDRESS:
                    probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                probe.bind(address)
        except OSError as exc:
            if exc.errno == errno.EADDRINUSE:
                return True
    return False


def _port_in_use_error(port: int) -> Exception:
    from .config import ConfigurationError

    return ConfigurationError(f"port {port} is already in use; choose another --port")


def require_server_packages() -> None:
    """Raise ConfigurationError unless the proxy and the workers have what they run on."""
    from .config import ConfigurationError

    needed = ("fastapi", "uvicorn", "httpx")
    if missing := [name for name in needed if importlib.util.find_spec(name) is None]:
        raise ConfigurationError(
            "the process topology needs packages this environment does not have: "
            f"{', '.join(missing)}. Run: pip install 'modupy[fastapi]'"
        )


# Parent-death signal support (Linux only). libc is resolved in the *parent*
# at import time so the child-side preexec_fn — which runs between fork() and
# exec(), where imports/allocations can deadlock — only makes one
# already-bound C call.
_PR_SET_PDEATHSIG = 1  # linux/prctl.h
_pdeathsig_preexec: Callable[[], None] | None
if sys.platform == "linux":
    import ctypes

    _libc = ctypes.CDLL(None, use_errno=True)

    def _linux_pdeathsig_preexec() -> None:
        """Child-side hook: SIGTERM this worker when its parent dies.

        Runs in the worker between fork() and exec(). Without it a
        SIGKILL'd/crashed supervisor (e.g. OOM-killed) orphans its workers;
        the orphans keep their statically-assigned ports bound, so a fresh
        supervisor's respawns fail with EADDRINUSE until an operator hunts
        them down.
        """
        _libc.prctl(_PR_SET_PDEATHSIG, int(signal.SIGTERM), 0, 0, 0)

    _pdeathsig_preexec = _linux_pdeathsig_preexec
else:
    # Non-Linux has no parent-death signal: workers CAN be orphaned when the
    # supervisor dies without running stop(). Documented limitation.
    _pdeathsig_preexec = None


# How a worker is kept out of the terminal's process group (see Supervisor._spawn).
_OWN_GROUP: dict[str, Any] = (
    {} if sys.platform == "win32" else {"process_group": 0, "stdin": subprocess.DEVNULL}
)
# How long what a worker left running gets to end after a SIGTERM, and after the
# SIGKILL that follows.
_GROUP_TIMEOUT = 1.0


def _signal_group(leader: int, sig: int) -> bool:
    """Send ``sig`` to the process group a dead process led; whether anything is left of it.

    The system hands out no process id that still names a group. A process that
    has this one is therefore a stranger, and the group is gone.
    """
    with contextlib.suppress(ProcessLookupError):
        os.getpgid(leader)
        return False
    try:
        os.killpg(leader, sig)
    except OSError:  # nothing is left, or on macOS only zombies are
        return False
    return True


def _end_descendants(leader: int) -> Iterator[None]:
    """End what ``leader`` left running in its process group; the caller sleeps at each step.

    For a process that this one started as the leader of a group and has reaped.
    SIGTERM comes first, because a ``multiprocessing`` resource tracker frees the
    shared memory of the others once they are gone.
    """
    for sig in (signal.SIGTERM, signal.SIGKILL):
        deadline = time.monotonic() + _GROUP_TIMEOUT
        left = _signal_group(leader, sig)
        while left and time.monotonic() < deadline:
            yield
            left = _signal_group(leader, 0)
        if not left:
            return


# ---------------------------------------------------------------------------
# Worker spec — one per module
# ---------------------------------------------------------------------------


@dataclass
class WorkerSpec:
    """Configuration for one worker subprocess."""

    module_name: str  # e.g. "orders"
    package: str  # e.g. "myapp"
    port: int  # uvicorn binds here (first replica; +1 per extra replica)
    worker_count: int = 1  # multiple processes per module if needed
    env: dict[str, str] | None = None  # additional env vars
    # Split out of the shared worker by ``own_process``: readiness tolerates it
    # being down (see ``RoutingRule.own_process``).
    own_process: bool = False

    def __post_init__(self) -> None:
        # bool is an int subclass, so it needs its own check.
        if not isinstance(self.port, int) or isinstance(self.port, bool):
            raise TypeError(
                f"worker {self.module_name!r} port must be an int, "
                f"got {type(self.port).__name__} {self.port!r}"
            )


def _replica_ports(spec: WorkerSpec) -> list[int]:
    """Every replica's port for one module spec, in instance order."""
    return [spec.port + i for i in range(max(1, spec.worker_count))]


# A command builder maps (spec, port) -> argv. Injectable so tests can spawn
# trivial processes instead of a full uvicorn worker.
CommandBuilder = Callable[[WorkerSpec, int], list[str]]

# redis_broker.py reads only these specific env names, not the generic
# MODULITH_BROKER_<KEY> convention cli.py uses to forward a resolved
# broker_options table (matching db_broker.py's _broker_opt). Mirror the
# generic form onto them so a broker_options.url etc. resolved by the parent
# and forwarded as MODULITH_BROKER_URL reaches a re-bootstrapping
# redis-streams worker.
_REDIS_BROKER_ENV_ALIASES = {
    "MODULITH_BROKER_URL": "REDIS_URL",
    "MODULITH_BROKER_STREAM_PREFIX": "MODULITH_STREAM_PREFIX",
    "MODULITH_BROKER_MAX_STREAM_LEN": "MODULITH_STREAM_MAXLEN",
}


def _build_worker_env(spec: WorkerSpec) -> dict[str, str]:
    """Build one worker's subprocess environment.

    Precedence (lowest to highest): the supervisor's own inherited
    ``os.environ``, then the module's configured ``spec.env`` (e.g. broker
    settings forwarded by the CLI), then the reserved identity vars —
    so nothing in ``spec.env`` can ever misroute a worker to the wrong
    module/package/topology. ``MODULITH_SUPERVISOR_PID`` is one of them: the
    worker exits once this process is no longer its parent (see
    ``modulith._worker._start_parent_watchdog``).

    Exception: non-empty inherited ``MODULITH_BROKER*`` values beat
    ``spec.env`` for the same key. That matches the adapter's documented
    env > broker_options order and prevents a pyproject URL forwarded in
    ``spec.env`` from clobbering a deployment ``MODULITH_BROKER_URL``.

    ``FORWARDED_ALLOW_IPS``, under both names uvicorn reads, is dropped from the
    inherited environment so workers trust forwarded headers only from the local
    proxy at 127.0.0.1.
    So are ``MODULITH_EVENT_CONSUMERS`` and ``MODULITH_REMOTE_EVENT_TYPES``,
    which only ``spec.env`` may set (see ``derive_specs_from_config``): without
    them a worker sends every event to the broker rather than trust a list
    made for another layout.
    """
    env = dict(os.environ)
    for name in (
        "FORWARDED_ALLOW_IPS",
        "UVICORN_FORWARDED_ALLOW_IPS",
        "MODULITH_EVENT_CONSUMERS",
        "MODULITH_REMOTE_EVENT_TYPES",
    ):
        env.pop(name, None)
    if spec.env:
        for key, value in spec.env.items():
            if key.startswith("MODULITH_BROKER") and env.get(key):
                continue
            env[key] = value
    env["MODULITH_MODULE"] = spec.module_name
    env["MODULITH_APP_PACKAGE"] = spec.package
    env["MODULITH_TOPOLOGY"] = "processes"
    env["MODULITH_SUPERVISOR_PID"] = str(os.getpid())

    if env.get("MODULITH_BROKER") == "redis-streams":
        for generic, specific in _REDIS_BROKER_ENV_ALIASES.items():
            if generic in env and specific not in env:
                env[specific] = env[generic]
    return env


def _default_command(spec: WorkerSpec, port: int) -> list[str]:
    """The production worker command: uvicorn hosting one module's app."""
    return [
        sys.executable,
        "-m",
        "uvicorn",
        "modulith._worker:create_app",
        "--factory",
        "--host",
        _WORKER_HOST,
        "--port",
        str(port),
        "--timeout-keep-alive",
        str(_WORKER_KEEPALIVE_SECONDS),
        # Beats an inherited WEB_CONCURRENCY, which would make uvicorn fork
        # several servers and restart them itself, out of the supervisor's sight.
        "--workers",
        "1",
    ]


def _line_level(text: str, default: int) -> int:
    """Read a leading ``LEVEL:`` token off one worker line, else ``default``.

    Only an exact standard level name is honoured, so ordinary prose that
    happens to contain a colon ("Traceback (most recent call last):") falls
    through to ``default`` instead of being mistaken for a severity.
    """
    head, separator, _ = text.partition(":")
    if separator and len(head) <= _MAX_LEVEL_TOKEN_LEN:
        return _LEVEL_TOKENS.get(head.upper(), default)
    return default


def _signal_note(return_code: int) -> str:
    """`` (SIGKILL)`` for the exit code of a process that signal ended, else nothing."""
    try:
        return f" ({signal.Signals(-return_code).name})"
    except ValueError:
        return ""


# ---------------------------------------------------------------------------
# Restart policy: backoff + circuit breaker (pure, unit-testable)
# ---------------------------------------------------------------------------


class _RestartPolicy:
    """Per-instance restart state: exponential backoff + a crash-loop breaker.

    Kept as a pure object (no I/O, time injected) so the two non-trivial
    decisions are deterministically testable without spawning subprocesses or
    sleeping:

      * Backoff reset (recovery): a worker that stayed up beyond
        ``healthy_uptime`` has effectively recovered, so its backoff resets to
        ``initial_delay`` — otherwise a flapping-then-stable worker stays pinned
        at ``max_delay`` for every later transient crash.
      * Circuit breaker: more than ``max_restarts`` crashes IN A ROW since the
        last healthy recovery means the module is deterministically broken;
        stop respawning rather than fork-churn forever. Counting consecutive
        crashes (rather than crashes inside a rolling time window) is
        deliberate: a module crashing at a steady interval slower than
        roughly max_restarts/window would keep a window's in-window count at
        or below max_restarts forever, so it would be respawned indefinitely
        without ever tripping. Consecutive counting catches any steady
        crash loop whose runs stay shorter than ``healthy_uptime``, however
        far apart its crashes are.
    """

    def __init__(
        self,
        *,
        initial_delay: float,
        max_delay: float,
        healthy_uptime: float,
        max_restarts: int,
    ) -> None:
        self._initial = initial_delay
        self._max = max_delay
        self._healthy_uptime = healthy_uptime
        self._max_restarts = max_restarts
        self._delay = initial_delay
        self._consecutive_crashes = 0

    @property
    def looping(self) -> bool:
        """Whether the last crash was not the first since a healthy run."""
        return self._consecutive_crashes > 1

    def on_crash(self, *, uptime: float, now: float) -> float | None:
        """Record a crash; return the delay to wait before respawn.

        Returns ``None`` when the breaker has tripped (caller must give up and
        not respawn). ``uptime`` is how long the just-exited worker had been
        running. ``now`` (a monotonic timestamp) is accepted for call-site
        symmetry but not used: the breaker's decision depends only on the
        crash streak, never on wall-clock spacing between crashes.
        """
        # Recovery: the previous run stayed up long enough to count as
        # healthy, so both backoff and the consecutive-crash streak reset
        # before this crash is counted.
        if uptime >= self._healthy_uptime:
            self._delay = self._initial
            self._consecutive_crashes = 0

        self._consecutive_crashes += 1
        if self._consecutive_crashes > self._max_restarts:
            return None

        delay = self._delay
        self._delay = min(self._delay * 2, self._max)
        return delay


# ---------------------------------------------------------------------------
# The Supervisor class
# ---------------------------------------------------------------------------


class Supervisor:
    """Manages a fleet of per-module uvicorn subprocesses.

    Lifecycle:
      1. start() — spawn all configured workers
      2. monitor — watch for crashes, restart with exponential backoff; with
         ``liveness_timeout``, also kill a worker that stops answering /health
      3. stop() — graceful SIGTERM cascade, SIGKILL stragglers on timeout
    """

    def __init__(
        self,
        specs: list[WorkerSpec],
        *,
        restart_initial_delay: float = 1.0,
        restart_max_delay: float = 60.0,
        shutdown_timeout: float = _SHUTDOWN_TIMEOUT,
        command_builder: CommandBuilder | None = None,
        max_restarts: int = 5,
        restart_healthy_uptime: float | None = None,
        liveness_timeout: float | None = None,
    ) -> None:
        self._specs = specs
        # Seconds a worker may leave its /health unanswered, once it is
        # listening, before it is killed (see _watch_liveness); None is off.
        self._liveness_timeout = liveness_timeout
        self._restart_initial_delay = restart_initial_delay
        self._restart_max_delay = restart_max_delay
        self._shutdown_timeout = shutdown_timeout
        self._command_builder: CommandBuilder = command_builder or _default_command
        self._spawn_listeners: list[Callable[[int], None]] = []
        # Circuit-breaker bound: more than `max_restarts` crashes IN A ROW,
        # with no healthy run in between, means the module is deterministically
        # broken → give up on that instance rather than respawn forever. A
        # worker that stays up at least `restart_healthy_uptime` seconds counts
        # as a healthy recovery: it resets both the backoff AND the crash
        # streak. Defaults to restart_max_delay — comfortably longer than any
        # steady crash-loop interval that should trip the breaker, while still
        # being reachable by a module that's actually stabilized.
        self._max_restarts = max_restarts
        self._restart_healthy_uptime = (
            restart_healthy_uptime if restart_healthy_uptime is not None else restart_max_delay
        )
        # Keyed by instance name (module_name, or module_name-N for replicas).
        self._processes: dict[str, asyncio.subprocess.Process] = {}
        # Workers that lead a process group which has not been ended yet.
        self._group_leaders: set[asyncio.subprocess.Process] = set()
        self._monitor_tasks: list[asyncio.Task[None]] = []
        # A set with drop-on-done callbacks: every (re)spawn adds two log
        # forwarders, so pruning only in stop() would grow this without bound
        # under a crash-looping worker (each restart leaks two done tasks).
        self._log_tasks: set[asyncio.Task[None]] = set()
        # The forwarders of each instance's current spawn, so a respawn can
        # settle the previous spawn's (see _release_spawn).
        self._instance_log_tasks: dict[str, set[asyncio.Task[None]]] = {}
        # Monotonic time each live forwarder last read output; read by
        # _drain_log_tasks to cancel a forwarder whose own pipe has gone quiet.
        self._last_log_read: dict[asyncio.Task[Any] | None, float] = {}
        # Instances the breaker has given up on — surfaced for health reporting.
        self._failed_instances: set[str] = set()
        # Instances whose current worker has answered /health, those that
        # crashed again without a healthy run, and when each one last exited.
        self._answering: set[str] = set()
        self._looping: set[str] = set()
        self._exited_at: dict[str, float] = {}
        self._started_at = time.monotonic()
        # The task per instance that waits for its current worker to answer.
        self._start_watches: dict[str, asyncio.Task[None]] = {}
        self._stopping = False
        # Set by hold_restarts() and stop(): nothing is respawned from then on.
        # A monitor mid-backoff (up to restart_max_delay) wakes on it instead of
        # blocking stop() until the shutdown_timeout cancellation backstop.
        self._stop_event = asyncio.Event()

    def _instance_plan(self) -> list[tuple[str, WorkerSpec, int]]:
        """Expand specs into one (instance_name, spec, port) per replica."""
        plan: list[tuple[str, WorkerSpec, int]] = []
        for spec in self._specs:
            for i, port in enumerate(_replica_ports(spec)):
                name = spec.module_name if spec.worker_count == 1 else f"{spec.module_name}-{i}"
                plan.append((name, spec, port))
        return plan

    def add_spawn_listener(self, listener: Callable[[int], None]) -> None:
        """Call ``listener(port)`` each time a worker is about to be spawned
        on ``port``, the first start and every restart alike, and again as
        soon as a worker on ``port`` exits: before any restart backoff, and
        also when the crash-loop breaker gives up and nothing is respawned."""
        self._spawn_listeners.append(listener)

    def failed_instances(self) -> frozenset[str]:
        """Instances the crash-loop breaker has permanently given up on.

        Read by ``run_supervised``'s health wiring so ``/_modulith/health``
        can report a definitively abandoned instance distinctly from one
        still mid restart-backoff — see ``_failed_instances``.
        """
        return frozenset(self._failed_instances)

    def starting_instances(self) -> frozenset[str]:
        """Instances that do not answer yet and are expected to.

        One that crashed is among them until it crashes a second time without
        a healthy run in between: a request waits for a worker that is coming
        up, never for one that keeps failing.
        """
        names = {name for name, _, _ in self._instance_plan()}
        return frozenset(names - self._answering - self._looping - self._failed_instances)

    async def announce_ready(self, url: str) -> None:
        """Log one line once every worker answers, and name those that take long."""
        note_after = _SLOW_START
        names = [name for name, _, _ in self._instance_plan()]
        while waiting := [
            name for name in names if name not in self._answering | self._failed_instances
        ]:
            if time.monotonic() - self._started_at >= note_after:
                logger.info("still starting after %.0fs: %s", note_after, ", ".join(waiting))
                note_after *= 2
            await asyncio.sleep(_EXIT_POLL_INTERVAL)
        took = time.monotonic() - self._started_at
        if self._failed_instances:
            logger.warning(
                "%s is up without %s, which did not start",
                url,
                ", ".join(sorted(self._failed_instances)),
            )
        else:
            logger.info("ready on %s after %.1fs: every worker answers", url, took)

    async def _watch_start(self, name: str, port: int, proc: asyncio.subprocess.Process) -> None:
        """Note when ``proc`` first answers ``/health``, whatever it answers."""
        while proc.returncode is None:
            if await _health_answer(_WORKER_HOST, port, _START_POLL_TIMEOUT):
                self._answering.add(name)
                exited_at = self._exited_at.pop(name, None)
                if exited_at is not None:
                    logger.info(
                        "worker %s answers again, %.1fs after it exited",
                        name,
                        time.monotonic() - exited_at,
                    )
                return
            await asyncio.sleep(_START_POLL_INTERVAL)

    async def start(self) -> None:
        """Spawn all workers and start monitoring them."""
        self._stopping = False
        self._started_at = time.monotonic()
        self._stop_event.clear()
        if _pdeathsig_preexec is None:
            logger.warning(
                "orphan protection unavailable on this platform (%s): a "
                "SIGKILL'd/OOM-killed supervisor can leave workers running "
                "with their ports still bound",
                sys.platform,
            )
        for name, spec, port in self._instance_plan():
            proc = await self._spawn(name, spec, port)
            self._monitor_tasks.append(
                asyncio.create_task(self._monitor_worker(name, spec, port, proc))
            )
        logger.debug("supervisor started %d worker(s)", len(self._processes))

    async def _spawn(self, name: str, spec: WorkerSpec, port: int) -> asyncio.subprocess.Process:
        """Build env + command, spawn one worker, register it, forward its logs.

        Registration into ``self._processes`` happens with no ``await`` between
        process creation and the dict assignment, so ``stop()`` can never miss a
        live process (which would orphan its subprocess transport).

        On Linux, workers are spawned with ``PR_SET_PDEATHSIG`` (SIGTERM) so
        they self-terminate if the supervisor dies without running ``stop()``
        (SIGKILL, OOM, hard crash) instead of lingering as orphans that hold
        their statically-assigned ports. On other platforms no equivalent
        exists — there, a hard-killed supervisor can still orphan workers.
        A worker that cannot act on the SIGTERM, its event loop blocked, exits
        through its parent watchdog instead (``MODULITH_SUPERVISOR_PID``, see
        ``_build_worker_env``), wherever the platform reparents orphans.

        On POSIX each worker leads a process group of its own. A terminal sends
        Ctrl-C to its whole foreground group, and a worker that got it too would
        exit while the proxy still drains, taking the modules an in-flight
        request may need. In a group of its own it stops when ``stop()`` tells
        it to, as after a SIGTERM. Its stdin is empty, because the terminal
        would suspend a background group that reads from it. What the worker
        started ends with it (see ``_end_group``). Windows can only
        end a process that ignores Ctrl-C the hard way, so workers there keep
        getting it, and ``hold_restarts`` keeps them from being respawned.
        """
        cmd = self._command_builder(spec, port)
        env = _build_worker_env(spec)
        self._notify_listeners(port)
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            env=env,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            preexec_fn=_pdeathsig_preexec,  # None outside Linux
            **_OWN_GROUP,
        )
        self._processes[name] = proc  # atomic: no await before this point
        if _OWN_GROUP:
            self._group_leaders.add(proc)
        # Log under the INSTANCE name, not spec.module_name: with
        # worker_count > 1 every replica shares one module name, so a
        # module-name prefix would make all replicas' interleaved output
        # indistinguishable and unattributable to the crash/restart messages,
        # which are keyed by instance. Single-replica instances are named
        # after their module.
        logger.debug("spawned worker %r on port %d (pid %s)", name, port, proc.pid)
        self._start_watches[name] = asyncio.create_task(self._watch_start(name, port, proc))
        if proc.stdout is not None:
            self._track_log_task(
                name, asyncio.create_task(self._forward_logs(name, proc.stdout, logging.INFO))
            )
        if proc.stderr is not None:
            self._track_log_task(
                name, asyncio.create_task(self._forward_logs(name, proc.stderr, logging.WARNING))
            )
        return proc

    def _notify_listeners(self, port: int) -> None:
        """Call every spawn listener; one that raises is logged, never fatal.

        A raising listener must not stop a spawn or kill a monitor task: the
        module would silently stop being supervised.
        """
        for listener in self._spawn_listeners:
            try:
                listener(port)
            except Exception:
                logger.exception("spawn listener %r failed for port %d", listener, port)

    def _track_log_task(self, name: str, task: asyncio.Task[None]) -> None:
        """Hold a strong reference to a log forwarder only while it runs.

        The done-callback prunes the task the moment it finishes (worker
        exited → pipe EOF), so restarts don't accumulate completed tasks
        until stop() — the set stays at ~2 live entries per live worker.
        """
        instance_tasks = self._instance_log_tasks.setdefault(name, set())
        for tasks in (self._log_tasks, instance_tasks):
            tasks.add(task)
            task.add_done_callback(tasks.discard)
        task.add_done_callback(lambda done: self._last_log_read.pop(done, None))

    async def _drain_log_tasks(self, log_tasks: set[asyncio.Task[None]]) -> None:
        """Give the forwarders of dead processes a bounded grace period, then cancel.

        Every process is dead by now, so its last output already sits in the
        OS pipe buffer and the forwarders should reach EOF almost immediately.
        Cancelling them unconditionally could drop a crashing worker's last,
        most diagnostically useful lines. A forwarder whose own pipe stays quiet
        for _LOG_QUIET_PERIOD is waiting on a pipe a surviving descendant holds
        open, and is cancelled then, however much the others are still reading.
        """
        pending = set(log_tasks)  # done-callbacks discard from the original
        started = time.monotonic()
        while pending:
            _, pending = await asyncio.wait(pending, timeout=_LOG_QUIET_PERIOD)
            now = time.monotonic()
            if now - started >= _LOG_DRAIN_TIMEOUT:
                stale = pending
            else:
                stale = {
                    task
                    for task in pending
                    if now - max(started, self._last_log_read.get(task, 0.0)) >= _LOG_QUIET_PERIOD
                }
            for task in stale:
                task.cancel()
            await asyncio.gather(*stale, return_exceptions=True)
            pending = pending - stale

    @staticmethod
    def _close_transport(proc: asyncio.subprocess.Process) -> None:
        """Close a dead process's transport, and with it any pipe a descendant holds.

        asyncio has no public handle for this, and the transport (with its pipe
        descriptors) stays open for as long as a descendant keeps a pipe open.
        ``Process._transport`` exists on CPython 3.11 to 3.14.
        """
        transport = getattr(proc, "_transport", None)
        if transport is not None:
            transport.close()

    async def _end_group(self, proc: asyncio.subprocess.Process) -> None:
        """End what the exited worker ``proc`` started and left running, once.

        A fork-started pool child, say, never ends by itself and holds the
        worker's listening socket and database connections. Once, and as soon as
        the worker is gone: later its process id may name another group.
        """
        if proc in self._group_leaders:
            for _ in _end_descendants(proc.pid):
                await asyncio.sleep(_EXIT_POLL_INTERVAL)
            self._group_leaders.discard(proc)

    async def _release_spawn(self, name: str, proc: asyncio.subprocess.Process) -> None:
        """Settle a dead spawn: drain its forwarders, then close its transport."""
        await self._drain_log_tasks(self._instance_log_tasks.pop(name, set()))
        self._close_transport(proc)

    async def _monitor_worker(
        self, name: str, spec: WorkerSpec, port: int, proc: asyncio.subprocess.Process
    ) -> None:
        """Watch one worker; restart on crash with backoff + a crash-loop cap.

        Loops as ``while True`` (rather than ``while not self._stopping``)
        because ``_stop_event`` is set *across* the ``await _exited(proc)``
        below — the post-await re-checks are the real termination guards, and
        ``stop()`` also cancels this task.

        Backoff and the give-up decision are delegated to ``_RestartPolicy``:
        a worker that crashes more than ``max_restarts`` times IN A ROW, with
        no healthy run in between, is abandoned (logged + marked failed)
        instead of respawned forever, and one that ran healthily long enough
        has its backoff AND crash streak reset.

        Before each respawn the worker's port must be free (see
        ``_await_port_release``): time spent waiting for it is not a crash.

        A worker the liveness watchdog kills (see ``_watch_liveness``) exits
        like a crashed one and goes through the same policy.
        """
        policy = _RestartPolicy(
            initial_delay=self._restart_initial_delay,
            max_delay=self._restart_max_delay,
            healthy_uptime=self._restart_healthy_uptime,
            max_restarts=self._max_restarts,
        )
        port_still_held = False
        while True:
            started = time.monotonic()
            return_code = await self._exited_or_killed(name, port, proc)
            self._start_watches[name].cancel()
            self._answering.discard(name)
            self._exited_at.setdefault(name, time.monotonic())
            self._notify_listeners(port)
            await self._end_group(proc)
            if self._stop_event.is_set():
                return
            await self._release_spawn(name, proc)
            uptime = time.monotonic() - started
            delay = policy.on_crash(uptime=uptime, now=time.monotonic())
            (self._looping.add if policy.looping else self._looping.discard)(name)
            if delay is None:
                if port_still_held:
                    advice = (
                        f"Port {port} was still held by another process, another program "
                        "or one the dead worker started, when it was last respawned: stop "
                        "that process or move the workers with --worker-port-base, then "
                        "restart the supervisor."
                    )
                else:
                    advice = "Fix the module and restart the supervisor."
                logger.error(
                    "worker %s crashed %d times in a row with no healthy run in "
                    "between (last exit code %s) — giving up; not respawning. %s",
                    name,
                    self._max_restarts + 1,
                    return_code,
                    advice,
                )
                self._failed_instances.add(name)
                return
            logger.warning(
                "worker %s exited with code %s; restarting in %.1fs%s",
                name,
                return_code,
                delay,
                _signal_note(return_code),
            )
            # Interruptible backoff: waiting on _stop_event (vs. plain
            # asyncio.sleep(delay)) means stop() wakes this immediately —
            # without it, a crash-looping worker backed off near
            # restart_max_delay (up to 60s) would block stop() until the
            # shutdown_timeout cancellation backstop instead of returning
            # right away.
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=delay)
            except TimeoutError:
                pass
            else:
                return  # stop() interrupted the backoff; do not respawn
            port_still_held = await self._await_port_release(name, port)
            if self._stop_event.is_set():
                return
            try:
                proc = await self._spawn(name, spec, port)
            except Exception:
                # create_subprocess_exec fails under host resource pressure
                # (fork EAGAIN on a pid/thread cap, ENOMEM, EMFILE on the
                # pipes). Letting that escape kills this monitor task, and
                # nothing ever retrieves its exception — the module silently
                # stops being supervised, with "restarting in Ns" as the last
                # word an operator sees. Loop instead: the dead proc's wait()
                # returns immediately, so the retry runs under the same
                # backoff and the same crash-loop breaker as a crash does.
                logger.exception("failed to respawn worker %s; retrying under backoff", name)
                continue
            # stop() may flip _stopping during _spawn's subprocess-creation
            # await, and its one-shot SIGTERM cascade snapshotted self._processes before
            # this process was registered. Cascade the SIGTERM here —
            # otherwise the worker blocks stop() for the full
            # shutdown_timeout and only ever gets the final SIGKILL reap.
            # The loop's _exited(proc) + _stopping check handle the rest.
            if self._stopping and proc.returncode is None:
                proc.terminate()

    async def _exited_or_killed(
        self, name: str, port: int, proc: asyncio.subprocess.Process
    ) -> int:
        """``proc``'s exit code, with its liveness watchdog running until then."""
        if self._liveness_timeout is None:
            return await _exited(proc)
        watchdog = asyncio.create_task(self._watch_liveness(name, port, proc))
        try:
            return await _exited(proc)
        finally:
            watchdog.cancel()
            await asyncio.gather(watchdog, return_exceptions=True)

    async def _watch_liveness(self, name: str, port: int, proc: asyncio.subprocess.Process) -> None:
        """SIGKILL ``proc`` once its ``/health`` has gone unanswered for ``liveness_timeout``.

        A worker whose event loop is blocked or spinning never exits, and its
        port still accepts connections, so nothing else here notices it. The
        watchdog polls the worker's loopback ``/health`` every third of the
        timeout, 10 s apart at most, so it kills a hung worker within a third
        more than the timeout after its last answer. It counts any HTTP
        answer, a 503 included, as alive: an unready consumer is not a hang.
        It is armed once the worker's port first accepts a connection, which
        uvicorn does only after the app's startup, so a slow start is never
        taken for a hang while a worker that blocks before it ever answers is
        still caught. It never kills once a shutdown has begun (see
        ``hold_restarts``), which gives workers their own time to exit.
        """
        timeout = self._liveness_timeout
        assert timeout is not None
        interval = min(_LIVENESS_POLL_INTERVAL, timeout / 3)
        # When the worker last answered, or first accepted a connection.
        answered_at: float | None = None
        while True:
            polled_at = time.monotonic()
            answer = await _health_answer(_WORKER_HOST, port, timeout)
            if answer:
                answered_at = time.monotonic()
            else:
                if answer is False and answered_at is None:
                    answered_at = polled_at
                silent = answered_at is not None and time.monotonic() - answered_at >= timeout
                if silent and not self._stop_event.is_set() and proc.returncode is None:
                    logger.error(
                        "worker %s has not answered /health for %gs (pid %s); killing "
                        "it, and restarting it as after a crash",
                        name,
                        timeout,
                        proc.pid,
                    )
                    proc.kill()
                    return
            await asyncio.sleep(interval)

    async def _await_port_release(self, name: str, port: int) -> bool:
        """Wait, up to ``restart_max_delay`` seconds, for ``port`` to be free.

        Returns whether the port was still held when the wait ended, so that a
        respawn which then fails to bind can be blamed on the holder.

        A process the dead worker started in a group of its own can have
        inherited its listening socket and outlive it. Every respawn
        would then fail to bind, and each failure would count as a crash,
        so a hold of a few tens of seconds would make the breaker abandon the
        module for good. Another program can take the port too, between two
        workers. Waiting here costs no crash. Past the bound the
        respawn goes ahead, and the breaker handles a port that stays held.
        ``stop()`` ends the wait at once. The processes holding the port are
        left alone.
        """
        if not _port_held(port):
            return False
        bound = self._restart_max_delay
        logger.warning(
            "worker %s: port %d is in use, by another program or by a process the dead "
            "worker started; waiting up to %gs for it before respawning. Stop it, or move "
            "the workers with --worker-port-base",
            name,
            port,
            bound,
        )
        deadline = time.monotonic() + bound
        while (remaining := deadline - time.monotonic()) > 0:
            try:
                await asyncio.wait_for(
                    self._stop_event.wait(), timeout=min(_PORT_POLL_INTERVAL, remaining)
                )
            except TimeoutError:
                if not _port_held(port):
                    return False
            else:
                return False
        return _port_held(port)

    async def _forward_logs(
        self, prefix: str, stream: asyncio.StreamReader, default_level: int
    ) -> None:
        """Read a worker's output line-by-line and re-log it with its name.

        Each line is re-emitted at the severity the WORKER gave it, never at a
        fixed level: re-logging everything at INFO would put the supervisor's
        own level filter in charge of what an operator sees, and with
        ``--log-level warning`` that would swallow every warning a worker
        emits, a listener's failure included.

        ``default_level`` is the severity for a line that carries no level
        token, and differs by stream because the two streams mean different
        things. A worker starts its log lines with their level (see
        ``modulith._worker``), so on stderr an untagged line comes from a
        traceback, a warning Python prints, or an application whose own log
        format does not start with one: WARNING is its floor. stdout is not a
        logging stream at all — uvicorn logs to stderr — so a line there is
        application ``print()`` output making no severity claim, and stays at
        INFO. Untagged lines are never promoted past their floor, which is
        what keeps a worker's routine INFO chatter out of an operator's
        warning-level view. The one exception is a traceback: it belongs to the
        line it follows, so an operator who sees that line sees both.

        The stream is read in chunks into a local buffer rather than with
        ``readline()``, because ``readline()`` keeps a partial line inside the
        reader: when stop() cancels a forwarder whose pipe a descendant holds
        open, that unterminated last line would be lost. Whatever the buffer
        holds is logged as one final line at EOF, on cancellation and on a
        pipe error. A line longer than ``_LOG_LINE_LIMIT`` (an unbounded stack
        trace or a bulk debug dump) is replaced by one truncation notice and
        skipped up to its newline, so forwarding carries on after it.
        """
        buffer = b""
        skipping = False  # inside a line already reported as oversized
        tagged = untagged = default_level  # of the last line with a level, of the next without

        def relay(raw: bytes) -> None:
            nonlocal tagged, untagged
            text = raw.decode(errors="replace").rstrip()
            level = _line_level(text, logging.NOTSET)
            if level:  # the record carries the level the line named
                text = text.partition(":")[2].lstrip()
                tagged, untagged = level, default_level
            elif text.startswith("Traceback ("):
                untagged = max(tagged, default_level)
            logger.log(level or untagged, "[%s] %s", prefix, text)

        try:
            while chunk := await stream.read(_LOG_LINE_LIMIT):
                self._last_log_read[asyncio.current_task()] = time.monotonic()
                *lines, buffer = (buffer + chunk).split(b"\n")
                for raw in lines:
                    if skipping:
                        skipping = False
                    elif len(raw) > _LOG_LINE_LIMIT:
                        self._warn_line_truncated(prefix)
                    else:
                        relay(raw)
                if skipping:
                    buffer = b""
                elif len(buffer) > _LOG_LINE_LIMIT:
                    self._warn_line_truncated(prefix)
                    skipping = True
                    buffer = b""
        except asyncio.CancelledError:
            raise
        except Exception:  # a dead pipe must not crash the supervisor
            logger.debug("log forwarder for %s stopped", prefix, exc_info=True)
        finally:
            if buffer:
                relay(buffer)

    @staticmethod
    def _warn_line_truncated(prefix: str) -> None:
        logger.warning("[%s] <log line exceeded the buffer limit; truncated>", prefix)

    def hold_restarts(self) -> None:
        """Respawn nothing and kill nothing as hung from here on: a shutdown has begun.

        ``stop()`` runs only once the proxy has drained. Until then a worker
        that got the shutdown signal as well (systemd signals the whole control
        group, a Windows console every process attached to it) would look
        crashed and be started again, or, with its port closed, look hung.
        """
        self._stop_event.set()

    def kill(self) -> None:
        """SIGKILL every worker, and on POSIX what it started, without waiting."""
        for proc in self._processes.values():
            if proc.returncode is not None:
                continue
            if sys.platform == "win32":
                proc.kill()
            else:
                with contextlib.suppress(ProcessLookupError):
                    os.killpg(proc.pid, signal.SIGKILL)

    async def stop(self) -> None:
        """Shut down every worker; graceful only where the platform allows it.

        POSIX: SIGTERM every worker (``terminate()``), wait up to
        ``shutdown_timeout`` for monitors to observe the exit, then SIGKILL
        any still alive — the wait gives a worker's ASGI lifespan a real
        chance to run before the hard kill.

        Windows has no signal delivery on ``subprocess.Popen``: both
        ``terminate()`` and ``kill()`` call ``TerminateProcess`` — an
        immediate, unmaskable hard kill with no softer first step and no
        harder second one. The final SIGKILL pass is skipped there: it would
        be the exact same call already made, and running it anyway would
        misrepresent a no-op as a stronger escalation.

        Monitors are allowed to observe the termination and return on their own
        (so a monitor mid-respawn finishes registering its process); they're
        cancelled only as a timeout backstop. A final reap sweep then waits
        for every tracked process to exit, including any spawned during
        shutdown. What an exited worker left running in its process group is
        ended too (POSIX only). A descendant that left the group is neither
        waited for nor killed, whatever pipes of the worker it still holds.
        """
        self._stopping = True
        self._stop_event.set()  # wakes any monitor mid-restart-backoff
        for watch in self._start_watches.values():
            watch.cancel()

        for proc in self._processes.values():
            if proc.returncode is None:
                proc.terminate()

        # Let monitors exit naturally; cancel only if they overrun the timeout.
        if self._monitor_tasks:
            slow = asyncio.get_running_loop().call_later(_SLOW_STOP, self._name_slow_stops)
            try:
                await asyncio.wait_for(
                    asyncio.gather(*self._monitor_tasks, return_exceptions=True),
                    timeout=self._shutdown_timeout,
                )
            except TimeoutError:
                logger.warning(
                    "monitors did not settle in %.0fs; cancelling", self._shutdown_timeout
                )
                for task in self._monitor_tasks:
                    task.cancel()
                await asyncio.gather(*self._monitor_tasks, return_exceptions=True)
            finally:
                slow.cancel()

        # Final reap: escalate anything still alive (POSIX only — see the
        # docstring above), then wait for every tracked process (covers late
        # respawns) to exit.
        if sys.platform != "win32":
            for proc in self._processes.values():
                if proc.returncode is None:
                    proc.kill()

        async def settle(proc: asyncio.subprocess.Process) -> None:
            await _exited(proc)
            await self._end_group(proc)

        await asyncio.gather(
            *(settle(proc) for proc in self._processes.values()), return_exceptions=True
        )

        await self._drain_log_tasks(self._log_tasks)
        for proc in self._processes.values():
            self._close_transport(proc)
        for watch in self._start_watches.values():  # a late respawn's among them
            watch.cancel()
        await asyncio.gather(*self._start_watches.values(), return_exceptions=True)
        self._start_watches.clear()
        self._monitor_tasks.clear()
        self._log_tasks.clear()
        self._instance_log_tasks.clear()

    def _name_slow_stops(self) -> None:
        left = [name for name, proc in self._processes.items() if proc.returncode is None]
        if left:
            logger.info(
                "still waiting for %s to stop, %gs at most", ", ".join(left), self._shutdown_timeout
            )


# ---------------------------------------------------------------------------
# Top-level orchestration entry point
# ---------------------------------------------------------------------------


def _rules_from_specs(specs: list[WorkerSpec]) -> list[RoutingRule]:
    """Build the reverse-proxy routing table: one rule per module, carrying
    every replica's backend.

    Each module's public prefix (``/orders``) maps to ALL of its worker
    replicas' loopback backends (``http://127.0.0.1:9001``, ``:9002``, ...).
    ``RoutingRule.next_backend()`` round-robins HTTP traffic across them per
    request, and ``/_modulith/health`` reports the module healthy if any one
    replica is — the broker already load-shares event consumption across
    replicas via the shared consumer group; this is what makes HTTP traffic
    and health checks reach every replica too, not just the first.

    A worker that several modules share (``own_process``) gets one rule per
    module, all naming that worker, so each prefix reaches it and its identity
    is checked under the worker's own name. A module ``own_process`` gave a
    worker of its own keeps that mark on its rule, for readiness.
    """
    from .proxy import RoutingRule

    return [
        RoutingRule(
            prefix=f"/{module}",
            backend_url=f"http://127.0.0.1:{spec.port}",
            backend_urls=tuple(f"http://127.0.0.1:{port}" for port in _replica_ports(spec)),
            worker=spec.module_name,
            own_process=spec.own_process,
        )
        for spec in specs
        for module in spec.module_name.split(",")
    ]


def _trusting_forwarded_headers(app: Any, allowed: str) -> Any:
    """``app`` behind uvicorn's proxy-headers middleware for the peers ``allowed`` lists.

    The first request that brings those headers from any other peer logs one
    WARNING. Behind an ingress the operator did not list, every client would
    otherwise become the ingress and https become http with nothing to say so.
    """
    from uvicorn.middleware.proxy_headers import ProxyHeadersMiddleware

    trusting: Any = ProxyHeadersMiddleware(app, trusted_hosts=allowed)
    warned = False

    async def serve(scope: Any, receive: Any, send: Any) -> None:
        nonlocal warned
        if not warned and scope["type"] != "lifespan" and scope.get("client"):
            peer = scope["client"][0]
            # uvicorn before 0.31 keeps the hosts in a plain set, "*" included.
            trusted = peer in trusting.trusted_hosts or "*" in trusting.trusted_hosts
            if not trusted and any(
                name in (b"x-forwarded-for", b"x-forwarded-proto") for name, _ in scope["headers"]
            ):
                warned = True
                logger.warning(
                    "ignored X-Forwarded-For/X-Forwarded-Proto from %s, which "
                    "FORWARDED_ALLOW_IPS does not list. If that is your ingress or load "
                    "balancer, set FORWARDED_ALLOW_IPS to its address or network: until "
                    "then workers take it for every client, and https for http. If it is a "
                    "client, ignoring them is right. Logged once.",
                    peer,
                )
        await trusting(scope, receive, send)

    return serve


class Restart(asyncio.Event):
    """The ``restart`` of ``run_supervised``: set to end one run and start the next.

    A shutdown signal is final. ``shut_down()`` clears the event, and setting it
    does nothing from then on, however long the workers take to stop.

    ``sockets`` are the listening sockets an earlier ``Restart`` left. A client
    that connects between two runs then waits for the next proxy instead of
    being refused. Whoever does not start again closes them. Empty on Windows,
    where the loop of the next run cannot take a socket over.
    """

    def __init__(self, sockets: Iterable[socket.socket] = ()) -> None:
        super().__init__()
        self.sockets = list(sockets)
        self.shutting_down = False

    def set(self) -> None:
        if not self.shutting_down:
            super().set()

    def shut_down(self) -> None:
        self.shutting_down = True
        self.clear()


def _url(host: str, port: int) -> str:
    """The address to open for a server bound to ``host``."""
    host = {"0.0.0.0": "127.0.0.1", "::": "::1"}.get(host, host)
    return f"http://[{host}]:{port}" if ":" in host else f"http://{host}:{port}"


async def _serve_uvicorn(
    app: Any,
    host: str,
    port: int,
    *,
    on_signal: Callable[[int], None] | None = None,
    on_listening: Callable[[int], None] | None = None,
    restart: Restart | None = None,
) -> None:
    """Default proxy server: run uvicorn until a shutdown signal arrives.

    uvicorn installs its own SIGINT/SIGTERM handlers and ``serve()`` returns
    when one fires, which lets ``run_supervised`` fall through to its
    ``finally`` and stop the workers cleanly. ``on_signal`` is called with each
    signal as it arrives, before the drain, and ``on_listening`` with the bound
    port, which ``--port 0`` leaves to the system, once the proxy accepts
    connections. Setting ``restart`` ends the server like a signal does, with
    ``_RESTART_TIMEOUT`` for the requests in flight.

    The proxy logs at whatever level this process's root logger is set to
    (uvicorn's ``Config`` takes a numeric level as readily as a name), rather
    than a hardcoded one: the CLI's ``--log-level`` sets that root level, and
    a proxy that ignored it would keep narrating every forwarded request into
    an operator's deliberately quiet terminal.

    Each request is one INFO line, uvicorn's access line with the module that
    answered (``modulith.proxy.answered_by``) added at its end. The line httpx
    writes for the forwarded request, and for each identity and readiness probe,
    names the worker's address and shows at DEBUG only (see ``quiet_httpx``).
    None of them carries a query string: the proxy sees every client's request,
    and tokens passed as query parameters must not reach the logs. Each worker
    does the same in ``create_app``.

    After a shutdown signal, requests still in flight get ``_SHUTDOWN_TIMEOUT``
    seconds to finish, the time ``stop()`` then gives the workers, before
    uvicorn cancels them, each with one WARNING that names it; one waiting on a
    worker that never answers would otherwise hold the proxy, and every worker
    behind it, up for good.

    The proxy trusts ``X-Forwarded-For`` and ``X-Forwarded-Proto`` only from
    the addresses in ``FORWARDED_ALLOW_IPS``, and from no one when it is unset:
    uvicorn's own default trusts 127.0.0.1, which would let any client on this
    host (an SSH tunnel, ``kubectl port-forward``) choose the client address
    and scheme the proxy forwards to every worker. See
    ``_trusting_forwarded_headers``.
    """
    import uvicorn
    from uvicorn.config import LOGGING_CONFIG
    from uvicorn.logging import AccessFormatter

    from .proxy import InterruptedRequestFilter, answered_by

    class ProxyAccessFormatter(AccessFormatter):
        def formatMessage(self, record: logging.LogRecord) -> str:
            return super().formatMessage(record) + answered_by.get()

    log_config = copy.deepcopy(LOGGING_CONFIG)
    log_config["formatters"]["access"]["()"] = ProxyAccessFormatter
    keep_alive = os.environ.get("UVICORN_TIMEOUT_KEEP_ALIVE", "")
    config = uvicorn.Config(
        _trusting_forwarded_headers(app, os.environ.get("FORWARDED_ALLOW_IPS", "")),
        host=host,
        port=port,
        log_config=log_config,
        log_level=logging.getLogger().getEffectiveLevel(),
        timeout_keep_alive=int(keep_alive) if keep_alive.isdecimal() else KEEP_ALIVE_S,
        timeout_graceful_shutdown=_SHUTDOWN_TIMEOUT,
        proxy_headers=False,
    )
    install_access_log_filter()
    install_filter_once("uvicorn.error", InterruptedRequestFilter())
    quiet_uvicorn_lifecycle()
    quiet_httpx()

    class Server(uvicorn.Server):
        async def startup(self, sockets: list[socket.socket] | None = None) -> None:
            await super().startup(sockets=sockets)
            if self.started and on_listening is not None:
                on_listening(self.servers[0].sockets[0].getsockname()[1])

        def handle_exit(self, sig: int, frame: FrameType | None) -> None:
            if on_signal is not None:
                on_signal(sig)
            super().handle_exit(sig, frame)

    server = Server(config)
    inherited = restart.sockets if restart is not None else []

    async def exit_on(restart: Restart) -> None:
        await restart.wait()
        while not server.started:  # older uvicorn leaks its sockets if told to exit sooner
            await asyncio.sleep(_EXIT_POLL_INTERVAL)
        config.timeout_graceful_shutdown = _RESTART_TIMEOUT
        if os.name == "posix":
            restart.sockets = [sock.dup() for s in server.servers for sock in s.sockets]
        server.should_exit = True

    exiting = asyncio.create_task(exit_on(restart)) if restart is not None else None
    try:
        await server.serve(inherited or None)
        if not server.started and server.lifespan.should_exit:
            raise SystemExit(3)  # older uvicorn returns as if the server had run
    except SystemExit as exc:
        # uvicorn exits 3 for a failed bind and for a failed app startup alike,
        # and older versions 1; a port still in use afterwards says which one it was.
        if exc.code in (1, 3) and _proxy_port_in_use(host, port):
            raise _port_in_use_error(port) from None
        raise
    finally:
        if exiting is not None:
            exiting.cancel()


def _is_loopback_host(host: str) -> bool:
    """Whether ``host`` only accepts connections from this machine."""
    return host in ("127.0.0.1", "localhost", "::1")


def _env_flag(name: str) -> bool:
    """Boolean env-var read, unset (or empty) meaning False.

    Delegates to ``config._env_bool`` so the supervisor and the application
    configuration parse the same spellings and reject the same garbage. A
    lenient parser here would be a safety downgrade: ``MODULITH_PRODUCTION=ture``
    raises in ``load_configuration()`` but would silently resolve to False in
    this process, quietly turning production hardening (the actuator's token
    requirement) off.
    """
    from .config import _env_bool

    return _env_bool(name) is True


def _env_positive_int(name: str, default: int) -> int:
    """Read a positive-integer env var; anything else is a configuration error."""
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    from .config import ConfigurationError

    if not raw.isdigit() or int(raw) < 1:
        raise ConfigurationError(f"{name} must be a positive integer, got {raw!r}")
    return int(raw)


def _resolve_actuator(
    *, mode: str, production: bool, host: str, token: str | None
) -> tuple[bool, str | None]:
    """Resolve ``actuator_mode`` into ``(enabled, token)`` for create_proxy_app.

    - ``"disabled"``: actuator unmounted; token is moot.
    - ``"open"``: explicit opt-out — always open, even if a token happens to
      be configured (e.g. for other, unrelated purposes).
    - ``"token"``: token-guarded is mandatory; refuse to start without one.
    - ``"auto"`` (default): a loopback-only, non-production proxy stays open
      for dev convenience. Otherwise — production, or bound to a host
      reachable from outside this machine — a token is required, because
      leaving actuator metadata (topology, health) open on a network-reachable
      production proxy is a real information disclosure. With no token
      configured the actuator is left unmounted rather than the whole
      application refused a start: ``modulith run`` binds ``0.0.0.0`` by
      default, so refusing would make the documented production command
      unstartable out of the box, and nothing is exposed either way. Set
      ``actuator_mode="token"`` to make the missing token fatal instead.
    """
    from .config import ConfigurationError

    if mode == "disabled":
        return False, None
    if mode == "open":
        return True, None
    if mode == "token":
        if not token:
            raise ConfigurationError(
                "actuator_mode='token' requires a bearer token: set "
                "MODULITH_ACTUATOR_TOKEN or pass actuator_token=... to "
                "run_supervised()."
            )
        return True, token
    # "auto"
    if (production or not _is_loopback_host(host)) and not token:
        logger.warning(
            "actuator disabled: /_modulith/* answers 404, because %s and no token is "
            "configured. Set MODULITH_ACTUATOR_TOKEN to serve it with a token, or "
            "actuator_mode='open' to serve it to anyone.",
            "production is on" if production else f"the proxy listens on {host!r}",
        )
        return False, None
    return True, token


def _check_proxy_port(specs: list[WorkerSpec], proxy_port: int) -> None:
    """Refuse a proxy port that any worker replica is also assigned.

    Compared by port alone, whatever the proxy host: workers bind 127.0.0.1,
    which a wildcard or loopback proxy bind overlaps. A proxy bound to a
    specific non-loopback address would not actually collide, but is refused
    too; moving either port costs less than debugging one module that never
    binds while its prefix proxies back into the proxy.
    """
    from .config import ConfigurationError

    for spec in specs:
        if proxy_port in _replica_ports(spec):
            raise ConfigurationError(
                f"proxy port {proxy_port} is also assigned to worker {spec.module_name!r} "
                f"(ports {spec.port}-{spec.port + max(1, spec.worker_count) - 1}); "
                "choose another --port or move the workers with --worker-port-base, "
                "[tool.modulith] worker_port_base or MODULITH_WORKER_PORT_BASE"
            )


def _check_replica_overlap(specs: list[WorkerSpec]) -> None:
    """Refuse two replicas assigned the same port.

    Derived specs are consecutive and never overlap; hand-built ones can. The
    later replica would never bind and its prefix would reach the earlier
    one's worker.
    """
    from .config import ConfigurationError

    owners: dict[int, str] = {}
    for spec in specs:
        for port in _replica_ports(spec):
            if port in owners:
                raise ConfigurationError(
                    f"workers {owners[port]!r} and {spec.module_name!r} are both assigned "
                    f"port {port}; give each replica its own port"
                )
            owners[port] = spec.module_name


async def _await_worker_ports(specs: list[WorkerSpec]) -> None:
    """Refuse a worker port another program holds: that worker would never bind,
    and restart until the crash-loop breaker abandons its module.

    The holder may be a worker of an earlier run whose supervisor was killed,
    which is about to exit, so a held port is first given that time.
    """
    from .config import ConfigurationError

    started = time.monotonic()
    for spec in specs:
        for port in _replica_ports(spec):
            warned = False
            while _port_held(port):
                answers = await _health_answer(_WORKER_HOST, port, 1.0)
                bound = _ANSWERING_HOLDER_SECONDS if answers else _SILENT_HOLDER_SECONDS
                if time.monotonic() - started >= bound:
                    raise ConfigurationError(
                        f"worker port {port} ({spec.module_name}) is already in use, perhaps by "
                        "another modupy app; move the workers with --worker-port-base, "
                        "[tool.modulith] worker_port_base or MODULITH_WORKER_PORT_BASE"
                    )
                if not warned:
                    warned = True
                    logger.warning(
                        "worker port %d (%s) is already in use, by another program or by a "
                        "worker of an earlier run that is still stopping; waiting up to %gs "
                        "for it. To use other ports, start with --worker-port-base",
                        port,
                        spec.module_name,
                        bound,
                    )
                await asyncio.sleep(_PORT_POLL_INTERVAL)


async def run_supervised(
    specs: list[WorkerSpec],
    proxy_host: str,
    proxy_port: int,
    *,
    supervisor: Supervisor | None = None,
    serve: Callable[[Any, str, int], Awaitable[None]] | None = None,
    actuator_token: str | None = None,
    actuator_mode: str | None = None,
    production: bool | None = None,
    liveness_timeout: float | None = None,
    restart: Restart | None = None,
) -> None:
    """Run the supervisor + reverse proxy together.

    Spawns one worker subprocess per module (via the Supervisor), builds a
    reverse proxy whose routing table maps each module's prefix to its
    worker's port, and serves that proxy on ``(proxy_host, proxy_port)`` until
    a shutdown signal arrives. On the way out — normal exit *or* exception —
    the workers are always stopped so none are orphaned.

    ``actuator_token`` guards the proxy's ``/_modulith/*`` actuator endpoints
    with a bearer token. ``actuator_mode`` (``"auto"`` | ``"token"`` |
    ``"open"`` | ``"disabled"``) governs when that token is required — see
    ``_resolve_actuator``. Neither passed explicitly falls back to the
    ``MODULITH_ACTUATOR_TOKEN`` / ``MODULITH_ACTUATOR_MODE`` /
    ``MODULITH_PRODUCTION`` environment variables (mirroring
    ``Configuration``'s own env resolution), so production deployments can
    enable the guard without code changes.

    ``MODULITH_PROXY_MAX_BODY_BYTES`` raises the proxy's request-body cap
    (10 MiB by default) — the proxy buffers each request body in memory, so
    the cap exists, but an app with large uploads has no other way past it
    from ``modulith run``.

    ``MODULITH_PROXY_MAX_CONNECTIONS`` bounds the proxy's concurrent upstream
    connections to each worker replica (1000 by default). Each in-flight
    proxied request, including a long-poll or streaming response, holds one
    until it finishes or its client disconnects.

    ``liveness_timeout`` (``[tool.modulith] worker_liveness_timeout_seconds``)
    turns on the default supervisor's liveness watchdog: a worker whose
    ``/health`` stays unanswered that long, once it is listening, is killed
    and restarted (see ``Supervisor._watch_liveness``). An injected
    ``supervisor`` keeps its own setting.

    Each call generates a random deployment token and adds it to every spec's
    ``env`` as ``MODULITH_DEPLOYMENT_TOKEN`` (mutating the specs, so an injected
    supervisor built from them passes it on too). Workers echo it on
    ``/health``, and the proxy reports any backend that does not as a
    ``"foreign deployment"`` rather than healthy.

    Raises ``ConfigurationError`` before spawning anything when ``proxy_port``
    equals any worker replica's port (see ``_check_proxy_port``), when two
    replicas share a port, when another process already listens on
    ``(proxy_host, proxy_port)`` (with the default server), or when one keeps a
    worker's port (with the default supervisor, see ``_await_worker_ports``).

    ``restart`` is for a caller that starts the deployment again (``modulith
    dev`` on a source change): setting it stops the proxy and the workers as a
    shutdown signal does, only sooner. A shutdown signal clears it for good, so
    it is still set on return exactly when the caller should start again. It
    also keeps the proxy's port open until then.

    ``supervisor`` and ``serve`` are injection seams for testing; production
    callers pass neither and get a real Supervisor plus a uvicorn server.
    """
    from .proxy import DEFAULT_MAX_CONNECTIONS, DEFAULT_MAX_REQUEST_BODY_BYTES, create_proxy_app

    if actuator_token is None:
        actuator_token = os.environ.get("MODULITH_ACTUATOR_TOKEN") or None
    if actuator_mode is None:
        actuator_mode = os.environ.get("MODULITH_ACTUATOR_MODE") or "auto"
    if production is None:
        production = _env_flag("MODULITH_PRODUCTION")

    actuator_enabled, actuator_token = _resolve_actuator(
        mode=actuator_mode, production=production, host=proxy_host, token=actuator_token
    )

    _check_proxy_port(specs, proxy_port)
    _check_replica_overlap(specs)
    # The default server binds the proxy after the workers are spawned, so a
    # busy port would otherwise surface as uvicorn's exit 3 with workers running.
    # An injected ``serve`` binds nothing of ours, so there is nothing to probe.
    # The sockets a ``Restart`` brings along are the port's holder.
    kept_open = restart is not None and restart.sockets
    if serve is None and not kept_open and _proxy_port_in_use(proxy_host, proxy_port):
        raise _port_in_use_error(proxy_port)
    # Likewise an injected supervisor, which need not bind the specs' ports.
    if supervisor is None:
        await _await_worker_ports(specs)

    deployment_token = secrets.token_hex(16)
    for spec in specs:
        spec.env = {**(spec.env or {}), "MODULITH_DEPLOYMENT_TOKEN": deployment_token}

    sup = (
        supervisor
        if supervisor is not None
        else Supervisor(specs, liveness_timeout=liveness_timeout)
    )
    rules = _rules_from_specs(specs)

    # Once a worker exits, its port may be bound by another process, so the
    # proxy re-probes /health before forwarding to it again.
    def forget_identity(port: int) -> None:
        url = f"http://127.0.0.1:{port}"
        for rule in rules:
            if url in rule.backend_urls:
                rule.forget_identity(url)

    sup.add_spawn_listener(forget_identity)
    proxy_app = create_proxy_app(
        rules,
        actuator_token=actuator_token,
        actuator_enabled=actuator_enabled,
        max_request_body_bytes=_env_positive_int(
            "MODULITH_PROXY_MAX_BODY_BYTES", DEFAULT_MAX_REQUEST_BODY_BYTES
        ),
        failed_instances=sup.failed_instances,
        starting_instances=sup.starting_instances,
        deployment_token=deployment_token,
        max_connections=_env_positive_int(
            "MODULITH_PROXY_MAX_CONNECTIONS", DEFAULT_MAX_CONNECTIONS
        ),
    )
    interrupts = 0

    def note_signal(sig: int, _frame: FrameType | None = None) -> None:
        """Act on a shutdown signal as it arrives; the second Ctrl-C kills the workers."""
        nonlocal interrupts
        if restart is not None:
            restart.shut_down()
        sup.hold_restarts()
        interrupts += sig == signal.SIGINT
        if interrupts > 1:
            sup.kill()

    announcing: asyncio.Task[None] | None = None

    def announce(port: int) -> None:
        nonlocal announcing
        announcing = asyncio.create_task(sup.announce_ready(_url(proxy_host, port)))

    serve_fn = (
        serve
        if serve is not None
        else functools.partial(
            _serve_uvicorn, on_signal=note_signal, on_listening=announce, restart=restart
        )
    )

    # A SIGTERM/SIGINT arriving after workers are spawned but before serve_fn
    # (uvicorn) installs its own handlers would hit Python's default signal
    # disposition (immediate process death), skipping the finally below and
    # orphaning the just-spawned workers. Install a handler for that window
    # that cancels this coroutine's own task so `finally: sup.stop()` still
    # runs.
    #
    # uvicorn takes the signal over with ``signal.signal()``, which replaces
    # the Python-level disposition but leaves asyncio's add_signal_handler
    # registration — and the wakeup fd that drives it — in place, so BOTH
    # callbacks fire on one signal. Cancelling the task then throws straight
    # into ``Server.main_loop``, and ``Server.shutdown()`` never runs:
    # listening sockets stay open, in-flight requests die mid-response with a
    # 500, and the app's lifespan shutdown is skipped. So the Python-level
    # disposition here is ``_note_arrival``, which runs only for a signal that
    # arrives before anything replaces it, and the callback stands down for
    # any other signal: whoever replaced it saw that one and owns the
    # shutdown. The callback runs at a later loop turn, by which time serve_fn
    # may have taken the signal over without seeing a signal _note_arrival
    # took; that one is raised again for serve_fn's handler. Nobody replacing
    # it (a serve_fn that installs no handlers) still gets the cancel, which
    # is what keeps the spawn window covered. Either way the supervisor
    # learns at once that shutdown has begun.
    loop = asyncio.get_running_loop()
    main_task = asyncio.current_task()
    shutdown_signalled = False
    installed_signals: list[signal.Signals] = []
    # Signals _note_arrival took that the callback has not acted on yet.
    unseen: list[int] = []

    def _note_arrival(signum: int, frame: FrameType | None) -> None:
        # Called by a replacement handler that chains to this one, the signal
        # was seen by that handler; raising it again would loop.
        if signal.getsignal(signum) is _note_arrival:
            unseen.append(signum)

    def _handle_shutdown_signal(sig: signal.Signals) -> None:
        nonlocal shutdown_signalled
        if sig not in unseen:
            if serve is not None:  # its handler does not call note_signal
                sup.hold_restarts()
            return
        unseen.remove(sig)
        handler = signal.getsignal(sig)
        if handler is not _note_arrival and callable(handler):
            signal.raise_signal(sig)
            return
        shutdown_signalled = True
        note_signal(sig)
        if main_task is not None:
            main_task.cancel()

    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, _handle_shutdown_signal, sig)
        except (NotImplementedError, RuntimeError):
            # No signal support (Windows) or not the main thread: a signal in
            # the spawn window can still orphan the workers there.
            continue
        installed_signals.append(sig)
        signal.signal(sig, _note_arrival)

    # start() sits INSIDE the try: Supervisor.start() has no mid-loop
    # rollback, so a partial-spawn failure (e.g. the 3rd of 5 workers fails
    # to exec) would otherwise never reach stop() and the already-spawned
    # workers would be orphaned. stop() is safe on a partial
    # start — it only reaps what _spawn registered.
    try:
        await sup.start()
        await serve_fn(proxy_app, proxy_host, proxy_port)
    except asyncio.CancelledError:
        if not shutdown_signalled:
            raise
    finally:
        # The proxy is gone, and uvicorn's handlers with it, but stopping the
        # workers can take a while: a second Ctrl-C has to end that too, and a
        # signal must not end this process with workers still running. Plain
        # handlers, not the loop's, which would also run for the signals uvicorn
        # raises again after its own shutdown and that are still queued here.
        previous: dict[signal.Signals, Any] = {}
        for sig in installed_signals:
            loop.remove_signal_handler(sig)
            previous[sig] = signal.signal(sig, note_signal)
        if unseen and restart is not None:  # taken since the server gave its handlers back
            restart.shut_down()
        if announcing is not None:
            announcing.cancel()
        restarting = restart is not None and restart.is_set()
        if restarting:
            sup._shutdown_timeout = _RESTART_TIMEOUT
        try:
            await sup.stop()
            if not restarting:
                logger.info("supervisor stopped")
        finally:
            for sig, handler in previous.items():
                signal.signal(sig, handler)


def _log_http_surface(package: str, names: list[str]) -> None:
    """Report the deployment's HTTP surface before any worker is spawned.

    A worker mounts exactly one thing — its module package's ``router``
    attribute — under ``/<module>``. A module whose ``APIRouter`` lives in a
    submodule (``orders/api.py``) and is never re-exported from
    ``orders/__init__.py`` therefore serves nothing, while its worker still
    starts and still reports healthy: every request the proxy forwards to it
    404s.

    Discovery has already imported every module package into this process, so
    presence is read from ``sys.modules`` and nothing is imported here. A
    module missing from it (a custom discovery hook that doesn't import) is
    left out rather than reported as router-less.

    Severity follows what this process — the only one that sees every module —
    can actually conclude. A deployment where NO module exposes a ``router``
    serves no HTTP at all behind the proxy and is unambiguously wrong, so it
    warns. One router-less module among others is ordinary (a listener-only
    module is a first-class shape), so it stays at INFO instead of training
    operators to ignore the warning. One whose ``router`` is its ``router.py``
    is no such shape, and is named in a warning of its own.
    """
    inspected = [
        (name, sys.modules[f"{package}.{name}"])
        for name in names
        if f"{package}.{name}" in sys.modules
    ]
    with_router = [name for name, mod in inspected if module_router(mod) is not None]
    without_router = [name for name, mod in inspected if module_router(mod) is None]
    if not without_router:
        return
    for name, mod in inspected:
        if hint := unexported_router_hint(mod):
            logger.warning("every request to /%s will answer 404: %s", name, hint)
    if with_router:
        logger.info(
            "module(s) with no 'router' attribute serve no HTTP routes: %s (serving: %s)",
            ", ".join(without_router),
            ", ".join(with_router),
        )
        return
    logger.warning(
        "no module exposes a 'router' attribute (%s): each worker mounts "
        "<module>.router under /<module>, so the proxy will answer 404 to "
        "every request. Re-export each module's APIRouter from its package, "
        "e.g. 'from .api import router' in %s/<module>/__init__.py.",
        ", ".join(without_router),
        package.replace(".", "/"),
    )


def discover_module_names(package: str, contracts_module: str = "contracts") -> list[str]:
    """Sorted names of the package's modules that run as workers."""
    from .manager import create_plugin_manager

    pm = create_plugin_manager()
    module_infos = pm.hook.modulith_discover_modules(app_package=package) or []
    return sorted(m.name for m in module_infos if m.name != contracts_module)


# Windows allows 32767 characters for one environment variable, name included.
_MAX_ENV_VALUE_CHARS = 32_000


def derive_specs_from_config(config: dict[str, Any]) -> list[WorkerSpec]:
    """Read application config, discover modules, build one WorkerSpec each.

    ``config`` is a ``[tool.modulith]``-shaped dict:
      - ``package``  — application root package (required)
      - ``modules``  — the module names, already discovered by the caller
        (optional; without it this process discovers them, importing every
        module, which ``modulith run`` avoids by inspecting the application
        in a subprocess, see ``modulith._inspect``)
      - ``workers``  — ``{module_name: count}`` plus optional ``default``
      - ``isolate``  — restrict to this subset of modules (optional)
      - ``own_process`` — the modules that get a worker of their own; every
        other module then shares one worker, named by its modules joined
        with commas and run with the largest replica count among them
        (optional; without it each module gets its own worker)
      - ``consumers`` — ``{event type: [module names]}``, the modules whose
        listeners consume each fully-qualified event type, as
        ``modulith._inspect`` reports them (optional). Every worker gets it as
        ``MODULITH_EVENT_CONSUMERS`` and keeps the events that only its own
        modules consume in memory; without it, a worker sends every event to
        the broker

    Every ``workers`` key other than ``default`` and every ``isolate`` and
    ``own_process`` entry must name a discovered, non-contract module; anything else raises
    ``ConfigurationError`` listing the valid names rather than being ignored.
      - ``contracts_module`` — the shared-types package (default
        ``"contracts"``), which discovery lists as a module but which gets no
        worker of its own: it exposes no router and no listeners, so a process
        for it would host nothing while shifting every real module's port by
        one and publishing a dead ``/contracts`` prefix on the proxy.

    Ports are assigned from ``worker_port_base`` (default 9001), incrementing
    by each module's worker_count so replicas never collide; a module whose
    last replica port would pass 65535 raises ``ConfigurationError``.

    A module ``own_process`` splits out of the shared worker gets
    ``WorkerSpec.own_process``, so readiness stays 200 while only such modules
    are down. When ``own_process`` names every module there is no shared
    worker, and no spec is marked.

    When it discovers the modules itself, it also reports the resulting HTTP
    surface (see ``_log_http_surface``): this is then the only process that
    sees every module, so it is where "nothing in this deployment exposes a
    router" can be said at all. Given ``modules``, the process that discovered
    them reports it instead.
    """
    package = config.get("package")
    if not package:
        raise ValueError(
            "derive_specs_from_config requires a 'package' key "
            "(set [tool.modulith].package or pass it explicitly)"
        )

    given_names = config.get("modules")
    names = (
        list(given_names)
        if given_names is not None
        else discover_module_names(package, config.get("contracts_module") or "contracts")
    )
    workers = config.get("workers") or {}
    isolate = config.get("isolate")
    own_process = config.get("own_process")

    for option, given in (
        ("workers", [k for k in workers if k != "default"]),
        ("isolate", list(isolate or ())),
        ("own_process", list(own_process or ())),
    ):
        unknown = [n for n in given if n not in names]
        if unknown:
            from .config import ConfigurationError

            raise ConfigurationError(
                f"{option} names {', '.join(repr(n) for n in unknown)}, which "
                f"{'is not a module' if len(unknown) == 1 else 'are not modules'} "
                f"of package {package!r}; discovered modules: {', '.join(names) or 'none'}"
            )

    worker_env = dict(config.get("env") or {})
    if config.get("consumers") is not None:
        known = json.dumps({"modules": names, "consumers": config["consumers"]})
        # A worker without it sends every event, which is safe; one whose
        # environment is over the operating system's limit does not start.
        if len(known) <= _MAX_ENV_VALUE_CHARS:
            worker_env["MODULITH_EVENT_CONSUMERS"] = known

    if isolate:
        wanted = set(isolate)
        names = [n for n in names if n in wanted]

    if given_names is None:
        _log_http_surface(package, names)

    default_count = int(workers.get("default", 1))
    if default_count < 1:
        raise ValueError(f"[tool.modulith.workers] default must be >= 1, got {default_count}")

    groups: list[list[str]] = []
    shared: list[str] = []
    for name in names:
        if not own_process or name in own_process:
            groups.append([name])
        else:
            if not shared:
                groups.append(shared)
            shared.append(name)

    specs: list[WorkerSpec] = []
    port = int(config.get("worker_port_base") or 9001)
    for group in groups:
        counts = [int(workers.get(member, default_count)) for member in group]
        for member, count in zip(group, counts, strict=True):
            if count < 1:
                # Loud-config-error contract: the port counter advances by each
                # module's count, so a 0/negative entry would silently assign a
                # later module the same (or an earlier) port as this one.
                raise ValueError(
                    f"[tool.modulith.workers] {member} must be >= 1, got {count} — "
                    "a module cannot run zero worker processes"
                )
        name = ",".join(group)
        count = max(counts)
        if port + count - 1 > 65535:
            from .config import ConfigurationError

            raise ConfigurationError(
                f"module {name!r} starts at worker port {port} with {count} replicas, "
                "which runs past port 65535; lower worker_port_base or the replica counts"
            )
        specs.append(
            WorkerSpec(
                module_name=name,
                package=package,
                port=port,
                worker_count=count,
                env=worker_env.copy() or None,
                # Naming every module leaves no shared worker, which is the
                # layout without own_process, readiness included.
                own_process=bool(shared) and group is not shared,
            )
        )
        port += count
    return specs


__all__ = [
    "Supervisor",
    "WorkerSpec",
    "_rules_from_specs",
    "derive_specs_from_config",
    "run_supervised",
]
