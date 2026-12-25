"""The `modulith doctor` command implementation.

Reports operational and architectural health of a modulith application, from
the configuration `modulith run` would start it with. Useful for first-run
sanity checks, as a deploy gate and for ongoing monitoring.

The checks:

  1. Configuration — where the settings came from, and names modupy does not read
  2. Modules — what discovery found, and the warnings importing it logged
  3. Workers — whether `modulith run` can start the process topology's workers
  4. Broker connection — whether the configured broker answers
  5. Outbox health — whether its database answers, incomplete/dead-letter counts
  6. Boundary health — violation count, baseline drift
  7. Listener registration — declared vs actually registered
  8. Process-split readiness — % of cross-module interactions via events
  9. Schema drift — events whose definitions changed since the last check
 10. SHM notifier — whether each SHM broker's hint ring attached
 11. Actuator token — missing bearer token on a multi-process actuator proxy
 12. Single-host broker — a per-host broker (shm/sqlite) under a container runtime
 13. Redis retention — stream max_stream_len sizing and live backlog risk

Each check either reports OK with summary stats, surfaces a problem with what to
do about it, or says that it does not apply to this configuration. A check that
raises is reported as an error rather than aborting the run, so one broken check
never hides the others. A check that talks to a server gives up after a few
seconds.
"""

from __future__ import annotations

import ast
import asyncio
import hashlib
import json
import logging
import os
import textwrap
import threading
from collections.abc import Awaitable, Callable, Coroutine, Iterable, Iterator
from concurrent.futures import Future, InvalidStateError, ThreadPoolExecutor
from contextlib import contextmanager, suppress
from dataclasses import dataclass, field
from functools import partial
from pathlib import Path
from typing import Any, TypeVar

from ._error_text import error_text, is_store_error, masked_url, store_failure
from .builtin._source import shared_scan
from .runtime import Runtime
from .types import Violation

logger = logging.getLogger("modulith.doctor")

_BASELINE_PATH = Path(".modulith-baseline.json")
_SCHEMA_CACHE_PATH = Path(".modulith-schemas.json")

# Outbox-health thresholds (operate on unbounded counts from the store).
# A standing dead-letter pile this large is an outage; a large incomplete
# backlog means the retry loop can't keep up. Heuristics, not hard limits.
_DEAD_LETTER_ERROR_THRESHOLD = 100
_INCOMPLETE_BACKLOG_THRESHOLD = 1000

# An unresponsive store (network partition, stalled connection pool) must
# not hang `modulith doctor` forever — bound the query and report the
# timeout as an error instead.
_OUTBOX_HEALTH_TIMEOUT = 5.0
_BROKER_TIMEOUT = 5.0
# Closing what a check opened; a server that stopped answering is left alone.
_CLOSE_TIMEOUT = 1.0

# Same rationale for the live Redis backlog query — an unresponsive server
# falls back to the static verdict (see _check_redis_retention) instead of
# hanging. Ratio thresholds (backlog / max_stream_len) are heuristics: an
# undersized window is a slow-building risk, not a hard cutoff.
_REDIS_BACKLOG_TIMEOUT = 5.0
_REDIS_BACKLOG_WARN_RATIO = 0.5
_REDIS_BACKLOG_ERROR_RATIO = 0.9

# The port `modulith run` serves on when --port is not given.
_DEFAULT_RUN_PORT = 8000

_T = TypeVar("_T")


# ---------------------------------------------------------------------------
# Health report aggregation
# ---------------------------------------------------------------------------


@dataclass
class HealthCheck:
    """One named check with its status and findings."""

    name: str
    status: str  # "ok" | "warn" | "error"
    summary: str  # one-line summary
    details: list[str] = field(default_factory=list)  # multi-line if findings
    fix: str = ""  # what to type or change, when the details do not say it
    applies: bool = True  # False: this configuration has nothing to check here


@dataclass
class HealthReport:
    """Aggregated output of all checks."""

    checks: list[HealthCheck]
    # package, modules, topology, broker and outbox, as configuration resolved them.
    application: dict[str, Any] = field(default_factory=dict)

    @property
    def overall_status(self) -> str:
        """Worst status across all checks."""
        if any(c.status == "error" for c in self.checks):
            return "error"
        if any(c.status == "warn" for c in self.checks):
            return "warn"
        return "ok"


# ---------------------------------------------------------------------------
# Top-level doctor command
# ---------------------------------------------------------------------------


@contextmanager
def startup_warnings() -> Iterator[list[str]]:
    """Collect what modulith warns about while the application starts, for ``run_doctor``.

    The report then says everything once. Left out are the warnings a check
    repeats: those about unread names, and the start-up banner's. An
    application that does not start gets no report, so its warnings are logged.
    """
    held: list[logging.LogRecord] = []
    found: list[str] = []

    def log_held() -> None:
        while held:
            logging.getLogger().handle(held.pop(0))

    class Collector(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            held.append(record)
            if record.levelno >= logging.ERROR:
                log_held()
            elif record.funcName not in ("_warn_once", "_log_banner"):
                found.append(record.getMessage())

    modulith_logger = logging.getLogger("modulith")
    collector, propagate = Collector(logging.WARNING), modulith_logger.propagate
    modulith_logger.addHandler(collector)
    modulith_logger.propagate = False
    started = False
    try:
        yield found
        started = True
    finally:
        modulith_logger.removeHandler(collector)
        modulith_logger.propagate = propagate
        if not started:
            log_held()


def run_doctor(baseline_path: Path = _BASELINE_PATH, warnings: Iterable[str] = ()) -> HealthReport:
    """Bootstrap, run every health check, and return the aggregated report.

    ``baseline_path`` is the ratchet baseline file the boundary-health check
    compares violations against: the one ``modulith verify --baseline`` names.
    ``warnings`` is what ``startup_warnings`` collected around the bootstrap.

    Each check runs independently — an exception in one is captured as an
    error HealthCheck so the others still run.
    """
    from .runtime import _runtime

    _runtime.ensure_bootstrapped()
    checks: list[HealthCheck] = []

    def redis_retention(rt: Runtime) -> HealthCheck:
        # One wait for a server that does not answer is enough.
        broker = next(check for check in checks if check.name == "broker connection")
        return _check_redis_retention(rt, live=broker.status == "ok")

    checks_spec: list[tuple[str, Callable[[Runtime], HealthCheck]]] = [
        ("configuration", _check_configuration),
        ("modules", partial(_check_modules, warnings=list(warnings))),
        ("workers", _check_workers),
        ("broker connection", _check_broker_connection),
        ("outbox health", _check_outbox_health),
        ("boundary health", partial(_check_boundary_health, baseline_path=baseline_path)),
        ("listener registration", _check_listener_registration),
        ("process-split readiness", _check_split_readiness),
        ("schema drift", _check_schema_drift),
        ("shm notifier", _check_shm_notifier),
        ("actuator token", _check_actuator_token),
        ("single-host broker", _check_single_host_broker),
        ("redis retention", redis_retention),
    ]

    with shared_scan():
        for name, check in checks_spec:
            try:
                checks.append(check(_runtime))
            except Exception as exc:  # one broken check must not abort the rest
                logger.exception("doctor check %r failed", name)
                checks.append(
                    HealthCheck(
                        name=name, status="error", summary=f"check raised: {str(exc) or repr(exc)}"
                    )
                )
    cfg = _runtime.config
    assert cfg is not None  # ensure_bootstrapped guarantees this
    return HealthReport(
        checks,
        {
            "package": cfg.package,
            "modules": sorted(m.name for m in _runtime.modules),
            "topology": cfg.topology,
            "broker": cfg.broker,
            "outbox": cfg.outbox,
        },
    )


# ---------------------------------------------------------------------------
# Talking to a server
# ---------------------------------------------------------------------------


class _DaemonThreads(ThreadPoolExecutor):
    """Runs the event loop's name lookups. A resolver that does not answer cannot be
    interrupted, and neither ``asyncio.run`` nor the interpreter waits for these."""

    def submit(self, fn: Callable[..., _T], /, *args: Any, **kwargs: Any) -> Future[_T]:
        future: Future[_T] = Future()

        def work() -> None:
            with suppress(InvalidStateError):  # given up on meanwhile
                try:
                    future.set_result(fn(*args, **kwargs))
                except InvalidStateError:
                    raise
                except BaseException as exc:
                    future.set_exception(exc)

        threading.Thread(target=work, daemon=True).start()
        return future


def _within(
    seconds: float, question: Coroutine[Any, Any, _T], close: Callable[[], Awaitable[object]]
) -> _T:
    """The answer of a server, or ``TimeoutError`` after ``seconds``.

    ``close`` then runs on the same event loop, where the connections are.
    """

    async def ask() -> _T:
        asyncio.get_running_loop().set_default_executor(_DaemonThreads())
        try:
            return await asyncio.wait_for(question, seconds)
        finally:
            with suppress(Exception):
                await asyncio.wait_for(close(), _CLOSE_TIMEOUT)

    return asyncio.run(ask())


async def _nothing_to_close() -> None: ...


def _missing_sqlite_file(url: Any) -> Path | None:
    """The file a SQLite ``url`` names when it is not there, which connecting would create."""
    from sqlalchemy.engine import make_url

    parsed = make_url(url)
    name = parsed.database or ""
    if parsed.get_backend_name() != "sqlite" or name in ("", ":memory:") or name[:5] == "file:":
        return None
    path = Path(name).absolute()
    return None if path.exists() else path


# ---------------------------------------------------------------------------
# Can it start?
# ---------------------------------------------------------------------------


def _count(number: int, noun: str) -> str:
    return f"{number} {noun}{'' if number == 1 else 's'}"


def _check_configuration(rt: Runtime) -> HealthCheck:
    """Name the sources of the settings, and every name in them modupy does not read."""
    from .builtin.verifier import misspelled_rules_note
    from .config import (
        _env_str,
        _find_pyproject,
        _pyproject_table,
        unused_settings,
    )

    assert rt.config is not None
    ignored, unknown = unused_settings(rt.config)
    if note := misspelled_rules_note(rt.config.verify_disabled_rules):
        ignored = [*ignored, note]
    others = []
    if unknown:
        names = ", ".join(unknown)
        others = [f"modupy does not read {names}; your application or a plugin may"]
    if ignored:
        return HealthCheck(
            "configuration",
            "warn",
            f"{_count(len(ignored), 'setting')} modupy does not read",
            [*ignored, *others],
        )
    sources = [str(_find_pyproject())] if _pyproject_table() else []
    sources += sorted(
        name
        for name in os.environ
        if (name.startswith("MODULITH_") or name == "REDIS_URL")
        and _env_str(name)
        and name not in unknown
    )
    summary = (
        f"read from {', '.join(sources)}"
        if sources
        else "defaults: no [tool.modulith] table and no MODULITH_* variable is set"
    )
    return HealthCheck("configuration", "ok", summary, others)


def _check_modules(rt: Runtime, warnings: list[str]) -> HealthCheck:
    """List the modules, and what modulith warned about while it imported them."""
    assert rt.config is not None
    names = sorted(module.name for module in rt.modules)
    if not names:
        return HealthCheck(
            "modules",
            "warn",
            "no modules found, so nothing was checked: a module is a package directly "
            f"under {rt.config.package!r}",
            warnings,
            fix="modulith add module orders",
        )
    found = f"{len(names)} found: {', '.join(names)}"
    if warnings:
        return HealthCheck(
            "modules",
            "warn",
            f"{found}; {_count(len(warnings), 'warning')} while they were loaded",
            warnings,
        )
    return HealthCheck("modules", "ok", found)


def _check_workers(rt: Runtime) -> HealthCheck:
    """Whether ``modulith run`` accepts the process topology's configuration and each
    of its workers can start.

    Goes through the code the supervisor and the workers start with, so that a
    configuration it passes is one they accept. An application that runs in one
    process is only warned, about settings ``run --topology processes`` would refuse.
    """
    from ._consumer import consumer_targets
    from .config import ConfigurationError, unknown_subscriptions
    from .supervisor import (
        _check_proxy_port,
        _env_positive_int,
        derive_specs_from_config,
        discover_module_names,
    )

    cfg = rt.config
    assert cfg is not None and cfg.package is not None
    unused = HealthCheck("workers", "ok", "one process runs every module", applies=False)
    needed = cfg.topology == "processes"
    if not needed and not (cfg.workers or cfg.own_process):
        return unused
    names = discover_module_names(cfg.package, cfg.contracts_module)
    if needed and not names:
        return HealthCheck(
            "workers", "error", "there is no module to run, so `modulith run` does not start"
        )

    problems: list[str] = []

    def attempt(start: Callable[[], object], prefix: str = "") -> None:
        try:
            start()
        except ConfigurationError as exc:
            problems.append(f"{prefix}{exc}")

    config = {"package": cfg.package, "modules": names, "worker_port_base": cfg.worker_port_base}
    workers, own_process = {"workers": dict(cfg.workers)}, {"own_process": list(cfg.own_process)}
    # Apart first, so that a wrong name in each is reported in one go.
    attempt(lambda: derive_specs_from_config({**config, **workers}))
    attempt(lambda: derive_specs_from_config({**config, **own_process}))
    if needed:
        for variable in ("MODULITH_PROXY_MAX_BODY_BYTES", "MODULITH_PROXY_MAX_CONNECTIONS"):
            attempt(partial(_env_positive_int, variable, 1))
        problems += unknown_subscriptions(cfg, names)
        for name in names:
            bus = rt.module_bus(rt.event_bus, f"{cfg.package}.{name}")
            attempt(
                partial(consumer_targets, bus, cfg, name), f"the worker of {name!r} cannot start: "
            )
    if problems:
        summary = problems[0] if len(problems) == 1 else f"{len(problems)} wrong settings"
        return HealthCheck(
            "workers",
            "error" if needed else "warn",
            summary if needed else f"`modulith run --topology processes` would refuse: {summary}",
            problems if len(problems) > 1 else [],
        )
    if not needed:
        return unused

    specs = derive_specs_from_config({**config, **workers, **own_process})
    listed = ", ".join(
        spec.module_name.replace(",", " + ")
        + (f" x{spec.worker_count}" if spec.worker_count > 1 else "")
        for spec in specs
    )
    total = sum(spec.worker_count for spec in specs)
    summary = f"{total} process{'' if total == 1 else 'es'}: {listed}"
    try:
        _check_proxy_port(specs, _DEFAULT_RUN_PORT)
    except ConfigurationError as exc:
        return HealthCheck(
            "workers", "warn", f"`modulith run` without --port does not start: {exc}"
        )
    if cfg.subscriptions and cfg.subscription_source != "config":
        return HealthCheck(
            "workers",
            "warn",
            f"{summary}; [tool.modulith.subscriptions] is not read, because "
            f"subscription_source is {cfg.subscription_source!r}",
            fix='set subscription_source = "config" in [tool.modulith], or delete the table',
        )
    return HealthCheck("workers", "ok", summary)


def _check_broker_connection(rt: Runtime) -> HealthCheck:
    """Whether the configured broker is installed and answers, in ``_BROKER_TIMEOUT``."""
    from .config import broker_name_advice

    name = "broker connection"
    cfg = rt.config
    if cfg is None or cfg.broker == "memory":
        return HealthCheck(name, "ok", "events stay in the one process", applies=False)
    # One process sends nothing to a broker, so a broken one stops nothing yet.
    needed = cfg.topology == "processes"
    failed = "error" if needed else "warn"
    unused = "" if needed else " (unused while topology is 'single')"

    registry = rt.broker_registry
    if registry is None or cfg.broker not in registry.schemes():
        return HealthCheck(
            name,
            failed,
            f"nothing installed provides broker = {cfg.broker!r}{unused}",
            [broker_name_advice(cfg.broker)],
            fix="correct [tool.modulith] broker (MODULITH_BROKER), or install the plugin that "
            "provides it",
        )
    consumers = rt.consumer_registry
    if needed and (consumers is None or cfg.broker not in consumers.schemes()):
        return HealthCheck(
            name,
            failed,
            f"the plugin of broker = {cfg.broker!r} can send events and not receive them, so a "
            "worker with a listener does not start",
        )
    broker: Any = registry.get(cfg.broker)
    where = getattr(broker, "store_location", None) or "the server"
    fix = (
        "start it, or correct the URL: [tool.modulith.broker_options] url, or "
        f"{'REDIS_URL or ' if cfg.broker == 'redis-streams' else ''}MODULITH_BROKER_URL"
    )
    try:
        if cfg.broker == "database":
            missing = _missing_sqlite_file(broker._engine.url)
            if missing is not None and not missing.parent.is_dir():
                return HealthCheck(
                    name, failed, f"the directory of {where} does not exist{unused}", fix=fix
                )
            if not _within(_BROKER_TIMEOUT, broker.has_schema(), broker._engine.dispose):
                where += "; its tables are created when a worker starts"
        elif cfg.broker == "redis-streams":
            _within(_BROKER_TIMEOUT, broker._client.ping(), broker._client.aclose)
        elif cfg.broker != "shm":  # whose store the bootstrap opened
            return HealthCheck(
                name, "ok", f"{cfg.broker!r} is installed; modupy cannot test its connection"
            )
    except TimeoutError:
        return HealthCheck(
            name, failed, f"{where} did not answer within {_BROKER_TIMEOUT:g} s{unused}", fix=fix
        )
    except Exception as exc:
        failure = store_failure(cfg.broker, broker, exc)
        if failure is None:
            raise
        return HealthCheck(name, failed, f"{failure}{unused}", fix=fix)
    verb = "keeps its events in" if cfg.broker == "shm" else "answers at"
    return HealthCheck(name, "ok", f"{cfg.broker} {verb} {where}{unused}")


# ---------------------------------------------------------------------------
# Is it healthy?
# ---------------------------------------------------------------------------


def _check_boundary_health(rt: Runtime, baseline_path: Path) -> HealthCheck:
    """Run the verifier; report violation count and drift from ``baseline_path``."""
    from .builtin.verifier import collect_violations, filter_against_baseline, load_baseline
    from .types import ViolationSeverity

    if not rt.modules:
        return HealthCheck("boundary health", "ok", "no modules found", applies=False)
    violations = collect_violations(rt.modules, rt.plugin_manager)

    errors = [v for v in violations if v.severity is ViolationSeverity.ERROR]
    warnings = [v for v in violations if v.severity is ViolationSeverity.WARNING]
    if not errors:
        # Warning-only violations (e.g. data-ownership) must not read as "ok" —
        # they're the framework's best-effort signal and the overall status has
        # to show them. Surface them as a distinct warn.
        if warnings:
            return HealthCheck(
                "boundary health",
                "warn",
                f"0 error(s), {len(warnings)} warning(s)",
                _violation_lines(warnings),
            )
        return HealthCheck("boundary health", "ok", "0 violation(s)")

    if baseline_path.exists():
        baseline = load_baseline(baseline_path)
        new = filter_against_baseline(errors, baseline)
        if new:
            return HealthCheck(
                "boundary health",
                "error",
                f"{len(errors)} violation(s), {len(new)} new (not in baseline)",
                _violation_lines(new),
            )
        return HealthCheck("boundary health", "warn", f"{len(errors)} violation(s), all baselined")

    return HealthCheck(
        "boundary health",
        "error",
        f"{len(errors)} violation(s)",
        _violation_lines(errors),
    )


def _violation_lines(violations: list[Violation]) -> list[str]:
    lines = [f"{v.message}  ({v.location})" if v.location else v.message for v in violations[:5]]
    if len(violations) > 5:
        lines.append(f"and {len(violations) - 5} more: `modulith verify` lists them all")
    return lines


def _count_publish_calls(rt: Runtime, module: Any) -> int:
    """Count ``publish``/``publish_sync`` calls in a module's source."""
    from .builtin._source import _package_dir, parsed_sources

    root = _package_dir(module.package)
    if root is None:
        return 0
    count = 0
    for _path, tree in parsed_sources(root):
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            func = node.func
            name = (
                func.id
                if isinstance(func, ast.Name)
                else func.attr
                if isinstance(func, ast.Attribute)
                else None
            )
            if name in ("publish", "publish_sync"):
                count += 1
    return count


def _check_split_readiness(rt: Runtime) -> HealthCheck:
    """Percentage of cross-module interactions that flow through events.

    The "are you ready to split this module into its own process?" number.
    Direct cross-module imports are couplings that would break under a
    process split; ``publish()`` calls are the event-shaped interactions
    that survive it.
    """
    from .builtin._source import scan_module
    from .builtin.verifier import (
        _configured_contracts_module,
        _owning_module,
        table_claims,
    )

    modules = rt.modules
    contracts_module = _configured_contracts_module()
    direct_by_module: dict[str, int] = {}
    direct_total = 0
    publish_total = 0

    for module in modules:
        direct = 0
        # Boundary health reports the files that cannot be read.
        for record in (record for file in scan_module(module).files for record in file.imports):
            owner = _owning_module(record.target_module, modules)
            # The contracts module is the sanctioned shared dependency that
            # survives a process split — importing it is the prescribed pattern,
            # not coupling. Mirror the verifier's rule-4 exemption so the
            # readiness score doesn't penalize the recommended structure.
            if owner is not None and owner.name != module.name and owner.name != contracts_module:
                direct += 1
        direct_by_module[module.name] = direct
        direct_total += direct
        publish_total += _count_publish_calls(rt, module)

    # Cross-module table references (a shared table another module owns)
    # are a coupling the import/publish ratio can't see: the modules never
    # import each other, yet the tables can't split cleanly across processes.
    claims = table_claims(modules)
    table_refs_by_module: dict[str, int] = {}
    cross_module_table_refs = 0
    # Tables a module defines without its own name as prefix are legal today
    # but become an extraction chore later (they collide in a shared schema);
    # surfaced as an informational line, never a status change.
    unprefixed_by_module: dict[str, int] = {}
    for module in modules:
        count = 0
        for table in (table for file in scan_module(module).files for table in file.tables):
            owners = {claim.module for claim in claims if claim.covers(table)}
            if owners and module.name not in owners:
                count += 1
            if table.kind == "define" and not (
                table.schema == module.name or table.name.startswith(f"{module.name}_")
            ):
                unprefixed_by_module[module.name] = unprefixed_by_module.get(module.name, 0) + 1
        table_refs_by_module[module.name] = count
        cross_module_table_refs += count
    naming_details = [
        f"{name}: {n} table(s) not prefixed {name}_"
        for name, n in sorted(unprefixed_by_module.items())
    ]

    total = direct_total + publish_total
    if total == 0:
        if cross_module_table_refs:
            table_details = [
                f"{name}: {n} cross-module table reference(s)"
                for name, n in sorted(table_refs_by_module.items(), key=lambda kv: -kv[1])[:5]
                if n
            ]
            return HealthCheck(
                "process-split readiness",
                "warn",
                "cross-module table coupling detected with no import/event interactions",
                table_details + naming_details,
            )
        return HealthCheck(
            "process-split readiness",
            "ok",
            "no cross-module interactions detected",
            naming_details,
        )

    score = round(100 * publish_total / total)
    # MIGRATION_GUIDE.md's documented milestones are inclusive: 80%+ = ready
    # to split a module into its own process, 95%+ = ready to extract a
    # microservice. Below that the score is an informational
    # maturity signal and caps at "warn" — never "error": doctor doubles as a
    # CI gate, and a low score is the framework's own recommended starting
    # state for a migration, not a defect.
    if score >= 95:
        if cross_module_table_refs == 0:
            status, tier = "ok", " — microservice-ready"
        else:
            # The event ratio alone qualifies for microservice-ready, but a
            # shared table still couples the modules at the data layer.
            status, tier = "ok", " — process-split ready (shared tables block extraction)"
    elif score >= 80:
        status, tier = "ok", " — process-split ready"
    else:
        status, tier = "warn", ""
    top = sorted(direct_by_module.items(), key=lambda kv: -kv[1])[:5]
    details = [f"{name}: {n} direct cross-module import(s)" for name, n in top if n]
    details.extend(
        f"{name}: {n} cross-module table reference(s)"
        for name, n in sorted(table_refs_by_module.items(), key=lambda kv: -kv[1])[:5]
        if n
    )
    details.extend(naming_details)

    return HealthCheck(
        "process-split readiness",
        status,
        f"{score}% of cross-module interactions via events{tier}",
        details,
    )


def _event_fingerprints(rt: Runtime) -> dict[str, str]:
    """Map ``module.EventClass`` -> a hash of its declared fields."""
    from .builtin._source import _package_dir, parsed_sources

    fingerprints: dict[str, str] = {}
    for module in rt.modules:
        root = _package_dir(module.package)
        if root is None:
            continue
        for _path, tree in parsed_sources(root):
            for node in ast.walk(tree):
                if isinstance(node, ast.ClassDef) and _has_event_decorator(node):
                    fields = []
                    for stmt in node.body:
                        if isinstance(stmt, ast.AnnAssign) and isinstance(stmt.target, ast.Name):
                            # Capture the default too: `x: str` → `x: str = ""`
                            # flips a field from required to optional — a real
                            # wire-compatibility change the fingerprint must see.
                            default = ast.unparse(stmt.value) if stmt.value is not None else None
                            fields.append((stmt.target.id, ast.unparse(stmt.annotation), default))
                    digest = hashlib.sha256(repr(sorted(fields)).encode("utf-8")).hexdigest()[:12]
                    fingerprints[f"{module.name}.{node.name}"] = digest
    return fingerprints


def _has_event_decorator(node: ast.ClassDef) -> bool:
    for decorator in node.decorator_list:
        if isinstance(decorator, ast.Name) and decorator.id == "event":
            return True
        if isinstance(decorator, ast.Attribute) and decorator.attr == "event":
            return True
    return False


def _check_schema_drift(rt: Runtime) -> HealthCheck:
    """Warn when an event's fields changed since the last doctor run.

    Fingerprints are cached in ``.modulith-schemas.json``. The first run
    records the baseline; later runs compare and then refresh it, so each
    change is surfaced exactly once (the cue to bump a schema version and
    plan a compatible rollout).
    """
    current = _event_fingerprints(rt)

    if not _SCHEMA_CACHE_PATH.exists():
        _SCHEMA_CACHE_PATH.write_text(
            json.dumps(current, indent=2, sort_keys=True), encoding="utf-8"
        )
        return HealthCheck("schema drift", "ok", f"recorded {len(current)} event schema(s)")

    try:
        cached = json.loads(_SCHEMA_CACHE_PATH.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        # A corrupt cache is itself a finding, not silent noise — surface it
        # and leave the file untouched so it can be inspected. Overwriting it
        # here would destroy the evidence of whatever corrupted it.
        return HealthCheck(
            "schema drift",
            "error",
            f"cache at {_SCHEMA_CACHE_PATH} is corrupt and was left untouched",
            [str(exc)],
        )

    drifted = sorted(k for k, digest in current.items() if k in cached and cached[k] != digest)
    removed = sorted(k for k in cached if k not in current)
    _SCHEMA_CACHE_PATH.write_text(json.dumps(current, indent=2, sort_keys=True), encoding="utf-8")

    if drifted or removed:
        details = [f"{k} changed" for k in drifted[:5]] + [f"{k} removed" for k in removed[:5]]
        summary_parts = []
        if drifted:
            summary_parts.append(f"{len(drifted)} event schema(s) changed")
        if removed:
            summary_parts.append(f"{len(removed)} event schema(s) removed")
        return HealthCheck(
            "schema drift",
            "warn",
            " and ".join(summary_parts) + " since last check",
            details,
        )
    return HealthCheck("schema drift", "ok", f"{len(current)} event schema(s) stable")


def _check_outbox_health(rt: Runtime) -> HealthCheck:
    """Query the outbox for stuck or dead-lettered events.

    With tables in the database, also check that the application's own Alembic
    leaves them alone.
    """
    check = _outbox_backlog(rt)
    cfg = rt.config
    if cfg is not None and (cfg.outbox != "memory" or cfg.broker == "database"):
        from ._alembic import application_findings
        from .config import _find_pyproject

        pyproject = _find_pyproject()
        findings = application_findings(pyproject.parent if pyproject else Path.cwd())
        if findings:
            check.details.extend(findings)
            check.status = "warn" if check.status == "ok" else check.status
    return check


def _outbox_backlog(rt: Runtime) -> HealthCheck:
    """The outbox's counts, judged against the backlog thresholds."""
    from .builtin import outbox
    from .config import _merge_sources

    cfg = rt.config
    if cfg is None or cfg.outbox == "memory":
        if cfg is not None and cfg.outbox_url and not cfg.is_explicit("outbox"):
            return HealthCheck(
                "outbox health",
                "warn",
                "outbox_url is set, but outbox is not: events are delivered in memory and "
                "none is saved",
                fix='set outbox = "postgres" in [tool.modulith] (or MODULITH_OUTBOX=postgres), '
                'or outbox = "memory" to keep it off',
            )
        return HealthCheck(
            "outbox health", "ok", "the outbox is off: events are delivered in memory, not saved"
        )

    set_url = (
        "set outbox_url in [tool.modulith], or MODULITH_OUTBOX_URL, to the async SQLAlchemy URL "
        "of your database"
    )
    if outbox._store is None:
        if cfg.topology == "processes":
            return HealthCheck(
                "outbox health",
                "error",
                f"outbox is {cfg.outbox!r} and no outbox_url is set, so no worker starts: a "
                "worker does not run your main file",
                fix=set_url,
            )
        return HealthCheck(
            "outbox health",
            "warn",
            f"outbox is {cfg.outbox!r} and no outbox_url is set, so its database was not "
            "checked: doctor does not run your main file",
            fix=set_url,
        )
    # An application's own store may be on another database than outbox_url.
    built = outbox._owned_resources is not None and bool(cfg.outbox_url)
    where = f"the outbox database {masked_url(cfg.outbox_url)}" if built else "the outbox database"
    fix = "start it, or correct outbox_url (MODULITH_OUTBOX_URL)" if built else "start it"
    missing = _missing_sqlite_file(cfg.outbox_url) if built else None
    if missing is not None:
        there = missing.parent.is_dir()
        return HealthCheck(
            "outbox health",
            "error",
            f"{where} does not exist yet" if there else f"the directory of {where} does not exist",
            fix="modulith migrate" if there else "create it, or correct outbox_url",
        )

    # status() reports UNBOUNDED counts (via the store's count_open /
    # count_dead_lettered), not a sample capped at find_incomplete's LIMIT 100 —
    # so a real backlog (50k stuck rows) shows its true size here.
    # Bounded by a timeout: an unresponsive store (network partition, stalled
    # connection pool) must not hang `doctor` forever.
    store = outbox._store
    try:
        counts = _within(
            _OUTBOX_HEALTH_TIMEOUT,
            outbox.status(),
            outbox.shutdown if built else _nothing_to_close,
        )
    except TimeoutError:
        return HealthCheck(
            "outbox health",
            "error",
            f"{where} did not answer: the query timed out after {_OUTBOX_HEALTH_TIMEOUT:g} s",
            fix=fix,
        )
    except Exception as exc:
        advice = getattr(store, "missing_schema_advice", lambda exc: None)(exc)
        if advice:
            return HealthCheck("outbox health", "error", advice)
        if not is_store_error(exc):
            raise
        reason = error_text(exc).splitlines()[0]
        return HealthCheck("outbox health", "error", f"cannot use {where}: {reason}", fix=fix)
    if cfg.topology != "processes" and _merge_sources({})[0].get("auto_discover") is False:
        return HealthCheck(
            "outbox health",
            "warn",
            f"{where} answers, but auto_discover = false keeps the application from using it "
            "unless your main file calls outbox.configure()",
            fix="remove auto_discover = false (MODULITH_AUTO_DISCOVER)",
        )
    dead = counts["dead_lettered"]
    incomplete = counts["incomplete"]
    summary = f"{incomplete} incomplete, {counts['completed']} completed, {dead} dead-lettered"
    list_dead = "modulith outbox dead-letter --list" if dead else ""
    if dead > _DEAD_LETTER_ERROR_THRESHOLD:
        return HealthCheck(
            "outbox health",
            "error",
            summary,
            [f"dead-letter backlog exceeds {_DEAD_LETTER_ERROR_THRESHOLD}"],
            fix=list_dead,
        )
    if dead > 0 or incomplete > _INCOMPLETE_BACKLOG_THRESHOLD:
        details: list[str] = []
        if incomplete > _INCOMPLETE_BACKLOG_THRESHOLD:
            details.append(
                f"{incomplete} incomplete publications — the retry loop may be falling behind"
            )
        return HealthCheck("outbox health", "warn", summary, details, fix=list_dead)
    return HealthCheck("outbox health", "ok", summary)


def _check_listener_registration(rt: Runtime) -> HealthCheck:
    """Compare manifest-declared listeners to actually-registered ones."""
    from . import manifest as manifest_module

    bus = rt.event_bus
    registered: set[Callable[..., Any]] = set()
    if bus is not None:
        for handlers in bus._handlers.values():
            registered.update(handlers)

    manifests = manifest_module.all_manifests()
    if not manifests:
        return HealthCheck("listener registration", "ok", "no manifests declared")

    errors: list[str] = []
    for pkg, m in manifests.items():
        errors.extend(f"[{pkg}] {e}" for e in manifest_module.verify_manifest(m, registered))

    if errors:
        return HealthCheck("listener registration", "error", f"{len(errors)} issue(s)", errors[:5])
    declared = sum(len(m.listeners) for m in manifests.values())
    return HealthCheck(
        "listener registration", "ok", f"{declared} declared listener(s), all registered"
    )


def _check_shm_notifier(rt: Runtime) -> HealthCheck:
    """Report whether each SHM broker's hint ring actually attached.

    A hint file is never re-created once it exists, and attaching requires its
    header to match the configured ``shm_capacity`` exactly — so changing that
    capacity on a deployment whose file already exists leaves the notifier dead
    for every process that starts afterwards. Delivery is unaffected (SQLite
    stays authoritative), but every consumer falls back to its safety poll,
    which costs a poll interval of latency per message. The adapter logs one
    WARNING when it happens (modulith/adapters/shm_broker.py), invisible to
    anyone attaching to an already-running deployment; this makes it a standing
    signal instead.

    Warn, never error: the application is correct, only slower — and doctor
    doubles as a CI gate.

    Detected by duck-typing the broker's hint ring rather than importing the
    adapter, so the check costs nothing for deployments that use a different
    broker (or none).
    """
    registry = rt.broker_registry
    if registry is None:
        return HealthCheck(
            "shm notifier", "ok", "no broker registry (single-process)", applies=False
        )

    attached = 0
    detached: list[str] = []
    for scheme in registry.schemes():
        ring = getattr(registry.get(scheme), "_ring", None)
        if ring is None:
            continue  # not an SHM broker — it has no hint ring to attach
        if ring.available:
            attached += 1
        else:
            detached.append(
                f"[{scheme}] hint file {ring.name} not attached at capacity={ring.capacity} "
                "— consumers are polling. Stop every worker and delete the file "
                "to have it re-created at the configured capacity."
            )

    if not detached:
        if attached == 0:
            return HealthCheck("shm notifier", "ok", "no shm broker registered", applies=False)
        return HealthCheck("shm notifier", "ok", f"{attached} hint ring(s) attached")
    return HealthCheck(
        "shm notifier",
        "warn",
        f"{len(detached)} of {len(detached) + attached} shm broker(s) have no working notifier",
        detached,
    )


# ---------------------------------------------------------------------------
# Actuator token
# ---------------------------------------------------------------------------


def _check_actuator_token(rt: Runtime) -> HealthCheck:
    """Warn when a multi-process deployment would start with a token gap.

    Mirrors the branches ``supervisor._resolve_actuator`` takes without
    importing or calling it: that function raises for
    ``actuator_mode='token'`` and logs to a handler-less root logger for
    ``'auto'``, neither of which belongs in a read-only diagnostic.

    ``run_doctor()`` only sees the pyproject/env configuration, not
    ``modulith run``'s ``--topology``/``--host`` flags — a deployment that
    overrides ``--host`` away from the ``run`` command's ``0.0.0.0`` default
    is a known blind spot, named in the warning text below.
    """
    cfg = rt.config
    if cfg is None or cfg.topology != "processes":
        return HealthCheck(
            "actuator token", "ok", "single-process topology, no actuator proxy", applies=False
        )

    mode = cfg.actuator_mode
    if mode in ("disabled", "open"):
        return HealthCheck("actuator token", "ok", f"actuator_mode={mode!r}")

    token = os.environ.get("MODULITH_ACTUATOR_TOKEN") or None
    if token:
        return HealthCheck(
            "actuator token", "ok", f"MODULITH_ACTUATOR_TOKEN is set (actuator_mode={mode!r})"
        )

    if mode == "token":
        return HealthCheck(
            "actuator token",
            "error",
            "actuator_mode='token' with no MODULITH_ACTUATOR_TOKEN set: "
            "`modulith run` will refuse to start",
            fix="set MODULITH_ACTUATOR_TOKEN to a secret of your own",
        )

    # "auto"
    return HealthCheck(
        "actuator token",
        "warn",
        "MODULITH_ACTUATOR_TOKEN is not set, so `modulith run`, which listens on 0.0.0.0, "
        "leaves the health endpoints UNMOUNTED",
        [
            "/_modulith/health and the other operational endpoints then answer 404, and a "
            "Kubernetes probe on them fails. Without a token they are served only on a loopback "
            "address (--host 127.0.0.1), outside production."
        ],
        fix="set MODULITH_ACTUATOR_TOKEN to a secret of your own, or actuator_mode = "
        '"open" in [tool.modulith] to serve them to anyone',
    )


# ---------------------------------------------------------------------------
# Single-host broker
# ---------------------------------------------------------------------------

# Module constants so tests can monkeypatch every detection source — CI
# itself often runs inside a container, so a negative test must be able to
# neutralise all three independently of what the real host happens to be.
_CONTAINER_MARKERS = (Path("/.dockerenv"), Path("/run/.containerenv"))
_CGROUP_PATH = Path("/proc/1/cgroup")
_CONTAINER_RUNTIME_ENV = "MODULITH_CONTAINER_RUNTIME"


def _container_runtime() -> str | None:
    """Best-effort detection of the container runtime hosting this process."""
    override = os.environ.get(_CONTAINER_RUNTIME_ENV, "").strip().lower()
    if override in {"kubernetes", "k8s"}:
        return "kubernetes"
    if override in {"docker", "containerd", "podman"}:
        return "docker"
    if override:
        logger.warning(
            "ignoring invalid %s=%r; expected kubernetes, docker, containerd, or podman",
            _CONTAINER_RUNTIME_ENV,
            override,
        )
    if os.environ.get("KUBERNETES_SERVICE_HOST"):
        return "kubernetes"
    if any(marker.exists() for marker in _CONTAINER_MARKERS):
        return "docker"
    try:
        cgroup_text = _CGROUP_PATH.read_text(encoding="utf-8")
    except OSError:
        cgroup_text = ""
    if "kubepods" in cgroup_text:
        return "kubernetes"
    if "docker" in cgroup_text or "containerd" in cgroup_text:
        return "docker"
    return None


def _check_single_host_broker(rt: Runtime) -> HealthCheck:
    """Warn/error when a per-host broker is configured under a container
    runtime that routinely schedules each module onto a different host.

    Complementary to the production+database+no-URL guard in
    ``config.py``'s ``_validate`` — that guard only fires with no URL at
    all; this check fires even with an explicit *local file* URL, and also
    covers ``broker='shm'``, which the config-time guard never sees.
    """
    cfg = rt.config
    if cfg is None or cfg.topology != "processes":
        return HealthCheck("single-host broker", "ok", "single-process topology", applies=False)
    registry = rt.broker_registry
    if registry is None or cfg.broker not in registry.schemes():
        return HealthCheck("single-host broker", "ok", "no such broker", applies=False)

    local = cfg.broker == "shm"
    if cfg.broker == "database":
        broker = registry.get("database")
        local = bool(getattr(broker, "_is_sqlite", False))

    if not local:
        return HealthCheck("single-host broker", "ok", f"broker={cfg.broker!r} is host-independent")

    runtime = _container_runtime()
    if runtime is None:
        return HealthCheck(
            "single-host broker",
            "ok",
            f"{cfg.broker} works on one host only, and no container runtime was detected "
            f"({_CONTAINER_RUNTIME_ENV}=kubernetes or docker says there is one)",
        )

    detail = (
        f"broker={cfg.broker!r} keeps its state in a local file — per-module pods on "
        "different hosts can't share it, so cross-module events are never delivered. "
        "Use broker='database' with a Postgres/MySQL URL, or broker='redis-streams'."
    )
    if runtime == "kubernetes":
        status = "error" if cfg.production else "warn"
        summary = f"broker={cfg.broker!r} is single-host but running under kubernetes"
    else:
        status = "warn"
        summary = (
            f"broker={cfg.broker!r} is single-host but running under docker — a single "
            "container or compose volume can be a legitimate single-host deployment"
        )
    return HealthCheck("single-host broker", status, summary, [detail])


# ---------------------------------------------------------------------------
# Redis retention
# ---------------------------------------------------------------------------


async def _redis_backlog(
    client: Any, prefix: str, is_own_event: Callable[[str], bool]
) -> tuple[int, str]:
    """Return the worst per-stream (pending + lag) backlog across the
    broker's own streams, ignoring its dead-letter streams, and its stream.

    Another application's prefix may extend this one's (``shop`` and
    ``shop.eu``), and a stream's name does not say where the prefix ends, so
    the event type of its newest entry decides whose stream it is.

    Not XINFO STREAM's ``length``: a healthy MAXLEN-bounded stream sits at
    ~max_stream_len permanently, so that would flag every busy deployment.
    Loss risk instead tracks un-acked (consumer-group pending) plus
    undelivered (server-side lag) entries against the configured cap — the
    entries actually at risk of being trimmed before they're processed.
    """
    from .adapters.redis_broker import _glob_escape

    worst = (0, "")
    async for raw_key in client.scan_iter(match=f"{_glob_escape(prefix)}.*", _type="STREAM"):
        key = raw_key.decode() if isinstance(raw_key, bytes) else raw_key
        if key.endswith(".dead"):
            continue  # bounded independently (dlq_max_stream_len); expected to run near cap
        backlog = max(
            (
                (group.get("pending") or 0) + (group.get("lag") or 0)
                for group in await client.xinfo_groups(key)
            ),
            default=0,
        )
        if backlog <= worst[0]:
            continue
        newest = await client.xrevrange(key, count=1)
        event_type = newest[0][1].get(b"h:event_type", b"").decode() if newest else ""
        if is_own_event(event_type):
            worst = (backlog, key)
    return worst


def _is_own_event(rt: Runtime, event_type: str) -> bool:
    """Whether this application publishes or consumes ``event_type``."""
    bus, package = rt.event_bus, rt.config.package if rt.config is not None else None
    return event_type.startswith(f"{package}.") or any(
        event_type == f"{consumed.__module__}.{consumed.__qualname__}"
        for consumed in (bus.registered_event_types() if bus is not None else ())
    )


def _check_redis_retention(rt: Runtime, *, live: bool = True) -> HealthCheck:
    """Warn when a redis-streams broker's retention window is undersized,
    then (if a client is available) tighten that verdict with a live query.

    Static: reads the broker's configured ``max_stream_len`` and flags it
    against the adapter's own default. Live: queries the actual pending+lag
    backlog and escalates to warn/error as it approaches the cap — bounded
    by a timeout so an unresponsive server can't hang `doctor` forever, and
    any exception (including "no server reachable") falls back to the
    static verdict alone rather than failing the check. ``live=False`` skips
    the query, for a server that already did not answer.
    """
    cfg = rt.config
    if cfg is None or cfg.broker != "redis-streams":
        return HealthCheck("redis retention", "ok", "broker is not redis-streams", applies=False)

    registry = rt.broker_registry
    broker = registry.get("redis-streams") if registry is not None else None
    maxlen = getattr(broker, "_max_stream_len", None)
    if maxlen is None:
        return HealthCheck("redis retention", "ok", "redis-streams broker not registered")

    from .adapters.redis_broker import _DEFAULT_MAXLEN

    details: list[str] = []
    if maxlen >= _DEFAULT_MAXLEN:
        status = "ok"
        summary = f"max_stream_len={maxlen}"
    else:
        reclaim_min_idle_ms = (cfg.broker_options or {}).get("reclaim_min_idle_ms", 60_000)
        status = "warn"
        summary = f"max_stream_len={maxlen} is below the {_DEFAULT_MAXLEN} default"
        details.append(
            "size max_stream_len >= publish_rate x (consumer_downtime + "
            f"processing_latency + reclaim_min_idle_ms={reclaim_min_idle_ms}) — an "
            "undersized retention window silently drops still-pending entries."
        )

    client = getattr(broker, "_client", None)
    prefix = getattr(broker, "_stream_prefix", None)
    if live and client is not None and prefix is not None:
        try:
            backlog, stream = _within(
                _REDIS_BACKLOG_TIMEOUT,
                _redis_backlog(client, prefix, partial(_is_own_event, rt)),
                client.aclose,
            )
        except Exception as exc:
            details.append(f"live backlog check skipped: {str(exc) or type(exc).__name__}")
        else:
            ratio = backlog / maxlen if maxlen else 0.0
            if ratio >= _REDIS_BACKLOG_ERROR_RATIO:
                status = "error"
                details.append(
                    f"live backlog is {ratio:.0%} of max_stream_len={maxlen} ({backlog} "
                    f"pending+lag in {stream}) — entries are at imminent risk of being trimmed"
                )
            elif ratio >= _REDIS_BACKLOG_WARN_RATIO:
                if status != "error":
                    status = "warn"
                details.append(
                    f"live backlog is {ratio:.0%} of max_stream_len={maxlen} ({backlog} "
                    f"pending+lag in {stream})"
                )

    return HealthCheck("redis retention", status, summary, details)


# ---------------------------------------------------------------------------
# Output rendering
# ---------------------------------------------------------------------------


_STATUS_ICON = {"ok": "✓", "warn": "⚠", "error": "✗"}


def render_report(report: HealthReport, *, width: int | None = None) -> str:
    """Render a HealthReport for a terminal: the problems, then what is fine.

    With ``width``, longer lines are wrapped under the check they belong to.
    """

    def write(text: str, first: str = "    ", rest: str = "    ") -> None:
        for line in text.splitlines():
            lines.extend(
                textwrap.wrap(
                    line,
                    width,
                    initial_indent=first,
                    subsequent_indent=rest,
                    break_long_words=False,
                    break_on_hyphens=False,
                )
                if width
                else [first + line]
            )
            first = rest

    def write_check(check: HealthCheck) -> None:
        write(f"{check.name} — {check.summary}", f"{_STATUS_ICON.get(check.status, '?')} ")
        for detail in check.details:
            write(detail)
        if check.fix:
            write(check.fix, "    → ", "      ")

    app = report.application
    settings = ", ".join(
        f"{key} {app[key]}" for key in ("topology", "broker", "outbox") if key in app
    )
    lines = ["modulith doctor" + (f" — {app['package']} ({settings})" if app else ""), ""]
    applying = [check for check in report.checks if check.applies]
    errors = [check for check in applying if check.status == "error"]
    warnings = [check for check in applying if check.status == "warn"]
    for check in (*errors, *warnings):
        write_check(check)
    if (errors or warnings) and len(errors) + len(warnings) < len(report.checks):
        lines.append("")
    for check in applying:
        if check.status == "ok":
            write_check(check)
    skipped = ", ".join(check.name for check in report.checks if not check.applies)
    if skipped:
        write(f"- not checked, does not apply here: {skipped}", "", "  ")
    counts = ", ".join(
        _count(len(found), noun)
        for found, noun in ((errors, "error"), (warnings, "warning"))
        if found
    )
    lines += ["", f"overall: {report.overall_status}" + (f" ({counts})" if counts else "")]
    return "\n".join(lines) + "\n"


__all__ = [
    "HealthCheck",
    "HealthReport",
    "render_report",
    "run_doctor",
    "startup_warnings",
]
