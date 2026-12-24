"""The `modulith doctor` command implementation.

Reports operational and architectural health of a running modulith
application. Useful for both first-run sanity checks and ongoing
monitoring.

Output sections:

  1. Boundary health — violation count, baseline drift
  2. Process-split readiness — % of cross-module interactions via events
  3. Schema drift — events whose definitions changed since the last check
  4. Outbox health — incomplete/dead-letter counts
  5. Listener registration — declared vs actually registered, and listeners in
     files nothing imports
  6. SHM notifier — whether each SHM broker's hint ring attached
  7. Actuator token — missing bearer token on a multi-process actuator proxy
  8. Single-host broker — a per-host broker (shm/sqlite) under a container runtime
  9. Redis retention — stream max_stream_len sizing and live backlog risk

Each section either reports OK with summary stats or surfaces problems.
A check that raises is reported as an error rather than aborting the run,
so one broken check never hides the others.
"""

from __future__ import annotations

import ast
import hashlib
import json
import logging
import os
import sys
import traceback
from collections.abc import Callable
from dataclasses import dataclass, field
from functools import partial
from pathlib import Path
from typing import Any

from ._errors import exception_text
from .runtime import Runtime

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
_OUTBOX_HEALTH_TIMEOUT = 10.0

# Same rationale for the live Redis backlog query — an unresponsive server
# falls back to the static verdict (see _check_redis_retention) instead of
# hanging. Ratio thresholds (backlog / max_stream_len) are heuristics: an
# undersized window is a slow-building risk, not a hard cutoff.
_REDIS_BACKLOG_TIMEOUT = 10.0
_REDIS_BACKLOG_WARN_RATIO = 0.5
_REDIS_BACKLOG_ERROR_RATIO = 0.9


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


@dataclass
class HealthReport:
    """Aggregated output of all checks."""

    checks: list[HealthCheck]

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


def run_doctor(baseline_path: Path = _BASELINE_PATH) -> HealthReport:
    """Bootstrap, run every health check, and return the aggregated report.

    ``baseline_path`` is the ratchet baseline file the boundary-health check
    compares violations against: the one ``modulith verify --baseline`` names.

    Each check runs independently — an exception in one is captured as an
    error HealthCheck so the others still run.
    """
    from .runtime import _runtime

    _runtime.ensure_bootstrapped()

    checks_spec: list[tuple[str, Callable[[Runtime], HealthCheck]]] = [
        ("boundary health", partial(_check_boundary_health, baseline_path=baseline_path)),
        ("process-split readiness", _check_split_readiness),
        ("schema drift", _check_schema_drift),
        ("outbox health", _check_outbox_health),
        ("listener registration", _check_listener_registration),
        ("shm notifier", _check_shm_notifier),
        ("actuator token", _check_actuator_token),
        ("single-host broker", _check_single_host_broker),
        ("redis retention", _check_redis_retention),
    ]

    checks: list[HealthCheck] = []
    for name, check in checks_spec:
        try:
            checks.append(check(_runtime))
        except Exception as exc:  # one broken check must not abort the rest
            # The report's line for the check carries the error and where it
            # was raised; a traceback (140 lines for an unreachable database)
            # would bury the report, so it is logged at DEBUG.
            logger.debug("doctor check %r failed", name, exc_info=True)
            raised_at = traceback.extract_tb(exc.__traceback__)[-1]
            error = exception_text(exc)
            checks.append(
                HealthCheck(
                    name=name,
                    status="error",
                    summary=f"check raised: {error} ({raised_at.filename}:{raised_at.lineno})",
                )
            )
    return HealthReport(checks=checks)


# ---------------------------------------------------------------------------
# Shared helpers
# ---------------------------------------------------------------------------


def _parse_file(path: Path) -> ast.Module | None:
    from .builtin.verifier import _parse_source

    try:
        return _parse_source(path)
    except (SyntaxError, OSError) as exc:
        logger.debug("doctor: skipping unparseable file %s: %s", path, exc)
        return None


# ---------------------------------------------------------------------------
# Individual checks
# ---------------------------------------------------------------------------


def _check_boundary_health(rt: Runtime, baseline_path: Path) -> HealthCheck:
    """Run the verifier; report violation count and drift from ``baseline_path``."""
    from .builtin.verifier import collect_violations, filter_against_baseline, load_baseline
    from .types import ViolationSeverity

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
                [v.message for v in warnings[:5]],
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
                [v.message for v in new[:5]],
            )
        return HealthCheck("boundary health", "warn", f"{len(errors)} violation(s), all baselined")

    return HealthCheck(
        "boundary health",
        "error",
        f"{len(errors)} violation(s)",
        [v.message for v in errors[:5]],
    )


def _count_publish_calls(rt: Runtime, module: Any) -> int:
    """Count ``publish``/``publish_sync`` calls in a module's source."""
    from .builtin.verifier import _package_dir

    root = _package_dir(module.package)
    if root is None:
        return 0
    count = 0
    for path in sorted(root.rglob("*.py")):
        tree = _parse_file(path)
        if tree is None:
            continue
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
    from .builtin.verifier import (
        _collect_imports,
        _collect_table_refs,
        _configured_contracts_module,
        _named_by_its_import,
        _owning_module,
        _table_owners,
    )

    modules = rt.modules
    contracts_module = _configured_contracts_module()
    direct_by_module: dict[str, int] = {}
    direct_total = 0
    publish_total = 0

    for module in modules:
        direct = 0
        for record in _collect_imports(module):
            owner = _owning_module(record.target_module, modules)
            # The contracts module is the sanctioned shared dependency that
            # survives a process split — importing it is the prescribed pattern,
            # not coupling. Mirror the verifier's rule-4 exemption so the
            # readiness score doesn't penalize the recommended structure.
            # A use of a module the file's import already counted adds no import.
            if (
                owner is not None
                and owner.name != module.name
                and owner.name != contracts_module
                and not _named_by_its_import(record, owner, modules)
            ):
                direct += 1
        direct_by_module[module.name] = direct
        direct_total += direct
        publish_total += _count_publish_calls(rt, module)

    # Cross-module table references (a shared table another module owns)
    # are a coupling the import/publish ratio can't see: the modules never
    # import each other, yet the tables can't split cleanly across processes.
    owners_of = _table_owners(modules)
    table_refs_by_module: dict[str, int] = {}
    cross_module_table_refs = 0
    # Tables a module defines without its own name as prefix are legal today
    # but become an extraction chore later (they collide in a shared schema);
    # surfaced as an informational line, never a status change.
    unprefixed_by_module: dict[str, int] = {}
    for module in modules:
        count = 0
        for table, _location, kind in _collect_table_refs(module):
            owners = owners_of.get(table)
            if owners and module.name not in owners:
                count += 1
            if kind == "define" and not table.startswith(f"{module.name}_"):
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
    from .builtin.verifier import _package_dir

    fingerprints: dict[str, str] = {}
    for module in rt.modules:
        root = _package_dir(module.package)
        if root is None:
            continue
        for path in sorted(root.rglob("*.py")):
            tree = _parse_file(path)
            if tree is None:
                continue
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
        if (write_error := _write_schema_cache(current)) is not None:
            return HealthCheck(
                "schema drift",
                "warn",
                f"cache at {_SCHEMA_CACHE_PATH} could not be written, so schema "
                "changes are not tracked",
                [str(write_error)],
            )
        return HealthCheck("schema drift", "ok", f"recorded {len(current)} event schema(s)")

    try:
        cached = json.loads(_SCHEMA_CACHE_PATH.read_text(encoding="utf-8"))
        if not isinstance(cached, dict):
            raise ValueError(f"expected a JSON object, got {type(cached).__name__}")
    except (OSError, ValueError) as exc:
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
    write_error = _write_schema_cache(current)
    not_refreshed = (
        []
        if write_error is None
        else [f"cache at {_SCHEMA_CACHE_PATH} not refreshed: {write_error}"]
    )

    if drifted or removed:
        details = [f"{k} changed" for k in drifted[:5]] + [f"{k} removed" for k in removed[:5]]
        details.extend(not_refreshed)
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
    if write_error is not None:
        return HealthCheck(
            "schema drift",
            "warn",
            f"{len(current)} event schema(s) stable, but the cache at "
            f"{_SCHEMA_CACHE_PATH} could not be refreshed",
            [str(write_error)],
        )
    return HealthCheck("schema drift", "ok", f"{len(current)} event schema(s) stable")


def _write_schema_cache(fingerprints: dict[str, str]) -> OSError | None:
    """Store ``fingerprints``, returning the error instead of raising it: a
    working directory the user cannot write is no fault of the app, so the
    check warns rather than failing the doctor."""
    try:
        _SCHEMA_CACHE_PATH.write_text(
            json.dumps(fingerprints, indent=2, sort_keys=True), encoding="utf-8"
        )
    except OSError as exc:
        return exc
    return None


def _is_missing_table(exc: Exception) -> bool:
    """Whether the database answered that a table does not exist."""
    try:
        from sqlalchemy.exc import DBAPIError
    except ImportError:  # an optional extra, which every SQL store needs
        return False
    driver_error = exc.orig if isinstance(exc, DBAPIError) else None
    return (
        getattr(driver_error, "sqlstate", None) == "42P01"  # Postgres undefined_table
        or getattr(driver_error, "args", ())[:1] == (1146,)  # MySQL ER_NO_SUCH_TABLE
        or str(driver_error).startswith("no such table")  # SQLite
    )


def _is_access_denied(exc: Exception) -> bool:
    """Whether the database answered that its user may not use a table."""
    try:
        from sqlalchemy.exc import DBAPIError
    except ImportError:  # an optional extra, which every SQL store needs
        return False
    driver_error = exc.orig if isinstance(exc, DBAPIError) else None
    return (
        getattr(driver_error, "sqlstate", None) == "42501"  # Postgres insufficient_privilege
        # MySQL ER_TABLEACCESS_DENIED_ERROR, ER_COLUMNACCESS_DENIED_ERROR
        or getattr(driver_error, "args", ())[:1] in ((1142,), (1143,))
    )


def _check_outbox_health(rt: Runtime) -> HealthCheck:
    """Query the outbox for stuck or dead-lettered events."""
    import asyncio

    cfg = rt.config
    if cfg is None or cfg.outbox == "memory":
        return HealthCheck("outbox health", "ok", "in-memory bus, no durable outbox")

    from .builtin import outbox

    if outbox._store is None:
        return HealthCheck(
            "outbox health",
            "warn",
            f"outbox configured as {cfg.outbox!r} but no store is wired",
        )

    # status() reports UNBOUNDED counts (via the store's count_open /
    # count_dead_lettered), not a sample capped at find_incomplete's LIMIT 100 —
    # so a real backlog (50k stuck rows) shows its true size here.
    # Bounded by a timeout: an unresponsive store (network partition, stalled
    # connection pool) must not hang `doctor` forever.
    try:
        counts = asyncio.run(asyncio.wait_for(outbox.status(), timeout=_OUTBOX_HEALTH_TIMEOUT))
    except TimeoutError:
        return HealthCheck(
            "outbox health",
            "error",
            f"outbox status query timed out after {_OUTBOX_HEALTH_TIMEOUT}s",
        )
    except Exception as exc:
        if not _is_missing_table(exc):
            raise
        # SQLAlchemy appends the statement and a link on lines of their own.
        message = str(exc).partition("\n")[0]
        return HealthCheck(
            "outbox health",
            "error",
            f"the database is missing a table: {type(exc).__name__}: {message}. "
            "Create the tables with `modulith migrate`.",
        )
    dead = counts["dead_lettered"]
    incomplete = counts["incomplete"]
    summary = f"{incomplete} incomplete, {counts['completed']} completed, {dead} dead-lettered"
    if dead > _DEAD_LETTER_ERROR_THRESHOLD:
        return HealthCheck(
            "outbox health",
            "error",
            summary,
            [f"dead-letter backlog exceeds {_DEAD_LETTER_ERROR_THRESHOLD}"],
        )
    if dead > 0 or incomplete > _INCOMPLETE_BACKLOG_THRESHOLD:
        details: list[str] = []
        if incomplete > _INCOMPLETE_BACKLOG_THRESHOLD:
            details.append(
                f"{incomplete} incomplete publications — the retry loop may be falling behind"
            )
        return HealthCheck("outbox health", "warn", summary, details)
    return HealthCheck("outbox health", "ok", summary)


def unimported_listeners(rt: Runtime) -> list[str]:
    """One line for each file of a module that defines a ``@listener`` but that
    nothing imports, so the listener never registered.

    Read from the source. A file that some other file of the application
    imports is left out, loaded here or not: ``main.py`` may import it, and
    bootstrap does not run ``main.py``.
    """
    from .audit import _TEST_DIRS, _iter_py_files
    from .builtin.discovery import _is_pytest_file
    from .builtin.docs import _defines_listener
    from .builtin.verifier import _file_package, _ImportCollector, _package_dir, _portable_path

    never: dict[str, tuple[Path, Any]] = {}
    for module in rt.modules:
        if (root := _package_dir(module.package)) is None:
            continue
        for path in _iter_py_files(root):
            *folders, stem = path.relative_to(root).with_suffix("").parts
            if _TEST_DIRS.intersection(folders) or _is_pytest_file(path):
                continue
            name = ".".join([module.package, *folders, *([] if stem == "__init__" else [stem])])
            if name in sys.modules or (tree := _parse_file(path)) is None:
                continue
            if _defines_listener(tree):
                never[name] = path, module
    app = rt.config.package if never and rt.config is not None else None
    app_root = _package_dir(app) if app else None
    if app and app_root is not None:
        for path in [*_iter_py_files(app_root), *app_root.parent.glob("*.py")]:
            package = _file_package(app_root, app, path) if app_root in path.parents else ""
            collector = _ImportCollector(path, package)
            try:
                if (tree := _parse_file(path)) is not None:
                    collector.visit(tree)
            except RecursionError:
                continue
            for record in collector.records:
                never.pop(record.target_module, None)
                for name in record.imported_names:
                    never.pop(f"{record.target_module}.{name}", None)
    lines = []
    for name, (path, module) in never.items():
        parent, _, stem = name.rpartition(".")
        lines.append(
            f"{_portable_path(path, module)} defines a @listener, but nothing imports the file, "
            f"so the listener never runs: add `from {parent} import {stem} as {stem}` at the "
            f"bottom of the __init__.py of {module.package}"
        )
    return lines


def _check_listener_registration(rt: Runtime) -> HealthCheck:
    """Compare manifest-declared listeners to actually-registered ones, and look
    for listeners in files nothing imports."""
    from . import manifest as manifest_module

    bus = rt.event_bus
    registered: set[Callable[..., Any]] = set()
    if bus is not None:
        for handlers in bus._handlers.values():
            registered.update(handlers)

    manifests = manifest_module.all_manifests()
    unimported = unimported_listeners(rt)
    if not manifests and not unimported:
        return HealthCheck("listener registration", "ok", "no manifests declared")

    errors: list[str] = []
    for pkg, m in manifests.items():
        errors.extend(f"[{pkg}] {e}" for e in manifest_module.verify_manifest(m, registered))

    if errors:
        return HealthCheck(
            "listener registration", "error", f"{len(errors)} issue(s)", [*errors, *unimported][:5]
        )
    if unimported:
        return HealthCheck(
            "listener registration",
            "warn",
            f"{len(unimported)} file(s) with a listener that never runs",
            unimported[:5],
        )
    declared = sum(len(m.listeners) for m in manifests.values())
    return HealthCheck(
        "listener registration", "ok", f"{declared} declared listener(s), all registered"
    )


def _check_shm_notifier(rt: Runtime) -> HealthCheck:
    """Report whether each SHM broker's hint ring actually attached.

    A hint file is never re-created once it exists, and attaching requires its
    header to match the configured ``shm_capacity`` exactly — so changing that
    capacity on a deployment whose file already exists, or a disk too full to
    allocate it, leaves the notifier dead for every process that starts
    afterwards. Delivery is unaffected (SQLite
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
        return HealthCheck("shm notifier", "ok", "no broker registry (single-process)")

    attached = 0
    detached: list[str] = []
    for scheme in registry.schemes():
        ring = getattr(registry.get(scheme), "_ring", None)
        if ring is None:
            continue  # not an SHM broker — it has no hint ring to attach
        if ring.available:
            attached += 1
        else:
            reason = getattr(ring, "unavailable_reason", None) or "unknown reason"
            detached.append(
                f"[{scheme}] hint file {ring.name} not attached at capacity={ring.capacity} "
                f"({reason}) — consumers are polling. If another shm_capacity "
                "created it, stop every worker and delete the file to have it "
                "re-created at the configured capacity."
            )

    if not detached:
        if attached == 0:
            return HealthCheck("shm notifier", "ok", "no shm broker registered")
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
        return HealthCheck("actuator token", "ok", "single-process topology, no actuator proxy")

    mode = cfg.actuator_mode
    if mode in ("disabled", "open"):
        return HealthCheck("actuator token", "ok", f"actuator_mode={mode!r}")

    token = os.environ.get("MODULITH_ACTUATOR_TOKEN") or None
    if token:
        return HealthCheck("actuator token", "ok", f"actuator_mode={mode!r}, token configured")

    if mode == "token":
        return HealthCheck(
            "actuator token",
            "error",
            "actuator_mode='token' with no MODULITH_ACTUATOR_TOKEN configured — "
            "modulith run --topology processes will refuse to start (ConfigurationError)",
        )

    # "auto"
    return HealthCheck(
        "actuator token",
        "warn",
        "actuator_mode='auto' with no MODULITH_ACTUATOR_TOKEN configured — "
        "/_modulith/* is left UNMOUNTED (404) when production=True or the proxy "
        "binds a non-loopback host; 'modulith run' binds 0.0.0.0 by default",
        [
            "k8s liveness/readiness probes on those paths will fail. Known limit: "
            "doctor only sees pyproject/env configuration, not 'modulith run "
            "--topology/--host' flags. Set MODULITH_ACTUATOR_TOKEN, or "
            "actuator_mode='open' to serve it unauthenticated."
        ],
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
        return HealthCheck("single-host broker", "ok", "single-process topology")

    local = cfg.broker == "shm"
    if not local and cfg.broker == "database":
        registry = rt.broker_registry
        broker = registry.get("database") if registry is not None else None
        local = bool(getattr(broker, "_is_sqlite", False))

    if not local:
        return HealthCheck("single-host broker", "ok", f"broker={cfg.broker!r} is host-independent")

    runtime = _container_runtime()
    if runtime is None:
        return HealthCheck(
            "single-host broker",
            "ok",
            f"broker={cfg.broker!r}, no container runtime detected",
            [
                f"Markerless cgroup-v2/rootless deployments can set "
                f"{_CONTAINER_RUNTIME_ENV}=kubernetes or docker."
            ],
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


async def _redis_backlog(client: Any, prefix: str) -> int:
    """Return the worst per-stream (pending + lag) backlog across the
    broker's own streams, ignoring its dead-letter streams.

    Not XINFO STREAM's ``length``: a healthy MAXLEN-bounded stream sits at
    ~max_stream_len permanently, so that would flag every busy deployment.
    Loss risk instead tracks un-acked (consumer-group pending) plus
    undelivered (server-side lag) entries against the configured cap — the
    entries actually at risk of being trimmed before they're processed.
    """
    backlog = 0
    async for raw_key in client.scan_iter(match=f"{prefix}.*", _type="STREAM"):
        key = raw_key.decode() if isinstance(raw_key, bytes) else raw_key
        if key.endswith(".dead"):
            continue  # bounded independently (dlq_max_stream_len); expected to run near cap
        for group in await client.xinfo_groups(key):
            pending = group.get("pending") or 0
            lag = group.get("lag") or 0
            backlog = max(backlog, pending + lag)
    return backlog


def _check_redis_retention(rt: Runtime) -> HealthCheck:
    """Warn when a redis-streams broker's retention window is undersized,
    then (if a client is available) tighten that verdict with a live query.

    Static: reads the broker's configured ``max_stream_len`` and flags it
    against the adapter's own default. Live: queries the actual pending+lag
    backlog and escalates to warn/error as it approaches the cap — bounded
    by a timeout so an unresponsive server can't hang `doctor` forever, and
    any exception (including "no server reachable") falls back to the
    static verdict alone rather than failing the check.
    """
    cfg = rt.config
    if cfg is None or cfg.broker != "redis-streams":
        return HealthCheck("redis retention", "ok", "broker is not redis-streams")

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
    if client is not None and prefix is not None:
        import asyncio

        try:
            backlog = asyncio.run(
                asyncio.wait_for(_redis_backlog(client, prefix), timeout=_REDIS_BACKLOG_TIMEOUT)
            )
        except Exception as exc:
            details.append(f"live backlog check skipped: {str(exc) or type(exc).__name__}")
        else:
            ratio = backlog / maxlen if maxlen else 0.0
            if ratio >= _REDIS_BACKLOG_ERROR_RATIO:
                status = "error"
                details.append(
                    f"live backlog is {ratio:.0%} of max_stream_len={maxlen} "
                    f"({backlog} pending+lag) — entries are at imminent risk of being trimmed"
                )
            elif ratio >= _REDIS_BACKLOG_WARN_RATIO:
                if status != "error":
                    status = "warn"
                details.append(
                    f"live backlog is {ratio:.0%} of max_stream_len={maxlen} ({backlog} pending+lag)"
                )

    return HealthCheck("redis retention", status, summary, details)


# ---------------------------------------------------------------------------
# Output rendering
# ---------------------------------------------------------------------------


_STATUS_ICON = {"ok": "✓", "warn": "⚠", "error": "✗"}


def render_report(report: HealthReport) -> str:
    """Render a HealthReport as plain terminal output (icons + details)."""
    lines = ["modulith doctor", ""]
    for check in report.checks:
        icon = _STATUS_ICON.get(check.status, "?")
        lines.append(f"{icon} {check.name} — {check.summary}")
        lines.extend(f"    {detail}" for detail in check.details)
    lines.append("")
    lines.append(f"overall: {report.overall_status}")
    return "\n".join(lines) + "\n"


__all__ = [
    "HealthCheck",
    "HealthReport",
    "render_report",
    "run_doctor",
]
