"""Scaffold a standalone deployable service from one module of a modulith app.

Given one already-verified module, produces a self-contained package tree
(the module itself, its contracts, and the shared package entrypoint)
alongside a ``pyproject.toml``, ``Dockerfile``, ``README.md``, and
``.env.example`` so the module can run as its own process against
``modulith._worker:create_app``.
"""

from __future__ import annotations

import ast
import errno
import importlib.machinery
import importlib.metadata
import json
import keyword
import os
import re
import shlex
import shutil
import site
import stat
import subprocess
import sys
import tempfile
import tomllib
from collections import Counter
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Any

from ._uvicorn import CONTAINER_ENV
from .config import _configured_broker_url, _find_pyproject, _read_pyproject_bytes
from .k8s import single_host_broker

if TYPE_CHECKING:
    from collections.abc import Collection, Sequence

    from packaging.requirements import Requirement

    from .config import Configuration
    from .runtime import Runtime
    from .types import Violation

# Supported classifiers and a known released CPython patch for each. This is
# an offline lower bound on available patches, not a prediction of future tags.
_IMAGE_MINORS = {"3.11": 15, "3.12": 13, "3.13": 13, "3.14": 5}
_CONFIG_TABLE_KEYS = (
    "contracts_module",
    "outbox",
    "broker",
    "subscription_source",
    "production",
    "verify_manifests",
    "strict_boundaries",
    "observability",
)


def extraction_blockers(rt: Runtime, module: str, violations: list[Violation]) -> list[str]:
    """--force-overridable reasons extraction of *module* should be blocked.

    The module's verification errors, sibling imports and shared tables.
    A baseline or the compatibility rules for starting an existing app
    cannot tell us whether a new standalone service will work.
    """
    from .audit import audit_codebase
    from .builtin.verifier import _collect_table_refs, _package_dir
    from .types import ViolationSeverity

    blockers = [
        f"[{v.severity.value.upper()}] {v.rule}: {v.message}"
        + (f" ({v.location})" if v.location else "")
        for v in violations
        if v.module == module and v.severity is ViolationSeverity.ERROR
    ]

    _helpers, siblings = _closure(rt, module)
    if siblings:
        listed = ", ".join(f"{name} ({where})" for name, where in sorted(siblings.items()))
        blockers.append(
            f"imports declared module(s): {listed}; the extracted service does not contain them"
        )

    target = next((m for m in rt.modules if m.name == module), None)
    cfg = rt.config
    if target is not None and cfg is not None and cfg.package is not None:
        package_dir = _package_dir(cfg.package)
        if package_dir is not None:
            audit = audit_codebase(package_dir, contracts_module=cfg.contracts_module)
            own_tables = {table for table, _location, _kind in _collect_table_refs(target)}
            shared = own_tables & set(audit.shared_tables)
            if shared:
                blockers.append(f"shares table(s) with another module: {', '.join(sorted(shared))}")
            if audit.parse_failures:
                blockers.append(
                    f"{len(audit.parse_failures)} file(s) could not be parsed during the "
                    "shared-table scan; results are incomplete"
                )
    return blockers


def _source_path(package_dir: Path, package: str, dotted: str) -> Path | None:
    """The package directory or module file *dotted* names under *package*, if any.

    A module file is a ``.py`` source, a compiled extension module or a sourceless ``.pyc``.
    """
    if not dotted.startswith(f"{package}."):
        return None
    rel = Path(*dotted.removeprefix(f"{package}.").split("."))
    if (package_dir / rel / "__init__.py").is_file():
        return package_dir / rel
    suffixes = (
        ".py",
        *importlib.machinery.EXTENSION_SUFFIXES,
        *importlib.machinery.BYTECODE_SUFFIXES,
    )
    for suffix in suffixes:
        if (package_dir / f"{rel}{suffix}").is_file():
            return package_dir / f"{rel}{suffix}"
    return None


def _contracts_source(package_dir: Path, package: str, contracts_module: str) -> Path | None:
    """The contracts source in Python's own order: a regular package, a module, a namespace dir."""
    source = _source_path(package_dir, package, f"{package}.{contracts_module}")
    namespace_dir = package_dir.joinpath(*contracts_module.split("."))
    if source is None and namespace_dir.is_dir():
        return namespace_dir
    return source


def import_closure(rt: Runtime, module: str) -> tuple[list[str], list[str]]:
    """Helper modules the extracted copy needs, and other declared modules it imports.

    See ``_closure`` for what counts as either.
    """
    helpers, siblings = _closure(rt, module)
    return helpers, sorted(siblings)


def _closure(rt: Runtime, module: str) -> tuple[list[str], dict[str, str]]:
    """The helpers and, per imported sibling module, where its import first appears.

    A sibling maps to ``path:line``, the path relative to the directory that holds
    the application's top-level package and the line of the import that sorts first.

    Scans the module, the contracts package and every helper found, until no
    new helper appears. A helper is package-level code outside every declared
    module and outside the contracts package. ``from pkg import name`` also
    counts ``pkg.name`` when that is a module or package, since
    ``target_module`` alone names only ``pkg``. Type-only imports of another
    module are not reported: they never execute.
    """
    from .builtin._source import SourceReader, _file_package, source_files
    from .builtin.verifier import _owning_module, _package_dir

    cfg = rt.config
    target = next((m for m in rt.modules if m.name == module), None)
    if cfg is None or cfg.package is None or target is None:
        return [], {}
    package = cfg.package
    package_dir = _package_dir(package)
    if package_dir is None:
        return [], {}
    contracts = f"{package}.{cfg.contracts_module}"
    source_root = package_dir.parents[len(package.split(".")) - 1]

    reader = SourceReader()
    helpers: set[str] = set()
    siblings: dict[str, tuple[str, int]] = {}
    pending = [target.package, contracts]
    scanned: set[str] = set()
    while pending:
        name = pending.pop()
        if name in scanned:
            continue
        scanned.add(name)
        if name == contracts:
            source = _contracts_source(package_dir, package, cfg.contracts_module)
        else:
            source = _source_path(package_dir, package, name)
        if source is None:
            continue
        # The copy takes the module's tests along, so what they import counts.
        for path in source_files(source, tests=True).files if source.is_dir() else [source]:
            if path.suffix != ".py":
                continue  # a compiled module has no source to scan
            location = path.relative_to(source_root).as_posix()
            file = reader.file(path, _file_package(package_dir, package, path), location)
            for record in file.imports:
                submodules = [
                    f"{record.target_module}.{imported}" for imported in record.imported_names
                ]
                for candidate in [
                    record.target_module,
                    *(s for s in submodules if _source_path(package_dir, package, s)),
                ]:
                    if not candidate.startswith(f"{package}."):
                        continue
                    if candidate == contracts or candidate.startswith(f"{contracts}."):
                        continue
                    owner = _owning_module(candidate, rt.modules)
                    if owner is not None:
                        if owner.name != module and not record.type_only:
                            where = (location, record.line)
                            siblings[owner.name] = min(siblings.get(owner.name, where), where)
                        continue
                    # Importing a.b.c runs a/__init__.py and a/b/__init__.py too, so
                    # every resolvable ancestor package is part of the closure.
                    parts = candidate.split(".")
                    for depth in range(len(package.split(".")) + 1, len(parts) + 1):
                        name = ".".join(parts[:depth])
                        if _source_path(package_dir, package, name) is not None:
                            helpers.add(name)
                            pending.append(name)
    return sorted(helpers), {name: f"{file}:{line}" for name, (file, line) in siblings.items()}


_IMPORT_CHECK_UNDER = """
def under(path, parent):
    path, parent = os.path.normcase(path), os.path.normcase(parent)
    try:
        return os.path.commonpath([path, parent]) == parent
    except ValueError:  # different drives on Windows
        return False
"""


def listener_inventory(rt: Runtime, package: str, *, app: Any = None) -> Counter[str]:
    """Count live bindings and, for the source app, startup-only listeners."""
    from .builtin.outbox import _listener_id

    bus = rt.event_bus
    assert bus is not None  # bootstrapped
    local = rt.module_bus(bus, package)
    listeners = Counter(
        f"{_listener_id(handler)} for {event_type.__module__}.{event_type.__qualname__}"
        for event_type in bus.registered_event_types()
        for handler in local.listeners_for(event_type)
    )
    if app is not None:
        from ._inspect import startup_listeners

        listeners.update(startup_listeners(app, package))
    return listeners


_IMPORT_REPORT = "modulith-gate-report:"

_IMPORT_CHECK = (
    """
import builtins, importlib, importlib.metadata, json, os, re, site, sys, sysconfig
root, dotted, source = sys.argv[1:4]
declared, covered = (set(json.loads(arg)) for arg in sys.argv[4:6])
app_package = sys.argv[6]
sys.path.insert(0, root)
listeners = {}
if app_package:
    module = dotted.removeprefix(app_package + ".")
    from modulith import runtime
    from modulith._worker import _bootstrap_worker, _load_worker_modules, _mount_worker_routers
    from modulith.config import _broker_url_in_secret
    from modulith.extract import _uncovered_plugins, listener_inventory
    from modulith.runtime import _inspection_bootstrap, _runtime

    # Match the generated service's installed plugins. An editable source
    # project can register a plugin from a sibling package the service does
    # not ship. Loading it could hide missing listeners or fail the import
    # check just because the plugin itself lives in the source tree.
    create_manager = runtime.create_plugin_manager

    def import_only_manager(**kwargs):
        absent = [name for name, _ in _uncovered_plugins(covered)]
        kwargs["disable"] = sorted(set(kwargs.get("disable", ())).union(absent))
        manager = create_manager(**kwargs)
        for name in ("modulith_register_brokers", "modulith_register_consumers"):
            hook = manager.subset_hook_caller(name, remove_plugins=manager.get_plugins())
            setattr(manager.hook, name, hook)
        return manager

# Start before plugins can populate sys.modules or import application code.
loaded_before = set(sys.modules)
# Top-level packages each top-level package imports, recorded also when the
# imported module is already loaded. An import neither hook sees, such as one
# through a reference to import_module taken before this script ran, is not.
imports = {}
real_import, real_import_module = builtins.__import__, importlib.import_module


def record(importer_globals, name):
    importer = str((importer_globals or {}).get("__name__") or "").split(".")[0]
    imports.setdefault(importer, set()).add(name.split(".")[0])


def recording_import(name, globals=None, locals=None, fromlist=(), level=0):
    if level == 0:
        record(globals, name)
    return real_import(name, globals, locals, fromlist, level)


def recording_import_module(name, package=None):
    if not name.startswith("."):
        record(sys._getframe(1).f_globals, name)
    return real_import_module(name, package)


builtins.__import__, importlib.import_module = recording_import, recording_import_module
if app_package:
    # The CLI already handled verification (including --force) in the source.
    # The operator supplies the broker URL when the real worker starts.
    token = _inspection_bootstrap.set(True)
    deferred_url = _broker_url_in_secret.set(True)
    runtime.create_plugin_manager = import_only_manager
    try:
        _bootstrap_worker(app_package)
    finally:
        runtime.create_plugin_manager = create_manager
        _broker_url_in_secret.reset(deferred_url)
        _inspection_bootstrap.reset(token)
    modules = _load_worker_modules(app_package, [module])
    _mount_worker_routers([module], modules)
    listeners = listener_inventory(_runtime, dotted)
else:
    importlib.import_module(dotted)
    for name in sys.argv[7:]:
        try:
            importlib.import_module(name)
        except ModuleNotFoundError as exc:
            if exc.name != name:
                raise
builtins.__import__, importlib.import_module = real_import, real_import_module
"""
    + _IMPORT_CHECK_UNDER
    + """
root, source = os.path.realpath(root), os.path.realpath(source)
# A directory holding the project would exempt its first-party code too. That
# covers a prefix and, on Windows, site.getsitepackages(), which lists each
# prefix itself; the library directories inside such a prefix stay exempt.
prefixes = {os.path.realpath(p) for p in (sys.prefix, sys.base_prefix, sys.exec_prefix)}
libraries = [sysconfig.get_path(n) for n in ("stdlib", "platstdlib", "purelib", "platlib")]
libraries += site.getsitepackages() + [site.getusersitepackages()]
libraries = {os.path.realpath(p) for p in libraries} - prefixes
# Extension modules (Windows DLLs) and pip VCS checkouts sit beside a prefix's
# library directories. They stay exempt, but unlike a library directory they do
# not narrow an app installed there to its top-level package.
extras = {os.path.join(p, sub) for p in prefixes for sub in ("DLLs", "src")}
# An installed copy of the app shares its library directory with every other
# distribution, so only the app's own top-level package counts as first-party.
if any(under(source, p) for p in libraries):
    source = os.path.join(source, dotted.split(".")[0])
exempt = {p for p in prefixes | libraries | extras if not under(source, p)}
by_top_level = importlib.metadata.packages_distributions()


def is_declared(name):
    owners = by_top_level.get(name.split(".")[0], ())
    return any(re.sub(r"[-_.]+", "-", d).lower() in declared for d in owners)


leaked = sorted(
    name
    for name, mod in list(sys.modules.items())
    if isinstance(getattr(mod, "__file__", None), str)
    and under(os.path.realpath(mod.__file__), source)
    and not under(os.path.realpath(mod.__file__), root)
    and not any(under(os.path.realpath(mod.__file__), p) for p in exempt)
    and not is_declared(name)
)
if leaked:
    sys.exit(
        "ImportError: imported " + ", ".join(leaked) + " from the source tree " + source
        + ", outside the extracted service; move that code into the module or a helper "
        "under the package, or declare it as a dependency"
    )
new_top_levels = {n.split(".")[0] for n in sys.modules if n not in loaded_before}
new_top_levels.discard(dotted.split(".")[0])


def loaded_owners(top):
    owners = by_top_level.get(top, ())
    if len(owners) < 2:
        return set(owners)
    # Namespace packages (opentelemetry-api, -sdk, ...) share one top-level name,
    # so credit only the distributions shipping a file that was actually loaded.
    paths = {
        os.path.realpath(mod.__file__)
        for name, mod in list(sys.modules.items())
        if name not in loaded_before
        and name.split(".")[0] == top
        and isinstance(getattr(mod, "__file__", None), str)
    }
    shipped = set()
    for d in owners:
        dist = importlib.metadata.distribution(d)
        if any(os.path.realpath(dist.locate_file(f)) in paths for f in dist.files or ()):
            shipped.add(d)
    return shipped or (set(owners) if paths else set())


def is_covered(top):
    owners = loaded_owners(top)
    return bool(owners) and all(re.sub(r"[-_.]+", "-", d).lower() in covered for d in owners)


# A distribution the service installs brings what it imports, optional imports
# included, so only what the service's code reaches without passing through one
# counts. An importer no distribution owns (the standard library, or unknown) and
# a package no import statement named stand for the service's code.
pending = [dotted.split(".")[0], *(i for i in imports if not by_top_level.get(i))]
pending += new_top_levels - set().union(*imports.values())
seen, reached = set(), set()
while pending:
    top = pending.pop()
    if top not in seen:
        seen.add(top)
        if not is_covered(top):
            reached.add(top)
            pending += imports.get(top, ())
distributions = sorted({d for top in new_top_levels & reached for d in loaded_owners(top)})
print("""
    + repr("\n" + _IMPORT_REPORT)
    + """, json.dumps(dict(distributions=distributions, listeners=listeners)), file=sys.stderr)
"""
)

_IMPORT_CHECK_TIMEOUT = 120
_TRACEBACK_FRAME = re.compile(r'^\s*File "(.+)", line (\d+)')


def _last_frame(stderr_lines: list[str], gate_root: Path) -> str | None:
    """``path:line`` of the last traceback frame in a file, or None when there is none.

    A path inside the throw-away *gate_root* is shown relative to it, which is
    also its path in the source package. The gate script's own frame
    (``<string>``) and frozen modules have no file to point at.
    """
    for line in reversed(stderr_lines):
        match = _TRACEBACK_FRAME.match(line)
        if match is None or match[1].startswith("<"):
            continue
        path = Path(match[1])
        if path.is_relative_to(gate_root):
            path = path.relative_to(gate_root)
        return f"{path.as_posix()}:{match[2]}"
    return None


def _run_import_check(
    command: Sequence[str], *, cwd: Path, env: dict[str, str] | None, failure: str
) -> dict[str, Any]:
    # Descendants can hold a pipe open past the child's exit. Capture only
    # stderr, in a file, so even an import that starts a process is bounded.
    with tempfile.TemporaryFile() as stderr_file:
        try:
            returncode = subprocess.run(
                [sys.executable, "-B", "-c", *command],
                cwd=cwd,
                env=env,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=stderr_file,
                timeout=_IMPORT_CHECK_TIMEOUT,
            ).returncode
        except subprocess.TimeoutExpired:
            raise ValueError(f"{failure}: import timed out") from None
        stderr_file.seek(0)
        lines = stderr_file.read().decode(errors="replace").strip().splitlines()
    if returncode != 0:
        reason = lines[-1] if lines else f"exit code {returncode}"
        frame = _last_frame(lines, cwd)
        where = f" (at {frame})" if frame else ""
        raise ValueError(f"{failure}: {reason}{where}")
    for line in reversed(lines):
        if line.startswith(_IMPORT_REPORT):
            report: dict[str, Any] = json.loads(line.removeprefix(_IMPORT_REPORT))
            return report
    raise ValueError(f"{failure}: import check exited without a report")


def _inspect_source(package: str, dotted: str, explicit: str, *targets: str) -> None:
    """Run only in the child. Let the app configure itself before discovery."""
    from ._inspect import source_app
    from .runtime import _inspection_bootstrap, _runtime

    _inspection_bootstrap.set(True)
    _runtime.configure(package=package)
    target, app = source_app(list(targets), explicit=explicit == "1")
    _runtime.ensure_bootstrapped()
    report = {"listeners": listener_inventory(_runtime, dotted, app=app), "target": target}
    print(f"\n{_IMPORT_REPORT}{json.dumps(report)}", file=sys.stderr, flush=True)


def app_listener_inventory(
    package: str, dotted: str, targets: list[str], *, explicit: bool
) -> tuple[Counter[str], str]:
    """Include listeners only the source entry point imports, even without an HTTP router."""
    report = _run_import_check(
        [
            "import sys; from modulith.extract import _inspect_source; _inspect_source(*sys.argv[1:])",
            package,
            dotted,
            "1" if explicit else "0",
            *targets,
        ],
        cwd=Path.cwd(),
        env={**os.environ, "PYTHONPATH": os.pathsep.join(p for p in sys.path if p)},
        failure=f"cannot inspect listener registrations in {', '.join(targets)}",
    )
    return Counter(report["listeners"]), report["target"]


def _worker_environment(root: Path) -> dict[str, str]:
    """Use the generated worker settings, without the monolith's environment overrides."""
    env = {
        k: v for k, v in os.environ.items() if not k.startswith("MODULITH_") and k != "REDIS_URL"
    }
    for line in (root / ".env.example").read_text(encoding="utf-8").splitlines():
        if line and not line.startswith("#"):
            key, value = line.split("=", 1)
            env[key] = value
    return env


def _check_imports(
    root: Path,
    dotted: str,
    source: Path,
    also: Sequence[str] = (),
    declared: Collection[str] = (),
    covered: Collection[str] = (),
    worker: tuple[str, Counter[str]] | None = None,
) -> list[str]:
    """Import *dotted* in a fresh interpreter from the extracted tree at *root*; raise if it fails.

    With *worker* (the application package and its source listener inventory),
    run the worker's selective imports and require every registration to survive.
    Otherwise each module of *also* is imported too, and only that exact module being
    absent is tolerated, as ``_worker._import_contracts`` and
    ``_import_manifest`` do. Returns the third-party distributions the imports
    loaded, so the caller can compare them with what the service declares. What a
    distribution named in *covered* (canonical names: what the service installs)
    imports itself is left out, such as an optional import of another package
    that happens to be installed.

    *root* goes first on the child's ``sys.path`` explicitly, so neither
    ``PYTHONSAFEPATH`` nor an installed copy of the monolith can shadow it.
    Any module the child then loads from *source* (the monolith's source
    directory, reachable through ``PYTHONPATH`` or an editable install) is a
    failure: the deployed service will not have it. When *source* lies in a
    library directory (the app is an installed copy), only the app's top-level
    package counts, so other installed distributions stay exempt.

    A leaked module whose top-level package belongs to an installed
    distribution named in *declared* (canonical names) is exempt: the service
    installs that distribution instead of carrying a copy.

    Runs the extracted module's code, which is acceptable because extract is
    a trusted-source tool that already imports the app to discover modules.
    The child runs on a throw-away copy of *root*, so files that import writes
    never reach the published output.
    """
    with tempfile.TemporaryDirectory(prefix=f".{root.name}.gate.", dir=root.parent) as scratch:
        gate_root = Path(scratch) / root.name
        shutil.copytree(root, gate_root)
        report = _run_import_check(
            [
                _IMPORT_CHECK,
                str(gate_root),
                dotted,
                str(source),
                json.dumps(sorted(declared)),
                json.dumps(sorted(covered)),
                worker[0] if worker is not None else "",
                *also,
            ],
            cwd=gate_root,
            env=_worker_environment(gate_root) if worker is not None else None,
            failure=f"the extracted service cannot import {dotted}",
        )
    if worker is not None and (missing := worker[1] - Counter(report["listeners"])):
        raise ValueError(
            f"the extracted worker for {dotted} is missing listener registration(s): "
            f"{', '.join(sorted(missing.elements()))}. Import the listeners from "
            f"{dotted} itself so they register without its siblings, app entry point or lifespan."
        )
    distributions: list[str] = report["distributions"]
    return distributions


def _canonical_name(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def _applies(requirement: Requirement, extras: Collection[str] = ()) -> bool:
    marker = requirement.marker
    return marker is None or any(marker.evaluate({"extra": extra}) for extra in extras or ("",))


def _declared_distributions(dependencies: list[str]) -> set[str]:
    """Follow active dependency edges in the extracting environment's metadata."""
    from packaging.requirements import Requirement

    declared: set[str] = set()
    seen: set[tuple[str, frozenset[str]]] = set()
    pending = [req for req in map(Requirement, dependencies) if _applies(req)]
    while pending:
        req = pending.pop()
        name = _canonical_name(req.name)
        extras = frozenset(map(_canonical_name, req.extras))
        if (name, extras) in seen:
            continue
        seen.add((name, extras))
        declared.add(name)
        try:
            requires = importlib.metadata.requires(name) or []
        except importlib.metadata.PackageNotFoundError:
            continue
        for child in map(Requirement, requires):
            if _applies(child, extras):
                pending.append(child)
    return declared


def _validate_module_name(value: str, *, what: str) -> None:
    """Reject a module/helper name that is not a safe dotted Python identifier.

    ``module`` (and each ``helpers`` entry) comes from ``ModuleInfo.name``/
    import records sourced from the pluggable ``modulith_discover_modules``
    hook — untrusted, plugin-supplied input — and is turned into a filesystem
    path via ``Path(*value.split("."))`` before any write. An absolute-looking
    or ``..``-carrying value would escape the intended output tree (mirrors
    ``config._validate_contracts_module``'s treatment of the sibling field).
    """
    parts = value.split(".")
    if not value or any(not part.isidentifier() or keyword.iskeyword(part) for part in parts):
        raise ValueError(
            f"{what} must be a non-empty dot-separated Python identifier, got {value!r}"
        )


def _toml_scalar(value: Any) -> str:
    """Render a Python value as a TOML scalar/array/inline-table literal."""
    if value is None:
        raise ValueError("None has no TOML scalar representation")
    if isinstance(value, dict):
        pairs = ", ".join(
            f"{_toml_scalar(str(k))} = {_toml_scalar(v)}" for k, v in value.items() if v is not None
        )
        return "{ " + pairs + " }" if pairs else "{}"
    if isinstance(value, (list, tuple)):
        return "[" + ", ".join(_toml_scalar(item) for item in value) + "]"
    # TOML accepts UTF-8 directly, but rejects JSON surrogate pairs and literal DEL.
    return json.dumps(value, ensure_ascii=False).replace("\x7f", r"\u007f")


def _dependencies(cfg: Configuration, source_deps: list[str]) -> list[str]:
    from packaging.requirements import Requirement

    from . import __version__

    extras = {"fastapi", "cli"}
    if cfg.broker == "redis-streams":
        extras.add("redis")
    if cfg.broker == "database" or cfg.outbox == "postgres":
        extras.add("database")
    if cfg.outbox == "postgres":
        extras.add("postgres")

    others = []
    has_psycopg = False
    for dep in source_deps:
        req = Requirement(dep)
        name = _canonical_name(req.name)
        if name == "modupy":
            requested = sorted(map(_canonical_name, req.extras))
            if req.marker is None:
                extras.update(requested)
            elif requested:
                # The image can run another Python or platform. Let its installer
                # evaluate the marker while keeping the worker's exact version pin.
                others.append(f"modupy[{','.join(requested)}]=={__version__}; {req.marker}")
        else:
            others.append(dep)
            if name == "psycopg" and req.marker is None:
                has_psycopg = True

    dependencies = [f"modupy[{','.join(sorted(extras))}]=={__version__}", *others]
    broker_url = _configured_broker_url(cfg.broker_options)
    if (
        cfg.broker == "database"
        and isinstance(broker_url, str)
        and broker_url.startswith(("postgres://", "postgresql"))
        and not has_psycopg
    ):
        dependencies.append("psycopg[binary]>=3.1,<4.0")
    return dependencies


def _image_python(requires_python: str | None) -> str:
    """Pick the lowest supported minor with an allowed final Python release.

    Without a lower bound, prefer the interpreter that imported the copy.
    A minor tag floats across patch releases. Allow a patch floor such as
    >=3.12.4, but pin a patch when the requirement also caps that minor.
    """
    running = f"{sys.version_info.major}.{sys.version_info.minor}"
    if not requires_python:
        return running if running in _IMAGE_MINORS else next(reversed(_IMAGE_MINORS))

    from packaging.specifiers import InvalidSpecifier, SpecifierSet
    from packaging.version import InvalidVersion, Version

    try:
        specifiers = SpecifierSet(requires_python)
        # A boundary and its successor tell us where a floating tag could
        # stop satisfying the requirement. Neither proves a patch exists.
        boundaries: set[int] = set()
        for spec in specifiers:
            patch = Version(spec.version.removesuffix(".*")).micro
            boundaries.update((patch, patch + 1))
    except (InvalidSpecifier, InvalidVersion) as exc:
        raise ValueError(f"invalid requires-python {requires_python!r}: {exc}") from exc

    known = _IMAGE_MINORS.copy()
    running_is_final = running in known and sys.version_info.releaselevel == "final"
    if running_is_final:
        known[running] = max(known[running], sys.version_info.micro)
    installed = f"{running}.{sys.version_info.micro}"
    has_floor = any(spec.operator in {">", ">=", "~=", "==", "==="} for spec in specifiers)
    prefer_installed = not has_floor and running_is_final and installed in specifiers
    if prefer_installed:
        known = {running: known[running], **known}
    for minor, latest in known.items():
        if f"{minor}.{latest}" in specifiers and all(
            f"{minor}.{patch}" in specifiers for patch in boundaries if patch > latest
        ):
            return minor
        if prefer_installed and minor == running:
            return installed
        for patch in range(latest, -1, -1):
            release = f"{minor}.{patch}"
            if release in specifiers:
                return release
    raise ValueError(
        f"no supported Python image ({', '.join(_IMAGE_MINORS)}) satisfies "
        f"requires-python {requires_python!r}"
    )


def _service_name(module: str) -> str:
    """Use ASCII for packaging and Docker, keeping the Python module unchanged."""
    if not module.isascii() or module.startswith("_"):
        module = "modupy-" + module.encode("punycode").decode("ascii").rstrip("-")
    return f"{module}-service"


def _render_pyproject(
    *,
    cfg: Configuration,
    module: str,
    source_deps: list[str],
    requires_python: str | None = None,
    allow_direct_references: bool = False,
) -> str:
    dependencies = _dependencies(cfg, source_deps)
    assert cfg.package is not None
    root_package = cfg.package.split(".", 1)[0]
    lines = [
        "[build-system]",
        'requires = ["hatchling>=1.27"]',
        'build-backend = "hatchling.build"',
        "",
        "[project]",
        f"name = {_toml_scalar(_service_name(module))}",
        'version = "0.1.0"',
        f"requires-python = {_toml_scalar(requires_python or f'>={_image_python(None)}')}",
        f"dependencies = {_toml_scalar(dependencies)}",
        "",
        "[tool.hatch.build.targets.wheel]",
        f"packages = {_toml_scalar([root_package])}",
    ]
    if allow_direct_references:
        lines += ["", "[tool.hatch.metadata]", "allow-direct-references = true"]
    lines += [
        "",
        "[tool.modulith]",
        f"package = {_toml_scalar(cfg.package)}",
    ]
    for key in _CONFIG_TABLE_KEYS:
        value = getattr(cfg, key)
        if value is None or (key == "broker" and value == "memory"):
            continue  # a worker refuses the in-memory broker
        # Redacting the URL below removes the setting that selected database.
        if cfg.is_explicit(key) or (key == "broker" and value == "database"):
            lines.append(f"{_toml_scalar(key)} = {_toml_scalar(value)}")

    if cfg.outbox_options:
        lines += ["", "[tool.modulith.outbox_options]"]
        lines += [
            f"{_toml_scalar(str(k))} = {_toml_scalar(v)}"
            for k, v in cfg.outbox_options.items()
            if v is not None
        ]

    broker_options = {k: v for k, v in cfg.broker_options.items() if k not in ("url", "dsn")}
    if broker_options:
        lines += ["", "[tool.modulith.broker_options]"]
        lines += [
            f"{_toml_scalar(str(k))} = {_toml_scalar(v)}"
            for k, v in broker_options.items()
            if v is not None
        ]

    module_subscriptions = cfg.subscriptions.get(module)
    if module_subscriptions:
        lines += ["", "[tool.modulith.subscriptions]"]
        lines.append(f"{_toml_scalar(module)} = {_toml_scalar(module_subscriptions)}")

    if cfg.is_explicit("verify_disabled_rules") and cfg.verify_disabled_rules:
        lines += ["", "[tool.modulith.verify]"]
        lines.append(f"disabled_rules = {_toml_scalar(list(cfg.verify_disabled_rules))}")

    return "\n".join(lines) + "\n"


def _broker_directories(cfg: Configuration) -> list[str]:
    """Absolute directories the copied broker options name. Below one that root
    owns, only root can create them; any other lies in the home or in ``/app``."""
    found = []
    for key in ("state_dir", "sqlite_path", "hint_path", "shm_name"):
        path = PurePosixPath(str(cfg.broker_options.get(key) or ""))
        if path.is_absolute():
            found.append(str(path if key == "state_dir" else path.parent))
    return list(dict.fromkeys(found))


def _render_dockerfile(
    *,
    module: str,
    package: str,
    requires_python: str | None = None,
    directories: Sequence[str] = (),
) -> str:
    root_package = package.split(".", 1)[0]
    # Mode 0700: modupy refuses a state directory that others can open.
    create = "".join(
        f" \\\n && {{ [ -e {name} ] || install -d -o app -g app -m 700 {name}; }}"
        for name in map(shlex.quote, directories)
    )
    return (
        f"FROM python:{_image_python(requires_python)}-slim\n"
        "WORKDIR /app\n"
        "COPY pyproject.toml ./\n"
        f"COPY {root_package}/ ./{root_package}/\n"
        "RUN pip install --no-cache-dir .\n"
        f"RUN useradd --create-home --uid 10001 app \\\n && chown -R app:app /app{create}\n"
        "USER 10001\n"
        f"ENV MODULITH_MODULE={module}\n"
        f"ENV MODULITH_APP_PACKAGE={package}\n"
        + "".join(f"ENV {name}={value}\n" for name, value in CONTAINER_ENV.items())
        + "EXPOSE 8000\n"
        'CMD ["uvicorn", "modulith._worker:create_app", "--factory", '
        '"--host", "0.0.0.0", "--port", "8000"]\n'
    )


def _render_env_example(*, cfg: Configuration, module: str, package: str) -> str:
    broker = single_host_broker(cfg)
    lines = [f"MODULITH_MODULE={module}", f"MODULITH_APP_PACKAGE={package}"]
    if broker is not None:
        lines += [
            f"# The application was extracted with {broker}, which connects processes on",
            "# one host only. Give both sides the same networked broker: database or",
            "# redis-streams, and its URL.",
        ]
    if broker is not None or cfg.topology != "processes":
        lines += [
            '# The application must run with topology = "processes". In one process, the',
            "# default, it exchanges no event with this service.",
        ]
    lines += [
        f"MODULITH_BROKER={cfg.broker if broker is None or cfg.broker == 'database' else ''}",
        "MODULITH_BROKER_URL=",
    ]
    if cfg.broker == "redis-streams":
        lines.append("REDIS_URL=")
    lines += [
        "MODULITH_BROKER_SCHEMA=",
        "MODULITH_OUTBOX=",
        "MODULITH_OUTBOX_URL=",
        "UVICORN_LOG_LEVEL=info",
    ]
    return "\n".join(lines) + "\n"


def _unresolved_dynamic_imports(output: Path, dest_pkg: Path, package: str) -> list[str]:
    """README bullets for each dynamic import in the copied sources the scan could not resolve."""
    from .builtin._source import SourceReader, _file_package, source_files

    reader = SourceReader()
    entries: list[str] = []
    for path in source_files(dest_pkg, tests=True).files:
        where = path.relative_to(output).as_posix()
        file = reader.file(path, _file_package(dest_pkg, package, path), where)
        entries += [f"`{where}:{line}` `{call}`" for line, call in file.unresolved]
    return entries


_UNDECLARED_NOTE = (
    "The import check loaded these third-party distributions, which the generated "
    "`pyproject.toml` dependencies do not install (directly or through `modupy`'s own "
    "requirements). Add the ones the service needs to `dependencies`:"
)


_DEPENDENCIES_OUTSIDE_PROJECT_NOTE = (
    "The source `pyproject.toml` declares dependencies outside `[project].dependencies` "
    "(`dynamic` lists `dependencies`, or `[tool.poetry]` is present). The generated "
    "`pyproject.toml` takes its dependencies from `[project].dependencies` only, so add "
    "the ones the service needs to `dependencies` by hand."
)


_PLUGINS_NOTE = (
    "These modupy plugins are active in the source project, and the generated dependencies "
    "do not install them, so their hooks (event routing, tracing, boundary rules) do not run "
    "in this service. Add each plugin's distribution to `dependencies`, or copy the plugin "
    'here and register it under `[project.entry-points."modulith"]`:'
)


def _uncovered_plugins(covered: set[str]) -> list[tuple[str, str]]:
    """Names and README entries of plugins the generated service won't install."""
    plugins = []
    for plugin in importlib.metadata.entry_points(group="modulith"):
        if plugin.dist is not None and _canonical_name(plugin.dist.name) not in covered:
            plugins.append(
                (plugin.name, f"`{plugin.name}` = `{plugin.value}`, from `{plugin.dist.name}`")
            )
    return sorted(set(plugins))


def _render_readme(
    *,
    cfg: Configuration,
    module: str,
    pkg_name: str,
    helpers: list[str],
    notes: list[str],
    dynamic_imports: Sequence[str] = (),
    undeclared: Sequence[str] = (),
    dependencies_outside_project: bool = False,
    direct_references: bool = False,
    plugins: Sequence[str] = (),
) -> str:
    image = _canonical_name(_service_name(module))
    lines = [
        f"# {module}-service",
        "",
        f"Standalone service extracted from the `{module}` module of `{pkg_name}`.",
        "",
    ]
    if direct_references:
        lines += [
            "The source project allows direct dependency references. Make those URLs available "
            "to the installer, including inside Docker builds. Local wheels are not copied.",
            "",
        ]
    if cfg.broker == "database":
        lines += [
            "Set `MODULITH_BROKER_URL` in the environment or Docker's `.env` file before "
            "starting the service. Extraction omits the source database URL.",
            "",
        ]
    if (broker := single_host_broker(cfg)) is not None:
        lines += [
            "## Choose a broker first",
            "",
            f"The application was extracted with {broker}, which connects processes on one host "
            "only: until that changes, no event of the application reaches this service, and none "
            "of its own gets out. Give both sides `MODULITH_BROKER=database` or "
            "`MODULITH_BROKER=redis-streams` with the same `MODULITH_BROKER_URL`, and add "
            "`modupy[database]` or `modupy[redis]` to the `dependencies` in `pyproject.toml`.",
            "",
        ]
    if broker is not None or cfg.topology != "processes":
        lines += [
            "## Run the application with one process per module",
            "",
            'The application must run with `topology = "processes"` in its `pyproject.toml`, or as '
            "`modulith run <main module>:app --topology processes`. In one process, the default, it "
            "sends no event to this service and receives none, and nothing warns about it.",
            "",
        ]
    lines += [
        "## Run locally",
        "",
        "```",
        "pip install -e .",
        f"MODULITH_MODULE={module} MODULITH_APP_PACKAGE={pkg_name} "
        "uvicorn modulith._worker:create_app --factory",
        "```",
        "",
        "Or run it the way the whole application runs, one process per module:",
        "",
        "```",
        f"modulith run {pkg_name}:app --topology processes",
        "```",
        "",
        "## Run with Docker",
        "",
        "```",
        f"docker build -t {image} .",
        f"docker run --env-file .env -p 8000:8000 {image}",
        "```",
        "",
        "The service runs as the user `app` (uid 10001), not as root. A directory you mount for "
        "it to write to, such as one with a SQLite file, must belong to that uid.",
        "",
        "## Environment variables",
        "",
        "| Variable | Purpose |",
        "| --- | --- |",
        f"| `MODULITH_MODULE` | Module to serve (this image serves only `{module}`) |",
        "| `MODULITH_APP_PACKAGE` | Top-level application package |",
        "| `MODULITH_BROKER` | Broker adapter scheme |",
        "| `MODULITH_BROKER_URL` | Broker connection string |",
        "| `MODULITH_BROKER_SCHEMA` | Broker-side schema/prefix |",
        "| `MODULITH_OUTBOX` | Outbox adapter (`memory`, or a durable adapter such as `postgres`) |",
        "| `MODULITH_OUTBOX_URL` | Async SQLAlchemy URL of the database the outbox store binds to |",
        "| `UVICORN_LOG_LEVEL` | uvicorn log level |",
        "| `UVICORN_TIMEOUT_KEEP_ALIVE` | Seconds an idle connection stays open; must be longer "
        "than the idle timeout of the load balancer in front, or some requests get a 502 "
        "(the image sets 620) |",
        "| `UVICORN_TIMEOUT_GRACEFUL_SHUTDOWN` | Seconds open requests get to finish when the "
        "service stops (the image sets 20) |",
        "",
        "## Routes",
        "",
        f"`/health` is served at the root (no reverse proxy in this standalone "
        "service); the module's own routes are mounted under "
        f"`/{module}`.",
        "",
        "## Outbox",
        "",
        "The service binds its outbox store from `MODULITH_OUTBOX_URL` "
        "(`[tool.modulith] outbox_url`) at startup. When `MODULITH_OUTBOX` "
        "is not `memory`, the service refuses to start without one "
        "(unless module code it imports binds a store itself): `main.py` is "
        "not copied into an extracted service, so its lifespan wiring never "
        "runs.",
        "",
        "## Database migrations",
        "",
        "```",
        "MODULITH_OUTBOX_URL=... modulith migrate",
        "```",
        "",
        "Run it before the first start with a durable outbox, and again after upgrading "
        "modupy. It creates the outbox tables, and the `database` broker's, in the database "
        "`MODULITH_OUTBOX_URL` names. A broker on another database needs "
        "`modulith migrate --url <broker URL>` as well, unless the application already ran it "
        "there. The command needs `modupy[postgres]`, or `modupy[database]` for MySQL and "
        "SQLite, among the `dependencies` in `pyproject.toml`. PostgreSQL requires "
        "`psycopg[binary]`, which `modupy[postgres]` installs.",
        "",
        "## Next steps",
        "",
        "- `modulith k8s-manifest` generates a Deployment/Service for this image.",
        "- `modulith openapi` generates this service's OpenAPI schema.",
    ]

    if helpers:
        lines += [
            "",
            "## Copied helper modules — review these",
            "",
            "Package-level code this module or its contracts import, directly or "
            "transitively, outside any "
            "declared module and outside the contracts package. Copied so "
            "the extracted service still imports; review whether it belongs "
            "here or should become part of the contract:",
            "",
        ]
        lines += [f"- `{helper}`" for helper in helpers]

    if notes or dynamic_imports or undeclared or dependencies_outside_project or plugins:
        lines += ["", "## Extraction notes"]
    if dependencies_outside_project:
        lines += ["", _DEPENDENCIES_OUTSIDE_PROJECT_NOTE]
    if notes:
        lines += [
            "",
            "Extracted with `--force`, overriding the following blockers:",
            "",
        ]
        lines += [f"- {note}" for note in notes]
    if dynamic_imports:
        lines += [
            "",
            "The import scan is static and could not resolve these dynamic imports, so "
            "anything they load was not copied. Check that each target is in the service:",
            "",
        ]
        lines += [f"- {entry}" for entry in dynamic_imports]
    if undeclared:
        lines += ["", _UNDECLARED_NOTE, ""]
        lines += [f"- `{name}`" for name in undeclared]
    if plugins:
        lines += ["", _PLUGINS_NOTE, ""]
        lines += [f"- {plugin}" for plugin in plugins]

    return "\n".join(lines) + "\n"


def _required_package_initializers(package_dir: Path, package: str) -> list[Path]:
    package_parts = package.split(".")
    source_root = package_dir
    for _ in package_parts:
        source_root = source_root.parent

    initializers: list[Path] = []
    current = source_root
    for part in package_parts:
        current /= part
        initializers.append(current / "__init__.py")
    return initializers


def _validate_initializers(initializers: list[Path]) -> None:
    from .builtin.verifier import _parse_source

    for initializer in initializers:
        if initializer.parent.is_symlink():
            raise ValueError(f"source package {initializer.parent} is a symlink")
        if initializer.is_symlink():
            raise ValueError(f"source package initializer {initializer} is a symlink")
        if not initializer.exists():
            continue
        try:
            tree = _parse_source(initializer)
        except (OSError, SyntaxError) as exc:
            raise ValueError(f"cannot validate package initializer {initializer}: {exc}") from None
        statements = [
            statement
            for statement in tree.body
            if not isinstance(statement, ast.Pass)
            and not (isinstance(statement, ast.ImportFrom) and statement.module == "__future__")
            and not (
                isinstance(statement, ast.Expr)
                and isinstance(statement.value, ast.Constant)
                and isinstance(statement.value.value, str)
            )
        ]
        if statements:
            raise ValueError(
                f"package initializer {initializer} contains imports or executable behavior "
                "that extraction cannot preserve safely; move that behavior into the selected "
                "module or an explicit startup hook"
            )


def _validate_package_initializers(package_dir: Path, package: str) -> None:
    _validate_initializers(_required_package_initializers(package_dir, package))


@dataclass(frozen=True)
class _SourceProject:
    dependencies: list[str]
    outside_project: bool = False
    requires_python: str | None = None
    direct_references: bool = False


def _source_dependencies() -> _SourceProject:
    """Read dependencies and the metadata needed to build them from the same file."""
    from packaging.requirements import Requirement

    pyproject_path = _find_pyproject()
    if pyproject_path is None:
        return _SourceProject([])
    data = tomllib.loads(_read_pyproject_bytes(pyproject_path).decode())
    project = data.get("project", {})
    dependencies = [dep for dep in project.get("dependencies", []) if isinstance(dep, str)]
    tool = data.get("tool", {})
    # The worker pins modupy itself, replacing any source URL for that requirement.
    direct_references = any(
        req.url is not None and _canonical_name(req.name) != "modupy"
        for req in map(Requirement, dependencies)
    )
    if direct_references:
        hatch = tool.get("hatch")
        metadata = hatch.get("metadata") if isinstance(hatch, dict) else None
        if not isinstance(metadata, dict) or metadata.get("allow-direct-references") is not True:
            raise ValueError(
                "the generated Hatchling project requires an explicit "
                "[tool.hatch.metadata] allow-direct-references = true in the source "
                "pyproject.toml to copy direct dependencies"
            )
    requires_python = project.get("requires-python")
    return _SourceProject(
        dependencies,
        outside_project="dependencies" in project.get("dynamic", []) or "poetry" in tool,
        requires_python=requires_python if isinstance(requires_python, str) else None,
        direct_references=direct_references,
    )


def _write_worker_files(
    *,
    output: Path,
    cfg: Configuration,
    module: str,
    source: _SourceProject,
) -> list[str]:
    """Stage the worker's own configuration in the order reported by the CLI."""
    assert cfg.package is not None
    generated = {
        "pyproject.toml": _render_pyproject(
            cfg=cfg,
            module=module,
            source_deps=source.dependencies,
            requires_python=source.requires_python,
            allow_direct_references=source.direct_references,
        ),
        "Dockerfile": _render_dockerfile(
            module=module,
            package=cfg.package,
            requires_python=source.requires_python,
            directories=_broker_directories(cfg),
        ),
        ".env.example": _render_env_example(cfg=cfg, module=module, package=cfg.package),
    }
    for name, content in generated.items():
        (output / name).write_text(content, encoding="utf-8")
    return list(generated)


def refuse_split_package(package: str) -> None:
    """Raise ``ValueError`` naming every directory when *package* spans more than one."""
    from .builtin._source import _package_portions

    portions = _package_portions(package)
    if len(portions) > 1:
        raise ValueError(
            f"package {package!r} spans {len(portions)} directories "
            f"({', '.join(str(portion) for portion in portions)}); extraction copies one "
            "directory and would leave out the others, so merge them into one directory first"
        )


def installed_copy_location(package_dir: Path) -> Path | None:
    """The interpreter library directory holding *package_dir*, or None for a source tree.

    Windows lists each prefix itself among the site-packages directories; a
    prefix is not a library directory, as in the import check.
    """
    resolved = package_dir.resolve()
    prefixes = {Path(p).resolve() for p in (sys.prefix, sys.base_prefix, sys.exec_prefix)}
    for directory in (*site.getsitepackages(), site.getusersitepackages()):
        library = Path(directory)
        if library.resolve() not in prefixes and resolved.is_relative_to(library.resolve()):
            return library
    return None


def _cleanup_extraction(staging: Path | None, created_parents: list[Path]) -> None:
    if staging is not None:
        # copytree preserves directory modes. Only the private copy can need
        # permission changes, and unlinking a file requires write on its parent.
        for root, _, _ in os.walk(staging):
            mode = os.lstat(root).st_mode
            if stat.S_ISDIR(mode) and not mode & stat.S_IWUSR:
                os.chmod(root, stat.S_IMODE(mode) | stat.S_IWUSR)
        shutil.rmtree(staging)
    for parent in reversed(created_parents):
        try:
            parent.rmdir()
        except OSError as exc:
            # Another writer may have populated or removed this shared parent.
            if exc.errno not in (errno.ENOTEMPTY, errno.EEXIST, errno.ENOENT):
                raise


def write_extraction(
    *,
    cfg: Configuration,
    module: str,
    package_dir: Path,
    output: Path,
    helpers: list[str],
    notes: list[str],
    expected_listeners: Counter[str] | None = None,
) -> list[str]:
    """Build the extraction in staging, then publish it atomically to *output*.

    Returns the paths written, relative to *output*.
    """
    assert cfg.package is not None
    refuse_split_package(cfg.package)
    _validate_module_name(module, what="module")
    module_path = package_dir / Path(*module.split("."))
    if not (module_path.is_dir() and (module_path / "__init__.py").is_file()):
        raise ValueError(f"module {module!r} does not exist as a valid Python package")
    for helper in helpers:
        _validate_module_name(helper, what="helper")
        if _source_path(package_dir, cfg.package, helper) is None:
            raise ValueError(
                f"helper {helper!r} does not exist as a module or package under {cfg.package!r}"
            )
    if package_dir.is_symlink():
        raise ValueError(f"source package {package_dir} is a symlink")
    _validate_package_initializers(package_dir, cfg.package)
    source_root = package_dir.resolve(strict=True)
    output = output.absolute()
    resolved_output = output.resolve(strict=False)
    if output.is_symlink():
        raise ValueError(f"--output {output} is a symlink")
    output_was_empty = output.is_dir() and not any(output.iterdir())
    if output.exists() and not output_was_empty:
        raise FileExistsError(f"--output {output} already exists and is not empty")
    if resolved_output == source_root or resolved_output.is_relative_to(source_root):
        raise ValueError(f"--output {output} is inside source package {source_root}")

    created_parents = []
    staging = None
    try:
        for parent in reversed(output.parents):
            if not parent.is_dir():
                parent.mkdir()
                created_parents.append(parent)
        staging = Path(tempfile.mkdtemp(prefix=f".{output.name}.", dir=output.parent))
        written = _populate_extraction(
            cfg=cfg,
            module=module,
            package_dir=source_root,
            output=staging,
            helpers=helpers,
        )
        source = _source_dependencies()
        # The worker must see the service's settings, including contracts_module
        # and verify_manifests, even if the output is inside the source project.
        written += _write_worker_files(
            output=staging,
            cfg=cfg,
            module=module,
            source=source,
        )
        covered = _declared_distributions(_dependencies(cfg, source.dependencies))
        loaded = _check_imports(
            staging,
            f"{cfg.package}.{module}",
            source_root.parents[len(cfg.package.split(".")) - 1],
            also=(f"{cfg.package}.{cfg.contracts_module}", f"{cfg.package}.{module}._manifest"),
            declared=_declared_distributions(source.dependencies),
            covered=covered,
            worker=(cfg.package, expected_listeners) if expected_listeners is not None else None,
        )
        undeclared = sorted(name for name in loaded if _canonical_name(name) not in covered)
        if undeclared:
            print(
                "warning: the import check loaded third-party distribution(s) the generated "
                f"dependencies do not install: {', '.join(undeclared)}; see Extraction notes "
                "in the README",
                file=sys.stderr,
            )
        plugins = sorted(description for _, description in _uncovered_plugins(covered))
        if plugins:
            print(
                "warning: the generated dependencies do not install these modupy plugins, so "
                f"the service runs without them: {'; '.join(plugins).replace('`', '')}; see "
                "Extraction notes in the README",
                file=sys.stderr,
            )
        if (broker := single_host_broker(cfg)) is not None:
            print(
                f"warning: {broker} connects processes on one host only, so no event passes "
                "between the application and this service until both use a networked broker "
                "(database or redis-streams); see the README",
                file=sys.stderr,
            )
        readme = _render_readme(
            cfg=cfg,
            module=module,
            pkg_name=cfg.package,
            helpers=helpers,
            notes=notes,
            dynamic_imports=_unresolved_dynamic_imports(
                staging, staging.joinpath(*cfg.package.split(".")), cfg.package
            ),
            undeclared=undeclared,
            dependencies_outside_project=source.outside_project,
            direct_references=source.direct_references,
            plugins=plugins,
        )
        (staging / "README.md").write_text(readme, encoding="utf-8")
        written.append("README.md")
        if output.is_symlink():
            raise FileExistsError(f"--output {output} appeared during extraction")
        if output.exists():
            if not output_was_empty or not output.is_dir() or any(output.iterdir()):
                raise FileExistsError(f"--output {output} changed during extraction")
            output.rmdir()
        staging.replace(output)
    except BaseException as error:
        try:
            _cleanup_extraction(staging, created_parents)
        except OSError as cleanup_error:
            raise OSError(f"{error}. Extraction cleanup failed: {cleanup_error}") from cleanup_error
        raise
    return written


def _populate_extraction(
    *,
    cfg: Configuration,
    module: str,
    package_dir: Path,
    output: Path,
    helpers: list[str],
) -> list[str]:
    assert cfg.package is not None
    dest_pkg = output.joinpath(*cfg.package.split("."))
    dest_pkg.mkdir(parents=True)
    ignore = shutil.ignore_patterns("__pycache__", "*.pyc")
    written: list[str] = []

    # A PEP 420 namespace root keeps no initializer, or it would hide the namespace's
    # other portions (an installed company.common beside company.shop).
    current = output
    for part, source_init in zip(
        cfg.package.split("."),
        _required_package_initializers(package_dir, cfg.package),
        strict=True,
    ):
        current /= part
        if source_init.exists():
            init = current / "__init__.py"
            init.write_text("", encoding="utf-8")
            written.append(str(init.relative_to(output)))

    def validate_source(src: Path) -> None:
        for path in (src, *src.rglob("*")):
            if path.is_symlink():
                raise ValueError(
                    f"source symlink {path} is not supported; extracted source must be "
                    "self-contained"
                )

    def ensure_parent_packages(rel: Path) -> None:
        # A namespace folder stays one: an initializer would make module discovery
        # see it as an extra module in the extracted service.
        parent = dest_pkg
        for depth, part in enumerate(rel.parent.parts, start=1):
            parent /= part
            parent.mkdir(exist_ok=True)
            init = parent / "__init__.py"
            source_init = package_dir.joinpath(*rel.parent.parts[:depth], "__init__.py")
            if source_init.exists() and not init.exists():
                init.write_text("", encoding="utf-8")
                written.append(str(init.relative_to(output)))

    def copy_rel(rel: Path) -> None:
        src = package_dir / rel
        dst = dest_pkg / rel
        validate_source(src)
        _validate_initializers(
            [
                package_dir.joinpath(*rel.parent.parts[:depth], "__init__.py")
                for depth in range(1, len(rel.parent.parts) + 1)
            ]
        )
        ensure_parent_packages(rel)
        if src.is_dir():
            shutil.copytree(src, dst, ignore=ignore, symlinks=True, dirs_exist_ok=True)
            for path in sorted(dst.rglob("*")):
                if path.is_file():
                    written.append(str(path.relative_to(output)))
        elif src.is_file():
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src, dst, follow_symlinks=False)
            written.append(str(dst.relative_to(output)))

    copy_rel(Path(*module.split(".")))

    helper_set = set(helpers)

    def inside_helper(dotted: str) -> bool:
        parts = dotted.split(".")
        return any(".".join(parts[:depth]) in helper_set for depth in range(1, len(parts)))

    for helper in helpers:
        if inside_helper(helper):
            continue  # already copied inside its ancestor package
        source = _source_path(package_dir, cfg.package, helper)
        if source is not None:
            copy_rel(source.relative_to(package_dir))

    contracts = f"{cfg.package}.{cfg.contracts_module}"
    contracts_src = _contracts_source(package_dir, cfg.package, cfg.contracts_module)
    if contracts_src is not None and not inside_helper(contracts):
        copy_rel(contracts_src.relative_to(package_dir))

    return written
