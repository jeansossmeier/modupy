"""Default module discovery: walk subpackages of the application root.

Every direct subpackage that doesn't start with an underscore becomes a
module. Single-file modules (.py files at the top level) are not modules
in the modulith sense — modules are packages with their own internal
structure. A ``tests`` or ``test`` package is test code, not a module, and
is never imported; one that looks like a module is reported in the log.

This implementation is registered as a built-in plugin. Users who want
custom discovery (namespace packages, multi-root projects, manifest
files) can disable this and supply their own modulith_discover_modules
hook implementation.
"""

from __future__ import annotations

import ast
import importlib
import importlib.util
import logging
import pkgutil
import traceback
from collections.abc import Iterable
from pathlib import Path
from types import TracebackType

from modulith import ConfigurationError, ModuleInfo, hookimpl
from modulith.discovery import _TEST_PACKAGES, _project_package_dir

logger = logging.getLogger("modulith.discovery")

# Side channel: package name -> one-line failure summary for every module
# whose own code or _manifest.py raised during the most recent discovery
# walk. Discovery itself must not raise for these (one broken module must
# not abort discovery of its siblings — see the loop below), but swallowing
# them entirely would exempt exactly those modules from manifest
# verification: a module that never imports never registers a manifest, so
# the "module silently failed to import" safety net could not fire for the
# very failure mode it documents. The runtime calls
# modulith_after_module_load for every discovered module during bootstrap;
# the hookimpl below turns any recorded failure into a loud, aggregated
# ConfigurationError there.
_import_failures: dict[str, str] = {}


def _application_frames(exc: BaseException, app_package: str) -> list[TracebackType]:
    """The frames of ``exc``'s traceback that ran the application's own code."""
    tb, frames = exc.__traceback__, []
    while tb is not None:
        if f"{tb.tb_frame.f_globals.get('__name__', '')}.".startswith(f"{app_package}."):
            frames.append(tb)
        tb = tb.tb_next
    return frames


def _describe_import_error(exc: BaseException, app_package: str) -> str:
    """``Type: message (file:line)``, the line being the application's innermost one."""
    if isinstance(exc, SyntaxError) and exc.filename:
        return f"{type(exc).__name__}: {exc.msg} ({exc.filename}:{exc.lineno})"
    frames = _application_frames(exc, app_package)
    where = f" ({frames[-1].tb_frame.f_code.co_filename}:{frames[-1].tb_lineno})" if frames else ""
    return f"{type(exc).__name__}: {exc}".removesuffix(": ") + where


def _log_import_error(what: str, exc: Exception, app_package: str) -> None:
    """Log ``exc`` from the application's first frame on: the ones before it are
    this file's and the import system's."""
    frames = _application_frames(exc, app_package)
    start = frames[0] if frames else None
    if start is None and not isinstance(exc, SyntaxError | ModuleNotFoundError):
        start = exc.__traceback__  # nothing in these frames is the application's; hide none
    lines = "".join(traceback.format_exception(type(exc), exc, start)).rstrip()
    logger.error("%s\n%s", what, lines)


def _looks_like_a_module(directory: Path) -> bool:
    """Whether a skipped test package holds what a module has: a manifest, or
    outside pytest's own files a ``@listener`` or an ``APIRouter``."""
    from modulith.audit import _iter_py_files
    from modulith.builtin.docs import _defines_listener
    from modulith.builtin.verifier import _parse_source

    def has_router(body: Iterable[ast.stmt]) -> bool:
        values = (node.value for node in body if isinstance(node, ast.Assign | ast.AnnAssign))
        return any(
            isinstance(value, ast.Call)
            and ast.unparse(value.func).rpartition(".")[2] == "APIRouter"
            for value in values
        )

    if (directory / "_manifest.py").is_file():
        return True
    for path in _iter_py_files(directory):
        if _is_pytest_file(path):
            continue
        try:
            source = path.read_bytes()
            if b"listener" not in source and b"APIRouter" not in source:
                continue
            tree = _parse_source(path)
        except (OSError, SyntaxError):
            continue
        if _defines_listener(tree) or has_router(tree.body):
            return True
    return False


def _is_pytest_file(path: Path) -> bool:
    return path.name == "conftest.py" or path.match("test_*.py") or path.match("*_test.py")


@hookimpl
def modulith_discover_modules(app_package: str) -> list[ModuleInfo]:
    """Discover modules as direct subpackages of `app_package`.

    Subpackages starting with underscore are private and skipped, as is
    a ``tests`` or ``test`` package: test code, not a module. One that holds a
    manifest, a listener or a router is skipped too, with a warning.
    Each surviving subpackage is imported eagerly so any @listener
    decorators it contains register against the event bus.

    Failure semantics:

    * The APPLICATION PACKAGE's own import failure — missing package and a
      bug in the app's ``__init__`` treated alike — is a
      fatal misconfiguration: it raises ConfigurationError with the original
      exception chained as the cause, so bootstrap (and thus ``modulith
      verify``/``doctor``) fails loudly instead of going CI-green on an app
      that cannot even be imported.
    * Individual MODULES whose own import (or whose ``_manifest.py``) fails
      do not abort the walk; they are recorded and surfaced as a
      ConfigurationError when bootstrap fires modulith_after_module_load —
      one broken module must not hide its healthy siblings.
    """
    # Fresh walk, fresh failure ledger — stale entries from a previous
    # bootstrap in the same process must not fail an app that has been
    # fixed and re-discovered since.
    _import_failures.clear()

    try:
        root = importlib.import_module(app_package)
    except Exception as exc:
        # Deliberately broad: a NameError inside the app's __init__ must fail
        # exactly like a missing package (ImportError) — but LOUDLY.
        # Returning [] here would make `modulith verify`
        # print "✓ no boundary violations" and exit 0 on an unimportable
        # application package.
        _log_import_error(f"could not import application package {app_package!r}", exc, app_package)
        raise ConfigurationError(
            f"the application package {app_package!r} failed to import "
            f"({_describe_import_error(exc, app_package)}). Nothing can be discovered or "
            "verified until it imports — fix the error or correct "
            "[tool.modulith].package / MODULITH_PACKAGE."
        ) from exc

    # A folder without __init__.py imports too, as a namespace package, so from
    # the folder above a project named like its package, the project itself
    # would be taken for the package, and the package for its one module.
    if getattr(root, "__file__", None) is None:
        for folder in map(Path, getattr(root, "__path__", ())):
            name = app_package.rpartition(".")[2]
            if (folder / "pyproject.toml").is_file() and _project_package_dir(folder, name):
                raise ConfigurationError(
                    f"{app_package!r} here is the project folder {folder}, not the package "
                    f"inside it. Run this from {folder}."
                )

    # Single-file modules (no __path__) have no subpackages to discover.
    if not hasattr(root, "__path__"):
        logger.debug("%r is a module, not a package — nothing to discover", app_package)
        return []

    modules: list[ModuleInfo] = []
    # iter_modules walks one level deep — exactly what we want for
    # the "direct subpackages are modules" convention.
    for _finder, name, is_pkg in pkgutil.iter_modules(root.__path__):
        # Skip private subpackages. The underscore convention is the
        # Python-native way to mark something as internal. Test code is
        # not a module either, and importing it could run test fixtures.
        if name.startswith("_"):
            continue
        if name in _TEST_PACKAGES:
            if is_pkg and any(_looks_like_a_module(Path(entry, name)) for entry in root.__path__):
                logger.warning(
                    "%s.%s is skipped as test code, but it holds a manifest, a listener or a "
                    "router: if it is a module of the application, give it another name; as "
                    "it is, its listeners never run and `modulith verify` does not check it",
                    app_package,
                    name,
                )
            continue
        # Skip single-file submodules — modules are packages.
        if not is_pkg:
            continue

        package_name = f"{app_package}.{name}"
        # Recorded unconditionally: a module whose import fails below must
        # still appear here so bootstrap fires modulith_after_module_load
        # for it — that is where the recorded failure becomes a loud error.
        modules.append(ModuleInfo(name=name, package=package_name))

        # Import eagerly so @listener decorators run and register their
        # handlers. Failure here is a real bug in the user's code — record
        # it for bootstrap, but don't crash discovery for other modules.
        imported_ok = True
        try:
            importlib.import_module(package_name)
        except Exception as exc:
            imported_ok = False
            _log_import_error(f"module {package_name!r} failed to import", exc, app_package)
            _import_failures[package_name] = (
                f"module {package_name!r} failed to import: "
                f"{_describe_import_error(exc, app_package)}"
            )

        # Auto-import _manifest.py if present. Only probe when the parent
        # imported cleanly: find_spec re-imports the parent to read its
        # __path__, so on a broken parent it would raise ModuleNotFoundError
        # and crash discovery for every *other* module — violating this hook's
        # "never raises" contract. Guard find_spec itself too, defensively.
        if imported_ok:
            manifest_name = f"{package_name}._manifest"
            try:
                spec = importlib.util.find_spec(manifest_name)
            except (ImportError, AttributeError, ValueError) as exc:
                logger.debug("could not probe for %r manifest: %s", package_name, exc)
                spec = None
            if spec is not None:
                try:
                    importlib.import_module(manifest_name)
                except Exception as exc:
                    _log_import_error(
                        f"manifest {manifest_name!r} failed to import", exc, app_package
                    )
                    # A broken _manifest.py never reaches declare_module(),
                    # so the module would be silently exempt from manifest
                    # verification — record it for bootstrap instead.
                    _import_failures[package_name] = (
                        f"manifest {manifest_name!r} failed to import: "
                        f"{_describe_import_error(exc, app_package)}"
                    )

    return modules


@hookimpl
def modulith_after_module_load(module: ModuleInfo) -> None:
    """Fail bootstrap loudly when a discovered module never actually loaded.

    The runtime fires this hook once per discovered module during bootstrap.
    If discovery recorded an import failure for the module (its own package
    or its ``_manifest.py`` raised), the module's listeners and manifest
    never registered — events it should handle would be dropped with no
    trace beyond a log line. Raising here turns that into the same loud
    startup failure that manifest verification produces, so the very bug
    the manifest check documents ("module silently failed to import")
    cannot also stop the check from running. All recorded
    failures are aggregated into one message so a
    multi-module breakage surfaces in a single startup error.
    """
    if module.package not in _import_failures:
        return
    details = "\n  - ".join(_import_failures[pkg] for pkg in sorted(_import_failures))
    raise ConfigurationError(
        "module discovery recorded import failure(s):\n  - "
        + details
        + "\nA module that fails to import cannot register its listeners or "
        "manifest, so its events would be silently dropped. Fix the import "
        "error(s) above."
    )
