"""Default module discovery: walk subpackages of the application root.

Every direct subpackage that doesn't start with an underscore becomes a
module. Single-file modules (.py files at the top level) are not modules
in the modulith sense — modules are packages with their own internal
structure. A ``tests`` or ``test`` package that holds a pytest suite is test
code, not a module, and is never imported.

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
from pathlib import Path
from types import ModuleType, TracebackType

from modulith import ConfigurationError, ModuleInfo, hookimpl
from modulith.config import _find_pyproject
from modulith.discovery import _project_package_dir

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


def _reason(exc: BaseException, app_package: str) -> str:
    """``Type: message (file:line)``, the line being the application's innermost one."""
    if isinstance(exc, SyntaxError) and exc.filename:
        return f"{type(exc).__name__}: {exc.msg} ({exc.filename}:{exc.lineno})"
    where = ""
    trace = exc.__traceback__
    while trace is not None:
        if f"{trace.tb_frame.f_globals.get('__name__', '')}.".startswith(f"{app_package}."):
            where = f" ({trace.tb_frame.f_code.co_filename}:{trace.tb_lineno})"
        trace = trace.tb_next
    if isinstance(exc, SystemExit):
        return f"{exc!r}: it calls sys.exit() when it is imported{where}"
    return f"{type(exc).__name__}: {exc}".removesuffix(": ") + where


def _from_the_application(
    exc: BaseException,
) -> tuple[type[BaseException], BaseException, TracebackType | None]:
    """``exc`` for ``exc_info``, without the lines of modulith and importlib that come first."""
    trace = exc.__traceback__
    while trace is not None and trace.tb_frame.f_code.co_filename.startswith(
        (__file__, importlib.__file__, "<frozen importlib")
    ):
        trace = trace.tb_next
    return type(exc), exc, trace


def import_application_package(app_package: str) -> ModuleType:
    """Import the application package, or raise a ConfigurationError saying why it failed.

    ``SystemExit`` counts as a failure here and for every module: passed on, it
    would end the command or server that imports the application, with exit code 0
    after a bare ``sys.exit()``.
    """
    try:
        root = importlib.import_module(app_package)
    except (Exception, SystemExit) as exc:
        named = all(part.isidentifier() for part in app_package.split("."))
        if not named or (
            isinstance(exc, ModuleNotFoundError) and f"{app_package}.".startswith(f"{exc.name}.")
        ):
            # The package is not there, so the traceback would show no line of it.
            reason = (
                _reason(exc, app_package) if named else "that is not the name of a Python package"
            )
            raise ConfigurationError(
                f"the application package {app_package!r} failed to import ({reason}). Set "
                "[tool.modulith].package or MODULITH_PACKAGE to the name your code is imported "
                f"by.{_packages_here()}"
            ) from exc
        # Deliberately broad: a NameError inside the app's __init__ must fail
        # exactly like a missing package (ImportError) — but LOUDLY.
        # Returning [] here would make `modulith verify`
        # print "✓ no boundary violations" and exit 0 on an unimportable
        # application package.
        logger.error(
            "could not import application package %r: %s",
            app_package,
            _reason(exc, app_package),
            exc_info=_from_the_application(exc),
        )
        raise ConfigurationError(
            f"the application package {app_package!r} failed to import "
            f"({_reason(exc, app_package)}). Nothing can be discovered or "
            "verified until it imports — fix the error above (full traceback "
            "logged) or correct [tool.modulith].package / MODULITH_PACKAGE."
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
    return root


def _is_test_code(directory: Path) -> bool:
    """Whether the subpackage at ``directory`` is the application's test suite.

    One called ``tests`` that also holds what a module has, a manifest or outside
    pytest's own files a ``@listener`` or an ``APIRouter``, stays a module: skipped,
    its listeners would never run.
    """
    if directory.name not in ("tests", "test"):
        return False
    from modulith.builtin._source import _TEST_FILE, _parse_source, holds_tests, source_files

    if not holds_tests(directory):
        return False
    for path in source_files(directory, tests=True).files:
        if path.name == "_manifest.py":
            return False
        if _TEST_FILE.fullmatch(path.name):
            continue
        try:
            body = _parse_source(path).body
        except (OSError, SyntaxError):
            continue
        for node in body:
            used = (
                node.decorator_list
                if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef)
                else [node.value]
                if isinstance(node, ast.Assign | ast.AnnAssign) and isinstance(node.value, ast.Call)
                else []
            )
            for call in used:
                name = ast.unparse(call.func if isinstance(call, ast.Call) else call)
                if name.rpartition(".")[2] in ("listener", "APIRouter"):
                    return False
    return True


def _packages_here() -> str:
    """The packages beside the project's pyproject.toml, for someone who named another."""
    pyproject = _find_pyproject()
    if pyproject is None:
        return ""
    found = sorted(
        path.parent.name
        for pattern in ("*/__init__.py", "src/*/__init__.py")
        for path in pyproject.parent.glob(pattern)
        if path.parent.name not in {"tests", "test"}
    )
    return f" Packages in {pyproject.parent}: {', '.join(found)}." if found else ""


@hookimpl
def modulith_discover_modules(app_package: str) -> list[ModuleInfo]:
    """Discover modules as direct subpackages of `app_package`.

    Subpackages starting with underscore are private and skipped, as is
    a ``tests`` or ``test`` package that holds a pytest suite.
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

    root = import_application_package(app_package)

    # Single-file modules (no __path__) have no subpackages to discover.
    if not hasattr(root, "__path__"):
        logger.debug("%r is a module, not a package — nothing to discover", app_package)
        return []

    modules: list[ModuleInfo] = []
    # iter_modules walks one level deep — exactly what we want for
    # the "direct subpackages are modules" convention.
    for _finder, name, is_pkg in pkgutil.iter_modules(root.__path__):
        # Skip private subpackages. The underscore convention is the
        # Python-native way to mark something as internal.
        if name.startswith("_"):
            continue
        # Skip single-file submodules — modules are packages.
        if not is_pkg:
            continue
        # Test code is no module either, and importing it could run fixtures.
        if any(_is_test_code(Path(entry, name)) for entry in root.__path__):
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
        except (Exception, SystemExit) as exc:
            imported_ok = False
            logger.error(
                "module %r failed to import: %s",
                package_name,
                _reason(exc, app_package),
                exc_info=_from_the_application(exc),
            )
            _import_failures[package_name] = (
                f"module {package_name!r} failed to import: {_reason(exc, app_package)}"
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
                except (Exception, SystemExit) as exc:
                    logger.error(
                        "module %r failed to import its manifest",
                        package_name,
                        exc_info=_from_the_application(exc),
                    )
                    # A broken _manifest.py never reaches declare_module(),
                    # so the module would be silently exempt from manifest
                    # verification — record it for bootstrap instead.
                    _import_failures[package_name] = (
                        f"manifest {manifest_name!r} failed to import: {_reason(exc, app_package)}"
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
        "error(s) above — full tracebacks were logged during discovery."
    )
