"""The modulith CLI.

Built on typer. Provides commands for development, running, verification,
documentation generation, and operational maintenance.

Critical design principle: the CLI is a *progressive enhancement*, not
a requirement. Users with muscle memory for `uvicorn` keep using it.
`modulith dev` is *almost* `uvicorn --reload` with quality-of-life
additions; running an app without the CLI works the same way.

Every command that needs the live module model bootstraps the runtime
(``_runtime.ensure_bootstrapped()``) and reads its public accessors —
the CLI itself knows nothing about discovery, verification rules, or
storage backends. It just orchestrates the already-tested subsystems
through the plugin hooks and the outbox maintenance API.

Distribution: shipped via [project.scripts] in pyproject.toml so
`pip install modupy[cli]` makes `modulith` available on PATH.

Exit-code scheme (uniform across commands; see ``main``): 0 = success,
1 = violations or user error within a recognized command line, 2 =
unexpected internal errors AND CLI usage errors (missing required
argument, unknown option) — the latter is click's convention, which
modulith follows rather than fighting the framework.
"""

from __future__ import annotations

import argparse
import ast
import asyncio
import contextlib
import difflib
import functools
import importlib
import importlib.util
import json
import logging
import os
import re
import shlex
import shutil
import signal
import socket
import stat
import subprocess
import sys
import tempfile
import threading
import time
import tomllib
import traceback
from collections import defaultdict
from collections.abc import Callable, Coroutine, Iterator
from contextlib import suppress
from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from importlib.machinery import ModuleSpec, PathFinder
from pathlib import Path
from typing import TYPE_CHECKING, Any, NamedTuple, NoReturn, TextIO, TypeVar
from uuid import UUID

# typer is an optional dependency — only loaded when the CLI is invoked.
try:
    import typer
    from typer.core import TyperGroup
except ImportError:
    print(
        "modulith CLI requires the 'cli' extra. Install with:\n  pip install 'modupy[cli]'",
        file=sys.stderr,
    )
    sys.exit(1)

from ._bootstrap_failure import _traceback_frames, bootstrap_failure
from ._error_text import error_text, store_failure
from ._error_text import masked_url as _masked_url
from ._outbox_cli import (
    failing_line,
    log_lines,
    log_record,
    named,
    one_line,
    one_line_error,
    outbox_failure,
    outcome_text,
    publication_line,
    publication_record,
    retry_dead_letters,
    retry_one,
    store_location,
)
from ._terminal import make_printable
from ._uvicorn import KEEP_ALIVE_S, timeout_options
from .builtin import outbox
from .config import (
    Configuration,
    ConfigurationError,
    _broker_url_in_secret,
    _find_pyproject,
    _mute_broker_default_announcements,
    _read_pyproject_bytes,
    _refuse_misread_url,
    broker_name_advice,
    load_configuration,
)
from .discovery import _detect_from_pyproject_name, _project_package_dir
from .manifest import get_manifest
from .runtime import Runtime, _create_outbox_engine, _inspection_bootstrap, _runtime
from .types import EventPublication, Violation, ViolationSeverity

if TYPE_CHECKING:
    from .supervisor import WorkerSpec

_START, _DEVELOP, _CHECK = "Start a project", "Develop", "Check"
_DEPLOY, _OPERATE = "Deploy", "Operate"
_PANELS = (_START, _DEVELOP, _CHECK, _DEPLOY, _OPERATE)


class _RootGroup(TyperGroup):
    """``modulith --help`` in the order a project needs the commands, rich or not."""

    def list_commands(self, ctx: Any) -> list[str]:
        panels = {name: _PANELS.index(self._panel(name)) for name in self.commands}
        return sorted(super().list_commands(ctx), key=panels.__getitem__)

    def _panel(self, name: str) -> str:
        return str(getattr(self.commands[name], "rich_help_panel", _DEVELOP))

    def format_commands(self, ctx: Any, formatter: Any) -> None:
        """The help without rich, which knows no panels."""
        names = self.list_commands(ctx)
        width = max(map(len, names))
        for panel in _PANELS:
            with formatter.section(panel):
                formatter.write_dl(
                    [
                        (name.ljust(width), self.commands[name].get_short_help_str(100))
                        for name in names
                        if self._panel(name) == panel
                    ]
                )


app = typer.Typer(
    name="modulith",
    cls=_RootGroup,
    help="Modular monolith pattern for Python.",
    no_args_is_help=True,
)


logger = logging.getLogger(__name__)


def _version_callback(value: bool) -> None:
    """Eager ``--version`` handler: print the version and exit before any command."""
    if value:
        from . import __version__

        typer.echo(f"modulith {__version__}")
        raise typer.Exit()


@app.callback()
def _main(
    version: bool = typer.Option(
        False,
        "--version",
        callback=_version_callback,
        is_eager=True,
        help="Show the modulith version and exit.",
    ),
) -> None:
    """Modular monolith pattern for Python."""


# ---------------------------------------------------------------------------
# Shared helpers
# ---------------------------------------------------------------------------


def _fail(message: str) -> NoReturn:
    """End the command with ``error: message`` on stderr and exit code 1."""
    typer.echo(f"error: {message}", err=True)
    raise typer.Exit(code=1)


def _add_project_root_to_syspath() -> None:
    """Make the project the CLI was launched in importable.

    A console script's ``sys.path[0]`` is the directory holding the script
    (``.venv/bin`` after ``pip install``), never the working directory. So an
    application package that sits next to ``pyproject.toml`` — the layout every
    quickstart produces — is invisible to ``import``, and every command that
    bootstraps the runtime dies with ``ModuleNotFoundError`` on the very
    package the configuration names. Configuration discovery already anchors on
    the nearest ``pyproject.toml`` walking up from the cwd; put that same
    directory on the path so the package it declares can actually be imported,
    rather than making users prefix each command with ``PYTHONPATH=.``.

    Idempotent, and deliberately at the front: a root already on ``sys.path``
    is left where it is, so ``python -m modulith.cli`` and an application
    installed into site-packages both keep the resolution order they had.

    An untrusted pyproject.toml above the working directory adds nothing:
    each command that reads the configuration reports the refusal, and
    ``--help`` or ``--version`` still work.
    """
    try:
        pyproject = _find_pyproject()
    except ConfigurationError:
        return
    if pyproject is None:
        return
    root = str(pyproject.parent)
    if root not in sys.path:
        sys.path.insert(0, root)


def _bootstrap_or_exit(*, inspection: bool = False, list_modules: bool = False) -> Runtime:
    """Bootstrap the runtime, converting config errors into a clean exit.

    ``list_modules=True`` is for the commands that report on the modules; the
    inspecting ones below imply it. ``auto_discover = false`` keeps the
    application from importing them at startup, and says nothing about a command
    that is asked to look at them.

    ``inspection=True`` is for the commands that report boundary findings
    themselves (``verify``, ``docs``, ``doctor``, ``extract``): under
    ``strict_boundaries`` the bootstrap then completes instead of aborting on
    violations, which the command reads and judges under its own exit codes.

    Bootstrap imports the application's modules and wires the plugin
    manager — everything ``info``/``verify``/``docs`` need. A
    ConfigurationError here means the user's project isn't set up (no
    detectable package, failing manifest); surface its actionable message
    and exit 1 rather than dumping a traceback.

    CLI bootstrap must never fall back to the caller-stack package heuristic:
    every frame above a CLI command belongs to typer/click, so the stack walk
    would "detect" the CLI framework itself as the application package and
    the command would silently run against the wrong package — ``verify``
    would exit 0 without ever scanning the real app. Resolve the package up
    front instead: explicit configuration wins, then pyproject
    ``[project].name``, otherwise exit 1 with actionable guidance.

    A package in the project's ``src/`` is found although the project is not
    installed (``_settle_package_or_exit``).

    What the application prints while it is imported goes to stderr: stdout is
    the command's own, and a script may be reading it.
    """
    if not _runtime._bootstrapped:
        _settle_package_or_exit()
        if inspection or list_modules:
            _runtime.configure(auto_discover=True)
    token = _inspection_bootstrap.set(inspection)
    try:
        with contextlib.redirect_stdout(sys.stderr):
            rt = _ensure_bootstrapped_or_exit()
    finally:
        _inspection_bootstrap.reset(token)
    if inspection:
        _warn_about_stale_copy(rt)
    return rt


def _project_root() -> Path:
    """The folder of the nearest pyproject.toml, else the working directory."""
    pyproject = _find_pyproject()
    return pyproject.parent if pyproject is not None else Path.cwd()


def _warn_about_stale_copy(rt: Runtime) -> None:
    """Say so when the installed application differs from the project's source."""
    from .builtin import verifier
    from .builtin._source import source_files
    from .extract import installed_copy_location

    assert rt.config is not None and rt.config.package is not None
    package = rt.config.package
    installed = verifier._package_dir(package)
    working = _project_package_dir(_project_root(), package)
    if installed is None or installed_copy_location(installed) is None:
        return
    if working is None:
        pyproject = _find_pyproject()
        if pyproject is not None:
            typer.echo(
                f"warning: this checks the installed package in {installed}; {pyproject.parent} "
                f"holds no {package!r} package. If this is the wrong package, set "
                "[tool.modulith] package in pyproject.toml.",
                err=True,
            )
        return

    def sources(root: Path) -> dict[Path, bytes]:
        contents = {}
        for path in source_files(root, application_root=True).files:
            with suppress(OSError):
                contents[path.relative_to(root)] = path.read_bytes()
        return contents

    if working.resolve() != installed.resolve() and sources(working) != sources(installed):
        typer.echo(
            f"warning: this checks the installed copy in {installed}, which differs from "
            f"{working}. Run `pip install -e .` to check your working tree.",
            err=True,
        )


def _settle_package_or_exit() -> str:
    """The application package, from the settings or else from ``[project].name``.

    A package in ``src/`` becomes importable. ``src/`` goes last on ``sys.path``,
    so an installed copy still wins.
    """
    try:
        configured = _runtime.explicit_settings().get("package")
        package: str | None = _detect_from_pyproject_name() if configured is None else configured
    except ConfigurationError as exc:
        _fail(str(exc))
    if package is None:
        where = (
            "There is no pyproject.toml here or above: run this in your project's "
            "directory, start a project with `modulith init myapp`, or set the "
            "MODULITH_PACKAGE environment variable."
            if _find_pyproject() is None
            else "Set [tool.modulith].package or [project].name in pyproject.toml, "
            "or the MODULITH_PACKAGE environment variable."
        )
        _fail(f"could not determine the application package. {where}")
    if configured is None:
        _runtime.configure(package=package)
    src = _project_root() / "src"
    found = _project_package_dir(_project_root(), package)
    if found is not None and src in found.parents and str(src) not in sys.path:
        sys.path.append(str(src))
    return package


def _resolve_configuration_or_exit() -> Configuration:
    """The configuration a bootstrap would use, with what the package configures."""
    package = _settle_package_or_exit()
    try:
        _runtime.import_application_package(package)
        return load_configuration(**_runtime._config_overrides)
    except ConfigurationError as exc:
        _fail(str(exc))


def _use_process_topology() -> None:
    """Resolve configuration as the workers do, whatever topology the app sets."""
    _mute_broker_default_announcements()
    _runtime.configure(topology="processes")


def _ensure_bootstrapped_or_exit() -> Runtime:
    """Bootstrap an already-configured runtime, exiting 1 on configuration errors
    and on a broker or outbox URL that nothing can connect with.

    The half of ``_bootstrap_or_exit`` that does not re-resolve configuration.
    A caller that has already settled the application package — ``modulith
    run``/``dev`` under the process topology, via
    ``_configure_process_runtime`` — uses this instead, so one boot does not
    read pyproject.toml and sweep the environment twice to reach an answer it
    already has.
    """
    try:
        _runtime.ensure_bootstrapped()
    except Exception as exc:
        message = bootstrap_failure(exc)
        if message is None:
            raise
        _fail(message)
    except SystemExit as exc:
        # A plugin's: discovery reports a module's as a ConfigurationError.
        _fail(f"code that runs at startup called sys.exit({exc.code!r})")
    return _runtime


def _package_from_app_module(app_module: str) -> str:
    """Infer the root package from ``package.module:app`` CLI syntax."""
    module_path = app_module.partition(":")[0]
    return module_path.split(".", 1)[0]


@contextlib.contextmanager
def _modulith_errors_only() -> Iterator[None]:
    """Keep modulith's lines below ERROR out of the log while this process
    resolves the configuration: the one that runs the application resolves it
    again, and logs them."""
    modulith_logger = logging.getLogger("modulith")
    previous_level = modulith_logger.level
    modulith_logger.setLevel(logging.ERROR)
    try:
        yield
    finally:
        modulith_logger.setLevel(previous_level)


@_modulith_errors_only()
def _configured_topology(app_module: str) -> str:
    """The configured topology, exiting 1 when the configuration cannot start the app.

    Under the process topology ``_inspect_application`` checks the complete
    configuration, in the child that imports the application.
    """
    try:
        settings = _runtime.explicit_settings()
        topology = settings.get("topology", "single")
        if topology == "single":
            try:
                load_configuration()
            except ConfigurationError:
                # The application package may configure what is missing.
                package = settings.get("package") or _package_from_app_module(app_module)
                _runtime.import_application_package(package)
                load_configuration(**_runtime._config_overrides)
    except ConfigurationError as exc:
        _fail(str(exc))
    return str(topology)


def _find_module(dotted: str) -> ModuleSpec | None:
    """The spec of ``dotted`` as a worker started here would resolve it.

    ``importlib.util.find_spec`` would import every parent package, and this
    process imports no application module (see ``modulith._inspect``).
    """
    top, *rest = dotted.split(".")
    try:
        # "" is the working directory, which `python -m` puts first and a
        # console script leaves out. The second lookup covers an editable
        # install, whose finder is not the path finder.
        spec = PathFinder.find_spec(top, ["", *sys.path]) or importlib.util.find_spec(top)
    except ValueError:  # already imported, without a spec
        return None
    for part in rest:
        if spec is None or spec.submodule_search_locations is None:
            return None
        # The bare name: a dotted one needs its parent in sys.modules.
        spec = PathFinder.find_spec(part, spec.submodule_search_locations)
    return spec


def _exit_if_above_the_project(app_module: str) -> None:
    """Exit 1 when the command was started in the directory above the project.

    A project directory that shares its package's name (``modulith init shop``
    writes ``shop/shop``) imports from there as a namespace package whose only
    module is the real package, so the process topology would serve a
    deployment that answers 404 to everything.
    """
    module_path = app_module.partition(":")[0]
    top = _package_from_app_module(app_module)
    if not top or _find_module(module_path) is not None:
        return
    spec = _find_module(top)
    if spec is None or spec.origin is not None:
        return  # not found at all, or a package with an __init__.py
    for location in spec.submodule_search_locations or ():
        if Path(location, "pyproject.toml").is_file():
            _fail(
                f"there is no module {module_path!r} here: {location} is a project directory, "
                f"not the package {top!r} inside it. Run this command in that directory"
            )


def _configure_process_runtime(app_module: str) -> str:
    """Apply process-topology CLI intent before bootstrapping; return the package.

    The package comes from explicit configuration when present; otherwise it
    is derived from ``app_module``. When both exist and disagree, warn loudly:
    the process topology runs the *configured* package's modules and never
    reads ``app_module`` again, so silence here would launch a different app's
    workers on a typo'd argument.
    """
    _runtime.configure(topology="processes")
    try:
        configured = _runtime.explicit_settings().get("package")
    except ConfigurationError as exc:
        _fail(str(exc))

    module_path = app_module.partition(":")[0]
    implied = _package_from_app_module(app_module)
    if configured is None:
        if not implied:
            _fail(f"invalid app module {app_module!r}: expected 'package.module:app'")
        _runtime.configure(package=implied)
    elif implied and not f"{module_path}.".startswith(f"{configured}."):
        typer.echo(
            f"warning: app module {app_module!r} implies package {implied!r}, but the "
            f"configured package is {configured!r} — the process topology runs "
            "the configured package's modules and ignores the app-module argument",
            err=True,
        )
    return configured or implied


class _Inspection(NamedTuple):
    """What ``modulith._inspect`` reports about an application."""

    modules: list[str]
    # Event type name -> the modules that consume it; None when that is unknown.
    consumers: dict[str, list[str]] | None
    # The ``configure()`` values the application package ended up with.
    configured: dict[str, Any]


# Written after the last output of an inspection, for the thread that relays it.
_INSPECTION_ENDED = "\0modulith inspection ended\0"


def _run_inspection(*arguments: str) -> int:
    """Run ``modulith._inspect``, relaying its output, and return its exit code.

    All of it goes to stderr, what the application prints when it is imported
    included, because stdout is the command's own. A process the import started,
    a ``multiprocessing.Manager`` for instance, holds the output open after the
    child is gone, so the child leads a session that ends with it, and the relay
    is over at the mark this function writes, not at the end of the output.
    """
    from .supervisor import _EXIT_POLL_INTERVAL, _end_descendants, _pdeathsig_preexec

    reader, writer = os.pipe()
    child = subprocess.Popen(
        [sys.executable, "-m", "modulith._inspect", *arguments],
        stdin=subprocess.DEVNULL,
        stdout=writer,
        stderr=subprocess.STDOUT,
        start_new_session=True,
        preexec_fn=_pdeathsig_preexec,  # None outside Linux
        env={
            **os.environ,
            "PYTHONPATH": os.pathsep.join(entry for entry in sys.path if entry),
            "PYTHONIOENCODING": "utf-8",
        },
    )

    relayed = threading.Event()

    def relay() -> None:
        try:
            with open(reader, encoding="utf-8", errors="replace") as output:
                for line in output:
                    said, ended, _ = line.partition(_INSPECTION_ENDED)
                    if said:
                        typer.echo(said, err=True, nl=False)
                    if ended:
                        relayed.set()
        finally:
            relayed.set()

    threading.Thread(target=relay, daemon=True).start()
    try:
        return child.wait()
    finally:
        if child.poll() is None:
            child.kill()
            child.wait()
        if sys.platform != "win32":
            for _ in _end_descendants(child.pid):
                time.sleep(_EXIT_POLL_INTERVAL)
        with contextlib.suppress(BrokenPipeError), open(writer, "w", encoding="utf-8") as end:
            end.write(f"{_INSPECTION_ENDED}\n")
        relayed.wait()


def _builds_app(node: ast.AST) -> bool:
    """Recognize ASGI construction even inside a middleware wrapper."""
    for child in ast.walk(node):
        if not isinstance(child, ast.Call) or not isinstance(child.func, ast.Name | ast.Attribute):
            continue
        name = child.func.id if isinstance(child.func, ast.Name) else child.func.attr
        if name in ("FastAPI", "Starlette") or "app" in name:
            return True
    return False


def _exports_app(path: Path, *, project_script: bool = False) -> bool:
    """Look for the documented binding without running an unrelated script."""
    try:
        tree = ast.parse(path.read_bytes(), filename=str(path))
    except (OSError, SyntaxError):
        # An unreadable package entry point should still report its import error.
        return not project_script
    for node in tree.body:
        if isinstance(node, ast.ImportFrom):
            if any((alias.asname or alias.name) == "app" for alias in node.names):
                return True
        elif isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
            if node.name == "app" and (not project_script or _builds_app(node)):
                return True
            if not project_script and node.name == "__getattr__":
                return True
        elif isinstance(node, ast.Assign | ast.AnnAssign) and node.value is not None:
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            if not any(isinstance(t, ast.Name) and t.id == "app" for t in targets):
                continue
            if not project_script or _builds_app(node.value):
                return True
            # A project-root main.py might be a standalone script. Require
            # an ASGI constructor, factory or alias, not just any assignment.
            value = node.value
            if isinstance(value, ast.Name | ast.Attribute):
                name = value.id if isinstance(value, ast.Name) else value.attr
                if name in ("app", "application", "create_app"):
                    return True
    return False


def _app_candidates(package: str, *, warn: bool = False) -> Iterator[str]:
    """Possible entry points in the documented order, before importing the app."""
    unchecked = None
    for name in (f"{package}.main", f"{package}.app"):
        spec = _find_module(name)
        if spec and spec.origin and _exports_app(Path(spec.origin)):
            yield name
        elif spec and unchecked is None:
            unchecked = name
    root = _project_root()
    for name in ("main", "app"):
        if _exports_app(root / f"{name}.py", project_script=True):
            yield name
    # The warning probe also diagnoses a broken package entry point. Only
    # probe it when no actual binding was found, never for a root script.
    if warn and unchecked:
        yield unchecked


def _find_app(package: str) -> str | None:
    return next(_app_candidates(package, warn=True), None)


def _warn_about_app(package: str, module: str = "", *, target: str | None = None) -> None:
    """Report what the workers of ``package``, or of one ``module``, lack of the app,
    as ``modulith run --topology processes`` does for the app it is given."""
    if target is None and (main := _find_app(package)):
        target = f"{main}:app"
    if target:
        _run_inspection("--app", package, module, target)
        return
    typer.echo(
        f"note: there is no {package}.main:app to check. What the application sets up for its "
        "modules elsewhere (a login check, middleware, exception handlers) runs in no worker",
        err=True,
    )


@contextlib.contextmanager
def _unwinding_on_sigterm() -> Iterator[None]:
    """Leave the ``with`` block, cleanup included, before SIGTERM ends this
    process, which by default it does on the spot."""
    received = False

    def unwind(signum: int, _frame: object) -> NoReturn:
        nonlocal received
        received = True
        raise SystemExit(128 + signum)

    previous = signal.signal(signal.SIGTERM, unwind)
    try:
        yield
    finally:
        signal.signal(signal.SIGTERM, previous)
        if received:
            signal.raise_signal(signal.SIGTERM)


def _inspect_application(
    package: str,
    *,
    app_module: str,
    log_level: str,
    verify_warn: bool,
    isolate: str | None,
    again: bool = False,
) -> _Inspection:
    """Bootstrap the application in a subprocess and return what it found.

    The supervisor never imports an application module (see
    ``modulith._inspect``), so the import-time checks that used to fail its own
    bootstrap run in this child, before any worker starts. The child's stderr
    is relayed line by line as it arrives, so a slow import shows its progress
    and a failure keeps its message. It gets this process's ``sys.path``,
    which is how it finds the package the CLI made importable. It ends with
    this process, on SIGTERM too. A failed bootstrap exits with the child's code.
    ``again`` is for a restart: what was said about the configuration at the
    start is left out.
    """
    with _unwinding_on_sigterm(), tempfile.TemporaryDirectory() as scratch:
        out = Path(scratch) / "modules.json"
        code = _run_inspection(
            package,
            log_level,
            "1" if verify_warn else "0",
            "1" if again else "0",
            isolate or "",
            app_module,
            str(out),
        )
        if code != 0:
            if code < 0:
                typer.echo(
                    f"error: inspecting package {package!r} died with signal {-code}",
                    err=True,
                )
            raise typer.Exit(code=code if code > 0 else 1)
        if not out.is_file():
            _fail(
                f"inspecting package {package!r} ended without a report: something it "
                "imports ends the process, for example with os._exit(0)"
            )
        report = json.loads(out.read_text(encoding="utf-8"))
    return _Inspection(**report)


def _prefer_sibling_uvicorn() -> None:
    """Put the running interpreter's script directory first on ``PATH``.

    ``os.execvp`` resolves ``uvicorn`` through ``PATH``, which is not the
    environment modulith itself was imported from whenever this CLI is invoked
    by absolute path into a virtualenv that was never activated — a systemd
    ``ExecStart=/srv/app/venv/bin/modulith``, a container
    ``CMD ["/app/venv/bin/modulith", "run", ...]``, a Makefile recipe, a CI
    step. ``PATH`` then hands back whichever uvicorn comes first, potentially
    one bound to a different interpreter that cannot import the app at all.

    Hoisting ``sys.executable``'s directory makes the co-installed uvicorn win
    — the same one ``pip install modupy[fastapi]`` put there. When no uvicorn
    lives beside the interpreter, ``PATH`` is left untouched and resolution
    falls through to it, so an intentionally-shadowed uvicorn still runs.
    """
    bindir = os.path.dirname(sys.executable)
    # shutil.which, not an exists() check: it applies PATHEXT, so the Windows
    # Scripts\uvicorn.exe is found by the same bare name as the POSIX script.
    if bindir and shutil.which("uvicorn", path=bindir):
        os.environ["PATH"] = bindir + os.pathsep + os.environ.get("PATH", os.defpath)


def _export_project_root() -> list[str]:
    """Make the project importable for uvicorn too, and watched by its reloader.

    uvicorn is a new interpreter: it imports from the working directory, not
    from this process's ``sys.path``, so an app started from a directory inside
    the project would not be found. ``PYTHONPATH`` keeps the working directory
    first, which ``--app-dir`` would replace. Returns the extra ``--reload``
    arguments, empty when the working directory is the project's root.
    """
    pyproject = _find_pyproject()
    if pyproject is None or pyproject.parent == Path.cwd():
        return []
    root = str(pyproject.parent)
    inherited = os.environ.get("PYTHONPATH", "")
    if root not in inherited.split(os.pathsep):
        os.environ["PYTHONPATH"] = f"{root}{os.pathsep}{inherited}" if inherited else root
    return ["--reload-dir", root]


def _exec_uvicorn(argv: list[str]) -> None:
    """Replace this process with uvicorn, mapping launch failure to exit 1.

    ``os.execvp`` only returns by raising. A missing uvicorn binary
    (FileNotFoundError) — or any other OSError launching it — is an
    environment/user error per the documented exit-code scheme, so it must
    surface as an actionable message with exit 1, never the raw traceback +
    exit 2 reserved for internal bugs.
    """
    _prefer_sibling_uvicorn()
    if importlib.util.find_spec("uvicorn") is None and (found := shutil.which("uvicorn")):
        typer.echo(
            f"note: uvicorn is not installed in this environment, so {found} runs the "
            "application. If it cannot import it, run: pip install 'modupy[fastapi]'",
            err=True,
        )
    try:
        os.execvp("uvicorn", argv)
    except OSError as exc:
        _fail(
            f"could not launch 'uvicorn' ({exc}). Install it in this "
            "environment — e.g. `pip install uvicorn` or `pip install "
            "'modupy[fastapi]'` — or run your ASGI server directly."
        )


_TOPOLOGIES = ("single", "processes")

_T = TypeVar("_T")


def _echo_json(document: object) -> None:
    """Print *document* as the one JSON document a ``--json`` command writes to stdout."""
    # ASCII, so it survives a stdout that is not UTF-8.
    typer.echo(json.dumps(document, indent=2, default=str))


def _validate_ports(port: int, worker_port_base: int | None) -> None:
    """Exit 1 unless ``--port`` is a TCP port or 0 (any free port, which
    uvicorn logs) and ``--worker-port-base``, when given, a TCP port."""
    for flag, value, lowest in (("--port", port, 0), ("--worker-port-base", worker_port_base, 1)):
        if value is not None and not lowest <= value <= 65535:
            _fail(f"{flag} must be from {lowest} to 65535, got {value}")


def _exit_if_port_in_use(host: str, port: int) -> None:
    from .supervisor import _port_in_use_error, _proxy_port_in_use

    if _proxy_port_in_use(host, port):
        _fail(str(_port_in_use_error(port)))


def _validate_topology(topology: str) -> None:
    """Reject anything outside the two supported topologies.

    Anything unrecognized exits 1: routing it to the process-per-module
    supervisor would silently launch the wrong architecture on a typo.
    """
    if topology not in _TOPOLOGIES:
        _fail(f"invalid --topology {topology!r}: expected 'single' or 'processes'")


_LOG_LEVELS = ("debug", "info", "warning", "error", "critical")


def _configure_cli_logging(log_level: str) -> str:
    """Install this process's root log configuration; return the normalized level.

    ``dev`` and ``run`` are process entry points, so owning the root logger
    here is legitimate — a library import path must never do it. Without this
    the root logger has no handler at all, ``logging.lastResort`` discards
    everything below WARNING, and every INFO diagnostic modulith emits
    disappears: which modules expose no ``router``, which workers were
    spawned on which ports, and every line a worker subprocess wrote.

    An unrecognized name exits 1 instead of falling back to a default —
    quietly staying at INFO on a typo is exactly the invisible-logs failure
    this flag exists to end.
    """
    level = log_level.strip().lower()
    if level not in _LOG_LEVELS:
        _fail(f"invalid --log-level {log_level!r}: expected one of {', '.join(_LOG_LEVELS)}")
    logging.basicConfig(format="%(levelname)s:  %(message)s")
    # basicConfig is a no-op once the root logger has a handler, so set the
    # level separately: otherwise the flag silently does nothing whenever
    # something configured logging before this command ran.
    logging.getLogger().setLevel(level.upper())
    return level


def _validate_app_module(app_module: str) -> None:
    """Reject an app module uvicorn cannot import, before its reloader waits on it forever."""
    module, _, attribute = app_module.strip().partition(":")
    is_path = "/" in module or "\\" in module or (module.endswith(".py") and Path(module).is_file())
    if is_path:
        module = re.sub(r"[/\\]+", ".", module.removesuffix(".py")).strip(".")
    elif module and attribute:
        return
    example = ""
    if module:
        named = module if is_path or "." in module else f"{module}.main"
        example = f", such as {named}:{attribute or 'app'}"
    _fail(f"invalid app module {app_module!r}: expected 'package.module:app'{example}")


_DURATION_RE = re.compile(r"^(\d+)([dhms])$")
_DURATION_UNIT = {"d": "days", "h": "hours", "m": "minutes", "s": "seconds"}


def _warn_process_only_option(option: str, instead: str = "") -> None:
    """Say that a given option has no effect under the single topology."""
    typer.echo(
        f"warning: {option} applies to --topology processes only and is ignored: the single "
        f"topology runs the whole app in one process{instead}",
        err=True,
    )


def _parse_duration(text: str) -> timedelta:
    """Parse a compact duration like ``30d``/``24h``/``30m``/``90s``.

    Raises ValueError on anything else so the caller can render a clean
    CLI error instead of constructing a bogus timedelta.
    """
    match = _DURATION_RE.match(text.strip())
    if match is None:
        raise ValueError(
            f"invalid duration {text!r}; expected a count and unit like "
            "'30d', '24h', '30m', or '90s'"
        )
    amount = int(match.group(1))
    unit = _DURATION_UNIT[match.group(2)]
    try:
        duration = timedelta(**{unit: amount})
        # Every caller subtracts it from the present, which has to be a date too.
        datetime.now(UTC) - duration
    except OverflowError:
        # A syntactically-valid but astronomically-large count overflows the C
        # int backing timedelta. OverflowError is not a ValueError, so re-raise
        # as one to honor this function's clean-CLI-error contract.
        raise ValueError(f"duration {text!r} is too large") from None
    return duration


def _from_cwd(rt: Runtime, text: str) -> str:
    """*text* with the paths of source files as they open from the working directory.

    Violations carry paths relative to the directory holding the application
    package, which is ``src/`` in a ``src`` layout.
    """
    from .builtin import verifier

    assert rt.config is not None and rt.config.package is not None
    package_dir = verifier._package_dir(rt.config.package)
    if package_dir is None:
        return text
    source_root = package_dir.resolve().parents[rt.config.package.count(".")]

    def shown(match: re.Match[str]) -> str:
        path = source_root / match[0]
        if not path.exists():
            return match[0]
        cwd = Path.cwd()
        return (path.relative_to(cwd) if path.is_relative_to(cwd) else path).as_posix()

    return re.sub(r"\w+(?:/[\w.-]+)+\b", shown, text)


def _violation_record(rt: Runtime, violation: Violation) -> dict[str, Any]:
    """*violation* as ``verify --json`` prints it."""
    location = _from_cwd(rt, violation.location or "")
    file, _, line = location.rpartition(":")
    has_line = bool(file) and line.isdigit()
    return {
        "rule": violation.rule,
        "severity": violation.severity.value,
        "module": violation.module,
        "message": _from_cwd(rt, violation.message),
        "file": (file if has_line else location) or None,
        "line": int(line) if has_line else None,
    }


def _each_from_cwd(rt: Runtime, document: Any) -> Any:
    """*document* with ``_from_cwd`` applied to every string in it."""
    if isinstance(document, dict):
        return {key: _each_from_cwd(rt, value) for key, value in document.items()}
    if isinstance(document, list):
        return [_each_from_cwd(rt, value) for value in document]
    return _from_cwd(rt, document) if isinstance(document, str) else document


def _print_violations(rt: Runtime, violations: list[Violation], coverage: str) -> None:
    """Print violations grouped by module, mirroring Spring Modulith's report."""
    if not violations:
        typer.echo(f"✓ no boundary violations {coverage}")
        return

    by_module: dict[str, list[Violation]] = defaultdict(list)
    for v in violations:
        by_module[v.module].append(v)

    for module in sorted(by_module):
        typer.echo(f"\n{module}:")
        for v in by_module[module]:
            severity = v.severity.value.upper()
            location = f"  ({v.location})" if v.location else ""
            typer.echo(_from_cwd(rt, f"  [{severity}] {v.rule}: {v.message}{location}"))

    errors = sum(1 for v in violations if v.severity is ViolationSeverity.ERROR)
    warnings = len(violations) - errors
    typer.echo(f"\n{errors} error(s), {warnings} warning(s) {coverage}")


def _coverage(rt: Runtime) -> dict[str, Any]:
    """What the boundary check read, and what it did not."""
    from .builtin._source import scan_module

    scans = [scan_module(module) for module in rt.modules]
    left_out = [name for scan in scans for name in scan.skipped]
    left_out += [file.location for scan in scans for file in scan.unreadable]
    return {
        "modules": len(scans),
        "files": sum(len(scan.files) for scan in scans),
        "not_checked": [_from_cwd(rt, name) for name in left_out],
    }


def _coverage_text(coverage: dict[str, Any], baselined: int | None) -> str:
    """``(4 modules, 12 files)``, and what was not read or is in the baseline."""
    modules, files, left_out = coverage.values()
    text = "1 module" if modules == 1 else f"{modules} modules"
    text += ", 1 file" if files == 1 else f", {files} files"
    if left_out:
        more = f" and {len(left_out) - 5} more" if len(left_out) > 5 else ""
        text += f"; not checked: {', '.join(left_out[:5])}{more}"
    return (
        f"({text})" if baselined is None else f"beyond the baseline ({text}; {baselined} baselined)"
    )


def _exit_without_modules(rt: Runtime) -> NoReturn:
    """A check of zero modules is a misconfiguration, never a clean result."""
    from .builtin import verifier

    assert rt.config is not None and rt.config.package is not None
    directory = verifier._package_dir(rt.config.package)
    found = [] if directory is None else sorted(directory.iterdir())
    names = [f"{path.name}/" for path in found if path.is_dir() and path.name[0] not in "._"]
    names += [path.name for path in found if path.suffix == ".py" and path.name != "__init__.py"]
    _fail(
        f"package {rt.config.package!r} ({directory}) has no modules, so there is "
        "nothing to check. A module is a directory with an __init__.py inside the package; "
        f"found {', '.join(names) or 'none'}. If this is the wrong package, set "
        "[tool.modulith] package in pyproject.toml."
    )


def _baseline_path(baseline: Path | None) -> Path:
    """The ratchet baseline to use: *baseline*, else the default file name in the
    working directory or, when it is not there, beside pyproject.toml."""
    default = Path(".modulith-baseline.json")
    if baseline is not None or default.exists():
        return baseline or default
    pyproject = _find_pyproject()
    if pyproject is None or pyproject.parent == Path.cwd():
        return default
    return pyproject.parent / default


def _write_baseline_or_exit(
    baseline: Path, violations: list[Violation], *, to_stderr: bool
) -> None:
    """Record the current violation set as the accepted ratchet baseline.

    A --baseline path in a nonexistent directory (or otherwise unwritable)
    is a user error per the documented exit codes — exit 1 with guidance,
    never the raw traceback + exit 2 reserved for internal bugs.
    """
    from .builtin import verifier

    try:
        verifier.write_baseline(baseline, violations)
    except OSError as exc:
        _fail(
            f"could not write baseline file {baseline} ({exc}). "
            "Create the directory or pass a writable --baseline path."
        )
    typer.echo(
        f"baseline updated: {len(violations)} violation(s) recorded in {baseline}", err=to_stderr
    )


def _collect_violations(rt: Runtime) -> list[Violation]:
    """Aggregate every boundary rule: plugin verify hooks + cycle detection."""
    from .builtin import verifier

    return verifier.collect_violations(rt.modules, rt.plugin_manager)


def _echo_violation_warnings(violations: list[Violation]) -> None:
    """Echo violations as dev-time warnings on stderr (never exits)."""
    if not violations:
        return
    typer.echo(
        f"modulith: {len(violations)} boundary violation(s) — non-fatal in dev, "
        "run `modulith verify` for the hard check:",
        err=True,
    )
    for v in violations:
        location = f" ({v.location})" if v.location else ""
        line = f"  [{v.severity.value.upper()}] {v.module}: {v.rule}: {v.message}{location}"
        typer.echo(_from_cwd(_runtime, line), err=True)


def _echo_dev_verify_warnings(app_module: str) -> None:
    """Best-effort boundary check at ``modulith dev`` startup.

    Implements SPEC §3.2's "warnings in dev, hard checks via `modulith
    verify` in CI": bootstrap the runtime (deriving the package from
    ``app_module`` when nothing is configured), which logs the banner, and echo
    any boundary violations as warnings. Never fatal — a dev
    server must start even when the project is half-configured, so every
    failure here downgrades to a note on stderr. A module that fails to import
    is named with its error; its traceback is left to the server, which
    imports it again.
    """
    added_package = False
    discovery_logger = logging.getLogger("modulith.discovery")
    previous_level = discovery_logger.level
    discovery_logger.setLevel(logging.CRITICAL)
    try:
        added_package = _configure_dev_package(app_module)
        if not _runtime._bootstrapped:
            _runtime.configure(auto_discover=True)
        _runtime.ensure_bootstrapped()
        if logger.isEnabledFor(logging.INFO):
            banner = "\n".join(text for _, text in _runtime._banner())
            os.environ["MODULITH_DEV_BANNER"] = banner
        violations = _collect_violations(_runtime)
    except (Exception, SystemExit) as exc:  # dev-time signal only — never block the server
        if added_package:
            # Leave the (un-bootstrapped) runtime as we found it.
            _runtime._config_overrides.pop("package", None)
        _runtime._config_overrides.pop("auto_discover", None)
        typer.echo(f"modulith: boundary check skipped ({exc})", err=True)
        return
    finally:
        discovery_logger.setLevel(previous_level)
    _echo_violation_warnings(violations)


def _configure_dev_package(app_module: str) -> bool:
    """Name a package for the dev warn-pass when configuration doesn't.

    Returns True when this call added the override, so a failed bootstrap
    can remove it again and leave the runtime exactly as it was.
    """
    if _runtime._bootstrapped:
        return False
    if _runtime.explicit_settings().get("package") is not None:
        return False
    pkg = _package_from_app_module(app_module)
    if not pkg:
        raise ConfigurationError(f"cannot derive an application package from {app_module!r}")
    _runtime.configure(package=pkg)
    return True


def _require_outbox_store() -> None:
    """Exit 1 with actionable guidance when no outbox store is bound.

    The maintenance commands act on the ``PublicationStore`` that
    ``modulith.builtin.outbox.configure(store=..., serializer=...)`` binds.
    That binding is per-process in-memory state, and a CLI invocation is its
    own process which only runs what bootstrap's discovery import executes —
    so a store wired exclusively inside an ASGI lifespan/startup hook lives in
    the server process and never in this one.

    Which is why the remedy depends on what the configuration already says.
    Pointing at ``[tool.modulith].outbox`` unconditionally is a dead end once
    that key is set: on its own it binds nothing, and bootstrap builds a store
    only when ``outbox_url`` is set too, and only with ``auto_discover`` on.
    With discovery off bootstrap itself imports no application module, so
    neither ``outbox_url`` nor an import-time ``configure()`` reaches the
    command — except one an entry-point plugin's import runs.
    """
    if outbox._store is not None:
        return
    cfg = _runtime.config
    if cfg is None or cfg.outbox == "memory":
        cause = "the outbox is off, and the default 'memory' outbox persists nothing"
        remedy = (
            'To turn it on, set [tool.modulith].outbox to "postgres" and outbox_url to the URL '
            "of your database (or MODULITH_OUTBOX and MODULITH_OUTBOX_URL), then run "
            "`modulith migrate`."
        )
    elif not cfg.auto_discover:
        cause = (
            "auto_discover is off, so bootstrap itself imports none of your modules and binds none"
        )
        remedy = (
            "Run the command with MODULITH_AUTO_DISCOVER=true"
            f"{'' if cfg.outbox_url else ' and MODULITH_OUTBOX_URL set'}, or bind the store from "
            "an entry-point plugin's import."
        )
    else:
        cause = f"outbox is {cfg.outbox!r}, but no store is bound in this process"
        remedy = (
            "Set outbox_url (MODULITH_OUTBOX_URL), or call outbox.configure(...) where a module "
            "is imported: main.py does not run here."
        )
    _fail(f"no outbox store: {cause}.\n{remedy}")


# Frames on the stack only while a connection is being opened: SQLAlchemy's
# pool runs the driver's connect and the dialect's first queries in __connect.
_CONNECTING_FRAMES = {
    ("sqlalchemy.pool.base", "__connect"),
    ("redis.asyncio.connection", "connect"),
    ("redis.asyncio.connection", "make_connection"),
}

# The packages besides the standard library whose frames make up opening a
# connection: SQLAlchemy, the database drivers the extras install, Redis and
# modulith.
_CONNECTING_PACKAGES = {
    "sqlalchemy",
    "asyncpg",
    "aiomysql",
    "asyncmy",
    "pymysql",
    "cryptography",
    "aiosqlite",
    "psycopg",
    "redis",
    "modulith",
}


def _application_code_raised(exc: Exception) -> bool:
    """Whether the application's code raised ``exc`` while a connection was opened.

    A listener SQLAlchemy dispatched belongs to none of ``_CONNECTING_PACKAGES``,
    as when the application's ``connect`` listener runs SQL that fails in the
    driver, or the innermost frame outside the standard library does, as when
    its ``connect`` or ``do_connect`` listener raises, however SQLAlchemy calls
    it. A refused connection raises in the driver, even through a package that
    wraps the driver's connect function, as instrumentation libraries do.
    """
    frames = _traceback_frames(exc)
    start = next((i for i, frame in enumerate(frames) if frame in _CONNECTING_FRAMES), None)
    if start is None:
        return False
    dispatching = False
    innermost = ""
    for module, _ in frames[start:]:
        package = module.partition(".")[0]
        if package in sys.stdlib_module_names:
            continue
        innermost = package
        if module.startswith("sqlalchemy.event."):
            dispatching = True
        # SQLAlchemy may wrap a listener in a helper of its own (once=True).
        elif not module.startswith("sqlalchemy.util."):
            if dispatching and package not in _CONNECTING_PACKAGES:
                return True
            dispatching = False
    return innermost not in _CONNECTING_PACKAGES


_SQLITE_LOCKED_HINT = (
    ". Another process holds its write lock past the busy wait; retry once it is done, "
    "or stop that process"
)


def _store_remedy(exc: Exception) -> str:
    """What to do about a store error whose text does not say it."""
    driver_error = getattr(exc, "orig", None)  # of a SQLAlchemy error
    if "is locked" in str(driver_error or exc):
        return _SQLITE_LOCKED_HINT
    if (
        getattr(driver_error, "sqlstate", None) == "42501"  # Postgres insufficient_privilege
        # MySQL ER_TABLEACCESS_DENIED_ERROR, ER_COLUMNACCESS_DENIED_ERROR
        or getattr(driver_error, "args", ())[:1] in ((1142,), (1143,))
    ):
        return ". Grant the configured user access to the tables `modulith migrate` created"
    return ""


def _run_store_command(
    command: Coroutine[Any, Any, _T], failure: Callable[[Exception], str | None]
) -> _T:
    """``asyncio.run`` for a command on a broker or outbox store.

    A store it cannot use is one line, exit 1. Any other error, one in the
    application's own code included, keeps its traceback.
    """
    try:
        return asyncio.run(command)
    except Exception as exc:
        if isinstance(exc, TypeError) and "'sslmode'" in str(exc):
            _fail(
                f"cannot connect: {error_text(exc)}. asyncpg takes ssl=require in the URL, "
                "not sslmode=require"
            )
        message = None if _application_code_raised(exc) else failure(exc)
        if message is None:
            raise
        _fail(message + _store_remedy(exc))


def _run_outbox_command(coro: Coroutine[Any, Any, _T]) -> _T:
    """``_run_store_command`` for the outbox, closing the engine built from
    ``outbox_url`` on the same loop, where its pooled connections were opened."""
    store = outbox._store

    async def run() -> _T:
        try:
            return await coro
        finally:
            await outbox.shutdown()

    return _run_store_command(run(), functools.partial(outbox_failure, store))


def _echo_outbox_database(as_json: bool = False) -> None:
    """Name the database a command is about to change."""
    typer.echo(f"outbox database: {store_location(outbox._store)}", err=as_json)


def _echo_publications(
    publications: list[EventPublication],
    *,
    kind: str,
    as_json: bool,
    line: Callable[[EventPublication], str] = publication_line,
) -> None:
    """Print a list command's result: a count and one line each, or one JSON document."""
    if as_json:
        _echo_json({"publications": [publication_record(p) for p in publications]})
    elif not publications:
        typer.echo(f"no {kind} publications")
    else:
        typer.echo(f"{len(publications)} {kind} publication(s):")
        for publication in publications:
            typer.echo(line(publication))


def _parse_workers_json(workers_json: str) -> dict[str, Any]:
    """Parse ``--workers`` into a dict, exiting 1 on anything else.

    JSON that parses but isn't an object (a list, number, string…) exits 1
    rather than crashing the supervisor with an AttributeError traceback — the
    option's contract is an object like ``{"reports": 4}``.

    Values are validated exactly as the ``[tool.modulith.workers]`` table is
    (``config._validate``): a positive ``int``, never a bool or a numeric
    string. Without it the same bad count is a clean exit 1 from pyproject but
    a ``derive_specs_from_config`` traceback and exit 2 from the flag.
    """
    try:
        parsed = json.loads(workers_json)
    except json.JSONDecodeError as exc:
        _fail(f"invalid --workers JSON: {exc}")
    if not isinstance(parsed, dict):
        _fail(
            'invalid --workers JSON: expected an object like {"reports": 4}, '
            f"got {type(parsed).__name__}"
        )
    for module_name, count in parsed.items():
        if type(count) is not int or count <= 0:
            _fail(
                "invalid --workers JSON: workers must map module names to "
                f"positive integer counts; got {module_name!r}: {count!r}"
            )
    return parsed


_GROUP_LEDGER_BROKERS = ("shm", "database")


def _derived_consumer_groups(package: str | None, contracts_module: str) -> set[str]:
    """Consumer groups the current deployment's modules subscribe under.

    Every discovered module counts, including ones ``--isolate`` leaves out
    of this run, so isolating one module never flags its siblings.
    """
    from ._worker import consumer_group
    from .supervisor import discover_module_names

    if not package:
        return set()
    return {consumer_group(name) for name in discover_module_names(package, contracts_module)}


def _group_ledger_broker(rt: Runtime, scheme: str) -> Any | None:
    """The registered broker when it keeps a durable per-group subscription ledger."""
    registry = rt.broker_registry
    if scheme not in _GROUP_LEDGER_BROKERS or registry is None:
        return None
    if scheme not in registry.schemes():
        return None
    return registry.get(scheme)


# A group whose consumer subscribed or claimed within this window counts as
# live even when no local module derives it: an extracted service, or another
# host of a rolling deploy, still serves it. A daily traffic cycle fits inside.
_LIVE_GROUP_WINDOW_S = 24 * 60 * 60


# Longest the start-up check waits on the broker store before it skips the check:
# an unreachable database must not hold back every worker's start.
_RETIRED_CHECK_TIMEOUT_S = 10.0


async def _live_groups(broker: Any, derived: set[str]) -> set[str]:
    """Groups a module of this deployment derives or a consumer recently served."""
    active: set[str] = await broker.active_groups(within_seconds=_LIVE_GROUP_WINDOW_S)
    return derived | active


async def _read_group_state(
    broker: Any, derived: set[str]
) -> tuple[dict[str, int], set[str], set[str]]:
    """Each group's backlog, the groups that still subscribe, and the live groups."""
    backlog: dict[str, int] = await broker.group_backlog()
    subscribed: set[str] = await broker.subscribed_groups()
    return backlog, subscribed, await _live_groups(broker, derived)


async def _warn_about_retired_groups(rt: Runtime, scheme: str, derived: set[str]) -> None:
    """Log one warning per group that no module derives and no consumer served lately.

    A group that still subscribes has every later publication to its targets
    queued for it; one whose subscription is gone receives nothing new and
    only its leftover backlog remains. Nothing is deleted here: a module that
    is only disabled for this deploy gets its backlog when it returns. The
    check gives up after ``_RETIRED_CHECK_TIMEOUT_S`` so an unreachable store
    cannot hold back the workers.
    """
    broker = _group_ledger_broker(rt, scheme)
    if broker is None:
        return
    try:
        backlog, subscribed, live = await asyncio.wait_for(
            _read_group_state(broker, derived), _RETIRED_CHECK_TIMEOUT_S
        )
    except TimeoutError:
        logger.warning(
            "the %s broker did not answer within %g s; skipping the retired-group check",
            scheme,
            _RETIRED_CHECK_TIMEOUT_S,
        )
        return
    except Exception as exc:
        failure = store_failure(scheme, broker, exc)
        logger.warning(
            "%s; skipping the retired-group check",
            failure or f"could not read the {scheme} broker's subscribed groups",
            exc_info=failure is None,
        )
        return
    hours = _LIVE_GROUP_WINDOW_S // 3600
    for group, pending in backlog.items():
        if group in live:
            continue
        if pending:
            held = f"it holds {pending} pending or claimed delivery(ies) that no consumer claimed"
        else:
            held = "it holds no backlog yet"
        cost = (
            "and those rows keep the shm store from pruning its publications"
            if scheme == "shm"
            else "and those rows pile up in broker_message"
        )
        arrivals = (
            "Every later publication to its targets is queued for it too"
            if group in subscribed
            else "It has no subscription, so no new publication reaches it and only "
            "its leftover backlog remains"
        )
        logger.warning(
            "broker group %r is not derived by any module of this deployment and no "
            "consumer served it in the last %d h; %s. %s, %s. If the module is retired "
            "for good, run: modulith broker drop-group %s",
            group,
            hours,
            held,
            arrivals,
            cost,
            group,
        )


# How often `dev` looks for a changed source file under the process topology.
_RELOAD_POLL_SECONDS = 1.0


class _SourceFiles:
    """The project's Python files as they were last accepted, to notice an edit.

    The project is the directory of the nearest pyproject.toml, else the working
    directory. Hidden directories, ``node_modules`` and virtual environments are
    left out.
    """

    def __init__(self) -> None:
        pyproject = _find_pyproject()
        self.root = pyproject.parent if pyproject is not None else Path.cwd()
        self._accepted = self._latest = self._modified()
        self.last_change = ""

    def _modified(self) -> dict[str, int]:
        found: dict[str, int] = {}
        for directory, subdirectories, files in os.walk(self.root):
            subdirectories[:] = [
                name
                for name in subdirectories
                if not name.startswith(".")
                and name not in ("__pycache__", "node_modules")
                and not os.path.exists(os.path.join(directory, name, "pyvenv.cfg"))
            ]
            for name in files:
                if name.endswith(".py"):
                    path = os.path.join(directory, name)
                    with contextlib.suppress(OSError):  # deleted since it was listed
                        found[path] = os.stat(path).st_mtime_ns
        return found

    def changed(self) -> bool:
        """Whether a file was edited, added or removed since the last ``accept``."""
        self._latest = self._modified()
        difference = self._accepted.items() ^ self._latest.items()
        if difference:
            path = os.path.relpath(min(difference)[0], self.root)
            self.last_change = f"{path} changed"
        return bool(difference)

    def accept(self) -> None:
        """Take the files as they are now for the version that is about to start."""
        self._accepted = self._modified()


def _run_process_topology(
    *,
    app_module: str,
    workers_json: str | None,
    isolate: str | None,
    host: str,
    port: int,
    log_level: str,
    verify_warn: bool = False,
    warn_default_state_dir: bool = False,
    worker_port_base: int | None = None,
    reload: bool = False,
    events: str | None = None,
) -> None:
    """Spin up the process topology: the workers + the supervisor and proxy.

    Inspects the application in a subprocess (``_inspect_application``) that
    discovers its modules and runs the checks that need them imported, then
    derives a ``WorkerSpec`` per worker (honoring ``--workers`` counts,
    ``--isolate`` and ``own_process``) and runs the supervisor and reverse
    proxy on ``(host, port)``. This process itself imports no application
    module. Blocks until a shutdown signal arrives. With ``verify_warn``
    (``modulith dev``), the subprocess echoes boundary violations as non-fatal
    warnings. With ``reload``, a change to a Python file of the project stops
    everything and starts again from the inspection. ``events`` is the
    MODULITH_DEV_EVENTS of the workers, None for no event log.

    ``log_level`` is both this process's root log level (already installed by
    the caller) and the level forwarded to every worker subprocess, so one
    flag governs the whole deployment's verbosity.
    """
    from .supervisor import (
        Restart,
        derive_specs_from_config,
        require_server_packages,
        run_supervised,
    )

    # Argument validation precedes environment preconditions (bootstrap).
    workers_map: dict[str, Any] | None = None
    if workers_json:
        workers_map = _parse_workers_json(workers_json)
    try:
        require_server_packages()
    except ConfigurationError as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from None

    # _configure_process_runtime already resolved the configuration and
    # guaranteed a package (explicit, or derived from app_module), so the
    # package-detection probe in _bootstrap_or_exit would re-read pyproject
    # and re-sweep the environment only to reach the same answer.
    #
    # The subprocess logs this configuration and its bootstrap, so below ERROR
    # this process would only repeat those lines.
    sources = _SourceFiles() if reload else None
    with _modulith_errors_only():
        package = _configure_process_runtime(app_module)
        inspect = functools.partial(
            _inspect_application,
            package,
            app_module=app_module,
            log_level=log_level,
            verify_warn=verify_warn,
            isolate=isolate,
        )
        found = inspect()
        names = found.modules
        # What the application package configured, which only the child imported.
        _runtime.configure(**found.configured)
        # This process resolves configuration and brokers only: discovery
        # would import every module into the process that outlives them all.
        _runtime.configure(auto_discover=False)
        rt = _ensure_bootstrapped_or_exit()
    cfg = rt.config
    assert cfg is not None  # ensure_bootstrapped guarantees this

    # Forward the resolved broker config to every worker as MODULITH_BROKER_*
    # env vars. A worker re-bootstraps from scratch (auto_discover=False,
    # explicit package/topology kwargs) and cannot reliably re-derive the
    # broker_options the parent resolved — its CWD/pyproject discovery may
    # differ, and its own configure() call doesn't read them — so without this
    # a URL/DSN (or any tuning key) set in pyproject or resolved at the parent
    # never reaches the worker's broker/consumer, and e.g. the database broker
    # fails to build an engine.
    #
    # Precedence matches _broker_opt (env > broker_options): never overwrite a
    # non-empty MODULITH_BROKER_* already in the parent's environment. Omit
    # MODULITH_BROKER when the parent auto-defaulted it so workers also see
    # is_explicit("broker") == False. Structured option values (dicts/lists)
    # are JSON-encoded — str(dict) is not json.loads()-able.
    # Workers are `python -m uvicorn` processes, and uvicorn's CLI reads every
    # one of its options from a UVICORN_-prefixed environment variable, so this
    # is how --log-level reaches them: filtered at the source in the worker
    # rather than in the supervisor after the bytes have already crossed a pipe.
    # The supervisor reads a worker's output as UTF-8.
    worker_env: dict[str, str] = {"UVICORN_LOG_LEVEL": log_level, "PYTHONIOENCODING": "utf-8"}
    if events is not None:
        worker_env["MODULITH_DEV_EVENTS"] = events
    if cfg.is_explicit("broker"):
        worker_env["MODULITH_BROKER"] = cfg.broker
    # Workers bind their outbox store from these; a value already in the
    # parent's environment reaches them by inheritance and wins.
    if cfg.is_explicit("outbox") and not os.environ.get("MODULITH_OUTBOX"):
        worker_env["MODULITH_OUTBOX"] = cfg.outbox
    if cfg.outbox_url and not os.environ.get("MODULITH_OUTBOX_URL"):
        worker_env["MODULITH_OUTBOX_URL"] = cfg.outbox_url
    for key, value in (cfg.broker_options or {}).items():
        if value is None:
            continue
        env_key = f"MODULITH_BROKER_{key.upper()}"
        if os.environ.get(env_key):
            continue  # parent env already wins
        if isinstance(value, (dict, list)):
            worker_env[env_key] = json.dumps(value)
        else:
            worker_env[env_key] = str(value)
    if cfg.broker == "shm":
        from .adapters.shm_broker import _resolve_shm_paths, _shm_store_is_defaulted

        state_dir, sqlite_path, hint_path = _resolve_shm_paths(
            cfg.package,
            cfg.broker_options or {},
        )
        if warn_default_state_dir and _shm_store_is_defaulted(cfg.package, sqlite_path):
            logger.warning(
                "SHM broker state_dir is not set: the default location depends on the "
                "package's install path, so a deploy to another path starts with an empty "
                "store and strands undelivered events in this one. Production deploys must "
                "set [tool.modulith.broker_options].state_dir or MODULITH_BROKER_STATE_DIR, "
                "or an absolute sqlite_path."
            )
        for env_key, path in (
            ("MODULITH_BROKER_STATE_DIR", state_dir),
            ("MODULITH_BROKER_SQLITE_PATH", sqlite_path),
            ("MODULITH_BROKER_HINT_PATH", hint_path),
        ):
            if not os.environ.get(env_key):
                worker_env[env_key] = str(path)

    # Workers are `python -m uvicorn` subprocesses, so their sys.path starts
    # from the inherited working directory. _add_project_root_to_syspath makes
    # the application package importable in THIS process only; launched
    # from a subdirectory of the project, every worker dies importing the very
    # package the parent just discovered, and the restart loop hides behind a
    # proxy that stays up and answers 502. Forward the same root, prepended so
    # it wins, without discarding an operator's own PYTHONPATH.
    pyproject = _find_pyproject()
    if pyproject is not None:
        root = str(pyproject.parent)
        inherited = os.environ.get("PYTHONPATH", "")
        if root not in inherited.split(os.pathsep):
            worker_env["PYTHONPATH"] = f"{root}{os.pathsep}{inherited}" if inherited else root

    config: dict[str, Any] = {
        "package": cfg.package,
        "modules": names,
        # --workers replaces the pyproject [tool.modulith.workers] table
        # entirely — a full override, not a per-module patch.
        "workers": workers_map if workers_map is not None else dict(cfg.workers),
        "env": worker_env,
        "contracts_module": cfg.contracts_module,
        "own_process": list(cfg.own_process),
        "consumers": found.consumers,
        "worker_port_base": (
            worker_port_base if worker_port_base is not None else cfg.worker_port_base
        ),
    }
    if isolate:
        config["isolate"] = [isolate]
        typer.echo(
            f"modulith: --isolate={isolate!r} restricts this deployment to that module "
            "only — every other discovered module is not started and its routes 404",
            err=True,
        )

    def specs_or_exit() -> list[WorkerSpec]:
        try:
            specs = derive_specs_from_config(config)
        except ConfigurationError as exc:
            _fail(str(exc))
        if not specs:
            _fail("no modules discovered to run")
        return specs

    specs = specs_or_exit()
    from ._worker import consumer_group

    # Every discovered module counts, including ones --isolate leaves out of
    # this run (see _derived_consumer_groups).
    derived: set[str] | None = {consumer_group(name) for name in names}

    listening: list[socket.socket] = []

    async def supervise() -> bool:
        """Serve until a shutdown signal, or until a source file changes: then True."""
        nonlocal listening
        if derived is not None:
            await _warn_about_retired_groups(rt, cfg.broker, derived)
        changed = Restart(listening) if sources is not None else None

        async def watch(sources: _SourceFiles, changed: Restart) -> None:
            while not await asyncio.to_thread(sources.changed):
                await asyncio.sleep(_RELOAD_POLL_SECONDS)
            if not changed.shutting_down:
                typer.echo(f"modulith dev: {sources.last_change}; restarting the workers")
                changed.set()

        watching = asyncio.create_task(watch(sources, changed)) if sources and changed else None
        try:
            await run_supervised(
                specs,
                host,
                port,
                actuator_mode=cfg.actuator_mode,
                production=cfg.production,
                liveness_timeout=cfg.worker_liveness_timeout_seconds,
                restart=changed,
            )
        finally:
            if watching is not None:
                watching.cancel()
            if changed is not None:
                listening = changed.sockets
        return changed is not None and changed.is_set()

    if sources is not None:
        typer.echo(
            f"modulith dev: a change to a Python file under {sources.root} restarts the workers"
        )
    announced = ""
    while True:
        layout = ", ".join(
            f"{s.module_name}:{s.port}"
            + (f"-{s.port + s.worker_count - 1}" if s.worker_count > 1 else "")
            for s in specs
        )
        if layout != announced:
            announced = layout
            typer.echo(
                f"modulith → process topology: {sum(max(1, s.worker_count) for s in specs)} "
                f"worker(s) [{layout}], "
                f"reverse proxy on http://{host}:{port}"
            )
        try:
            if not asyncio.run(supervise()):
                for waiting in listening:
                    waiting.close()
                return
        except ConfigurationError as exc:
            # Configuration resolved inside run_supervised (actuator mode, proxy
            # tunables) is user error like any other: the documented contract is a
            # one-line message and exit 1, never the exit-2 traceback reserved for
            # internal bugs.
            _fail(str(exc))
        assert sources is not None  # nothing else asks for another round
        derived = None  # the retired groups were reported on the first
        while True:
            sources.accept()
            try:
                latest = inspect(again=True)
                config["modules"], config["consumers"] = latest.modules, latest.consumers
                specs = specs_or_exit()
                break
            except typer.Exit:
                for waiting in listening:
                    waiting.close()
                listening = []
                typer.echo("modulith dev: not started; waiting for the next change", err=True)
                while not sources.changed():
                    time.sleep(_RELOAD_POLL_SECONDS)
                typer.echo(f"modulith dev: {sources.last_change}; restarting the workers")
        if latest.configured != found.configured:
            typer.echo(
                "warning: the configure() values changed, and the supervisor still runs with "
                "the earlier ones: stop `modulith dev` and start it again to apply them",
                err=True,
            )


# ---------------------------------------------------------------------------
# modulith init — write a starter project
# ---------------------------------------------------------------------------


@app.command(rich_help_panel=_START)
def init(
    name: str = typer.Argument(..., help="Package name"),
    directory: Path | None = typer.Argument(
        None,
        help="Project directory; may exist, as `.` does, but must not hold a "
        "pyproject.toml, NAME or tests (default: ./NAME, new or empty)",
    ),
    empty: bool = typer.Option(
        False, "--empty", help="Leave out the sample orders, payments and inventory modules."
    ),
    skill: bool = typer.Option(
        True, "--skill/--no-skill", help="Install the modupy skill for AI coding assistants."
    ),
    install: bool = typer.Option(
        False,
        "--install",
        help="Create .venv with the dependencies: `uv sync` when uv is on PATH, else pip.",
    ),
    ci: str | None = typer.Option(
        None,
        "--ci",
        help="Write a CI workflow running verify, pytest and ruff: github. It goes to the top "
        "of the repository, also when the project is a directory in it.",
    ),
) -> None:
    """Write a project that runs: three modules, an app and tests.

    It goes into ./NAME, or into DIRECTORY.

    The project is the quickstart example under your package name: three
    modules that talk through two events, a FastAPI app and its tests, with no
    database or broker to set up; `--empty` leaves the modules out. It gets a
    .gitignore and the modupy skill in .claude/skills and .agents/skills,
    each kept as it is when it exists already. `modulith init myapp .` starts
    it in the current directory, such as a fresh repository. Nothing is
    overwritten, and a project that cannot be written completely is removed
    again.
    Exit codes: 0 on success, 1 when NAME cannot be the package name, a path
    the project needs already exists or cannot be written, or, with the project
    in place, when the skill or `--install` fails.
    """
    from ._skill import NAME as SKILL
    from ._skill import _is_installed, install_skill
    from ._starter import requirements, write_starter

    if ci not in (None, "github"):
        _fail(f"--ci {ci!r} is not supported; the only choice is 'github'")
    root = Path.cwd() / name if directory is None else directory
    skills_dirs = [root / ".claude" / "skills", root / ".agents" / "skills"] if skill else []
    try:
        # Only a DIRECTORY can hold a skill already; a new ./NAME is checked below.
        kept = [
            skills_dir
            for skills_dir in (skills_dirs if directory is not None else [])
            if _is_installed(skills_dir / SKILL)
        ]
    except OSError as exc:
        _fail(str(exc))
    try:
        written = write_starter(
            name, root, existing_ok=directory is not None, empty=empty, github_ci=ci == "github"
        )
    except FileExistsError as exc:
        taken = Path(exc.filename or exc.args[0])
        _fail(
            f"{_shown(taken)} already exists; init never overwrites it. "
            + _init_elsewhere(name, root, taken)
        )
    except OSError as exc:
        _fail(f"{_unwritten(exc)}; no part of the project was kept")
    except ValueError as exc:
        _fail(str(exc))
    project = [path.relative_to(root) for path in written if path.is_relative_to(root)]
    typer.echo(f"created {name} ({len(project)} file(s)):")
    for rel in project:
        typer.echo(f"  {rel.as_posix()}")
    if len(project) < len(written):
        typer.echo(
            f"created {_shown(written[-1])}, at the top of the repository: GitHub runs workflows "
            "from nowhere else"
        )
    if root / ".gitignore" not in written:
        typer.echo("kept the existing .gitignore; have it ignore .venv/")
    for skills_dir in kept:
        where = _shown(skills_dir / SKILL)
        typer.echo(
            f"kept the existing modupy skill in {where}; `modulith skill install` updates it"
        )
    skill_failed = False
    try:
        new = [skills_dir for skills_dir in skills_dirs if skills_dir not in kept]
        for installed in install_skill(new) if new else []:
            typer.echo(f"installed the modupy skill in {_shown(installed.path)}")
    except OSError as exc:
        skill_failed = True
        typer.echo(
            f"error: {_unwritten(exc)}; the project is written, without this skill", err=True
        )
    cd = _cd(root)
    if install:
        run, steps = _install_starter(root, requirements(), cd)
    elif _run_by_uv():
        run, steps = "uv run ", ["uv sync"]
    else:
        run, steps = "", [shlex.join(["pip", "install", *requirements()])]
    steps = [
        *cd,
        *steps,
        f"{run}pytest",
        f"{run}modulith dev {name}.main:app  # then open http://127.0.0.1:8000/docs",
        f"{run}modulith add module NAME  # a new module with its routes and a test",
    ]
    if not skill or skill_failed:
        steps.append(f"{run}modulith skill install  # teaches AI coding assistants modupy")
    typer.echo("next:\n" + "".join(f"  {step}\n" for step in steps), nl=False)
    if skill_failed:
        raise typer.Exit(code=1)


def _run_by_uv() -> bool:
    """Whether uv runs this command, or made its environment, which has no pip to call."""
    return "UV" in os.environ or bool(
        shutil.which("uv") and importlib.util.find_spec("pip") is None
    )


def _cd(root: Path) -> list[str]:
    """The step into ``root``; none when it is the current directory."""
    if root.resolve() == Path.cwd().resolve():
        return []
    return [shlex.join(["cd", _shown(root)])]


def _shown(path: Path) -> str:
    """``path`` from the working directory, or whole when that is another Windows drive."""
    try:
        return os.path.relpath(path)
    except ValueError:
        return str(path)


def _unwritten(exc: OSError) -> str:
    """What a failed write says: the file, then why."""
    return f"cannot write {exc.filename}: {exc.strerror}" if exc.filename else str(exc)


def _init_elsewhere(name: str, root: Path, taken: Path) -> str:
    """How to start the project although ``taken`` is in the way of ``root``."""
    if ".github" in taken.parts:
        return "To keep it, leave out `--ci`"
    # `uvx` runs a command no environment here has to hold.
    here, there = ("uvx --from 'modupy[cli]' ", "uv run ") if _run_by_uv() else ("", "")
    in_the_way = ("pyproject.toml", "__init__.py", name, f"{name}.py", "tests")
    if taken == root and root.is_dir() and not any((root / rel).exists() for rel in in_the_way):
        command = shlex.join(["modulith", "init", name, _shown(root)])
        return f"To start the project in it: `{here}{command}`"
    elsewhere = (
        f"To start a new project in another directory: `{here}modulith init {name} DIRECTORY`"
    )
    if taken == root and (root / "pyproject.toml").is_file():
        return f"It holds a project already, so go on in it: `{_cd(root)[0]}`. {elsewhere}"
    if taken.name == "pyproject.toml":
        elsewhere += (
            ". To use modupy in the project that is there: set package under [tool.modulith] "
            f"to its package, then run `{there}modulith add module NAME`"
        )
    return elsewhere


def _install_starter(root: Path, requirements: list[str], cd: list[str]) -> tuple[str, list[str]]:
    """Create ``root/.venv`` holding the project's dependencies.

    Uses ``uv sync`` when uv is on PATH, else the venv module and pip. Returns
    the prefix that runs a tool in the environment (``uv run ``) and the step
    that activates it, for the printed next steps. A failing command exits 1,
    and Ctrl-C ends it as it does any command; both print ``cd``, the step into
    ``root``, and the commands left to run. The project files stay.
    """
    if shutil.which("uv"):
        commands, run, steps = [["uv", "sync"]], "uv run ", []
    else:
        # Absolute: the commands run in ``root``, not in this process's directory.
        scripts = root.absolute() / ".venv" / ("Scripts" if os.name == "nt" else "bin")
        commands = [
            [sys.executable, "-m", "venv", ".venv"],
            [str(scripts / "python"), "-m", "pip", "install", *requirements],
        ]
        run = ""
        steps = [r".venv\Scripts\activate" if os.name == "nt" else "source .venv/bin/activate"]
    for index, command in enumerate(commands):
        typer.echo(f"running: {shlex.join(command)}")
        try:
            subprocess.run(command, cwd=root, check=True)
        except (OSError, subprocess.CalledProcessError, KeyboardInterrupt) as exc:
            left = [*cd, *(shlex.join(rest) for rest in commands[index:])]
            reason = str(exc).rstrip(".") or "interrupted"
            typer.echo(
                f"error: {reason}; the project is written, so install its "
                "dependencies yourself:\n" + "".join(f"  {step}\n" for step in left),
                err=True,
                nl=False,
            )
            if isinstance(exc, KeyboardInterrupt):
                raise
            raise typer.Exit(code=1) from None
    return run, steps


# ---------------------------------------------------------------------------
# modulith add — add code to a project
# ---------------------------------------------------------------------------


class _AddGroup(TyperGroup):
    def resolve_command(self, ctx: Any, args: list[str]) -> Any:
        if args[0] not in self.commands:
            ctx.fail(
                f"No such command {args[0]!r}. To add a module: `modulith add module {args[0]}`"
            )
        return super().resolve_command(ctx, args)


add_app = typer.Typer(cls=_AddGroup, help="Add a module to your project, with its router and test.")
app.add_typer(add_app, name="add", rich_help_panel=_START)


@add_app.command("module")
def add_module(name: str = typer.Argument(..., help="Module name")) -> None:
    """Add a module with a router and its test, and mount the router in main.py.

    Writes NAME/__init__.py and NAME/api.py in the application package, and
    tests/test_NAME.py, then mounts the router at /NAME in the package's
    main.py when it builds `app = FastAPI(...)` and does not use that path
    yet. Imports no application code, and overwrites nothing. Exit codes:
    0 on success, also when main.py was left as it is (the reason and the lines
    to add are printed), 1, with nothing changed, when there is no project or
    package, NAME cannot be a module name, main.py does not parse, or a path the
    module needs already exists or cannot be written.
    """
    from ._starter import write_module

    pyproject = _find_pyproject()
    if pyproject is None:
        _fail("no pyproject.toml here or above; start a project with `modulith init`")
    try:
        contracts = load_configuration().contracts_module
    except ConfigurationError as exc:
        _fail(str(exc))
    package = _settle_package_or_exit()
    try:
        added = write_module(pyproject.parent, package, name, contracts=contracts)
    except FileExistsError as exc:
        taken = _shown(Path(exc.filename or exc.args[0]))
        _fail(f"{taken} already exists; add never overwrites it")
    except OSError as exc:
        _fail(f"{_unwritten(exc)}; the project is as it was")
    except ValueError as exc:
        _fail(str(exc))
    typer.echo(f"created module {name}:")
    for rel in added.created:
        typer.echo(f"  {rel}")
    if added.main is not None:
        typer.echo(f"mounted its router at /{name} in {added.main}")
    else:
        lines = "\n".join(added.mount).splitlines()
        typer.echo(
            f"warning: {added.not_mounted}:\n" + "".join(f"  {line}\n" for line in lines),
            err=True,
            nl=False,
        )
    run = "uv run " if _run_by_uv() or (pyproject.parent / "uv.lock").is_file() else ""
    steps = [*_cd(pyproject.parent), f"{run}pytest", f"{run}modulith verify"]
    typer.echo("next:\n" + "".join(f"  {step}\n" for step in steps), nl=False)


# ---------------------------------------------------------------------------
# modulith skill — the Agent Skill that teaches AI coding assistants modupy
# ---------------------------------------------------------------------------

skill_app = typer.Typer(help="Teach your AI coding assistant modupy: install its skill.")
app.add_typer(skill_app, name="skill", rich_help_panel=_START)


@skill_app.command("install")
def skill_install(
    user: bool = typer.Option(
        False, "--user", help="Install under your home directory, for every project."
    ),
    dirs: list[Path] = typer.Option(
        [], "--dir", help="Skills directory to install into instead (repeatable)."
    ),
) -> None:
    """Install the modupy skill where AI coding assistants look for skills.

    Writes it as a `modupy` directory inside `.claude/skills` and
    `.agents/skills`, next to the nearest pyproject.toml (else in the current
    directory), or under your home directory with `--user`. Running it again
    replaces the skill's files with this version's and keeps any other file you
    put beside them. Imports no application code. Exit codes: 0 on success, 1
    when a `modupy` that is not this skill is in the way, and nothing is written
    then, or when one cannot be written, which stays as it was.
    """
    from ._skill import install_skill

    if user and dirs:
        _fail("--user and --dir are mutually exclusive")
    if not dirs:
        pyproject = None if user else _find_pyproject()
        root = Path.home() if user else pyproject.parent if pyproject else Path.cwd()
        dirs = [root / ".claude" / "skills", root / ".agents" / "skills"]
    try:
        for target, updated, kept in install_skill(dirs):
            typer.echo(f"{'updated' if updated else 'installed'} {target}")
            for rel in kept:
                typer.echo(f"  kept {rel}, which is not part of the skill")
    except OSError as exc:
        _fail(f"{_unwritten(exc)}")


# ---------------------------------------------------------------------------
# modulith dev — like uvicorn --reload but with the modulith banner
# ---------------------------------------------------------------------------


@app.command(rich_help_panel=_DEVELOP)
def dev(
    app_module: str = typer.Argument(..., help="ASGI app, e.g. 'myapp.main:app'"),
    topology: str | None = typer.Option(
        None, help=r"single | processes (default: \[tool.modulith] topology, else single)"
    ),
    isolate: str | None = typer.Option(
        None,
        help="Restrict the deployment to only this module (all others are not started); "
        "must name a discovered module",
    ),
    reload: bool = typer.Option(True, help="Reload on file changes"),
    host: str = typer.Option("127.0.0.1", help="Address to listen on"),
    port: int = typer.Option(8000, help="Port to listen on (0: any free port)"),
    log_level: str = typer.Option(
        "info", help="debug | info | warning | error | critical (applies to workers too)"
    ),
    worker_port_base: int | None = typer.Option(
        None,
        help=r"First worker port under --topology processes (default: \[tool.modulith] "
        "worker_port_base, else 9001); replicas take the following ports",
    ),
    events: bool = typer.Option(
        True,
        help="Print one line per published event: which listeners ran, how long each took and "
        "what failed (at --log-level info and debug). Never the event's content",
    ),
) -> None:
    """Serve your app, reload it on a change and log every event.

    Startup runs the boundary verifier and echoes violations as *non-fatal*
    warnings — the dev-time signal promised by SPEC §3.2 (`modulith verify`
    remains the hard CI gate). The single-process path execs uvicorn
    (optionally with `--reload`), so the dev experience is identical to
    running uvicorn directly. The process-per-module path (`--topology
    processes`) runs the supervisor + reverse proxy: one worker subprocess
    per module behind a routing proxy on `(host, port)`. `--isolate
    MODULE` also selects this path (so it contradicts an explicit
    `--topology single`) but restricts it to MODULE only — every
    other discovered module is not started, and its routes 404 through the
    proxy. There, `--reload` restarts every worker and the proxy when a Python
    file of the project changes.

    `--log-level` sets this process's root log level and is passed on to
    uvicorn (and, under the process topology, to every worker subprocess), so
    the whole deployment's verbosity comes from one flag.

    Every published event prints one line, unless `--no-events`, a
    `--log-level` above info or `production = true`.

    Exit codes: 0 on a clean launch (dev-time verifier warnings never fail
    the command), 1 on invalid arguments or configuration errors, 2 on
    unexpected internal errors.
    """
    _validate_ports(port, worker_port_base)
    if topology == "single" and isolate is not None:
        _fail(
            "--isolate starts one module's worker, which needs --topology processes; "
            "drop --topology single or --isolate"
        )
    if topology is None:
        topology = _configured_topology(app_module)
    _validate_topology(topology)
    _validate_app_module(app_module)
    _exit_if_above_the_project(app_module)
    level = _configure_cli_logging(log_level)
    os.environ.pop("MODULITH_DEV_EVENTS", None)
    os.environ.pop("MODULITH_DEV_BANNER", None)
    events = events and level in ("debug", "info")
    if topology == "processes" or isolate is not None:
        os.environ.pop("MODULITH_DEV_WARN_ONLY", None)
        _run_process_topology(
            app_module=app_module,
            workers_json=None,
            isolate=isolate,
            host=host,
            port=port,
            log_level=level,
            verify_warn=True,
            worker_port_base=worker_port_base,
            reload=reload,
            # The supervisor logs what the workers print.
            events=_event_log_style(sys.stderr) if events else None,
        )
        return

    if worker_port_base is not None:
        _warn_process_only_option("--worker-port-base")
    _exit_if_port_in_use(host, port)
    # The app resolves its own configuration, where a pyproject.toml
    # `topology = "processes"` would override what this command chose.
    os.environ["MODULITH_TOPOLOGY"] = "single"
    # Keep the marker across uvicorn's reload child for single-process dev.
    os.environ["MODULITH_DEV_WARN_ONLY"] = "1"
    _echo_dev_verify_warnings(app_module)
    if events:
        os.environ["MODULITH_DEV_EVENTS"] = _event_log_style(sys.stdout)
    argv = ["uvicorn", app_module, "--host", host, "--port", str(port), "--log-level", level]
    # An open stream would otherwise hold up Ctrl-C, and every reload, until its client leaves.
    argv += timeout_options(graceful_shutdown=3)
    reload_dirs = _export_project_root()
    if reload:
        argv += ["--reload", *reload_dirs]
    typer.echo(
        f"modulith dev → {app_module} on http://{host}:{port} (reload={'on' if reload else 'off'})"
    )
    _exec_uvicorn(argv)


def _event_log_style(stream: TextIO) -> str:
    """The value of MODULITH_DEV_EVENTS for a log read on *stream*."""
    return "color" if stream.isatty() and not os.environ.get("NO_COLOR") else "plain"


# ---------------------------------------------------------------------------
# modulith run — production mode (no reload)
# ---------------------------------------------------------------------------


@app.command(rich_help_panel=_DEPLOY)
def run(
    app_module: str = typer.Argument(..., help="ASGI app, e.g. 'myapp.main:app'"),
    topology: str | None = typer.Option(
        None, help=r"single | processes (default: \[tool.modulith] topology, else single)"
    ),
    workers: str | None = typer.Option(
        None,
        # Square brackets are rich markup tags in typer's help renderer, so a
        # bare [tool.modulith.workers] is parsed as a style and deleted from
        # the output — leaving "replaces the pyproject  table entirely" with
        # the one load-bearing name missing. \[ escapes it back to a literal.
        help=r'JSON: {"reports": 4} (replaces the pyproject \[tool.modulith.workers] table entirely); '
        "each key must name a discovered module, or be `default`",
    ),
    host: str = typer.Option("0.0.0.0", help="Address to listen on (0.0.0.0: every interface)"),
    port: int = typer.Option(8000, help="Port to listen on (0: any free port)"),
    log_level: str = typer.Option(
        "info", help="debug | info | warning | error | critical (applies to workers too)"
    ),
    worker_port_base: int | None = typer.Option(
        None,
        help=r"First worker port under --topology processes (default: \[tool.modulith] "
        "worker_port_base, else 9001); replicas take the following ports",
    ),
) -> None:
    r"""Serve your app in production: one process, or one per module.

    Like `dev` minus reload (and minus the dev-time verifier warnings).
    Per-module worker counts (`--workers`) apply to the process-per-module
    topology: each module's worker count comes from the JSON map (with a
    `default` fallback). Passing `--workers` replaces the pyproject
    \[tool.modulith.workers] table entirely — a full override, not a
    per-module patch. Each key must name a discovered module (or be
    `default`); an unknown name exits 1 listing the valid ones. The
    single-process path execs a plain uvicorn and ignores `--workers`, with a warning.

    `--log-level` sets this process's root log level and is passed on to
    uvicorn (and, under the process topology, to every worker subprocess), so
    the whole deployment's verbosity comes from one flag.

    Exit codes: 0 on a clean launch, 1 on invalid arguments or configuration
    errors, 2 on unexpected internal errors.
    """
    _validate_ports(port, worker_port_base)
    if topology is None:
        topology = _configured_topology(app_module)
    _validate_topology(topology)
    _validate_app_module(app_module)
    _exit_if_above_the_project(app_module)
    level = _configure_cli_logging(log_level)
    os.environ.pop("MODULITH_DEV_WARN_ONLY", None)
    os.environ.pop("MODULITH_DEV_EVENTS", None)
    os.environ.pop("MODULITH_DEV_BANNER", None)
    if topology == "processes":
        _run_process_topology(
            app_module=app_module,
            workers_json=workers,
            isolate=None,
            host=host,
            port=port,
            log_level=level,
            warn_default_state_dir=True,
            worker_port_base=worker_port_base,
        )
        return

    if workers is not None:
        _warn_process_only_option(
            "--workers",
            f". For several copies of it, start `uvicorn {app_module} --workers 4` yourself",
        )
    if worker_port_base is not None:
        _warn_process_only_option("--worker-port-base")
    _exit_if_port_in_use(host, port)
    os.environ["MODULITH_TOPOLOGY"] = "single"  # as in dev
    _export_project_root()
    argv = ["uvicorn", app_module, "--host", host, "--port", str(port), "--log-level", level]
    argv += timeout_options(keep_alive=KEEP_ALIVE_S, graceful_shutdown=30)
    typer.echo(f"modulith run → {app_module} on http://{host}:{port}")
    _exec_uvicorn(argv)


# ---------------------------------------------------------------------------
# modulith verify — boundary checks for CI
# ---------------------------------------------------------------------------


@app.command(rich_help_panel=_CHECK)
def verify(
    mode: str = typer.Option(
        "strict", help="strict | ratchet (report only what is not in the baseline file)"
    ),
    baseline: Path | None = typer.Option(
        None,
        help="Baseline file for --mode=ratchet and --update-baseline (default: "
        ".modulith-baseline.json, here or beside pyproject.toml)",
    ),
    update_baseline: bool = typer.Option(
        False,
        "--update-baseline",
        help="Accept every violation present now: write them to the baseline file and exit 0",
    ),
    fail_on_warnings: bool = typer.Option(
        False,
        "--fail-on-warnings",
        help="Also exit 1 when WARNING-severity violations are reported.",
    ),
    as_json: bool = typer.Option(
        False,
        "--json",
        help='Print {"status": "ok|warn|error", "modules", "files", "not_checked", "errors", '
        '"warnings", "baselined", "violations": [{"rule", "severity", "module", "message", '
        '"file", "line"}]}.',
    ),
) -> None:
    """List the imports and events that break a module boundary.

    Exit code 0 when no ERROR-severity violations are reported (strict) or
    none are new relative to the baseline (ratchet) — WARNING-severity
    violations are printed but pass unless `--fail-on-warnings` is set.
    Exit code 1 on violations or invalid usage; 2 on unexpected internal
    errors. A package without modules is an error, not a clean result.
    Designed to drop into CI as a single line. `--update-baseline`
    records the current violation set as the accepted baseline and exits 0.
    """
    # Argument validation precedes bootstrap: a typo'd mode would otherwise
    # fall through to strict semantics, ignoring the baseline.
    from .builtin._source import scan_module, shared_scan

    if mode not in ("strict", "ratchet"):
        _fail(f"invalid --mode {mode!r}: expected 'strict' or 'ratchet'")

    if baseline is not None and mode == "strict" and not update_baseline:
        typer.echo(
            "warning: --baseline has no effect in strict mode. Add --mode=ratchet to check "
            "against that file, or --update-baseline to write it.",
            err=True,
        )

    rt = _bootstrap_or_exit(inspection=True)
    if not rt.modules:
        _exit_without_modules(rt)
    baseline = _baseline_path(baseline)
    with shared_scan() as reader:
        reader.import_errors = {}
        violations = _collect_violations(rt)
        coverage = _coverage(rt)
        for module in rt.modules:
            for file in scan_module(module).files:
                for line, call in file.unresolved:
                    where = _from_cwd(rt, f"{file.location}:{line}")
                    typer.echo(
                        f"note: {where}: only a run can tell what `{call}` imports, so it is "
                        "not checked",
                        err=True,
                    )

    baselined: int | None = None
    if update_baseline:
        _write_baseline_or_exit(baseline, violations, to_stderr=as_json)
        if not as_json:
            return
        violations, baselined = [], len(violations)
    elif mode == "ratchet":
        violations, baselined = _against_baseline(baseline, violations)

    errors = sum(v.severity is ViolationSeverity.ERROR for v in violations)
    if as_json:
        _echo_json(
            {
                "status": "error" if errors else "warn" if violations else "ok",
                **coverage,
                "errors": errors,
                "warnings": len(violations) - errors,
                "baselined": baselined or 0,
                "violations": [_violation_record(rt, v) for v in violations],
            }
        )
    else:
        _print_violations(rt, violations, _coverage_text(coverage, baselined))
    if errors or (fail_on_warnings and violations):
        raise typer.Exit(code=1)


def _against_baseline(baseline: Path, violations: list[Violation]) -> tuple[list[Violation], int]:
    """The violations *baseline* does not cover, and how many it does."""
    from .builtin import verifier

    try:
        recorded = verifier.load_baseline(baseline)
    except ConfigurationError as exc:
        # A corrupt/schema-mismatched baseline is a user error: surface
        # load_baseline's actionable message (it names the path and the
        # regeneration command) and exit 1 — never the raw traceback +
        # exit 2 reserved for internal bugs.
        _fail(str(exc))
    result = verifier.compare_with_baseline(violations, recorded)
    rewrite = "modulith verify --update-baseline"
    if baseline.name != ".modulith-baseline.json":
        rewrite += f" --baseline {baseline}"
    if not baseline.exists():
        typer.echo(f"note: baseline {baseline} not found: nothing is grandfathered", err=True)
    elif recorded.list_format:
        unrecordable = ""
        if result.unrecordable:
            rules = ", ".join(sorted({violation.rule for violation in result.unrecordable}))
            unrecordable = (
                f", which could not record {len(result.unrecordable)} of the violations found "
                f"now ({rules}); they are accepted, and `modulith verify` lists them"
            )
        typer.echo(
            f"note: {baseline} was written by an earlier version of modupy{unrecordable}. "
            f"Once this command passes, run `{rewrite}` to rewrite it",
            err=True,
        )
    elif result.gone and not result.new:
        typer.echo(
            f"note: {result.gone} entr{'y' if result.gone == 1 else 'ies'} of {baseline} no longer "
            f"occur{'s' if result.gone == 1 else ''}. Run `{rewrite}` so that a fixed violation "
            "cannot come back unnoticed",
            err=True,
        )
    return result.new, result.grandfathered


# ---------------------------------------------------------------------------
# modulith events — who publishes what, and who listens
# ---------------------------------------------------------------------------


@app.command(rich_help_panel=_DEVELOP)
def events(
    name: str | None = typer.Argument(
        None, help="Show only this event, or only the events this module publishes or receives"
    ),
    as_json: bool = typer.Option(
        False,
        "--json",
        help='Print {"events": [{name, type, location, externalized, publishers: [{module, '
        'function, location, status}], listeners: \\[the same and note}]}], "not_connected": '
        "[{problem, event, message, location, fix}]}",
    ),
    update_schemas: bool = typer.Option(
        False,
        "--update-schemas",
        help="Record the fields of every event in .modulith-event-schemas.json, here or beside "
        "pyproject.toml. This accepts breaking changes. Commit it to check future changes "
        "with `modulith verify`",
    ),
    migrate_schemas: bool = typer.Option(
        False,
        "--migrate-schemas",
        help="Upgrade an existing schema record on unchanged event definitions. Warn about "
        "unknown compatibility and leave the record untouched on any known breaking change",
    ),
) -> None:
    """Show who publishes each event, and who listens to it.

    A publisher is a place that builds the event. A listener is marked when it
    never runs because nothing imports its file. Reads the source and the
    listeners registered at startup; needs no manifest, database or broker.

    Exit code 0, also with unconnected events; `modulith verify` is the check
    for CI. Exit code 1 for a name that is no event and no module.
    """
    from . import _events
    from .builtin._source import scan_module, shared_scan

    if migrate_schemas and (update_schemas or name is not None or as_json):
        _fail("--migrate-schemas upgrades the existing record. Use it alone.")
    if update_schemas and (name is not None or as_json):
        _fail("--update-schemas records every event and prints no list; use it alone")
    _mute_broker_default_announcements()  # this command uses no broker
    with suppress(ConfigurationError):  # _bootstrap_or_exit reports it
        if not _runtime.explicit_settings().get("auto_discover", True):
            typer.echo(
                "note: this application sets auto_discover = false, so at startup only the "
                "modules it imports itself register their listeners; here all are imported",
                err=True,
            )
    rt = _bootstrap_or_exit(inspection=True)
    if not rt.modules:
        _exit_without_modules(rt)
    if update_schemas or migrate_schemas:
        _update_schemas_or_exit(rt, migrate=migrate_schemas)
        return
    assert rt.config is not None
    with shared_scan():
        flows = _events.event_flows(rt.modules, rt.config.contracts_module)
        unreadable = [file for module in rt.modules for file in scan_module(module).unreadable]
    gaps = _events.not_connected(flows)
    for file in unreadable:
        typer.echo(_from_cwd(rt, f"warning: {file.location} {file.error}; left out"), err=True)
    summary = f"{len(flows)} event{'s' if len(flows) != 1 else ''}"
    if name is not None:
        modules = [module.name for module in rt.modules]
        known = sorted({flow.name for flow in flows} | set(modules))
        flows = [flow for flow in flows if flow.involves(name)]
        if not flows and name not in modules:
            close = difflib.get_close_matches(name, known, n=1)
            hint = f"did you mean {close[0]}?" if close else "`modulith events` lists them"
            _fail(f"no event and no module is named {name!r}; {hint}")
        gaps = [gap for gap in gaps if gap.event in {flow.type for flow in flows}]
        summary = f"{len(flows)} of {summary}"

    if as_json:
        document = {
            "events": [flow.as_json() for flow in flows],
            "not_connected": [asdict(gap) for gap in gaps],
        }
        _echo_json(_each_from_cwd(rt, document))
        return
    typer.echo(_from_cwd(rt, _events.render(flows, gaps, summary)))


def _update_schemas_or_exit(rt: Runtime, *, migrate: bool) -> None:
    """Only an explicit update can accept a known breaking change."""
    from . import _schemas
    from .builtin._source import shared_scan

    path = _schemas.record_path()
    try:
        recorded = _schemas.load_record(path)
        if recorded is None:
            if migrate:
                _fail(
                    f"No record to migrate at {path}. "
                    "Create one with `modulith events --update-schemas`."
                )
            recorded = {}
        with shared_scan() as reader:
            reader.import_errors = {}
            events = _schemas.event_classes(rt.modules, recorded)
        changes = _schemas.compare(recorded, events)
        breaking = [change for change in changes if change.breaking]
        for change in changes:
            if change.uncertain:
                typer.echo(f"warning: {change.message}", err=True)
        if migrate and breaking:
            for change in breaking:
                typer.echo(change.message, err=True)
            _fail(f"Breaking changes found. {path} was left unchanged.")
        count = _schemas.write_record(path, events, recorded)
    except ConfigurationError as exc:
        _fail(str(exc))
    except OSError as exc:
        _fail(f"could not write {path} ({exc}).")
    for failure in events.not_imported:
        kept = ", ".join(n.rpartition(".")[2] for n in failure.events if n in recorded)
        left = f" The old entry of {kept} stays." if kept else ""
        typer.echo(_from_cwd(rt, f"warning: {failure} cannot be recorded.{left}"), err=True)
    for change in breaking:
        typer.echo(f"accepted: {change.message}")
    typer.echo(f"recorded {count} event schema(s) in {path}. Commit it.")


# ---------------------------------------------------------------------------
# modulith docs — generate architecture documentation
# ---------------------------------------------------------------------------


@app.command(rich_help_panel=_DEVELOP)
def docs(
    output_dir: Path = typer.Option(
        Path("docs/modulith"),
        "--output-dir",
        "--output",
        help="Directory to write the diagrams and canvases into",
    ),
) -> None:
    """Write diagrams of your modules, and one page about each.

    The diagrams draw the events and imports found in the code, and what the
    manifests declare. The page of a module that no longer exists is removed,
    unless it was edited.

    Exit codes: 0 on success, 1 on configuration errors (e.g. a discovery
    hook produced duplicate or unsafe module names — see the built-in docs
    generator's validation), 2 on unexpected internal errors.
    """
    from .builtin.docs import remove_stale_pages

    rt = _bootstrap_or_exit(inspection=True)
    modules = rt.modules
    pm = rt.plugin_manager

    produced: list[str] = []
    try:
        for result in pm.hook.modulith_render_documentation(
            modules=modules, output_dir=str(output_dir)
        ):
            produced.extend(result)
        removed, unknown = remove_stale_pages(modules, output_dir)
    except ConfigurationError as exc:
        # The built-in generator validates module names (duplicates, unsafe
        # path segments) and raises ConfigurationError with an actionable
        # message: a user/config error per the documented exit codes, not
        # the exit-2 traceback reserved for internal bugs.
        _fail(str(exc))
    except OSError as exc:
        # An --output-dir that collides with an existing file, or is
        # otherwise unwritable (permissions, read-only filesystem), is a
        # user/filesystem error per the documented exit codes — exit 1 with
        # guidance, never the raw traceback + exit 2 reserved for internal
        # bugs.
        _fail(
            f"could not write documentation to {output_dir} ({exc}). "
            "Pass a writable --output-dir that is not an existing file."
        )

    if not produced:
        typer.echo("no documentation artifacts produced")
        return
    typer.echo(f"generated {len(produced)} file(s) in {output_dir}:")
    for name in produced:
        typer.echo(f"  {name}")
    for name in removed:
        typer.echo(f"removed {name}: its module is gone")
    left = [name for name in unknown if name not in produced]
    if left:
        typer.echo(
            f"note: left in place, not generated by this run: {', '.join(left)}. "
            "Delete it if its module is gone.",
            err=True,
        )


# ---------------------------------------------------------------------------
# modulith extract — scaffold a standalone service from one module
# ---------------------------------------------------------------------------


@app.command(rich_help_panel=_DEPLOY)
def extract(
    module: str = typer.Argument(..., help="Module to extract into its own service"),
    app_module: str | None = typer.Option(
        None, "--app", help="Source ASGI application or factory, e.g. myapp.main:create_app"
    ),
    output: Path | None = typer.Option(
        None,
        "--output",
        help="Directory to write the extracted service (default: <module>-service)",
    ),
    force: bool = typer.Option(
        False,
        "--force",
        help=(
            "Extract despite verification errors, shared tables or imports of other "
            "modules. This never overrides the import check or permits missing listeners."
        ),
    ),
) -> None:
    """Turn one module into its own service, with a Dockerfile.

    Copies the module, its contracts and the package-level helpers they
    import into --output. Generates the files needed to run the service
    via `modulith._worker:create_app`. The first line names the source
    package directory, with a warning on stderr for an installed copy.

    Before publishing, a subprocess imports the contracts, the module and
    its `_manifest`, mounts its router and checks that listeners still register.
    It looks for `app` in the package's main.py or app.py, then the project's.
    Use --app for a different application or factory. Startup imports are
    inspected without running the lifespan. Install third-party dependencies first.
    The command warns about imported distributions missing from the generated
    dependencies and setup in `<package>/main.py` that the service will skip,
    such as a login check.

    Exits 0 on success and 1 on failure. Use --force to override the module's
    verification errors, shared tables or imports of other modules and record
    them in the generated README. Even with --force, extraction fails for
    a missing listener, a failed import or manifest check, code loaded from
    outside the extracted service in the source tree, an incompatible Python
    requirement, an unknown module, a package spread over several directories
    or an unsafe or non-empty --output path.
    """
    from .builtin import verifier
    from .extract import (
        app_listener_inventory,
        extraction_blockers,
        import_closure,
        installed_copy_location,
        listener_inventory,
        refuse_split_package,
        write_extraction,
    )

    if app_module is not None:
        _validate_app_module(app_module)
    rt = _bootstrap_or_exit(inspection=True)
    known = {m.name for m in rt.modules}
    if module not in known:
        available = ", ".join(sorted(known)) if known else "(none discovered)"
        _fail(f"unknown module {module!r}. Available modules: {available}")

    if output is None:
        output = Path(f"{module}-service")

    cfg = rt.config
    assert cfg is not None and cfg.package is not None  # guaranteed by _bootstrap_or_exit

    try:
        refuse_split_package(cfg.package)
    except ValueError as exc:
        _fail(str(exc))
    package_dir = verifier._package_dir(cfg.package)
    if package_dir is None:
        _fail(f"could not resolve package directory for {cfg.package!r}")
    typer.echo(f"source package: {package_dir}")
    library = installed_copy_location(package_dir)
    if library is not None:
        typer.echo(
            f"warning: {package_dir} lies in {library}, an installed copy; extract copies that "
            "installed version, not your working tree",
            err=True,
        )

    target = next(m for m in rt.modules if m.name == module)
    # Verification can import additional files to inspect event schemas.
    expected_listeners = listener_inventory(rt, target.package)
    violations = _collect_violations(rt)
    blockers = extraction_blockers(rt, module, violations)

    inbound = sorted(
        {
            other.name
            for other in rt.modules
            if other.name != module
            for record in verifier._collect_imports(other)
            if record.target_module == target.package
            or record.target_module.startswith(target.package + ".")
        }
    )
    if inbound:
        typer.echo(f"note: also imported by: {', '.join(inbound)}")

    if blockers and not force:
        typer.echo("error: extraction blocked:", err=True)
        for blocker in blockers:
            typer.echo(f"  {blocker}", err=True)
        _fail("Pass --force to extract anyway.")

    helpers, _siblings = import_closure(rt, module)

    notes = blockers if (blockers and force) else []
    try:
        candidates = (
            [app_module] if app_module else [f"{m}:app" for m in _app_candidates(cfg.package)]
        )
        if candidates:
            # Discovery and the running app may register the same handler.
            # Require the larger count for each binding, without double counting.
            source_listeners, app_module = app_listener_inventory(
                cfg.package, target.package, candidates, explicit=app_module is not None
            )
            expected_listeners |= source_listeners
        written = write_extraction(
            cfg=cfg,
            module=module,
            package_dir=package_dir,
            output=output,
            helpers=helpers,
            notes=notes,
            expected_listeners=expected_listeners,
        )
    except (OSError, ValueError) as exc:
        _fail(f"could not extract to {output}: {exc}")
    typer.echo(f"extracted {module!r} to {output} ({len(written)} file(s)):")
    for name in written:
        typer.echo(f"  {name}")
    _warn_about_app(cfg.package, module, target=app_module)


# ---------------------------------------------------------------------------
# modulith audit — analyze an existing codebase
# ---------------------------------------------------------------------------


def _exit_output_exists(output: Path) -> NoReturn:
    _fail(
        f"{output} already exists; pass --force to overwrite it or --output to write it elsewhere."
    )


def _refuse_to_replace(output: Path, force: bool) -> None:
    """Exit 1 when *output* is a file and ``--force`` was not given.

    An existing non-file holds nothing to lose: a device such as /dev/null, or
    ``-``, which stands for stdout.
    """
    if not force and str(output) != "-" and output.is_file():
        _exit_output_exists(output)


def _write_output(output: Path, text: str, *, force: bool, what: str) -> None:
    """Write what a command generated to ``--output``, ``-`` being stdout.

    Callers run ``_refuse_to_replace`` before their slow work; the exclusive
    create here closes the window between that check and the write.
    """
    if str(output) == "-":
        typer.echo(text, nl=False)
        return
    mode = "w" if force or (output.exists() and not output.is_file()) else "x"
    try:
        with output.open(mode, encoding="utf-8") as output_file:
            output_file.write(text)
    except FileExistsError:
        _exit_output_exists(output)
    except OSError as exc:
        # An --output path in a nonexistent directory (or otherwise
        # unwritable) is a user/filesystem error per the documented exit
        # codes — exit 1 with guidance, never the raw traceback + exit 2
        # reserved for internal bugs (mirrors _write_baseline_or_exit).
        _fail(
            f"could not write {what} to {output} ({exc}). "
            "Create the directory or pass a writable --output path."
        )


@app.command(rich_help_panel=_CHECK)
def audit(
    path: Path | None = typer.Argument(
        None,
        help="Directory whose subdirectories are the module candidates "
        r"(default: the package \[tool.modulith] names, else the application package "
        "under the current directory)",
    ),
    output: Path = typer.Option(
        Path("MIGRATION.md"), help="Where to write the report, or '-' for stdout"
    ),
    force: bool = typer.Option(False, "--force", help="Overwrite an existing --output file"),
) -> None:
    """Report how an existing codebase could split into modules.

    Non-destructive — only reads files (parsed via `ast`, never imported).
    Produces a Markdown report with the proposed module structure, the
    cross-module imports and how many of them `modulith verify` flags, shared
    tables that need ownership decisions, and a 0-100 readiness score. Exits 1
    without writing when the --output file (default MIGRATION.md) already
    exists, unless --force is passed, or when PATH holds no Python packages.
    """
    from .audit import audit_codebase, find_audit_root, render_report, single_module_warning

    if path is not None and not path.exists():
        _fail(f"path does not exist: {path}")
    if path is not None and not path.is_dir():
        _fail(f"not a directory: {path} (pass the directory to audit)")
    to_stdout = str(output) == "-"
    _refuse_to_replace(output, force)

    try:
        cfg = load_configuration()
    except ConfigurationError as exc:
        _fail(str(exc))

    configured = _project_package_dir(_project_root(), cfg.package) if cfg.package else None
    root = path or configured or find_audit_root(Path("."))
    result = audit_codebase(
        root,
        contracts_module=cfg.contracts_module,
        package=cfg.package if path is None and configured else None,
    )
    if not result.has_candidates:
        _fail(
            f"no Python packages under {result.audited_root}. Pass the directory whose "
            "subdirectories are your modules: `modulith audit <dir>`"
        )
    _write_output(output, render_report(result), force=force, what="audit report")
    typer.echo(f"audited {result.audited_root}", err=to_stdout)
    warning = single_module_warning(result)
    if warning is not None:
        typer.echo(f"warning: {warning}", err=True)
    if result.score_applicable:
        typer.echo(f"readiness score: {result.readiness_score}/100", err=to_stdout)
    else:
        typer.echo(
            "readiness score: n/a (no module boundaries to score; see the warning)", err=to_stdout
        )
    typer.echo(
        f"{len(result.cross_module_imports)} cross-module import pattern(s), "
        f"{len(result.shared_tables)} shared table(s)",
        err=to_stdout,
    )
    if not to_stdout:
        typer.echo(f"wrote audit report to {output}")


# ---------------------------------------------------------------------------
# modulith k8s-manifest — Kubernetes Deployment/Service/Ingress generator
# ---------------------------------------------------------------------------


@app.command("k8s-manifest", rich_help_panel=_DEPLOY)
def k8s_manifest(
    output: Path = typer.Option(Path("modulith-k8s.yaml"), help="Output path, or '-' for stdout"),
    image: str | None = typer.Option(None, help="Container image (default: '<package>:latest')"),
    namespace: str | None = typer.Option(None, help="Kubernetes namespace for every object"),
    port: int = typer.Option(8000, help="Container port every worker listens on"),
    host: str | None = typer.Option(None, help="Ingress host"),
    force: bool = typer.Option(False, "--force", help="Overwrite an existing --output file"),
) -> None:
    """Write the Kubernetes Deployments, Services and Ingress.

    One Deployment + Service per module discovered in the process-per-module
    topology, plus a single Ingress fanning out `/<module>` paths to each
    module's Service. The broker connection URL is never embedded in the
    manifest, nor needed to generate it — see the generated header comment for
    the `kubectl create secret` commands to run once per cluster/namespace.
    Warns about what the app in `<package>/main.py` sets up that no pod runs,
    such as a login check. Exits 1 without writing when the --output file
    already exists, unless --force is passed.
    """
    from . import k8s

    _refuse_to_replace(output, force)
    _use_process_topology()
    url_in_secret = _broker_url_in_secret.set(True)
    # Before bootstrapping, which creates a local broker's state directory.
    try:
        cfg = _resolve_configuration_or_exit()
        k8s.require_shared_broker(cfg)
    except ConfigurationError as exc:
        _fail(str(exc))
    finally:
        _broker_url_in_secret.reset(url_in_secret)
    # Checked above, and the database broker refuses production without its URL.
    _runtime.configure(production=False)
    _bootstrap_or_exit()

    from .supervisor import derive_specs_from_config

    try:
        specs = derive_specs_from_config(
            {
                "package": cfg.package,
                "workers": dict(cfg.workers),
                "contracts_module": cfg.contracts_module,
            }
        )
        if not specs:
            _fail("no modules discovered")
        resolved_image = image or f"{k8s.k8s_name(cfg.package or '')}:latest"
        manifest = k8s.render_manifests(
            cfg, specs, image=resolved_image, port=port, namespace=namespace, host=host
        )
    except ConfigurationError as exc:
        _fail(str(exc))

    if left := k8s.settings_left_to_the_image(cfg):
        typer.echo(
            "note: these settings have no environment variable, so the manifest leaves them to "
            f"the pyproject.toml in the image: {', '.join(left)}",
            err=True,
        )
    if unset := k8s.settings_of_this_shell(cfg):
        typer.echo(
            f"note: {', '.join(unset)} is set in this shell, not in pyproject.toml, so the manifest "
            "leaves it out. If the pods need it, set it in pyproject.toml or in the "
            f"{k8s.env_secret(cfg.package or '')} Secret",
            err=True,
        )
    _write_output(output, manifest, force=force, what="manifest")
    if str(output) != "-":
        typer.echo(f"wrote {len(specs)} module manifest(s) to {output}")
    assert cfg.package is not None  # guaranteed by _settle_package_or_exit
    _warn_about_app(cfg.package)


# ---------------------------------------------------------------------------
# modulith doctor — operational health check
# ---------------------------------------------------------------------------


@app.command(rich_help_panel=_CHECK)
def doctor(
    baseline: Path | None = typer.Option(
        None,
        help="Ratchet baseline file that boundary health compares violations against "
        "(default: .modulith-baseline.json, here or beside pyproject.toml)",
    ),
    as_json: bool = typer.Option(
        False,
        "--json",
        help="Print the report as JSON: {status, application, checks: [{name, status, summary, "
        "details, fix, applies}]}",
    ),
    log_level: str | None = typer.Option(
        None,
        help="debug | info | warning | error | critical (debug logs a failing check's traceback)",
    ),
) -> None:
    """Say what is wrong with your setup, and how to fix it.

    Checks the configuration, that `modulith run` could start with it, that
    the broker and the outbox database answer (giving up after 5 seconds
    each), and the health of the boundaries, the events and the deployment.
    Reads pyproject.toml and the environment, not the options you give `run`:
    MODULITH_TOPOLOGY=processes checks what `run --topology processes` needs.
    Boundary health reads the baseline file `verify --baseline` writes.

    Exits 1 if any check reports an error, so it doubles as a CI gate
    (warnings are reported but pass); 2 on unexpected internal errors.
    A check that raises reports its error and where it was raised;
    `--log-level debug` also logs its traceback.
    """
    from .doctor import render_report, run_doctor, startup_warnings

    if log_level is not None:
        _configure_cli_logging(log_level)
    with startup_warnings() as warnings:
        rt = _bootstrap_or_exit(inspection=True)
    report = run_doctor(_baseline_path(baseline), warnings)
    for check in report.checks:
        check.summary, check.fix = _from_cwd(rt, check.summary), _from_cwd(rt, check.fix)
        check.details = [_from_cwd(rt, detail) for detail in check.details]
    if as_json:
        _echo_json(
            {
                "status": report.overall_status,
                "application": report.application,
                "checks": [asdict(check) for check in report.checks],
            }
        )
    else:
        width = shutil.get_terminal_size().columns if sys.stdout.isatty() else None
        typer.echo(render_report(report, width=width))
    if report.overall_status == "error":
        raise typer.Exit(code=1)


# ---------------------------------------------------------------------------
# modulith openapi — build-time OpenAPI aggregation across worker modules
# ---------------------------------------------------------------------------


def _project_version() -> str | None:
    """Read ``[project].version`` from the nearest pyproject.toml, if any."""
    pyproject = _find_pyproject()
    if pyproject is None:
        return None
    try:
        data = tomllib.loads(_read_pyproject_bytes(pyproject).decode())
    except (OSError, UnicodeDecodeError, tomllib.TOMLDecodeError):
        return None
    version = data.get("project", {}).get("version")
    return str(version) if version else None


def _holds_openapi_document(path: Path) -> bool:
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError, RecursionError):
        return False
    return isinstance(document, dict) and "openapi" in document


@app.command(rich_help_panel=_DEPLOY)
def openapi(
    output: Path = typer.Option(Path("openapi.json"), help="Output path, or '-' for stdout"),
    title: str | None = typer.Option(None, help="Spec title (default: the app package name)"),
    api_version: str | None = typer.Option(
        None, help=r"Spec version (default: \[project] version in pyproject.toml, else 0.0.0)"
    ),
    force: bool = typer.Option(
        False, "--force", help="Overwrite an --output file that holds no OpenAPI document"
    ),
) -> None:
    """Write one OpenAPI document for the routes of every module.

    Each worker process (see `modulith._worker.create_app`) only ever
    serves its own module's document — there is no single running process
    with the whole application's surface. This command builds that surface
    offline: importing each module, generating its document in isolation,
    and merging them (schema names prefixed per module to avoid collisions)
    into one JSON file suitable for a gateway, an API portal, or
    client-generation tooling. An --output file that holds an OpenAPI
    document is replaced; for any other existing file it exits 1 without
    writing, unless --force is passed.
    """
    from . import openapi as openapi_module
    from ._worker import unexported_router_hint

    force = force or _holds_openapi_document(output)
    _refuse_to_replace(output, force)

    try:
        from fastapi.openapi.models import OpenAPI as FastAPIOpenAPI
    except ImportError as exc:
        _fail(
            "OpenAPI generation requires FastAPI. "
            "Install it with: pip install 'modupy[fastapi]' "
            f"({exc})"
        )

    rt = _bootstrap_or_exit(list_modules=True)
    cfg = rt.config
    assert cfg is not None  # ensure_bootstrapped guarantees this

    docs: dict[str, dict[str, Any]] = {}
    skipped: list[str] = []
    for info in sorted(rt.modules, key=lambda m: m.name):
        if info.name == cfg.contracts_module:
            continue
        module = importlib.import_module(info.package)
        # What the application prints meanwhile must not land in the document.
        with contextlib.redirect_stdout(sys.stderr):
            doc = openapi_module.build_module_openapi(info.name, module)
        if doc is None:
            skipped.append(info.name)
            if hint := unexported_router_hint(module):
                typer.echo(f"warning: {hint}", err=True)
            continue
        docs[info.name] = doc

    if not docs:
        _fail("no module exposes a router — nothing to document")

    try:
        merged = openapi_module.merge_openapi(
            docs,
            title=title or cfg.package or "modulith",
            version=api_version or _project_version() or "0.0.0",
        )
        try:
            FastAPIOpenAPI(**merged)
        except ValueError as exc:
            raise openapi_module.OpenAPIMergeError(
                f"invalid merged OpenAPI document: {exc}"
            ) from None
    except openapi_module.OpenAPIMergeError as exc:
        _fail(f"could not merge OpenAPI documents: {exc}")

    document = json.dumps(merged, indent=2) + "\n"
    _write_output(output, document, force=force, what="OpenAPI document")
    to_stdout = str(output) == "-"
    if not to_stdout:
        typer.echo(f"wrote OpenAPI for {len(docs)} module(s) to {output}")
    if skipped:
        typer.echo(f"skipped (no router): {', '.join(skipped)}", err=to_stdout)


# ---------------------------------------------------------------------------
# modulith outbox — operational commands for the transactional outbox
# ---------------------------------------------------------------------------

outbox_app = typer.Typer(help="See, retry and purge the events saved in your database.")
app.add_typer(outbox_app, name="outbox", rich_help_panel=_OPERATE)


# ---------------------------------------------------------------------------
# modulith broker — operational commands for the cross-process broker
# ---------------------------------------------------------------------------

broker_app = typer.Typer(help="See and retry what the broker could not deliver.")
app.add_typer(broker_app, name="broker", rich_help_panel=_OPERATE)


def _exit_unless_local_store_exists(outcome: str = "nothing was removed") -> None:
    """Exit 1 when the SQLite file a broker command would act on is missing or
    in a directory this user may not enter.

    Bootstrapping the shm broker, or the database broker without a URL,
    creates its state directory and SQLite file, so the check has to run
    first, from configuration alone. A database broker with a URL is not
    checked here: its command reports a missing schema without creating one.
    """
    resolved = _resolve_configuration_or_exit()
    if resolved.broker not in ("shm", "database"):
        return
    options = dict(resolved.broker_options or {})
    try:
        if resolved.broker == "shm":
            from .adapters.shm_broker import shm_store_path

            path: Path | None = shm_store_path(resolved.package, options)
            hint = "state_dir or MODULITH_BROKER_STATE_DIR"
        else:
            from .adapters.db_broker import embedded_database_path

            path = embedded_database_path(resolved.package, options)
            hint = "url or MODULITH_BROKER_URL, or state_dir or MODULITH_BROKER_STATE_DIR"
    except ConfigurationError:
        return
    if path is None:
        return
    try:
        if stat.S_ISREG(path.stat().st_mode):
            return
    except (FileNotFoundError, NotADirectoryError):
        pass
    except OSError as exc:
        _fail(
            f"cannot read the {resolved.broker} broker store at {path}: "
            f"{exc.strerror}; {outcome}. Run this as the user the service runs as."
        )
    _fail(
        f"no {resolved.broker} broker store at {path}; {outcome}. The first start with "
        "--topology processes makes it. If the service runs elsewhere, run this with its "
        f"broker configuration ({hint})."
    )


def _plain_seconds(value: float) -> str:
    """Seconds without an exponent: 2592000, never 2.592e+06."""
    return f"{value:.6f}".rstrip("0").rstrip(".")


def _sole_subscriber_warning(group: str, sole: list[str], broker: Any, scheme: str) -> str:
    names = ", ".join(repr(t) for t in sole)
    if scheme != "database":
        effect = (
            f"later publishes to them are kept for "
            f"{_plain_seconds(broker.orphan_retention_seconds)} s "
            "(orphan_retention_seconds) and replayed to a group that subscribes within "
            "that time, as far as the replay's page limit allows: 8 pages below the "
            "store's publish budget (max_store_bytes), or halfway from the used pages "
            'to there under completion_mode="mark"; after it they are discarded '
            "undelivered"
        )
    elif broker.no_subscriber_policy == "error":
        effect = (
            "under the database broker's 'error' no-subscriber policy, every later "
            "publish to them raises NoSubscribersError"
        )
    elif broker.no_subscriber_policy == "wait":
        effect = (
            "under the database broker's 'wait' no-subscriber policy, each later publish "
            f"to them waits up to {_plain_seconds(broker.no_subscriber_wait_timeout_seconds)} s "
            "(no_subscriber_wait_timeout_seconds), succeeds if a group subscribes "
            "meanwhile, and raises NoSubscribersError otherwise"
        )
    elif broker.orphan_replay_policy == "expected_groups":
        effect = (
            "later publishes to them go at once to the groups expected_consumer_groups "
            "lists for each target and are not retained, so a group that subscribes later "
            "receives none of them; a publish to a target with no expected_consumer_groups "
            "entry raises ConfigurationError"
        )
    else:
        which = "every" if broker.orphan_replay_policy == "ttl_all_groups" else "the first"
        effect = (
            f"later publishes to them are kept for "
            f"{_plain_seconds(broker.orphan_retention_seconds)} s "
            f"(orphan_retention_seconds) and replayed to {which} group that subscribes "
            "before then; after it they are pruned undelivered"
        )
    return f"warning: {group!r} is the only subscriber of {names}; after the drop, {effect}."


def _expected_targets_warning(group: str, expected: list[str], sole_keys: list[str]) -> str:
    """`sole_keys`: the `expected` targets whose group list holds only `group`."""
    names = ", ".join(repr(t) for t in expected)
    remedies = []
    if sole_keys:
        keys = ", ".join(repr(t) for t in sole_keys)
        remedies.append(
            f"delete the {keys} key{'s' if len(sole_keys) > 1 else ''} from "
            "expected_consumer_groups (an empty group list is rejected)"
        )
    shared = ", ".join(repr(t) for t in expected if t not in sole_keys)
    if shared:
        remedies.append(
            f"remove {group!r} from the group list of {shared} in expected_consumer_groups"
        )
    return (
        f"warning: the database broker's expected_consumer_groups still lists {group!r} "
        f"for {names}, so every later publish to them queues a pending message for it "
        "again. The drop has no lasting effect there: "
        f"{' and '.join(remedies)} (broker_options or "
        "MODULITH_BROKER_EXPECTED_CONSUMER_GROUPS). `modulith run --topology processes` "
        "reports such a group at start only while no module derives it and no consumer "
        f"served it in the last {_LIVE_GROUP_WINDOW_S // 3600} h."
    )


def _confirm_interruptibly(prompt: str) -> bool:
    """`typer.confirm` under the default SIGINT handler.

    Inside `asyncio.run`, asyncio's own handler only cancels the main task, which
    a blocking `input()` never sees: the first Ctrl-C would be swallowed.
    """
    previous = signal.signal(signal.SIGINT, signal.default_int_handler)
    try:
        return typer.confirm(prompt)
    finally:
        signal.signal(signal.SIGINT, previous)


async def _drop_group_prompt(broker: Any, group: str, targets: list[str] | None, scope: str) -> str:
    """The drop confirmation, with the delivery count when the broker can report it."""
    prompt = f"Drop {scope} and delete its pending and claimed messages?"
    group_backlog = getattr(broker, "group_backlog", None)
    if not callable(group_backlog):
        return prompt
    if targets is None:
        count = (await group_backlog()).get(group, 0)
        return f"Drop {scope} and delete its {count} pending and claimed messages?"
    per_target = [f"{t}: {(await group_backlog(targets=[t])).get(group, 0)}" for t in targets]
    return f"Drop {scope} and delete its pending and claimed messages ({', '.join(per_target)})?"


@broker_app.command("drop-group")
def broker_drop_group(
    group: str = typer.Argument(..., help="Consumer group, e.g. 'modulith-notifications'"),
    force: bool = typer.Option(
        False,
        "--force",
        help=(
            "Drop the group even though a current module derives it or a consumer served "
            f"it in the last {_LIVE_GROUP_WINDOW_S // 3600} h."
        ),
    ),
    yes: bool = typer.Option(False, "--yes", "-y", help="Do not ask for confirmation."),
    target: list[str] | None = typer.Option(
        None,
        "--target",
        help="Remove only this target's subscription and backlog (repeatable).",
    ),
) -> None:
    """Remove a retired module's group: its subscriptions and undelivered work.

    Applies to the shm and database brokers, which fan every publication out
    to each subscribed group and never prune undelivered rows. The group's
    queued messages are deleted, not delivered; prune then reclaims them. On shm,
    a group that subscribes again within the retention window is replayed the
    retained ones.
    With `--target`, only those targets are removed, which is how a stale
    target reported at worker start is cleaned up; a current module's group
    then needs no `--force`.
    """
    _use_process_topology()
    _exit_unless_local_store_exists()
    rt = _bootstrap_or_exit()
    cfg = rt.config
    assert cfg is not None
    broker = _group_ledger_broker(rt, cfg.broker)
    if broker is None:
        _fail(
            f"broker {cfg.broker!r} keeps no per-group subscription ledger; "
            f"drop-group applies to {' and '.join(_GROUP_LEDGER_BROKERS)}"
        )
    targets = list(target) if target else None
    derived = _derived_consumer_groups(cfg.package, cfg.contracts_module)
    scope = f"group {group!r}" if targets is None else f"targets {targets!r} of group {group!r}"

    async def drop() -> tuple[int, int]:
        # One event loop for every call: the database broker binds its engine
        # to the loop that first used it.
        store = broker.store_location
        typer.echo(f"{cfg.broker} broker store: {store}")
        if cfg.broker == "database" and not await broker.has_schema():
            _fail(
                f"no database broker tables at {store}; "
                "nothing was removed. Run this with the service's broker configuration."
            )
        expected = [
            t
            for t in (broker.expected_targets(group) if cfg.broker == "database" else [])
            if targets is None or t in targets
        ]

        async def refuse_if_live() -> None:
            if targets is not None or force or group not in await _live_groups(broker, derived):
                return
            if expected:
                workers = (
                    "its running workers receive no new publications to its other targets "
                    "until they restart and subscribe again, while expected_consumer_groups "
                    f"keeps queueing publishes to {', '.join(repr(t) for t in expected)} for it"
                )
            else:
                workers = (
                    "its running workers receive no new publications until they restart "
                    "and subscribe again"
                )
            if cfg.broker == "shm":
                queued = (
                    "removes its subscription and queued messages (a group that "
                    "subscribes again within orphan_retention_seconds is replayed the "
                    "retained ones)"
                )
            else:
                queued = "deletes its queued messages undelivered"
            _fail(
                f"{group!r} belongs to a module of the current deployment or a "
                f"consumer served it in the last {_LIVE_GROUP_WINDOW_S // 3600} h. Dropping "
                f"it {queued}, and {workers}. Pass --force to drop it anyway."
            )

        await refuse_if_live()
        sole = [
            t
            for t in await broker.sole_subscriber_targets(group)
            if targets is None or t in targets
        ]
        if sole:
            typer.echo(_sole_subscriber_warning(group, sole, broker, cfg.broker))
        if expected:
            listed: dict[str, list[str]] = broker.expected_consumer_groups
            sole_keys = [t for t in expected if set(listed[t]) == {group}]
            typer.echo(_expected_targets_warning(group, expected, sole_keys))
        if not yes:
            prompt = await _drop_group_prompt(broker, group, targets, scope)
            if not _confirm_interruptibly(prompt):
                typer.echo("aborted — nothing was removed", err=True)
                raise typer.Exit(code=1)
            # The prompt has no time bound: a consumer may have started meanwhile.
            await refuse_if_live()
        removed: tuple[int, int] = await broker.drop_group(group, targets=targets)
        return removed

    subscriptions, deliveries = _run_store_command(
        drop(), functools.partial(store_failure, cfg.broker, broker)
    )
    if not subscriptions and not deliveries:
        _fail(
            f"{scope} has no subscription or undelivered work in the "
            f"{cfg.broker} broker's store; nothing was removed"
        )
    typer.echo(
        f"dropped {scope}: {subscriptions} subscription(s), "
        f"{deliveries} pending or claimed delivery(ies)"
    )


_DEAD_LETTER_PAGE_SIZE = 100


def _dead_letter_broker(rt: Runtime, scheme: str) -> Any | None:
    """The registered broker when it offers dead-letter listing and retry."""
    registry = rt.broker_registry
    if registry is None or scheme not in registry.schemes():
        return None
    broker = registry.get(scheme)
    if all(callable(getattr(broker, m, None)) for m in ("list_dead_letters", "retry_dead_letters")):
        return broker
    return None


def _dead_letter_record(entry: Any) -> dict[str, Any]:
    # SQLite and MySQL hand back a UTC time without its offset.
    created_at = entry.created_at
    if created_at.tzinfo is None:
        created_at = created_at.replace(tzinfo=UTC)
    return {
        "id": entry.id,
        "event_type": entry.event_type,
        "target": entry.target,
        "consumer_group": entry.consumer_group,
        "attempts": entry.attempts,
        "last_error": entry.last_error,
        "created_at": created_at.isoformat(),
    }


@broker_app.command("dead-letter")
def broker_dead_letter(
    retry_all: bool = typer.Option(
        False, "--retry-all", help="Resubmit every dead-lettered message."
    ),
    list_dead: bool = typer.Option(False, "--list", help="List dead-lettered messages (default)."),
    as_json: bool = typer.Option(
        False,
        "--json",
        help='Print {"dead_letters": [{"id", "event_type", "target", "consumer_group", '
        '"attempts", "last_error", "created_at"}]}, or {"resubmitted": N} with --retry-all.',
    ),
) -> None:
    """List dead-lettered broker deliveries for inspection, or resubmit them all.

    Listing is the default; `--list` makes it explicit and is refused with
    `--retry-all`. A resubmitted delivery reaches only the consumer group
    whose delivery died. Supported by the database, shm and redis-streams
    brokers. On redis-streams, `--retry-all` resubmits a target only when
    its stream has one consumer group, and exits 1 naming any target it left.
    """
    # The flag conflict is an argument error: report it before any environment check.
    if retry_all and list_dead:
        _fail("--list and --retry-all are mutually exclusive")

    _use_process_topology()
    _exit_unless_local_store_exists("nothing was listed or resubmitted")
    rt = _bootstrap_or_exit()
    cfg = rt.config
    assert cfg is not None
    broker = _dead_letter_broker(rt, cfg.broker)
    if broker is None:
        _fail(f"broker {cfg.broker!r} does not support dead-letter inspection")

    async def run() -> int | list[Any]:
        # One event loop for every call: the database broker binds its engine
        # to the loop that first used it.
        if cfg.broker == "database" and not await broker.has_schema():
            _fail(
                f"no database broker tables at {broker.store_location}; "
                "nothing was listed or resubmitted. Run this with the service's "
                "broker configuration."
            )
        if retry_all:
            from .adapters._dead_letter import DeadLetterRetryRefused

            try:
                return int(await broker.retry_dead_letters())
            except DeadLetterRetryRefused as exc:
                _fail(str(exc))
        dead: list[Any] = []
        after = None
        while True:
            page = await broker.list_dead_letters(after=after, limit=_DEAD_LETTER_PAGE_SIZE)
            dead.extend(page)
            if len(page) < _DEAD_LETTER_PAGE_SIZE:
                return dead
            after = page[-1].cursor

    def failure(exc: Exception) -> str | None:
        said = store_failure(cfg.broker, broker, exc)
        # Matched by name: redis.exceptions.TimeoutError is no builtin TimeoutError.
        if said is not None and retry_all and type(exc).__name__ == "TimeoutError":
            said += ". Some may have been resubmitted: list them to see what is left"
        return said

    outcome = _run_store_command(run(), failure)
    if as_json:
        _echo_json(
            {"resubmitted": outcome}
            if isinstance(outcome, int)
            else {"dead_letters": [_dead_letter_record(entry) for entry in outcome]}
        )
        return
    if isinstance(outcome, int):
        typer.echo(f"resubmitted {outcome} dead-lettered message(s)")
        return
    if not outcome:
        typer.echo("no dead-lettered messages")
        return
    typer.echo(f"{len(outcome)} dead-lettered message(s):")
    for entry in outcome:
        # One line per delivery: an error message often spans several.
        last_error = "\\n".join(str(entry.last_error).splitlines())
        typer.echo(
            f"  {entry.id}  {entry.event_type}  target={entry.target}  "
            f"group={entry.consumer_group}  attempts={entry.attempts}  "
            f"last_error={last_error}"
        )


@outbox_app.command("status")
def outbox_status(
    as_json: bool = typer.Option(
        False,
        "--json",
        help='Print {"incomplete", "completed", "dead_lettered", "no_listener": '
        "{listener id: count}}; no_listener is null where it cannot be told.",
    ),
) -> None:
    """Show outbox counts: incomplete, completed, dead-lettered, no listener.

    The last count includes listeners missing at import and former ids that
    module workers cannot safely resolve. These rows stay pending. The count
    needs the built-in store and auto_discover on. The command never runs the
    app's lifespan, so a listener registered there is counted too, although
    the app delivers its rows.
    """
    _bootstrap_or_exit()
    _require_outbox_store()

    totals, unknown = _run_outbox_command(outbox._status_with_listeners())
    if as_json:
        _echo_json({**totals, "no_listener": unknown})
        return
    typer.echo(f"incomplete:    {totals['incomplete']}")
    typer.echo(f"completed:     {totals['completed']}")
    typer.echo(f"dead-lettered: {totals['dead_lettered']}")
    if unknown is None:
        return
    typer.echo(f"no listener:   {sum(unknown.values())}")
    for listener_id, count in sorted(unknown.items()):
        typer.echo(f"  {listener_id}: {count}")
    aliases = outbox._unresolved_aliases(unknown)
    for advice in aliases:
        typer.echo(advice)
    if len(unknown) > len(aliases):
        typer.echo(
            "No module registers these listeners as it is imported. One registered "
            "later, such as in the app's lifespan, is listed too: check that no running "
            "process delivers a listener's rows before removing them."
        )


@outbox_app.command("retry")
def outbox_retry(publication_id: str) -> None:
    """Force retry of a specific publication, bypassing backoff.

    A dead-lettered publication gets a fresh attempt budget. A publication
    another dispatcher currently holds (a peer's claim or advisory lock) is
    left to that holder and not delivered here.

    Exit code 1 when the listener failed again, or when the id is not a UUID,
    names no retryable publication (unknown, or already complete), or names
    one left to its holder.
    """
    # Argument validation precedes environment preconditions.
    try:
        pub_id = UUID(publication_id)
    except ValueError:
        _fail(f"invalid publication id {publication_id!r}: expected a UUID")
    _bootstrap_or_exit()
    _require_outbox_store()
    _echo_outbox_database()
    publication, outcome = _run_outbox_command(retry_one(pub_id))
    if publication is None:
        _fail(f"publication {pub_id} not found (or already complete) — nothing was retried")
    if outcome == "held":
        _fail(
            f"publication {pub_id} is held by another dispatcher, or its broker's store is "
            "full — left to its holder or the next sweep, nothing was retried"
        )
    if outcome == "failed":
        _fail(
            f"publication {pub_id} {one_line(outcome_text(publication, outcome))}. "
            f"Fix the cause, then retry; `modulith outbox log {pub_id}` shows its state"
        )
    typer.echo(f"delivered publication {pub_id}")


@outbox_app.command("purge")
def outbox_purge(
    older_than: str = typer.Option("30d", help="e.g. 7d, 24h, 30m"),
    dry_run: bool = typer.Option(
        False, "--dry-run", help="Count the publications it would delete, and delete none."
    ),
) -> None:
    """Delete completed publications older than threshold."""
    # Argument validation precedes environment preconditions, as in verify.
    try:
        threshold = _parse_duration(older_than)
    except ValueError as exc:
        _fail(str(exc))
    _bootstrap_or_exit()
    _require_outbox_store()
    if dry_run:
        counter = _outbox_capability("count_purgeable", "count what a purge would delete")
        _echo_outbox_database()
        count = _run_outbox_command(counter(threshold))
        typer.echo(
            f"would purge {count} completed publication(s) older than {older_than}; "
            "nothing was deleted"
        )
        return
    _echo_outbox_database()
    deleted = _run_outbox_command(outbox.purge_completed(threshold))
    typer.echo(f"purged {deleted} completed publication(s) older than {older_than}")


def _outbox_capability(method: str, purpose: str) -> Any:
    """An optional method of the bound store; exit 1 when the store lacks it."""
    found = getattr(outbox._store, method, None)
    if found is None:
        _fail(f"{type(outbox._store).__name__} does not implement {method}: it cannot {purpose}")
    return found


@outbox_app.command("log")
def outbox_log(
    text: str | None = typer.Argument(
        None, help="Only events about this: an order id, an event, a listener, a publication id."
    ),
    since: str = typer.Option("24h", "--since", help="How far back to look, e.g. 5m, 24h, 7d"),
    limit: int = typer.Option(100, "--limit", min=1, help="Show the newest this many."),
    payload: bool = typer.Option(
        False, "--payload", help="Show each event's stored data, which may be personal."
    ),
    as_json: bool = typer.Option(False, "--json", help='Print {"publications": [...]}.'),
) -> None:
    """Show what happened to recent events: one line per event and listener.

    `modulith outbox log o-123` follows one order through every module whose
    events carry its id: delivered, pending, failing or dead-lettered, with the
    attempts and the last error. It searches the stored data, the event names
    and the listeners, and changes nothing. Events that a purge, or the
    `delete` completion mode, removed are not there to show.
    """
    try:
        start = datetime.now(UTC) - _parse_duration(since)
    except ValueError as exc:
        _fail(str(exc))
    _bootstrap_or_exit()
    _require_outbox_store()
    find = _outbox_capability("find_recent", "show past publications")
    found = _run_outbox_command(find(start, text=text, limit=limit + 1))
    publications = found[-limit:]
    if len(found) > limit:
        typer.echo(f"showing the newest {limit}; --limit shows more", err=True)
    if as_json:
        _echo_json({"publications": [log_record(p, payload=payload) for p in publications]})
    elif publications:
        for line in log_lines(publications, payload=payload):
            typer.echo(line)
    else:
        about = f" about {text!r}" if text else ""
        kept = (
            '; completion_mode = "delete" keeps no delivered ones'
            if outbox._completion_mode == "delete"
            else ""
        )
        typer.echo(f"no publications{about} in the last {since}{kept}. --since looks further back")


@outbox_app.command("dead-letter")
def outbox_dead_letter(
    retry_all: bool = typer.Option(
        False, "--retry-all", help="Resubmit every dead-lettered publication."
    ),
    list_dead: bool = typer.Option(
        False, "--list", help="List dead-lettered publications (default)."
    ),
    event: str | None = typer.Option(
        None, "--event", help="Only this event: its class name, or a longer dotted name."
    ),
    listener: str | None = typer.Option(
        None, "--listener", help="Only this listener, or every listener of this module."
    ),
    as_json: bool = typer.Option(
        False,
        "--json",
        help='Print {"publications": [...]}; with --retry-all each has an "outcome": '
        "delivered, failed or not_attempted.",
    ),
) -> None:
    """List dead-lettered events for manual inspection, or resubmit them.

    Listing is the default; `--list` makes it explicit and is refused with
    `--retry-all`. `--event` and `--listener` narrow both, and when nothing
    matches them, stderr names what is dead-lettered. A resubmitted
    event is delivered by this command, and its line says how that went;
    exit code 1 when any delivery failed again. Run it where the listeners
    have what they need: credentials, network, environment.
    """
    # Argument validation precedes environment preconditions: the flag
    # conflict must be reported even when no store is configured.
    if retry_all and list_dead:
        _fail("--list and --retry-all are mutually exclusive")

    _bootstrap_or_exit()
    _require_outbox_store()

    if not retry_all:
        dead = _run_outbox_command(outbox.list_dead_lettered())
        _echo_publications(
            named(dead, event=event, listener=listener),
            kind="matching dead-lettered" if event or listener else "dead-lettered",
            as_json=as_json,
        )
        return

    _echo_outbox_database(as_json)
    results = _run_outbox_command(
        retry_dead_letters(
            event=event, listener=listener, echo=(lambda line: None) if as_json else typer.echo
        )
    )
    attempted = sum(outcome != "not_attempted" for _, outcome in results)
    if as_json:
        _echo_json({"publications": [{**publication_record(p), "outcome": o} for p, o in results]})
    else:
        typer.echo(f"resubmitted {attempted} dead-lettered publication(s)")
    failed = sum(outcome == "failed" for _, outcome in results)
    if failed:
        _fail(
            f"{failed} of {attempted} failed again. `modulith outbox failing` lists "
            "those the application goes on retrying, `modulith outbox dead-letter` those it "
            "gave up on"
        )


@outbox_app.command("failing")
def outbox_failing(
    as_json: bool = typer.Option(False, "--json", help='Print {"publications": [...]}.'),
) -> None:
    """List publications that are failing but not yet dead-lettered.

    One line per row with its attempts, last error and when the retry loop
    next considers it due. Needs a store with `find_failing` (the built-in
    SQL store has it); exits 1 for one without.
    """
    _bootstrap_or_exit()
    _require_outbox_store()

    try:
        failing = _run_outbox_command(outbox.list_failing())
    except NotImplementedError as exc:
        _fail(f"{exc}: it cannot list failing publications")
    _echo_publications(failing, kind="failing", as_json=as_json, line=failing_line)


# ---------------------------------------------------------------------------
# modulith info — show detected configuration
# ---------------------------------------------------------------------------


@app.command(rich_help_panel=_DEVELOP)
def info(
    as_json: bool = typer.Option(
        False,
        "--json",
        help='Print {"package", "modules": [{"name", "package", "manifest"}], "configuration": '
        '{"outbox", "broker", "topology", "observability", "production"}, "plugins": [...], '
        '"brokers": [...]}.',
    ),
) -> None:
    """Print the configuration, modules and plugins modupy found.

    Useful for debugging "why isn't my plugin loading" / "what package
    did modulith detect" questions.
    """
    rt = _bootstrap_or_exit(list_modules=True)
    cfg = rt.config
    assert cfg is not None  # ensure_bootstrapped guarantees this
    modules = [
        {"name": m.name, "package": m.package, "manifest": get_manifest(m.package) is not None}
        for m in sorted(rt.modules, key=lambda m: m.name)
    ]
    settings = ("outbox", "broker", "topology", "observability", "production")
    configuration = {name: getattr(cfg, name) for name in settings}
    plugins = sorted(name for name, _ in rt.plugin_manager.list_name_plugin())
    registry = rt.broker_registry
    schemes = registry.schemes() if registry is not None else []
    if as_json:
        _echo_json(
            {
                "package": cfg.package,
                "modules": modules,
                "configuration": configuration,
                "plugins": plugins,
                "brokers": schemes,
            }
        )
        return

    typer.echo("modulith")
    typer.echo(f"  package: {cfg.package}")
    typer.echo("")

    typer.echo(f"  modules ({len(modules)}):")
    for module in modules:
        manifest = "manifest" if module["manifest"] else "no manifest"
        typer.echo(f"    - {module['name']}  ({module['package']})  [{manifest}]")
    if not modules:
        typer.echo("    (none discovered)")
    typer.echo("")

    if cfg.broker not in ("memory", *schemes):
        configuration["broker"] += (
            f"  (no adapter is registered for it: {broker_name_advice(cfg.broker)})"
        )
    if cfg.observability is None:
        configuration["observability"] = "auto"
    typer.echo("  configuration:")
    for name, value in configuration.items():
        typer.echo(f"    {name + ':':<14} {value}")
    typer.echo("")

    typer.echo(f"  plugins ({len(plugins)}):")
    for name in plugins:
        typer.echo(f"    - {name}")
    typer.echo("")

    none = "(none registered)"
    if cfg.broker == "memory":
        none = "(none needed: events stay in this process)"
    typer.echo(f"  brokers: {', '.join(schemes) or none}")


# ---------------------------------------------------------------------------
# modulith migrate — the packaged outbox and broker schema migrations
# ---------------------------------------------------------------------------


_SYNC_DRIVER_SUFFIXES = (
    ("+asyncpg", "+psycopg"),
    ("+aiosqlite", ""),
    ("+aiomysql", "+pymysql"),
    ("+asyncmy", "+pymysql"),
)


def _migration_url(url: str) -> str:
    """Swap the async driver of an ``outbox_url`` for the sync one Alembic connects with."""
    scheme, separator, rest = url.partition("://")
    for async_suffix, sync_suffix in _SYNC_DRIVER_SUFFIXES:
        if scheme.endswith(async_suffix):
            scheme = scheme.removesuffix(async_suffix) + sync_suffix
    return f"{scheme}{separator}{rest}"


def _configured_outbox_url() -> str | None:
    """``outbox_url``, importing the application package only when nothing else sets it."""
    settings = _runtime.explicit_settings()
    if settings.get("outbox_url") is None:
        package = settings.get("package") or _detect_from_pyproject_name()
        if package is not None:
            _runtime.import_application_package(package)
        settings = _runtime.explicit_settings()
    return settings.get("outbox_url")


@app.command(rich_help_panel=_DEPLOY)
def migrate(
    revision: str = typer.Argument("head", help="Target revision"),
    url: str | None = typer.Option(
        None,
        "--url",
        help=r"SQLAlchemy URL to migrate (default: \[tool.modulith] outbox_url)",
    ),
    schema: str | None = typer.Option(None, "--schema", help="Target schema (PostgreSQL only)"),
) -> None:
    r"""Create or upgrade the tables of the outbox and the broker.

    Reads configuration only and never bootstraps the application, so it runs
    before any table exists and under `strict_boundaries`. Without `--url`
    it migrates `\[tool.modulith] outbox_url` (env `MODULITH_OUTBOX_URL`), or
    else the one the application package sets with `configure()`, swapping its
    async driver for the sync one the migrations use. The chain creates the
    outbox tables and the `broker_` tables of the database broker. It only
    upgrades: a database already past `REVISION` is left as it is, exit code 1.
    """
    from ._alembic import application_findings

    try:
        from alembic import command
        from alembic.config import Config
        from alembic.script import ScriptDirectory
        from alembic.util import CommandError
        from sqlalchemy import create_engine
        from sqlalchemy.exc import SQLAlchemyError
    except ImportError:
        _fail(
            "modulith migrate needs Alembic and SQLAlchemy, which are not installed. "
            "Run: pip install 'modupy[postgres]' (for MySQL or SQLite: 'modupy[database]')"
        )

    try:
        _refuse_misread_url("--url", url)
        given = url or _configured_outbox_url()
        if not given:
            _fail(
                "no database URL to migrate. Pass --url <sqlalchemy url>, or set "
                "[tool.modulith] outbox_url (env MODULITH_OUTBOX_URL)."
            )
        target = _migration_url(given)
        _create_outbox_engine(
            given, {}, setting="--url" if url else None, create=lambda _: create_engine(target)
        )
    except ConfigurationError as exc:
        _fail(str(exc))

    x_args = [f"url={target}"] + ([f"schema={schema}"] if schema else [])
    ini = Path(__file__).parent / "adapters" / "alembic.ini"
    config = Config(str(ini), cmd_opts=argparse.Namespace(x=x_args))
    database = _masked_url(target)
    scripts = ScriptDirectory.from_config(config)
    try:
        command.upgrade(config, revision)
        reached = config.attributes["revision"]
        # An id may be given in part; "+1" and "head-1" name no revision of their own.
        relative = re.search(r"[+-]\d+$", revision) is not None
        wanted = reached if relative else getattr(scripts.get_revision(revision), "revision", None)
    except (CommandError, SQLAlchemyError, ConfigurationError, OSError) as exc:
        _fail(f"migration failed on {database}: {one_line_error(exc)}{_store_remedy(exc)}")
    if reached != wanted:
        x_schema = f" -x schema={schema}" if schema else ""
        _fail(
            f"{database} is at {reached}, which is newer than {revision}: "
            "`modulith migrate` only upgrades. Nothing was changed. Alembic goes back, dropping "
            f"what the later revisions added: `alembic -c {shlex.quote(str(ini))} -x url=URL"
            f"{x_schema} downgrade {wanted or 'base'}`"
        )
    typer.echo(f"migrated {database} to {'head' if revision == 'head' else reached or revision}")
    pyproject = _find_pyproject()
    for finding in application_findings(pyproject.parent if pyproject else Path.cwd()):
        typer.echo(f"warning: {finding}", err=True)


# ---------------------------------------------------------------------------
# Entrypoint
# ---------------------------------------------------------------------------


def main() -> None:
    """Console-script entry point.

    Exit codes: 0 = success (warnings may still be reported), 1 = violations
    or user error within a recognized command line (commands raise
    ``typer.Exit(1)``), 2 = unexpected internal errors (traceback printed to
    stderr) and CLI usage errors — a missing required argument or unknown
    option exits 2 per click's convention, which the CLI deliberately
    follows.
    """
    for stream in (sys.stdout, sys.stderr):
        make_printable(stream)
    try:
        _add_project_root_to_syspath()
        app()
    except ConfigurationError as exc:  # such as a pyproject.toml another user owns
        typer.echo(f"error: {exc}", err=True)
        sys.exit(1)
    except Exception:  # final safety net: internal bugs exit 2, distinctly
        traceback.print_exc()
        sys.exit(2)


if __name__ == "__main__":
    main()
