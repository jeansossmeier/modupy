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
import asyncio
import importlib
import io
import json
import logging
import os
import re
import shlex
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import tomllib
import traceback
from collections import defaultdict
from collections.abc import Coroutine, Iterator
from contextlib import contextmanager, redirect_stdout
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, NoReturn, TypeVar
from uuid import UUID

# typer is an optional dependency — only loaded when the CLI is invoked.
try:
    import typer
except ImportError:
    print(
        "modulith CLI requires the 'cli' extra. Install with:\n  pip install 'modupy[cli]'",
        file=sys.stderr,
    )
    sys.exit(1)

from ._bootstrap_failure import (
    _is_modulith_module,
    _traceback_frames,
    _with_sqlalchemy_errors,
    bootstrap_failure,
)
from .builtin import outbox, verifier
from .builtin.discovery import _describe_import_error
from .config import (
    ConfigurationError,
    _broker_url_in_secret,
    _find_pyproject,
    _read_pyproject_bytes,
    _redact_broker_url,
    _redact_urls,
    _refuse_misread_url,
    _rendered_url,
    load_configuration,
)
from .discovery import _detect_from_pyproject_name, _project_package_dir
from .doctor import _is_access_denied, _is_missing_table, unimported_listeners
from .manifest import get_manifest
from .runtime import Runtime, _inspection_bootstrap, _runtime
from .types import EventPublication, Violation, ViolationSeverity

app = typer.Typer(
    name="modulith",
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


def _bootstrap_or_exit(*, inspection: bool = False) -> Runtime:
    """Bootstrap the runtime, converting config errors into a clean exit.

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
    installed, as ``add module`` finds it. ``src/`` goes last on ``sys.path``,
    so an installed copy still wins.
    """
    pkg = None
    if not _runtime._bootstrapped:
        try:
            resolved = load_configuration(**_runtime._config_overrides)
            pkg = resolved.package or _detect_from_pyproject_name()
            pyproject = _find_pyproject()
        except ConfigurationError as exc:
            typer.echo(f"error: {exc}", err=True)
            raise typer.Exit(code=1) from None
        if resolved.package is None:
            if pkg is None:
                typer.echo(
                    f"error: no pyproject.toml in {Path.cwd()} or above. Run this from your "
                    "project folder, or start a project with `modulith init myapp`."
                    if pyproject is None
                    else "error: could not determine the application package. Set "
                    "[tool.modulith].package or [project].name in pyproject.toml, "
                    "or the MODULITH_PACKAGE environment variable.",
                    err=True,
                )
                raise typer.Exit(code=1)
            _runtime.configure(package=pkg)
        if pkg is not None and pyproject is not None:
            src = pyproject.parent / "src"
            found = _project_package_dir(pyproject.parent, pkg)
            if found is not None and src in found.parents and str(src) not in sys.path:
                sys.path.append(str(src))
    token = _inspection_bootstrap.set(inspection)
    try:
        return _ensure_bootstrapped_or_exit()
    except SystemExit as exc:
        typer.echo(f"error: {_exited_on_import(exc, pkg)}", err=True)
        raise typer.Exit(code=1) from None
    finally:
        _inspection_bootstrap.reset(token)


def _exited_on_import(exc: SystemExit, package: str | None) -> str:
    """The message for a ``sys.exit()`` in the code bootstrap imported, which
    would end the command with that call's code, 0 included, and no output."""
    return f"a module called sys.exit() when imported: {_describe_import_error(exc, package or '')}"


def _ensure_bootstrapped_or_exit() -> Runtime:
    """Bootstrap an already-configured runtime, exiting 1 on configuration errors.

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
        typer.echo(f"error: {message}", err=True)
        raise typer.Exit(code=1) from None
    return _runtime


def _run_against_database(coro: Coroutine[Any, Any, _T]) -> _T:
    """``asyncio.run`` for a command that reads or writes a broker or outbox
    store, exiting 1 when that store's server cannot be reached."""
    try:
        return asyncio.run(coro)
    except Exception as exc:
        failure = _store_failure(exc)
        if failure is None:
            raise
        typer.echo(f"error: {failure}", err=True)
        raise typer.Exit(code=1) from None


# Frames on the stack only while a connection is being opened: SQLAlchemy's
# pool runs the driver's connect and the dialect's first queries in __connect.
_CONNECTING_FRAMES = frozenset(
    {
        ("sqlalchemy.pool.base", "__connect"),
        ("redis.asyncio.connection", "connect"),
        ("redis.asyncio.connection", "make_connection"),
    }
)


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


def _runs_application_code(frames: list[tuple[str, str]]) -> bool:
    """Whether the application's code ran: a listener SQLAlchemy dispatched
    belongs to none of ``_CONNECTING_PACKAGES``, as when the application's
    ``connect`` listener runs SQL that fails in the driver, or the innermost
    frame outside the standard library does, as when its ``connect`` or
    ``do_connect`` listener raises, however SQLAlchemy calls it. A refused
    connection raises in the driver, even through a package that wraps the
    driver's connect function, as instrumentation libraries do."""
    dispatching = False
    for module, _ in frames:
        package = module.partition(".")[0]
        if package in sys.stdlib_module_names:
            continue
        if module.startswith("sqlalchemy.event."):
            dispatching = True
        # SQLAlchemy may wrap a listener in a helper of its own (once=True).
        elif not module.startswith("sqlalchemy.util."):
            if dispatching and package not in _CONNECTING_PACKAGES:
                return True
            dispatching = False
    for module, _ in reversed(frames):
        package = module.partition(".")[0]
        if package not in sys.stdlib_module_names:
            return package not in _CONNECTING_PACKAGES
    return False


_SQLITE_LOCKED_HINT = (
    "Another process holds its write lock past the busy wait; retry once it is done, "
    "or stop that process."
)


def _store_failure(exc: Exception) -> str | None:
    """One line for a store whose tables were never created, may not be read by
    the configured user, or whose server could not be reached, or None for any
    other error, such as a modulith bug, whose traceback stays.

    Reaching the server means opening a connection, so only an error raised
    by a library while one is being opened counts: a refused or failed
    connect, a URL query option the driver rejects (asyncpg raises
    TypeError), or a failure in the dialect's first queries. An error raised
    in the application's own code, such as a ``connect`` or ``do_connect``
    listener SQLAlchemy runs, is the application's.
    A SQLite lock held past the busy wait is an operational condition too.
    """
    from .adapters.db_broker import _is_sqlite_locked

    # SQLAlchemy appends the statement and a link on lines of their own.
    message = _redact_urls(str(exc)).partition("\n")[0]
    detail = f"{type(exc).__name__}: {message}"
    if _is_missing_table(exc):
        return (
            f"the database is missing a table: {detail}. Create the tables with "
            "`modulith migrate` (pass --url when this is not the outbox_url database)."
        )
    if _is_access_denied(exc):
        return (
            f"the database refused access: {detail}. Grant the configured user access "
            "to the tables `modulith migrate` created."
        )
    # The SHM broker's store raises sqlite3's own error, the others SQLAlchemy's.
    if (isinstance(exc, sqlite3.OperationalError) and "is locked" in str(exc)) or (
        isinstance(exc, _with_sqlalchemy_errors()) and _is_sqlite_locked(exc)
    ):
        return f"the database is locked: {detail}. {_SQLITE_LOCKED_HINT}"
    frames = _traceback_frames(exc)
    connecting = next((i for i, frame in enumerate(frames) if frame in _CONNECTING_FRAMES), None)
    if (
        connecting is None
        or _is_modulith_module(frames[-1][0])
        or _runs_application_code(frames[connecting:])
    ):
        return None
    modules = [module for module, _ in frames]
    if (
        isinstance(exc, TypeError)
        and "'sslmode'" in str(exc)
        and any("asyncpg" in m for m in modules)
    ):
        detail += " (asyncpg takes ssl=require in the URL, not sslmode=require)"
    server = "Redis" if any(m.startswith("redis.") for m in modules) else "the database"
    return f"could not reach {server}: {detail}"


def _package_from_app_module(app_module: str) -> str:
    """Infer the root package from ``package.module:app`` CLI syntax."""
    module_path = app_module.partition(":")[0]
    return module_path.split(".", 1)[0]


def _configure_process_runtime(app_module: str) -> str:
    """Apply process-topology CLI intent before bootstrapping; return the package.

    The package comes from explicit configuration when present; otherwise it
    is derived from ``app_module``. When both exist and disagree, warn loudly:
    the process topology runs the *configured* package's modules and never
    reads ``app_module`` again, so silence here would launch a different app's
    workers on a typo'd argument.
    """
    try:
        resolved = load_configuration(topology="processes")
    except ConfigurationError as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from None

    implied = _package_from_app_module(app_module)
    overrides: dict[str, Any] = {"topology": "processes"}
    if resolved.package is None:
        if not implied:
            typer.echo(
                f"error: invalid app module {app_module!r}: expected 'package.module:app'",
                err=True,
            )
            raise typer.Exit(code=1)
        overrides["package"] = implied
    elif implied and implied != resolved.package:
        typer.echo(
            f"warning: app module {app_module!r} implies package {implied!r}, but the "
            f"configured package is {resolved.package!r} — the process topology runs "
            "the configured package's modules and ignores the app-module argument",
            err=True,
        )
    _runtime.configure(**overrides)
    return resolved.package or implied


@contextmanager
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
    package: str, *, app_module: str, log_level: str, verify_warn: bool, isolate: str | None
) -> tuple[list[str], dict[str, list[str]]]:
    """Bootstrap the application in a subprocess and return its module names,
    with the modules that consume each event type (see ``modulith._inspect``).

    The supervisor never imports an application module (see
    ``modulith._inspect``), so the import-time checks that used to fail its own
    bootstrap run in this child, before any worker starts. The child's stderr
    is relayed line by line as it arrives, so a slow import shows its progress
    and a failure keeps its message. It gets this process's ``sys.path``,
    which is how it finds the package the CLI made importable. It ends with
    this process, on SIGTERM too. A failed
    bootstrap exits with the child's code, and a child that exits 0 without
    its report, as after ``sys.exit()`` in a module's import code, with 1.
    """
    env = {**os.environ, "PYTHONPATH": os.pathsep.join(entry for entry in sys.path if entry)}
    with _unwinding_on_sigterm(), tempfile.TemporaryDirectory() as scratch:
        out = Path(scratch) / "modules.json"
        command = [
            sys.executable,
            "-m",
            "modulith._inspect",
            package,
            log_level,
            "1" if verify_warn else "0",
            isolate or "",
            app_module,
            str(out),
        ]
        child = subprocess.Popen(
            command, stdin=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True, env=env
        )
        try:
            assert child.stderr is not None  # stderr=PIPE
            for line in child.stderr:
                typer.echo(line, err=True, nl=False)
            code = child.wait()
        finally:
            if child.poll() is None:
                child.kill()
                child.wait()
        if code != 0:
            if code < 0:
                typer.echo(
                    f"error: inspecting package {package!r} died with signal {-code}",
                    err=True,
                )
            raise typer.Exit(code=code if code > 0 else 1)
        if not out.exists():
            typer.echo(
                f"error: inspecting package {package!r} exited 0 before it reported its "
                "modules: does a module call sys.exit() when imported?",
                err=True,
            )
            raise typer.Exit(code=1)
        report = json.loads(out.read_text(encoding="utf-8"))
    return report["modules"], report["consumers"]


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


def _exec_uvicorn(argv: list[str]) -> None:
    """Replace this process with uvicorn, mapping launch failure to exit 1.

    ``os.execvp`` only returns by raising. A missing uvicorn binary
    (FileNotFoundError) — or any other OSError launching it — is an
    environment/user error per the documented exit-code scheme, so it must
    surface as an actionable message with exit 1, never the raw traceback +
    exit 2 reserved for internal bugs.
    """
    _prefer_sibling_uvicorn()
    try:
        os.execvp("uvicorn", argv)
    except OSError as exc:
        typer.echo(
            f"error: could not launch 'uvicorn' ({exc}). Install it in this "
            "environment — e.g. `pip install uvicorn` or `pip install "
            "'modupy[fastapi]'` — or run your ASGI server directly.",
            err=True,
        )
        raise typer.Exit(code=1) from None


_TOPOLOGIES = ("single", "processes")

_T = TypeVar("_T")


def _validate_topology(topology: str) -> None:
    """Reject anything outside the two supported topologies.

    Anything unrecognized exits 1: routing it to the process-per-module
    supervisor would silently launch the wrong architecture on a typo.
    """
    if topology not in _TOPOLOGIES:
        typer.echo(
            f"error: invalid --topology {topology!r}: expected 'single' or 'processes'",
            err=True,
        )
        raise typer.Exit(code=1)


def _validate_ports(port: int, worker_port_base: int | None) -> None:
    """Exit 1 unless ``--port`` is a TCP port or 0 (any free port, which
    uvicorn logs) and ``--worker-port-base``, when given, a TCP port."""
    for flag, value, lowest in (("--port", port, 0), ("--worker-port-base", worker_port_base, 1)):
        if value is not None and not lowest <= value <= 65535:
            typer.echo(f"error: {flag} must be from {lowest} to 65535, got {value}", err=True)
            raise typer.Exit(code=1)


def _warn_process_only_flags(flags: dict[str, object]) -> None:
    """Warn about each flag set that only the process topology reads."""
    for flag, value in flags.items():
        if value is not None:
            typer.echo(f"warning: {flag} is ignored outside --topology processes", err=True)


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
        typer.echo(
            f"error: invalid --log-level {log_level!r}: expected one of {', '.join(_LOG_LEVELS)}",
            err=True,
        )
        raise typer.Exit(code=1)
    logging.basicConfig(format="%(levelname)s:  %(message)s")
    # basicConfig is a no-op once the root logger has a handler, so set the
    # level separately: otherwise the flag silently does nothing whenever
    # something configured logging before this command ran.
    logging.getLogger().setLevel(level.upper())
    return level


def _validate_app_module(app_module: str) -> None:
    """Reject empty app-module arguments with a clean CLI error."""
    if not app_module.strip():
        typer.echo(
            f"error: invalid app module {app_module!r}: expected 'package.module:app'",
            err=True,
        )
        raise typer.Exit(code=1)


@contextmanager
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


def _configured_topology() -> str:
    """The configured topology, exiting 1 on an invalid configuration."""
    try:
        with _modulith_errors_only():
            return load_configuration().topology
    except ConfigurationError as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from None


def _check_single_process_launch(app_module: str, host: str, port: int) -> None:
    """Exit 1 for what uvicorn reports without a way out: an app argument with
    no attribute, on which its reloader waits for ever, and a busy port."""
    from .supervisor import _port_in_use_error, _proxy_port_in_use

    module, _, attribute = app_module.partition(":")
    if not module or not attribute:
        example = f"{_package_from_app_module(app_module) or 'package'}.main:app"
        typer.echo(
            f"error: invalid app module {app_module!r}: expected 'package.module:app', "
            f"such as {example!r}",
            err=True,
        )
        raise typer.Exit(code=1)
    if _proxy_port_in_use(host, port):
        typer.echo(f"error: {_port_in_use_error(port)}", err=True)
        raise typer.Exit(code=1)


def _app_dir_from_below(app_module: str) -> str | None:
    """The folder of the pyproject.toml above when the app is there and not in
    the working directory, the only place uvicorn looks."""
    pyproject = _find_pyproject()
    top = _package_from_app_module(app_module)

    def holds_app(folder: Path) -> bool:
        return (folder / top).is_dir() or (folder / f"{top}.py").is_file()

    if pyproject is None or holds_app(Path.cwd()) or not holds_app(pyproject.parent):
        return None
    return str(pyproject.parent)


_DURATION_RE = re.compile(r"^(\d+)([dhms])$")
_DURATION_UNIT = {"d": "days", "h": "hours", "m": "minutes", "s": "seconds"}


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
        return timedelta(**{unit: amount})
    except OverflowError:
        # A syntactically-valid but astronomically-large count overflows the C
        # int backing timedelta. OverflowError is not a ValueError, so re-raise
        # as one to honor this function's clean-CLI-error contract.
        raise ValueError(f"duration {text!r} is too large") from None


def _print_violations(violations: list[Violation]) -> None:
    """Print violations grouped by module, mirroring Spring Modulith's report."""
    if not violations:
        typer.echo("✓ no boundary violations")
        return

    by_module: dict[str, list[Violation]] = defaultdict(list)
    for v in violations:
        by_module[v.module].append(v)

    for module in sorted(by_module):
        typer.echo(f"\n{module}:")
        for v in by_module[module]:
            severity = v.severity.value.upper()
            location = f"  ({v.location})" if v.location else ""
            typer.echo(f"  [{severity}] {v.rule}: {v.message}{location}")

    errors = sum(1 for v in violations if v.severity is ViolationSeverity.ERROR)
    warnings = len(violations) - errors
    typer.echo(f"\n{errors} error(s), {warnings} warning(s)")


def _write_baseline_or_exit(baseline: Path, violations: list[Violation]) -> None:
    """Record the current violation set as the accepted ratchet baseline.

    A --baseline path in a nonexistent directory (or otherwise unwritable)
    is a user error per the documented exit codes — exit 1 with guidance,
    never the raw traceback + exit 2 reserved for internal bugs.
    """
    try:
        verifier.write_baseline(baseline, violations)
    except OSError as exc:
        typer.echo(
            f"error: could not write baseline file {baseline} ({exc}). "
            "Create the directory or pass a writable --baseline path.",
            err=True,
        )
        raise typer.Exit(code=1) from None
    typer.echo(f"baseline updated: {len(violations)} violation(s) recorded in {baseline}")


def _collect_violations(rt: Runtime) -> list[Violation]:
    """Aggregate every boundary rule: plugin verify hooks + cycle detection."""
    return verifier.collect_violations(rt.modules, rt.plugin_manager)


def _warn_if_no_modules(rt: Runtime) -> None:
    """Warn on stderr that a check found no module to inspect.

    Every rule passes vacuously over zero modules, so a clean verdict would
    otherwise read as a real one.
    """
    if rt.modules:
        return
    cfg = rt.config
    assert cfg is not None  # bootstrapped
    if not cfg.auto_discover:
        reason = (
            "auto_discover is off; set [tool.modulith].auto_discover = true "
            "or MODULITH_AUTO_DISCOVER=1"
        )
    else:
        reason = "modules are its subpackages, not single-file or _private ones"
    typer.echo(
        f"warning: no modules discovered under {cfg.package!r} ({reason}) — "
        "the boundary checks had nothing to inspect",
        err=True,
    )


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
        typer.echo(
            f"  [{v.severity.value.upper()}] {v.module}: {v.rule}: {v.message}{location}",
            err=True,
        )


def _echo_dev_verify_warnings(app_module: str) -> None:
    """Best-effort boundary check at ``modulith dev`` startup.

    Implements SPEC §3.2's "warnings in dev, hard checks via `modulith
    verify` in CI": bootstrap the runtime (deriving the package from
    ``app_module`` when nothing is configured), print the discovered module
    list, and echo any boundary violations as warnings, with the listeners in
    files nothing imports. Never fatal — a dev server must start even when
    the project is half-configured, so every failure here downgrades to a note
    on stderr. A module that fails to import is named with its error and line;
    its traceback is left to the server, which imports it again.
    """
    added_package = False
    discovery_logger = logging.getLogger("modulith.discovery")
    previous_level = discovery_logger.level
    discovery_logger.setLevel(logging.CRITICAL)
    try:
        added_package = _configure_dev_package(app_module)
        _runtime.ensure_bootstrapped()
        modules = _runtime.modules
        violations = _collect_violations(_runtime)
        unimported = unimported_listeners(_runtime)
    except (Exception, SystemExit) as exc:  # dev-time signal only — never block the server
        reason = str(exc)
        if isinstance(exc, SystemExit):
            reason = _exited_on_import(exc, _package_from_app_module(app_module))
        if added_package:
            # Leave the (un-bootstrapped) runtime as we found it.
            _runtime._config_overrides.pop("package", None)
        typer.echo(f"modulith: boundary check skipped ({reason})", err=True)
        return
    finally:
        discovery_logger.setLevel(previous_level)
    names = ", ".join(sorted(m.name for m in modules)) or "(none discovered)"
    typer.echo(f"modulith: discovered modules: {names}")
    _echo_violation_warnings(violations)
    for line in unimported:
        typer.echo(f"modulith: {line}", err=True)


def _configure_dev_package(app_module: str) -> bool:
    """Name a package for the dev warn-pass when configuration doesn't.

    Returns True when this call added the override, so a failed bootstrap
    can remove it again and leave the runtime exactly as it was.
    """
    if _runtime._bootstrapped:
        return False
    resolved = load_configuration(**_runtime._config_overrides)
    if resolved.package is not None:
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
    configured = cfg.outbox if cfg is not None else "memory"
    if configured == "memory":
        cause = (
            "the default 'memory' outbox persists nothing, so there is nothing "
            "to inspect — set [tool.modulith].outbox to a durable adapter "
            "(e.g. 'postgres')"
        )
    else:
        cause = f"[tool.modulith].outbox is {configured!r} but no store is bound in this process"
    if cfg is not None and not cfg.auto_discover:
        remedy = (
            "auto_discover is off, so bootstrap itself imports none of your modules "
            "and binds no store here. Either run the command with auto_discover on "
            "(env MODULITH_AUTO_DISCOVER=true) and outbox_url set (env "
            "MODULITH_OUTBOX_URL), and bootstrap binds the store from outbox_url, "
            "or bind the store from an entry-point plugin's import, which bootstrap "
            "loads in every process."
        )
    else:
        remedy = (
            "Set [tool.modulith].outbox_url (env MODULITH_OUTBOX_URL) to the "
            "outbox database's async SQLAlchemy URL and bootstrap binds a store in "
            "every process, this one included. Otherwise a store is bound only by "
            "calling modulith.builtin.outbox.configure(store=..., serializer=...) — "
            "and the outbox commands run in their own process, seeing only what "
            "bootstrap imports, so that call has to run at module import time "
            "rather than solely in an ASGI lifespan/startup hook."
        )
    typer.echo(f"no outbox store: {cause}. {remedy}", err=True)
    raise typer.Exit(code=1)


def _run_outbox_command(coro: Coroutine[Any, Any, _T]) -> _T:
    """``asyncio.run`` for an outbox command, closing the engine built from
    ``outbox_url`` on the same loop, where its pooled connections were opened."""

    async def run() -> _T:
        try:
            return await coro
        finally:
            await outbox.shutdown()

    return _run_against_database(run())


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
        typer.echo(f"invalid --workers JSON: {exc}", err=True)
        raise typer.Exit(code=1) from None
    if not isinstance(parsed, dict):
        typer.echo(
            'invalid --workers JSON: expected an object like {"reports": 4}, '
            f"got {type(parsed).__name__}",
            err=True,
        )
        raise typer.Exit(code=1)
    for module_name, count in parsed.items():
        if type(count) is not int or count <= 0:
            typer.echo(
                "invalid --workers JSON: workers must map module names to "
                f"positive integer counts; got {module_name!r}: {count!r}",
                err=True,
            )
            raise typer.Exit(code=1)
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
    except Exception:
        logger.warning("could not read the %s broker's subscribed groups", scheme, exc_info=True)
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
) -> None:
    """Spin up the process topology: the workers + the supervisor and proxy.

    Inspects the application in a subprocess (``_inspect_application``) that
    discovers its modules and runs the checks that need them imported, then
    derives a ``WorkerSpec`` per worker (honoring ``--workers`` counts,
    ``--isolate`` and ``own_process``) and runs the supervisor and reverse
    proxy on ``(host, port)``. This process itself imports no application
    module. Blocks until a shutdown signal arrives. With ``verify_warn``
    (``modulith dev``), the subprocess echoes boundary violations as non-fatal
    warnings.

    ``log_level`` is both this process's root log level (already installed by
    the caller) and the level forwarded to every worker subprocess, so one
    flag governs the whole deployment's verbosity.
    """
    from .supervisor import derive_specs_from_config, run_supervised

    # Argument validation precedes environment preconditions (bootstrap).
    workers_map: dict[str, Any] | None = None
    if workers_json:
        workers_map = _parse_workers_json(workers_json)

    # _configure_process_runtime already resolved the configuration and
    # guaranteed a package (explicit, or derived from app_module), so the
    # package-detection probe in _bootstrap_or_exit would re-read pyproject
    # and re-sweep the environment only to reach the same answer.
    with _modulith_errors_only():
        package = _configure_process_runtime(app_module)
        names, consumers = _inspect_application(
            package,
            app_module=app_module,
            log_level=log_level,
            verify_warn=verify_warn,
            isolate=isolate,
        )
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
    worker_env: dict[str, str] = {"UVICORN_LOG_LEVEL": log_level}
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
                "SHM broker state_dir is not set: the SQLite store %s lives in the "
                "default state directory, which is keyed on the package's install "
                "path, so a redeploy to a different path (a new release directory, "
                "venv or checkout) opens an empty store and strands undelivered events "
                "in the old one. Production deploys must set "
                "[tool.modulith.broker_options].state_dir or MODULITH_BROKER_STATE_DIR, "
                "or an absolute sqlite_path.",
                sqlite_path,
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
        "consumers": consumers,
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

    try:
        specs = derive_specs_from_config(config)
    except ConfigurationError as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from None
    if not specs:
        typer.echo("no modules discovered to run", err=True)
        raise typer.Exit(code=1)

    layout = ", ".join(f"{s.module_name}:{s.port}" for s in specs)
    typer.echo(
        f"modulith → process topology: {len(specs)} worker(s) [{layout}], "
        f"reverse proxy on http://{host}:{port}"
    )
    from ._worker import consumer_group

    # Every discovered module counts, including ones --isolate leaves out of
    # this run (see _derived_consumer_groups).
    derived = {consumer_group(name) for name in names}

    async def supervise() -> None:
        await _warn_about_retired_groups(rt, cfg.broker, derived)
        await run_supervised(
            specs,
            host,
            port,
            actuator_mode=cfg.actuator_mode,
            production=cfg.production,
            liveness_timeout=cfg.worker_liveness_timeout_seconds,
        )

    try:
        asyncio.run(supervise())
    except ConfigurationError as exc:
        # Configuration resolved inside run_supervised (actuator mode, proxy
        # tunables) is user error like any other: the documented contract is a
        # one-line message and exit 1, never the exit-2 traceback reserved for
        # internal bugs.
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from None


# ---------------------------------------------------------------------------
# modulith init — write a starter project
# ---------------------------------------------------------------------------


@app.command()
def init(
    name: str = typer.Argument(..., help="Package name"),
    directory: Path | None = typer.Argument(
        None,
        help="Project directory; may exist, as `.` does, but must not hold a "
        "pyproject.toml, NAME or tests (default: a new ./NAME)",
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
        None, "--ci", help="Write a CI workflow running verify, pytest and ruff: github."
    ),
) -> None:
    """Write a runnable starter project into a new ./NAME, or into DIRECTORY.

    The project is the quickstart example under your package name: three
    modules that talk through two events, a FastAPI app and its tests, with no
    database or broker to set up; `--empty` leaves the modules out. It gets a
    .gitignore and the modupy skill in .claude/skills and .agents/skills,
    each kept as it is when it exists already. `modulith init myapp .` starts
    it in the current directory, such as a fresh repository. Nothing is
    overwritten.
    Exit codes: 0 on success, 1 when NAME cannot be the package name, a path
    the project needs already exists, or `--install` fails.
    """
    from ._skill import NAME as SKILL
    from ._skill import _is_installed, install_skill
    from ._starter import requirements, write_starter

    if ci not in (None, "github"):
        typer.echo(f"error: --ci {ci!r} is not supported; the only choice is 'github'", err=True)
        raise typer.Exit(code=1)
    through_uv = "UV" in os.environ  # set by `uv run` and `uvx`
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
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from None
    try:
        written = write_starter(
            name, root, existing_ok=directory is not None, empty=empty, github_ci=ci == "github"
        )
    except FileExistsError as exc:
        taken = Path(os.path.relpath(exc.filename or exc.args[0]))
        typer.echo(f"error: {taken} already exists; init never overwrites it", err=True)
        if taken.name == "pyproject.toml":
            command = "uvx --from 'modupy[cli]' modulith" if through_uv else "modulith"
            typer.echo(
                "init starts a new project, and that folder already is one. Start the new "
                f"one outside it: `{command} init NAME{' --install' if through_uv else ''}`. "
                "Or use modupy in the project that is there: set package under "
                "[tool.modulith] to its package, then run "
                f"`{'uv run ' if through_uv else ''}modulith add module NAME`.",
                err=True,
            )
        raise typer.Exit(code=1) from None
    except (OSError, ValueError) as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from None
    typer.echo(f"created {name} ({len(written)} file(s)):")
    for rel in written:
        typer.echo(f"  {rel}")
    if ".gitignore" not in written:
        typer.echo("kept the existing .gitignore; have it ignore .venv/ and .modulith-schemas.json")
    for skills_dir in kept:
        where = os.path.relpath(skills_dir / SKILL)
        typer.echo(
            f"kept the existing modupy skill in {where}; `modulith skill install` updates it"
        )
    try:
        new = [skills_dir for skills_dir in skills_dirs if skills_dir not in kept]
        for target, _ in install_skill(new) if new else []:
            typer.echo(f"installed the modupy skill in {os.path.relpath(target)}")
    except OSError as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from None
    cd = (
        []
        if root.resolve() == Path.cwd().resolve()
        else [shlex.join(["cd", os.path.relpath(root)])]
    )
    if install:
        run, steps = _install_starter(root, requirements(), cd)
    elif through_uv:
        run, steps = "uv run ", [_UV_SYNC]
    else:
        run, steps = "", [shlex.join(["pip", "install", *requirements()])]
    steps = [
        *cd,
        *steps,
        f"{run}pytest",
        f"{run}modulith dev {name}.main:app",
        "  then open http://127.0.0.1:8000/docs",
        f"{run}modulith add module NAME  # a new module with its routes and a test",
    ]
    if not skill:
        steps.append(f"{run}modulith skill install  # teaches AI coding assistants modupy")
    typer.echo("next:\n" + "".join(f"  {step}\n" for step in steps), nl=False)


_UV_SYNC = "uv sync --extra test"


def _install_starter(root: Path, requirements: list[str], cd: list[str]) -> tuple[str, list[str]]:
    """Create ``root/.venv`` holding the project's dependencies.

    Uses ``uv sync`` when uv is on PATH, else the venv module and pip. Returns
    the prefix that runs a tool in the environment (``uv run ``) and the step
    that activates it, for the printed next steps. A failing command exits 1
    and prints ``cd``, the step into ``root``, and the commands left to run;
    the project files stay.
    """
    if shutil.which("uv"):
        commands, run, steps = [_UV_SYNC.split()], "uv run ", []
    else:
        scripts = root / ".venv" / ("Scripts" if os.name == "nt" else "bin")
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
        except (OSError, subprocess.CalledProcessError) as exc:
            left = [*cd, *(shlex.join(rest) for rest in commands[index:])]
            typer.echo(
                f"error: {str(exc).rstrip('.')}; the project is written, so install its "
                "dependencies yourself:\n" + "".join(f"  {step}\n" for step in left),
                err=True,
                nl=False,
            )
            raise typer.Exit(code=1) from None
    return run, steps


# ---------------------------------------------------------------------------
# modulith add — add code to a project
# ---------------------------------------------------------------------------

add_app = typer.Typer(help="Add code to a modupy project.")
app.add_typer(add_app, name="add")


@add_app.command("module")
def add_module(name: str = typer.Argument(..., help="Module name")) -> None:
    """Add a module with a router and its test, and mount the router in main.py.

    Writes NAME/__init__.py and NAME/api.py in the application package, and
    tests/test_NAME.py, then mounts the router at /NAME in the package's
    main.py when it builds `app = FastAPI(...)`. Imports no application code,
    and overwrites nothing. Exit codes:
    0 on success, also when main.py could not be changed (the lines to add are
    printed), 1 when there is no project or package, NAME cannot be a module
    name, or a path the module needs already exists.
    """
    from ._starter import mount_lines, write_module

    pyproject = _find_pyproject()
    if pyproject is None:
        typer.echo(
            "error: no pyproject.toml here or above; start a project with `modulith init`",
            err=True,
        )
        raise typer.Exit(code=1)
    try:
        resolved = load_configuration()
    except ConfigurationError as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from None
    package = resolved.package or _detect_from_pyproject_name()
    if package is None:
        typer.echo(
            "error: could not determine the application package. Set "
            "[tool.modulith].package or [project].name in pyproject.toml.",
            err=True,
        )
        raise typer.Exit(code=1)
    try:
        written, main = write_module(
            pyproject.parent, package, name, contracts=resolved.contracts_module
        )
    except FileExistsError as exc:
        taken = os.path.relpath(exc.filename or exc.args[0])
        typer.echo(f"error: {taken} already exists; add never overwrites it", err=True)
        raise typer.Exit(code=1) from None
    except (OSError, ValueError) as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from None
    typer.echo(f"created module {name}:")
    for rel in written:
        typer.echo(f"  {rel}")
    if main is not None:
        typer.echo(f"mounted its router at /{name} in {main}")
    else:
        typer.echo(
            "warning: no main.py in the package that could be changed builds "
            "`app = FastAPI(...)` at top level, so the router is not mounted; add these "
            "lines where your app is built:\n"
            + "".join(f"  {line}\n" for line in mount_lines(package, name)),
            err=True,
            nl=False,
        )
    run = "uv run " if (pyproject.parent / "uv.lock").is_file() else ""
    typer.echo(f"next:\n  {run}pytest\n  {run}modulith verify")


# ---------------------------------------------------------------------------
# modulith skill — the Agent Skill that teaches AI coding assistants modupy
# ---------------------------------------------------------------------------

skill_app = typer.Typer(help="The modupy skill for AI coding assistants.")
app.add_typer(skill_app, name="skill")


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
    replaces the skill with this version's. Imports no application code. Exit
    codes: 0 on success, 1 when a `modupy` that is not this skill is in the way;
    nothing is written then.
    """
    from ._skill import install_skill

    if user and dirs:
        typer.echo("error: --user and --dir are mutually exclusive", err=True)
        raise typer.Exit(code=1)
    if not dirs:
        pyproject = None if user else _find_pyproject()
        root = Path.home() if user else pyproject.parent if pyproject else Path.cwd()
        dirs = [root / ".claude" / "skills", root / ".agents" / "skills"]
    try:
        written = install_skill(dirs)
    except OSError as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from None
    for target, updated in written:
        typer.echo(f"{'updated' if updated else 'installed'} {target}")


# ---------------------------------------------------------------------------
# modulith dev — like uvicorn --reload but with the modulith banner
# ---------------------------------------------------------------------------


@app.command()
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
    host: str = typer.Option("127.0.0.1"),
    port: int = typer.Option(8000),
    log_level: str = typer.Option(
        "info", help="debug | info | warning | error | critical (applies to workers too)"
    ),
    worker_port_base: int | None = typer.Option(
        None,
        help=r"First worker port under --topology processes (default: \[tool.modulith] "
        "worker_port_base, else 9001); replicas take the following ports",
    ),
) -> None:
    """Run the application in development mode.

    Startup runs the boundary verifier and echoes violations as *non-fatal*
    warnings — the dev-time signal promised by SPEC §3.2 (`modulith verify`
    remains the hard CI gate). The single-process path execs uvicorn
    (optionally with `--reload`), so the dev experience is identical to
    running uvicorn directly. The process-per-module path (`--topology
    processes`) runs the supervisor + reverse proxy: one worker subprocess
    per module behind a routing proxy on `(host, port)`. `--isolate
    MODULE` also selects this path but restricts it to MODULE only — every
    other discovered module is not started, and its routes 404 through the
    proxy. The process topology does not reload: restart it to run your edits.

    `--log-level` sets this process's root log level and is passed on to
    uvicorn (and, under the process topology, to every worker subprocess), so
    the whole deployment's verbosity comes from one flag.

    Exit codes: 0 on a clean launch (dev-time verifier warnings never fail
    the command), 1 on invalid arguments or configuration errors, 2 on
    unexpected internal errors.
    """
    _validate_ports(port, worker_port_base)
    if topology is None:
        topology = _configured_topology()
    _validate_topology(topology)
    _validate_app_module(app_module)
    level = _configure_cli_logging(log_level)
    if topology == "processes" or isolate is not None:
        os.environ.pop("MODULITH_DEV_WARN_ONLY", None)
        if reload:
            typer.echo(
                "modulith dev: the process topology does not reload on file changes; "
                "restart it to run your edits",
                err=True,
            )
        _run_process_topology(
            app_module=app_module,
            workers_json=None,
            isolate=isolate,
            host=host,
            port=port,
            log_level=level,
            verify_warn=True,
            worker_port_base=worker_port_base,
        )
        return

    _warn_process_only_flags({"--worker-port-base": worker_port_base})
    _check_single_process_launch(app_module, host, port)
    # Keep the marker across uvicorn's reload child for single-process dev.
    os.environ["MODULITH_DEV_WARN_ONLY"] = "1"
    # The exec'd app resolves its own configuration; without this a
    # pyproject `topology = "processes"` would override the launcher's choice.
    os.environ["MODULITH_TOPOLOGY"] = "single"
    _echo_dev_verify_warnings(app_module)
    argv = ["uvicorn", app_module, "--host", host, "--port", str(port), "--log-level", level]
    app_dir = _app_dir_from_below(app_module)
    if app_dir is not None:
        argv += ["--app-dir", app_dir]
    if reload:
        argv.append("--reload")
        if app_dir is not None:
            argv += ["--reload-dir", app_dir]
    typer.echo(
        f"modulith dev → {app_module} on http://{host}:{port} (reload={'on' if reload else 'off'})"
    )
    _exec_uvicorn(argv)


# ---------------------------------------------------------------------------
# modulith run — production mode (no reload)
# ---------------------------------------------------------------------------


@app.command()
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
    host: str = typer.Option("0.0.0.0"),
    port: int = typer.Option(8000),
    log_level: str = typer.Option(
        "info", help="debug | info | warning | error | critical (applies to workers too)"
    ),
    worker_port_base: int | None = typer.Option(
        None,
        help=r"First worker port under --topology processes (default: \[tool.modulith] "
        "worker_port_base, else 9001); replicas take the following ports",
    ),
) -> None:
    r"""Run the application in production mode.

    Like `dev` minus reload (and minus the dev-time verifier warnings).
    Per-module worker counts (`--workers`) apply to the process-per-module
    topology: each module's worker count comes from the JSON map (with a
    `default` fallback). Passing `--workers` replaces the pyproject
    \[tool.modulith.workers] table entirely — a full override, not a
    per-module patch. Each key must name a discovered module (or be
    `default`); an unknown name exits 1 listing the valid ones. The
    single-process path execs a plain uvicorn; it still rejects invalid
    `--workers` JSON, and warns that `--workers` and `--worker-port-base`
    are ignored.

    `--log-level` sets this process's root log level and is passed on to
    uvicorn (and, under the process topology, to every worker subprocess), so
    the whole deployment's verbosity comes from one flag.

    Exit codes: 0 on a clean launch, 1 on invalid arguments or configuration
    errors, 2 on unexpected internal errors.
    """
    _validate_ports(port, worker_port_base)
    if topology is None:
        topology = _configured_topology()
    _validate_topology(topology)
    _validate_app_module(app_module)
    level = _configure_cli_logging(log_level)
    os.environ.pop("MODULITH_DEV_WARN_ONLY", None)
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

    if workers:
        _parse_workers_json(workers)
    _warn_process_only_flags({"--workers": workers, "--worker-port-base": worker_port_base})
    _check_single_process_launch(app_module, host, port)
    # As in dev: the exec'd app must run the topology this launcher chose.
    os.environ["MODULITH_TOPOLOGY"] = "single"
    argv = ["uvicorn", app_module, "--host", host, "--port", str(port), "--log-level", level]
    app_dir = _app_dir_from_below(app_module)
    if app_dir is not None:
        argv += ["--app-dir", app_dir]
    typer.echo(f"modulith run → {app_module} on http://{host}:{port}")
    _exec_uvicorn(argv)


# ---------------------------------------------------------------------------
# modulith verify — boundary checks for CI
# ---------------------------------------------------------------------------


@app.command()
def verify(
    mode: str = typer.Option(
        "strict", help="strict | ratchet (report only violations beyond the baseline)"
    ),
    baseline: Path = typer.Option(
        Path(".modulith-baseline.json"),
        help="File of accepted violations: read by ratchet, written by --update-baseline.",
    ),
    update_baseline: bool = typer.Option(
        False, "--update-baseline", help="Record every current violation as accepted and exit 0."
    ),
    fail_on_warnings: bool = typer.Option(
        False,
        "--fail-on-warnings",
        help="Also exit 1 when WARNING-severity violations are reported.",
    ),
) -> None:
    """Run boundary verification.

    Exit code 0 when no ERROR-severity violations are reported (strict) or
    none are new relative to the baseline (ratchet) — WARNING-severity
    violations are printed but pass unless `--fail-on-warnings` is set.
    Exit code 1 on violations or invalid usage; 2 on unexpected internal
    errors. Designed to drop into CI as a single line. `--update-baseline`
    records the current violation set as the accepted baseline and exits 0.
    When no module is discovered it warns on stderr that nothing was inspected.
    """
    # Argument validation precedes bootstrap: a typo'd mode would otherwise
    # fall through to strict semantics, ignoring the baseline.
    if mode not in ("strict", "ratchet"):
        typer.echo(f"error: invalid --mode {mode!r}: expected 'strict' or 'ratchet'", err=True)
        raise typer.Exit(code=1)

    rt = _bootstrap_or_exit(inspection=True)
    _warn_if_no_modules(rt)
    violations = _collect_violations(rt)

    if update_baseline:
        _write_baseline_or_exit(baseline, violations)
        return

    if mode == "ratchet":
        try:
            grandfathered = verifier.load_baseline(baseline)
        except ConfigurationError as exc:
            # A corrupt/schema-mismatched baseline is a user error: surface
            # load_baseline's actionable message (it names the path and the
            # regeneration command) and exit 1 — never the raw traceback +
            # exit 2 reserved for internal bugs.
            typer.echo(f"error: {exc}", err=True)
            raise typer.Exit(code=1) from None
        reported = verifier.filter_against_baseline(violations, grandfathered)
    else:
        reported = violations

    _print_violations(reported)

    if any(v.severity is ViolationSeverity.ERROR for v in reported):
        raise typer.Exit(code=1)
    if fail_on_warnings and reported:
        raise typer.Exit(code=1)


# ---------------------------------------------------------------------------
# modulith docs — generate architecture documentation
# ---------------------------------------------------------------------------


@app.command()
def docs(
    output_dir: Path = typer.Option(
        Path("docs/modulith"),
        "--output-dir",
        "--output",
        help="Directory to write the diagrams and canvases into.",
    ),
) -> None:
    """Generate Mermaid diagrams and module canvases.

    Exit codes: 0 on success, 1 on configuration errors (e.g. a discovery
    hook produced duplicate or unsafe module names — see the built-in docs
    generator's validation), 2 on unexpected internal errors.
    """
    rt = _bootstrap_or_exit(inspection=True)
    modules = rt.modules
    pm = rt.plugin_manager

    produced: list[str] = []
    try:
        for result in pm.hook.modulith_render_documentation(
            modules=modules, output_dir=str(output_dir)
        ):
            produced.extend(result)
    except ConfigurationError as exc:
        # The built-in generator validates module names (duplicates, unsafe
        # path segments) and raises ConfigurationError with an actionable
        # message: a user/config error per the documented exit codes, not
        # the exit-2 traceback reserved for internal bugs.
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from None
    except OSError as exc:
        # An --output-dir that collides with an existing file, or is
        # otherwise unwritable (permissions, read-only filesystem), is a
        # user/filesystem error per the documented exit codes — exit 1 with
        # guidance, never the raw traceback + exit 2 reserved for internal
        # bugs.
        typer.echo(
            f"error: could not write documentation to {output_dir} ({exc}). "
            "Pass a writable --output-dir that is not an existing file.",
            err=True,
        )
        raise typer.Exit(code=1) from None

    if not produced:
        typer.echo("no documentation artifacts produced")
        return
    typer.echo(f"generated {len(produced)} file(s) in {output_dir}:")
    for name in produced:
        typer.echo(f"  {name}")


# ---------------------------------------------------------------------------
# modulith extract — scaffold a standalone service from one module
# ---------------------------------------------------------------------------


@app.command()
def extract(
    module: str = typer.Argument(..., help="Module to extract into its own service"),
    output: Path | None = typer.Option(
        None,
        "--output",
        help="Directory to write the extracted service (default: <module>-service)",
    ),
    force: bool = typer.Option(
        False,
        "--force",
        help=(
            "Extract despite boundary violations, shared tables or imports of other "
            "modules; never overrides the import check"
        ),
    ),
) -> None:
    """Scaffold a standalone service (pyproject, Dockerfile, README) from one module.

    Copies the module, its contracts and the package-level helpers they
    import into --output and generates the files needed to run it as its own
    process via `modulith._worker:create_app`. Before publishing, imports
    the extracted module, its contracts module and its `_manifest` in a
    subprocess, so the service's third-party dependencies must be installed,
    and warns about third-party distributions that import loaded but the
    generated dependencies do not cover. Exit codes: 0 on success, 1 on an
    unknown module, boundary violations / shared tables / imports of other
    modules not overridden by --force, or (never overridable) an extracted
    module, contracts module or manifest that fails to import or loads code
    from the source tree outside the extracted service, an application package
    spread over several directories, or an existing/unsafe --output path. The
    first line printed is the source package directory, with a warning on
    stderr when it is an installed copy. A module-level import of another module therefore fails
    even with --force.
    """
    from .extract import (
        extraction_blockers,
        import_closure,
        installed_copy_location,
        refuse_split_package,
        write_extraction,
    )

    rt = _bootstrap_or_exit(inspection=True)
    known = {m.name for m in rt.modules}
    if module not in known:
        available = ", ".join(sorted(known)) if known else "(none discovered)"
        typer.echo(f"error: unknown module {module!r}. Available modules: {available}", err=True)
        raise typer.Exit(code=1)

    if output is None:
        output = Path(f"{module}-service")

    cfg = rt.config
    assert cfg is not None and cfg.package is not None  # guaranteed by _bootstrap_or_exit

    try:
        refuse_split_package(cfg.package)
    except ValueError as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from None
    package_dir = verifier._package_dir(cfg.package)
    if package_dir is None:
        typer.echo(f"error: could not resolve package directory for {cfg.package!r}", err=True)
        raise typer.Exit(code=1)
    typer.echo(f"source package: {package_dir}")
    library = installed_copy_location(package_dir)
    if library is not None:
        typer.echo(
            f"warning: {package_dir} lies in {library}, an installed copy; extract copies that "
            "installed version, not your working tree",
            err=True,
        )

    violations = _collect_violations(rt)
    blockers = extraction_blockers(rt, module, violations)

    target = next(m for m in rt.modules if m.name == module)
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
        typer.echo("Pass --force to extract anyway.", err=True)
        raise typer.Exit(code=1)

    helpers, _siblings = import_closure(rt, module)

    notes = blockers if (blockers and force) else []
    try:
        written = write_extraction(
            cfg=cfg,
            module=module,
            package_dir=package_dir,
            output=output,
            helpers=helpers,
            notes=notes,
        )
    except (OSError, ValueError) as exc:
        typer.echo(f"error: could not extract to {output}: {exc}", err=True)
        raise typer.Exit(code=1) from None
    typer.echo(f"extracted {module!r} to {output} ({len(written)} file(s)):")
    for name in written:
        typer.echo(f"  {name}")


# ---------------------------------------------------------------------------
# modulith audit — analyze an existing codebase
# ---------------------------------------------------------------------------


def _exit_output_exists(output: Path) -> NoReturn:
    typer.echo(
        f"error: {output} already exists; pass --force to overwrite it or --output to "
        "write it elsewhere.",
        err=True,
    )
    raise typer.Exit(code=1)


def _write_output(output: Path, text: str, *, force: bool, what: str) -> None:
    """Write a generated ``--output`` file, replacing an existing one only with ``force``.

    Callers check ``output.is_file()`` before their slow work; the exclusive
    create here closes the window between that check and the write. An
    existing non-file (a device such as /dev/null) holds nothing to lose and
    still opens for writing.
    """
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
        typer.echo(
            f"error: could not write {what} to {output} ({exc}). "
            "Create the directory or pass a writable --output path.",
            err=True,
        )
        raise typer.Exit(code=1) from None


@app.command()
def audit(
    path: Path | None = typer.Argument(
        None,
        help="Directory whose subdirectories are the module candidates "
        r"(default: the package \[tool.modulith] names, else the application package "
        "under the current directory)",
    ),
    output: Path = typer.Option(Path("MIGRATION.md"), help="File to write the report to."),
    force: bool = typer.Option(False, "--force", help="Overwrite an existing --output file"),
) -> None:
    """Analyze an existing codebase for modulith readiness.

    Non-destructive — only reads files (parsed via `ast`, never imported).
    Produces a Markdown report with the proposed module structure, the
    cross-module imports that would become violations, shared tables that
    need ownership decisions, and a 0-100 readiness score. Exits 1 without
    writing when the --output file (default MIGRATION.md) already exists,
    unless --force is passed.
    """
    from .audit import audit_codebase, find_audit_root, render_report, single_module_warning

    if path is not None and not path.exists():
        typer.echo(f"path does not exist: {path}", err=True)
        raise typer.Exit(code=1)
    if path is not None and not path.is_dir():
        typer.echo(f"not a directory: {path} (pass the directory to audit)", err=True)
        raise typer.Exit(code=1)
    # is_file, not exists: a directory is not overwritable and a device such as
    # /dev/null (a way to discard the report) holds nothing to lose.
    if output.is_file() and not force:
        _exit_output_exists(output)

    try:
        cfg = load_configuration()
        pyproject = _find_pyproject()
    except ConfigurationError as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from None

    configured = (
        _project_package_dir(pyproject.parent if pyproject else Path.cwd(), cfg.package)
        if path is None and cfg.package
        else None
    )
    root = configured or path or find_audit_root(Path("."))
    result = audit_codebase(
        root,
        contracts_module=cfg.contracts_module,
        package=cfg.package if configured else None,
    )
    report = render_report(result)
    _write_output(output, report, force=force, what="audit report")
    typer.echo(f"audited {result.audited_root}")
    warning = single_module_warning(result)
    if warning is not None:
        typer.echo(f"warning: {warning}", err=True)
    if result.score_applicable:
        typer.echo(f"readiness score: {result.readiness_score}/100")
    else:
        typer.echo("readiness score: n/a (no module boundaries to score; see the warning)")
    typer.echo(
        f"{len(result.cross_module_imports)} cross-module import pattern(s), "
        f"{len(result.shared_tables)} shared table(s)"
    )
    typer.echo(f"wrote audit report to {output}")


# ---------------------------------------------------------------------------
# modulith k8s-manifest — Kubernetes Deployment/Service/Ingress generator
# ---------------------------------------------------------------------------


@app.command("k8s-manifest")
def k8s_manifest(
    output: Path = typer.Option(Path("modulith-k8s.yaml"), help="Output path, or '-' for stdout"),
    image: str | None = typer.Option(None, help="Container image (default: '<package>:latest')"),
    namespace: str | None = typer.Option(None, help="Kubernetes namespace for every object"),
    port: int = typer.Option(8000, help="Container port every worker listens on"),
    host: str | None = typer.Option(None, help="Ingress host"),
    force: bool = typer.Option(False, "--force", help="Overwrite an existing --output file"),
) -> None:
    """Generate Kubernetes Deployment/Service/Ingress manifests.

    One Deployment + Service per module discovered in the process-per-module
    topology, plus a single Ingress fanning out `/<module>` paths to each
    module's Service. The broker connection URL is never embedded in the
    manifest, nor needed to generate it — see the generated header comment for
    the `kubectl create secret` commands to run once per cluster/namespace.
    Exits 1 without writing when the --output file already exists, unless
    --force is passed.
    """
    from . import k8s

    to_stdout = str(output) == "-"
    if not to_stdout and output.is_file() and not force:
        _exit_output_exists(output)
    url_in_secret = _broker_url_in_secret.set(True)
    try:
        load_configuration(topology="processes")
    except ConfigurationError as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from None
    finally:
        _broker_url_in_secret.reset(url_in_secret)
    # Off once checked: the database broker refuses production without a URL
    # too, and the manifest does not carry the setting.
    _runtime.configure(topology="processes", production=False)
    # An import that prints must not land in the manifest on stdout.
    with redirect_stdout(sys.stderr):
        rt = _bootstrap_or_exit()
    cfg = rt.config
    assert cfg is not None  # ensure_bootstrapped guarantees this

    from .supervisor import derive_specs_from_config

    specs = derive_specs_from_config(
        {
            "package": cfg.package,
            "workers": dict(cfg.workers),
            "contracts_module": cfg.contracts_module,
        }
    )
    if not specs:
        typer.echo("no modules discovered", err=True)
        raise typer.Exit(code=1)

    resolved_image = image or f"{k8s.k8s_name(cfg.package or '')}:latest"
    try:
        manifest = k8s.render_manifests(
            cfg, specs, image=resolved_image, port=port, namespace=namespace, host=host
        )
    except ConfigurationError as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from None

    if to_stdout:
        typer.echo(manifest, nl=False)
        return

    _write_output(output, manifest, force=force, what="manifest")
    typer.echo(f"wrote {len(specs)} module manifest(s) to {output}")


# ---------------------------------------------------------------------------
# modulith doctor — operational health check
# ---------------------------------------------------------------------------


@app.command()
def doctor(
    baseline: Path = typer.Option(
        Path(".modulith-baseline.json"),
        help="Ratchet baseline file that boundary health compares violations against.",
    ),
    log_level: str | None = typer.Option(
        None,
        help="debug | info | warning | error | critical (debug logs a failing check's traceback)",
    ),
) -> None:
    """Report architectural and operational health.

    Runs nine checks — boundary health, process-split readiness, schema
    drift, outbox health, listener registration, the SHM notifier, actuator
    token, single-host broker, and redis retention — and prints a report.
    Boundary health reads the baseline file `verify --baseline` writes.
    Exits 1 if any check reports an error, so it doubles as a CI gate
    (warnings are reported but pass); 2 on unexpected internal errors.
    A check that raises reports its error and where it was raised;
    `--log-level debug` also logs its traceback.
    """
    from .doctor import render_report, run_doctor

    if log_level is not None:
        _configure_cli_logging(log_level)
    _warn_if_no_modules(_bootstrap_or_exit(inspection=True))
    report = run_doctor(baseline)
    typer.echo(render_report(report))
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
    except (OSError, tomllib.TOMLDecodeError):
        return None
    version = data.get("project", {}).get("version")
    return str(version) if version else None


def _holds_openapi_document(path: Path) -> bool:
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError, RecursionError):
        return False
    return isinstance(document, dict) and "openapi" in document


@app.command()
def openapi(
    output: Path = typer.Option(
        Path("openapi.json"), help="Where to write the merged spec, or '-' for stdout"
    ),
    title: str | None = typer.Option(None, help="Spec title (default: the app package name)"),
    api_version: str | None = typer.Option(
        None, help=r"Spec version (default: \[project].version, else 0.0.0)"
    ),
    force: bool = typer.Option(
        False, "--force", help="Overwrite an --output file that holds no OpenAPI document"
    ),
) -> None:
    """Aggregate every module's OpenAPI document into one build-time spec.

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

    to_stdout = str(output) == "-"
    if not to_stdout and output.is_file() and not force:
        force = _holds_openapi_document(output)
        if not force:
            _exit_output_exists(output)

    try:
        from fastapi.openapi.models import OpenAPI as FastAPIOpenAPI
    except ImportError as exc:
        typer.echo(
            "error: OpenAPI generation requires FastAPI. "
            "Install it with: pip install 'modupy[fastapi]' "
            f"({exc})",
            err=True,
        )
        raise typer.Exit(code=1) from None

    docs: dict[str, dict[str, Any]] = {}
    skipped: list[str] = []
    # An import that prints must not land in the document on stdout.
    with redirect_stdout(sys.stderr):
        rt = _bootstrap_or_exit()
        cfg = rt.config
        assert cfg is not None  # ensure_bootstrapped guarantees this
        for info in sorted(rt.modules, key=lambda m: m.name):
            if info.name == cfg.contracts_module:
                continue
            module = importlib.import_module(info.package)
            doc = openapi_module.build_module_openapi(info.name, module)
            if doc is None:
                skipped.append(info.name)
                continue
            docs[info.name] = doc

    if not docs:
        typer.echo("error: no module exposes a router — nothing to document", err=True)
        raise typer.Exit(code=1)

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
        typer.echo(f"error: could not merge OpenAPI documents: {exc}", err=True)
        raise typer.Exit(code=1) from None

    text = json.dumps(merged, indent=2) + "\n"
    if to_stdout:
        typer.echo(text, nl=False)
    else:
        _write_output(output, text, force=force, what="OpenAPI document")
        typer.echo(f"wrote OpenAPI for {len(docs)} module(s) to {output}")
    if skipped:
        typer.echo(f"skipped (no router): {', '.join(skipped)}", err=to_stdout)


# ---------------------------------------------------------------------------
# modulith outbox — operational commands for the transactional outbox
# ---------------------------------------------------------------------------

outbox_app = typer.Typer(help="Outbox operational commands.")
app.add_typer(outbox_app, name="outbox")


# ---------------------------------------------------------------------------
# modulith broker — operational commands for the cross-process broker
# ---------------------------------------------------------------------------

broker_app = typer.Typer(help="Broker operational commands.")
app.add_typer(broker_app, name="broker")


def _exit_unless_local_store_exists(outcome: str = "nothing was removed") -> None:
    """Exit 1 when the SQLite file a broker command would act on does not exist.

    Bootstrapping the shm broker, or the database broker without a URL,
    creates its state directory and SQLite file, so the check has to run
    first, from configuration alone. A database broker with a URL is not
    checked here: its command reports a missing schema without creating one.
    """
    try:
        resolved = load_configuration(**_runtime._config_overrides)
        package = resolved.package or _detect_from_pyproject_name()
    except ConfigurationError:
        return  # _bootstrap_or_exit reports it
    if resolved.broker not in ("shm", "database"):
        return
    options = dict(resolved.broker_options or {})
    try:
        if resolved.broker == "shm":
            from .adapters.shm_broker import shm_store_path

            path: Path | None = shm_store_path(package, options)
            hint = "state_dir or MODULITH_BROKER_STATE_DIR"
        else:
            from .adapters.db_broker import embedded_database_path

            path = embedded_database_path(package, options)
            hint = "url or MODULITH_BROKER_URL, or state_dir or MODULITH_BROKER_STATE_DIR"
    except ConfigurationError:
        return
    if path is None or path.is_file():
        return
    typer.echo(
        f"error: no {resolved.broker} broker store at {path}; {outcome}. Run this with "
        f"the service's broker configuration ({hint}).",
        err=True,
    )
    raise typer.Exit(code=1)


def _store_location(broker: Any, scheme: str) -> str:
    """Where a broker command says its store is; a database URL has its secrets masked."""
    location: str = broker.store_location
    return _redact_broker_url(location) if scheme == "database" else location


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
    _runtime.configure(topology="processes")
    _exit_unless_local_store_exists()
    rt = _bootstrap_or_exit()
    cfg = rt.config
    assert cfg is not None
    broker = _group_ledger_broker(rt, cfg.broker)
    if broker is None:
        typer.echo(
            f"error: broker {cfg.broker!r} keeps no per-group subscription ledger; "
            f"drop-group applies to {' and '.join(_GROUP_LEDGER_BROKERS)}",
            err=True,
        )
        raise typer.Exit(code=1)
    targets = list(target) if target else None
    derived = _derived_consumer_groups(cfg.package, cfg.contracts_module)
    scope = f"group {group!r}" if targets is None else f"targets {targets!r} of group {group!r}"

    async def drop() -> tuple[int, int]:
        # One event loop for every call: the database broker binds its engine
        # to the loop that first used it.
        store = _store_location(broker, cfg.broker)
        typer.echo(f"{cfg.broker} broker store: {store}")
        if cfg.broker == "database" and not await broker.has_schema():
            typer.echo(
                f"error: no database broker tables at {store}; "
                "nothing was removed. Run this with the service's broker configuration.",
                err=True,
            )
            raise typer.Exit(code=1)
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
            typer.echo(
                f"error: {group!r} belongs to a module of the current deployment or a "
                f"consumer served it in the last {_LIVE_GROUP_WINDOW_S // 3600} h. Dropping "
                f"it {queued}, and {workers}. Pass --force to drop it anyway.",
                err=True,
            )
            raise typer.Exit(code=1)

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

    subscriptions, deliveries = _run_against_database(drop())
    if not subscriptions and not deliveries:
        typer.echo(
            f"error: {scope} has no subscription or undelivered work in the "
            f"{cfg.broker} broker's store; nothing was removed",
            err=True,
        )
        raise typer.Exit(code=1)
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


@broker_app.command("dead-letter")
def broker_dead_letter(
    retry_all: bool = typer.Option(
        False, "--retry-all", help="Resubmit every dead-lettered message."
    ),
    list_dead: bool = typer.Option(False, "--list", help="List dead-lettered messages (default)."),
) -> None:
    """List dead-lettered broker deliveries for inspection, or resubmit them all.

    Listing is the default; `--list` makes it explicit and is refused with
    `--retry-all`. A resubmitted delivery reaches only the consumer group
    whose delivery died. Supported by the database, shm and redis-streams
    brokers. On redis-streams, `--retry-all` resubmits a target only when
    its stream has one consumer group, and only while the entries its
    consumers have not read and acknowledged, re-adds included, stay at most
    half of max_stream_len, at most 1000 and, where Redis must copy them to
    count them, at most 4 MiB. It exits 1 naming any target it
    left entries of: run it again once the consumers have caught up. New events
    fill the rest of the stream before a trim reaches those entries; a larger
    burst still trims them, as for any backlog. Run it with the workers'
    MODULITH_STREAM_MAXLEN. A broker that does not answer in time ends it with
    exit 1.
    """
    # The flag conflict is an argument error: report it before any environment check.
    if retry_all and list_dead:
        typer.echo("--list and --retry-all are mutually exclusive", err=True)
        raise typer.Exit(code=1)

    _runtime.configure(topology="processes")
    _exit_unless_local_store_exists("nothing was listed or resubmitted")
    rt = _bootstrap_or_exit()
    cfg = rt.config
    assert cfg is not None
    broker = _dead_letter_broker(rt, cfg.broker)
    if broker is None:
        typer.echo(
            f"error: broker {cfg.broker!r} does not support dead-letter inspection", err=True
        )
        raise typer.Exit(code=1)

    async def run() -> int | list[Any]:
        # One event loop for every call: the database broker binds its engine
        # to the loop that first used it.
        if cfg.broker == "database" and not await broker.has_schema():
            typer.echo(
                f"error: no database broker tables at {_store_location(broker, cfg.broker)}; "
                "nothing was listed or resubmitted. Run this with the service's "
                "broker configuration.",
                err=True,
            )
            raise typer.Exit(code=1)
        if retry_all:
            from .adapters._dead_letter import DeadLetterRetryRefused

            try:
                return int(await broker.retry_dead_letters())
            except DeadLetterRetryRefused as exc:
                typer.echo(f"error: {exc}", err=True)
                raise typer.Exit(code=1) from exc
        dead: list[Any] = []
        after = None
        while True:
            page = await broker.list_dead_letters(after=after, limit=_DEAD_LETTER_PAGE_SIZE)
            dead.extend(page)
            if len(page) < _DEAD_LETTER_PAGE_SIZE:
                return dead
            after = page[-1].cursor

    try:
        outcome = _run_against_database(run())
    except Exception as exc:
        # Matched by name: redis.exceptions.TimeoutError is no builtin TimeoutError.
        if type(exc).__name__ != "TimeoutError":
            raise
        done = (
            " Some may have been resubmitted: list them to see what is left." if retry_all else ""
        )
        typer.echo(
            f"error: the broker did not answer in time ({_redact_urls(str(exc))}).{done}",
            err=True,
        )
        raise typer.Exit(code=1) from exc
    if isinstance(outcome, int):
        typer.echo(f"resubmitted {outcome} dead-lettered message(s)")
        return
    if not outcome:
        typer.echo("no dead-lettered messages")
        return
    typer.echo(f"{len(outcome)} dead-lettered message(s):")
    for entry in outcome:
        typer.echo(
            f"  {entry.id}  {entry.event_type}  target={entry.target}  "
            f"group={entry.consumer_group}  attempts={entry.attempts}  "
            f"last_error={entry.last_error}"
        )


@outbox_app.command("status")
def outbox_status() -> None:
    """Show outbox counts: incomplete, completed, dead-lettered.

    With the built-in store and auto_discover on, it also counts the
    incomplete publications whose listener no module registers as it is
    imported (renamed or removed), per listener: a process-per-module worker
    never delivers, charges or dead-letters them. The command never runs the
    app's lifespan, so a listener registered there is counted too, although
    the app delivers its rows.
    """
    _bootstrap_or_exit()
    _require_outbox_store()

    async def counts() -> tuple[dict[str, int], dict[str, int] | None]:
        return await outbox.status(), await outbox.unknown_listeners()

    totals, unknown = _run_outbox_command(counts())
    typer.echo(f"incomplete:    {totals['incomplete']}")
    typer.echo(f"completed:     {totals['completed']}")
    typer.echo(f"dead-lettered: {totals['dead_lettered']}")
    if unknown is not None:
        typer.echo(f"no listener:   {sum(unknown.values())}")
        for listener_id, count in sorted(unknown.items()):
            typer.echo(f"  {listener_id}: {count}")
        if unknown:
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

    Exit code 1 when the attempt fails (the error is printed), or when the id
    is not a UUID, names no retryable publication (unknown, or already
    complete), or names one left to its holder — success is only reported for
    ids that were actually delivered.
    """
    # Argument validation precedes environment preconditions.
    try:
        pub_id = UUID(publication_id)
    except ValueError:
        typer.echo(f"invalid publication id {publication_id!r}: expected a UUID", err=True)
        raise typer.Exit(code=1) from None
    _bootstrap_or_exit()
    _require_outbox_store()
    outcome, last_error = _run_outbox_command(outbox._force_retry(pub_id))
    if outcome == "not_found":
        typer.echo(
            f"publication {pub_id} not found (or already complete) — nothing was retried",
            err=True,
        )
        raise typer.Exit(code=1)
    if outcome == "held":
        typer.echo(
            f"publication {pub_id} is held by another dispatcher, or its broker's store is "
            "full — left to its holder or the next sweep, nothing was retried",
            err=True,
        )
        raise typer.Exit(code=1)
    if outcome == "failed":
        typer.echo(f"publication {pub_id} was not delivered: {last_error}", err=True)
        raise typer.Exit(code=1)
    typer.echo(f"delivered publication {pub_id}")


@outbox_app.command("purge")
def outbox_purge(
    older_than: str = typer.Option("30d", help="e.g. 7d, 24h, 30m"),
) -> None:
    """Delete completed publications older than threshold."""
    # Argument validation precedes environment preconditions, as in verify.
    try:
        threshold = _parse_duration(older_than)
    except ValueError as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(code=1) from None
    # The store purges rows completed before now minus the threshold, a date
    # that must exist.
    if threshold > datetime.now(UTC) - datetime.min.replace(tzinfo=UTC):
        typer.echo(f"duration {older_than!r} is too large", err=True)
        raise typer.Exit(code=1)
    _bootstrap_or_exit()
    _require_outbox_store()
    deleted = _run_outbox_command(outbox.purge_completed(threshold))
    typer.echo(f"purged {deleted} completed publication(s) older than {older_than}")


async def _retry_all_and_drain() -> list[tuple[EventPublication, outbox.ForceRetryOutcome]]:
    """Resubmit every dead letter, then wait for the after-commit dispatches
    its listeners scheduled: they run on this loop, which ends with the command."""
    attempts = await outbox._retry_dead_lettered()
    waiter = getattr(outbox._store, "wait_for_dispatch", None)
    if waiter is not None:
        await waiter()
    return attempts


@outbox_app.command("dead-letter")
def outbox_dead_letter(
    retry_all: bool = typer.Option(
        False, "--retry-all", help="Resubmit every dead-lettered publication."
    ),
    list_dead: bool = typer.Option(
        False, "--list", help="List dead-lettered publications (default)."
    ),
) -> None:
    """List dead-lettered events for manual inspection, or resubmit them all.

    Listing is the default; `--list` makes it explicit. `--list` and
    `--retry-all` are mutually exclusive — passing both is an error rather
    than silently doing one. `--retry-all` counts the publications delivered
    and those that failed again, lists the latter, and exits 1 if there are
    any.
    """
    # Argument validation precedes environment preconditions: the flag
    # conflict must be reported even when no store is configured.
    if retry_all and list_dead:
        typer.echo("--list and --retry-all are mutually exclusive", err=True)
        raise typer.Exit(code=1)

    _bootstrap_or_exit()
    _require_outbox_store()

    if retry_all:
        attempts = _run_outbox_command(_retry_all_and_drain())
        typer.echo(f"resubmitted {len(attempts)} dead-lettered publication(s)")
        if not attempts:
            return
        failed = [pub for pub, outcome in attempts if outcome == "failed"]
        held = sum(outcome == "held" for _, outcome in attempts)
        typer.echo(f"delivered: {len(attempts) - len(failed) - held}")
        typer.echo(f"failed:    {len(failed)}")
        for pub in failed:
            typer.echo(
                f"  {pub.id}  {pub.event_type}  listener={pub.listener}  last_error={pub.last_error}"
            )
        if held:
            typer.echo(f"still pending, held by another dispatcher or a full broker store: {held}")
        if failed:
            raise typer.Exit(code=1)
        return

    dead = _run_outbox_command(outbox.list_dead_lettered())
    if not dead:
        typer.echo("no dead-lettered publications")
        return
    typer.echo(f"{len(dead)} dead-lettered publication(s):")
    for pub in dead:
        typer.echo(
            f"  {pub.id}  {pub.event_type}  listener={pub.listener}  "
            f"attempts={pub.attempt_count}  last_error={pub.last_error}"
        )


@outbox_app.command("failing")
def outbox_failing() -> None:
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
        typer.echo(f"{exc}: it cannot list failing publications", err=True)
        raise typer.Exit(code=1) from None
    if not failing:
        typer.echo("no failing publications")
        return
    typer.echo(f"{len(failing)} failing publication(s):")
    for pub in failing:
        due = outbox.next_retry_at(pub)
        typer.echo(
            f"  {pub.id}  {pub.event_type}  listener={pub.listener}  "
            f"attempts={pub.attempt_count}  last_error={pub.last_error}  "
            f"next_retry_at={due.isoformat(timespec='seconds') if due else 'now'}"
        )


# ---------------------------------------------------------------------------
# modulith info — show detected configuration
# ---------------------------------------------------------------------------


@app.command()
def info() -> None:
    """Print detected configuration, modules, and active plugins.

    Useful for debugging "why isn't my plugin loading" / "what package
    did modulith detect" questions.
    """
    rt = _bootstrap_or_exit()
    cfg = rt.config
    assert cfg is not None  # ensure_bootstrapped guarantees this
    modules = rt.modules
    pm = rt.plugin_manager
    registry = rt.broker_registry

    typer.echo("modulith")
    typer.echo(f"  package: {cfg.package}")
    typer.echo("")

    typer.echo(f"  modules ({len(modules)}):")
    if modules:
        for module in sorted(modules, key=lambda m: m.name):
            manifest = "manifest" if get_manifest(module.package) else "no manifest"
            typer.echo(f"    - {module.name}  ({module.package})  [{manifest}]")
    else:
        typer.echo("    (none discovered)")
    typer.echo("")

    typer.echo("  configuration:")
    typer.echo(f"    outbox:        {cfg.outbox}")
    typer.echo(f"    broker:        {cfg.broker}")
    typer.echo(f"    topology:      {cfg.topology}")
    typer.echo(f"    observability: {cfg.observability}")
    typer.echo(f"    production:    {cfg.production}")
    typer.echo("")

    plugins = sorted(name for name, _ in pm.list_name_plugin())
    typer.echo(f"  plugins ({len(plugins)}):")
    for name in plugins:
        typer.echo(f"    - {name}")
    typer.echo("")

    schemes = registry.schemes() if registry is not None else []
    typer.echo(f"  brokers: {', '.join(schemes) if schemes else '(none registered)'}")


# ---------------------------------------------------------------------------
# modulith migrate — the packaged outbox and broker schema migrations
# ---------------------------------------------------------------------------


_SYNC_DRIVER_SUFFIXES = (
    ("+asyncpg", "+psycopg"),
    ("+aiosqlite", ""),
    ("+aiomysql", "+pymysql"),
    ("+asyncmy", "+pymysql"),
)


# The sync drivers SQLAlchemy may import to migrate, and how to get a working one.
_MIGRATION_DRIVER_REMEDIES = {
    "psycopg": "Install 'modupy[postgres]'.",
    "psycopg2": "Write the URL as postgresql+psycopg:// and install 'modupy[postgres]'.",
    "pymysql": "Install 'modupy[database]'.",
    "MySQLdb": "Write the URL as mysql+pymysql:// and install 'modupy[database]'.",
}


def _migration_url(url: str) -> str:
    """Swap the async driver of an ``outbox_url`` for the sync one Alembic connects with."""
    scheme, separator, rest = url.partition("://")
    for async_suffix, sync_suffix in _SYNC_DRIVER_SUFFIXES:
        if scheme.endswith(async_suffix):
            scheme = scheme.removesuffix(async_suffix) + sync_suffix
    return f"{scheme}{separator}{rest}"


@app.command()
def migrate(
    revision: str = typer.Argument("head", help="Target revision"),
    url: str | None = typer.Option(
        None,
        "--url",
        help=r"SQLAlchemy URL to migrate (default: \[tool.modulith] outbox_url)",
    ),
    schema: str | None = typer.Option(None, "--schema", help="Target schema (PostgreSQL only)"),
) -> None:
    r"""Apply the packaged outbox and broker migrations.

    Reads configuration only and never bootstraps the application, so it runs
    before any table exists and under `strict_boundaries`. Without `--url`
    it migrates `\[tool.modulith] outbox_url` (env `MODULITH_OUTBOX_URL`),
    swapping its async driver for the sync one the migrations use. The chain
    creates the outbox tables and the `broker_` tables of the database broker.
    """
    try:
        from alembic import command
        from alembic.config import Config
        from alembic.util import CommandError
        from sqlalchemy.exc import SQLAlchemyError
    except ImportError:
        typer.echo(
            "error: modulith migrate needs Alembic and SQLAlchemy. Install "
            "'modupy[postgres]' or 'modupy[database]'.",
            err=True,
        )
        raise typer.Exit(code=1) from None

    try:
        _refuse_misread_url("--url", url)
        target = _migration_url(url or load_configuration().outbox_url or "")
    except ConfigurationError as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from None
    if not target:
        typer.echo(
            "error: no database URL to migrate. Pass --url <sqlalchemy url>, or set "
            "[tool.modulith] outbox_url (env MODULITH_OUTBOX_URL).",
            err=True,
        )
        raise typer.Exit(code=1)

    x_args = [f"url={target}"] + ([f"schema={schema}"] if schema else [])
    ini = Path(__file__).parent / "adapters" / "alembic.ini"
    printed = io.StringIO()
    config = Config(str(ini), stdout=printed, cmd_opts=argparse.Namespace(x=x_args))
    try:
        command.upgrade(config, revision)
        if revision not in ("head", "heads"):
            command.current(config)  # prints the revision the database is at
    # ImportError: the URL names a driver that is not installed; ValueError:
    # SQLAlchemy could not parse its port.
    except (CommandError, SQLAlchemyError, ConfigurationError, ImportError, ValueError) as exc:
        from .adapters.db_broker import _is_sqlite_locked

        # SQLAlchemy appends the statement and a link on lines of their own.
        detail = _redact_urls(str(exc)).partition("\n")[0]
        if _is_sqlite_locked(exc):
            detail = (
                f"the database is locked: {type(exc).__name__}: {detail}. {_SQLITE_LOCKED_HINT}"
            )
        remedy = _MIGRATION_DRIVER_REMEDIES.get(getattr(exc, "name", None) or "")
        if remedy:
            detail = f"{detail}. {remedy}"
        typer.echo(f"error: migration failed: {detail}", err=True)
        raise typer.Exit(code=1) from None
    # As the store line does: SQLAlchemy's own rendering percent-encodes the
    # user name, which the refusal above made it read as written.
    shown = _redact_broker_url(_rendered_url(target))
    reached = " ".join(printed.getvalue().split()[:1]) or revision
    # "+1" and "head-1" count steps, so only a name says where the database should be.
    if re.search("[+-]", revision) or reached.startswith(revision):
        typer.echo(f"migrated {shown} to {reached}")
    else:
        typer.echo(
            f"{shown} is at {reached}, past {revision}: nothing changed, because "
            "modulith migrate only upgrades"
        )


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
    # A pipe or a file gets the locale's encoding, cp1252 on Windows, which has
    # no check mark or arrow. stderr replaces such characters by itself.
    if isinstance(sys.stdout, io.TextIOWrapper):
        sys.stdout.reconfigure(errors="replace")
    try:
        _add_project_root_to_syspath()
        app()
    except ConfigurationError as exc:  # e.g. an untrusted ancestor pyproject.toml
        typer.echo(f"error: {exc}", err=True)
        sys.exit(1)
    except Exception:  # final safety net: internal bugs exit 2, distinctly
        traceback.print_exc()
        sys.exit(2)


if __name__ == "__main__":
    main()
