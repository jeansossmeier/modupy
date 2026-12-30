"""Bootstrap the application in a throwaway process and report its modules.

``modulith run`` and ``modulith dev`` under the process topology run this as a
subprocess (``python -m modulith._inspect``), so the supervisor, which outlives
every worker and serves the proxy that every request passes through, never
imports an application module. A module's import-time cost then stays out of
that process: memory, threads it starts, or a native crash, which matter most
for an ``own_process`` module that was given a process of its own for exactly
that reason.

The child does everything that needs the modules imported:

* the full bootstrap: discovery, plus the manifest and boundary checks that
  fail it;
* the dev-time boundary warnings;
* the configuration mistakes every worker would stop at, which fail it too;
* the report of which modules serve HTTP;
* which modules consume each event type (``_event_consumers``), from which the
  supervisor tells a worker hosting several modules what to send to the broker,
  and, when any does, the check that an adapter serves the configured broker;
* the warnings about what changes for the app the command names: what it sets up
  that no worker runs, the routes it leaves out that workers make public, the
  URLs that stop answering and the WebSocket routes the proxy does not forward.

It then writes ``{"modules": [sorted names], "consumers": {...}, "configured":
{...}}``, as JSON, to the file its last argument names, before it imports the app.
``consumers`` is null when a module did not import, and the workers then send every
event to the broker.
``configured`` holds the ``configure()`` values this process ended up with, the
application package's own included, which the supervisor needs and cannot see. A bootstrap failure
exits with the CLI's own message and code. The arguments are the package, the
log level, ``1`` to echo boundary warnings, ``1`` for a restart, which repeats
warnings only, the ``--isolate`` module (empty for none), the app the command
names and the output file.

``modulith k8s-manifest`` and ``modulith extract`` run the same workers without a
supervisor, so they run it with ``--app``, the package, the extracted module (empty
for all) and the app they found, for the last of these alone: what the app sets up
that no worker runs.

Importing the app runs code no worker runs, so it is bounded: an import still
going after ``_APP_CHECK_SECONDS`` (``_BUILD_CHECK_SECONDS`` with ``--app``) ends
the check. A check that cannot run, for that or any other reason, says so and what
to look at by hand. Whether it succeeds or fails, even by ``sys.exit()`` in a
module, the child exits without waiting for threads an import started.
"""

from __future__ import annotations

import ast
import functools
import importlib
import inspect
import json
import logging
import os
import sys
import textwrap
import threading
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, NamedTuple

if TYPE_CHECKING:
    from .builtin._source import SourceFile
    from .config import Configuration
    from .runtime import Runtime

logger = logging.getLogger(__name__)

# Every worker waits for this child, so the app import may delay them this long.
_APP_CHECK_SECONDS = 5.0
# Nothing waits for a command that writes files, and a build machine imports slowly.
_BUILD_CHECK_SECONDS = 30.0

# A warning names this many routes of a kind and counts the rest.
_MAX_LISTED = 10

_LAYOUT_RULES = "https://github.com/jeansossmeier/modupy#lay-out-your-project"


def _event_consumers(rt: Runtime, names: list[str]) -> dict[str, list[str]]:
    """The modules whose workers consume each fully-qualified event type.

    A listener registered outside any module import runs in whichever process
    publishes, so it counts for none. One registered by a file outside its
    owner's package, such as ``app/shared.py``, belongs to the module whose
    import first loaded that file, which can differ in each worker (see
    ``Runtime._owning_module_package``), so it counts for every module.
    """
    bus = rt.event_bus
    assert bus is not None  # bootstrapped
    consumers: dict[str, list[str]] = {}
    for event_type in bus.registered_event_types():
        modules: set[str] = set()
        for handler in bus.listeners_for(event_type):
            owner = rt._listener_owners.get(handler)
            if owner is None:
                continue
            home = rt._listener_home(handler)
            modules.update([owner.rpartition(".")[2]] if home == owner else names)
        if modules:
            consumers[f"{event_type.__module__}.{event_type.__qualname__}"] = sorted(modules)
    return consumers


def _discover_anyway(rt: Runtime, package: str) -> bool:
    """Import the modules of an application with ``auto_discover = false``.

    Everything this process reports needs them, and each worker imports its
    own. Runs after the bootstrap, whose manifest and ``strict_boundaries``
    checks such an application starts without. False when a module does not
    import: which modules listen to an event is then unknown.
    """
    from .builtin.discovery import _import_failures

    try:
        rt._modules = rt.plugin_manager.hook.modulith_discover_modules(app_package=package) or []
    except Exception as exc:
        logger.warning("the checks of %r's modules were skipped: %s", package, exc)
        return False
    return not _import_failures


def _named(obj: object) -> str:
    return str(getattr(obj, "__qualname__", obj))


def _listed(items: Iterable[str]) -> str:
    unique = list(dict.fromkeys(items))
    shown = ", ".join(unique[:_MAX_LISTED])
    more = len(unique) - _MAX_LISTED
    return f"{shown} and {more} more" if more > 0 else shown


class _Served(NamedTuple):
    """One route; ``method`` is empty for a mounted app that is not Starlette's."""

    method: str
    path: str
    endpoint: Any
    dependencies: tuple[Any, ...] = ()

    def __str__(self) -> str:
        return f"{self.method} {self.path}".strip()


def _unwrap_app(app: Any, wrappers: list[str] | None = None) -> Any:
    """Find the wrapped Starlette app or router without walking its HTTP routes."""
    from starlette.applications import Starlette
    from starlette.routing import Router

    seen: set[int] = set()
    while not isinstance(app, Starlette | Router):
        if id(app) in seen:
            return None
        seen.add(id(app))
        inner = getattr(app, "app", None)
        if inner is None:
            return None
        if wrappers is not None:
            wrappers.append(_named(type(app)))
        app = inner
    return app


@dataclass
class _Surface:
    """What an ASGI app serves and sets up, the apps mounted inside it included."""

    routes: list[_Served] = field(default_factory=list)
    apps: list[Any] = field(default_factory=list)
    wrappers: list[str] = field(default_factory=list)

    def add(self, app: Any, prefix: str = "") -> bool:
        """Survey ``app``, looking through ASGI middleware that keeps the app it
        wraps as ``.app``; False when there is no Starlette app or router inside."""
        from starlette.applications import Starlette

        app = _unwrap_app(app, self.wrappers)
        if app is None:
            return False
        docs: set[str | None] = set()
        if isinstance(app, Starlette):
            self.apps.append(app)
            urls = ("openapi_url", "docs_url", "redoc_url", "swagger_ui_oauth2_redirect_url")
            docs = {getattr(app, url, None) for url in urls}
        # A list first: walking a mount adds that app's own routes to self.routes.
        self.routes += list(self._walk(app.routes, prefix, docs, ()))
        return True

    def _walk(
        self, routes: Any, prefix: str, skipped: set[str | None], dependencies: tuple[Any, ...]
    ) -> Iterator[_Served]:
        from fastapi import routing
        from starlette.routing import Host, Mount, WebSocketRoute

        # Older FastAPI flattens included routes into app.routes.
        walk: Any = getattr(routing, "iter_route_contexts", iter)
        for route in walk(routes):
            original = getattr(route, "original_route", route)
            path = getattr(route, "path", None) or getattr(route, "frontend_prefix", "")
            if path in skipped:
                continue
            path = prefix + path
            deps = dependencies + tuple(d.dependency for d in getattr(route, "dependencies", ()))
            if isinstance(original, Mount | Host):
                if not self.add(route.app, path):
                    yield _Served("", f"{path}/*", route.app)
            elif hasattr(original, "routes"):  # the routes of one frontend() call
                yield from self._walk(original.routes, path, set(), deps)
            else:
                endpoint = getattr(route, "endpoint", None) or getattr(route, "app", None)
                methods = set(getattr(route, "methods", None) or [""])
                if isinstance(original, WebSocketRoute):
                    methods = {"WebSocket"}
                elif "GET" in methods:
                    methods.discard("HEAD")
                for method in sorted(methods):
                    yield _Served(method, path, endpoint, deps)


def _load_app(app_module: str) -> Any:
    """The object ``app_module`` names, or what it returns when it is a factory,
    which uvicorn also calls when it serves the same target in one process."""
    from uvicorn.importer import import_from_string

    return _resolve_factory(import_from_string(app_module))


def _is_cli(app: Any) -> bool:
    return any(cls.__module__.partition(".")[0] in ("typer", "click") for cls in type(app).__mro__)


def _resolve_factory(app: Any) -> Any:
    """Recognize wrapped zero-argument factories without dispatching a CLI."""
    function = app.func if isinstance(app, functools.partial) else app
    try:
        # Inspect the wrapped function, but bind and call the actual entry point
        # so partial arguments and decorators such as functools.cache still apply.
        wrapped = inspect.unwrap(function, stop=_is_cli)
        if not (inspect.isfunction(wrapped) or inspect.ismethod(wrapped)):
            return app
        if inspect.iscoroutinefunction(function) or inspect.iscoroutinefunction(wrapped):
            return app
        inspect.signature(app).bind()
    except (TypeError, ValueError):  # an ASGI function needs scope, receive and send
        return app
    return app()


def source_app(targets: list[str], *, explicit: bool) -> tuple[str, Any]:
    """Select the source app in the inspection child, never in the CLI process."""
    for target in targets:
        if explicit:
            app = _load_app(target)
        else:
            module = importlib.import_module(target.partition(":")[0])
            app = _resolve_factory(getattr(module, "app", None))
        if callable(app) and not _is_cli(app):
            return target, app
        if explicit:
            raise ValueError(f"{target} is not an ASGI application or factory")
    return "", None


def _origin(obj: Any) -> str:
    """The module that defines ``obj``, or the class of ``obj``."""
    return str(obj.__name__ if inspect.ismodule(obj) else getattr(obj, "__module__", None) or "")


def _startup_functions(app: Any) -> list[Any]:
    """What ``app`` runs when it starts, looking through the function that FastAPI wraps
    around the lifespan for each router the app includes."""
    found: list[Any] = []
    pending = [app.router.lifespan_context, *getattr(app.router, "on_startup", ())]
    while pending:
        function = inspect.unwrap(pending.pop())
        if isinstance(function, functools.partial):
            function = inspect.unwrap(function.func)
        if _origin(function).partition(".")[0] in ("fastapi", "starlette"):
            cells = getattr(function, "__closure__", None) or ()
            pending += [cell.cell_contents for cell in cells if callable(cell.cell_contents)]
        else:
            found.append(function)
    return found


def _startup_nodes(function: Any) -> Iterator[ast.AST]:
    """The startup body, excluding nested definitions, type-only code and teardown."""
    try:
        [definition] = ast.parse(textwrap.dedent(inspect.getsource(function))).body
    except (OSError, SyntaxError, TypeError, ValueError):
        return
    if isinstance(definition, ast.FunctionDef | ast.AsyncFunctionDef):
        yield from _running_nodes(definition.body)


def _running_nodes(body: list[ast.stmt]) -> Iterator[ast.AST]:
    """Code run by a startup hook or a module import, up to the first yield."""
    from .builtin._source import _load_truth, _static_truth, _type_checking_names

    type_checking = {"TYPE_CHECKING"}
    pending: list[ast.AST] = list(reversed(body))
    while pending:
        node = pending.pop()
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.Lambda):
            continue
        if isinstance(node, ast.Yield | ast.YieldFrom):
            break
        yield node
        if isinstance(node, ast.ImportFrom):
            type_checking.update(_type_checking_names(node))
        if isinstance(node, ast.If | ast.While):
            truth = _static_truth(node.test, type_checking)
            if truth is None:
                truth = _load_truth(node.test, {})  # __name__ == "__main__"
            if truth is not None:
                pending.extend(reversed(node.body if truth else node.orelse))
                continue
        pending.extend(reversed(list(ast.iter_child_nodes(node))))


def _startup_imports(function: Any) -> Iterator[str]:
    """Literal startup imports, without entering a lifespan or importing its dependencies."""
    package = getattr(function, "__globals__", {}).get("__package__") or ""
    yield from _literal_imports(_startup_nodes(function), package)


def _literal_imports(nodes: Iterable[ast.AST], package: str) -> Iterator[str]:
    from .builtin._source import _import_from_target

    for node in nodes:
        if isinstance(node, ast.Import):
            yield from (alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            base = _import_from_target(node, package)
            yield base
            loaded = sys.modules.get(base)
            for alias in node.names:
                if loaded is None or alias.name not in vars(loaded):
                    yield f"{base}.{alias.name}"


def _startup_files(app: Any, dotted: str) -> Iterator[SourceFile]:
    """Follow startup imports through application code without loading any of it."""
    from ._events import _and_parents
    from .builtin._source import SourceReader, _parse_source

    reader = SourceReader()
    application = dotted.rpartition(".")[0] + "."
    pending = [name for function in _startup_functions(app) for name in _startup_imports(function)]
    seen: set[str] = set()
    while pending:
        # Importing a submodule also runs each not-yet-loaded package initializer.
        for name in _and_parents(pending.pop()):
            if not name.startswith(application) or name in sys.modules or name in seen:
                break
            seen.add(name)
            if reader.source_path(name) is None:
                continue  # a name imported from a module need not be a module itself
            file = reader.initializer(name)
            if file.error:
                continue
            if name == dotted or name.startswith(f"{dotted}."):
                yield file
            nodes = _running_nodes(_parse_source(file.path).body)
            pending.extend(_literal_imports(nodes, file.package))


def startup_listeners(app: Any, dotted: str) -> Iterator[str]:
    """Bindings in listener files loaded only by this application's startup hooks."""
    if "starlette.applications" not in sys.modules:
        return  # listener-only applications need not have Starlette installed
    from starlette.applications import Starlette

    from ._events import _class, _is_listener

    app = _unwrap_app(app)
    if not isinstance(app, Starlette):
        return
    for file in _startup_files(app, dotted):
        for definition in filter(_is_listener, file.decorated):
            if ".<locals>." in definition.qualname:
                continue  # importing the file does not run nested functions
            handler = f"{file.module}.{definition.qualname}"
            if definition.parameter is None:
                raise ValueError(f"incomplete startup listener inventory for {handler}")
            event, _ = _class(definition.parameter, file)
            yield f"{handler} for {event}"


def _startup_calls(function: Any, application: set[str]) -> list[str]:
    """What ``function`` calls before its ``yield``, in the order of the source.

    Leaves out modupy's own functions, which a worker calls itself, the standard
    library's, such as a log line, and the methods of a local variable, whose value
    came from a call that is listed. A function that a library defines is listed itself.
    """
    if _origin(function).partition(".")[0] not in application:
        return [_named(function if hasattr(function, "__qualname__") else type(function))]
    try:
        names = {**function.__globals__, **inspect.getclosurevars(function).nonlocals}
    except (AttributeError, TypeError, ValueError):
        return []  # a lambda or a callable object
    nodes = list(_startup_nodes(function))
    imported: dict[str, str] = {}
    for node in nodes:
        if isinstance(node, ast.Import):
            imported |= {a.asname or a.name.partition(".")[0]: a.name for a in node.names}
        elif isinstance(node, ast.ImportFrom):
            module = "." * node.level + (node.module or "")
            imported |= {a.asname or a.name: module for a in node.names}
    calls = []
    for node in nodes:
        if not isinstance(node, ast.Call):
            continue
        root = node.func
        while isinstance(root, ast.Attribute):
            root = root.value
        if isinstance(root, ast.Name) and (root.id in imported or root.id in names):
            origin = imported[root.id] if root.id in imported else _origin(names[root.id])
            if origin.partition(".")[0] not in {"modulith", *sys.stdlib_module_names}:
                calls.append((node.lineno, node.col_offset, ast.unparse(node.func)))
    return [name for _, _, name in sorted(calls)]


def _warn_about_app_differences(
    app_module: str,
    package: str,
    names: list[str],
    started: list[str],
    cfg: Configuration,
    watchdog: threading.Timer,
) -> None:
    """Warn about what the process topology changes for ``app_module``'s app.

    A worker builds its own FastAPI app and mounts only each module's
    ``router`` (``modulith._worker.create_app``), so the app's middleware, its
    dependencies, its exception handlers and its ``configure()`` calls never
    take effect under the process topology, and the URLs are the routers' own.
    Neither does its lifespan, reported for what it does besides the bootstrap and
    the start of the outbox, which a worker does itself. ``watchdog`` starts when the
    app is imported; loading FastAPI, which every worker does, is not on its clock.
    """
    from fastapi import FastAPI

    from ._worker import module_router
    from .cli import _find_app, _find_module
    from .runtime import _runtime

    workers: dict[str, _Surface] = {}
    worker_startup: list[Any] = []
    for name in names:
        router = module_router(sys.modules.get(f"{package}.{name}"))
        if router is not None:
            # The routes as a worker mounts them.
            worker = FastAPI(openapi_url=None)
            worker.include_router(router, prefix=f"/{name}")
            workers[name] = _Surface()
            workers[name].add(worker)
            worker_startup += _startup_functions(worker)
    sockets = {
        name: [r.path for r in workers[name].routes if r.method == "WebSocket"]
        for name in started
        if name in workers
    }
    if any(sockets.values()):
        logger.warning(
            "WebSocket routes answer 403 under the process topology, whose proxy "
            "forwards HTTP only:\n%s\n"
            "Use server-sent events, or serve the application in one process "
            "(--topology single).",
            "\n".join(f"  {name}: {_listed(paths)}" for name, paths in sockets.items() if paths),
        )
    main, _, name = app_module.partition(":")
    if _find_module(main) is None:
        if f"{main}.".startswith(f"{package}."):  # else the command said that it ignores the name
            _warn_unchecked(app_module, f"there is no module {main!r}: check the name for a typo")
        return
    if not workers:
        return  # no HTTP route for the app to guard or to miss
    if main == package and not hasattr(sys.modules[main], name) and _find_app(package) is None:
        return  # an extracted service, which has no app

    # The runtime is bootstrapped, where configure() raises; the app calls it
    # before its own bootstrap.
    configured: dict[str, Any] = {}
    _runtime.configure = configured.update  # type: ignore[method-assign]
    watchdog.start()
    try:
        loaded = _load_app(app_module)
    except (Exception, SystemExit) as exc:
        _warn_unchecked(app_module, f"{type(exc).__name__}: {exc}")
        return
    app = _Surface()
    if not app.add(loaded) or not app.apps:
        _warn_unchecked(app_module, f"it is a {_named(type(loaded))}, not a FastAPI app")
        return

    shared = [d.dependency for part in app.apps for d in getattr(part.router, "dependencies", ())]
    defaults = FastAPI().exception_handlers
    application = {main.partition(".")[0], package.partition(".")[0]}
    found = [
        (
            "middleware",
            app.wrappers
            + [
                _named(m.kwargs.get("dispatch") or m.cls)
                for part in app.apps
                for m in part.user_middleware
            ],
        ),
        ("app dependencies", [_named(d) for d in shared]),
    ]
    for name in started:
        if name not in workers:
            continue
        own = {id(r.endpoint): r.dependencies for r in workers[name].routes}
        added = [
            _named(d)
            for r in app.routes
            for d in r.dependencies
            if id(r.endpoint) in own and d not in own[id(r.endpoint)] and d not in shared
        ]
        found.append((f"dependencies added to the routes of {name}", added))
    found += [
        (
            "exception handlers",
            [
                _named(k)
                for part in app.apps
                for k, h in part.exception_handlers.items()
                if defaults.get(k) is not h
            ],
        ),
        (
            "calls at startup",
            [
                call
                for function in _startup_functions(app.apps[0])
                if function not in worker_startup
                for call in _startup_calls(function, application)
            ],
        ),
        (
            "imports at startup",
            [
                name
                for function in _startup_functions(app.apps[0])
                if function not in worker_startup
                for name in _startup_imports(function)
                if name.startswith(f"{package}.") and name not in sys.modules
            ],
        ),
        (
            f"configure() options, which a worker takes from [tool.modulith], a MODULITH_* "
            f"variable or a configure() call in {package}/__init__.py only",
            [
                option
                for option, value in configured.items()
                if option not in ("topology", "auto_discover")
                and getattr(cfg, option, None) != value
            ],
        ),
    ]
    lines = [f"  {label}: {', '.join(dict.fromkeys(items))}" for label, items in found if items]
    if lines:
        logger.warning(
            "%s sets up what no worker runs: a worker, under the process topology, in a pod "
            "or in an extracted service, serves only its modules' routers under /<module>, "
            "and %s never runs there.\n%s\n"
            "Put a check a module's routes need on that module's own router, "
            "APIRouter(dependencies=[Depends(...)]), raise HTTPException in the module "
            "instead of relying on an app exception handler, create tables before the "
            "workers start, and put app-wide middleware "
            "such as CORS in a proxy in front of modupy. See the README's layout rules: "
            "%s",
            app_module,
            main,
            "\n".join(lines),
            _LAYOUT_RULES,
        )
    _warn_about_urls(app_module, main, app, workers, started)


def _warn_about_urls(
    app_module: str, main: str, app: _Surface, workers: dict[str, _Surface], started: list[str]
) -> None:
    """Warn about the routes only the workers serve, then those only the app does."""
    in_app = {r[:2] for r in app.routes}
    known = {id(r.endpoint) for r in app.routes}
    public = {
        name: [
            str(r)
            for r in workers[name].routes
            if r.method != "WebSocket" and r[:2] not in in_app and id(r.endpoint) not in known
        ]
        for name in started
        if name in workers
    }
    lines = [f"  {name}: {_listed(routes)}" for name, routes in public.items() if routes]
    documented = [part for part in app.apps if hasattr(part, "openapi_url")]
    if documented and not any(part.openapi_url for part in documented):
        lines.append(
            f"  API docs, which {main} turns off: /<module>/openapi.json, /<module>/docs, "
            "/<module>/redoc (block them in a proxy in front of modupy)"
        )
    if lines:
        logger.warning(
            "%s does not serve these routes, but workers do, so the process topology "
            "makes them public:\n%s\n"
            "A worker serves everything on the `router` its module package exposes, "
            "whatever %s includes. Take a route that must stay private off that router, "
            "or guard it there with APIRouter(dependencies=[Depends(...)]).",
            app_module,
            "\n".join(lines),
            main,
        )

    served = [r for name in started if name in workers for r in workers[name].routes]
    in_workers = {r[:2] for surface in workers.values() for r in surface.routes}
    complete = all(name in started for name in workers)
    moved: list[str] = []
    gone: list[str] = []
    for r in app.routes:
        if r[:2] in in_workers:
            continue
        new = next(
            (w.path for w in served if w.endpoint is r.endpoint and w.method == r.method), None
        )
        if new is None:
            if complete:  # else the rest of the application is not in question
                gone.append(str(r))
        elif r.method != "WebSocket":
            moved.append(f"{r} -> {new}")
    if moved or gone:
        logger.warning(
            "%s serves URLs that answer 404 under the process topology, where a worker "
            "serves only its modules' routers under /<module>:\n%s\n"
            'Include each module\'s router in %s with prefix="/<module>", so its URLs are '
            "the same in both topologies, and move a route the app defines itself onto a "
            "module's router.",
            app_module,
            "\n".join(
                f"  {label}: {_listed(urls)}"
                for label, urls in (("moved", moved), ("not served", gone))
                if urls
            ),
            main,
        )


def _warn_unchecked(app_module: str, reason: str) -> None:
    main = app_module.partition(":")[0]
    logger.warning(
        "check of %s skipped (%s), so what it sets up is unknown. No worker runs %s: "
        "each serves its modules' routers under /<module> without it. Check by hand that\n"
        "  no route relies on a login check or other dependencies= it gives to FastAPI(...) "
        "or include_router(...), on its middleware or on its exception handlers\n"
        "  every route on a module's `router` may be public\n"
        "See the README's layout rules: %s",
        app_module,
        reason.rstrip("."),
        main,
        _LAYOUT_RULES,
    )


def _check_app(package: str, module: str, app_module: str) -> int:
    """Print only the warnings about ``app_module``, for a command that has
    already inspected ``package`` itself; about one ``module`` when it is named."""
    from .cli import _bootstrap_or_exit, _configure_cli_logging
    from .runtime import _runtime
    from .supervisor import discover_module_names

    _configure_cli_logging("warning")
    # The command printed what the bootstrap has to say.
    modulith_logger = logging.getLogger("modulith")
    modulith_logger.setLevel(logging.ERROR)
    _runtime.configure(package=package)
    cfg = _bootstrap_or_exit(inspection=True).config
    assert cfg is not None  # guaranteed by _bootstrap_or_exit
    modulith_logger.setLevel(logging.NOTSET)
    names = discover_module_names(package, cfg.contracts_module)
    started = [name for name in names if name == module or not module]
    _report_app_differences(app_module, package, names, started, cfg, _BUILD_CHECK_SECONDS)
    return 0


def main(argv: list[str]) -> int:
    if argv[0] == "--app":
        return _check_app(*argv[1:])
    package, log_level, verify_warn, again, isolate, app_module, out = argv

    import typer

    from ._worker import startup_problems
    from .cli import (
        _collect_violations,
        _configure_cli_logging,
        _echo_violation_warnings,
        _ensure_bootstrapped_or_exit,
    )
    from .config import _mute_broker_default_announcements, unknown_subscriptions
    from .runtime import _runtime
    from .supervisor import _log_http_surface, discover_module_names

    try:
        if again == "1":
            _mute_broker_default_announcements()
            log_level = "warning" if log_level == "info" else log_level
        _configure_cli_logging(log_level)
        _runtime.configure(package=package, topology="processes")
        rt = _ensure_bootstrapped_or_exit()
    except typer.Exit as exc:
        return exc.exit_code
    cfg = rt.config
    assert cfg is not None  # ensure_bootstrapped guarantees this
    complete = cfg.auto_discover or _discover_anyway(rt, package)
    if verify_warn == "1":
        try:
            _echo_violation_warnings(_collect_violations(rt))
        except Exception as exc:  # dev-time signal only — never fatal
            typer.echo(f"modulith: boundary check skipped ({exc})", err=True)
    names = discover_module_names(package, cfg.contracts_module)
    for note in unknown_subscriptions(cfg, names):
        logger.warning("%s", note)
    started = [name for name in names if name == isolate or not isolate]
    # Without discovery, a plugin's hook may still give each worker what this process lacks.
    if cfg.auto_discover and (problems := list(startup_problems(rt, started))):
        for problem in problems:
            typer.echo(f"error: {problem}", err=True)
        return 1
    _log_http_surface(package, started)
    # Before the app import below, so listeners it registers count for none.
    report = {
        "modules": names,
        "consumers": _event_consumers(rt, names) if complete else None,
        "configured": {**rt._config_overrides, "disable_plugins": rt._disabled_plugins},
    }
    Path(out).write_text(json.dumps(report, default=str), encoding="utf-8")
    _report_app_differences(app_module, package, names, started, cfg)
    return 0


def _report_app_differences(
    app_module: str,
    package: str,
    names: list[str],
    started: list[str],
    cfg: Configuration,
    seconds: float = _APP_CHECK_SECONDS,
) -> None:
    """``_warn_about_app_differences``, bounded and never fatal."""
    watchdog = threading.Timer(seconds, _skip_slow_check, (app_module, seconds))
    watchdog.daemon = True
    try:
        _warn_about_app_differences(app_module, package, names, started, cfg, watchdog)
    except Exception as exc:  # a warning only — never fatal
        _warn_unchecked(app_module, f"{type(exc).__name__}: {exc}")
    finally:
        watchdog.cancel()


def _skip_slow_check(app_module: str, seconds: float) -> None:
    """Give up on an app import that is still going; the report is written."""
    _warn_unchecked(app_module, f"its import took over {seconds:g} s")
    sys.stdout.flush()
    sys.stderr.flush()
    os._exit(0)


if __name__ == "__main__":
    code = 1
    try:
        code = main(sys.argv[1:])
    except SystemExit as exc:  # sys.exit() in a module's import code
        if exc.code is None or isinstance(exc.code, int):
            code = exc.code or 0
        else:
            print(exc.code, file=sys.stderr)
    except BaseException as exc:
        sys.excepthook(type(exc), exc, exc.__traceback__)
    finally:
        # Threads an import started would otherwise keep the command waiting.
        sys.stdout.flush()
        sys.stderr.flush()
        os._exit(code)
