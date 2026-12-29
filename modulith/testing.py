"""pytest plugin for modulith.

Provides fixtures for testing applications built with modulith without
the global-state nightmares that come with Python's import system and
asyncio loops.

Registered as a pytest plugin via the `pytest11` entry point in
pyproject.toml, under the entry-point name `modulith`. That entry point is
unconditional — fixtures and markers load in any pytest run where modupy
is installed, regardless of which extras were requested at install time.
The `modupy[test]` extra adds pytest and pytest-asyncio; it does not gate
registration.
Eventually the plugin may move into a standalone `pytest-modupy`
distribution with its own release cadence, but the fixture/marker names
will stay identical.

Do not add `pytest_plugins = ["modulith.testing"]` to a conftest.py: pytest
would try to register this already-registered module a second time, under
a different name, and abort the whole session. To disable the plugin, use
`-p no:modulith` (the entry-point name), not the module path.

Four primary fixtures:

  modulith_app      — fresh runtime per test, in-memory bus, no I/O
  modulith_database — the same with the outbox on, in a database of the test's own
  modulith_module   — module-isolated tests with mocked dependencies
  scenario          — fluent API for event-driven flow tests

And a helper to import, ``eventually``, that waits for what a listener does.

Plus markers:

  @pytest.mark.modulith_isolated — run in a subprocess for true isolation
  @pytest.mark.modulith_no_outbox — disable outbox for this test
"""

from __future__ import annotations as _annotations

import argparse
import asyncio
import concurrent.futures
import contextlib
import contextvars
import dataclasses
import difflib
import functools
import importlib
import inspect
import json
import math
import os
import pkgutil
import shlex
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import tomllib
import typing
import unittest.mock
from importlib.machinery import PathFinder as _PathFinder
from types import ModuleType as _ModuleType
from types import UnionType as _UnionType

import pytest

from . import config as _config
from . import manifest, markers
from ._error_text import error_text as _error_text
from .types import EventPublishReceipt as _EventPublishReceipt

if typing.TYPE_CHECKING:
    from collections.abc import Callable, Generator, Iterator
    from pathlib import Path
    from typing import Any, Self

    _E = typing.TypeVar("_E")
    _P = typing.ParamSpec("_P")

# ---------------------------------------------------------------------------
# Fixture: modulith_app — fresh runtime per test
# ---------------------------------------------------------------------------


@dataclasses.dataclass
class ModulithTestApp:
    """Test handle exposing the captured runtime state.

    Tests use this to assert on what was published, who listened,
    what the configuration was. Reset between tests automatically.
    """

    published_events: list[Any] = dataclasses.field(default_factory=list)
    listener_calls: list[tuple[str, Any]] = dataclasses.field(default_factory=list)
    # By the id of the delivery's publication, in the order they began.
    _deliveries: dict[Any, _Delivery] = dataclasses.field(default_factory=dict, repr=False)

    def published_events_of_type(self, event_type: type[_E]) -> list[_E]:
        """Return only events of the given type — useful for assertions."""
        return [e for e in self.published_events if isinstance(e, event_type)]

    def reset(self) -> None:
        """Clear all captured state."""
        self.published_events.clear()
        self.listener_calls.clear()
        self._deliveries.clear()


_DONE = "done"
_FAILED = "failed"


@dataclasses.dataclass
class _Delivery:
    """An event on its way to one listener, for the message of a failed scenario."""

    event: Any
    listener: str
    outcome: str


class _SpyPlugin:
    """A plugin that records hook activity into a ModulithTestApp.

    Registered with the runtime's plugin manager (via ``_extra_plugins``)
    so it observes every publish and every listener dispatch without the
    application code knowing it exists. pluggy matches hook arguments by
    name, so each method only needs to accept the kwargs it uses.
    """

    def __init__(self, app: ModulithTestApp) -> None:
        self._app = app

    @markers.hookimpl
    def modulith_after_event_published(self, event: Any, publication: Any) -> None:
        self._app.published_events.append(event)
        if isinstance(publication, _EventPublishReceipt):
            for record in publication.records:
                self._app._deliveries[record.id] = _Delivery(
                    event, str(record.listener), "saved in the outbox, not delivered yet"
                )

    @markers.hookimpl
    def modulith_on_listener_dispatch(
        self, listener_name: str, event: Any, publication: Any
    ) -> None:
        self._app.listener_calls.append((listener_name, event))
        self._app._deliveries[publication.id] = _Delivery(event, listener_name, "still running")

    @markers.hookimpl
    def modulith_on_listener_complete(
        self, publication: Any, exception: BaseException | None
    ) -> None:
        delivery = self._app._deliveries.get(publication.id)
        # Cancelled is what within() does to a listener that is still running.
        if delivery is not None and not isinstance(exception, asyncio.CancelledError):
            delivery.outcome = (
                _DONE if exception is None else f"{_FAILED} with {_cut(_error_text(exception))}"
            )


def _application_package() -> str | None:
    """Resolved as ``Runtime._bootstrap`` resolves it, minus caller-stack detection."""
    from .config import ConfigurationError, _read_env_vars, _read_pyproject
    from .discovery import _detect_from_pyproject_name
    from .runtime import _runtime

    if _runtime._config is not None:
        return _runtime._config.package
    try:
        explicit = {**_read_pyproject(), **_read_env_vars(), **_runtime._config_overrides}
    except ConfigurationError:
        return None
    package = explicit.get("package")
    return str(package) if package else _detect_from_pyproject_name()


@pytest.fixture
def modulith_app(request: pytest.FixtureRequest) -> Iterator[ModulithTestApp]:
    """Provide a fresh modulith runtime for each test.

    Resets the global runtime singleton, registers an event-capturing spy
    plugin, and yields a handle exposing what was published and dispatched.
    The teardown resets the runtime again.

    A test that imports the application in its body gets a fresh copy of it, so
    neither its listeners nor its in-memory state depend on other tests. The
    teardown drops that copy, whose classes are therefore not those of the next
    test, and puts back the one it found.

    A test shares the loaded copy, listeners included, if its file or the file
    of one of its fixtures imports a module of the application at the top, or a
    fixture that ran before this one did. So does every test of an application
    that cannot run twice in one process, because it registers with a library's
    global registry: import that one at the top. Imported in the bodies of two
    tests, it fails in the second, SQLModel tables excepted.

    "The application" is the package the test configured or bootstrapped, or
    else the one that ``[tool.modulith] package``, ``MODULITH_PACKAGE`` or
    ``[project] name`` gives, and the modules of the project that import it, such
    as a ``main.py`` beside it.
    """
    from ._test_modules import application_for
    from .runtime import _runtime

    stash = request.config.stash
    test_files, imports = stash.get(_TEST_FILES, set()), stash.get(_FIXTURE_IMPORTS, {})
    with application_for(request, test_files, imports):
        test_app = ModulithTestApp()
        _runtime._extra_plugins.append(_SpyPlugin(test_app))
        _runtime._pool_outbox = False
        yield test_app


# ---------------------------------------------------------------------------
# Fixture: modulith_database — a real outbox in a database of the test's own
# ---------------------------------------------------------------------------


@pytest.fixture(scope="session")
def _modulith_migrated_database(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """A database with modulith's tables and no rows, for each test to copy."""
    try:
        import aiosqlite  # noqa: F401
        from alembic import command
        from alembic.config import Config
        from sqlalchemy.ext import asyncio as _asyncio  # noqa: F401
    except ImportError as exc:
        pytest.fail(
            f"modulith_database cannot open a database ({exc}). "
            "Run: pip install 'modupy[database]'",
            pytrace=False,
        )
    path = tmp_path_factory.mktemp("modulith") / "migrated.db"
    ini = os.path.join(os.path.dirname(__file__), "adapters", "alembic.ini")
    options = argparse.Namespace(x=[f"url=sqlite:///{path.as_posix()}"])
    command.upgrade(Config(ini, cmd_opts=options), "head")
    return path


@functools.cache
def _databases_closed_after_use() -> set[str]:
    """The database files whose connections are closed as soon as they are given back.

    An engine of the application would keep them for the next use, on an event
    loop that ends with the test. A delivery that the end of the test cancels
    gives its connection back later still, so this holds for the whole run.
    """
    from sqlalchemy import Engine, event
    from sqlalchemy.pool import Pool

    paths: set[str] = set()

    def opening(_dialect: Any, entry: Any, arguments: Any, _options: Any) -> None:
        entry.info["modulith_database"] = bool(arguments) and arguments[0] in paths

    def given_back(_connection: Any, entry: Any) -> None:
        if entry.info.get("modulith_database"):
            entry.close()

    event.listen(Engine, "do_connect", opening)
    event.listen(Pool, "checkin", given_back)
    return paths


class _DatabaseGuard:
    """Stops an application that would store the test's events somewhere else."""

    def __init__(self, url: str) -> None:
        self._url = url

    @markers.hookimpl
    def modulith_register_brokers(self) -> None:
        from .runtime import _runtime

        used = _runtime._config
        if used is not None and used.outbox_url != self._url:
            raise _config.ConfigurationError(
                "the application sets outbox_url with configure(), so this test would not use "
                "the database of modulith_database. Leave outbox_url to MODULITH_OUTBOX_URL, or "
                "point the setting it comes from at the value of the fixture before the "
                "application is imported."
            )


@pytest.fixture
def modulith_database(
    modulith_app: ModulithTestApp,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    _modulith_migrated_database: Path,
) -> str:
    """Turn the outbox on, in a SQLite file of the test's own, and return its URL.

    The file has modulith's tables and no rows. ``MODULITH_OUTBOX`` and
    ``MODULITH_OUTBOX_URL`` name it, for modulith and for the application's own
    engine, which has to read the latter: import the application in the test,
    not at the top of the file. Includes ``modulith_app``.

    Tables of the application's own are its business. When its start does not
    create them, a fixture of the same name in ``conftest.py`` can::

        @pytest.fixture
        def modulith_database(modulith_database):
            from myapp.db import Base

            engine = create_engine(modulith_database.replace("+aiosqlite", ""))
            Base.metadata.create_all(engine)
            return modulith_database

    A connection to the file is closed after each use, whichever engine opened
    it, so none outlives the test.
    """
    from .runtime import _runtime

    path = tmp_path / "modulith.db"
    shutil.copy(_modulith_migrated_database, path)
    _databases_closed_after_use().add(str(path))
    url = f"sqlite+aiosqlite:///{path.as_posix()}"
    monkeypatch.setenv("MODULITH_OUTBOX", "postgres")
    monkeypatch.setenv("MODULITH_OUTBOX_URL", url)
    _runtime._extra_plugins.append(_DatabaseGuard(url))
    return url


async def eventually(check: Callable[[], Any], seconds: float = 5.0) -> Any:
    """Call ``check`` until it passes, and return what it returned.

    It passes when it returns something true, or when it is a function that
    returns None, having asserted what it had to. An ``AssertionError`` or
    anything false means "not yet"; any other exception is raised at once. After
    ``seconds`` the last ``AssertionError`` is raised as it is::

        await eventually(lambda: client.get("/orders/ord-1/fulfilment").is_success)

    ``check`` may be an ``async def``. A None from a ``lambda`` means "not yet",
    as it cannot assert anything.
    """
    __tracebackhide__ = True
    deadline = time.monotonic() + seconds
    returns_none = getattr(check, "__name__", "") != "<lambda>"
    while True:
        try:
            value = check()
            if inspect.isawaitable(value):
                value = await value
            if value or (value is None and returns_none):
                return value
            hint = " (a lambda has to return something true)" if value is None else ""
            missed = AssertionError(
                f"check still returned {_short(value)} after {seconds:g} s{hint}"
            )
        except AssertionError as exc:
            missed = exc
        if not time.monotonic() < deadline:
            raise missed
        await asyncio.sleep(0.02)


# For ``application_for``: the files collected, and what each fixture's set-up imported.
_TEST_FILES = pytest.StashKey["set[str]"]()
_FIXTURE_IMPORTS = pytest.StashKey["dict[Any, set[str]]"]()


@functools.cache
def _project_to_search(tests: Path, started_in: Path) -> tuple[Path, Path] | None:
    """The value of ``_config._test_project`` for tests in this directory."""

    def configures_modulith(pyproject: Path) -> bool:
        try:
            return "modulith" in tomllib.loads(pyproject.read_text("utf-8")).get("tool", {})
        except (OSError, ValueError):  # reported by whoever reads the settings
            return True

    theirs = _config._find_pyproject([tests, *tests.parents])
    here = _config._find_pyproject([started_in, *started_in.parents])
    if theirs in (here, None):
        return None
    if here is not None and configures_modulith(here) and not configures_modulith(theirs):
        return None
    return started_in, tests


def _read_settings_of(node: pytest.Collector | pytest.Item) -> None:
    """Read modulith's settings from the project the tests are in, as pytest does."""
    directory = node.path if node.path.is_dir() else node.path.parent
    _config._test_project = _project_to_search(directory, node.config.invocation_params.dir)


@pytest.hookimpl(tryfirst=True)
def pytest_make_collect_report(collector: pytest.Collector) -> None:
    """Prepare for the import of a test file, which can bootstrap the application."""
    _read_settings_of(collector)
    # Before pytest 8 a package is a Module too, the application's own included.
    if isinstance(collector, pytest.Module) and not isinstance(collector, pytest.Package):
        collector.config.stash.setdefault(_TEST_FILES, set()).add(str(collector.path))


@pytest.hookimpl(hookwrapper=True)
def pytest_fixture_setup(
    fixturedef: pytest.FixtureDef[Any], request: pytest.FixtureRequest
) -> Iterator[None]:
    """Record what the set-up imports."""
    before = set(sys.modules)
    yield
    imports = request.config.stash.setdefault(_FIXTURE_IMPORTS, {})
    imports[fixturedef] = sys.modules.keys() - before


# ---------------------------------------------------------------------------
# Fixture: modulith_module — module-isolated tests
# ---------------------------------------------------------------------------


_UNSET: Any = object()


def _require_module(mocked: str, target_module: str) -> None:
    """Refuse a mock that took no module's place, so that the real one runs.

    Another library may be missing: that is a reason to mock it.
    """
    app_package = target_module.split(".")[0]
    is_own = mocked.startswith(app_package + ".")
    package, _, name = (mocked if is_own else f"{app_package}.{mocked}").rpartition(".")
    top, *subpackages = package.split(".")
    locations = list(getattr(sys.modules[top], "__path__", ()))
    for subpackage in subpackages:
        spec = _PathFinder.find_spec(subpackage, locations)
        locations = list((spec and spec.submodule_search_locations) or ())
    exists = _PathFinder.find_spec(name, locations) is not None
    if exists == is_own or (not is_own and _PathFinder.find_spec(mocked.split(".")[0])):
        return
    others = [m.name for m in pkgutil.iter_modules(locations)]
    meant = difflib.get_close_matches(name, others, n=1) or others
    names = ", ".join(repr(n) for m in meant if (n := f"{package}.{m}") != target_module)
    raise ValueError(
        f"mock_modules names {mocked!r}, which is no module, and importing {target_module!r} did "
        f"not use it either. Name the module to mock in full: {names}"
    )


@contextlib.contextmanager
def _module_isolation(
    target_module: str,
    *,
    mock_modules: list[str] | None = None,
) -> Iterator[None]:
    """Context manager: only ``target_module`` is loaded; others are mocked.

    Within the block, every module under the application package (the top
    segment of ``target_module``) except its ancestors is removed from
    ``sys.modules`` — including ``target_module`` and its submodules. Each
    name in ``mock_modules`` is then replaced with a ``MagicMock`` so
    importers get a stand-in. A name of no module raises ``ValueError``. On
    exit ``sys.modules`` is as it was, apart from the libraries that were
    imported meanwhile.

    The target must be dropped and re-imported too, not just its siblings:
    if it was already imported before entering this block, the cached module
    would otherwise sit there untouched, its names resolved via ``from
    <sibling> import x`` snapshotted against the REAL sibling at that
    earlier import time — silently defeating the mock. Re-importing it here
    (after the mocks are installed) re-resolves those names fresh, so it is
    already correctly bound by the time the caller's test body runs.

    Manifests declared by the removed modules live in a separate registry
    (``modulith.manifest``), not ``sys.modules`` — deleting a module doesn't
    clear its manifest entry. Without also resetting that registry, the
    re-import re-runs ``declare_module()`` for an already-declared package
    and hits its "already declared" guard. So manifest entries under the
    application package are snapshotted and cleared here too, and restored
    alongside ``sys.modules`` on exit.

    The retained ancestor packages also hold each imported child as an
    attribute, which ``from pkg import sibling`` reads instead of
    ``sys.modules``. Those attributes are cleared for the removed modules and
    pointed at the mocks, so a mocked sibling stays the mock however it is
    reached, including after a bootstrap whose auto-discovery imports the
    application package; they are restored on exit.
    """
    from ._test_modules import _file, _is_own

    mocks = mock_modules or []
    app_package = target_module.split(".")[0]
    ancestors = {
        ".".join(target_module.split(".")[:i]) for i in range(1, target_module.count(".") + 1)
    }
    snapshot = dict(sys.modules)
    manifest_snapshot = dict(manifest._manifests)
    attr_snapshot: list[tuple[Any, str, Any]] = []

    def bind(name: str, module: Any) -> None:
        parent_name, _, attr = name.rpartition(".")
        parent = sys.modules.get(parent_name) if parent_name in ancestors else None
        if parent is None:
            return
        attr_snapshot.append((parent, attr, vars(parent).get(attr, _UNSET)))
        if module is _UNSET:
            vars(parent).pop(attr, None)
        else:
            setattr(parent, attr, module)

    for name in list(sys.modules):
        if not (name == app_package or name.startswith(app_package + ".")):
            continue
        if name in ancestors:
            continue
        del sys.modules[name]
        bind(name, _UNSET)

    for package in list(manifest._manifests):
        if package == app_package or package.startswith(app_package + "."):
            del manifest._manifests[package]

    for name in mocks:
        mock = unittest.mock.MagicMock(name=name)
        sys.modules[name] = mock
        bind(name, mock)

    try:
        importlib.import_module(target_module)
        for name in mocks:
            if name not in snapshot and not sys.modules[name]._mock_children:
                _require_module(name, target_module)
        yield
    finally:
        for name in set(sys.modules) - set(snapshot):
            module = sys.modules[name]
            if (
                isinstance(module, _ModuleType)
                and name.split(".")[0] != app_package
                and not _is_own(name, _file(vars(module)))
            ):
                continue  # a library: some cannot be imported twice
            del sys.modules[name]
            parent_name, _, attr = name.rpartition(".")
            parent = sys.modules.get(parent_name) if parent_name in ancestors else None
            if parent is not None:
                vars(parent).pop(attr, None)
        for name, module in snapshot.items():
            sys.modules[name] = module
        for parent, attr, original in reversed(attr_snapshot):
            if original is _UNSET:
                vars(parent).pop(attr, None)
            else:
                setattr(parent, attr, original)
        manifest._manifests.clear()
        manifest._manifests.update(manifest_snapshot)


@pytest.fixture
def modulith_module() -> Callable[..., Any]:
    """Test a single module in isolation from siblings.

    Usage::

        def test_orders_in_isolation(modulith_module):
            with modulith_module("myapp.orders", mock_modules=["myapp.inventory"]):
                from myapp.orders import create_order
                create_order(...)

    Returns the ``_module_isolation`` context manager. Tests call it with
    the target module name and any mocks they need.
    """
    return _module_isolation


# ---------------------------------------------------------------------------
# Fixture: scenario — fluent event-driven test API
# ---------------------------------------------------------------------------


class Scenario:
    """Fluent builder for event-driven flow tests.

    Spring Modulith has Scenario; we mirror the API. Pattern::

        scenario.publish(OrderPlaced(...)) \\
                .expect_event(OrderConfirmed) \\
                .matching(lambda e: e.order_id == "123") \\
                .within(seconds=2)

    Each method returns self for chaining. ``.within()`` is the terminal
    operation — it triggers the publish/call, then polls the test app's
    captured ``published_events`` for the expected event, raising on miss.

    A call after ``.within()`` begins the next step, which starts empty: it
    takes nothing over from the one before. Without a trigger of its own, it
    looks at what the last trigger published.
    """

    def __init__(self, app: ModulithTestApp) -> None:
        self._app = app
        self._event: Any = None
        self._call: Callable[[], Any] | None = None
        self._expected_type: type | None = None
        self._predicate: Callable[[Any], bool] | None = None
        # Whether within() ran the step the builder calls describe; None
        # without a step that still has to run.
        self._step_ran: bool | None = None
        # How many events and deliveries the test app held at the last trigger.
        self._since: tuple[int, int] | None = None

    def _edit_step(self) -> None:
        if self._step_ran:
            self._event = self._call = self._expected_type = self._predicate = None
        self._step_ran = False

    def publish(self, event: object) -> Self:
        """Publish an event as the trigger.

        The event is stored and actually published in ``within()`` so the
        rest of the chain (and any test setup) completes first.
        """
        from .runtime import _require_event_instance

        _require_event_instance(event, "scenario.publish")
        self._edit_step()
        self._event, self._call = event, None
        return self

    def call(self, fn: Callable[_P, Any], *args: _P.args, **kwargs: _P.kwargs) -> Self:
        """Call a function as the trigger (alternative to publish)."""
        self._edit_step()
        self._event, self._call = None, functools.partial(fn, *args, **kwargs)
        return self

    def expect_event(self, event_type: type[_E]) -> _ScenarioOf[_E]:
        """Set the expected event type to wait for."""
        try:
            isinstance(None, event_type)
        except TypeError:
            self._step_ran = None
            raise TypeError(
                f"expect_event() needs an event class, got {_short(event_type)}"
            ) from None
        self._edit_step()
        self._expected_type = event_type
        return typing.cast("_ScenarioOf[_E]", self)

    def matching(self, predicate: Callable[[Any], bool]) -> Self:
        """Add a predicate that the expected event must satisfy."""
        self._edit_step()
        self._predicate = predicate
        return self

    def within(self, seconds: float) -> Any:
        """Terminal: trigger and poll for the expected event.

        The trigger phase and the poll phase share ONE ``seconds`` budget,
        which does not run while modulith starts: the first test of a process
        would otherwise pay for the import of the whole application. A trigger
        that overruns the budget is cancelled (best-effort — the cancellation
        lands at the coroutine's next await point) so it cannot keep running
        on the shared daemon loop and dispatch into a later test's runtime;
        events captured before the overrun are still checked. A miss always
        raises the documented ``AssertionError``, never a bare TimeoutError. It
        names the events published, who received them, and the likely cause.

        ``publish_sync`` (and any synchronous trigger function) blocks until
        all listeners — and the events they publish in turn — have been
        dispatched and captured, so the poll loop usually finds the event on
        its first pass. The timeout is a safety net for genuinely async
        fan-out and a clean failure mode when the event never arrives.
        """
        from .runtime import _runtime

        __tracebackhide__ = True
        self._step_ran = None
        if self._expected_type is None:
            raise ValueError("call expect_event(...) before within(...)")
        triggers = self._event is not None or self._call is not None
        if not triggers and self._since is None:
            raise ValueError("call publish(...) or call(...) before within(...)")
        if not math.isfinite(seconds) or seconds < 0:
            # A NaN budget makes every `>=` comparison against the deadline
            # False, so the poll loop's break condition never fires — the
            # test hangs forever instead of failing. +/-inf and negative
            # budgets are equally nonsensical. Reject before firing anything.
            raise ValueError(f"seconds must be a finite, non-negative number, got {seconds!r}")

        self._step_ran = True
        published, deliveries = self._app.published_events, self._app._deliveries
        if triggers or self._since is None:
            self._since = len(published), len(deliveries)
        # The test may have called ModulithTestApp.reset() since the trigger.
        self._since = min(self._since[0], len(published)), min(self._since[1], len(deliveries))
        if self._event is not None:
            _runtime.ensure_bootstrapped(type(self._event))
        budget = _Budget(seconds)
        overran = triggers and not self._fire_trigger(budget)

        while True:
            for event in published[self._since[0] :]:
                if isinstance(event, self._expected_type) and (
                    self._predicate is None or self._predicate(event)
                ):
                    return event
            if not budget.left():
                break
            time.sleep(0.01)

        raise AssertionError(
            f"expected event {_name_of(self._expected_type)} not seen within {seconds}s\n"
            + self._explain_miss(overran)
        )

    def _fire_trigger(self, budget: _Budget) -> bool:
        """Fire the publish/call trigger; whether it finished within the budget.

        ONLY the scenario's own budget overrun is swallowed:
        the trigger is cancelled and ``within()`` falls through to its poll
        loop, which checks whatever was captured before the overrun and
        raises the documented AssertionError on a miss. A TimeoutError
        raised BY the application — the trigger coroutine itself, or a
        listener — is a real failure and propagates; swallowing it would
        produce false-green tests.
        """
        from .sync import PublishSyncTimeout, _get_or_create_loop, publish_sync

        __tracebackhide__ = True
        if self._call is None:
            try:
                publish_sync(self._event, timeout=budget.left())
            except PublishSyncTimeout:
                # publish_sync already cancelled the abandoned dispatch. An
                # application-raised TimeoutError is NOT this type and propagates.
                return False
            return True

        # A plain synchronous trigger runs on a background thread so it is
        # bounded by the shared budget like every other trigger kind — called
        # directly on this thread, a stalled trigger would hang within() forever.
        # Python threads can't be force-killed, so an overrun leaves the
        # thread to finish in the background as a daemon. A new thread starts
        # from an empty context, so it runs in a copy of the caller's: the
        # test's ContextVars (a bound outbox session) reach the trigger.
        called: concurrent.futures.Future[Any] = concurrent.futures.Future()
        in_context = contextvars.copy_context().run
        threading.Thread(
            target=in_context, args=(_resolve, called, self._call), daemon=True
        ).start()
        if not budget.covers(called):
            return False
        result = called.result()
        if inspect.iscoroutine(result):
            task = asyncio.run_coroutine_threadsafe(result, _get_or_create_loop())
            if not budget.covers(task):
                # Left running, it would dispatch into a later test's runtime.
                task.cancel()
                return False
            task.result()
        return True

    def _explain_miss(self, overran: bool) -> str:
        """Why the expected event is missing, and the events published instead."""
        assert self._since is not None
        events = self._app.published_events[self._since[0] :]
        deliveries = list(self._app._deliveries.values())[self._since[1] :]
        received: dict[str, list[str]] = {}
        for delivery in deliveries:
            receivers = received.setdefault(_short(delivery.event), [])
            receivers.append(f"    -> {delivery.listener}: {delivery.outcome}")
        for event in events:
            received.setdefault(_short(event), [])

        lines = [f"likely cause: {self._likely_cause(overran, events, deliveries, received)}"]
        if received:
            lines.append("events published:")
        for text, receivers in list(received.items())[:_MAX_LISTED]:
            lines.append(f"  {text}")
            lines += receivers[:_MAX_LISTED] or ["    -> no listener"]
        if len(received) > _MAX_LISTED:
            lines.append(f"  and {len(received) - _MAX_LISTED} more")
        return "\n".join(lines)

    def _likely_cause(
        self,
        overran: bool,
        events: list[Any],
        deliveries: list[_Delivery],
        received: dict[str, list[str]],
    ) -> str:
        from .runtime import _runtime

        expected: Any = self._expected_type
        name = _name_of(expected)
        if refused := sum(isinstance(event, expected) for event in events):
            which = "the" if refused == 1 else f"each of the {refused}"
            return f"matching(...) returned False for {which} {name} published"
        for event in events:
            cls = type(event)
            if cls.__name__ == name and cls.__module__ != expected.__module__:
                return (
                    f"the {name} that was published is {cls.__module__}.{cls.__qualname__}, "
                    f"not {expected.__module__}.{expected.__qualname__}"
                )
            if cls.__name__ == name:
                return (
                    f"the {name} that was published is of another copy of {cls.__module__}, "
                    "which was imported twice. Import the application inside the test function, "
                    "and not in a module or fixture that keeps it from one test to the next"
                )
        if overran:
            trigger = (
                f"the publish of {_short(self._event)}"
                if self._call is None
                else f"{_name_of(self._call.func)}()"  # type: ignore[attr-defined]
            )
            return (
                f"{trigger} was still running. Give within() more seconds, or look at what it "
                "waits for"
            )
        for delivery in deliveries:
            if delivery.outcome.startswith(_FAILED):
                return (
                    f"{delivery.listener} failed on {_short(delivery.event)} "
                    f"{delivery.outcome.removeprefix(_FAILED).lstrip()}"
                )
        for delivery in deliveries:
            if delivery.outcome != _DONE:
                return (
                    f"{delivery.listener} has not finished with {_short(delivery.event)}: "
                    f"{delivery.outcome}. Give within() more seconds"
                )
        if not received:
            return "the trigger published no event"
        unheard = next((text for text, receivers in received.items() if not receivers), None)
        package = _runtime.config.package if _runtime.config else None
        modules = ", ".join(module.name for module in _runtime.modules)
        return (
            f"no listener received {unheard}. If you wrote one, "
            if unheard
            else "none of the listeners below published it. If one is missing, "
        ) + (
            "import its file in the __init__.py of its module. modulith found "
            f"{f'these modules in {package!r}: {modules}' if modules else f'no module in {package!r}'}"
        )


if typing.TYPE_CHECKING:

    class _ScenarioOf(Scenario, typing.Generic[_E]):
        """A scenario that knows the class of the event it expects."""

        def matching(self, predicate: Callable[[_E], bool]) -> Self: ...

        def within(self, seconds: float) -> _E: ...


# A miss lists this many events, and this many listeners of each.
_MAX_LISTED = 10


def _short(value: object) -> str:
    try:
        return _cut(repr(value))
    except Exception:
        return f"<{type(value).__name__}: its repr() failed>"


def _cut(text: str) -> str:
    text = " ".join(text.split())
    return text if len(text) <= 200 else f"{text[:200]}..."


def _name_of(thing: Any) -> str:
    if isinstance(thing, _UnionType):  # Python 3.14 names each one "Union"
        return _short(thing)
    return getattr(thing, "__name__", None) or _short(thing)


def _resolve(future: concurrent.futures.Future[Any], fn: Callable[[], Any]) -> None:
    __tracebackhide__ = True
    try:
        future.set_result(fn())
    except BaseException as exc:  # raised again on the thread that waits
        future.set_exception(exc)


class _Budget:
    """A number of seconds, not counting those in which modulith starts."""

    def __init__(self, seconds: float) -> None:
        self._looked = time.monotonic()
        self._deadline = self._looked + seconds

    def left(self) -> float:
        from .runtime import _runtime

        now = time.monotonic()
        if _runtime._bootstrapping_thread is not None:
            self._deadline += now - self._looked
        self._looked = now
        return max(0.0, self._deadline - now)

    def covers(self, future: concurrent.futures.Future[Any]) -> bool:
        """Wait for ``future``; whether it was done before the time was up."""
        while not future.done():
            if not (left := self.left()):
                return False
            concurrent.futures.wait([future], timeout=min(left, 0.05))
        return True


_SCENARIO = pytest.StashKey[Scenario]()


@pytest.fixture
def scenario(modulith_app: ModulithTestApp, request: pytest.FixtureRequest) -> Scenario:
    """Provide a fresh Scenario builder bound to the test app.

    A test that sets up a step and never runs it with ``within()`` fails.
    """
    scenario = request.node.stash[_SCENARIO] = Scenario(modulith_app)
    return scenario


@pytest.hookimpl(trylast=True)
def pytest_runtest_call(item: pytest.Item) -> None:
    """Fail a test that passed without running its scenario."""
    scenario = item.stash.get(_SCENARIO, None)
    if scenario is not None and scenario._step_ran is False:
        pytest.fail(
            "The scenario never ran: end the chain with .within(seconds=...), "
            "which fires the trigger and waits for the event.",
            pytrace=False,
        )


# ---------------------------------------------------------------------------
# Markers — declarative behavior toggles for individual tests
# ---------------------------------------------------------------------------


def pytest_addoption(parser: pytest.Parser) -> None:
    """Register the plugin's ini options."""
    parser.addini(
        "modulith_isolated_timeout",
        "Seconds an @pytest.mark.modulith_isolated subprocess may run before "
        "it is killed and reported as a failed test (default: 300).",
        default="300",
    )


def pytest_configure(config: pytest.Config) -> None:
    """Register modulith markers so pytest doesn't warn about them."""
    # Popped so a pytest the isolated test itself launches cannot append to
    # the parent's result file.
    result_path = os.environ.pop(_RESULT_FILE_ENV, None)
    if result_path and os.environ.get(_ISOLATION_GUARD) == "1":
        config.pluginmanager.register(_IsolatedResultWriter(result_path))
    config.addinivalue_line(
        "markers",
        "modulith_isolated: run this test in a subprocess for true isolation",
    )
    config.addinivalue_line(
        "markers",
        "modulith_no_outbox: disable the transactional outbox for this test",
    )


@pytest.hookimpl(tryfirst=True)
def pytest_cmdline_main(config: pytest.Config) -> None:
    """Keep pytest-xdist's looponfail off in an isolated child, and give its
    worker the parent's command line.

    An inherited ``-f`` in any spelling (``-vf``, ``--looponfail``) would rerun
    the child's test on every file change until the timeout killed it. The
    worker's config is rebuilt from this one's option values and positional
    args alone, so the children it starts would lose every other CLI option.
    """
    if not getattr(config.option, "looponfail", False):
        return
    if os.environ.get(_ISOLATION_GUARD) == "1":
        config.option.looponfail = False
    else:
        config.option.modulith_parent_args = list(config.invocation_params.args)


def pytest_runtest_setup(item: pytest.Item) -> None:
    """Apply per-test marker behavior before the test body runs."""
    _read_settings_of(item)
    if item.get_closest_marker("modulith_no_outbox") is None:
        return

    from .builtin import outbox

    item._modulith_original_outbox_configure = outbox.configure  # type: ignore[attr-defined]
    outbox._reset_for_testing()

    def _disabled_configure(*_args: Any, **_kwargs: Any) -> None:
        outbox._reset_for_testing()

    outbox.configure = _disabled_configure


def pytest_runtest_teardown(item: pytest.Item, nextitem: pytest.Item | None) -> None:
    """Restore any monkeypatched modulith test marker state."""
    original = getattr(item, "_modulith_original_outbox_configure", None)
    if original is None:
        return

    from .builtin import outbox

    outbox.configure = original
    outbox._reset_for_testing()


# ---------------------------------------------------------------------------
# Hook: subprocess-per-test isolation for marked tests
# ---------------------------------------------------------------------------

# Set in the child process so the re-run there executes the test inline
# instead of recursing into another subprocess.
_ISOLATION_GUARD = "MODULITH_ISOLATED_SUBPROCESS"
# Path of a private JSON-lines file the child appends its test reports to; the
# parent reads the outcome from it, never from a report the child writes.
_RESULT_FILE_ENV = "MODULITH_ISOLATED_RESULT_FILE"
# The writer runs while the test's own monkeypatches are still active, so it
# must not look ``open`` up in ``builtins`` at write time.
_open = open
# Must match the ``pytest11`` entry-point name in pyproject.toml.
_ENTRY_POINT_NAME = "modulith"
# The skip, xfail or xpass record of the isolated child whose call report the
# parent is making; see _ChildOutcome.
_CHILD_RECORD: pytest.StashKey[dict[str, Any] | None] = pytest.StashKey()
_CHILD_OUTCOME_PLUGIN = "modulith-child-outcome"


def _child_plugin_args(config: pytest.Config) -> list[str]:
    """``-p`` options that load this plugin, and pytest-xdist when the parent
    has it, in the isolated child exactly once, and keep xdist in-process.

    The parent may have registered either without a ``-p`` the child receives
    (``pytest.main(plugins=[...])``), and with plugin autoload disabled the
    child would then run without it. Loading it under the name the parent
    used is a no-op when the child registers it anyway. Under any other
    name than the entry point, the parent did not autoload the entry point, so
    the child blocks it too: pluggy refuses one module under two names.
    """
    pm = config.pluginmanager
    plugins = [(pm.get_name(sys.modules[__name__]) or _ENTRY_POINT_NAME, _ENTRY_POINT_NAME)]
    xdist = sys.modules.get("xdist.plugin")
    xdist_name = pm.get_name(xdist) if xdist is not None else None
    if xdist_name:
        plugins.append((xdist_name, "xdist"))
    args: list[str] = []
    for name, entry_point in plugins:
        args += ["-p", name]
        if name != entry_point:
            args += ["-p", f"no:{entry_point}"]
    # An inherited -n would start a whole xdist session per isolated test.
    if xdist_name:
        args.append("--numprocesses=0")
    return args


class _ChildOutcome:
    """Puts the outcome an isolated test's child recorded in its call report.

    Skip and xfail marks are evaluated in the child only, so the parent's own
    report would read every such test as passed. Edited in the innermost
    makereport wrapper, so other plugins' plain implementations still run and
    their wrappers (allure-pytest) read the child's outcome: pluggy runs a
    ``trylast`` wrapper registered later inside earlier ones, so this one is
    registered once collection has loaded every conftest (see
    ``pytest_collection_finish``).
    """

    @pytest.hookimpl(wrapper=True, trylast=True)
    def pytest_runtest_makereport(
        self, item: pytest.Item, call: pytest.CallInfo[Any]
    ) -> Generator[None, pytest.TestReport, pytest.TestReport]:
        report = yield
        child = item.stash.get(_CHILD_RECORD, None) if call.when == "call" else None
        if child is not None:
            report.outcome = child["outcome"]
            longrepr = child["longrepr"]
            report.longrepr = tuple(longrepr) if isinstance(longrepr, list) else longrepr
            if child["wasxfail"] is not None:
                report.wasxfail = child["wasxfail"]
        return report


def pytest_collection_finish(session: pytest.Session) -> None:
    """Register ``_ChildOutcome`` after every plugin and conftest collection loads."""
    pm = session.config.pluginmanager
    if not pm.has_plugin(_CHILD_OUTCOME_PLUGIN):
        pm.register(_ChildOutcome(), _CHILD_OUTCOME_PLUGIN)


def _phase_hook(item: pytest.Item, name: str) -> Any:
    """*item*'s hook *name* without pytest's ``runner``, ``skipping`` and (before
    pytest 8) ``nose`` plugins.

    Their implementations set up the test's fixtures, run its body and its
    nose-style setup and evaluate its skip and xfail marks, all of which happen
    in the child. The
    other plugins' implementations still run here, so the state they keep
    for the reports of the isolated test is in place. Conftests that do not
    apply to the item stay out, as through ``item.ihook``.
    """
    pm = item.config.pluginmanager
    applies = {impl.plugin for impl in getattr(item.ihook, name).get_hookimpls()}
    others = {impl.plugin for impl in getattr(pm.hook, name).get_hookimpls()} - applies
    return pm.subset_hook_caller(
        name,
        remove_plugins=[
            *others,
            *filter(None, (pm.get_plugin(p) for p in ("runner", "skipping", "nose"))),
        ],
    )


class _IsolatedResultWriter:
    """Child-side plugin: record each report's outcome for the parent."""

    def __init__(self, path: str) -> None:
        self._path = path

    def pytest_runtest_logreport(self, report: pytest.TestReport) -> None:
        longrepr = report.longrepr
        record = {
            "when": report.when,
            "outcome": report.outcome,
            # A skip's longrepr is a (path, lineno, reason) tuple that the
            # terminal and junitxml reporters unpack; anything else is text.
            "longrepr": list(longrepr)
            if isinstance(longrepr, tuple)
            else (None if longrepr is None else str(longrepr)),
            "wasxfail": getattr(report, "wasxfail", None),
        }
        with _open(self._path, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(record) + "\n")


# Options never forwarded to the isolated child. The child runs with the
# cacheprovider plugin disabled (``-p no:cacheprovider``), so cache-backed
# options would be rejected there as unrecognized, as would a ``cache_dir`` ini
# value under ``--strict-config``, and stepwise depends on the cache.
# ``--basetemp`` is per-run private: pytest WIPES that directory at startup, so
# sharing the parent's would destroy its live tmp artifacts.
_CHILD_UNSAFE_FLAGS = {
    "--cache-clear",
    "--cache-show",
    "--failed-first",
    "--ff",
    "--lf",
    "--last-failed",
    "--new-first",
    "--nf",
    "--stepwise",
    "--stepwise-reset",
    "--stepwise-skip",
    "--strict-config",
    "--sw",
    "--sw-reset",
    "--sw-skip",
    "--clean-alluredir",  # would empty the parent's allure results mid-run
    # Without it pytest-json-report stays off, its other options inert; one of
    # them (--json-report-omit) takes several values, so it cannot be dropped.
    "--json-report",
    "--benchmark-autosave",
}
# Unsafe options that take a value (possibly as a separate argv token). Report
# options: the child's outcome reaches the parent's reports through the result
# file, while the child itself, run where the parent was started, would write
# the same report again, truncating the parent's.
# shortcut: pytest's options and those of junitxml, report-log, html, allure,
# json-report, benchmark and xdist only, all long options, matched as whole
# tokens; add another plugin's when it writes a file per run (a short one would
# need argparse's clustering rules: -vX is -v -X). pytest-benchmark still makes
# its storage directory, empty, in the child, as in every run;
# --benchmark-storage stays for --benchmark-compare.
_CHILD_UNSAFE_VALUE_OPTS = {
    "--basetemp",
    "--lfnf",
    "--last-failed-no-failures",
    "--junitxml",
    "--junit-xml",
    "--report-log",
    "--html",
    "--alluredir",
    "--benchmark-json",
    "--benchmark-save",
    "--pastebin",  # the child's session is part of the parent's paste
}
# Unsafe options whose value is optional: as in the parent's own parse, the
# next token is their value unless it is an option.
_CHILD_UNSAFE_OPTIONAL_VALUE_OPTS = {
    "--debug",  # its trace file is opened for writing at startup, like a log file
    "--benchmark-histogram",
    "--benchmark-cprofile-dump",
}


def _read_arg_files(args: typing.Iterable[str], config: pytest.Config) -> typing.Iterator[str]:
    """*args* with each ``@file`` that pytest read as more arguments (pytest
    8.2+) replaced by the file's lines, one argument each, as argparse reads
    them. One that pytest took as a test target stays, for the positional
    filter, and so does one that can no longer be read: the child then fails on
    it as pytest would."""
    if pytest.version_tuple < (8, 2):
        yield from args
        return
    for arg in args:
        if not arg.startswith("@") or arg in (config.option.file_or_dir or []):
            yield arg
            continue
        # argparse's encoding, the locale's before Python 3.12.
        fs_encoding = sys.version_info >= (3, 12)
        try:
            text = (config.invocation_params.dir / arg[1:]).read_text(
                encoding=sys.getfilesystemencoding() if fs_encoding else None,
                errors=sys.getfilesystemencodeerrors() if fs_encoding else None,
            )
        except (OSError, UnicodeError):
            yield arg
            continue
        yield from _read_arg_files(text.splitlines(), config)


def _parent_config_args(config: pytest.Config) -> list[str]:
    """The parent's rootdir, conftest cut-off and ini file, which the child
    would look for again from its test's folder: a ``setup.py`` or a pytest
    table there would hide the ones the rest of the run uses. When the parent
    has no ini file, the child may still find one above its test.
    """
    inipath = config.inipath
    cutoff = config.getoption("confcutdir") or (inipath.parent if inipath else config.rootpath)
    args = [f"--rootdir={config.rootpath}", f"--confcutdir={cutoff}"]
    return [*args, "-c", str(inipath)] if inipath else args


def _forwarded_parent_args(config: pytest.Config) -> list[str]:
    """The parent's ini ``addopts``, ``PYTEST_ADDOPTS`` and CLI args, in that
    order (pytest's own) and with ``@file`` arguments read as pytest read them,
    minus positional test targets and options that are meaningless or
    destructive in the isolated child.

    The child re-runs a single nodeid, so everything else about the parent
    invocation — custom ``pytest_addoption`` flags, ``-m``/``-k`` filters,
    verbosity — must carry over; dropping them would silently revert isolated
    tests to option defaults. The child clears its own ini ``addopts``
    (``-o addopts=``) and runs without ``PYTEST_ADDOPTS``, so it receives them
    only through this filter. ``--cov*`` options are forwarded verbatim too
    but neutralized by the trailing ``--no-cov`` the caller appends, so the
    child writes no coverage report or data file of its own; coverage started
    in it as in any subprocess of the run (pytest-cov 6's ``.pth``, coverage's
    ``patch = subprocess``) still adds its lines to the parent's data.
    Positional targets are identified by membership in
    ``config.option.file_or_dir`` (an option *value* that string-equals a
    positional target would be dropped too — a heuristic, but pytest itself
    offers no cleaner split).
    """
    positionals = set(config.option.file_or_dir or [])
    forwarded: list[str] = []
    skip_next = skip_value = False
    for arg in _read_arg_files(
        [
            *config.getini("addopts"),
            *shlex.split(os.environ.get("PYTEST_ADDOPTS", "")),
            # In pytest-xdist's looponfail worker, see pytest_cmdline_main.
            *getattr(config.option, "modulith_parent_args", config.invocation_params.args),
        ],
        config,
    ):
        if skip_next or (skip_value and not arg.startswith("-")):
            skip_next = skip_value = False
            continue
        skip_value = False
        base = arg.split("=", 1)[0]
        if base in _CHILD_UNSAFE_VALUE_OPTS:
            skip_next = "=" not in arg
            continue
        if base in _CHILD_UNSAFE_OPTIONAL_VALUE_OPTS:
            skip_value = "=" not in arg
            continue
        if base in _CHILD_UNSAFE_FLAGS:
            continue
        if arg in positionals:
            continue
        forwarded.append(arg)
    return forwarded


def _stream_text(stream: str | bytes | None) -> str:
    """Best-effort text for a captured child stream.

    ``subprocess.TimeoutExpired`` may carry ``None`` (POSIX) or bytes for a
    stream even when the run was started with ``text=True``.
    """
    if stream is None:
        return ""
    if isinstance(stream, bytes):
        return stream.decode(errors="replace")
    return stream


def _run_to_files(
    argv: list[str], *, env: dict[str, str], cwd: str, timeout: float
) -> tuple[int, str, str]:
    """Run *argv*; return its exit code, stdout and stderr.

    The output goes to temporary files, not pipes: ``subprocess.run`` waits
    for a pipe's EOF, which a descendant that outlives the child and holds the
    pipe never delivers, so a finished child would still stall until the
    timeout. A timeout raises ``TimeoutExpired`` carrying what was written.
    Input is empty: nobody would see what a debugger asks.
    """
    with tempfile.TemporaryFile() as out, tempfile.TemporaryFile() as err:

        def read(stream: typing.IO[bytes]) -> str:
            stream.seek(0)
            return stream.read().decode(errors="replace")

        try:
            completed = subprocess.run(
                argv,
                env=env,
                cwd=cwd,
                stdin=subprocess.DEVNULL,
                stdout=out,
                stderr=err,
                check=False,
                timeout=timeout,
            )
        except subprocess.TimeoutExpired as exc:
            raise subprocess.TimeoutExpired(
                exc.cmd, exc.timeout, output=read(out), stderr=read(err)
            ) from None
        return completed.returncode, read(out), read(err)


def _shows_output(config: pytest.Config) -> bool:
    """Whether a test's output belongs on the terminal: ``-s``, ``--pdb``, ``--trace``."""
    if config.getoption("capture", "no") == "no":
        return True
    return any(config.getoption(name, False) for name in ("usepdb", "trace"))


def _run_on_terminal(
    argv: list[str], *, env: dict[str, str], cwd: str, timeout: float, capture: Any
) -> int:
    """Run *argv* on pytest's own input and output; return its exit code.

    Without the timeout when somebody sits there: a debugger waits for them, and
    they can press Ctrl-C. ``capture`` is pytest's capture manager, if any.
    """
    if capture is not None:
        capture.suspend(in_=True)
    try:
        limit = None if os.isatty(0) else timeout
        return subprocess.run(argv, env=env, cwd=cwd, check=False, timeout=limit).returncode
    finally:
        if capture is not None:
            capture.resume()


@pytest.hookimpl(tryfirst=True)
def pytest_runtest_protocol(item: pytest.Item, nextitem: pytest.Item | None) -> bool | None:
    """Run ``@pytest.mark.modulith_isolated`` tests in a fresh subprocess.

    True isolation: import-time side effects and global state from other
    tests can't leak in. We re-invoke pytest on this single test in a child
    process (guarded by an env var to prevent infinite recursion), then
    synthesize a report from the child's exit code and the outcome it
    records to a private result file, so a skip or xfail stays one and a
    child that ran no test, or exited before the test finished, fails.
    Setup and teardown reports bracket that call report, and other plugins'
    hooks for each phase run, as in pytest's own protocol (see
    ``_phase_hook``). Retries (``--reruns``) happen inside the child; only the
    attempt it finishes with decides the outcome. Returning ``None`` for
    every other case hands control straight back to pytest's default
    protocol, so unmarked tests are completely unaffected.

    The child inherits the parent invocation's options (see
    ``_forwarded_parent_args``) and its rootdir, conftest cut-off and ini file
    (see ``_parent_config_args``), loads this plugin and pytest-xdist under the
    parent's names and runs in-process under xdist
    (see ``_child_plugin_args``), runs in the directory the parent was
    started in, as an inline test does, and is killed after
    ``modulith_isolated_timeout`` seconds (ini option, default 300) so one
    hung test can't block the suite forever; it has the terminal when one
    debugs it there (see ``_run_on_terminal``). The launch itself happens
    inside the reported call, so any failure — fork/exec error, timeout,
    nonzero exit — fails only this test item, never the whole session. Ctrl-C
    kills the child and ends the session, as during an inline test.
    """
    if item.get_closest_marker("modulith_isolated") is None:
        return None
    if os.environ.get(_ISOLATION_GUARD) == "1":
        return None  # already inside the child — run normally

    from _pytest.runner import CallInfo

    ihook = item.ihook
    ihook.pytest_runtest_logstart(nodeid=item.nodeid, location=item.location)

    env = dict(os.environ)
    env[_ISOLATION_GUARD] = "1"
    env.pop("PYTEST_ADDOPTS", None)  # forwarded, filtered, in argv instead
    # The child runs where the parent was started, so the relative paths it
    # inherits (-c, --rootdir, --confcutdir, --ignore, ...) resolve as in the
    # parent. Its test is named by its file's path: the nodeid's is relative to
    # the rootdir, and empty when the rootdir is not above the test.
    _, sep, rest = item.nodeid.partition("::")
    argv = [
        sys.executable,
        "-m",
        "pytest",
        *_forwarded_parent_args(item.config),
        *_parent_config_args(item.config),
        f"{item.path}{sep}{rest}",
        *_child_plugin_args(item.config),
        "-p",
        "no:cacheprovider",
        "-o",
        "addopts=",
        "-q",
    ]
    # The child measures one nodeid, so an inherited --cov-fail-under would
    # always trip and fail the isolated test for reasons unrelated to it.
    # Only pass --no-cov when pytest-cov actually armed itself for this run:
    # the option does not exist otherwise and pytest would exit the child 4.
    if item.config.pluginmanager.hasplugin("_cov"):
        argv.append("--no-cov")
    # pytest opens its log file for writing at startup, so a child sharing the
    # parent's would truncate it. The last --log-file wins over every other
    # spelling, the log_file ini key included; the option exists unless the
    # logging plugin is blocked, for the child too.
    if hasattr(item.config.option, "log_file"):
        argv.append(f"--log-file={os.devnull}")

    def _outcome() -> dict[str, Any] | None:
        """Run the child; return its skip/xfail/xpass record, or None for a pass."""
        _phase_hook(item, "pytest_runtest_call")(item=item)
        raw_timeout = item.config.getini("modulith_isolated_timeout")
        try:
            timeout = float(raw_timeout)
        except (TypeError, ValueError):
            raise AssertionError(
                f"invalid modulith_isolated_timeout ini value {raw_timeout!r}: "
                "expected a number of seconds"
            ) from None
        fd, result_path = tempfile.mkstemp(prefix="modulith-isolated-", suffix=".jsonl")
        os.close(fd)
        env[_RESULT_FILE_ENV] = result_path
        run: dict[str, Any] = {
            "env": env,
            "cwd": str(item.config.invocation_params.dir),
            "timeout": timeout,
        }
        shows_output = _shows_output(item.config)
        try:
            try:
                if shows_output:
                    capture = item.config.pluginmanager.getplugin("capturemanager")
                    returncode = _run_on_terminal(argv, **run, capture=capture)
                    stdout = stderr = ""
                else:
                    returncode, stdout, stderr = _run_to_files(argv, **run)
            except subprocess.TimeoutExpired as exc:
                raise AssertionError(
                    f"isolated subprocess for {item.nodeid} timed out after "
                    f"{timeout}s (tune via the modulith_isolated_timeout ini "
                    f"option)\n"
                    f"--- stdout ---\n{_stream_text(exc.stdout)}\n"
                    f"--- stderr ---\n{_stream_text(exc.stderr)}"
                ) from exc
            with open(result_path, encoding="utf-8") as fh:
                records = [json.loads(line) for line in fh if line.strip()]
        finally:
            os.unlink(result_path)
        if shows_output:
            # The terminal has the rest. A report file, such as junitxml, has only this.
            stdout = "\n".join(str(r["longrepr"]) for r in records if r["outcome"] == "failed")
        if returncode != 0:
            raise AssertionError(
                f"isolated subprocess for {item.nodeid} exited "
                f"{returncode}\n"
                f"--- stdout ---\n{stdout}\n"
                f"--- stderr ---\n{stderr}"
            )
        # The child retries on its own under pytest-rerunfailures and logs each
        # superseded attempt as a "rerun" report; only the last attempt decides.
        records = [r for r in records if r["outcome"] != "rerun"]
        if not records:
            raise AssertionError(
                f"isolated subprocess for {item.nodeid} exited 0 without running "
                "the test (a child-side plugin or option deselected or "
                "suppressed it)\n"
                f"--- stdout ---\n{stdout}\n"
                f"--- stderr ---\n{stderr}"
            )
        # A setup skip or xfail writes a non-passed record and no call record;
        # a passed setup with no call record means the body ended the child.
        if not any(r["when"] == "call" or r["outcome"] != "passed" for r in records):
            raise AssertionError(
                f"isolated subprocess for {item.nodeid} exited 0 before the test "
                "finished (the test body ended the process, e.g. os._exit(0) or "
                "pytest.exit(returncode=0))\n"
                f"--- stdout ---\n{stdout}\n"
                f"--- stderr ---\n{stderr}"
            )
        return next(
            (r for r in records if r["outcome"] != "passed" or r["wasxfail"] is not None),
            None,
        )

    # As in pytest's runner: Ctrl-C ends the session, after subprocess.run has
    # killed the child, instead of failing only the test it interrupted.
    reraise = (pytest.exit.Exception, KeyboardInterrupt)

    def _report_phase(
        when: typing.Literal["setup", "teardown"], func: Callable[[], None]
    ) -> pytest.TestReport:
        phase = CallInfo.from_call(func, when=when, reraise=reraise)
        phase_report: pytest.TestReport = ihook.pytest_runtest_makereport(item=item, call=phase)
        ihook.pytest_runtest_logreport(report=phase_report)
        return phase_report

    # Each phase runs its hooks, then makereport and logreport, in the order of
    # _pytest.runner.runtestprotocol: plugins carry per-test state from one to
    # the next (pytest-rerunfailures starts its per-attempt state on the setup
    # report, pytest-json-report reads in makereport what its phase hook made).
    if _report_phase("setup", lambda: _phase_hook(item, "pytest_runtest_setup")(item=item)).passed:
        call = CallInfo.from_call(_outcome, when="call", reraise=reraise)
        item.stash[_CHILD_RECORD] = call.result if call.excinfo is None else None
        report = ihook.pytest_runtest_makereport(item=item, call=call)
        del item.stash[_CHILD_RECORD]
        ihook.pytest_runtest_logreport(report=report)
    # The whole teardown hook, pytest's runner included: its teardown_exact
    # reconciles the fixture stack to nextitem (or the next item's setup trips
    # "previous item was not torn down properly") and needs no setup of this
    # item. A finalizer that fails is this item's teardown error, as inline.
    _report_phase("teardown", lambda: ihook.pytest_runtest_teardown(item=item, nextitem=nextitem))
    ihook.pytest_runtest_logfinish(nodeid=item.nodeid, location=item.location)
    return True


__all__ = [
    "ModulithTestApp",
    "Scenario",
    "eventually",
    "modulith_app",
    "modulith_database",
    "modulith_module",
    "scenario",
]
