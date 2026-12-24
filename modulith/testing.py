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

Three primary fixtures:

  modulith_app    — fresh runtime per test, in-memory bus, no I/O
  modulith_module — module-isolated tests with mocked dependencies
  scenario        — fluent API for event-driven flow tests

Plus markers:

  @pytest.mark.modulith_isolated — run in a subprocess for true isolation
  @pytest.mark.modulith_no_outbox — disable outbox for this test
"""

from __future__ import annotations as _annotations

import asyncio
import contextlib
import contextvars
import dataclasses
import importlib
import inspect
import json
import math
import os
import shlex
import subprocess
import sys
import tempfile
import threading
import time
import typing
import unittest.mock
import warnings

import pytest

from . import manifest, markers

if typing.TYPE_CHECKING:
    from collections.abc import Callable, Generator, Iterator
    from concurrent.futures import Future
    from typing import Any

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

    def published_events_of_type(self, event_type: type) -> list[Any]:
        """Return only events of the given type — useful for assertions."""
        return [e for e in self.published_events if isinstance(e, event_type)]

    def reset(self) -> None:
        """Clear all captured state."""
        self.published_events.clear()
        self.listener_calls.clear()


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
    def modulith_after_event_published(self, event: Any) -> None:
        self._app.published_events.append(event)

    @markers.hookimpl
    def modulith_on_listener_dispatch(self, listener_name: str, event: Any) -> None:
        self._app.listener_calls.append((listener_name, event))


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


def _in_package(name: str, package: str) -> bool:
    return name == package or name.startswith(package + ".")


# Modules whose listeners a fixture's reset dropped: a module still loaded
# afterwards never registers them again.
_dropped_listener_modules: set[str] = set()
# Warnings the next modulith_app gives, see _redeclared_tables.
_redeclarations: list[str] = []


def _note_dropped_listeners() -> None:
    """Remember where the listeners the runtime holds now were declared."""
    from .runtime import _runtime

    handlers = [handler for _, handler in _runtime._pending_listeners]
    bus = _runtime._event_bus
    if bus is not None:
        handlers += [h for kind in bus.registered_event_types() for h in bus.listeners_for(kind)]
    _dropped_listener_modules.update(getattr(handler, "__module__", "") for handler in handlers)


def _redeclared_tables(package: str, dropped: dict[str, Any]) -> list[str]:
    """A warning for each application module still loaded that holds a SQLAlchemy
    ``MetaData`` on which the ``dropped`` modules declared tables: imported
    again, they declare each table a second time, which SQLAlchemy refuses."""
    sqlalchemy = sys.modules.get("sqlalchemy")
    if sqlalchemy is None or not dropped:
        return []
    holders: dict[int, str] = {}
    for name, module in list(sys.modules.items()):
        if _in_package(name, package):
            for value in getattr(module, "__dict__", {}).values():
                metadata = vars(value).get("metadata") if isinstance(value, type) else value
                if isinstance(metadata, sqlalchemy.MetaData):
                    holders.setdefault(id(metadata), name)
    redeclared: dict[str, dict[str, str]] = {}
    for name, module in sorted(dropped.items()):
        for value in getattr(module, "__dict__", {}).values():
            mapped = isinstance(value, type)
            table = vars(value).get("__table__") if mapped else value
            if isinstance(table, sqlalchemy.Table) and id(table.metadata) in holders:
                tables = redeclared.setdefault(holders[id(table.metadata)], {})
                tables.setdefault(table.key, value.__module__ if mapped else name)
    return [
        f"{holder} was imported before modulith_app started, at the top of a conftest.py or test "
        f"file or in another fixture, so it stays loaded while "
        f"{', '.join(sorted(set(tables.values())))} is imported again in every test. A test that "
        "does so now fails with SQLAlchemy's "
        + ", ".join(f"\"Table '{table}' is already defined\"" for table in sorted(tables))
        + f". Import {holder} inside the tests, or in a fixture that requests modulith_app."
        for holder, tables in redeclared.items()
    ]


@pytest.fixture
def modulith_app() -> Iterator[ModulithTestApp]:
    """Provide a fresh modulith runtime for each test.

    Resets the global runtime singleton, registers an event-capturing spy
    plugin, and yields a handle exposing what was published and dispatched.
    On teardown the runtime is reset again and every module of the
    application package first imported during the test is dropped from
    ``sys.modules``, and from its parent package's attributes, which ``from
    pkg import mod`` reads first, so import-time state can't leak into the
    next test. The
    package is the one the test configured or bootstrapped (``configure(package=...)``
    or the resolved ``Configuration.package``). For a test that did neither,
    it is the package bootstrap would resolve from ``[tool.modulith] package``,
    ``MODULITH_PACKAGE`` or ``[project] name``; with none of those set, nothing
    is purged. Third-party, stdlib and ``modulith``'s own modules are
    never dropped: libraries such as SQLAlchemy cannot be re-imported, and
    ``modulith``'s identity backs the runtime singleton and other global state.

    Two consequences of the delete-and-reimport strategy for the application's
    modules: a re-import yields *new* class objects (``isinstance`` checks
    against instances created in an earlier test fail), and an application
    module whose import-time side effects register against a persistent
    external registry (e.g. a prometheus_client-style collector) can crash on
    re-registration in a later test. Import such modules at collection time
    (module scope / conftest), before this fixture's snapshot, so they are
    never deleted.

    The reverse trap is a module imported at collection time that others
    register against: the SQLAlchemy ``Base`` a conftest imports keeps the
    tables of the models each test imports again. The fixture warns when it
    sees that. Import such a module inside the tests, or in a fixture that
    requests this one.
    """
    from .runtime import _runtime

    while _redeclarations:
        warnings.warn(_redeclarations.pop(), RuntimeWarning, stacklevel=1)
    snapshot = set(sys.modules)
    _note_dropped_listeners()
    _runtime._reset_for_testing()

    test_app = ModulithTestApp()
    _runtime._extra_plugins.append(_SpyPlugin(test_app))

    try:
        yield test_app
    finally:
        package = _application_package()
        _runtime._reset_for_testing()
        if package:
            dropped = {}
            for name in set(sys.modules) - snapshot:
                if _in_package(name, package):
                    module = dropped[name] = sys.modules.pop(name)
                    parent_name, _, attr = name.rpartition(".")
                    parent = sys.modules.get(parent_name)
                    if parent is not None and vars(parent).get(attr) is module:
                        delattr(parent, attr)
            _redeclarations[:] = _redeclared_tables(package, dropped)


# ---------------------------------------------------------------------------
# Fixture: modulith_module — module-isolated tests
# ---------------------------------------------------------------------------


_UNSET: Any = object()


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
    importers get a stand-in. On exit the original ``sys.modules`` is
    restored exactly.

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
        yield
    finally:
        for name in set(sys.modules) - set(snapshot):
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
    """

    def __init__(self, app: ModulithTestApp) -> None:
        self._app = app
        self._initial_event: Any = None
        self._initial_call: Callable[..., Any] | None = None
        self._initial_call_args: tuple[Any, ...] = ()
        self._initial_call_kwargs: dict[str, Any] = {}
        self._expected_type: type | None = None
        self._predicate: Callable[[Any], bool] | None = None

    def publish(self, event: Any) -> Scenario:
        """Publish an event as the trigger.

        The event is stored and actually published in ``within()`` so the
        rest of the chain (and any test setup) completes first.
        """
        self._initial_event = event
        return self

    def call(self, fn: Callable[..., Any], *args: Any, **kwargs: Any) -> Scenario:
        """Call a function as the trigger (alternative to publish)."""
        self._initial_call = fn
        self._initial_call_args = args
        self._initial_call_kwargs = kwargs
        return self

    def expect_event(self, event_type: type) -> Scenario:
        """Set the expected event type to wait for."""
        self._expected_type = event_type
        return self

    def matching(self, predicate: Callable[[Any], bool]) -> Scenario:
        """Add a predicate that the expected event must satisfy."""
        self._predicate = predicate
        return self

    def within(self, seconds: float) -> Any:
        """Terminal: trigger and poll for the expected event.

        The trigger phase and the poll phase share ONE ``seconds`` budget:
        the deadline is computed before the trigger fires, a ``publish``
        trigger is bounded via ``publish_sync(..., timeout=seconds)``, and a
        coroutine ``call`` trigger gets the remaining budget. A trigger that
        overruns the budget is cancelled (best-effort — the cancellation
        lands at the coroutine's next await point) so it cannot keep running
        on the shared daemon loop and dispatch into a later test's runtime;
        events captured before the overrun are still checked. A miss always
        raises the documented ``AssertionError``, never a bare TimeoutError.

        ``publish_sync`` (and any synchronous trigger function) blocks until
        all listeners — and the events they publish in turn — have been
        dispatched and captured, so the poll loop usually finds the event on
        its first pass. The timeout is a safety net for genuinely async
        fan-out and a clean failure mode when the event never arrives. The
        error lists what was published instead, and names the application
        modules whose listeners are missing because they were imported before
        the test.
        """
        __tracebackhide__ = True
        if self._expected_type is None:
            raise ValueError("call expect_event(...) before within(...)")
        if self._initial_event is None and self._initial_call is None:
            raise ValueError("call publish(...) or call(...) before within(...)")
        if not math.isfinite(seconds) or seconds < 0:
            # A NaN budget makes every `>=` comparison against the deadline
            # False, so the poll loop's break condition never fires — the
            # test hangs forever instead of failing. +/-inf and negative
            # budgets are equally nonsensical. Reject before firing anything.
            raise ValueError(f"seconds must be a finite, non-negative number, got {seconds!r}")

        mark = len(self._app.published_events)
        deadline = time.monotonic() + seconds
        self._fire_trigger(seconds, deadline)

        while True:
            for event in self._app.published_events[mark:]:
                if isinstance(event, self._expected_type) and (
                    self._predicate is None or self._predicate(event)
                ):
                    return event
            if time.monotonic() >= deadline:
                break
            time.sleep(0.01)

        raise AssertionError(
            f"expected event {self._expected_type.__name__} not seen within {seconds}s; "
            + self._published_instead(mark)
            + _unregistered_listeners_hint()
        )

    def _published_instead(self, mark: int) -> str:
        """What the trigger published, for the message of a miss."""
        events = self._app.published_events[mark:]
        if not events:
            return "nothing was published"
        expected = typing.cast("type", self._expected_type)

        def line(event: Any) -> str:
            if isinstance(event, expected):
                return f"\n  {event!r}, which matching() rejected"
            if type(event).__qualname__ == expected.__qualname__:
                return (
                    f"\n  {event!r}, of another {expected.__qualname__} class: import the event "
                    "class inside the test, as each test gets a fresh copy of your modules"
                )
            return f"\n  {event!r}"

        return "published instead:" + "".join(map(line, events))

    def _fire_trigger(self, seconds: float, deadline: float) -> None:
        """Fire the publish/call trigger, bounded by the shared budget.

        ONLY the scenario's own budget overrun is swallowed:
        the trigger is cancelled and ``within()`` falls through to its poll
        loop, which checks whatever was captured before the overrun and
        raises the documented AssertionError on a miss. A TimeoutError
        raised BY the application — the trigger coroutine itself, or a
        listener — is a real failure and propagates; swallowing it would
        produce false-green tests.
        """
        from .sync import PublishSyncTimeout, publish_sync

        __tracebackhide__ = True
        if self._initial_event is not None:
            try:
                publish_sync(self._initial_event, timeout=seconds)
            except PublishSyncTimeout:
                # The trigger overran the shared budget; publish_sync already
                # cancelled the abandoned dispatch. An application-raised
                # TimeoutError is NOT this type and propagates.
                pass
            return

        assert self._initial_call is not None
        result_box: dict[str, Any] = {}

        def _invoke() -> None:
            __tracebackhide__ = True
            try:
                result_box["result"] = self._initial_call(  # type: ignore[misc]
                    *self._initial_call_args, **self._initial_call_kwargs
                )
            except BaseException as exc:  # re-raised on the calling thread below
                result_box["error"] = exc

        # A plain synchronous trigger runs on a background thread so it is
        # bounded by the shared budget like every other trigger kind — called
        # directly on this thread, a stalled trigger would hang within() forever.
        # Python threads can't be force-killed, so an overrun is swallowed
        # (best-effort, matching the coroutine trigger's cancellation) and the
        # thread is left to finish in the background as a daemon. A new thread
        # starts from an empty context, so it runs in a copy of the caller's:
        # the test's ContextVars (a bound outbox session) reach the trigger.
        thread = threading.Thread(
            target=contextvars.copy_context().run, args=(_invoke,), daemon=True
        )
        thread.start()
        thread.join(timeout=max(0.0, deadline - time.monotonic()))

        if thread.is_alive():
            return
        if "error" in result_box:
            raise result_box["error"]
        result = result_box.get("result")
        if inspect.iscoroutine(result):
            self._await_call_trigger(result, deadline)

    @staticmethod
    def _await_call_trigger(coro: Any, deadline: float) -> None:
        """Block on a coroutine trigger, swallowing ONLY the budget overrun.

        A budget overrun cancels the trigger so it cannot outlive this test
        on the shared daemon loop and dispatch into a later test's runtime.
        A TimeoutError raised by the coroutine itself is an application
        failure and propagates.
        """
        from .sync import _get_or_create_loop

        __tracebackhide__ = True
        future: Future[Any] = asyncio.run_coroutine_threadsafe(coro, _get_or_create_loop())
        try:
            future.result(timeout=max(0.0, deadline - time.monotonic()))
        except TimeoutError:
            if future.done() and future.exception() is not None:
                # future.result() re-raised a TimeoutError from the app
                # coroutine itself, not the budget mechanism
                # (concurrent.futures.TimeoutError is an alias of
                # TimeoutError on Python >= 3.11) — a real application
                # failure; surface it.
                raise
            future.cancel()


def _unregistered_listeners_hint() -> str:
    """Names the application modules loaded before the test, whose listeners the
    fixture's reset dropped, for the message of a missed event."""
    package = _application_package()
    names = sorted(
        name
        for name in _dropped_listener_modules
        if package and _in_package(name, package) and name in sys.modules
    )
    if not names:
        return ""
    return (
        f"\nThe listeners in {', '.join(names)} are not registered: a module imported before the "
        "test loses them. Import application code inside the test, not at the top of the test file "
        "or conftest.py: each test gets a fresh copy of your modules."
    )


@pytest.fixture
def scenario(modulith_app: ModulithTestApp) -> Scenario:
    """Provide a fresh Scenario builder bound to the test app."""
    return Scenario(modulith_app)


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
# options would be rejected there as unrecognized, and stepwise depends on
# the cache. ``--basetemp`` is per-run private: pytest WIPES that directory
# at startup, so sharing the parent's would destroy its live tmp artifacts.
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
    """
    with tempfile.TemporaryFile() as out, tempfile.TemporaryFile() as err:

        def read(stream: typing.IO[bytes]) -> str:
            stream.seek(0)
            return stream.read().decode(errors="replace")

        try:
            completed = subprocess.run(
                argv, env=env, cwd=cwd, stdout=out, stderr=err, check=False, timeout=timeout
            )
        except subprocess.TimeoutExpired as exc:
            raise subprocess.TimeoutExpired(
                exc.cmd, exc.timeout, output=read(out), stderr=read(err)
            ) from None
        return completed.returncode, read(out), read(err)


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
    hung test can't block the suite forever. The launch itself happens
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
        try:
            try:
                returncode, stdout, stderr = _run_to_files(
                    argv,
                    env=env,
                    cwd=str(item.config.invocation_params.dir),
                    timeout=timeout,
                )
            except subprocess.TimeoutExpired as exc:
                raise AssertionError(
                    f"isolated subprocess for {item.nodeid} timed out after "
                    f"{timeout}s (tune via the modulith_isolated_timeout ini "
                    f"option)\n"
                    f"--- stdout ---\n{_stream_text(exc.stdout)}\n"
                    f"--- stderr ---\n{_stream_text(exc.stderr)}"
                ) from exc
            if returncode != 0:
                raise AssertionError(
                    f"isolated subprocess for {item.nodeid} exited "
                    f"{returncode}\n"
                    f"--- stdout ---\n{stdout}\n"
                    f"--- stderr ---\n{stderr}"
                )
            with open(result_path, encoding="utf-8") as fh:
                records = [json.loads(line) for line in fh if line.strip()]
        finally:
            os.unlink(result_path)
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
    "modulith_app",
    "modulith_module",
    "scenario",
]
