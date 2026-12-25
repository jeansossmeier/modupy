"""Meta-tests for the modulith pytest plugin (``modulith.testing``).

The plugin ships with modulith and is auto-loaded via the ``pytest11`` entry
point, so its fixtures (``modulith_app``, ``modulith_module``, ``scenario``)
and markers (``modulith_isolated``) are available here without imports. These
tests exercise the plugin's own behavior: event capture, module isolation, the
fluent Scenario API, and subprocess-per-test isolation.

Note: this file deliberately does *not* use ``from __future__ import
annotations`` so that ``@listener`` sees real annotation objects (module-level
event classes), matching how application code is typically written.
"""

import os
<<<<<<< HEAD
import sys
||||||| 4145127
=======
import re
>>>>>>> 26ac8f8
from dataclasses import dataclass
from pathlib import Path

import pytest

from modulith import event, listener, publish, publish_sync
from modulith.decorators import configure

pytest_plugins = "pytester"


# Module-level event types so @listener annotations resolve to real classes.
@event
@dataclass(frozen=True)
class OrderPlaced:
    order_id: str


@event
@dataclass(frozen=True)
class OrderConfirmed:
    order_id: str


def _isolate() -> None:
    """Configure a clean, discovery-free runtime for capture/scenario tests."""
    configure(package="modulith_metatest", auto_discover=False)


# ---------------------------------------------------------------------------
# modulith_app — event capture
# ---------------------------------------------------------------------------


def test_modulith_app_starts_empty(modulith_app) -> None:
    assert modulith_app.published_events == []
    assert modulith_app.listener_calls == []


def test_modulith_app_captures_published_events(modulith_app) -> None:
    _isolate()
    publish_sync(OrderPlaced(order_id="a1"))

    captured = modulith_app.published_events_of_type(OrderPlaced)
    assert captured == [OrderPlaced(order_id="a1")]


def test_modulith_app_captures_listener_dispatch(modulith_app) -> None:
    _isolate()

    @listener
    async def on_placed(evt: OrderPlaced) -> None:
        pass

    publish_sync(OrderPlaced(order_id="b2"))

    assert any(name.endswith("on_placed") for name, _ in modulith_app.listener_calls)
    assert OrderPlaced(order_id="b2") in [evt for _, evt in modulith_app.listener_calls]


_APP_PURGE_TESTS = """
import importlib
import sys

from modulith.decorators import configure
from modulith.runtime import _runtime

BOOTSTRAP = {bootstrap}


def test_first_imports_a_library_and_an_app_module(modulith_app):
    configure(package="purgeapp", auto_discover=False)
    if BOOTSTRAP:
        _runtime.ensure_bootstrapped()
    importlib.import_module("purgelib")
    importlib.import_module("purgeapp.orders")


def test_second_sees_only_the_app_module_purged():
    assert "purgelib" in sys.modules
    assert "purgeapp.orders" not in sys.modules
"""


@pytest.mark.parametrize("bootstrap", [False, True], ids=["configured", "bootstrapped"])
def test_modulith_app_purges_only_the_applications_modules(pytester, bootstrap: bool) -> None:
    """Dropping third-party modules between tests breaks libraries that cannot
    be re-imported (SQLAlchemy's compiled extensions) and strands hooks bound
    to the discarded copy, so teardown removes only the application package's
    modules — whether the package came from ``configure`` or from bootstrap."""
    pytester.makepyfile(purgelib="VALUE = 1\n")
    pytester.mkpydir("purgeapp")
    pytester.mkpydir("purgeapp/orders")
    pytester.makepyfile(test_purge=_APP_PURGE_TESTS.format(bootstrap=bootstrap))

    result = pytester.runpytest_subprocess("-p", "no:cacheprovider")

    result.assert_outcomes(passed=2)


_UNBOOTSTRAPPED_PURGE_TESTS = """
import importlib
import sys


def test_first_imports_an_app_module_without_bootstrapping(modulith_app):
    importlib.import_module("purgeapp.orders")


def test_second_sees_the_app_module_purged():
    assert "purgeapp.orders" not in sys.modules
"""


@pytest.mark.parametrize(
    "pyproject",
    ['[tool.modulith]\npackage = "purgeapp"\n', '[project]\nname = "purgeapp"\nversion = "0"\n'],
    ids=["tool-modulith-package", "project-name"],
)
def test_modulith_app_purges_the_project_package_when_the_test_never_bootstrapped(
    pytester, pyproject: str
) -> None:
    """Application modules a test imported without bootstrapping would otherwise
    enter every later test's snapshot and survive its purge, while the modules
    importing them are dropped and re-imported: tables defined again on a
    surviving SQLAlchemy ``MetaData`` then fail with "already defined"."""
    pytester.makepyprojecttoml(pyproject)
    pytester.mkpydir("purgeapp")
    pytester.mkpydir("purgeapp/orders")
    pytester.makepyfile(test_purge=_UNBOOTSTRAPPED_PURGE_TESTS)

    result = pytester.runpytest_subprocess("-p", "no:cacheprovider")

    result.assert_outcomes(passed=2)


_STALE_ATTRIBUTE_TESTS = """
import sys

import staleapp  # imported at collection time, so in every test's snapshot

from modulith.decorators import configure


def test_first_imports_and_changes_an_app_module(modulith_app):
    configure(package="staleapp", auto_discover=False)
    from staleapp import orders

    orders.HANDLED.append("first")


def test_second_imports_a_fresh_copy(modulith_app):
    configure(package="staleapp", auto_discover=False)
    from staleapp import orders

    assert orders.HANDLED == []
    assert sys.modules["staleapp.orders"] is orders
"""


def test_modulith_app_purges_app_modules_from_their_parent_package(pytester) -> None:
    """``from pkg import mod`` reads the attribute the first import set on the
    retained parent package before it looks at ``sys.modules``. Left in place, a
    later test gets the earlier test's module and its state, while bootstrap
    imports a second copy that the listeners write to."""
    pytester.mkpydir("staleapp")
    pytester.mkpydir("staleapp/orders")
    pytester.makepyfile(**{"staleapp/orders/__init__": "HANDLED: list[str] = []\n"})
    pytester.makepyfile(test_stale=_STALE_ATTRIBUTE_TESTS)

    result = pytester.runpytest_subprocess("-p", "no:cacheprovider")

    result.assert_outcomes(passed=2)


def _write_app(pytester, files: dict[str, str]) -> None:
    """Write ``files`` as the project of the application package ``shop``."""
    for name, text in {
        "pyproject.toml": """\
[project]
name = "shop"
version = "0"

[tool.pytest.ini_options]
testpaths = ["tests"]
pythonpath = ["."]
""",
        "shop/__init__.py": "",
        **files,
    }.items():
        path = pytester.path / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")


_TABLE_APP = {
    "shop/db.py": """\
from sqlalchemy import create_engine
from sqlalchemy.orm import DeclarativeBase

engine = create_engine("sqlite://")


class Base(DeclarativeBase):
    pass
""",
    "shop/orders/__init__.py": "from shop.orders.models import Order\n",
    "shop/orders/models.py": """\
from shop.db import Base
from sqlalchemy.orm import Mapped, mapped_column


class Order(Base):
    __tablename__ = "orders"
    id: Mapped[int] = mapped_column(primary_key=True)
""",
    "tests/test_orders.py": """\
def test_one(modulith_app):
    import shop.orders


def test_two(modulith_app):
    import shop.orders
""",
}


@pytest.mark.parametrize("name", ["Base", "engine"])
def test_modulith_app_names_the_kept_module_behind_a_table_already_defined(
    pytester, name: str
) -> None:
    """SQLAlchemy's error names neither the fixture that imports the models
    again nor the conftest import that keeps the metadata they are on."""
    pytest.importorskip("sqlalchemy")
    _write_app(pytester, {**_TABLE_APP, "tests/conftest.py": f"from shop.db import {name}\n"})

    result = pytester.runpytest_subprocess("-p", "no:cacheprovider")

    result.assert_outcomes(passed=1, failed=1)
    result.stdout.fnmatch_lines(
        [
            "*RuntimeWarning: shop.db was imported before modulith_app started, at the top of a "
            'conftest.py * while shop.orders.models is imported again in every test. * "Table '
            "'orders' is already defined\". Import shop.db inside the tests, or in a fixture that "
            "requests modulith_app."
        ]
    )


@pytest.mark.parametrize(
    "conftest",
    [
        pytest.param("", id="nothing-imported-before"),
        pytest.param("import shop.db\nimport shop.orders\n", id="models-imported-before-too"),
        pytest.param(
            """\
import pytest


@pytest.fixture(autouse=True)
def tables(modulith_app):
    import shop.orders
    from shop.db import Base, engine

    Base.metadata.create_all(engine)
""",
            id="imported-in-a-fixture-on-modulith-app",
        ),
    ],
)
def test_modulith_app_does_not_warn_of_tables_that_are_declared_once(
    pytester, conftest: str
) -> None:
    pytest.importorskip("sqlalchemy")
    _write_app(pytester, {**_TABLE_APP, "tests/conftest.py": conftest})

    result = pytester.runpytest_subprocess("-p", "no:cacheprovider", "-W", "error::RuntimeWarning")

    result.assert_outcomes(passed=2)


# ---------------------------------------------------------------------------
# scenario — fluent event-flow assertions
# ---------------------------------------------------------------------------


def test_scenario_within_returns_matching_event(scenario) -> None:
    _isolate()

    @listener
    async def confirm(evt: OrderPlaced) -> None:
        await publish(OrderConfirmed(order_id=evt.order_id))

    result = (
        scenario.publish(OrderPlaced(order_id="123"))
        .expect_event(OrderConfirmed)
        .matching(lambda e: e.order_id == "123")
        .within(seconds=2)
    )

    assert isinstance(result, OrderConfirmed)
    assert result.order_id == "123"


def test_scenario_within_times_out_when_event_absent(scenario) -> None:
    _isolate()
    # No listener produces OrderConfirmed → the expectation can never be met.
    with pytest.raises(AssertionError):
        (
            scenario.publish(OrderPlaced(order_id="x"))
            .expect_event(OrderConfirmed)
            .within(seconds=0.2)
        )


def test_scenario_miss_lists_what_was_published_instead(scenario) -> None:
    _isolate()

    def trigger() -> None:
        publish_sync(OrderPlaced(order_id="1"))
        publish_sync(OrderConfirmed(order_id="1"))

    with pytest.raises(AssertionError) as caught:
        scenario.call(trigger).expect_event(OrderConfirmed).matching(
            lambda e: e.order_id == "2"
        ).within(seconds=1)
    assert str(caught.value) == (
        "expected event OrderConfirmed not seen within 1s; published instead:\n"
        "  OrderPlaced(order_id='1')\n"
        "  OrderConfirmed(order_id='1'), which matching() rejected"
    )

    with pytest.raises(AssertionError) as caught:
        scenario.call(lambda: None).within(seconds=0)
    assert str(caught.value) == (
        "expected event OrderConfirmed not seen within 0s; nothing was published"
    )


def test_scenario_miss_tells_two_copies_of_an_event_class_apart(scenario) -> None:
    _isolate()

    def another_copy() -> type:
        @event
        @dataclass(frozen=True)
        class OrderConfirmed:
            order_id: str

        OrderConfirmed.__qualname__ = "OrderConfirmed"
        return OrderConfirmed

    with pytest.raises(AssertionError, match="of another OrderConfirmed class: import the event"):
        scenario.publish(another_copy()("1")).expect_event(OrderConfirmed).within(seconds=1)


_EVENT_APP = {
    "shop/events.py": """\
from dataclasses import dataclass

from modulith import event


@event
@dataclass(frozen=True)
class OrderPlaced:
    order_id: str


@event
@dataclass(frozen=True)
class OrderPaid:
    order_id: str
""",
    "shop/orders/__init__.py": """\
from shop.events import OrderPlaced

from modulith import publish


async def place() -> None:
    await publish(OrderPlaced("1"))
""",
    "shop/payments/__init__.py": """\
from shop.events import OrderPaid, OrderPlaced

from modulith import listener, publish


@listener
async def charge(event: OrderPlaced) -> None:
    await publish(OrderPaid(event.order_id))
""",
}
_EVENT_TEST = """


def test_payment(scenario):
    from shop.events import OrderPaid
    from shop.orders import place

    scenario.call(place).expect_event(OrderPaid).within(seconds=1)
"""


def test_scenario_miss_names_the_modules_imported_at_the_top_of_a_test_file(pytester) -> None:
    """Such a module registered its listeners before the fixture's reset and is
    not imported again, in this test or a later one."""
    _write_app(
        pytester,
        {
            **_EVENT_APP,
            "tests/test_a.py": "import shop.payments"
            + _EVENT_TEST
            + "\n\ntest_two = test_payment\n",
        },
    )

    result = pytester.runpytest_subprocess("-p", "no:cacheprovider")

    result.assert_outcomes(failed=2)
    result.stdout.fnmatch_lines(
        [
            "E*expected event OrderPaid not seen within 1s; published instead:",
            "E*OrderPlaced(order_id='1')",
            "E*The listeners in shop.payments are not registered: * Import application code "
            "inside the test, not at the top of the test file or conftest.py: *",
        ]
        * 2
    )
    # Neither the plugin's frames nor its source: the test is all there is to fix.
    result.stdout.no_fnmatch_line("*testing.py*")


def test_scenario_miss_does_not_blame_an_early_import_without_listeners(pytester) -> None:
    _write_app(
        pytester,
        {
            **_EVENT_APP,
            "shop/payments/__init__.py": "",
            "tests/test_a.py": "import shop.events" + _EVENT_TEST,
        },
    )

    result = pytester.runpytest_subprocess("-p", "no:cacheprovider")

    result.assert_outcomes(failed=1)
    result.stdout.no_fnmatch_line("*not registered*")


@pytest.mark.parametrize("trigger", ["call(fail)", "call(afail)"], ids=["def", "async-def"])
def test_a_failing_scenario_trigger_shows_no_plugin_frames(pytester, trigger: str) -> None:
    pytester.makepyfile(
        f"""
        def fail():
            raise LookupError("no such order")

        async def afail():
            fail()

        def test_flow(scenario):
            scenario.{trigger}.expect_event(object).within(seconds=5)
        """
    )

    result = pytester.runpytest_subprocess("-p", "no:cacheprovider")

    result.assert_outcomes(failed=1)
    result.stdout.fnmatch_lines(["*LookupError: no such order"])
    result.stdout.no_fnmatch_line("*testing.py*")


def test_scenario_call_preserves_args_and_kwargs(scenario) -> None:
    _isolate()
    captured: dict[str, str] = {}

    def trigger(a: str, *, b: str) -> None:
        captured["a"] = a
        captured["b"] = b
        publish_sync(OrderConfirmed(order_id=f"{a}-{b}"))

    result = scenario.call(trigger, "x", b="y").expect_event(OrderConfirmed).within(seconds=2)

    assert captured == {"a": "x", "b": "y"}
    assert result.order_id == "x-y"


# ---------------------------------------------------------------------------
# modulith_module — sibling isolation + mocking
# ---------------------------------------------------------------------------


def test_modulith_module_mocks_named_siblings(make_fake_app, modulith_module) -> None:
    import importlib
    import sys
    from unittest.mock import MagicMock

    make_fake_app({"orders": "VALUE = 'real-orders'", "inventory": "VALUE = 'real-inv'"})
    importlib.import_module("fakeapp.inventory")  # load the real modules first
    importlib.import_module("fakeapp.orders")

    assert sys.modules["fakeapp.inventory"].VALUE == "real-inv"

    with modulith_module("fakeapp.orders", mock_modules=["fakeapp.inventory"]):
        assert isinstance(sys.modules["fakeapp.inventory"], MagicMock)
        assert "fakeapp.orders" in sys.modules  # target module preserved

    # sys.modules restored to the real module after exit.
    assert not isinstance(sys.modules["fakeapp.inventory"], MagicMock)
    assert sys.modules["fakeapp.inventory"].VALUE == "real-inv"


def test_modulith_module_reimports_target_after_mocking_siblings(
    make_fake_app, modulith_module
) -> None:
    """A target already imported BEFORE entering isolation keeps bindings
    resolved against its REAL siblings (``from fakeapp.inventory import
    VALUE`` snapshots the name at import time). Leaving the target cached
    while its sibling is swapped for a MagicMock silently defeats the mock —
    ``modulith_module`` must re-import the target itself after installing the
    mocks, so it is already correctly bound by the time the ``with`` body
    runs (no manual reimport needed by the caller)."""
    import importlib
    import sys

    make_fake_app(
        {
            "orders": "from fakeapp.inventory import VALUE\n",
            "inventory": "VALUE = 'real-inv'",
        }
    )
    importlib.import_module("fakeapp.inventory")
    real_orders = importlib.import_module("fakeapp.orders")
    assert real_orders.VALUE == "real-inv"

    with modulith_module("fakeapp.orders", mock_modules=["fakeapp.inventory"]):
        assert not isinstance(sys.modules["fakeapp.orders"].VALUE, str)  # bound to the mock now

    # Restored to the original module object untouched after exit.
    assert sys.modules["fakeapp.orders"] is real_orders
    assert sys.modules["fakeapp.orders"].VALUE == "real-inv"


def test_modulith_module_mock_survives_auto_discovering_bootstrap(
    make_fake_app, modulith_module
) -> None:
    """Bootstrap's auto-discovery walks the app package on disk and imports
    every sibling it finds. A sibling named in ``mock_modules`` must stay the
    mock for the whole block — whether it is reached through ``sys.modules``,
    ``from fakeapp import inventory`` or the target's own import."""
    import importlib
    import sys
    from unittest.mock import MagicMock

    from modulith.decorators import configure
    from modulith.runtime import _runtime

    make_fake_app(
        {
            "orders": "from fakeapp.inventory import VALUE\nfrom fakeapp import inventory\n",
            "inventory": "VALUE = 'real-inv'",
        }
    )
    importlib.import_module("fakeapp.orders")  # real inventory is imported and attached to fakeapp
    real_inventory = sys.modules["fakeapp.inventory"]

    with modulith_module("fakeapp.orders", mock_modules=["fakeapp.inventory"]):
        configure(package="fakeapp")
        _runtime.ensure_bootstrapped()

        assert isinstance(sys.modules["fakeapp.inventory"], MagicMock)
        orders = sys.modules["fakeapp.orders"]
        assert isinstance(orders.VALUE, MagicMock)
        assert isinstance(orders.inventory, MagicMock)
        assert isinstance(importlib.import_module("fakeapp").inventory, MagicMock)

    assert importlib.import_module("fakeapp").inventory is real_inventory


@pytest.mark.parametrize(
    ("misnamed", "meant"),
    [
        ("fakeapp.inventroy", "'fakeapp.inventory'"),
        ("inventory", "'fakeapp.inventory'"),
        ("fakeapp.inventory.tabels", "'fakeapp.inventory.tables'"),
        ("fakeapp.stock", "'fakeapp.contracts', 'fakeapp.inventory'"),
    ],
)
def test_modulith_module_refuses_to_mock_a_module_that_does_not_exist(
    make_fake_app, modulith_module, misnamed: str, meant: str
) -> None:
    """The real module would run in its place, and the test would not say so."""
    import sys

    make_fake_app(
        {"orders": "from fakeapp import inventory\n", "inventory": "", "contracts": ""},
        extra_files={"inventory/tables.py": ""},
    )

    with (
        pytest.raises(ValueError, match=re.escape(f"mock_modules names {misnamed!r}")) as raised,
        modulith_module("fakeapp.orders", mock_modules=[misnamed]),
    ):
        pytest.fail("the block ran")

    assert str(raised.value).endswith(f"Name the module to mock in full: {meant}")
    assert misnamed not in sys.modules


def test_modulith_module_unloads_the_project_and_not_its_libraries(
    make_fake_app, modulith_module, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """SQLAlchemy, for one, fails when it is imported a second time."""
    import importlib
    import sys

    monkeypatch.delitem(sys.modules, "colorsys", raising=False)
    monkeypatch.syspath_prepend(tmp_path)
    (tmp_path / "fakemain.py").write_text("from fakeapp import orders\n")
    make_fake_app({"orders": "import colorsys\n", "inventory": ""})

    with modulith_module("fakeapp.orders", mock_modules=["fakeapp.inventory"]):
        library = importlib.import_module("fakemain").orders.colorsys

    assert sys.modules["colorsys"] is library
    assert "fakemain" not in sys.modules  # it holds the block's copy of the application
    assert "fakeapp.orders" not in sys.modules
    assert "fakeapp.inventory" not in sys.modules


def test_modulith_module_mocks_what_is_not_there_and_is_needed(
    make_fake_app, modulith_module
) -> None:
    """A library that is not installed, and a module that a build step generates."""
    make_fake_app(
        {"orders": "from no_such_library import Client\nfrom fakeapp.generated import VERSION\n"}
    )

    with modulith_module("fakeapp.orders", mock_modules=["no_such_library", "fakeapp.generated"]):
        from fakeapp import orders

        orders.Client().send(orders.VERSION)


def test_modulith_module_reenters_when_target_already_declared_a_manifest(
    make_fake_app, modulith_module
) -> None:
    """CHANGELOG.md advertises modulith_module as clearing manifests between
    uses. A target module whose manifest was already declared before entering
    isolation — an earlier import in the same process, or a second use of the
    fixture for the same target across two tests — must reimport cleanly
    instead of hitting declare_module's 'already declared' guard."""
    import importlib

    from modulith.manifest import get_manifest

    make_fake_app(
        {"orders": "from . import _manifest\n"},
        extra_files={
            "orders/_manifest.py": (
                "from modulith.manifest import declare_module\ndeclare_module()\n"
            ),
        },
    )
    importlib.import_module("fakeapp.orders")
    original_manifest = get_manifest("fakeapp.orders")
    assert original_manifest is not None

    with modulith_module("fakeapp.orders"):
        pass

    with modulith_module("fakeapp.orders"):
        pass

    # Restored exactly, like sys.modules — the pre-block manifest survives.
    assert get_manifest("fakeapp.orders") is original_manifest


# ---------------------------------------------------------------------------
# @pytest.mark.modulith_isolated — subprocess-per-test isolation
# ---------------------------------------------------------------------------


@pytest.mark.modulith_isolated
def test_isolated_marker_runs_in_subprocess() -> None:
    # If the marker worked, this test was re-run in a dedicated subprocess
    # with the guard env var set. If it ran inline (no isolation), the guard
    # is absent and this assertion fails — so a pass *proves* isolation.
    assert os.environ.get("MODULITH_ISOLATED_SUBPROCESS") == "1"


def test_isolated_marker_survives_a_parent_run_under_coverage(tmp_path) -> None:
    """The isolated child re-runs a single nodeid. Forwarding the parent's
    ``--cov*`` options unchanged made pytest-cov re-apply the parent's
    ``--cov-fail-under`` to that one test's coverage, so the child exited 1
    and the marker failed for any downstream project whose CI runs
    ``pytest --cov``. Modelled as a downstream project: a normal test covers
    the package fully (the parent's own gate passes), and an isolated test
    alone would never reach the threshold."""
    import subprocess
    import sys

    (tmp_path / "pkg").mkdir()
    (tmp_path / "pkg" / "__init__.py").write_text(
        "def used():\n    return 1\n\n\ndef also_used():\n    return 2\n", encoding="utf-8"
    )
    (tmp_path / "test_downstream.py").write_text(
        "import os\n"
        "import pytest\n"
        "import pkg\n"
        "\n"
        "def test_covers_everything():\n"
        "    assert pkg.used() == 1\n"
        "    assert pkg.also_used() == 2\n"
        "\n"
        "@pytest.mark.modulith_isolated\n"
        "def test_isolated():\n"
        "    assert os.environ.get('MODULITH_ISOLATED_SUBPROCESS') == '1'\n",
        encoding="utf-8",
    )

    completed = subprocess.run(
        [sys.executable, "-m", "pytest", "-q", "--cov=pkg", "--cov-fail-under=100"],
        cwd=str(tmp_path),
        capture_output=True,
        text=True,
        check=False,
    )

    assert completed.returncode == 0, completed.stdout + completed.stderr
    assert "2 passed" in completed.stdout


_ISOLATED_OUTCOMES = """
import pytest

@pytest.mark.modulith_isolated
def test_passes():
    pass

@pytest.mark.modulith_isolated
@pytest.mark.skip(reason="declared skip")
def test_marked_skip():
    raise AssertionError("body must not run")

@pytest.mark.modulith_isolated
@pytest.mark.skipif(True, reason="platform gate")
def test_skipif():
    raise AssertionError("body must not run")

@pytest.mark.modulith_isolated
def test_imperative_skip():
    pytest.skip("optional dependency missing")

@pytest.mark.modulith_isolated
@pytest.mark.xfail(reason="known bug")
def test_xfail():
    raise AssertionError("known failure")

@pytest.mark.modulith_isolated
@pytest.mark.xfail(reason="fixed upstream")
def test_xpass():
    pass

@pytest.mark.modulith_isolated
@pytest.mark.xfail(reason="must stay broken", strict=True)
def test_strict_xpass():
    pass
"""


def test_isolated_test_reports_the_childs_skip_and_xfail_outcomes(pytester) -> None:
    """The isolated body runs in the child, so the parent never evaluates
    skip/xfail marks. A child that skipped or xfailed exits 0; reading only
    the exit code reported those tests as PASSED although their bodies never
    ran (or failed as expected)."""
    pytester.makepyfile(test_outcomes=_ISOLATED_OUTCOMES)

    result = pytester.runpytest("-rsxX")

    result.assert_outcomes(passed=1, skipped=3, xfailed=1, xpassed=1, failed=1)
    result.stdout.fnmatch_lines_random(
        [
            "SKIPPED*test_outcomes.py:*: declared skip",
            "SKIPPED*test_outcomes.py:*: platform gate",
            "SKIPPED*test_outcomes.py:*: optional dependency missing",
            "XFAIL*test_xfail*known bug",
            "XPASS*test_xpass*fixed upstream",
            "*XPASS(strict)*must stay broken*",
        ]
    )


_CHILD_OUTCOMES_IN_THE_REPORT = {
    "test_passes": ("passed", None),
    "test_marked_skip": ("skipped", None),
    "test_skipif": ("skipped", None),
    "test_imperative_skip": ("skipped", None),
    "test_xfail": ("skipped", "known bug"),
    "test_xpass": ("passed", "fixed upstream"),
    "test_strict_xpass": ("failed", None),
}


_RECORD_CALL_REPORT = """
import json

import pytest

def record(item, report):
    if report.when == "call":
        with open("seen.jsonl", "a") as fh:
            seen = [item.name, report.outcome, getattr(report, "wasxfail", None)]
            fh.write(json.dumps(seen) + "\\n")
"""

_CONFTEST_WRAPPER = """
@pytest.hookimpl({options})
def pytest_runtest_makereport(item, call):
    report = yield
    record(item, report)
    return report
"""

_PLUGIN_WRAPPER = """
class Recorder:
    @pytest.hookimpl(wrapper=True, trylast=True)
    def pytest_runtest_makereport(self, item, call):
        report = yield
        record(item, report)
        return report

def pytest_configure(config):
    config.pluginmanager.register(Recorder())
"""


@pytest.mark.parametrize(
    "wrapper",
    [
        _CONFTEST_WRAPPER.format(options="wrapper=True"),
        _CONFTEST_WRAPPER.format(options="wrapper=True, trylast=True"),
        _PLUGIN_WRAPPER,
    ],
    ids=["conftest", "conftest-trylast", "trylast-plugin-registered-in-configure"],
)
def test_makereport_wrappers_see_the_childs_outcome(pytester, wrapper: str) -> None:
    """A plugin that reads the call report in its makereport wrapper, as
    allure-pytest does, gets the child's skip, xfail or xpass, not the
    parent's pass, even from a ``trylast`` wrapper registered after
    modulith's, which pluggy runs inside it."""
    import json

    pytester.makeconftest(_RECORD_CALL_REPORT + wrapper)
    pytester.makepyfile(test_outcomes=_ISOLATED_OUTCOMES)

    result = pytester.runpytest()

    result.assert_outcomes(passed=1, skipped=3, xfailed=1, xpassed=1, failed=1)
    lines = (pytester.path / "seen.jsonl").read_text().splitlines()
    seen = {name: (outcome, wasxfail) for name, outcome, wasxfail in map(json.loads, lines)}
    assert seen == _CHILD_OUTCOMES_IN_THE_REPORT


def test_plain_makereport_hooks_run_for_every_phase_of_an_isolated_test(pytester) -> None:
    """A plugin's plain makereport hook runs for each phase of an isolated
    test, as of an inline one, whatever outcome its child had."""
    pytester.makeconftest(
        """
        import os

        def pytest_runtest_makereport(item, call):
            if os.environ.get("MODULITH_ISOLATED_SUBPROCESS") != "1":
                with open("phases.txt", "a") as fh:
                    fh.write(f"{item.name} {call.when}\\n")
        """
    )
    pytester.makepyfile(test_outcomes=_ISOLATED_OUTCOMES)

    result = pytester.runpytest()

    result.assert_outcomes(passed=1, skipped=3, xfailed=1, xpassed=1, failed=1)
    phases: dict[str, list[str]] = {}
    for line in (pytester.path / "phases.txt").read_text().splitlines():
        name, when = line.split()
        phases.setdefault(name, []).append(when)
    assert phases == {name: ["setup", "call", "teardown"] for name in _CHILD_OUTCOMES_IN_THE_REPORT}


def test_allure_records_the_childs_outcome(pytester) -> None:
    """allure-pytest takes a test's status from the report its makereport
    wrapper gets, so an isolated skip was recorded as passed."""
    import json

    pytest.importorskip("allure_pytest")
    pytester.makepyfile(test_outcomes=_ISOLATED_OUTCOMES)

    result = pytester.runpytest("--alluredir=allure")

    result.assert_outcomes(passed=1, skipped=3, xfailed=1, xpassed=1, failed=1)
    results = [json.loads(p.read_text()) for p in (pytester.path / "allure").glob("*-result.json")]
    assert {r["name"]: r["status"] for r in results} == {
        "test_passes": "passed",
        "test_marked_skip": "skipped",
        "test_skipif": "skipped",
        "test_imperative_skip": "skipped",
        "test_xfail": "skipped",
        "test_xpass": "passed",
        "test_strict_xpass": "failed",
    }


def test_isolated_child_whose_descendant_holds_the_pipes_does_not_stall_the_parent(
    pytester,
) -> None:
    """A descendant that outlives the child and keeps its output open must not
    make the parent wait for it: the child exited, so its outcome stands."""
    pytester.makeini(
        """
        [pytest]
        modulith_isolated_timeout = 45
        """
    )
    pytester.makepyfile(
        test_holder="""
        import subprocess
        import sys
        import pytest

        @pytest.mark.modulith_isolated
        def test_leaves_a_descendant(capfd):
            with capfd.disabled():  # the descendant gets the child's real pipes
                subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
        """
    )

    result = pytester.runpytest()

    result.assert_outcomes(passed=1)


@pytest.mark.skipif(sys.platform == "win32", reason="sends SIGINT")
def test_ctrl_c_during_an_isolated_test_stops_the_child_and_the_session(pytester) -> None:
    """Ctrl-C while the parent waits for an isolated child ends the session as
    it does during an inline test, exit 2 and nothing after it run, and kills
    the child even when only the parent got the signal."""
    import signal
    import subprocess
    import time

    pytester.makeini("[pytest]\n")
    pytester.makepyfile(
        test_interrupt="""
        import os
        import pathlib
        import time

        import pytest

        @pytest.mark.modulith_isolated
        def test_a_waits():
            pathlib.Path("child.pid.tmp").write_text(str(os.getpid()))
            pathlib.Path("child.pid.tmp").rename("child.pid")
            time.sleep(60)

        def test_b_after():
            pathlib.Path("after-ran").touch()
        """
    )
    pid_file = pytester.path / "child.pid"
    proc = subprocess.Popen(
        [sys.executable, "-m", "pytest", "test_interrupt.py"],
        cwd=pytester.path,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    try:
        deadline = time.monotonic() + 60
        while not pid_file.exists() and proc.poll() is None and time.monotonic() < deadline:
            time.sleep(0.05)
        assert pid_file.exists(), "the isolated child never started"
        proc.send_signal(signal.SIGINT)
        output, _ = proc.communicate(timeout=60)
    finally:
        proc.kill()

    assert proc.returncode == pytest.ExitCode.INTERRUPTED, output
    assert not (pytester.path / "after-ran").exists()
    child = int(pid_file.read_text())
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        try:
            os.kill(child, 0)
        except ProcessLookupError:
            break
        time.sleep(0.05)
    else:
        os.kill(child, signal.SIGKILL)
        raise AssertionError("the isolated child outlived the interrupted session")


def test_isolated_child_that_runs_no_test_fails_the_parent(pytester) -> None:
    """A plugin can end the child with exit 0 without running the test (for
    example one that suppresses pytest's no-tests-ran exit code). The parent
    must fail the test rather than read the clean exit as a pass."""
    pytester.makeconftest(
        """
        import os

        def pytest_collection_modifyitems(config, items):
            if os.environ.get("MODULITH_ISOLATED_SUBPROCESS") == "1":
                config.hook.pytest_deselected(items=list(items))
                items[:] = []

        def pytest_sessionfinish(session):
            if os.environ.get("MODULITH_ISOLATED_SUBPROCESS") == "1":
                session.exitstatus = 0
        """
    )
    pytester.makepyfile(
        test_no_run="""
        import pytest

        @pytest.mark.modulith_isolated
        def test_isolated():
            pass
        """
    )

    result = pytester.runpytest()

    result.assert_outcomes(failed=1)
    result.stdout.fnmatch_lines(
        ["*isolated subprocess for test_no_run.py::test_isolated exited 0 without running*"]
    )


def test_isolated_child_that_exits_0_before_finishing_the_test_fails_the_parent(
    pytester,
) -> None:
    """A body that ends the child with exit 0 (``os._exit(0)`` in a worker
    entrypoint, ``pytest.exit(returncode=0)``) leaves only the setup record
    behind. The body never finished, so the parent must not report a pass;
    a setup-phase skip or xfail still leaves no call record and keeps its
    outcome."""
    pytester.makepyfile(
        test_early_exit="""
        import os
        import pytest

        @pytest.mark.modulith_isolated
        def test_os_exit():
            os._exit(0)

        @pytest.mark.modulith_isolated
        def test_pytest_exit():
            pytest.exit("stop here", returncode=0)

        @pytest.mark.modulith_isolated
        @pytest.mark.skip(reason="declared skip")
        def test_setup_skip():
            raise AssertionError("body must not run")

        @pytest.mark.modulith_isolated
        @pytest.mark.xfail(run=False, reason="never run")
        def test_setup_xfail():
            raise AssertionError("body must not run")
        """
    )

    result = pytester.runpytest("-rsx")

    result.assert_outcomes(failed=2, skipped=1, xfailed=1)
    result.stdout.fnmatch_lines_random(
        [
            "*isolated subprocess for test_early_exit.py::test_os_exit exited 0 "
            "before the test finished*",
            "*isolated subprocess for test_early_exit.py::test_pytest_exit exited 0 "
            "before the test finished*",
            "SKIPPED*test_early_exit.py:*: declared skip",
            "XFAIL*test_setup_xfail*never run",
        ]
    )


@pytest.mark.parametrize(
    ("ini_addopts", "cli_args", "autoload_env"),
    [
        pytest.param("-p modulith.testing", [], True, id="ini-module-path"),
        pytest.param("-p modulith", [], True, id="ini-entry-point-name"),
        pytest.param("", ["-p", "modulith.testing"], True, id="cli-module-path"),
        pytest.param(
            "--disable-plugin-autoload -p modulith.testing",
            [],
            False,
            id="ini-autoload-flag",
            marks=pytest.mark.skipif(
                pytest.version_tuple < (8, 4),
                reason="--disable-plugin-autoload is new in pytest 8.4",
            ),
        ),
    ],
)
def test_isolated_tests_run_when_the_plugin_is_loaded_explicitly(
    pytester, monkeypatch, ini_addopts: str, cli_args: list[str], autoload_env: bool
) -> None:
    """A project that disables plugin autoload loads this plugin with ``-p``.
    The child clears ini ``addopts``, so it must still receive the plugin (and
    not a second copy under another name); otherwise it never records an
    outcome and every isolated test fails."""
    from pathlib import Path

    monkeypatch.setenv("PYTHONPATH", str(Path(__file__).resolve().parents[1]))
    if autoload_env:
        monkeypatch.setenv("PYTEST_DISABLE_PLUGIN_AUTOLOAD", "1")
    else:
        monkeypatch.delenv("PYTEST_DISABLE_PLUGIN_AUTOLOAD", raising=False)
    pytester.makeini(f"[pytest]\naddopts = {ini_addopts}\n")
    pytester.makepyfile(
        test_explicit="""
        import os
        import pytest

        @pytest.mark.modulith_isolated
        def test_runs_isolated():
            assert os.environ.get("MODULITH_ISOLATED_SUBPROCESS") == "1"

        @pytest.mark.modulith_isolated
        def test_skips_isolated():
            pytest.skip("child outcome")
        """
    )

    result = pytester.runpytest(*cli_args, "-rs")

    result.assert_outcomes(passed=1, skipped=1)
    result.stdout.fnmatch_lines(["SKIPPED*test_explicit.py:*: child outcome"])


def test_isolated_child_receives_the_ini_addopts(pytester) -> None:
    """An ini ``addopts`` option reaches an isolated test as it reaches an
    inline one, after the same filter as the CLI's: ``--lf`` needs the cache
    plugin the child disables and would make the child exit 4."""
    pytester.makeconftest(
        """
        def pytest_addoption(parser):
            parser.addoption("--flavor", default="plain")
        """
    )
    # Not UserWarning: since pytest 9.2 an ini -W error filter already applies
    # to config-time warnings, as pytest-asyncio's about an unset (or, before
    # 0.24, unknown) asyncio_default_fixture_loop_scope.
    pytester.makeini("[pytest]\naddopts = --flavor=spicy --lf -W error::RuntimeWarning\n")
    pytester.makepyfile(
        test_addopts="""
        import warnings

        import pytest

        def test_inline(request):
            assert request.config.getoption("flavor") == "spicy"

        @pytest.mark.modulith_isolated
        def test_isolated(request):
            assert request.config.getoption("flavor") == "spicy"
            with pytest.raises(RuntimeWarning):
                warnings.warn("an error under the ini -W", RuntimeWarning)
        """
    )

    result = pytester.runpytest()

    result.assert_outcomes(passed=2)


def test_isolated_outcomes_survive_a_user_junitxml(pytester) -> None:
    """The child's outcome travels on a channel of its own, not on a junit
    report; the user's report must still record the isolated skip and xfail."""
    import xml.etree.ElementTree as ET

    pytester.makepyfile(
        test_junit="""
        import pytest

        @pytest.mark.modulith_isolated
        def test_passes():
            pass

        @pytest.mark.modulith_isolated
        def test_imperative_skip():
            pytest.skip("optional dependency missing")

        @pytest.mark.modulith_isolated
        @pytest.mark.xfail(reason="known bug")
        def test_xfail():
            raise AssertionError("known failure")
        """
    )
    xml_path = pytester.path / "report.xml"

    result = pytester.runpytest(f"--junitxml={xml_path}")

    result.assert_outcomes(passed=1, skipped=1, xfailed=1)
    cases = {case.get("name"): case for case in ET.parse(xml_path).getroot().iter("testcase")}
    skips = {
        name: skipped.get("message")
        for name, case in cases.items()
        if (skipped := case.find("skipped")) is not None
    }
    assert skips == {
        "test_imperative_skip": "optional dependency missing",
        "test_xfail": "known bug",
    }
    assert set(cases) == {"test_passes", "test_imperative_skip", "test_xfail"}


@pytest.mark.parametrize(
    "junit_args",
    [
        pytest.param(["--junitxml=report.xml"], id="junitxml-equals"),
        pytest.param(["--junit-xml=report.xml"], id="junit-xml-equals"),
        pytest.param(["--junitxml", "report.xml"], id="junitxml-separate"),
    ],
)
def test_isolated_child_writes_no_junit_report_under_the_rootdir(
    pytester, monkeypatch, junit_args: list[str]
) -> None:
    """The child runs from the rootdir, so a relative --junitxml forwarded to it
    would leave a stray report there while the parent writes its own relative to
    the directory pytest was started in."""
    import xml.etree.ElementTree as ET

    pytester.makeini("[pytest]\n")
    pytester.makepyfile(
        test_junit_dir="""
        import pytest

        @pytest.mark.modulith_isolated
        def test_isolated():
            pass
        """
    )
    sub = pytester.mkdir("sub")
    monkeypatch.chdir(sub)

    result = pytester.runpytest("../test_junit_dir.py", *junit_args)

    result.assert_outcomes(passed=1)
    assert not (pytester.path / "report.xml").exists()
    cases = ET.parse(sub / "report.xml").getroot().iter("testcase")
    assert [case.get("name") for case in cases] == ["test_isolated"]


@pytest.mark.parametrize(
    "path_args",
    [
        pytest.param(["-c", "../alt.ini"], id="config-file"),
        pytest.param(["--rootdir=.."], id="rootdir"),
    ],
)
def test_isolated_child_resolves_relative_paths_where_pytest_was_started(
    pytester, monkeypatch, path_args: list[str]
) -> None:
    """Pytest reads a relative path option against the directory it was started
    in, and an inline test runs there; so do the isolated child and its test."""
    pytester.makefile(".ini", alt="[pytest]\nmodulith_isolated_timeout = 77\n")
    pytester.makeini("[pytest]\nmodulith_isolated_timeout = 77\n")
    pytester.makepyfile(
        test_paths="""
        import pathlib

        import pytest

        @pytest.mark.modulith_isolated
        def test_isolated(request):
            assert request.config.getini("modulith_isolated_timeout") == "77"
            pathlib.Path("ran-here").touch()
        """
    )
    sub = pytester.mkdir("sub")
    monkeypatch.chdir(sub)

    result = pytester.runpytest("../test_paths.py", *path_args)

    result.assert_outcomes(passed=1)
    assert (sub / "ran-here").exists()


def _report_option_source(pytester, monkeypatch, source: str, option: str) -> list[str]:
    """Put *option* (``--name=value``) in the ini addopts, ``PYTEST_ADDOPTS``
    (as two tokens) or the returned CLI args, as *source* says."""
    pytester.makeini("[pytest]\n" + (f"addopts = {option}\n" if source == "ini" else ""))
    if source == "env":
        monkeypatch.setenv("PYTEST_ADDOPTS", option.replace("=", " ", 1))
    return [option] if source == "cli" else []


@pytest.mark.parametrize("source", ["ini", "env", "cli"])
@pytest.mark.parametrize(
    ("option", "report", "plugin"),
    [
        pytest.param("--junitxml", "report.xml", None, id="junitxml"),
        pytest.param("--html", "report.html", "pytest_html", id="html"),
    ],
)
def test_isolated_child_writes_no_report_wherever_the_option_comes_from(
    pytester, monkeypatch, source: str, option: str, report: str, plugin: str | None
) -> None:
    """A report option reaches the parent from the ini, ``PYTEST_ADDOPTS`` or
    the CLI; none of them may make the child, run from the rootdir, write a
    report of its own there."""
    if plugin is not None:
        pytest.importorskip(plugin)
    cli_args = _report_option_source(pytester, monkeypatch, source, f"{option}={report}")
    pytester.makepyfile(
        test_report_dir="""
        import pytest

        @pytest.mark.modulith_isolated
        def test_isolated():
            pass
        """
    )
    sub = pytester.mkdir("sub")
    monkeypatch.chdir(sub)

    result = pytester.runpytest("../test_report_dir.py", *cli_args)

    result.assert_outcomes(passed=1)
    assert (sub / report).exists()
    assert not (pytester.path / report).exists()


@pytest.mark.parametrize("source", ["ini", "env", "cli"])
def test_isolated_child_leaves_the_parents_report_log_whole(
    pytester, monkeypatch, source: str
) -> None:
    """pytest-reportlog writes its file as the run goes; a child given the same
    ``--report-log`` would truncate it and lose the tests reported before."""
    import json

    pytest.importorskip("pytest_reportlog")
    cli_args = _report_option_source(pytester, monkeypatch, source, "--report-log=log.jsonl")
    pytester.makepyfile(
        test_report_log="""
        import pytest

        def test_a_before():
            pass

        @pytest.mark.modulith_isolated
        def test_b_isolated():
            pass

        def test_c_after():
            pass
        """
    )

    result = pytester.runpytest(*cli_args)

    result.assert_outcomes(passed=3)
    lines = (pytester.path / "log.jsonl").read_text().splitlines()
    records = [json.loads(line) for line in lines]
    calls = [
        r["nodeid"].split("::")[1]
        for r in records
        if r.get("$report_type") == "TestReport" and r["when"] == "call"
    ]
    assert calls == ["test_a_before", "test_b_isolated", "test_c_after"]


_LOGGING_TESTS = """
import logging

import pytest

log = logging.getLogger("probe")

def test_a_before():
    for i in range(50):
        log.warning("before %d", i)

@pytest.mark.modulith_isolated
def test_b_isolated():
    log.warning("isolated")

def test_c_after():
    log.warning("after")
"""


@pytest.mark.parametrize("source", ["ini", "env", "cli", "ini-key"])
def test_isolated_child_leaves_the_parents_log_file_whole(
    pytester, monkeypatch, source: str
) -> None:
    """pytest opens its log file for writing at startup; a child given the same
    file, by an option or the ``log_file`` ini key, would truncate it and lose
    the records the parent wrote before."""
    if source == "ini-key":
        pytester.makeini("[pytest]\nlog_file = run.log\n")
        cli_args: list[str] = []
    else:
        cli_args = _report_option_source(pytester, monkeypatch, source, "--log-file=run.log")
    pytester.makepyfile(test_log_file=_LOGGING_TESTS)

    result = pytester.runpytest(*cli_args)

    result.assert_outcomes(passed=3)
    text = (pytester.path / "run.log").read_text()
    assert "\0" not in text
    assert (text.count("before "), text.count("after")) == (50, 1)


@pytest.mark.parametrize("source", ["ini", "env", "cli"])
def test_isolated_child_leaves_the_parents_debug_trace_whole(
    pytester, monkeypatch, source: str
) -> None:
    """``--debug`` traces the run into a file opened for writing at startup,
    which a child given the same option would truncate."""
    cli_args = _report_option_source(pytester, monkeypatch, source, "--debug=trace.log")
    pytester.makepyfile(test_log_file=_LOGGING_TESTS)

    result = pytester.runpytest_subprocess(*cli_args)

    result.assert_outcomes(passed=3)
    text = (pytester.path / "trace.log").read_text()
    assert "\0" not in text
    assert "test_a_before" in text


def test_isolated_child_does_not_paste_the_session(pytester) -> None:
    """``--pastebin`` uploads the session log; the child's session is part of
    the parent's, so it must not upload one of its own."""
    pytester.makepyfile(
        test_pastebin="""
        import sys

        import pytest

        @pytest.mark.modulith_isolated
        def test_isolated():
            assert not [a for a in sys.argv if a.startswith("--pastebin")], sys.argv
        """
    )

    result = pytester.runpytest("--pastebin", "failed")

    result.assert_outcomes(passed=1)


def test_isolated_child_gets_an_argument_files_options_filtered(pytester) -> None:
    """pytest reads ``@file`` as more arguments; the child gets them through
    the same filter, not the file itself, whose report options and test
    targets it would act on again."""
    if pytest.version_tuple < (8, 2):
        pytest.skip("pytest reads @file arguments since 8.2")
    pytester.makepyfile(
        test_argfile="""
        import sys

        import pytest

        @pytest.mark.modulith_isolated
        def test_isolated():
            argv = sys.argv[1:]
            assert "-v" in argv, argv
            assert not [a for a in argv if a.startswith(("@", "--junitxml", "test_"))], argv
        """,
        test_other="def test_other(): pass",
    )
    pytester.path.joinpath("more.txt").write_text("-v\n")
    pytester.path.joinpath("args.txt").write_text(
        "--junitxml=report.xml\ntest_argfile.py\ntest_other.py\n@more.txt\n"
    )

    result = pytester.runpytest("@args.txt")

    result.assert_outcomes(passed=2)


def test_isolated_child_gets_an_at_value_as_is_from_a_pytest_without_argument_files(
    monkeypatch, tmp_path
) -> None:
    """Before 8.2 pytest takes ``@alice`` as a plain value, so the child gets
    it unread; no file of that name is opened."""
    from types import SimpleNamespace

    from modulith.testing import _forwarded_parent_args

    monkeypatch.setattr(pytest, "version_tuple", (8, 1, 2))
    monkeypatch.delenv("PYTEST_ADDOPTS", raising=False)
    config = SimpleNamespace(
        getini=lambda name: [],
        option=SimpleNamespace(file_or_dir=["test_a.py"]),
        invocation_params=SimpleNamespace(args=("--owner", "@alice", "test_a.py"), dir=tmp_path),
    )

    assert _forwarded_parent_args(config) == ["--owner", "@alice"]  # type: ignore[arg-type]


def test_an_argument_file_gone_mid_run_fails_only_the_isolated_test(pytester) -> None:
    """The child reads an ``@file`` it cannot get the content of itself, so it
    fails on it as pytest would, and the session goes on."""
    if pytest.version_tuple < (8, 2):
        pytest.skip("pytest reads @file arguments since 8.2")
    pytester.makepyfile(
        test_0_delete="""
        import pathlib

        def test_delete():
            pathlib.Path("args.txt").unlink()
        """,
        test_1_isolated="""
        import pytest

        @pytest.mark.modulith_isolated
        def test_isolated():
            pass

        def test_after():
            pass
        """,
    )
    pytester.path.joinpath("args.txt").write_text("-v\n")

    result = pytester.runpytest("@args.txt", "test_0_delete.py", "test_1_isolated.py")

    result.assert_outcomes(passed=2, failed=1)
    result.stdout.fnmatch_lines(["*isolated subprocess for *test_isolated exited 4*", "*args.txt*"])


_MEMBER_TABLE = "[tool.pytest.ini_options]\ntestpaths = ['tests']\n"


@pytest.mark.parametrize(
    "configs",
    [
        pytest.param({"services/shop/setup.py": ""}, id="setup-py-in-the-member"),
        pytest.param({"services/shop/pyproject.toml": _MEMBER_TABLE}, id="table-in-the-member"),
        pytest.param(
            {
                "pyproject.toml": "[tool.pytest.ini_options]\nmodulith_isolated_timeout = '77'\n",
                "services/shop/pyproject.toml": _MEMBER_TABLE,
            },
            id="table-in-both",
        ),
    ],
)
def test_isolated_child_keeps_the_rootdir_conftests_and_ini_of_the_run(
    pytester, configs: dict[str, str]
) -> None:
    """Pytest looks for these from the test's folder when it is given a test,
    and from where it was started when it is not: a monorepo member's own
    ``setup.py`` or pytest table hid the root's from the child alone."""
    configured = "77" if "pyproject.toml" in configs else "300"
    test = f"""\
import pytest


def check(flavor, request):
    assert flavor == "spicy"
    assert str(request.config.rootpath) == {str(pytester.path)!r}
    assert request.config.getini("modulith_isolated_timeout") == "{configured}"


@pytest.mark.modulith_isolated
def test_isolated(flavor, request):
    check(flavor, request)


def test_inline(flavor, request):
    check(flavor, request)
"""
    for name, text in {
        "conftest.py": "import pytest\n\n\n@pytest.fixture\ndef flavor():\n    return 'spicy'\n",
        "services/shop/tests/test_shop.py": test,
        **configs,
    }.items():
        path = pytester.path / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")

    result = pytester.runpytest_subprocess("-p", "no:cacheprovider")

    result.assert_outcomes(passed=2)


def test_isolated_test_outside_the_rootdir_runs_in_the_child(pytester) -> None:
    """A ``--rootdir`` that is not above the test gives a nodeid without its
    file; the child is still given the test's file, not the rootdir."""
    pytester.mkdir("other")
    pytester.mkdir("tests").joinpath("test_c.py").write_text(
        "import pytest\n\n"
        "@pytest.mark.modulith_isolated\n"
        "def test_isolated():\n    pass\n\n"
        "def test_inline():\n    pass\n"
    )

    result = pytester.runpytest("--rootdir=other", "tests/test_c.py")

    result.assert_outcomes(passed=2)


def test_isolated_tests_appear_once_in_the_parents_json_report(pytester, monkeypatch) -> None:
    """pytest-json-report keeps per-phase state that its setup, call and
    teardown hooks create and its makereport hook reads, so an isolated test
    reported without those hooks crashed the whole session. The parent's report
    records each isolated test once with the child's outcome, and the child,
    run from the rootdir, writes no report of its own there."""
    import json

    pytest.importorskip("pytest_jsonreport")
    pytester.makeini("[pytest]\n")
    pytester.makepyfile(
        test_json_report="""
        import pytest

        def test_inline():
            pass

        @pytest.mark.modulith_isolated
        def test_isolated_passes():
            pass

        @pytest.mark.modulith_isolated
        def test_isolated_skips():
            pytest.skip("child outcome")

        @pytest.mark.modulith_isolated
        def test_isolated_fails():
            assert False
        """
    )
    sub = pytester.mkdir("sub")
    monkeypatch.chdir(sub)

    result = pytester.runpytest(
        "../test_json_report.py", "--json-report", "--json-report-file=report.json"
    )

    result.assert_outcomes(passed=2, skipped=1, failed=1)
    assert not (pytester.path / "report.json").exists()
    tests = json.loads((sub / "report.json").read_text())["tests"]
    assert [(t["nodeid"].split("::")[1], t["outcome"]) for t in tests] == [
        ("test_inline", "passed"),
        ("test_isolated_passes", "passed"),
        ("test_isolated_skips", "skipped"),
        ("test_isolated_fails", "failed"),
    ]


def test_isolated_test_errors_without_a_child_when_a_setup_hook_fails(pytester) -> None:
    """Other plugins' setup hooks run in the parent, as for an inline test; one
    that raises is the test's setup error, and the child never starts."""
    pytester.makeconftest(
        """
        def pytest_runtest_setup(item):
            raise RuntimeError("plugin setup failed")
        """
    )
    pytester.makepyfile(
        test_setup_hook="""
        import pathlib

        import pytest

        @pytest.mark.modulith_isolated
        def test_isolated():
            pathlib.Path("child-ran").touch()
        """
    )

    result = pytester.runpytest()

    result.assert_outcomes(errors=1)
    result.stdout.fnmatch_lines(["*RuntimeError: plugin setup failed*"])
    assert not (pytester.path / "child-ran").exists()


@pytest.mark.parametrize(
    ("ini_addopts", "env_addopts", "autoload"),
    [
        pytest.param("-n 2", None, True, id="ini"),
        pytest.param("", "-n 2", True, id="env"),
        # xdist's documented spelling without autoload, under another plugin name
        pytest.param("-p xdist.plugin -p modulith -n 2", None, False, id="ini-no-autoload"),
    ],
)
def test_isolated_child_runs_in_process_under_an_inherited_xdist_option(
    pytester, monkeypatch, ini_addopts: str, env_addopts: str | None, autoload: bool
) -> None:
    """An inherited ``-n`` would make every isolated test start an xdist
    session of its own; the child runs its one test in-process instead."""
    pytest.importorskip("xdist")
    pytester.makeini(f"[pytest]\naddopts = {ini_addopts}\n")
    if env_addopts is not None:
        monkeypatch.setenv("PYTEST_ADDOPTS", env_addopts)
    if not autoload:
        monkeypatch.setenv("PYTEST_DISABLE_PLUGIN_AUTOLOAD", "1")
    pytester.makepyfile(
        test_xdist="""
        import pytest

        def test_inline():
            pass

        @pytest.mark.modulith_isolated
        def test_isolated(request):
            assert not hasattr(request.config, "workerinput"), "ran in an xdist worker"
        """
    )

    result = pytester.runpytest()

    result.assert_outcomes(passed=2)


def test_isolated_child_loads_xdist_registered_as_a_plugin_object(pytester, monkeypatch) -> None:
    """``pytest.main(plugins=[xdist.plugin])`` with autoload off gives the child
    no ``-p`` to load xdist with; the child must still accept the option that
    keeps it in-process."""
    xdist_plugin = pytest.importorskip("xdist.plugin")
    import modulith.testing

    monkeypatch.setenv("PYTEST_DISABLE_PLUGIN_AUTOLOAD", "1")
    pytester.makeini("[pytest]\n")
    pytester.makepyfile(
        test_xdist_object="""
        import pytest

        @pytest.mark.modulith_isolated
        def test_isolated(request):
            assert not hasattr(request.config, "workerinput"), "ran in an xdist worker"
        """
    )

    result = pytester.runpytest(plugins=[xdist_plugin, modulith.testing])

    result.assert_outcomes(passed=1)


@pytest.mark.parametrize("looponfail", ["-f", "-vf", "-xfv"])
def test_isolated_child_does_not_loop_on_an_inherited_looponfail(pytester, looponfail: str) -> None:
    """In pytest-xdist's looponfail worker the option is off, but an ini or
    ``PYTEST_ADDOPTS`` ``-f``, alone or among other short flags, still reaches
    the options the child inherits; the child would then loop waiting for file
    changes until it is killed."""
    pytest.importorskip("xdist")
    pytester.makeini(f"[pytest]\naddopts = {looponfail}\nmodulith_isolated_timeout = 30\n")
    # Runs this session once, as the looponfail worker does.
    pytester.makeconftest(
        """
        import os

        import pytest

        @pytest.hookimpl(tryfirst=True)
        def pytest_cmdline_main(config):
            if os.environ.get("MODULITH_ISOLATED_SUBPROCESS") != "1":
                config.option.looponfail = False
        """
    )
    pytester.makepyfile(
        test_looponfail="""
        import pytest

        @pytest.mark.modulith_isolated
        def test_isolated():
            pass
        """
    )

    result = pytester.runpytest()

    result.assert_outcomes(passed=1)


def test_isolated_child_in_the_looponfail_worker_gets_the_cli_options(pytester) -> None:
    """pytest-xdist's looponfail worker rebuilds its config from the option
    values and the positional args alone; the child still gets the options
    given on the command line."""
    pytest.importorskip("xdist")
    pytester.makeini("[pytest]\nmodulith_isolated_timeout = 60\n")
    pytester.makeconftest(
        """
        import xdist.looponfail

        def pytest_addoption(parser):
            parser.addoption("--flavor", default="no")

        def _one_round(config):
            # The real worker session, run once instead of on every file change.
            control = xdist.looponfail.RemoteControl(config)
            control.loop_once()
            print("looponfail failures:", control.failures)

        xdist.looponfail.looponfail_main = _one_round
        """
    )
    pytester.makepyfile(
        test_flavor="""
        import pytest

        @pytest.mark.modulith_isolated
        def test_isolated(request):
            assert request.config.getoption("flavor") == "yes"

        def test_inline(request):
            assert request.config.getoption("flavor") == "yes"
        """
    )

    result = pytester.runpytest_subprocess("-f", "--flavor=yes")

    result.stdout.fnmatch_lines(["*2 passed*", "looponfail failures: []"])


@pytest.mark.parametrize(
    "bench_args",
    [
        pytest.param(
            [
                *("--benchmark-json", "bench.json", "--benchmark-save=named"),
                *("--benchmark-cprofile-dump", "prof"),
            ],
            id="values",
        ),
        pytest.param(
            ["--benchmark-json=bench.json", "--benchmark-autosave", "--benchmark-cprofile-dump"],
            id="bare",
        ),
    ],
)
def test_isolated_child_writes_no_benchmark_output(
    pytester, monkeypatch, bench_args: list[str]
) -> None:
    """pytest-benchmark's output options would make the child, run from the
    rootdir, save a run, a JSON report and profiles of its own there. A token
    after an option whose value is optional is its value, as in the parent's
    own parse, unless it is an option."""
    pytest.importorskip("pytest_benchmark")
    pytester.makeini("[pytest]\n")
    pytester.makeconftest(
        """
        def pytest_addoption(parser):
            parser.addoption("--flavor", default="plain")
        """
    )
    pytester.makepyfile(
        test_bench="""
        import pytest

        def test_inline(benchmark):
            benchmark(sum, range(10))

        @pytest.mark.modulith_isolated
        def test_isolated(benchmark, request):
            assert request.config.getoption("flavor") == "spicy"
            benchmark(sum, range(10))
        """
    )
    sub = pytester.mkdir("sub")
    monkeypatch.chdir(sub)

    result = pytester.runpytest(
        "../test_bench.py",
        "--benchmark-storage=file://store",
        "--benchmark-cprofile=ncalls",
        *bench_args,
        "--flavor=spicy",
    )

    result.assert_outcomes(passed=2)
    assert (sub / "bench.json").exists()
    assert not (pytester.path / "bench.json").exists()
    assert not list((pytester.path / "store").rglob("*.json"))
    assert not list(pytester.path.glob("*.prof"))


def test_isolated_child_adds_its_coverage_to_the_parents_and_writes_none(tmp_path) -> None:
    """The child runs with ``--no-cov``: no report and no data file of its own
    under the rootdir. Coverage started in it as in any subprocess of the run
    (``patch = subprocess``) still adds its lines to the parent's data."""
    import re
    import subprocess
    import sys

    pytest.importorskip("pytest_cov")
    pytest.importorskip("coverage", minversion="7.10")
    (tmp_path / "pkg").mkdir()
    (tmp_path / "pkg" / "__init__.py").write_text(
        "def used():\n    return 1\n\n\ndef isolated_only():\n    return 2\n", encoding="utf-8"
    )
    (tmp_path / "pytest.ini").write_text("[pytest]\npythonpath = .\n", encoding="utf-8")
    (tmp_path / ".coveragerc").write_text("[run]\npatch = subprocess\n", encoding="utf-8")
    (tmp_path / "test_cov.py").write_text(
        "import pytest\n"
        "import pkg\n"
        "\n"
        "def test_inline():\n"
        "    assert pkg.used() == 1\n"
        "\n"
        "@pytest.mark.modulith_isolated\n"
        "def test_isolated():\n"
        "    assert pkg.isolated_only() == 2\n",
        encoding="utf-8",
    )
    sub = tmp_path / "sub"
    sub.mkdir()

    completed = subprocess.run(
        [
            *(sys.executable, "-m", "pytest", "-q", "../test_cov.py"),
            *("--cov=pkg", "--cov-config=../.coveragerc", "--cov-report=term-missing"),
            "--cov-report=xml:cov.xml",
        ],
        cwd=str(sub),
        capture_output=True,
        text=True,
        check=False,
    )

    output = completed.stdout + completed.stderr
    assert completed.returncode == 0, output
    assert re.search(r"__init__\.py\s+4\s+0\s+100%", output), output
    assert (sub / "cov.xml").exists()
    assert [p.name for p in tmp_path.iterdir() if p.name.startswith((".coverage.", "cov"))] == []
    assert not (tmp_path / ".coverage").exists()


def test_isolated_child_runs_its_test_under_selection_options_in_pytest_addopts(
    pytester, monkeypatch
) -> None:
    """``PYTEST_ADDOPTS`` reaches the child through the same filter as the ini
    ``addopts``: inherited as is, ``--lf`` and the other cache-backed selection
    options make the child exit 4. Its other options still apply."""
    pytester.makeconftest(
        """
        def pytest_addoption(parser):
            parser.addoption("--flavor", default="plain")
        """
    )
    pytester.makepyfile(
        test_env_addopts="""
        import pytest

        def test_deselected():
            pass

        @pytest.mark.modulith_isolated
        def test_isolated(request):
            assert request.config.getoption("flavor") == "spicy"
        """
    )
    monkeypatch.setenv(
        "PYTEST_ADDOPTS",
        "--lf --ff --nf --sw --flavor spicy -m 'not slow' "
        "--deselect test_env_addopts.py::test_deselected",
    )

    result = pytester.runpytest()

    result.assert_outcomes(passed=1, deselected=1)


def test_isolated_result_survives_a_test_that_patches_builtins_open(pytester) -> None:
    """The child writes its result while the test's own patches are still
    active, so a test replacing ``builtins.open`` must not break that write."""
    pytester.makepyfile(
        test_patched_open="""
        import builtins
        import pytest

        @pytest.mark.modulith_isolated
        def test_patches_open(monkeypatch):
            def boom(*args, **kwargs):
                raise OSError("open is patched")

            monkeypatch.setattr(builtins, "open", boom)
        """
    )

    result = pytester.runpytest()

    result.assert_outcomes(passed=1)


_FLAKY_ISOLATED = """
import pytest

attempts = []

@pytest.mark.modulith_isolated
def test_passes_on_second_attempt():
    attempts.append(1)
    assert len(attempts) == 2

@pytest.mark.modulith_isolated
def test_passes_first_time():
    pass
"""


@pytest.mark.parametrize(
    ("cli_args", "expected"),
    [
        pytest.param([], {"passed": 1, "failed": 1}, id="no-reruns"),
        pytest.param(["--reruns", "2"], {"passed": 2}, id="reruns"),
    ],
)
def test_isolated_tests_report_their_final_outcome_under_pytest_rerunfailures(
    pytester, cli_args: list[str], expected: dict[str, int]
) -> None:
    """pytest-rerunfailures 14+ builds its per-attempt state on the item from
    the setup report, so a call report arriving first crashed the whole session
    for any isolated test, with or without ``--reruns``. The child retries on
    its own (the parent's ``--reruns`` is forwarded), and the intermediate
    ``rerun`` record it writes must not become the parent's outcome."""
    pytest.importorskip("pytest_rerunfailures")
    pytester.makepyfile(test_flaky=_FLAKY_ISOLATED)

    result = pytester.runpytest(*cli_args)

    assert "INTERNALERROR" not in result.stdout.str() + result.stderr.str()
    assert result.parseoutcomes() == expected


def test_isolated_test_reports_a_teardown_error_of_the_scope_it_ends(pytester) -> None:
    """The isolated item is the last user of a module-scoped fixture, so the
    parent tears that scope down on its behalf. A failing finalizer is a
    teardown error of that item, as for an inline test, not a crash of the
    session."""
    pytester.makepyfile(
        test_scope_teardown="""
        import pytest

        @pytest.fixture(scope="module")
        def shared():
            yield
            raise RuntimeError("module finalizer failed")

        def test_uses_shared(shared):
            pass

        @pytest.mark.modulith_isolated
        def test_ends_the_module():
            pass
        """
    )

    result = pytester.runpytest()

    result.assert_outcomes(passed=2, errors=1)
    result.stdout.fnmatch_lines(["*ERROR at teardown of test_ends_the_module*"])


@pytest.mark.modulith_no_outbox
def test_no_outbox_marker_disables_outbox_configuration() -> None:
    from modulith.builtin import outbox

    outbox.configure(store=object(), serializer=object())

    assert outbox._store is None


# ---------------------------------------------------------------------------
# ModulithTestApp.reset() — public API
# ---------------------------------------------------------------------------


def test_no_public_attribute_escapes_testing_declared_api() -> None:
    """Mirrors modulith's own leak guard
    (test_bootstrap_public_api.py::test_no_public_attribute_escapes_the_declared_api)
    for modulith.testing: docs/STABILITY.md gives it the identical stability
    promise, so a stray unaliased import (MagicMock, dataclass, ...) must not
    show up in dir(modulith.testing)/editor completion. pytest_* names are
    exempt: pytest discovers hook implementations by that literal name, so
    they can't be aliased or added to __all__ without breaking hook
    registration, and docs/STABILITY.md documents modulith.testing's surface
    as its fixtures and classes only, not its hook-function plumbing."""
    import types as _types

    import modulith.testing

    leaked = sorted(
        name
        for name, value in vars(modulith.testing).items()
        if not name.startswith("_")
        and not name.startswith("pytest_")
        and not isinstance(value, _types.ModuleType)
        and name not in modulith.testing.__all__
    )

    assert leaked == []


def test_modulith_test_app_reset_clears_captured_state(modulith_app) -> None:
    """reset() is public API — it must clear both captured lists
    (published events and listener dispatches) so a test can reuse one handle
    across phases."""
    _isolate()

    @listener
    async def on_placed(evt: OrderPlaced) -> None:
        pass

    publish_sync(OrderPlaced(order_id="r1"))
    assert modulith_app.published_events
    assert modulith_app.listener_calls

    modulith_app.reset()

    assert modulith_app.published_events == []
    assert modulith_app.listener_calls == []
