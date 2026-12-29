"""What ``modulith verify`` tells its reader: coverage, places, remedies, ignores.

The rules themselves are covered by ``test_verifier*.py``, and the baseline by
``test_verify_ratchet.py``.
"""

from __future__ import annotations

import logging
import os
from pathlib import Path

import pytest
import typer.main
from typer.testing import CliRunner

from modulith import Violation, hookimpl
from modulith.cli import app
from modulith.config import ConfigurationError
from modulith.runtime import _runtime

ORDERS = """\
from modulith import listener
from fakeapp.contracts import Paid

_orders = {}


class OrderStatus: ...


def get_order(order_id): ...


@listener
def on_paid(event: Paid): ...
"""
REACHES_IN = "from fakeapp.orders import _orders\n"


@pytest.fixture
def project(make_fake_app, monkeypatch, tmp_path: Path):
    """Write an application whose ``orders`` has something private; run a command on it."""
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    contracts = "from modulith import event\n\n\n@event\nclass Paid: ...\n"
    make_fake_app({"contracts": contracts, "orders": ORDERS, "payments": ""})

    def run(files: dict[str, str] | None = None, *args: str):
        for name, source in (files or {}).items():
            path = tmp_path / "fakeapp" / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(source, encoding="utf-8")
        return CliRunner().invoke(app, list(args) or ["verify"])

    return run


# ---------------------------------------------------------------------------
# What was checked
# ---------------------------------------------------------------------------


def test_a_clean_result_says_how_much_was_read(project) -> None:
    result = project({"orders/models.py": "x = 1\n"})

    assert result.exit_code == 0, result.output
    assert result.stdout == "✓ no boundary violations (3 modules, 4 files)\n"


def test_violations_come_with_the_same_count(project) -> None:
    result = project({"payments/service.py": REACHES_IN})

    assert "1 error(s), 0 warning(s) (3 modules, 4 files)" in result.stdout


def test_left_out_test_suites_are_named(project) -> None:
    result = project({"payments/tests/test_api.py": REACHES_IN})

    assert result.exit_code == 0, result.output
    assert "(3 modules, 3 files; not checked: fakeapp/payments/tests)" in result.stdout


def test_a_tests_module_with_a_manifest_is_checked_even_with_pytest_files(project) -> None:
    result = project(
        {
            "tests/__init__.py": REACHES_IN,
            "tests/_manifest.py": (
                "from modulith import declare_module\ndeclare_module(declared_dependencies=())\n"
            ),
            "tests/test_runs.py": "",
        }
    )

    assert result.exit_code == 1, result.output
    assert "no-internal-imports" in result.stdout
    assert "undeclared-dependency" in result.stdout
    assert "fakeapp/tests/__init__.py:1" in result.stdout
    assert "not checked: fakeapp/tests" not in result.stdout


def test_a_module_called_tests_that_holds_no_test_is_checked(project) -> None:
    result = project({"tests/__init__.py": "", "tests/catalogue.py": REACHES_IN})

    assert result.exit_code == 1, result.output
    assert "fakeapp/tests/catalogue.py:1" in result.stdout


@pytest.mark.parametrize("command", ["verify", "doctor"])
def test_a_package_without_modules_is_never_a_clean_result(
    make_fake_app, monkeypatch, tmp_path: Path, command: str
) -> None:
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app({}, extra_files={"orders.py": "_o = 1\n", "billing/service.py": REACHES_IN})

    result = CliRunner().invoke(app, [command])

    if command == "verify":
        assert result.exit_code == 1, result.output
        assert str(tmp_path / "fakeapp") in result.output
        assert "found billing/, orders.py" in result.output
        assert "[tool.modulith] package" in result.output
    else:
        assert "no modules found, so nothing was checked" in result.output
    assert "no boundary violations" not in result.output


def test_a_directory_without_an_initializer_is_named(project) -> None:
    result = project({"billing/api.py": REACHES_IN})

    assert result.exit_code == 0, result.output
    assert "[WARNING] missing-init: billing holds Python files but no __init__.py" in result.stdout
    assert "(fakeapp/billing)" in result.stdout
    assert project({}, "verify", "--fail-on-warnings").exit_code == 1


def test_directories_nobody_expects_to_be_modules_need_no_initializer(project) -> None:
    result = project(
        {
            "scripts/fix.py": REACHES_IN,
            "migrations/env.py": "",
            "_tools/gen.py": "",
            "static/.build.py": "",
            "locale/readme.txt": "",
            "tests/test_api.py": REACHES_IN,
        }
    )

    assert result.exit_code == 0, result.output
    assert "missing-init" not in result.output


def test_an_import_only_a_run_can_resolve_is_noted(project) -> None:
    result = project(
        {
            "payments/plugins.py": "import importlib\n\n\ndef load(name):\n"
            "    return importlib.import_module(name)\n"
        }
    )

    assert result.exit_code == 0, result.output
    assert (
        "note: fakeapp/payments/plugins.py:5: only a run can tell what "
        "`importlib.import_module(name)` imports"
    ) in result.stderr


# ---------------------------------------------------------------------------
# Source that cannot be read
# ---------------------------------------------------------------------------


def _symlink(link: Path, target: str) -> None:
    try:
        link.symlink_to(target)
    except OSError:  # Windows without the privilege
        pytest.skip("symbolic links are not available")


def test_an_editor_lock_file_is_ignored(project, tmp_path: Path) -> None:
    _symlink(tmp_path / "fakeapp/payments/.#service.py", "user@host.4711")

    result = project()

    assert result.exit_code == 0, result.output
    assert "(3 modules, 3 files)" in result.stdout


def test_a_dangling_link_is_reported_as_unread(project, tmp_path: Path) -> None:
    _symlink(tmp_path / "fakeapp/payments/service.py", "gone.py")

    result = project()

    assert result.exit_code == 1, result.output
    assert "parse-error: fakeapp/payments/service.py could not be read: No such" in result.stdout
    assert "not checked: fakeapp/payments/service.py" in result.stdout


@pytest.mark.skipif(os.name == "nt" or os.geteuid() == 0, reason="permissions are not enforced")
@pytest.mark.parametrize("name", ["payments/service.py", "payments/api"])
def test_source_without_read_permission_is_reported(project, tmp_path: Path, name: str) -> None:
    project({"payments/service.py": "", "payments/api/routes.py": REACHES_IN})
    path = tmp_path / "fakeapp" / name
    path.chmod(0)
    try:
        result = project()
    finally:
        path.chmod(0o755)

    assert result.exit_code == 1, result.output
    assert f"parse-error: fakeapp/{name} could not be read: Permission denied" in result.stdout


def test_a_broken_file_is_reported_once(project) -> None:
    result = project({"payments/service.py": "x = 1\ndef f(:\n"})

    assert result.exit_code == 1, result.output
    assert result.output.count("could not be parsed") == 1
    assert "(fakeapp/payments/service.py:2)" in result.stdout


def test_a_misspelled_disabled_rule_is_logged_once(project, tmp_path: Path, caplog) -> None:
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith.verify]\ndisabled_rules = ["no-internal-import"]\n'
    )
    with caplog.at_level(logging.WARNING):
        project()

    assert [r.getMessage() for r in caplog.records if "no known rule" in r.getMessage()] == [
        "disabled_rules names no known rule: no-internal-import (known: "
        "contracts-is-sink, data-ownership, event-schema, listener-not-imported, "
        "missing-init, no-cyclic-dependency, no-internal-imports, own-process-import, "
        "parse-error, publish-not-awaited, undeclared-dependency, unused-ignore, use-contracts)"
    ]


# ---------------------------------------------------------------------------
# Where, and what to write instead
# ---------------------------------------------------------------------------


def test_a_private_import_is_answered_with_the_public_api(project) -> None:
    result = project({"payments/service.py": "from fakeapp.orders import (\n    _orders,\n)\n"})

    assert (
        "[ERROR] no-internal-imports: payments imports _orders from orders, reaching into "
        "orders's private package. Cross-module access must go through orders's public API. "
        "orders exposes OrderStatus, get_order. If that is not enough, add a public function to "
        "fakeapp/orders/__init__.py.  (fakeapp/payments/service.py:2)"
    ) in result.stdout


def test_a_module_that_exposes_nothing_is_told_to(project) -> None:
    result = project(
        {"stock/__init__.py": "", "stock/_db.py": "", "payments/a.py": "import fakeapp.stock._db\n"}
    )

    assert "Add a public function to fakeapp/stock/__init__.py and import that." in result.stdout


def test_a_type_import_is_answered_with_the_contracts_import(project) -> None:
    result = project(
        {
            "payments/service.py": "from fakeapp import orders\n\n\n"
            "def f(status: orders.OrderStatus): ...\n"
        }
    )

    assert "`from fakeapp.contracts import OrderStatus`" in result.stdout
    assert "(fakeapp/payments/service.py:4)" in result.stdout


def test_a_cycle_lists_its_imports(project) -> None:
    result = project(
        {
            "payments/a.py": "\nimport fakeapp.orders\n",
            "orders/b.py": "from fakeapp import payments\n",
        }
    )

    assert "orders -> payments  (fakeapp/orders/b.py:1)" in result.stdout
    assert "payments -> orders  (fakeapp/payments/a.py:2)" in result.stdout


def test_a_misspelled_dependency_gets_a_suggestion(project) -> None:
    result = project(
        {
            "payments/_manifest.py": "from modulith import declare_module\n"
            "declare_module(declared_dependencies=['ordrs'])\n"
        }
    )

    assert result.exit_code == 0, result.output
    assert "[WARNING] undeclared-dependency: payments lists 'ordrs'" in result.stdout
    assert "Did you mean 'orders'?" in result.stdout


def test_locations_open_from_the_working_directory(project, monkeypatch, tmp_path: Path) -> None:
    """In a ``src`` layout the package is not beside pyproject.toml."""
    project({"payments/service.py": REACHES_IN})
    monkeypatch.chdir(tmp_path.parent)

    result = project()

    assert f"({tmp_path.name}/fakeapp/payments/service.py:1)" in result.stdout


def _installed(monkeypatch, tmp_path: Path) -> None:
    """Make the fake application count as an installed one, kept in site-packages."""
    monkeypatch.setattr("site.getsitepackages", lambda: [str(tmp_path)])
    checkout = tmp_path / "checkout"
    checkout.mkdir()
    (checkout / "pyproject.toml").write_text('[tool.modulith]\npackage = "fakeapp"\n')
    monkeypatch.chdir(checkout)


def test_checking_an_outdated_installed_copy_is_announced(
    project, monkeypatch, tmp_path: Path
) -> None:
    _installed(monkeypatch, tmp_path)
    working = tmp_path / "checkout/src/fakeapp"
    for source in (tmp_path / "fakeapp").rglob("*.py"):
        copy = working / source.relative_to(tmp_path / "fakeapp")
        copy.parent.mkdir(parents=True, exist_ok=True)
        copy.write_bytes(source.read_bytes())

    same = project()
    (working / "payments/service.py").write_text(REACHES_IN)
    differs = project()

    assert "installed copy" not in same.output
    assert "warning: this checks the installed copy in" in differs.stderr
    assert "pip install -e ." in differs.stderr


def test_checking_a_package_from_outside_the_project_is_announced(
    project, monkeypatch, tmp_path: Path
) -> None:
    """A project named like something it has installed."""
    _installed(monkeypatch, tmp_path)

    result = project()

    assert "warning: this checks the installed package in" in result.stderr
    assert "holds no 'fakeapp' package" in result.stderr


# ---------------------------------------------------------------------------
# Ignore comments
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "source",
    [
        "from fakeapp.orders import _orders  # noqa  # modulith: ignore[no-internal-imports]\n",
        "from fakeapp.orders import (\n    get_order,\n"
        "    _orders,  # modulith: ignore[no-internal-imports]\n)\n",
        "from fakeapp import orders\nprint(orders._orders)  # modulith:ignore[no-internal-imports]\n",
        "from fakeapp.orders import _orders, OrderStatus"
        "  # modulith: ignore[use-contracts, no-internal-imports]\n",
        "def f(:  # modulith: ignore[parse-error]\n",
        "import fakeapp.orders._db  # modulith: ignore[no-internal-imports] agreed with the team\n",
    ],
    ids=["single", "one name of many", "use", "two rules", "unreadable", "with a reason"],
)
def test_an_ignore_comment_drops_the_named_rule_on_its_line(project, source: str) -> None:
    result = project({"payments/service.py": source, "orders/_db.py": ""})

    assert result.exit_code == 0, result.output
    assert "✓ no boundary violations" in result.stdout


def test_an_ignored_use_does_not_hide_the_next_one(project) -> None:
    result = project(
        {
            "payments/service.py": "from fakeapp import orders\n"
            "print(orders._orders)  # modulith: ignore[no-internal-imports]\n"
            "print(orders._orders)\n"
        }
    )

    assert result.exit_code == 1, result.output
    assert "1 error(s), 0 warning(s)" in result.stdout
    assert "(fakeapp/payments/service.py:3)" in result.stdout


def test_an_ignored_import_does_not_close_a_cycle(project) -> None:
    result = project(
        {
            "payments/a.py": "import fakeapp.orders\n",
            "orders/b.py": "import fakeapp.payments  # modulith: ignore[no-cyclic-dependency]\n",
        }
    )

    assert "✓ no boundary violations" in result.stdout


def test_an_ignore_comment_covers_nothing_but_its_line_and_rule(project) -> None:
    result = project(
        {
            "payments/service.py": "from fakeapp.orders import _orders"
            "  # modulith: ignore[use-contracts]\n"
            "x = '# modulith: ignore[no-internal-imports]'\n"
            f"{REACHES_IN}"
        }
    )

    assert result.exit_code == 1, result.output
    assert "2 error(s), 1 warning(s)" in result.stdout
    assert (
        "[WARNING] unused-ignore: `# modulith: ignore[use-contracts]` suppresses nothing on this "
        "line. Remove it.  (fakeapp/payments/service.py:1)"
    ) in result.stdout


@pytest.mark.parametrize(
    ("comment", "advice"),
    [
        ("# modulith: ignore", "Name the rule: `# modulith: ignore[no-internal-imports]`."),
        ("# modulith: ignore[]", "Name the rule: `# modulith: ignore[no-internal-imports]`."),
        ("# modulith: ignore[no-internal-import]", "Did you mean 'no-internal-imports'?"),
    ],
)
def test_an_ignore_comment_that_names_no_rule_is_refused(
    project, comment: str, advice: str
) -> None:
    result = project({"payments/service.py": f"{REACHES_IN.strip()}  {comment}\n"})

    assert result.exit_code == 1, result.output
    assert "[ERROR] no-internal-imports" in result.stdout
    assert advice in result.stdout


PLACED = "from modulith import event, publish\n\n\n@event\nclass Placed: ...\n\n\n"


@pytest.mark.parametrize(
    ("name", "code", "reported"),
    [
        (
            "orders/__init__.py",
            "async def place():\n    publish(Placed())\n",
            "orders:\n  [ERROR] publish-not-awaited: `publish(Placed(...))` in place has no `await`, "
            "so the event is never published and no listener receives it. Write `await "
            "publish(Placed(...))`.  (fakeapp/orders/__init__.py:9)",
        ),
        (
            "orders/__init__.py",
            "class Desk:\n    def place(self, placed):\n        publish(event=placed)\n",
            "orders:\n  [ERROR] publish-not-awaited: `publish(placed)` in Desk.place has no `await`, "
            "so the event is never published and no listener receives it. Outside an `async def`, "
            "write `publish_sync(placed)`, also from modulith; if async code calls the function, "
            "make it an `async def` and await.  (fakeapp/orders/__init__.py:10)",
        ),
        (
            "main.py",
            "import modulith\nmodulith.publish([Placed()][0])\n",
            "main.py:\n  [ERROR] publish-not-awaited: `modulith.publish(...)` has no `await`, "
            "so the event is never published and no listener receives it. Outside an `async def`, "
            "write `publish_sync(...)`, also from modulith; if async code calls the function, "
            "make it an `async def` and await.  (fakeapp/main.py:9)",
        ),
    ],
    ids=["async", "plain", "outside the modules"],
)
def test_a_dropped_publish_is_reported_with_what_to_write(
    project, name: str, code: str, reported: str
) -> None:
    result = project({name: PLACED + code})

    assert result.exit_code == 1, result.output
    assert reported in result.stdout


@pytest.mark.parametrize("name", ["orders/__init__.py", "main.py"])
def test_a_dropped_publish_can_be_ignored_on_its_line(project, name: str) -> None:
    ignored = "publish(Placed())  # modulith: ignore[publish-not-awaited]\n"
    result = project({name: f"{PLACED}async def place():\n    {ignored}"})

    assert result.exit_code == 0, result.output
    assert "✓ no boundary violations" in result.stdout


def test_the_rule_about_dropped_publishes_can_be_disabled(project, tmp_path: Path) -> None:
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith.verify]\ndisabled_rules = ["publish-not-awaited"]\n'
    )

    result = project({"orders/__init__.py": f"{PLACED}async def place():\n    publish(Placed())\n"})

    assert result.exit_code == 0, result.output
    assert "✓ no boundary violations" in result.stdout


class _LineRule:
    @hookimpl
    def modulith_verify_module(self, module, all_modules) -> list[Violation]:
        location = "fakeapp/payments/service.py:1"
        return [Violation("team-rule", "not here", "payments", location=location)] * (
            module.name == "payments"
        )


def test_an_ignore_comment_reaches_plugin_rules(project) -> None:
    _runtime._extra_plugins.append(_LineRule())

    result = project({"payments/service.py": "x = 1  # modulith: ignore[team-rule]\n"})

    assert result.exit_code == 0, result.output
    assert "✓ no boundary violations" in result.stdout


# ---------------------------------------------------------------------------
# strict_boundaries
# ---------------------------------------------------------------------------


def _start_strict() -> None:
    _runtime.configure(package="fakeapp", strict_boundaries=True)
    _runtime.ensure_bootstrapped()


def test_a_strict_start_honors_ignore_comments(project) -> None:
    project({"payments/s.py": f"{REACHES_IN.strip()}  # modulith: ignore[no-internal-imports]\n"})
    _runtime._reset_for_testing()

    _start_strict()

    assert _runtime._bootstrapped


def test_a_strict_start_only_warns_about_what_earlier_versions_did_not_see(
    project, caplog, tmp_path: Path
) -> None:
    project(
        {
            "payments/service.py": "from fakeapp import orders\nprint(orders._orders)\n",
            "billing/api.py": "",
        }
    )
    _runtime._reset_for_testing()

    with caplog.at_level(logging.WARNING):
        _start_strict()

    warning = next(m for m in caplog.messages if "do not stop the app from starting" in m)
    assert "payments uses 'fakeapp.orders._orders'" in warning
    assert "missing-init" in warning

    (tmp_path / "fakeapp/payments/more.py").write_text(REACHES_IN)
    _runtime._reset_for_testing()
    with pytest.raises(ConfigurationError, match="payments imports _orders from orders") as error:
        _start_strict()
    assert "fakeapp.orders._orders" not in str(error.value)


@pytest.mark.parametrize(
    ("files", "rule"),
    [
        (
            {
                "payments/service.py": "from typing import TYPE_CHECKING\n"
                "from fakeapp.orders import OrderStatus\n"
                "if TYPE_CHECKING and True:\n    print(OrderStatus)\n"
            },
            "use-contracts",
        ),
        (
            {
                "payments/service.py": "from fakeapp import orders\n\n\n"
                "def f(status: 'orders.OrderStatus'): ...\n"
            },
            "use-contracts",
        ),
        (
            {"shared.py": "def paid():\n    from fakeapp.orders import get_order\n"},
            "contracts-is-sink",
        ),
        (
            {
                "shared.py": "def paid():\n    import fakeapp.orders\n",
                "orders/api.py": "import fakeapp.shared\n",
            },
            "no-cyclic-dependency",
        ),
        ({"shared.py": "def f(:\n"}, "parse-error"),
        (
            {"payments/s.py": "import modulith\n\n\ndef pay(e):\n    modulith.publish(e)\n"},
            "publish-not-awaited",
        ),
    ],
    ids=[
        "name in dead code",
        "quoted type",
        "single-file contracts",
        "their cycle",
        "unreadable",
        "dropped publish",
    ],
)
def test_what_0_13_2_accepted_is_reported_but_starts_and_ratchets(
    project, monkeypatch, tmp_path: Path, files: dict[str, str], rule: str
) -> None:
    if "shared.py" in files:
        monkeypatch.setenv("MODULITH_CONTRACTS_MODULE", "shared")
        files = {"orders/__init__.py": "def get_order(order_id): ...\n", **files}
    (tmp_path / ".modulith-baseline.json").write_text("[]\n")  # written by 0.13.2

    checked = project(files)
    ratcheted = project({}, "verify", "--mode=ratchet")
    _runtime._reset_for_testing()
    _runtime.configure(
        package="fakeapp",
        strict_boundaries=True,
        contracts_module="shared" if "shared.py" in files else "contracts",
    )
    _runtime.ensure_bootstrapped()

    assert checked.exit_code == 1, checked.output
    assert f"{rule}: " in checked.stdout
    assert ratcheted.exit_code == 0, ratcheted.output
    assert _runtime._bootstrapped


# ---------------------------------------------------------------------------
# --help
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("name", ["verify", "audit", "doctor"])
def test_every_option_has_help(name: str) -> None:
    command = typer.main.get_command(app).commands[name]  # type: ignore[attr-defined]

    assert [option.opts[0] for option in command.params if not option.help] == []
