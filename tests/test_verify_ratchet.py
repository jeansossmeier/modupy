"""``modulith verify --mode=ratchet``: old coupling passes, new coupling fails.

One application with a violation of each kind is baselined, edited and checked
again through the CLI, once against the file this version writes and once
against ``LIST_FORMAT``, the file version 0.13.2 wrote for the same source.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest
from typer.testing import CliRunner, Result

from modulith import Violation, hookimpl
from modulith.cli import app
from modulith.runtime import _runtime

SERVICE = """\
from fakeapp.orders import OrderStatus, OrderError
from fakeapp.orders import _orders, _other


def f(s: OrderStatus, e: OrderError): ...
"""

FILES = {
    "contracts/__init__.py": "",
    "orders/__init__.py": (
        "_orders = {}\n_other = 1\n_third = 2\n\n\nclass OrderStatus: ...\n\n\nclass OrderError: ...\n"
        "\n\nclass Order: ...\n"
    ),
    "payments/__init__.py": "",
    "payments/service.py": SERVICE,
    "payments/broken.py": "def f(:\n",
    "a/__init__.py": "def f():\n    import fakeapp.b\n",
    "b/__init__.py": "def f():\n    import fakeapp.a\n    import fakeapp.c\n",
    "c/__init__.py": "def f():\n    import fakeapp.b\n",
}

LIST_FORMAT = """\
[
  {
    "count": 1,
    "location": "",
    "message_hash": "fd3acf12",
    "module": "a",
    "rule": "no-cyclic-dependency"
  },
  {
    "count": 1,
    "location": "fakeapp/payments/service.py",
    "message_hash": "9579247b",
    "module": "payments",
    "rule": "no-internal-imports"
  },
  {
    "count": 1,
    "location": "fakeapp/payments/broken.py",
    "message_hash": "92a38062",
    "module": "payments",
    "rule": "parse-error"
  },
  {
    "count": 1,
    "location": "fakeapp/payments/service.py",
    "message_hash": "0d647c72",
    "module": "payments",
    "rule": "use-contracts"
  }
]
"""

Changes = dict[str, str | None]

ABSORBED: dict[str, Changes] = {
    "nothing changed": {},
    "names reordered": {
        "payments/service.py": SERVICE.replace(
            "OrderStatus, OrderError", "OrderError, OrderStatus"
        ).replace("_orders, _other", "_other, _orders")
    },
    "one of two private names fixed": {
        "payments/service.py": SERVICE.replace("_orders, _other", "_other")
    },
    "one of two types fixed": {
        "payments/service.py": SERVICE.replace("OrderStatus, OrderError", "OrderStatus").replace(
            ", e: OrderError", ""
        )
    },
    "names split over two statements": {
        "payments/service.py": SERVICE.replace(
            "import _orders, _other", "import _orders\nfrom fakeapp.orders import _other"
        )
    },
    "import written in another form": {
        "payments/service.py": SERVICE.replace(
            "from fakeapp.orders import _orders, _other",
            "from ..orders import (\n    _orders as stock,\n    _other,\n)",
        )
    },
    "lines moved": {
        "payments/service.py": f"import os\n\n\n{SERVICE}",
        "payments/broken.py": "import os\n\n\ndef f(:\n",
    },
    "file renamed": {"payments/service.py": None, "payments/billing.py": SERVICE},
    "file moved into a package": {
        "payments/service.py": None,
        "payments/api/__init__.py": "",
        "payments/api/service.py": SERVICE,
    },
    "module left the cycle": {"c/__init__.py": ""},
    "everything fixed": {
        "payments/service.py": None,
        "payments/broken.py": None,
        "a/__init__.py": "",
        "c/__init__.py": "",
    },
}

REPORTED: dict[str, tuple[Changes, str]] = {
    "another private name in the statement": (
        {"payments/service.py": SERVICE.replace("_orders, _other", "_orders, _other, _third")},
        "payments imports _third from orders",
    ),
    "another private name in a statement of its own": (
        {"payments/service.py": f"{SERVICE}\nfrom fakeapp.orders import _third\n"},
        "payments imports _third from orders",
    ),
    "another type": (
        {"payments/service.py": f"{SERVICE}\nfrom fakeapp.orders import Order\n"},
        "payments imports type(s) Order from orders",
    ),
    "the same private name in another file": (
        {"payments/refunds.py": "from fakeapp.orders import _orders\n"},
        "payments/refunds.py:1",
    ),
    "the same private name in another module": (
        {"c/refunds.py": "from fakeapp.orders import _orders\n"},
        "c imports _orders from orders",
    ),
    "a private name of another module": (
        {"payments/refunds.py": "from fakeapp.c import _orders\n"},
        "payments imports _orders from c",
    ),
    "another module in the cycle": (
        {"orders/api.py": "import fakeapp.a\n", "a/api.py": "import fakeapp.orders\n"},
        "cyclic dependency among modules: a, b, c, orders",
    ),
    "a second unreadable file": ({"payments/worse.py": "def g(:\n"}, "payments/worse.py"),
}


@pytest.fixture
def edit(make_fake_app, monkeypatch, tmp_path: Path):
    """Write the baselined application, then apply changes to it."""
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app({}, extra_files=FILES)

    def apply(changes: Changes) -> None:
        for name, source in changes.items():
            path = tmp_path / "fakeapp" / name
            path.parent.mkdir(exist_ok=True)
            path.unlink(missing_ok=True)
            if source is not None:
                path.write_text(source)

    return apply


def _verify(*args: str) -> Result:
    """Run the command as a process of its own would: nothing imported yet."""
    _runtime._reset_for_testing()
    for name in [name for name in sys.modules if name.split(".")[0] == "fakeapp"]:
        del sys.modules[name]
    return CliRunner().invoke(app, ["verify", *args])


@pytest.fixture(params=["current format", "list format"])
def baseline(request, edit, tmp_path: Path) -> Path:
    path = tmp_path / ".modulith-baseline.json"
    if request.param == "list format":
        path.write_text(LIST_FORMAT)
    else:
        assert _verify("--update-baseline").exit_code == 0
    return path


@pytest.mark.parametrize("changes", ABSORBED.values(), ids=ABSORBED)
def test_coupling_in_the_baseline_stays_accepted(edit, baseline: Path, changes: Changes) -> None:
    edit(changes)

    result = _verify("--mode=ratchet")

    assert result.exit_code == 0, result.output
    assert "no boundary violations beyond the baseline" in result.output


@pytest.mark.parametrize(("changes", "message"), REPORTED.values(), ids=REPORTED)
def test_new_coupling_is_reported_alone(
    edit, baseline: Path, changes: Changes, message: str
) -> None:
    edit(changes)

    result = _verify("--mode=ratchet")

    assert result.exit_code == 1, result.output
    assert message in result.output
    assert "1 error(s), 0 warning(s)" in result.output


@pytest.mark.parametrize("legacy", [False, True], ids=["current", "version-2"])
def test_private_imports_with_the_same_name_have_distinct_allowances(
    edit, tmp_path: Path, legacy: bool
) -> None:
    first = "from ..orders._customer import load\n"
    second = "from ..orders._payments import load as pay\n"
    edit({"payments/service.py": first})
    assert _verify("--update-baseline").exit_code == 0
    path = tmp_path / ".modulith-baseline.json"
    baseline = json.loads(path.read_text())
    (entry,) = [v for v in baseline["violations"] if v["rule"] == "no-internal-imports"]
    if legacy:
        baseline["version"] = 2
        entry["subject"] = "orders.load"
        path.write_text(json.dumps(baseline))
    else:
        assert entry["subject"] == "orders._customer.load"
    assert _verify("--mode=ratchet").exit_code == 0
    edit({"payments/service.py": first + first})
    assert _verify("--mode=ratchet").exit_code == 0

    edit({"payments/service.py": first + second})
    result = _verify("--mode=ratchet")

    assert result.exit_code == 1, result.output
    assert "1 error(s), 0 warning(s)" in result.output
    assert "fakeapp.orders._payments" in result.output
    assert "fakeapp.orders._customer" not in result.output


def test_a_new_edge_inside_a_known_cycle_is_named(edit) -> None:
    _verify("--update-baseline")
    edit({"a/api.py": "import fakeapp.c\n"})

    result = _verify("--mode=ratchet")

    assert result.exit_code == 1, result.output
    assert "a -> c  (fakeapp/a/api.py:1)" in result.output
    assert "not in the baseline: a -> c" in result.output


def test_a_new_name_is_reported_when_it_replaces_a_fixed_one(edit) -> None:
    _verify("--update-baseline")
    edit({"payments/service.py": SERVICE.replace("_other", "_third")})

    result = _verify("--mode=ratchet")

    assert result.exit_code == 1, result.output
    assert "payments imports _third from orders" in result.output


def test_an_empty_list_baseline_accepts_only_what_its_writer_could_not_see(
    edit, tmp_path: Path
) -> None:
    """The project was clean for the version that wrote ``[]``; uses through a
    module object are new to this one."""
    edit(
        {
            **dict.fromkeys(("payments/broken.py", "a/__init__.py", "c/__init__.py")),
            "payments/service.py": "from fakeapp import orders\nprint(orders._orders)\n",
        }
    )
    (tmp_path / ".modulith-baseline.json").write_text("[]\n")

    accepted = _verify("--mode=ratchet")
    edit({"payments/refunds.py": "from fakeapp.orders import _orders\n"})
    refused = _verify("--mode=ratchet")

    assert accepted.exit_code == 0, accepted.output
    assert "could not record 1 of the violations" in accepted.output
    assert "modulith verify --update-baseline" in accepted.output
    assert refused.exit_code == 1, refused.output
    assert "payments/refunds.py:1" in refused.output


def _same_import_in_two_files(edit, path: Path) -> None:
    """The baseline 0.13.2 writes when two files have the same statement."""
    entries = json.loads(LIST_FORMAT)
    twins = [
        entry | {"location": "fakeapp/payments/refunds.py"}
        for entry in entries
        if entry["rule"] == "no-internal-imports"
    ]
    path.write_text(json.dumps([*entries, *twins]))
    edit({"payments/refunds.py": "from fakeapp.orders import _orders, _other\n"})


@pytest.mark.parametrize("name", ["service.py", "refunds.py"])
def test_a_list_baseline_accepts_a_name_fixed_in_one_of_two_files(
    edit, tmp_path: Path, name: str
) -> None:
    _same_import_in_two_files(edit, tmp_path / ".modulith-baseline.json")
    assert _verify("--mode=ratchet").exit_code == 0

    source = (tmp_path / "fakeapp" / "payments" / name).read_text(encoding="utf-8")
    edit({f"payments/{name}": source.replace("_orders, _other", "_other")})

    assert _verify("--mode=ratchet").exit_code == 0


def test_a_list_baseline_still_reports_one_import_more_than_it_holds(edit, tmp_path: Path) -> None:
    _same_import_in_two_files(edit, tmp_path / ".modulith-baseline.json")
    edit({"payments/third.py": "from fakeapp.orders import _other\n"})

    result = _verify("--mode=ratchet")

    assert result.exit_code == 1
    assert "payments/third.py:1" in result.output
    assert "1 error(s)" in result.output


def test_a_rewritten_list_baseline_holds_everything(edit, tmp_path: Path) -> None:
    path = tmp_path / ".modulith-baseline.json"
    path.write_text(LIST_FORMAT)
    edit({"c/uses.py": "from fakeapp import orders\nprint(orders._orders)\n"})
    assert _verify("--mode=ratchet").exit_code == 0

    _verify("--update-baseline")
    edit({"b/uses.py": "from fakeapp import orders\nprint(orders._orders)\n"})
    result = _verify("--mode=ratchet")

    assert json.loads(path.read_text())["version"] == 3
    assert result.exit_code == 1, result.output
    assert "b uses 'fakeapp.orders._orders'" in result.output
    assert "1 error(s)" in result.output


def test_fixed_violations_are_offered_for_removal(edit) -> None:
    _verify("--update-baseline")
    edit({"payments/broken.py": None})

    result = _verify("--mode=ratchet")

    assert result.exit_code == 0, result.output
    assert "1 entry of .modulith-baseline.json no longer occurs" in result.output


def test_a_baseline_that_does_not_exist_is_named(edit) -> None:
    result = _verify("--mode=ratchet", "--baseline", "typo.json")

    assert result.exit_code == 1, result.output
    assert "baseline typo.json not found" in result.output


def test_the_baseline_beside_pyproject_is_found_from_a_subdirectory(
    edit, monkeypatch, tmp_path: Path
) -> None:
    (tmp_path / "pyproject.toml").write_text('[tool.modulith]\npackage = "fakeapp"\n')
    _verify("--update-baseline")
    monkeypatch.chdir(tmp_path / "fakeapp")

    result = _verify("--mode=ratchet")

    assert result.exit_code == 0, result.output


def test_a_baseline_without_a_mode_that_reads_it_draws_a_warning(edit) -> None:
    refused = _verify("--baseline", ".modulith-baseline.json")
    edit(ABSORBED["everything fixed"])
    clean = _verify("--baseline", ".modulith-baseline.json")

    assert (refused.exit_code, clean.exit_code) == (1, 0), refused.output + clean.output
    assert "no-internal-imports" in refused.output
    assert "Add --mode=ratchet" in refused.stderr
    assert "Add --mode=ratchet" in clean.stderr


def test_a_baseline_from_a_newer_version_says_so(edit, tmp_path: Path) -> None:
    (tmp_path / ".modulith-baseline.json").write_text('{"version": 4, "violations": []}')

    result = _verify("--mode=ratchet")

    assert result.exit_code == 1, result.output
    assert "upgrade modupy" in result.output


class _CountingRule:
    """A plugin rule that reports the same message *times* times."""

    times = 1

    @hookimpl
    def modulith_verify_module(self, module, all_modules) -> list[Violation]:
        if module.name != "orders":
            return []
        return [Violation(rule="team-rule", message="convention broken", module="orders")] * (
            self.times
        )


def test_a_plugin_rule_ratchets_by_message_and_count(edit) -> None:
    rule = _CountingRule()

    def verify(*args: str) -> Result:
        _runtime._reset_for_testing()
        _runtime._extra_plugins.append(rule)
        return CliRunner().invoke(app, ["verify", *args])

    verify("--update-baseline")
    same = verify("--mode=ratchet")
    rule.times = 2
    more = verify("--mode=ratchet")

    assert same.exit_code == 0, same.output
    assert more.exit_code == 1, more.output
    assert "1 error(s)" in more.output
