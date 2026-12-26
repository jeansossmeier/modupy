"""The record of event schemas: ``modulith events --update-schemas`` and what checks it.

Each test releases a small application, changes an event class and releases it
again, the way a developer would, then reads what ``modulith verify`` and
``modulith doctor`` say. Where a change is called safe or unreadable, an event
stored by the first release is read by the second one to see whether it is.
"""

from __future__ import annotations

import json
import os
import shutil
import sys
from pathlib import Path
from textwrap import dedent, indent
from types import SimpleNamespace
from typing import Any

import pytest
from typer.testing import CliRunner

from modulith.cli import app
from modulith.runtime import _runtime
from modulith.serializers import JsonEventSerializer

RECORD = Path(".modulith-schemas.json")
PLACED = "fakeapp.contracts.Placed"

HEAD = """\
from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Literal, NamedTuple, NotRequired, TypedDict
from uuid import UUID

from modulith import event

"""


def _dataclass(name: str, fields: str, decorator: str = "") -> str:
    return (
        f"{decorator}@dataclass(frozen=True)\nclass {name}:\n{indent(dedent(fields), '    ')}\n\n"
    )


def _placed(fields: str, before: str = "") -> str:
    """The contracts module with one event, and what stands above it."""
    return HEAD + dedent(before) + "\n" + _dataclass("Placed", fields, "@event\n")


def _line(fields: str) -> str:
    return _dataclass("Line", fields)


@pytest.fixture
def shop(make_fake_app, monkeypatch, tmp_path: Path):
    """An application whose contracts can be released again with other events."""
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setattr(sys, "dont_write_bytecode", True)
    make_fake_app({"contracts": _placed("order_id: str\n"), "orders": ""})

    def new_process() -> None:
        _runtime._reset_for_testing()
        for name in list(sys.modules):
            if name == "fakeapp" or name.startswith("fakeapp."):
                del sys.modules[name]

    def release(contracts: str, **modules: str) -> None:
        for name, source in {"contracts": contracts, **modules}.items():
            (tmp_path / "fakeapp" / name / "__init__.py").write_text(source, encoding="utf-8")
        new_process()

    def run(*args: str) -> Any:
        new_process()
        return CliRunner().invoke(app, list(args))

    def record(contracts: str) -> None:
        release(contracts)
        result = run("events", "--update-schemas")
        assert result.exit_code == 0, result.output

    return SimpleNamespace(release=release, run=run, record=record)


def _serializer() -> JsonEventSerializer:
    return JsonEventSerializer(allowed_event_types=[PLACED])


def _stored(value: str) -> bytes:
    """What the released application stores for ``Placed(<value>)``."""
    import fakeapp.contracts as contracts

    return _serializer().serialize(eval(f"Placed({value})", vars(contracts)))


def _reads(row: bytes) -> bool:
    """Whether the released application can read *row*."""
    import fakeapp.contracts  # noqa: F401  # as its worker would have

    try:
        _serializer().deserialize(row, PLACED)
    except (TypeError, ValueError):
        return False
    return True


# ---------------------------------------------------------------------------
# Changes that stored events, or a process still running, do not survive
# ---------------------------------------------------------------------------

STATUS = "class Status(Enum):\n    NEW = 'new'\n"
LINES = "order_id: str\nlines: list[Line]\n"
STORED_LINE = "'o-1', [Line('s')]"

# name: (before, after, a stored event, what the message says)
UNREADABLE = {
    "renamed field": (
        _placed("order_id: str\ntotal: int\n"),
        _placed("order_id: str\namount: int\n"),
        "'o-1', 5",
        "Placed has `amount` instead of `total`: events stored before know only `total`. "
        "Keep `total`, give `amount` a default, and fill both until",
    ),
    "new required field": (
        _placed("order_id: str\n"),
        _placed("order_id: str\ncurrency: str\n"),
        "'o-1'",
        "Placed gained `currency` without a default: events stored before it cannot be read. "
        "Give `currency` a default.",
    ),
    "changed type": (
        _placed("order_id: str\n"),
        _placed("order_id: UUID\n"),
        "'o-1'",
        "`order_id` changed from str to UUID. Events stored before hold the old type, and a "
        "process still running the old version expects it. Keep `order_id` as it was and add a "
        "new field with a default.",
    ),
    "removed enum value": (
        _placed("status: Status\n", STATUS + "    PAID = 'paid'\n"),
        _placed("status: Status\n", STATUS),
        "Status.PAID",
        "`status` no longer accepts 'paid', which stored events can hold. Keep the value until",
    ),
    "new required field of a nested value": (
        _placed(LINES, _line("sku: str\n")),
        _placed(LINES, _line("sku: str\nqty: int\n")),
        STORED_LINE,
        "Placed gained `lines[].qty` without a default",
    ),
    "renamed field of a nested value": (
        _placed(LINES, _line("sku: str\n")),
        _placed(LINES, _line("code: str\n")),
        STORED_LINE,
        "Placed has `lines[].code` instead of `lines[].sku`",
    ),
    "removed field of a nested value": (
        _placed(LINES, _line("sku: str\nqty: int = 1\n")),
        _placed(LINES, _line("sku: str\n")),
        STORED_LINE,
        "Placed no longer has `lines[].qty`",
    ),
    "changed type of an item": (
        _placed("skus: list[str]\n"),
        _placed("skus: list[int]\n"),
        "['s']",
        "`skus[]` changed from str to int",
    ),
    "newly stated type of an item": (
        _placed("skus: list\n"),
        _placed("skus: list[int]\n"),
        "['s']",
        "`skus[]` changed from any to int",
    ),
    "changed type of a dict's value": (
        _placed("prices: dict[str, int]\n"),
        _placed("prices: dict[str, UUID]\n"),
        "{'s': 5}",
        "`prices{}` changed from int to UUID",
    ),
    "removed member of a union": (
        _placed("total: str | int | float\n"),
        _placed("total: str | int\n"),
        "2.5",
        "`total` no longer accepts float, which stored events can hold. Keep it until",
    ),
    "required field of a value that holds itself": (
        _placed("root: Node\n", _dataclass("Node", "children: list[Node]\n")),
        _placed("root: Node\n", _dataclass("Node", "children: list[Node]\nname: str\n")),
        "Node([Node([])])",
        "Placed gained `root.name` without a default",
    ),
}

# These rows load, but not as what the listener was written for, or an older
# process cannot read what the new one publishes.
OTHER_BREAKING = {
    "removed field": (
        _placed("order_id: str\ntotal: int\n"),
        _placed("order_id: str\n"),
        "Placed no longer has `total`: its stored values are lost or cannot be read, and a "
        "process still running the old version needs it. Keep `total` until nothing stored or "
        "in flight has the old form.",
    ),
    "renamed field, with a default": (
        _placed("order_id: str\ntotal: int\n"),
        _placed("order_id: str\namount: int = 0\n"),
        "Placed has `amount` instead of `total`",
    ),
    "lost default": (
        _placed("order_id: str = ''\n"),
        _placed("order_id: str\n"),
        "`order_id` lost its default, so events stored before the field existed cannot be read. "
        "Keep the default until",
    ),
    "None no longer accepted": (
        _placed("note: str | None\n"),
        _placed("note: str\n"),
        "`note` no longer accepts None, which stored events can hold. Keep `| None` until",
    ),
    "removed literal": (
        _placed("size: Literal['s', 'm']\n"),
        _placed("size: Literal['s']\n"),
        "`size` no longer accepts 'm'",
    ),
    "wider number": (
        _placed("total: int\n"),
        _placed("total: float\n"),
        "`total` changed from int to float",
    ),
    "longer tuple": (
        _placed("point: Point\n", "class Point(NamedTuple):\n    x: int\n"),
        _placed("point: Point\n", "class Point(NamedTuple):\n    x: int\n    y: int\n"),
        "`point` changed from tuple of 1 to tuple of 2",
    ),
    "required key of a typed dict": (
        _placed("extra: Extra\n", "class Extra(TypedDict):\n    a: int\n"),
        _placed("extra: Extra\n", "class Extra(TypedDict):\n    a: int\n    b: int\n"),
        "Placed gained `extra.b`, which stored events do not have. Mark it `NotRequired`.",
    ),
}


def _breaking(result: Any) -> str:
    """The output of a ``verify`` that failed for the event's schema alone."""
    assert result.exit_code == 1, result.output
    assert result.stdout.count("[ERROR]") == result.stdout.count("event-schema") == 1
    return " ".join(result.stdout.split())


@pytest.mark.parametrize("name", UNREADABLE)
def test_a_change_that_makes_stored_events_unreadable_fails_verify(shop, name: str) -> None:
    before, after, value, message = UNREADABLE[name]
    shop.record(before)
    row = _stored(value)
    assert _reads(row)

    shop.release(after)

    assert not _reads(row)
    output = _breaking(shop.run("verify"))
    assert message in output
    assert (
        "If no such event is left, accept the change with `modulith events --update-schemas`."
        in output
    )


@pytest.mark.parametrize("name", OTHER_BREAKING)
def test_a_change_that_breaks_a_listener_or_an_older_process_fails_verify(shop, name) -> None:
    before, after, message = OTHER_BREAKING[name]
    shop.record(before)

    shop.release(after)

    assert message in _breaking(shop.run("verify"))


def test_the_message_points_at_the_event_class(shop) -> None:
    shop.record(_placed("order_id: str\n"))
    source = _placed("order_id: str\ncurrency: str\n")
    shop.release(source)

    line = source.splitlines().index("class Placed:") + 1

    assert f"fakeapp/contracts/__init__.py:{line}" in shop.run("verify").stdout


def test_following_the_advice_keeps_a_stored_event_readable(shop) -> None:
    shop.record(_placed("order_id: str\ntotal: int\n"))
    row = _stored("'o-1', 5")

    shop.release(_placed("order_id: str\ntotal: int\namount: int = 0\n"))

    assert _reads(row)
    assert shop.run("verify").exit_code == 0


def test_a_removed_event_fails_verify(shop) -> None:
    shop.record(_placed("order_id: str\n") + _dataclass("Shipped", "order_id: str\n", "@event\n"))

    shop.release(_placed("order_id: str\n"))

    assert (
        "Shipped (fakeapp.contracts.Shipped) is gone: stored events of that class cannot be "
        "read. Keep the class until nothing stored or in flight has the old form."
    ) in _breaking(shop.run("verify"))


def test_a_moved_event_is_named_as_moved(shop) -> None:
    shop.record(_placed("order_id: str\n"))

    shop.release("", orders=_placed("order_id: str\n"))

    output = _breaking(shop.run("verify"))
    assert "Placed moved from fakeapp.contracts.Placed to fakeapp.orders.Placed" in output
    assert "Keep the class where it was until" in output


# ---------------------------------------------------------------------------
# Changes that are safe
# ---------------------------------------------------------------------------

OLD_PROCESSES = "Processes still running the old version cannot read the new form of "

# name: (before, after, a stored event, what else the message says)
SAFE = {
    "new field with a default": (
        _placed("order_id: str\n"),
        _placed("order_id: str\ngift: bool = False\n"),
        "'o-1'",
        "(`gift`)",
    ),
    "new default": (
        _placed("order_id: str\n"),
        _placed("order_id: str = ''\n"),
        "'o-1'",
        "(`order_id`)",
    ),
    "None newly accepted": (
        _placed("order_id: str\n"),
        _placed("order_id: str | None\n"),
        "'o-1'",
        "(`order_id`)",
    ),
    "new enum value": (
        _placed("status: Status\n", STATUS),
        _placed("status: Status\n", STATUS + "    PAID = 'paid'\n"),
        "Status.NEW",
        OLD_PROCESSES + "`status`: replace them before anything publishes it.",
    ),
    "new defaulted field of a nested value": (
        _placed(LINES, _line("sku: str\n")),
        _placed(LINES, _line("sku: str\nqty: int = 1\n")),
        STORED_LINE,
        OLD_PROCESSES + "`lines[].qty`",
    ),
    "new optional key of a typed dict": (
        _placed("extra: Extra\n", "class Extra(TypedDict):\n    a: int\n"),
        _placed("extra: Extra\n", "class Extra(TypedDict):\n    a: int\n    b: NotRequired[int]\n"),
        "{'a': 1}",
        "(`extra.b`)",
    ),
}


@pytest.mark.parametrize("name", SAFE)
def test_a_change_that_stored_events_survive_only_asks_to_be_recorded(shop, name: str) -> None:
    before, after, value, message = SAFE[name]
    shop.record(before)
    row = _stored(value)

    shop.release(after)

    assert _reads(row)
    result = shop.run("verify")
    output = " ".join(result.stdout.split())
    assert result.exit_code == 0, output
    assert "[WARNING] event-schema: Placed changed in a way stored events survive" in output
    assert message in output
    assert "Run `modulith events --update-schemas` and commit .modulith-schemas.json." in output


def test_only_a_new_top_level_field_is_harmless_to_older_processes(shop) -> None:
    shop.record(_placed("order_id: str\n"))
    shop.release(_placed("order_id: str\ngift: bool = False\n"))

    assert "still running" not in shop.run("verify").stdout


def test_a_new_event_asks_to_be_recorded(shop) -> None:
    shop.record(_placed("order_id: str\n"))
    shop.release(_placed("order_id: str\n") + _dataclass("Shipped", "id: str\n", "@event\n"))

    result = shop.run("verify")

    assert result.exit_code == 0
    assert "Shipped is not in the record yet." in result.stdout


@pytest.mark.parametrize(
    "after",
    [
        pytest.param(_placed("b: int = 0\na: str = ''\n"), id="reordered"),
        pytest.param(
            _placed("a: Text = ''\nb: int = 0\n", "Text = str\n"), id="another name for the type"
        ),
        pytest.param(_placed("a: str = 'other'\nb: int = 1\n"), id="another default"),
        pytest.param(
            _placed("a: str = ''\nb: int = 0\n\ndef total(self) -> int:\n    return self.b\n"),
            id="a method",
        ),
    ],
)
def test_a_change_that_does_not_travel_says_nothing(shop, after: str) -> None:
    shop.record(_placed("a: str = ''\nb: int = 0\n"))
    shop.release(after)

    result = shop.run("verify")

    assert result.exit_code == 0
    assert "event-schema" not in result.stdout


# ---------------------------------------------------------------------------
# The record
# ---------------------------------------------------------------------------


def test_the_record_holds_one_field_per_line(shop) -> None:
    shop.record(
        _placed(
            "order_id: str\nstatus: Status\nlines: list[Line]\nnote: str | None = None\n",
            STATUS + "\n\n" + _line("sku: str\n"),
        )
    )

    assert RECORD.read_text(encoding="utf-8") == dedent("""\
        {
          "version": 2,
          "events": {
            "fakeapp.contracts.Placed": {
              "lines": {"type": "list"},
              "lines[]": {"type": "object"},
              "lines[].sku": {"type": "str"},
              "note": {"type": "str", "nullable": true, "optional": true},
              "order_id": {"type": "str"},
              "status": {"type": "enum", "values": ["new"]}
            }
          }
        }
        """)


def test_a_union_is_recorded_the_same_on_every_python_version(shop) -> None:
    # Python 3.14 names the inner union `int | None`, older versions `typing.Optional[int]`.
    shop.record(
        HEAD.replace("import Literal", "import Literal, Optional, Union")
        + _dataclass("Placed", "total: Union[str, dict[str, Optional[int]]]\n", "@event\n")
    )

    fields = json.loads(RECORD.read_text(encoding="utf-8"))["events"][PLACED]

    assert sorted(fields) == [
        "total",
        "total<dict int str>",
        "total<dict int str>{key}",
        "total<dict int str>{}",
        "total<str>",
    ]


@pytest.mark.skipif(sys.version_info < (3, 14), reason="the name would stop the import")
def test_an_event_with_an_annotation_that_does_not_resolve_is_recorded(shop) -> None:
    shop.record(
        "from modulith import event\n\n\n@event\nclass Placed:\n"
        "    def __init__(self, order_id: str, debug: Missing = None) -> None:\n"
        "        self.order_id, self.debug = order_id, debug\n"
    )

    assert '"debug": ' in RECORD.read_text(encoding="utf-8")
    assert shop.run("verify").exit_code == 0


def test_events_of_a_test_suite_are_not_recorded(shop, tmp_path: Path) -> None:
    tests = tmp_path / "fakeapp" / "orders" / "tests"
    tests.mkdir()
    (tests / "__init__.py").write_text("", encoding="utf-8")
    (tests / "test_orders.py").write_text(_placed("id: str\n"), encoding="utf-8")

    shop.record(_placed("order_id: str\n"))

    assert list(json.loads(RECORD.read_text(encoding="utf-8"))["events"]) == [PLACED]


def test_recording_again_names_the_breaking_changes_it_accepts(shop) -> None:
    shop.record(_placed("order_id: str\ntotal: int\n"))
    shop.release(_placed("order_id: str\n"))

    result = shop.run("events", "--update-schemas")

    assert result.exit_code == 0
    accepted, recorded = result.stdout.splitlines()
    assert accepted.startswith("accepted: Placed no longer has `total`")
    assert recorded == "recorded 1 event schema(s) in .modulith-schemas.json. Commit it."
    assert shop.run("verify").exit_code == 0


def test_recording_warns_when_git_ignores_the_record(shop, tmp_path: Path) -> None:
    (tmp_path / ".gitignore").write_text(".venv/\n.modulith-schemas.json\n", encoding="utf-8")

    result = shop.run("events", "--update-schemas")

    assert result.exit_code == 0
    assert "lists .modulith-schemas.json, so git leaves it out. Remove that line." in result.stderr


@pytest.mark.parametrize("extra", ["orders", "--json"])
def test_recording_takes_no_name_and_prints_no_list(shop, extra: str) -> None:
    result = shop.run("events", "--update-schemas", extra)

    assert result.exit_code == 1
    assert "use it alone" in result.stderr
    assert not RECORD.exists()


def test_the_record_beside_pyproject_is_used_from_a_directory_below(
    shop, monkeypatch, tmp_path: Path
) -> None:
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith]\npackage = "fakeapp"\n', encoding="utf-8"
    )
    monkeypatch.chdir(tmp_path / "fakeapp")
    shop.record(_placed("order_id: str\n"))
    assert (tmp_path / RECORD).is_file()

    shop.release(_placed("order_id: str\ncurrency: str\n"))

    assert "gained `currency`" in _breaking(shop.run("verify"))


@pytest.mark.parametrize(
    ("content", "reason"),
    [
        ("{not json", "cannot be read"),
        ("[1, 2]", "is no record of event schemas"),
        ('{"version": 3, "events": {}}', "not in a format this version of modupy reads"),
        ('{"version": 2, "events": []}', "is no record of event schemas"),
        ('{"version": 2, "events": {"a.Paid": []}}', "is no record of event schemas"),
        (
            '{"version": 2, "events": {"a.Paid": {"amount": "int"}}}',
            "is no record of event schemas",
        ),
    ],
)
def test_a_damaged_record_is_reported_and_left_alone(shop, content: str, reason: str) -> None:
    RECORD.write_text(content, encoding="utf-8")

    for command in (["verify"], ["doctor"], ["events", "--update-schemas"]):
        result = shop.run(*command)

        assert result.exit_code == 1, command
        output = " ".join((result.stdout + result.stderr).split())
        assert reason in output, command
        assert "Restore it from version control, or delete it and run" in output, command
        assert "Traceback" not in output, command
    assert RECORD.read_text(encoding="utf-8") == content


# ---------------------------------------------------------------------------
# Without a record, nothing is new
# ---------------------------------------------------------------------------

# What earlier versions wrote on every run of ``modulith doctor``.
HASHES = '{\n  "contracts.Placed": "0123456789ab"\n}'


@pytest.mark.parametrize("content", [None, HASHES, "{}"], ids=["no file", "hashes", "empty"])
def test_without_a_record_nothing_is_compared_or_written(shop, content: str | None) -> None:
    if content is not None:
        RECORD.write_text(content, encoding="utf-8")
    shop.release(_placed("order_id: str\ncurrency: str\n"))

    verified, checked = shop.run("verify"), shop.run("doctor")

    assert verified.exit_code == checked.exit_code == 0
    assert "schema" not in verified.output
    assert (
        "✓ schema drift — not tracked; `modulith events --update-schemas` starts a record of the "
        "event schemas"
    ) in checked.stdout
    assert (RECORD.read_text(encoding="utf-8") if RECORD.exists() else None) == content


def test_recording_replaces_the_hashes_of_earlier_versions(shop) -> None:
    RECORD.write_text(HASHES, encoding="utf-8")

    result = shop.run("events", "--update-schemas")

    assert result.stdout == "recorded 1 event schema(s) in .modulith-schemas.json. Commit it.\n"
    assert list(json.loads(RECORD.read_text(encoding="utf-8"))["events"]) == [PLACED]


# ---------------------------------------------------------------------------
# doctor, and the ways to accept a change
# ---------------------------------------------------------------------------


def test_doctor_reports_the_same_change_every_time(shop) -> None:
    shop.record(_placed("order_id: str\n"))
    recorded = RECORD.read_bytes()
    assert "✓ schema drift — 1 event schema(s) as recorded" in shop.run("doctor").stdout
    shop.release(_placed("order_id: str\ncurrency: str\n"))

    first, second = shop.run("doctor"), shop.run("doctor")

    assert first.exit_code == 1
    assert "✗ schema drift — 1 change(s) since .modulith-schemas.json was recorded" in first.stdout
    assert "Placed gained `currency` without a default" in first.stdout
    assert "✓ boundary health — 0 violation(s)" in first.stdout
    assert second.stdout == first.stdout
    assert RECORD.read_bytes() == recorded


def test_doctor_only_warns_about_a_change_stored_events_survive(shop) -> None:
    shop.record(_placed("order_id: str\n"))
    shop.release(_placed("order_id: str\ngift: bool = False\n"))

    result = shop.run("doctor")

    assert result.exit_code == 0
    assert "overall: warn" in result.stdout
    assert "schema drift — 1 change(s)" in result.stdout


@pytest.mark.skipif(
    os.name == "nt" or (hasattr(os, "geteuid") and os.geteuid() == 0),
    reason="the directory stays writable for this user",
)
def test_doctor_works_in_a_directory_it_cannot_write_to(shop, tmp_path: Path) -> None:
    before = sorted(path.name for path in tmp_path.iterdir())
    tmp_path.chmod(0o555)
    try:
        result = shop.run("doctor")
    finally:
        tmp_path.chmod(0o755)

    assert result.exit_code == 0, result.stdout
    assert sorted(path.name for path in tmp_path.iterdir()) == before


def test_a_change_can_be_accepted_where_the_event_is(shop) -> None:
    shop.record(_placed("order_id: str\n"))
    changed = _placed("order_id: str\ncurrency: str\n")
    shop.release(
        changed.replace("class Placed:", "class Placed:  # modulith: ignore[event-schema]")
    )

    result = shop.run("verify")

    assert result.exit_code == 0, result.stdout


def test_a_baseline_accepts_a_change_and_catches_the_next_one(shop) -> None:
    shop.record(_placed("order_id: str\n"))
    shop.release(_placed("order_id: str\ncurrency: str\n"))
    assert shop.run("verify", "--update-baseline").exit_code == 0
    assert shop.run("verify", "--mode=ratchet").exit_code == 0

    shop.release(_placed("order_id: str\ncurrency: str\ncountry: str\n"))

    assert "gained `country`" in _breaking(shop.run("verify", "--mode=ratchet"))


def test_disabling_the_rule_silences_it(shop, tmp_path: Path) -> None:
    shop.record(_placed("order_id: str\n"))
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith.verify]\ndisabled_rules = ["event-schema"]\n',
        encoding="utf-8",
    )
    shop.release(_placed("order_id: str\ncurrency: str\n"))

    assert shop.run("verify").exit_code == 0


def test_strict_boundaries_warns_and_still_starts(shop, caplog) -> None:
    shop.record(_placed("order_id: str\n"))
    shop.release(_placed("order_id: str\ncurrency: str\n"))

    _runtime.configure(package="fakeapp", strict_boundaries=True)
    _runtime.ensure_bootstrapped()

    assert [r.levelname for r in caplog.records if "gained `currency`" in r.getMessage()] == [
        "WARNING"
    ]


def test_the_record_travels_with_the_repository(shop, monkeypatch, tmp_path: Path) -> None:
    """A checkout elsewhere, such as the CI's, compares with the committed file."""
    shop.record(_placed("order_id: str\n"))
    shop.release(_placed("order_id: str\ncurrency: str\n"))
    checkout = tmp_path / "elsewhere" / "shop"
    checkout.mkdir(parents=True)
    shutil.copytree(tmp_path / "fakeapp", checkout / "fakeapp")
    shutil.copy(tmp_path / RECORD, checkout)
    monkeypatch.syspath_prepend(str(checkout))
    monkeypatch.chdir(checkout)

    assert "gained `currency`" in _breaking(shop.run("verify"))
