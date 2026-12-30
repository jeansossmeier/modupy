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
from dataclasses import fields, is_dataclass
from decimal import Decimal
from enum import Enum
from pathlib import Path
from textwrap import dedent, indent
from types import ModuleType, SimpleNamespace
from typing import Any, NamedTuple

import pytest
from typer.testing import CliRunner

from modulith._schemas import EventClass, EventClasses, compare, event_fields
from modulith.cli import app
from modulith.runtime import _runtime
from modulith.serializers import JsonEventSerializer

RECORD = Path(".modulith-event-schemas.json")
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

    return SimpleNamespace(release=release, run=run, record=record, new_process=new_process)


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
CARD_OR_CASH = _dataclass("Card", "no: str\n") + _dataclass("Cash", "amount: int\n")
ITEM_AND_BOOK = _dataclass("Item", "sku: str\n") + "@dataclass(frozen=True)\nclass Book(Item):\n"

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
    "renamed member of a union": (
        _placed("paid: Card | Cash\n", CARD_OR_CASH),
        _placed("paid: CreditCard | Cash\n", CARD_OR_CASH.replace("Card", "CreditCard")),
        "Card('4111')",
        "Placed: `paid` no longer accepts fakeapp.contracts.Card, which stored events can hold. "
        "Keep it until",
    ),
    "removed field of a subclass": (
        _placed("item: Item\n", ITEM_AND_BOOK + "    pages: int = 0\n"),
        _placed("item: Item\n", ITEM_AND_BOOK + "    pass\n"),
        "Book('s', 3)",
        "Placed no longer has `item<fakeapp.contracts.Book>.pages`: its stored values are lost or "
        "cannot be read. Keep",
    ),
    "renamed subclass": (
        _placed("item: Item\n", ITEM_AND_BOOK + "    pages: int = 0\n"),
        _placed(
            "item: Item\n", ITEM_AND_BOOK.replace("Book", "PrintedBook") + "    pages: int = 0\n"
        ),
        "Book('s', 3)",
        "Placed: `item` no longer accepts fakeapp.contracts.Book, which stored events can hold.",
    ),
    "new required field of a class with a subclass, named once": (
        _placed("item: Item\n", ITEM_AND_BOOK + "    pages: int = 0\n"),
        _placed(
            "item: Item\n",
            ITEM_AND_BOOK.replace("sku: str", "sku: str\n    ean: str") + "    pages: int = 0\n",
        ),
        "Item('s')",
        "Placed gained `item.ean` without a default",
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
    assert result.stdout.count("[ERROR]") == result.stdout.count("event-schema:") == 1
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


def test_key_union_order_changes_or_merges_stored_keys(shop) -> None:
    shop.record(_placed("prices: dict[str | int, int]\n"))
    single = _stored("{'001': 5}")
    pair = _stored("{'001': 5, '1': 9}")

    shop.release(_placed("prices: dict[int | str, int]\n"))

    assert not _reads(pair)
    assert _serializer().deserialize(single, PLACED).prices == {1: 5}
    assert "`prices{key}` changed" in _breaking(shop.run("verify"))


def test_mapping_can_keep_text_keys_that_a_dict_converts(shop) -> None:
    source = _placed("prices: Mapping[int | str, int]\n", "from collections.abc import Mapping\n")
    shop.record(source)
    row = _stored("{'001': 5}")
    assert _serializer().deserialize(row, PLACED).prices == {"001": 5}
    shop.release(source.replace("Mapping[", "dict["))

    assert _reads(row)
    assert _serializer().deserialize(row, PLACED).prices == {1: 5}
    assert "`prices{key}` changed" in _breaking(shop.run("verify"))


@pytest.mark.parametrize("key", ["str", "int", "str | int"])
def test_equivalent_mapping_key_readers_are_compatible(shop, key: str) -> None:
    source = _placed(f"prices: Mapping[{key}, int]\n", "from collections.abc import Mapping\n")
    shop.record(source)
    shop.release(source.replace("Mapping[", "dict["))
    result = shop.run("verify")
    assert result.exit_code == 0, result.output
    assert "event-schema" not in result.stdout


def test_enum_key_precedence_tracks_what_the_reader_selects(shop) -> None:
    members = "    NUMBER = 1\n    TEXT = '1'\n"
    source = _placed("prices: dict[Code, int]\n", "class Code(Enum):\n" + members)
    shop.record(source)
    row = _stored("{Code.NUMBER: 5}")
    assert next(iter(_serializer().deserialize(row, PLACED).prices)).name == "NUMBER"
    shop.release(source.replace(members, "    TEXT = '1'\n    NUMBER = 1\n"))

    assert _reads(row)
    assert next(iter(_serializer().deserialize(row, PLACED).prices)).name == "TEXT"
    assert "`prices{key}` changed" in _breaking(shop.run("verify"))


@pytest.mark.parametrize("number_first", [True, False])
def test_adding_an_enum_key_only_breaks_if_it_takes_over_a_stored_key(
    shop, number_first: bool
) -> None:
    text = "    TEXT = '1'\n"
    number = "    NUMBER = 1\n"
    source = _placed("prices: dict[Code, int]\n", "class Code(Enum):\n" + text)
    shop.record(source)
    row = _stored("{Code.TEXT: 5}")
    shop.release(source.replace(text, number + text if number_first else text + number))

    assert _reads(row)
    key = next(iter(_serializer().deserialize(row, PLACED).prices))
    result = shop.run("verify")
    if number_first:
        assert key.name == "NUMBER"
        assert "`prices{key}` changed" in _breaking(result)
    else:
        assert key.name == "TEXT"
        assert result.exit_code == 0, result.output


@pytest.mark.parametrize(
    ("field", "members"),
    [
        ("code: Code", "    NUMBER = 1\n    TEXT = '1'\n"),
        ("prices: dict[Code, int]", "    NUMBER = 1\n    TEXT = '2'\n"),
    ],
)
def test_enum_order_does_not_matter_without_a_shared_key(shop, field: str, members: str) -> None:
    source = _placed(field + "\n", "class Code(Enum):\n" + members)
    shop.record(source)
    shop.release(source.replace(members, "".join(reversed(members.splitlines(keepends=True)))))
    result = shop.run("verify")
    assert result.exit_code == 0, result.output
    assert "event-schema" not in result.stdout


def test_a_tagged_union_can_be_reordered(shop) -> None:
    shop.record(_placed("prices: list[str | int]\n"))
    row = _stored("['001', 1]")
    shop.release(_placed("prices: list[int | str]\n"))

    assert _reads(row)
    assert _serializer().deserialize(row, PLACED).prices == ["001", 1]
    result = shop.run("verify")
    assert result.exit_code == 0, result.output
    assert "event-schema" not in result.stdout


def test_earlier_record_without_key_precedence_can_be_updated(shop) -> None:
    shop.release(_placed("prices: dict[str | int, int]\n"))
    old = {
        "prices": {"type": "dict"},
        "prices{key}": {"type": "union"},
        "prices{key}<int>": {"type": "int"},
        "prices{key}<str>": {"type": "str"},
        "prices{}": {"type": "int"},
    }
    RECORD.write_text(json.dumps({"version": 2, "events": {PLACED: old}}), encoding="utf-8")

    result = shop.run("verify")
    assert result.exit_code == 0, result.output
    assert "event-schema" in result.stdout
    assert shop.run("events", "--update-schemas").exit_code == 0
    assert _recorded()[PLACED]["prices{key}"]["precedence"] == ["str", "int"]


@pytest.mark.parametrize("collection", ["set", "frozenset"])
def test_collection_that_loses_duplicates_fails_verify(shop, collection: str) -> None:
    shop.record(_placed("ids: list[int]\n"))
    row = _stored("[17, 20, 17]")
    shop.release(_placed(f"ids: {collection}[int]\n"))

    assert _reads(row)
    assert _serializer().deserialize(row, PLACED).ids == {17, 20}
    assert "`ids` changed" in _breaking(shop.run("verify"))


def test_untagged_union_items_change_type_under_a_concrete_collection(shop) -> None:
    imports = "from collections.abc import Sequence\nfrom decimal import Decimal\n"
    shop.record(_placed("prices: Sequence[Decimal | str]\n", imports))
    row = _stored("['2.30']")
    assert _serializer().deserialize(row, PLACED).prices == ["2.30"]
    shop.release(_placed("prices: list[Decimal | str]\n", imports))

    assert _reads(row)
    assert _serializer().deserialize(row, PLACED).prices == [Decimal("2.30")]
    assert "`prices[]` changed" in _breaking(shop.run("verify"))


@pytest.mark.parametrize(
    ("definition", "value"),
    [
        pytest.param(
            "type Tree = int | list[Tree]\n",
            "[1, [2]]",
            marks=pytest.mark.skipif(sys.version_info < (3, 12), reason="PEP 695"),
        ),
        ("class Tree(NamedTuple):\n    branch: Tree | None\n", "Tree(Tree(None))"),
    ],
)
def test_recursive_schema_records_a_stable_reference(shop, definition: str, value: str) -> None:
    source = _placed("root: Tree\n", definition)
    shop.record(source)
    row = _stored(value)
    assert _reads(row)
    record = RECORD.read_bytes()
    assert b"reference" in record
    shop.record(source)
    assert RECORD.read_bytes() == record
    result = shop.run("verify")
    assert result.exit_code == 0, result.output
    assert "event-schema" not in result.stdout


@pytest.mark.parametrize(
    "fields",
    [
        "order_id: str\naudit: InitVar[str] = 'system'\n",
        "order_id: str\n\ndef __init__(self, order_id: str, *, audit: str = 'system'):\n"
        "    object.__setattr__(self, 'order_id', order_id)\n",
    ],
)
def test_required_constructor_input_is_missing_from_stored_events(shop, fields: str) -> None:
    source = _placed(fields, "from dataclasses import InitVar\n")
    shop.record(source)
    row = _stored("'o-1'")
    assert json.loads(row) == {"order_id": "o-1"}
    shop.release(source.replace(" = 'system'", ""))

    assert not _reads(row)
    assert "audit" in _breaking(shop.run("verify"))


@pytest.mark.parametrize("parameters", ["order_id, /", "order_id='', /", ""])
def test_a_stored_field_must_be_accepted_as_a_keyword(shop, parameters: str) -> None:
    shop.record(_placed("order_id: str\n"))
    row = _stored("'o-1'")
    shop.release(_placed(f"order_id: str\n\ndef __init__(self, {parameters}):\n    pass\n"))

    assert not _reads(row)
    assert "`order_id` as a keyword" in _breaking(shop.run("verify"))


def test_a_custom_constructor_can_still_take_the_stored_keywords(shop) -> None:
    shop.record(_placed("order_id: str\n"))
    row = _stored("'o-1'")
    shop.release(
        _placed(
            "order_id: str\n\ndef __init__(self, **values):\n"
            "    object.__setattr__(self, 'order_id', values['order_id'])\n"
        )
    )

    assert _reads(row)
    assert shop.run("verify").exit_code == 0


@pytest.mark.parametrize("extra", ["", "    PAID = 'paid'\n"])
def test_nested_enum_values_compare_by_json_type(shop, extra: str) -> None:
    source = _placed("status: Status\n", "class Status(Enum):\n    NEW = (1, 'x')\n")
    shop.record(source)
    row = _stored("Status.NEW")
    shop.release(source.replace("(1, 'x')\n", "(True, 'x')\n" + extra))

    assert not _reads(row)
    assert "`status` no longer accepts [1, 'x']" in _breaking(shop.run("verify"))


@pytest.mark.parametrize(
    ("value", "similar_text"),
    [("datetime(2026, 1, 2, 3, 4)", "2026-01-02 03:04:00"), ("(1, 'x')", "(1, 'x')")],
)
def test_recorded_enum_choices_are_the_stored_json_values(
    shop, value: str, similar_text: str
) -> None:
    source = _placed(
        "status: Status\n",
        "from datetime import datetime\nclass Status(Enum):\n    NEW = " + value + "\n",
    )
    shop.record(source)
    row = _stored("Status.NEW")
    assert _recorded()[PLACED]["status"]["values"] == [json.loads(row)["status"]]
    assert "event-schema" not in shop.run("verify").stdout
    shop.release(source.replace(value, repr(similar_text)))

    assert not _reads(row)
    assert "`status` no longer accepts" in _breaking(shop.run("verify"))


def test_version_2_lists_sets_and_rich_enums_can_be_refreshed(shop) -> None:
    source = _placed(
        "ids: list[int]\nitems: set[int]\nstatus: Status\n",
        "from datetime import datetime\nclass Status(Enum):\n"
        "    NEW = datetime(2026, 1, 2, 3, 4)\n    PAID = (1, 'x')\n",
    )
    shop.release(source)
    old = {
        "ids": {"type": "list"},
        "ids[]": {"type": "int"},
        "items": {"type": "list"},
        "items[]": {"type": "int"},
        "status": {"type": "enum", "values": ["(1, 'x')", "2026-01-02 03:04:00"]},
    }
    RECORD.write_text(json.dumps({"version": 2, "events": {PLACED: old}}), encoding="utf-8")
    original = RECORD.read_bytes()
    result = shop.run("verify")
    assert result.exit_code == 0, result.output
    assert "modulith events --migrate-schemas" in " ".join(result.stdout.split())
    assert "--update-schemas" not in result.stdout
    assert RECORD.read_bytes() == original

    shop.release(source.replace("    PAID =", "    EXTRA = 'extra'\n    PAID ="))
    result = shop.run("verify")
    assert result.exit_code == 0, result.output
    assert "cannot read the new form of `status`" in " ".join(result.stdout.split())

    shop.release(source.replace("    PAID = (1, 'x')\n", ""))
    assert "`status` no longer accepts" in _breaking(shop.run("verify"))
    shop.release(source)
    updated = shop.run("events", "--migrate-schemas")
    assert updated.exit_code == 0, updated.output
    assert "accepted:" not in updated.stdout
    assert json.loads(RECORD.read_bytes())["version"] == 3
    assert _recorded()[PLACED]["items"]["type"] == "set"
    assert ["2026-01-02T03:04:00", [1, "x"]] == _recorded()[PLACED]["status"]["values"]
    assert "event-schema" not in shop.run("verify").stdout

    shop.release(source.replace("ids: list", "ids: set"))
    assert "`ids` changed from list to set" in _breaking(shop.run("verify"))


def test_every_way_one_field_breaks_is_named(shop) -> None:
    shop.record(_placed("size: Literal['s', 'm'] | None = None\n"))
    shop.release(_placed("size: Literal['s']\n"))

    output = " ".join(shop.run("verify").stdout.split())

    assert "`size` no longer accepts 'm'" in output
    assert "`size` no longer accepts None" in output
    assert "`size` lost its default" in output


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
    row = _stored("'o-1'")

    shop.release("", orders=_placed("order_id: str\n"))

    output = _breaking(shop.run("verify"))
    assert "Placed moved from fakeapp.contracts.Placed to fakeapp.orders.Placed" in output
    assert (
        "stored events and other processes know it by the old path, under which no listener "
        "receives it any more. Keep the class where it was until"
    ) in output
    # What an outbox or a consumer whose listeners name the class at its new path does.
    with pytest.raises(ValueError, match="not in the allowed event types"):
        JsonEventSerializer(allowed_event_types=["fakeapp.orders.Placed"]).deserialize(row, PLACED)


REEXPORT = "from fakeapp.contracts.events import Placed as Placed\n"


def test_a_moved_event_is_named_as_moved_where_the_old_import_still_works(
    shop, tmp_path: Path
) -> None:
    shop.record(_placed("order_id: str\n"))

    (tmp_path / "fakeapp" / "contracts" / "events.py").write_text(
        _placed("order_id: str\n"), encoding="utf-8"
    )
    shop.release(REEXPORT)

    output = _breaking(shop.run("verify"))
    assert "Placed moved from fakeapp.contracts.Placed to fakeapp.contracts.events.Placed" in output
    assert (
        "under which no listener receives it any more, although it can still be imported. Keep "
        "the class where it was until"
    ) in output


def test_an_event_renamed_behind_an_alias_is_named_as_renamed(shop) -> None:
    shop.record(_placed("order_id: str\n"))

    shop.release(
        HEAD + _dataclass("OrderPlaced", "order_id: str\n", "@event\n") + "Placed = OrderPlaced\n"
    )

    assert (
        "Placed was renamed from fakeapp.contracts.Placed to fakeapp.contracts.OrderPlaced: "
        "stored events and other processes know it by the old name, under which no listener "
        "receives it any more, although it can still be imported. Keep the class under its old "
        "name until nothing stored or in flight has the old form."
    ) in _breaking(shop.run("verify"))


def test_a_moved_event_that_keeps_its_name_on_the_wire_is_no_change(shop, tmp_path: Path) -> None:
    shop.record(_placed("order_id: str\n"))

    (tmp_path / "fakeapp" / "contracts" / "events.py").write_text(
        _placed("order_id: str\n") + "Placed.__module__ = 'fakeapp.contracts'\n",
        encoding="utf-8",
    )
    shop.release(REEXPORT)

    result = shop.run("verify")
    assert result.exit_code == 0, result.output
    assert "event-schema" not in result.stdout


# ---------------------------------------------------------------------------
# Events without @event, which are delivered and stored like the others
# ---------------------------------------------------------------------------

UNMARKED = "".join(
    _dataclass(name, "order_id: str\n") for name in ("Heard", "Sent", "Both", "Unused")
)
CONNECT = """\
from fakeapp.contracts import Both, Heard, Sent
from modulith import listener, publish


@listener
async def on_heard(event: Heard) -> None: ...


@listener
async def on_both(event: Both) -> None: ...


async def send() -> None:
    await publish(Sent(order_id="o-1"))
    both = Both(order_id="o-1")
    await publish(both)
"""


def test_an_event_without_its_mark_is_recorded_and_compared(shop) -> None:
    placed = _placed("order_id: str\n")
    shop.release(placed + UNMARKED, orders=CONNECT)
    listed = json.loads(shop.run("events", "--json").stdout)["events"]

    assert shop.run("events", "--update-schemas").exit_code == 0

    assert sorted(_recorded()) == sorted(event["type"] for event in listed)
    assert [name.rpartition(".")[2] for name in sorted(_recorded())] == [
        "Both",
        "Heard",
        "Placed",
        "Sent",
    ]
    assert shop.run("verify").exit_code == 0
    for name in ("Heard", "Sent", "Both"):
        head = f"class {name}:\n    order_id: "
        shop.release(placed + UNMARKED.replace(f"{head}str", f"{head}UUID"))
        assert f"{name}: `order_id` changed from str to UUID" in _breaking(shop.run("verify"))


def test_a_record_without_the_unmarked_events_only_asks_to_be_updated(shop) -> None:
    placed = _placed("order_id: str\n")
    shop.record(placed)
    shop.release(placed + UNMARKED, orders=CONNECT)

    result = shop.run("verify")

    assert result.exit_code == 0, result.output
    assert result.stdout.count("[WARNING] event-schema:") == 3
    assert (
        "Heard is not in the record yet. Run `modulith events --update-schemas` and commit "
        ".modulith-event-schemas.json."
    ) in " ".join(result.stdout.split())
    assert shop.run("events", "--update-schemas").exit_code == 0
    assert "event-schema" not in shop.run("verify").stdout


# ---------------------------------------------------------------------------
# Events in files that startup does not import
# ---------------------------------------------------------------------------


@pytest.fixture
def with_jobs(shop, tmp_path: Path):
    """Writes ``fakeapp/orders/jobs.py``, which only a worker's own entry point imports."""

    def write(source: str) -> None:
        (tmp_path / "fakeapp" / "orders" / "jobs.py").write_text(source, encoding="utf-8")
        shop.new_process()

    return write


def _refunded(fields: str, decorator: str = "@event\n") -> str:
    return HEAD + _dataclass("Refunded", fields, decorator)


REFUNDED = "fakeapp.orders.jobs.Refunded"


def _recorded() -> dict[str, Any]:
    events: dict[str, Any] = json.loads(RECORD.read_text(encoding="utf-8"))["events"]
    return events


def test_an_event_in_a_file_startup_does_not_import_is_recorded_and_compared(
    shop, with_jobs
) -> None:
    with_jobs(_refunded("order_id: str\namount: int\n") + "print('loading')\n")
    result = shop.run("events", "--update-schemas")
    assert result.stdout == (
        "recorded 2 event schema(s) in .modulith-event-schemas.json. Commit it.\n"
    )
    assert sorted(_recorded()) == [PLACED, REFUNDED]
    assert shop.run("verify").exit_code == 0

    with_jobs(_refunded("order_id: str\n") + "print('loading')\n")

    assert "Refunded no longer has `amount`" in _breaking(shop.run("verify"))
    assert "Refunded no longer has `amount`" in shop.run("doctor").stdout
    assert json.loads(shop.run("verify", "--json").stdout)["errors"] == 1


def test_an_event_whose_file_startup_no_longer_imports_is_not_gone(
    shop, with_jobs, tmp_path: Path
) -> None:
    with_jobs(_refunded("order_id: str\n"))
    orders = tmp_path / "fakeapp" / "orders" / "__init__.py"
    orders.write_text("from fakeapp.orders import jobs as jobs\n", encoding="utf-8")
    assert shop.run("events", "--update-schemas").exit_code == 0

    orders.write_text("", encoding="utf-8")

    result = shop.run("verify")
    assert result.exit_code == 0, result.output
    assert "event-schema" not in result.stdout


def test_a_class_that_lost_its_event_mark_is_compared_and_not_gone(shop) -> None:
    shop.record(_placed("order_id: str\n"))
    unmarked = HEAD + _dataclass("Placed", "order_id: str\n")
    shop.release(unmarked)
    assert shop.run("verify").exit_code == 0

    shop.release(unmarked.replace("order_id: str", "order_id: UUID"))

    assert "`order_id` changed from str to UUID" in _breaking(shop.run("verify"))


def test_an_event_file_that_cannot_be_imported_is_named_once_and_keeps_its_record(
    shop, with_jobs
) -> None:
    with_jobs(_refunded("order_id: str\n"))
    assert shop.run("events", "--update-schemas").exit_code == 0
    recorded = RECORD.read_text(encoding="utf-8")
    with_jobs(_refunded("order_id: str\n") + "raise SystemExit('needs JOBS_URL')\n")

    verified, checked = shop.run("verify"), shop.run("doctor")
    updated = shop.run("events", "--update-schemas")

    assert verified.exit_code == 0, verified.output
    assert " ".join(verified.stdout.split()).count(
        "[WARNING] event-schema: fakeapp/orders/jobs.py cannot be imported (SystemExit: needs "
        "JOBS_URL), so Refunded cannot be compared with .modulith-event-schemas.json. Make the "
        "file importable, or move its events to one that is. (fakeapp/orders/jobs.py:12)"
    ) == verified.stdout.count("event-schema:")
    assert checked.stdout.count("jobs.py cannot be imported") == 1
    assert "gone" not in verified.stdout + checked.stdout
    assert updated.exit_code == 0
    assert updated.stderr == (
        "warning: fakeapp/orders/jobs.py cannot be imported (SystemExit: needs JOBS_URL), so "
        "Refunded cannot be recorded. The old entry of Refunded stays.\n"
    )
    assert "recorded 2 event schema(s)" in updated.stdout
    assert RECORD.read_text(encoding="utf-8") == recorded


def test_version_2_event_still_uses_its_old_format_if_it_could_not_be_refreshed(
    shop, with_jobs
) -> None:
    source = _refunded("ids: set[int]\n")
    with_jobs(source + "raise SystemExit('needs JOBS_URL')\n")
    old = {"ids": {"type": "list"}, "ids[]": {"type": "int"}}
    RECORD.write_text(json.dumps({"version": 2, "events": {REFUNDED: old}}), encoding="utf-8")
    assert shop.run("events", "--update-schemas").exit_code == 0
    assert json.loads(RECORD.read_bytes())["version"] == 3

    with_jobs(source)
    result = shop.run("verify")
    assert result.exit_code == 0, result.output
    assert "version 2 record of Refunded" in " ".join(result.stdout.split())
    assert shop.run("events", "--update-schemas").exit_code == 0
    assert _recorded()[REFUNDED]["ids"] == {"type": "set"}


def test_an_event_file_that_cannot_be_parsed_keeps_its_record(shop, with_jobs) -> None:
    with_jobs(_refunded("order_id: str\n"))
    assert shop.run("events", "--update-schemas").exit_code == 0

    with_jobs("def broken(:\n")

    result = shop.run("verify")
    assert "parse-error" in result.stdout
    assert "event-schema" not in result.stdout


def test_the_file_of_a_program_is_not_run_to_read_its_events(shop, tmp_path: Path) -> None:
    program = tmp_path / "fakeapp" / "__main__.py"
    program.write_text(_refunded("id: str\n") + "raise SystemExit('ran')\n", encoding="utf-8")

    result = shop.run("events", "--update-schemas")

    assert result.output == (
        "recorded 1 event schema(s) in .modulith-event-schemas.json. Commit it.\n"
    )


def test_reading_an_event_does_not_make_its_files_listeners_run(shop, with_jobs) -> None:
    listener = (
        "from modulith import listener\n\n\n@listener\nasync def refund(event: Refunded) -> None:\n"
        "    pass\n"
    )
    with_jobs(_refunded("order_id: str\n") + listener)
    assert shop.run("events", "--update-schemas").exit_code == 0

    checked = shop.run("doctor").stdout

    assert "✓ schema drift — 2 event schema(s) as recorded" in checked
    assert "nothing imports fakeapp/orders/jobs.py, so its listener never runs" in checked


def test_an_unmarked_event_in_a_file_startup_does_not_import_is_recorded(shop, with_jobs) -> None:
    listener = (
        "from modulith import listener\n\n\n@listener\nasync def refund(event: Refunded) -> None:\n"
        "    pass\n"
    )
    with_jobs(_refunded("order_id: str\n", decorator="") + listener)

    assert shop.run("events", "--update-schemas").exit_code == 0

    assert sorted(_recorded()) == [PLACED, REFUNDED]


def test_a_starting_application_imports_no_file_to_read_its_events(shop, with_jobs, caplog) -> None:
    with_jobs(_refunded("order_id: str\n"))
    assert shop.run("events", "--update-schemas").exit_code == 0
    with_jobs(_refunded("order_id: UUID\n"))

    _runtime.configure(package="fakeapp", strict_boundaries=True)
    _runtime.ensure_bootstrapped()

    assert "fakeapp.orders.jobs" not in sys.modules
    assert "Refunded" not in caplog.text


def test_disabling_the_rule_imports_no_file(shop, with_jobs, tmp_path: Path) -> None:
    with_jobs(_refunded("order_id: str\n"))
    assert shop.run("events", "--update-schemas").exit_code == 0
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith.verify]\ndisabled_rules = ["event-schema"]\n', encoding="utf-8"
    )

    assert shop.run("verify").exit_code == 0
    assert "fakeapp.orders.jobs" not in sys.modules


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
    assert (
        "Run `modulith events --update-schemas` and commit .modulith-event-schemas.json." in output
    )


def test_only_a_new_top_level_field_is_harmless_to_older_processes(shop) -> None:
    shop.record(_placed("order_id: str\n"))
    shop.release(_placed("order_id: str\ngift: bool = False\n"))

    assert "still running" not in shop.run("verify").stdout


def test_what_a_new_top_level_field_holds_is_harmless_to_older_processes_too(shop) -> None:
    shop.record(_placed("order_id: str\n"))
    fields = "status: Status = Status.NEW\ntags: list[str] = ()\nline: Line | None = None\n"
    shop.release(_placed("order_id: str\n" + fields, STATUS + "\n\n" + _line("sku: str\n")))

    output = shop.run("verify").stdout

    assert "Placed changed in a way stored events survive (`line`, `status`, `tags`), and" in output
    assert "still running" not in output


@pytest.mark.parametrize(
    ("before", "after", "message"),
    [
        pytest.param(
            "order_id: int = Field(alias='orderId')",
            "order_id: UUID = Field(alias='orderId')",
            "`order_id` changed from int to UUID",
            id="changed type",
        ),
        pytest.param(
            "order_id: int = Field(alias='orderId')",
            "number: int = Field(alias='orderId')",
            "Placed has `number` instead of `order_id`",
            id="renamed behind its alias",
        ),
        pytest.param(
            "order_id: int", "order_id: int = Field(alias='orderId')", None, id="new alias"
        ),
        pytest.param(
            "order_id: int", "order_id: int = Field(default=1)", "(`order_id`)", id="new default"
        ),
    ],
)
def test_a_pydantic_event_is_recorded_as_it_is_read(
    shop, before: str, after: str, message: str | None
) -> None:
    model = (
        "from uuid import UUID\n\nfrom pydantic import BaseModel, ConfigDict, Field\n\n"
        "from modulith import event\n\n\n@event\nclass Placed(BaseModel):\n"
        "    model_config = ConfigDict(populate_by_name=True)\n    "
    )
    shop.record(f"{model}{before}\n")
    row = _stored("order_id=5")
    assert _reads(row)

    shop.release(f"{model}{after}\n")

    result = shop.run("verify")
    output = " ".join(result.stdout.split())
    assert _reads(row) is (result.exit_code == 0)
    assert message in output if message else "event-schema:" not in output


def test_a_pydantic_event_read_by_alias_only_is_recorded_under_the_alias(shop) -> None:
    model = (
        "from pydantic import BaseModel, Field\n\nfrom modulith import event\n\n\n"
        "@event\nclass Placed(BaseModel):\n    order_id: int"
    )
    shop.record(f"{model}\n")
    row = _stored("order_id=5")

    shop.release(f"{model} = Field(alias='orderId')\n")

    assert not _reads(row)
    assert "Placed has `orderId` instead of `order_id`" in _breaking(shop.run("verify"))


def test_a_new_member_is_named_when_the_union_itself_changes_too(shop) -> None:
    shop.record(_placed("paid: Card | Cash\n", CARD_OR_CASH + _line("sku: str\n")))
    shop.release(_placed("paid: Card | Cash | Line | None\n", CARD_OR_CASH + _line("sku: str\n")))

    result = shop.run("verify")

    assert result.exit_code == 0
    assert "(`paid`, `paid<fakeapp.contracts.Line>`)" in result.stdout
    assert OLD_PROCESSES + "`paid<fakeapp.contracts.Line>`" in result.stdout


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
# What a message says is what the serializer does
# ---------------------------------------------------------------------------

EXTRA_HEAD = """\
from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from enum import Enum
from typing import Literal, NamedTuple, NotRequired, TypedDict
from uuid import UUID

from modulith import event


class Size(Enum):
    S = "s"
    M = "m"


class Point(NamedTuple):
    x: int


class Extra(TypedDict):
    a: int


@dataclass
class Address:
    city: str


"""

# A field of every common shape with a default, and a value that is not the default.
DEFAULTED = {
    "gift: bool = False": "True",
    "weight: float = 0.0": "1.5",
    "note: str | None = None": "'n'",
    "tags: list[str] = field(default_factory=list)": "['t']",
    "marks: set[str] = field(default_factory=set)": "{'t'}",
    "prices: dict[str, int] = field(default_factory=dict)": "{'t': 1}",
    "anything: dict = field(default_factory=dict)": "{'t': [1]}",
    "pair: tuple[int, str] = (0, '')": "(1, 'x')",
    "address: Address | None = None": "Address('Rome')",
    "main: Address = field(default_factory=lambda: Address(''))": "Address('Rome')",
    "others: list[Address] = field(default_factory=list)": "[Address('Rome')]",
    "size: Size = Size.S": "Size.M",
    "colour: Literal['red', 'blue'] = 'red'": "'blue'",
    "total: int | str = 0": "'x'",
    "point: Point = Point(0)": "Point(1)",
    "extra: Extra | None = None": "{'a': 1}",
    "user: UUID | None = None": "UUID(int=1)",
    "price: Decimal = Decimal(0)": "Decimal('1.5')",
    "at: datetime = datetime(2026, 1, 1)": "datetime(2026, 1, 2)",
}


class Change(NamedTuple):
    """An event class of an old and a new release, and an event that each publishes."""

    before: str
    after: str
    old: str
    new: str


def _event(fields: str, above: str = "") -> str:
    return _dataclass("Item", "sku: str\n") + dedent(above) + "\n" + _placed(fields)[len(HEAD) :]


def _holds(items: str, *classes: tuple[str, str]) -> str:
    """An event with ``item: <items>`` below the dataclasses of ``classes``."""
    above = "".join(
        f"@dataclass\nclass {name}:\n{indent(body, '    ')}\n\n" for name, body in classes
    )
    return above + _dataclass("Placed", f"item: {items}\n", "@event\n")


BOOK, PRINTED = ("Book(Item)", "pages: int\n"), ("PrintedBook(Item)", "pages: int\n")
ITEM, CARD, CASH = ("Item", "sku: str\n"), ("Card", "no: str\n"), ("Cash", "amount: int\n")

CHANGES = {
    **{
        f"new field, {declared.partition(' =')[0]}": Change(
            _event("id: str\n"), _event(f"id: str\n{declared}\n"), "'o'", f"'o', {value}"
        )
        for declared, value in DEFAULTED.items()
    },
    **{
        f"new field of an item, {declared.partition(' =')[0]}": Change(
            _holds("list[Line]", ("Line", "sku: str\n")),
            _holds("list[Line]", ("Line", f"sku: str\n{declared}\n")),
            "[Line('s')]",
            f"[Line('s', {value})]",
        )
        for declared, value in DEFAULTED.items()
    },
    "new required field": Change(
        _event("id: str\n"), _event("id: str\ncurrency: str\n"), "'o'", "'o', 'EUR'"
    ),
    "new required field of an item": Change(
        _holds("list[Line]", ("Line", "sku: str\n")),
        _holds("list[Line]", ("Line", "sku: str\nqty: int\n")),
        "[Line('s')]",
        "[Line('s', 1)]",
    ),
    "removed field": Change(_event("id: str\ntotal: int\n"), _event("id: str\n"), "'o', 5", "'o'"),
    "removed field with a default": Change(
        _event("id: str\ntotal: int = 0\n"), _event("id: str\n"), "'o', 5", "'o'"
    ),
    "removed field of an item": Change(
        _holds("list[Line]", ("Line", "sku: str\nqty: int\n")),
        _holds("list[Line]", ("Line", "sku: str\n")),
        "[Line('s', 1)]",
        "[Line('s')]",
    ),
    "removed field of an item with a default": Change(
        _holds("list[Line]", ("Line", "sku: str\nqty: int = 1\n")),
        _holds("list[Line]", ("Line", "sku: str\n")),
        "[Line('s', 1)]",
        "[Line('s')]",
    ),
    "renamed field": Change(
        _event("id: str\ntotal: int\n"), _event("id: str\namount: int\n"), "'o', 5", "'o', 5"
    ),
    "renamed field of an item": Change(
        _holds("list[Line]", ("Line", "sku: str\n")),
        _holds("list[Line]", ("Line", "code: str\n")),
        "[Line('s')]",
        "[Line('s')]",
    ),
    "lost default": Change(
        _event("id: str\ntotal: int = 0\n"), _event("id: str\ntotal: int\n"), "'o', 5", "'o', 5"
    ),
    "str to UUID": Change(_event("id: str\n"), _event("id: UUID\n"), "'o'", "UUID(int=1)"),
    "int to str": Change(_event("id: int\n"), _event("id: str\n"), "1", "'o'"),
    "int to float": Change(_event("id: int\n"), _event("id: float\n"), "1", "1.5"),
    "None newly accepted": Change(_event("id: int\n"), _event("id: int | None\n"), "1", "None"),
    "list to tuple": Change(
        _event("ids: list[int]\n"), _event("ids: tuple[int, ...]\n"), "[1]", "(1,)"
    ),
    "new enum member": Change(
        _event("size: Size\n"),
        _event("size: Size\n", "class Size(Enum):\n    S = 's'\n    M = 'm'\n    L = 'l'\n"),
        "Size.S",
        "Size.L",
    ),
    "new literal": Change(
        _event("size: Literal['s']\n"), _event("size: Literal['s', 'm']\n"), "'s'", "'m'"
    ),
    "new member of a union": Change(
        _holds("Card | Cash", CARD, CASH),
        _holds("Card | Cash | Item", CARD, CASH, ITEM),
        "Card('1')",
        "Item('s')",
    ),
    "removed member of a union": Change(
        _holds("Card | Cash | Item", CARD, CASH, ITEM),
        _holds("Card | Cash", CARD, CASH),
        "Item('s')",
        "Card('1')",
    ),
    "renamed member of a union": Change(
        _holds("Card | Cash", CARD, CASH),
        _holds("CreditCard | Cash", ("CreditCard", "no: str\n"), CASH),
        "Card('1')",
        "CreditCard('1')",
    ),
    "renamed member, the only class of its union": Change(
        _holds("Card | int", CARD),
        _holds("CreditCard | int", ("CreditCard", "no: str\n")),
        "Card('1')",
        "CreditCard('1')",
    ),
    "renamed member with a new field, the only class of its union": Change(
        _holds("Card | int", CARD),
        _holds("CreditCard | int", ("CreditCard", "no: str\nmonth: int = 1\n")),
        "Card('1')",
        "CreditCard('1', 2)",
    ),
    "renamed class of an item": Change(
        _holds("list[Card]", CARD),
        _holds("list[CreditCard]", ("CreditCard", "no: str\n")),
        "[Card('1')]",
        "[CreditCard('1')]",
    ),
    "renamed subclass of an item": Change(
        _holds("Item", ITEM, BOOK), _holds("Item", ITEM, PRINTED), "Book('s', 3)", "Item('s')"
    ),
    "new subclass of an item": Change(
        _holds("Item", ITEM), _holds("Item", ITEM, BOOK), "Item('s')", "Book('s', 3)"
    ),
    "new field of a subclass": Change(
        _holds("Item", ITEM, BOOK),
        _holds("Item", ITEM, ("Book(Item)", "pages: int\nisbn: str = ''\n")),
        "Book('s', 3)",
        "Book('s', 3, 'i')",
    ),
    "removed field of a subclass": Change(
        _holds("Item", ITEM, BOOK),
        _holds("Item", ITEM, ("Book(Item)", "pass\n")),
        "Book('s', 3)",
        "Book('s')",
    ),
    "new key of a typed dict": Change(
        _event("e: More\n", "class More(TypedDict):\n    a: int\n"),
        _event("e: More\n", "class More(TypedDict):\n    a: int\n    b: int\n"),
        "{'a': 1}",
        "{'a': 1, 'b': 2}",
    ),
    "removed key of a typed dict": Change(
        _event("e: More\n", "class More(TypedDict):\n    a: int\n    b: int\n"),
        _event("e: More\n", "class More(TypedDict):\n    a: int\n"),
        "{'a': 1, 'b': 2}",
        "{'a': 1}",
    ),
    "removed optional key of a typed dict": Change(
        _event("e: More\n", "class More(TypedDict):\n    a: int\n    b: NotRequired[int]\n"),
        _event("e: More\n", "class More(TypedDict):\n    a: int\n"),
        "{'a': 1, 'b': 2}",
        "{'a': 1}",
    ),
    "key of a typed dict no longer optional": Change(
        _event("e: More\n", "class More(TypedDict):\n    a: int\n    b: NotRequired[int]\n"),
        _event("e: More\n", "class More(TypedDict):\n    a: int\n    b: int\n"),
        "{'a': 1}",
        "{'a': 1, 'b': 2}",
    ),
}


def _plain(value: Any) -> Any:
    """*value* without its classes, which are never those of another release."""
    if is_dataclass(value):
        return {field.name: _plain(getattr(value, field.name)) for field in fields(value)}
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, list | tuple):
        return [_plain(item) for item in value]
    return {key: _plain(item) for key, item in value.items()} if isinstance(value, dict) else value


def _keeps(published: Any, read: Any) -> bool:
    """Whether everything that both releases know arrives as it was published."""
    if isinstance(published, dict) and isinstance(read, dict):
        return all(_keeps(published[key], read[key]) for key in published.keys() & read.keys())
    if isinstance(published, list) and isinstance(read, list):
        return len(published) == len(read) and all(map(_keeps, published, read))
    return bool(published == read)


def _keys(value: Any) -> Any:
    """The fields of *value* at every depth."""
    if isinstance(value, dict):
        return {key: _keys(item) for key, item in value.items()}
    return [_keys(item) for item in value] if isinstance(value, list) else None


def _types(value: Any) -> Any:
    """The type of each field of *value*: ``1.5`` arrives as it is in an ``int`` field."""
    if isinstance(value, dict):
        return {key: _types(item) for key, item in value.items()}
    return [_types(item) for item in value] if isinstance(value, list) else type(value)


class _Release:
    """One version of the event class, and a process running it."""

    def __init__(self, monkeypatch, source: str) -> None:
        module = ModuleType("release")
        self.use = lambda: monkeypatch.setitem(sys.modules, "release", module)
        self.use()
        exec(EXTRA_HEAD + source, vars(module))
        self.names = vars(module)

    def publish(self, value: str) -> tuple[Any, bytes]:
        self.use()
        event = eval(f"Placed({value})", self.names)
        return _plain(event), JsonEventSerializer().serialize(event)

    def read(self, row: bytes) -> Any:
        """The event in *row*, or None when it cannot be read."""
        self.use()
        try:
            name = "release.Placed"
            return _plain(JsonEventSerializer(allowed_event_types=[name]).deserialize(row, name))
        except (TypeError, ValueError):
            return None

    def fields(self) -> Any:
        self.use()
        return json.loads(json.dumps(event_fields(self.names["Placed"])))


@pytest.mark.parametrize("name", CHANGES)
def test_every_message_is_true_of_the_serializer(monkeypatch, name: str) -> None:
    change = CHANGES[name]
    old, new = _Release(monkeypatch, change.before), _Release(monkeypatch, change.after)
    recorded = old.fields()
    stored, row = old.publish(change.old)
    published, sent = new.publish(change.new)
    read, received = new.read(row), old.read(sent)
    row_survives = read is not None and _keeps(stored, read)
    old_process_reads = received is not None and _keeps(published, received)

    new.use()
    classes = {"release.Placed": EventClass(new.names["Placed"], "release.py:1")}
    changes = compare({"release.Placed": recorded}, EventClasses(classes))

    said = " ".join(change.message for change in changes)
    if any(change.breaking for change in changes):
        claims = {
            "it cannot be read": not row_survives,
            "existed cannot be read": new.read(b'{"id": "o"}') is None,
            "lost or cannot be read": _keys(read) != _keys(stored),
            "which stored events can hold": not row_survives,
            "events stored before know only": not row_survives,
            "stored events do not have": _keys(read) != _keys(published),
            "stored events can lack it": _keys(read) != _keys(published),
            "hold the old type": not (row_survives and old_process_reads)
            or _types(received) != _types(stored),
            "still running the old version needs": _keys(received) != _keys(stored),
        }
        true = [holds for claim, holds in claims.items() if claim in said]
        assert true, said
        assert all(true), said
    else:
        assert row_survives, said
        assert ("cannot read the new form" in said) is not old_process_reads, said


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
          "version": 3,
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
    assert recorded == "recorded 1 event schema(s) in .modulith-event-schemas.json. Commit it."
    assert shop.run("verify").exit_code == 0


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
        ("{}", "not in a format this version of modupy reads"),
        ("[1, 2]", "is no record of event schemas"),
        ('{"version": 4, "events": {}}', "not in a format this version of modupy reads"),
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

# What ``modulith doctor`` up to 0.13.2 writes on every run, and what it holds.
OLD_CACHE = Path(".modulith-schemas.json")
HASHES = '{\n  "contracts.Placed": "0123456789ab"\n}'


@pytest.mark.parametrize("cached", [False, True], ids=["no file", "cache of 0.13"])
def test_without_a_record_nothing_is_compared_or_written(shop, cached: bool) -> None:
    if cached:
        OLD_CACHE.write_text(HASHES, encoding="utf-8")
    shop.release(_placed("order_id: str\ncurrency: str\n"))

    verified, checked = shop.run("verify"), shop.run("doctor")

    assert verified.exit_code == checked.exit_code == 0
    assert "schema" not in verified.output
    assert (
        "✓ schema drift — not tracked; `modulith events --update-schemas` starts a record of the "
        "event schemas"
    ) in checked.stdout
    assert OLD_CACHE.name not in checked.output
    assert not RECORD.exists()


def test_a_doctor_of_an_earlier_version_cannot_switch_the_check_off(shop, tmp_path: Path) -> None:
    (tmp_path / ".gitignore").write_bytes(b"# caf\xe9\n.modulith-schemas.json\n")
    result = shop.run("events", "--update-schemas")
    assert result.output == (
        "recorded 1 event schema(s) in .modulith-event-schemas.json. Commit it.\n"
    )

    OLD_CACHE.write_text(HASHES, encoding="utf-8")
    shop.release(_placed("order_id: UUID\n"))

    result = shop.run("verify")
    assert "`order_id` changed from str to UUID" in _breaking(result)
    assert OLD_CACHE.name not in result.output
    assert OLD_CACHE.read_text(encoding="utf-8") == HASHES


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
    assert (
        "✗ schema drift — 1 change(s) since .modulith-event-schemas.json was recorded"
        in first.stdout
    )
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


@pytest.mark.parametrize("suppress", ["none", "ignore", "baseline"])
def test_schema_advice_accounts_for_breaks_in_other_events(shop, suppress) -> None:
    shop.record(_placed("order_id: str\n"))
    original = RECORD.read_bytes()
    changed = _placed("order_id: int\n")
    if suppress == "ignore":
        changed = changed.replace(
            "class Placed:", "class Placed:  # modulith: ignore[event-schema]"
        )
    if suppress == "baseline":
        shop.release(changed)
        assert shop.run("verify", "--update-baseline").exit_code == 0
    shop.release(changed + _dataclass("Shipped", "order_id: int\n", "@event\n"))

    options = ["--mode=ratchet"] if suppress == "baseline" else []
    result = shop.run("verify", *options)
    assert result.exit_code == (1 if suppress == "none" else 0), result.output
    output = " ".join(result.stdout.split())
    assert "Shipped is not in the record yet" in output
    assert "record includes breaking changes" in output
    assert "--update-schemas" not in output
    assert shop.run("events", "--migrate-schemas").exit_code == 1
    assert RECORD.read_bytes() == original


def test_schema_advice_checks_uncertain_history_before_recording_a_new_event(shop) -> None:
    shop.release(_placed("order_id: str\n") + _dataclass("Shipped", "id: int\n", "@event\n"))
    old = {"version": 2, "events": {PLACED: {"order_id": {"type": "str"}}}}
    RECORD.write_text(json.dumps(old), encoding="utf-8")

    result = shop.run("verify")
    assert result.exit_code == 0, result.output
    assert "Shipped is not in the record yet" in " ".join(result.stdout.split())
    assert "--migrate-schemas" in result.stdout
    assert "--update-schemas" not in result.stdout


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


def test_a_baseline_older_than_the_record_accepts_no_change(shop, tmp_path: Path) -> None:
    """0.13.2 had no such rule, but the record it breaks was committed since."""
    (tmp_path / ".modulith-baseline.json").write_text("[]\n")
    shop.record(_placed("order_id: str\n"))
    shop.release(_placed("order_id: str\ncurrency: str\n"))

    assert "gained `currency`" in _breaking(shop.run("verify", "--mode=ratchet"))
    assert shop.run("doctor").exit_code == 1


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
