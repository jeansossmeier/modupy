"""Upgrade real version 2 records without discarding evidence about stored events."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from textwrap import dedent

import pytest
from typer.testing import CliRunner

from modulith._schemas import SCHEMAS_FILE
from modulith.cli import app
from modulith.runtime import _runtime
from modulith.serializers import JsonEventSerializer

RECORD = Path(SCHEMAS_FILE)
PLACED = "fakeapp.contracts.Placed"
HEAD = """\
from __future__ import annotations
from dataclasses import dataclass
from enum import Enum
from modulith import event

"""
EVENT = "@event\n@dataclass(frozen=True)\nclass Placed:\n"


@pytest.fixture
def release(make_fake_app, monkeypatch):
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setattr(sys, "dont_write_bytecode", True)

    def install(source, orders="", **files):
        make_fake_app({"contracts": HEAD + source, "orders": orders}, extra_files=files)

    return install


def _run(*args: str):
    _runtime._reset_for_testing()
    for name in list(sys.modules):
        if name == "fakeapp" or name.startswith("fakeapp."):
            del sys.modules[name]
    return CliRunner().invoke(app, list(args))


def _v2(fields):
    RECORD.write_text(json.dumps({"version": 2, "events": {PLACED: fields}}), encoding="utf-8")
    return RECORD.read_bytes()


# Fields and JSON payloads produced by the schema writer and serializer at 9c43d9e.
TREE = (
    "type Children = list[Node]\n"
    "@dataclass(frozen=True)\nclass Node:\n    children: Children\n"
    + EVENT
    + "    roots: Children\n    state: str\n"
)
TREE_FIELDS = {
    "roots": {"type": "list"},
    "roots[]": {"type": "object"},
    "roots[].children": {"type": "list"},
    "roots[].children[]": {"type": "object"},
    "state": {"type": "str"},
}
PEP_695 = pytest.mark.skipif(sys.version_info < (3, 12), reason="PEP 695")


@pytest.mark.parametrize(
    ("source", "fields", "row"),
    [
        pytest.param(
            TREE, TREE_FIELDS, b'{"roots":[{"children":[]}],"state":"ready"}', marks=PEP_695
        ),
        (
            "class Inner(Enum):\n    OPEN = 'open'\nclass Status(Enum):\n    OPEN = Inner.OPEN\n"
            + EVENT
            + "    status: Status\n",
            {"status": {"type": "enum", "values": ["open"]}},
            b'{"status":"open"}',
        ),
        (
            EVENT + "    x: str = 'x'\n    def __init__(self, x):\n"
            "        object.__setattr__(self, 'x', x)\n",
            {"x": {"type": "str", "optional": True}},
            b'{"x":"old"}',
        ),
    ],
)
def test_v2_projection_matches_the_original_writer(release, source, fields, row) -> None:
    release(source)
    original = _v2(fields)
    checked = _run("verify")
    assert checked.exit_code == 0, checked.output
    assert "--migrate-schemas" in checked.stdout
    assert "--update-schemas" not in checked.stdout
    assert RECORD.read_bytes() == original
    serializer = JsonEventSerializer(allowed_event_types=[PLACED])
    assert serializer.serialize(serializer.deserialize(row, PLACED)) == row

    migrated = _run("events", "--migrate-schemas")
    assert migrated.exit_code == 0, migrated.output
    assert "accepted:" not in migrated.output
    document = json.loads(RECORD.read_bytes())
    assert document["version"] == 3
    assert all("version" not in spec for spec in document["events"][PLACED].values())
    checked = _run("verify")
    assert checked.exit_code == 0, checked.output
    assert "event-schema" not in checked.stdout


@PEP_695
def test_migration_refuses_a_real_break_beside_a_recursive_alias(release) -> None:
    release(TREE.replace("state: str", "state: int"))
    original = _v2(TREE_FIELDS)
    refused = _run("events", "--migrate-schemas")
    assert refused.exit_code == 1, refused.output
    assert "`state` changed from str to int" in refused.stderr
    assert "roots" not in refused.stderr
    assert "accepted:" not in refused.output
    assert RECORD.read_bytes() == original

    accepted = _run("events", "--update-schemas")
    assert accepted.exit_code == 0, accepted.output
    assert accepted.stdout.count("accepted:") == 1
    assert "`state` changed from str to int" in accepted.stdout
    assert _run("verify").exit_code == 0


def test_missing_v2_key_precedence_is_unknown_even_if_the_types_match(release) -> None:
    source = EVENT + "    prices: dict[int | str, int]\n"
    release(source)
    original = _v2(
        {
            "prices": {"type": "dict"},
            "prices{key}": {"type": "union"},
            "prices{key}<int>": {"type": "int"},
            "prices{key}<str>": {"type": "str"},
            "prices{}": {"type": "int"},
        }
    )
    checked = _run("verify")
    assert checked.exit_code == 0, checked.output
    assert "compatibility is unknown" in " ".join(checked.stdout.split())
    assert "--migrate-schemas" in checked.stdout
    assert "--update-schemas" not in checked.stdout
    assert "stored events survive" not in checked.stdout
    assert RECORD.read_bytes() == original
    serializer = JsonEventSerializer(allowed_event_types=[PLACED])
    with pytest.raises((TypeError, ValueError)):
        serializer.deserialize(b'{"prices":{"001":3,"1":4}}', PLACED)

    release(source.replace(", int]", ", str]"))
    refused = _run("events", "--migrate-schemas")
    assert refused.exit_code == 1, refused.output
    assert "`prices{}` changed from int to str" in refused.stderr
    assert "compatibility is unknown for prices{key}" in refused.stderr
    assert RECORD.read_bytes() == original

    release(source)
    migrated = _run("events", "--migrate-schemas")
    assert migrated.exit_code == 0, migrated.output
    assert "precedence" in migrated.stderr and "prices{key}" in migrated.stderr
    assert json.loads(RECORD.read_bytes())["events"][PLACED]["prices{key}"]["precedence"] == [
        "int",
        "str",
    ]
    upgraded = RECORD.read_bytes()
    release(source.replace("int | str", "str | int"))
    refused = _run("events", "--migrate-schemas")
    assert refused.exit_code == 1, refused.output
    assert "changed the order" in refused.stderr
    assert RECORD.read_bytes() == upgraded


@pytest.mark.parametrize("version", [2, 3])
@pytest.mark.parametrize("command", ["--update-schemas", "--migrate-schemas"])
def test_a_refresh_preserves_unloaded_subclasses(release, monkeypatch, version, command) -> None:
    source = "@dataclass(frozen=True)\nclass Item:\n    cost: int\n" + EVENT + "    x: Item\n"
    orders = "import os\nif os.getenv('LOAD_BOOK'):\n    from .books import Book\n"
    book = dedent("""\
        from dataclasses import dataclass
        from fakeapp.contracts import Item

        @dataclass(frozen=True)
        class Book(Item):
            pages: int
    """)
    release(source, orders, **{"orders/books.py": book})
    monkeypatch.setenv("LOAD_BOOK", "1")
    recorded = _run("events", "--update-schemas")
    assert recorded.exit_code == 0, recorded.output
    fields = json.loads(RECORD.read_bytes())["events"][PLACED]
    pages = "x<fakeapp.orders.books.Book>.pages"
    assert fields[pages] == {"type": "int"}
    if version == 2:
        _v2(fields)
    from fakeapp.contracts import Placed
    from fakeapp.orders.books import Book

    serializer = JsonEventSerializer(allowed_event_types=[PLACED])
    row = serializer.serialize(Placed(Book(5, 99)))

    monkeypatch.delenv("LOAD_BOOK")
    checked = _run("verify")
    assert checked.exit_code == 0, checked.output
    assert "fakeapp.orders.books.Book" in checked.stdout
    updated = _run("events", command)
    assert updated.exit_code == 0, updated.output
    assert "fakeapp.orders.books.Book" in updated.stderr
    assert "retained" in updated.stderr
    assert json.loads(RECORD.read_bytes())["events"][PLACED][pages]["type"] == "int"

    monkeypatch.setenv("LOAD_BOOK", "1")
    release(source, orders, **{"orders/books.py": book.replace("pages: int", "language: str")})
    checked = _run("verify")
    assert checked.exit_code == 1, checked.output
    assert pages in checked.stdout and "language" in checked.stdout
    with pytest.raises((TypeError, ValueError)):
        JsonEventSerializer(allowed_event_types=[PLACED]).deserialize(row, PLACED)


@pytest.mark.parametrize("extra", [[], ["--update-schemas"], ["--json"], ["orders"]])
def test_migration_requires_an_existing_record_and_no_other_action(release, extra) -> None:
    release(EVENT + "    x: int\n")
    result = _run("events", "--migrate-schemas", *extra)
    assert result.exit_code == 1, result.output
    assert not RECORD.exists()
