"""Replay schemas and rows written at 9c43d9e (v2) and 93b5e1b (early v3)."""

from __future__ import annotations

import json
import sys
from textwrap import dedent
from types import ModuleType

import pytest

from modulith._schemas import (
    SCHEMAS_FILE,
    EventClass,
    EventClasses,
    compare,
    load_record,
    write_record,
)
from modulith.serializers import JsonEventSerializer

NAME = "shop.contracts.Event"
BOOK = "shop.orders.books.Book"


@pytest.fixture
def history(tmp_path):
    path = tmp_path / SCHEMAS_FILE

    def record(version, fields):
        path.write_text(json.dumps({"version": version, "events": {NAME: fields}}))
        before = load_record(path)
        assert before is not None
        return before

    return record


@pytest.fixture
def release(monkeypatch):
    def load(name, source):
        module = ModuleType(name)
        monkeypatch.setitem(sys.modules, name, module)
        exec(
            "from __future__ import annotations\n"
            "from dataclasses import dataclass, InitVar\n"
            "from typing import Any\n"
            "from collections.abc import Mapping, Sequence\n" + dedent(source),
            vars(module),
        )
        return module

    def install(hint, definitions="", extra="", book=None, unloaded=()):
        module = load(
            "shop.contracts",
            dedent(definitions) + f"\n@dataclass\nclass Event:\n    x: {hint}\n" + extra,
        )
        if book is not None:
            load("shop.orders.books", "from shop.contracts import *\n" + book)
        return EventClasses({NAME: EventClass(module.Event, "contracts")}, unloaded)

    return install


def _read(row):
    return JsonEventSerializer(allowed_event_types=[NAME]).deserialize(row, NAME).x


@pytest.mark.parametrize(
    ("extra", "field"),
    [
        ("    y: str = 'default'\n    def __init__(self, x, y): pass\n", "y"),
        ("    audit: InitVar[str]\n", "__init__(audit)"),
        ("    def __init__(self, x, /): pass\n", "x"),
    ],
)
def test_v2_checks_the_current_constructor(history, release, extra, field):
    before = history(2, {"x": {"type": "str"}})
    events = release("str", extra=extra)
    with pytest.raises(TypeError):
        _read(b'{"x":"old"}')
    assert any(c.breaking and f"`{field}`" in c.message for c in compare(before, events))


def test_v2_new_argument_with_an_actual_default_can_be_omitted(history, release):
    before = history(2, {"x": {"type": "str"}})
    events = release(
        "str", extra="    y: str\n    def __init__(self, x, y='default'): self.x, self.y = x, y\n"
    )
    assert _read(b'{"x":"old"}') == "old"
    assert not any(c.breaking for c in compare(before, events))


ITEM = "@dataclass\nclass Item:\n    cost: int\n"
BOX = ITEM + "@dataclass\nclass Box:\n    item: Item\n"
BOOK_CLASS = "@dataclass\nclass Book(Item):\n    pages: int\n"


@pytest.mark.parametrize("version", [2, 3])
def test_partial_refresh_never_orphans_a_subclass_under_a_renamed_arm(
    tmp_path, history, release, version
):
    before = history(
        version,
        {
            "x": {"type": "union"} if version == 2 else {"type": "union", "tagged": True},
            "x<int>": {"type": "int"},
            "x<shop.contracts.Container>": {"type": "object"},
            "x<shop.contracts.Container>.item": {"type": "object"},
            "x<shop.contracts.Container>.item.cost": {"type": "int"},
            "x<shop.contracts.Container>.item<shop.orders.books.Book>": {"type": "object"},
            "x<shop.contracts.Container>.item<shop.orders.books.Book>.cost": {"type": "int"},
            "x<shop.contracts.Container>.item<shop.orders.books.Book>.pages": {"type": "int"},
        },
    )
    partial = release("Box | int", BOX, unloaded={BOOK})
    changes = compare(before, partial)
    assert any(c.uncertain and BOOK in c.message for c in changes)
    assert not any(c.breaking for c in changes)
    path = tmp_path / SCHEMAS_FILE
    write_record(path, partial, before)
    retained = load_record(path)
    assert retained is not None
    complete = release("Box | int", BOX, book=BOOK_CLASS.replace("pages: int", "language: str"))
    broken = [c.subject for c in compare(retained, complete) if c.breaking]
    assert any(path.endswith(".pages") for path in broken)
    assert any(path.endswith(".language") for path in broken)
    with pytest.raises(TypeError):
        _read(
            b'{"x":{"__modulith_union_type__":"shop.contracts.Container","value":{"item":'
            b'{"__modulith_union_type__":"shop.orders.books.Book","value":{"cost":7,"pages":3}}}}}'
        )


def test_partial_refresh_keeps_recursive_targets_in_the_same_hierarchy(tmp_path, release):
    path = tmp_path / SCHEMAS_FILE
    book = BOOK_CLASS + "    owner: Box | None\n"
    old = release(
        "Container | int",
        BOX.replace("Box", "Container"),
        book=book.replace("Box", "Container"),
    )
    write_record(path, old, {})
    before = load_record(path)
    assert before is not None
    arm = "x<shop.contracts.Container>"
    assert before[NAME][f"{arm}.item<{BOOK}>.owner"]["target"] == arm
    write_record(path, release("Box | int", BOX, unloaded={BOOK}), before)
    retained = load_record(path)
    assert retained is not None
    complete = release("Box | int", BOX, book=book)
    assert not any(c.breaking for c in compare(retained, complete))
    changed = release("Box | int", BOX, book=book.replace("Box", "Event"))
    assert any(c.breaking and ".owner" in c.subject for c in compare(retained, changed))


@pytest.mark.parametrize("loaded", [False, True])
def test_declared_alternative_cannot_be_removed_even_if_unloaded(
    history, release, monkeypatch, loaded
):
    before = history(
        3,
        {
            "x": {"type": "union", "tagged": True},
            "x<shop.contracts.A>": {"type": "object"},
            "x<shop.contracts.A>.x": {"type": "int"},
            "x<shop.contracts.B>": {"type": "object"},
            "x<shop.contracts.B>.x": {"type": "int"},
            "x<shop.contracts.book.Book>": {"type": "object"},
            "x<shop.contracts.book.Book>.pages": {"type": "int"},
        },
    )
    if loaded:
        book_module = ModuleType("shop.contracts.book")
        monkeypatch.setitem(sys.modules, book_module.__name__, book_module)
        exec(
            "from dataclasses import dataclass\n@dataclass\nclass Book: pages: int",
            vars(book_module),
        )
    events = release(
        "A | B",
        "@dataclass\nclass A: x: int\n@dataclass\nclass B: x: int\n",
        unloaded=() if loaded else {"shop.contracts.book.Book"},
    )
    with pytest.raises(ValueError, match="names no member"):
        _read(b'{"x":{"__modulith_union_type__":"shop.contracts.book.Book","value":{"pages":3}}}')
    assert any(c.breaking and "book.Book" in c.message for c in compare(before, events))


@pytest.mark.parametrize("loaded", [False, True])
def test_nested_subclass_envelope_prevents_a_sole_arm_rename(history, release, loaded):
    before = history(
        3,
        {
            "x": {"type": "union", "tagged": True},
            "x<int>": {"type": "int"},
            "x<shop.contracts.Item>": {"type": "object"},
            "x<shop.contracts.Item>.cost": {"type": "int"},
            "x<shop.contracts.Item><shop.contracts.Book>": {"type": "object"},
            "x<shop.contracts.Item><shop.contracts.Book>.cost": {"type": "int"},
            "x<shop.contracts.Item><shop.contracts.Book>.pages": {"type": "int"},
        },
    )
    events = release(
        "Product | int",
        (ITEM + (BOOK_CLASS if loaded else "")).replace("Item", "Product"),
        unloaded=() if loaded else {"shop.contracts.Book"},
    )
    with pytest.raises(TypeError):
        _read(
            b'{"x":{"__modulith_union_type__":"shop.contracts.Item","value":'
            b'{"__modulith_union_type__":"shop.contracts.Book","value":{"cost":7,"pages":3}}}}'
        )
    assert any(c.breaking and "Item" in c.message for c in compare(before, events))


def test_nested_envelope_is_also_unsafe_at_a_recursive_arm(tmp_path, release):
    declarations = "@dataclass\nclass Item:\n    child: Item | int\n" + BOOK_CLASS
    events = release("Item", declarations)
    path = tmp_path / SCHEMAS_FILE
    write_record(path, events, {})
    before = load_record(path)
    assert before is not None
    assert before[NAME]["x.child<shop.contracts.Item>"]["target"] == "x"
    classes = sys.modules["shop.contracts"]
    value = classes.Item(classes.Book(1, 7))
    row = JsonEventSerializer(allowed_event_types=[NAME]).serialize(classes.Event(value))
    assert _read(row) == value
    events = release("Product", declarations.replace("Item", "Product"))
    with pytest.raises(TypeError):
        _read(row)
    assert any(c.breaking and "x.child" in c.subject for c in compare(before, events))


@pytest.mark.parametrize(
    ("arms", "breaking"),
    [
        ("dict[str, int | None] | dict[int, str | None] | int", False),
        ("dict[int, str | None] | dict[str, int | None] | int", False),
        ("dict[int, str | None] | int", True),
    ],
)
def test_repeated_compact_names_retain_only_partial_order(history, release, arms, breaking):
    before = history(
        3,
        {
            "x": {"type": "list"},
            "x[]": {
                "type": "union",
                "tagged": False,
                "precedence": ["dict int str", "dict int str", "int"],
            },
            "x[]<dict int str>": {"type": "dict"},
            "x[]<dict int str>{key}": {"type": "int"},
            "x[]<dict int str>{}": {"type": "str", "nullable": True},
            "x[]<int>": {"type": "int"},
        },
    )
    events = release(f"Sequence[{arms}]")
    changes = compare(before, events)
    assert any(c.breaking for c in changes) == breaking
    if not breaking:
        assert _read(b'{"x":[{"abc":null}]}') == [{"abc": None}]
        assert any(c.uncertain and "x[]" in c.message for c in changes)
        assert not any("stored events survive" in c.message for c in changes)
        assert not any("cannot read the new form" in c.message for c in changes)


def test_early_v3_cannot_prove_the_recursive_target(history, release):
    before = history(3, {"x": {"type": "object"}, "x.child": {"type": "object", "nullable": True}})
    events = release("Node", "@dataclass\nclass Node:\n    child: Event | None\n")
    with pytest.raises(TypeError):
        _read(b'{"x":{"child":{"child":null}}}')
    changes = compare(before, events)
    assert not any(c.breaking or "stored events survive" in c.message for c in changes)
    assert any(c.uncertain and "recursive" in c.message for c in changes)


def test_early_v3_recursive_event_can_look_like_an_empty_leaf(history, release):
    before = history(3, {"x": {"type": "object", "nullable": True}})
    row = b'{"x":{"x":null}}'
    release("Event | None")
    assert _read(row).x is None
    events = release("Leaf | None", "@dataclass\nclass Leaf:\n    y: int = 0\n")
    with pytest.raises(TypeError, match="unexpected keyword"):
        _read(row)
    changes = compare(before, events)
    assert not any(c.breaking or "stored events survive" in c.message for c in changes)
    assert any(c.uncertain and "recursive" in c.message for c in changes)


def test_early_v3_named_tuple_reference_does_not_identify_its_target(history, release):
    before = history(
        3,
        {
            "x": {"type": "tuple of 1"},
            "x[0]": {"type": "reference to shop.contracts.Node", "nullable": True},
        },
    )
    events = release(
        "Node", "from typing import NamedTuple\nclass Node(NamedTuple):\n    child: Node | None\n"
    )
    assert _read(b'{"x":[[null]]}').child.child is None
    changes = compare(before, events)
    assert not any(c.breaking for c in changes)
    assert any(c.uncertain and "recursive" in c.message for c in changes)


def test_early_v3_cannot_prove_the_dictionary_envelope(history, release):
    before = history(3, {"x": {"type": "dict"}, "x{key}": {"type": "str"}, "x{}": {"type": "any"}})
    events = release("Mapping[str, Any]")
    payload = b'{"__modulith_union_type__":"dict[str, typing.Any]","value":42}'
    assert _read(
        b'{"x":{"__modulith_union_type__":"dict[str, typing.Any]","value":' + payload + b"}}"
    )["value"] == json.loads(payload)
    changes = compare(before, events)
    assert not any(c.breaking or "stored events survive" in c.message for c in changes)
    assert any(c.uncertain and "envelope" in c.message for c in changes)


@pytest.mark.parametrize("introducing", [True, False])
def test_recursive_event_edge_and_empty_leaf_are_distinct(tmp_path, release, introducing):
    leaf = "@dataclass\nclass Leaf: pass\n"
    old, new = ("Leaf", "Event") if introducing else ("Event", "Leaf")
    path = tmp_path / SCHEMAS_FILE
    events = release(f"{old} | None", leaf)
    write_record(path, events, {})
    before = load_record(path)
    assert before is not None
    row = b'{"x":{}}' if introducing else b'{"x":{"x":null}}'
    assert _read(row) is not None
    events = release(f"{new} | None", leaf)
    with pytest.raises(TypeError):
        _read(row)
    assert any(c.breaking and "recursive" in c.message for c in compare(before, events))


def test_recursive_rename_aligns_nested_arms_and_their_targets(tmp_path, release):
    node = "@dataclass\nclass Node:\n    child: Node | int\n"
    events = release("Node | int", node)
    path = tmp_path / SCHEMAS_FILE
    write_record(path, events, {})
    before = load_record(path)
    assert before is not None
    row = (
        b'{"x":{"__modulith_union_type__":"shop.contracts.Node","value":{"child":'
        b'{"__modulith_union_type__":"shop.contracts.Node","value":{"child":'
        b'{"__modulith_union_type__":"builtins.int","value":1}}}}}}'
    )
    assert _read(row).child.child == 1
    renamed = node.replace("Node", "Branch")
    events = release("Branch | int", renamed)
    assert _read(row).child.child == 1
    assert not any(c.breaking for c in compare(before, events))
    events = release("Branch | int", renamed.replace("child: Branch", "child: Event"))
    assert any(c.breaking and "recursive" in c.message for c in compare(before, events))


@pytest.mark.skipif(sys.version_info < (3, 12), reason="type statement requires Python 3.12")
@pytest.mark.parametrize(
    ("children", "breaking"),
    [("Sequence[Extra | B]", True), ("list[Extra | B]", False), ("Sequence[Extra | str]", False)],
)
def test_recursive_alias_rename_must_work_in_the_untagged_reader(
    tmp_path, release, children, breaking
):
    declarations = f"""
    type Extra = A | int
    @dataclass
    class A:
        children: {children}
    @dataclass
    class B:
        y: int
    """
    path = tmp_path / SCHEMAS_FILE
    write_record(path, release("Extra", declarations), {})
    before = load_record(path)
    assert before is not None
    classes = sys.modules["shop.contracts"]
    value = classes.A([classes.A([]), "text" if "str" in children else classes.B(2)])
    row = JsonEventSerializer(allowed_event_types=[NAME]).serialize(classes.Event(value))
    assert _read(row) == value
    events = release("Extra", declarations.replace("A", "C"))
    expected = dict if breaking else sys.modules["shop.contracts"].C
    assert isinstance(_read(row).children[0], expected)
    changes = compare(before, events)
    assert any(c.breaking for c in changes) == breaking
    if breaking:
        assert any(c.breaking and "shop.contracts.A" in c.message for c in changes)
