"""Compare the schema verdict with the types decoded from a previous release."""

from __future__ import annotations

import json
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, make_dataclass
from datetime import date
from decimal import Decimal
from enum import Enum, IntEnum
from typing import Any, Literal

import pytest
from typing_extensions import TypeAliasType

from modulith._schemas import EventClass, EventClasses, compare, event_fields
from modulith.serializers import JsonEventSerializer

_NAME = f"{__name__}.Published"


def _release(monkeypatch: pytest.MonkeyPatch, hint: Any) -> type:
    cls = make_dataclass("Published", [("x", hint)], namespace={"__module__": __name__})
    monkeypatch.setattr(sys.modules[__name__], "Published", cls, raising=False)
    return cls


def _replay(monkeypatch, old, new, value, *, breaking):
    before = _release(monkeypatch, old)
    record = json.loads(json.dumps({_NAME: event_fields(before)}))
    codec = JsonEventSerializer(allowed_event_types=[_NAME])
    row = codec.serialize(before(value))
    assert repr(codec.deserialize(row, _NAME).x) == repr(value)

    after = _release(monkeypatch, new)
    changes = compare(record, EventClasses({_NAME: EventClass(after, __file__)}))
    assert any(c.breaking for c in changes) is breaking, changes
    assert not any(c.uncertain for c in changes), changes
    return JsonEventSerializer(allowed_event_types=[_NAME]).deserialize(row, _NAME).x


def _replay_record(monkeypatch, fields, row, hint):
    """Replay a frozen record and row without regenerating their metadata."""
    cls = _release(monkeypatch, hint)
    changes = compare({_NAME: fields}, EventClasses({_NAME: EventClass(cls, __file__)}))
    return changes, JsonEventSerializer(allowed_event_types=[_NAME]).deserialize(row, _NAME).x


def _generic(origin: Any, *args: Any) -> Any:
    """Build the runtime annotation from each release's dynamically created types."""
    return origin[args[0] if len(args) == 1 else args]


def _code(**members: Any) -> Any:
    return Enum("Code", members)


def test_enum_addition_can_merge_two_keys_from_a_text_alias(monkeypatch):
    Text = TypeAliasType("Text", str)
    old = _generic(dict, _code(ZERO=0) | Text, int)
    new = _generic(dict, _code(ZERO=0, ONE=1) | Text, int)
    with pytest.raises(ValueError, match="both decode as"):
        _replay(monkeypatch, old, new, {"001": 4, "1": 7}, breaking=True)


def test_new_enum_key_takes_an_integer_but_not_an_unrelated_spelling(monkeypatch):
    old = _generic(dict, _code(ZERO=0) | int, int)
    new = _code(ZERO=0, ONE=1)
    got = _replay(monkeypatch, old, _generic(dict, new | int, int), {1: 4}, breaking=True)
    assert next(iter(got)) is new.ONE
    other = _code(ZERO=0, TEXT="x")
    got = _replay(monkeypatch, old, _generic(dict, other | int, int), {1: 4}, breaking=False)
    assert type(next(iter(got))) is int


@pytest.mark.parametrize("added", [{}, {"ONE": 1}, {"TEXT": "x"}])
def test_previous_enum_record_omitted_the_integer_key_reader(monkeypatch, added):
    # dcfd8a1 recorded numeric fallback, but no enum_keys for Code | int.
    name = f"{__name__}.Code"
    fields = {
        "x": {"type": "dict"},
        "x{key}": {
            "type": "union",
            "tagged": False,
            "precedence": [name, "int"],
            "enum_fallback": {name: True},
        },
        f"x{{key}}<{name}>": {
            "type": "enum",
            "values": [0],
            "enum_readers": {},
            "key_precedence": {},
        },
        "x{key}<int>": {"type": "int"},
        "x{}": {"type": "int"},
    }
    code = _code(ZERO=0, **added)
    changes, got = _replay_record(
        monkeypatch, fields, b'{"x":{"1":4}}', _generic(dict, code | int, int)
    )
    assert type(next(iter(got))) is (code if "ONE" in added else int)
    assert any(c.breaking and "x{key}" in c.message for c in changes) is ("ONE" in added)
    assert not any(c.uncertain for c in changes)


@pytest.mark.parametrize("other", [Decimal, int])
def test_another_sequence_item_can_force_conversion_of_all_dictionary_keys(monkeypatch, other):
    def hint(code):
        return _generic(Sequence, _generic(dict, code | str, int) | other)

    old, new = _code(ZERO=0), _code(ZERO=0, ONE=1)
    value = [{"001": 3, "1": 4}, Decimal("2.30") if other is Decimal else 2]
    got = _replay(monkeypatch, hint(old), hint(new), value, breaking=other is Decimal)
    assert got == [value[0], "2.30" if other is Decimal else 2]


@pytest.mark.parametrize("early", [True, False], ids=["dcfd8a1", "inherited-raw"])
def test_recorded_enum_keys_can_force_a_decimal_sibling_back_to_json(monkeypatch, early):
    name = f"{__name__}.Code"
    member = f"dict int str {name}"
    mapping = f"x[]<{member}>"
    key = mapping + "{key}"
    fields: dict[str, dict[str, Any]] = {
        "x": {"type": "list"},
        "x[]": {
            "type": "union",
            "tagged": False,
            "precedence": [member, "decimal.Decimal"],
            "raw": [],
        },
        mapping: {"type": "dict"} if early else {"type": "dict", "envelope": None},
        key: {
            "type": "union",
            "tagged": False,
            "precedence": [name, "str"],
            "keep_text": not early,
        },
        f"{key}<{name}>": {
            "type": "enum",
            "values": [0],
            "enum_readers": {},
            "key_precedence": {},
        },
        f"{key}<str>": {"type": "str"},
        mapping + "{}": {"type": "int"},
        "x[]<decimal.Decimal>": {"type": "Decimal"},
    }
    if early:
        fields[key].update(enum_fallback={name: True}, enum_keys={"0": name})
    row = b'{"x":[{"001":3,"1":4},"2.30"]}'
    code = _code(ZERO=0, ONE=1)
    hint = _generic(Sequence, _generic(dict, code | str, int) | Decimal)
    changes, got = _replay_record(monkeypatch, fields, row, hint)
    assert got == [{"001": 3, "1": 4}, "2.30"]
    assert any(c.breaking and key in c.message for c in changes), changes


@pytest.mark.parametrize("item", [int, Decimal])
def test_mapping_only_keeps_text_keys_when_the_values_fit(monkeypatch, item):
    old = _generic(Mapping, _code(ZERO=0) | str, item)
    new = _generic(Mapping, _code(ZERO=0, ONE=1) | str, item)
    got = _replay(monkeypatch, old, new, {"001": item(4), "1": item(7)}, breaking=item is Decimal)
    assert all(type(value) is (str if item is Decimal else int) for value in got.values())


class First(Enum):
    X = "x"


class Second(Enum):
    X = "x"


def test_literal_enum_key_compares_the_winning_class(monkeypatch):
    old = dict[Literal[Second.X], int]
    changed = dict[Literal[First.X, Second.X], int]
    got = _replay(monkeypatch, old, changed, {Second.X: 7}, breaking=True)
    assert next(iter(got)) is First.X
    shadowed = dict[Literal[Second.X, First.X], int]
    got = _replay(monkeypatch, old, shadowed, {Second.X: 7}, breaking=False)
    assert next(iter(got)) is Second.X


def test_literal_without_historical_reader_is_uncertain(monkeypatch):
    cls = _release(monkeypatch, dict[Literal[First.X, Second.X], int])
    fields = event_fields(cls)
    fields["x{key}"] = {"type": "enum", "values": ["x"], "literal": True}
    changes = compare({_NAME: fields}, EventClasses({_NAME: EventClass(cls, __file__)}))
    assert any(c.uncertain and "x{key}" in c.message for c in changes)
    assert not any(c.breaking for c in changes)


@pytest.mark.parametrize("first", [True, False])
def test_tuple_member_selection_preserves_the_types_inside_it(monkeypatch, first):
    text, rich = ("2025-01-01",), (date(2025, 1, 1),)
    old = _code(OLD=text)
    new = _code(NEW=rich, OLD=text) if first else _code(OLD=text, NEW=rich)
    got = _replay(monkeypatch, old, new, old.OLD, breaking=first)
    assert got is (new.NEW if first else new.OLD)


@dataclass(frozen=True)
class A:
    n: int


@dataclass(frozen=True)
class B:
    n: int


@dataclass(frozen=True)
class C:
    n: int


@pytest.mark.parametrize("container", [list, Sequence])
def test_renaming_the_dataclass_inside_a_union_alias(monkeypatch, container):
    def extra(hint: Any) -> Any:
        return TypeAliasType("Extra", hint)

    old = extra(A | int)
    new = extra(C | int)
    got = _replay(
        monkeypatch,
        container[old | B],
        container[new | B],
        [A(3), B(4)],
        breaking=container is Sequence,
    )
    assert type(got[0]) is (dict if container is Sequence else C)


def test_sequence_can_keep_the_text_keys_of_a_nested_dict(monkeypatch):
    inner = dict[int | str, int]
    got = _replay(monkeypatch, Sequence[inner], list[inner], [{"001": 7}], breaking=True)
    assert got == [{1: 7}]


@pytest.mark.parametrize("container", [Sequence, list])
def test_previous_record_did_not_distinguish_sequence_from_list_keys(monkeypatch, container):
    # Both annotations produced this exact record at dcfd8a1. Only Sequence kept "001".
    fields = {
        "x": {"type": "list"},
        "x[]": {"type": "dict"},
        "x[]{key}": {
            "type": "union",
            "tagged": False,
            "precedence": ["int", "str"],
            "keep_text": False,
        },
        "x[]{key}<int>": {"type": "int"},
        "x[]{key}<str>": {"type": "str"},
        "x[]{}": {"type": "int"},
    }
    changes, got = _replay_record(
        monkeypatch, fields, b'{"x":[{"001":7}]}', container[dict[int | str, int]]
    )
    assert got == ([{"001": 7}] if container is Sequence else [{1: 7}])
    assert not any(c.breaking for c in changes)
    assert any(c.uncertain and "x[]{key}" in c.message for c in changes)


@pytest.mark.parametrize(
    ("old", "new", "value", "expected"),
    [
        (list[Decimal] | int, list[Decimal] | int | list[str], [Decimal("2.30")], ["2.30"]),
        (Decimal | int, Decimal | int | Literal["2.30"], Decimal("2.30"), "2.30"),
        (Decimal | int, Decimal | int | Literal["other"], Decimal("2.30"), Decimal("2.30")),
    ],
)
def test_widening_can_skip_nested_conversions(monkeypatch, old, new, value, expected):
    got = _replay(
        monkeypatch,
        _generic(Sequence, old),
        _generic(Sequence, new),
        [value],
        breaking=value != expected,
    )
    assert got == [expected]


def _left(**members: int) -> Any:
    return IntEnum("Left", members)


class Right(IntEnum):
    ONE = 1


@pytest.mark.parametrize("value", [True, 1.0])
def test_enum_lookup_accepts_equal_numbers_even_with_different_json_types(monkeypatch, value):
    def left(**members: Any) -> Any:
        return Enum("Left", members)

    old = left(ZERO=0)
    new = left(ZERO=0, ADDED=value)
    got = _replay(
        monkeypatch,
        _generic(Sequence, old | Right),
        _generic(Sequence, new | Right),
        [Right.ONE],
        breaking=True,
    )
    assert got[0] is new.ADDED


@pytest.mark.parametrize("index", [0, 1])
@pytest.mark.parametrize("other", [int, str])
def test_tuple_enum_ownership_depends_on_the_other_position(monkeypatch, index, other):
    old, new = _left(ZERO=0), _left(ZERO=0, ONE=1)

    def pair(enum, scalar):
        return _generic(tuple, scalar, enum) if index else _generic(tuple, enum, scalar)

    def hint(left):
        return _generic(Sequence, pair(left, other) | pair(Right, int))

    value = (9, Right.ONE) if index else (Right.ONE, 9)
    got = _replay(monkeypatch, hint(old), hint(new), [value], breaking=other is int)
    assert got[0][index] is (new.ONE if other is int else Right.ONE)


@pytest.mark.parametrize("container", [Sequence, list])
@pytest.mark.parametrize("position", ["item", "key", "value"])
def test_only_an_untagged_earlier_enum_can_take_a_later_value(monkeypatch, container, position):
    old = _left(ZERO=0)
    new = _left(ZERO=0, ONE=1)

    def hint(left):
        if position == "key":
            return container[_generic(dict, left, int) | dict[Right, int]]
        if position == "value":
            return container[_generic(dict, str, left) | dict[str, Right]]
        return container[left | Right]

    value = {"item": Right.ONE, "key": {Right.ONE: 7}, "value": {"a": Right.ONE}}[position]
    got = _replay(monkeypatch, hint(old), hint(new), [value], breaking=container is Sequence)[0]
    selected = next(iter(got)) if position == "key" else got["a"] if position == "value" else got
    assert selected is (new.ONE if container is Sequence else Right.ONE)


def test_matching_enum_keys_still_need_a_compatible_dictionary_value(monkeypatch):
    old = _generic(dict, _left(ZERO=0), int)
    new = _generic(dict, _left(ZERO=0, ONE=1), int)
    got = _replay(
        monkeypatch,
        _generic(Sequence, old | dict[Right, str]),
        _generic(Sequence, new | dict[Right, str]),
        [{Right.ONE: "x"}],
        breaking=False,
    )
    assert next(iter(got[0])) is Right.ONE


def test_reordering_disjoint_untagged_values_keeps_their_types(monkeypatch):
    left = _left(ZERO=0)
    got = _replay(
        monkeypatch,
        _generic(Sequence, left | Right),
        _generic(Sequence, Right | left),
        [Right.ONE],
        breaking=False,
    )
    assert got[0] is Right.ONE
    got = _replay(monkeypatch, Sequence[int | str], Sequence[str | int], ["1"], breaking=False)
    assert got == ["1"]


def test_new_dictionary_alias_can_unwrap_an_existing_payload(monkeypatch):
    Audit = TypeAliasType("Audit", dict[Any, Any])
    value = {"__modulith_union_type__": "Audit", "value": 42}
    assert _replay(monkeypatch, dict, Audit, value, breaking=True) == 42
    assert _replay(monkeypatch, Audit, Audit, value, breaking=False) == value


@pytest.mark.parametrize("old", [A | B, A | B | int, B | A | int])
def test_mandatory_dataclass_tags_survive_a_mixed_union(monkeypatch, old):
    values = [A(1), B(2)]
    got = _replay(
        monkeypatch, _generic(Sequence, old), Sequence[B | A | int], values, breaking=False
    )
    assert got == values
