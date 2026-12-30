"""Check schema compatibility against rows written before an annotation changed."""

from __future__ import annotations

import json
import sys
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, make_dataclass
from decimal import Decimal
from typing import Any, NamedTuple
from uuid import UUID

import pytest
from typing_extensions import TypeAliasType

from modulith._schemas import EventClass, EventClasses, SchemaChange, compare, event_fields
from modulith.serializers import JsonEventSerializer


@dataclass
class A:
    number: int


@dataclass
class B:
    number: int


@dataclass
class C:
    number: int


def _upgrade(
    monkeypatch: pytest.MonkeyPatch, before: Any, after: Any, value: Any
) -> tuple[list[SchemaChange], Callable[[], Any]]:
    name = f"{__name__}.Event"

    def release(hint: Any) -> type:
        cls = make_dataclass("Event", [("value", hint)], namespace={"__module__": __name__})
        monkeypatch.setattr(sys.modules[__name__], "Event", cls, raising=False)
        return cls

    old = release(before)
    recorded = json.loads(json.dumps(event_fields(old)))
    writer = JsonEventSerializer(allowed_event_types=[name])
    row = writer.serialize(old(value))
    assert writer.deserialize(row, name).value == value

    new = release(after)
    changes = compare({name: recorded}, EventClasses({name: EventClass(new, __file__)}))
    reader = JsonEventSerializer(allowed_event_types=[name])
    return changes, lambda: reader.deserialize(row, name).value


@pytest.mark.parametrize(
    ("removed", "kept", "value"),
    [
        (dict[str, int | None], dict[int, str | None], {"abc": None}),
        (tuple[str, int | None], tuple[int, str | None], ("abc", None)),
    ],
)
def test_union_paths_keep_argument_positions_and_nullability(
    monkeypatch, removed: Any, kept: Any, value: Any
) -> None:
    changes, read = _upgrade(monkeypatch, removed | kept | int, kept | int, value)
    with pytest.raises(ValueError):
        read()
    assert any(change.breaking and "no longer accepts" in change.message for change in changes)

    changes, read = _upgrade(monkeypatch, removed | kept | int, kept | removed | int, value)
    assert read() == value
    assert changes == []

    changes, read = _upgrade(monkeypatch, removed | int, kept | removed | int, value)
    assert read() == value
    assert not any(change.breaking for change in changes)


def test_union_paths_keep_nullability_on_the_correct_argument() -> None:
    hint = tuple[int | None, int] | tuple[int, int | None]
    fields = event_fields(make_dataclass("Event", [("value", hint)]))
    pairs = [at for at, spec in fields.items() if spec["type"] == "tuple of 2"]
    assert len(pairs) == 2
    assert fields[pairs[0] + "[0]"]["nullable"]
    assert fields[pairs[1] + "[1]"]["nullable"]


def test_alias_contributes_its_dataclasses_to_the_union_reader(monkeypatch) -> None:
    Extra = TypeAliasType("Extra", B | int)
    changes, read = _upgrade(monkeypatch, A | Extra, C | Extra, A(5))
    with pytest.raises(ValueError, match="names no member"):
        read()
    assert any(change.breaking for change in changes)

    Scalars = TypeAliasType("Scalars", str | int)
    changes, read = _upgrade(monkeypatch, A | Scalars, C | Scalars, A(5))
    assert read() == C(5)
    assert not any(change.breaking for change in changes)


def test_local_qualifiers_do_not_hide_an_alias_member(monkeypatch) -> None:
    @dataclass
    class Local:
        number: int

    Extra = TypeAliasType("Extra", B | int)
    changes, read = _upgrade(monkeypatch, Local | Extra, C | Extra, Local(5))
    with pytest.raises(ValueError, match="names no member"):
        read()
    assert any(change.breaking for change in changes)


@pytest.mark.parametrize("container", [Sequence, list])
def test_widening_a_union_can_skip_decimal_conversion(monkeypatch, container: Any) -> None:
    price = Decimal("2.30")
    changes, read = _upgrade(
        monkeypatch, container[Decimal | int], container[Decimal | int | str], [price]
    )
    assert read() == (["2.30"] if container is Sequence else [price])
    assert any(change.breaking for change in changes) == (container is Sequence)


def test_widening_a_raw_union_without_accepting_old_wire_values(monkeypatch) -> None:
    changes, read = _upgrade(monkeypatch, Sequence[int | str], Sequence[int | str | float], [1])
    assert read() == [1]
    assert not any(change.breaking for change in changes)


def test_non_text_keys_force_mapping_values_to_be_read(monkeypatch) -> None:
    prices = {1: Decimal("2.30")}
    changes, read = _upgrade(
        monkeypatch, Mapping[int, Decimal | int], Mapping[int, Decimal | int | str], prices
    )
    assert read() == prices
    assert not any(change.breaking for change in changes)


@pytest.mark.parametrize(
    ("before", "after"),
    [
        (dict[str, Any], Mapping[str, Any]),
        (Mapping[str, Any], dict[str, Any]),
        (TypeAliasType("Audit", dict[str, Any]), TypeAliasType("Copy", dict[str, Any])),
    ],
)
def test_dictionary_envelope_belongs_to_the_exact_annotation(
    monkeypatch, before: Any, after: Any
) -> None:
    value = {"__modulith_union_type__": repr(before), "value": 42}
    changes, read = _upgrade(monkeypatch, before, after, value)
    assert read() == {**value, "value": value}
    assert any(change.breaking for change in changes)


@pytest.mark.parametrize("after", [Sequence[B | A], list[A | B]])
def test_dataclass_members_keep_their_tags_in_a_sequence(monkeypatch, after: Any) -> None:
    values = [A(1), B(2)]
    changes, read = _upgrade(monkeypatch, Sequence[A | B], after, values)
    assert read() == values
    assert changes == []


def test_a_dictionary_competing_with_a_dataclass_also_keeps_its_tag(monkeypatch) -> None:
    values = [A(1), {"number": 2}]
    changes, read = _upgrade(
        monkeypatch, Sequence[A | dict[str, int]], list[dict[str, int] | A], values
    )
    assert read() == values
    assert changes == []


def test_early_v3_record_did_not_recognize_mandatory_tags() -> None:
    cls = make_dataclass("Event", [("value", Sequence[A | B])])
    fields = event_fields(cls)
    fields["value[]"] = {
        "type": "union",
        "tagged": False,
        "precedence": [f"{__name__}.A", f"{__name__}.B"],
    }
    changes = compare({"Event": fields}, EventClasses({"Event": EventClass(cls, __file__)}))
    assert not any(change.breaking for change in changes)


def test_untagged_scalar_order_still_matters(monkeypatch) -> None:
    digits = "1" * 32
    changes, read = _upgrade(
        monkeypatch, Sequence[Decimal | UUID], Sequence[UUID | Decimal], [Decimal(digits)]
    )
    assert read() == [UUID(digits)]
    assert any(change.breaking for change in changes)


class Branch(NamedTuple):
    next: Branch | None


class Link(NamedTuple):
    next: Link | None


def test_recursive_named_tuple_rename_keeps_its_positional_wire_shape(monkeypatch) -> None:
    changes, read = _upgrade(monkeypatch, Branch, Link, Branch(Branch(None)))
    assert read() == Link(Link(None))
    assert changes == []


@dataclass
class Node:
    child: Node | None


def test_an_alias_does_not_change_the_recursive_target(monkeypatch) -> None:
    Alias = TypeAliasType("Alias", Node)
    changes, read = _upgrade(monkeypatch, Node, Alias, Node(Node(None)))
    assert read() == Node(Node(None))
    assert changes == []


def test_recursive_edge_must_refer_to_the_same_ancestor(monkeypatch) -> None:
    parent = make_dataclass(
        "Parent", [("child", "Event | None")], namespace={"__module__": __name__}
    )
    changes, read = _upgrade(monkeypatch, Node, parent, Node(Node(None)))
    with pytest.raises(TypeError, match="unexpected keyword argument 'child'"):
        read()
    assert any(change.breaking and "value.child" in change.subject for change in changes)
