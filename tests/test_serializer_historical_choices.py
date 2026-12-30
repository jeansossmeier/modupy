"""Replay rows from earlier writers against today's alternatives."""

from __future__ import annotations

import json
import sys
from collections.abc import Mapping, Sequence
from dataclasses import make_dataclass
from datetime import date
from decimal import Decimal
from enum import Enum, IntEnum
from typing import Any, Literal, Optional, Union

import pytest

from modulith._schemas import EventClass, EventClasses, compare, event_fields
from modulith.serializers import JsonEventSerializer

NAME = f"{__name__}.Event"


def _release(monkeypatch, hint: Any, **methods) -> type:
    event = make_dataclass("Event", [("x", hint)], namespace={"__module__": __name__, **methods})
    monkeypatch.setattr(sys.modules[__name__], "Event", event, raising=False)
    return event


class A(IntEnum):
    X = 1


class B(IntEnum):
    Y = 1


def test_writer_checks_the_key_selected_by_the_untagged_reader(monkeypatch, caplog) -> None:
    # 93b5e1b round-tripped B.Y in this row. A.X has the same text and compares equal.
    row = b'{"x":[{"1":7}]}'
    event = _release(monkeypatch, Sequence[Mapping[B, int] | dict[A | B, int]])
    codec = JsonEventSerializer(allowed_event_types=[NAME])
    assert next(iter(codec.deserialize(row, NAME).x[0])) is B.Y
    assert codec.serialize(event([{B.Y: 7}])) == row
    assert not caplog.messages
    with pytest.raises(TypeError, match=r"x\[0\].*dict key.*A.X.*would be read as.*B.Y"):
        codec.serialize(event([{A.X: 7}]))

    # The very same bytes select the dict instead if the Mapping cannot read 7.
    other = _release(monkeypatch, Sequence[Mapping[B, str] | dict[A | B, int]])
    assert next(iter(codec.deserialize(row, NAME).x[0])) is A.X
    assert codec.serialize(other([{A.X: 7}])) == row
    with pytest.raises(TypeError, match=r"dict key.*B.Y.*would be read as.*A.X"):
        codec.serialize(other([{B.Y: 7}]))

    direct = _release(monkeypatch, dict[A | B, int])
    assert next(iter(codec.deserialize(b'{"x":{"1":7}}', NAME).x)) is A.X
    with pytest.raises(TypeError, match=r"dict key.*B.Y.*would be read as.*A.X"):
        codec.serialize(direct({B.Y: 7}))


def test_writer_checks_the_selected_key_after_the_constructor_copies_maps(monkeypatch) -> None:
    def copy_maps(self):
        self.x = [dict(d) for d in self.x]

    event = _release(
        monkeypatch, Sequence[Mapping[B, int] | dict[A | B, int]], __post_init__=copy_maps
    )
    codec = JsonEventSerializer(allowed_event_types=[NAME])
    row = b'{"x":[{"1":7}]}'
    assert next(iter(codec.deserialize(row, NAME).x[0])) is B.Y
    assert codec.serialize(event([{B.Y: 7}])) == row
    with pytest.raises(TypeError, match=r"x\[0\].*dict key.*A.X.*would be read as.*B.Y"):
        codec.serialize(event([{A.X: 7}]))


def test_competing_mappings_check_all_keys_together(monkeypatch) -> None:
    # Only the dict arm reads "01" as B.Y. Decimal forces the Mapping to decode.
    event = _release(
        monkeypatch, Sequence[Mapping[Literal[B.Y] | str, Decimal] | dict[B | str, Decimal]]
    )
    codec = JsonEventSerializer(allowed_event_types=[NAME])
    row = b'{"x":[{"01":"8","1":"7"}]}'
    values = {B.Y: Decimal(7), "01": Decimal(8)}
    assert codec.deserialize(row, NAME).x == [values]
    assert codec.serialize(event([values])) == row

    # Neither branch can recover both keys. Stored rows keep their raw JSON.
    merged = _release(monkeypatch, Sequence[Mapping[B, Decimal] | dict[B | str, Decimal]])
    assert codec.deserialize(row, NAME).x == [{"01": "8", "1": "7"}]
    with pytest.raises(TypeError, match=r"x\[0\]: dict keys .* both decode as"):
        codec.serialize(merged([values]))


# The following rows were written at dcfd8a1. Keep the original tags even on
# interpreters where repr() spells both forms of Optional the same way.
@pytest.mark.parametrize(
    ("hint", "row", "expected"),
    [
        (
            dict[str, Optional[int]] | dict[int, str | None],  # noqa: UP045
            b'{"x":{"__modulith_union_type__":"dict[str, int | None]","value":{"a":2}}}',
            {"a": 2},
        ),
        (
            dict[str, int | None] | dict[int, str | None],
            b'{"x":{"__modulith_union_type__":"dict[str, typing.Optional[int]]","value":{"a":2}}}',
            {"a": 2},
        ),
        (
            dict[int, str | None] | dict[str, int | None],
            b'{"x":{"__modulith_union_type__":"dict[str, typing.Optional[int]]","value":{"1":null}}}',
            {"1": None},  # both alternatives can read it, only one keeps a text key
        ),
        (
            tuple[str, int | None] | tuple[int, str | None],
            b'{"x":{"__modulith_union_type__":"tuple[str, typing.Optional[int]]","value":["a",2]}}',
            ("a", 2),
        ),
        (
            tuple[Optional[int], int] | tuple[int, Optional[int]],  # noqa: UP045
            b'{"x":{"__modulith_union_type__":"tuple[int, int | None]","value":[4,null]}}',
            (4, None),
        ),
        (
            tuple[str, Union[float, int, None]] | tuple[int, float | str | None],  # noqa: UP007
            b'{"x":{"__modulith_union_type__":"tuple[str, int | float | None]",'
            b'"value":["a",{"__modulith_union_type__":"builtins.float","value":2.5}]}}',
            ("a", 2.5),
        ),
    ],
)
def test_generic_tag_preserves_argument_positions(monkeypatch, hint, row, expected) -> None:
    _release(monkeypatch, hint)
    codec = JsonEventSerializer(allowed_event_types=[NAME])
    assert codec.deserialize(row, NAME).x == expected


@pytest.mark.parametrize("tag", ["tuple[int, int | None]", "tuple[int, typing.Optional[int]]"])
def test_widening_one_tuple_position_keeps_the_stored_tag(monkeypatch, tag) -> None:
    old = _release(monkeypatch, tuple[int, int | None] | str)
    recorded = event_fields(old)
    codec = JsonEventSerializer(allowed_event_types=[NAME])
    row = json.dumps({"x": {"__modulith_union_type__": tag, "value": [1, 2]}}).encode()
    assert codec.deserialize(row, NAME).x == (1, 2)
    new = _release(monkeypatch, tuple[int | None, int | None] | str)
    assert codec.deserialize(row, NAME).x == (1, 2)
    changes = compare({NAME: recorded}, EventClasses({NAME: EventClass(new, __file__)}))
    assert not any(c.breaking for c in changes)


def test_a_stored_tuple_tag_cannot_choose_between_two_widenings(monkeypatch) -> None:
    _release(monkeypatch, tuple[int | None, int] | tuple[int, int | None])
    row = b'{"x":{"__modulith_union_type__":"tuple[int, int]","value":[1,2]}}'
    codec = JsonEventSerializer(allowed_event_types=[NAME])
    with pytest.raises(ValueError, match="names no member"):
        codec.deserialize(row, NAME)


def test_a_similar_tag_does_not_restore_a_removed_alternative(monkeypatch) -> None:
    _release(monkeypatch, tuple[int | None, int] | str)
    row = b'{"x":{"__modulith_union_type__":"tuple[int, int | None]","value":[4,null]}}'
    codec = JsonEventSerializer(allowed_event_types=[NAME])
    with pytest.raises(ValueError, match="names no member"):
        codec.deserialize(row, NAME)


class Rich(Enum):
    DATA = {"z": date(2024, 1, 1), "a": 1}  # noqa: RUF012
    NESTED = ({"z": date(2024, 1, 1), "a": {2: 3, 10: 4}},)


@pytest.mark.parametrize(
    ("member", "row"),
    [
        (Rich.DATA, b'{"x":{"a":1,"z":"2024-01-01"}}'),
        (Rich.NESTED, b'{"x":[{"a":{"2":3,"10":4},"z":"2024-01-01"}]}'),
    ],
)
def test_rich_enum_lookup_uses_the_stored_json(monkeypatch, member, row) -> None:
    event = _release(monkeypatch, Rich)
    codec = JsonEventSerializer(allowed_event_types=[NAME])
    assert codec.deserialize(row, NAME).x is member
    assert codec.serialize(event(member)) == row
    reordered = json.dumps(json.loads(row), sort_keys=True).encode()
    assert codec.deserialize(reordered, NAME).x is member
    assert json.loads(row)["x"] in event_fields(event)["x"]["values"]


class Status(Enum):
    A = "x"
    B = "y"
    BRACKETS = "<'>"


@pytest.mark.parametrize(
    ("before", "after", "member", "row"),
    [
        (
            list[Literal[Status.A] | int],
            list[Literal[Status.A, Status.B] | int],
            Status.A,
            b'{"x":[{"__modulith_union_type__":"typing.Literal[<Status.A: \'x\'>]","value":"x"}]}',
        ),
        (
            list[Literal[Status.BRACKETS] | int],
            list[Literal[Status.BRACKETS, Status.B] | int],
            Status.BRACKETS,
            b'{"x":[{"__modulith_union_type__":"typing.Literal[<Status.BRACKETS: \\"<\'>\\">]",'
            b'"value":"<\'>"}]}',
        ),
    ],
)
def test_widening_an_enum_literal_changes_a_stored_union_tag(
    monkeypatch, before, after, member, row
) -> None:
    old = _release(monkeypatch, before)
    recorded = json.loads(json.dumps(event_fields(old)))
    codec = JsonEventSerializer(allowed_event_types=[NAME])
    assert codec.deserialize(row, NAME).x[0] is member

    new = _release(monkeypatch, after)
    with pytest.raises(ValueError, match="names no member"):
        codec.deserialize(row, NAME)
    changes = compare({NAME: recorded}, EventClasses({NAME: EventClass(new, __file__)}))
    assert any(
        change.breaking and "`x[]` no longer accepts" in change.message for change in changes
    )
