"""Round-trip guarantees of the JSON event serializer for annotation shapes
beyond the basic field types: a value decodes back equal to what was
published, or, for a shape that did not round-trip on modulith 0.13.2, it is
still sent with 0.13.2's bytes and decodes to the documented form.
"""

from __future__ import annotations

import abc
import logging
from collections.abc import Mapping, MutableMapping, MutableSequence, MutableSet, Sequence
from collections.abc import Set as AbstractSet
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from decimal import Decimal
from enum import Enum
from typing import Any, Protocol, TypedDict
from uuid import UUID

import pytest

from modulith import serializers
from modulith.serializers import JsonEventSerializer


def _fqcn(cls: type) -> str:
    return f"{cls.__module__}.{cls.__qualname__}"


def _round_trip(event: Any) -> Any:
    serializer = JsonEventSerializer(allowed_event_types=[type(event)])
    return serializer.deserialize(serializer.serialize(event), _fqcn(type(event)))


# ---------------------------------------------------------------------------
# Abstract collection hints, Any/object, bare containers, TypedDict, and a
# non-dataclass declared base
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Item:
    sku: str
    price: Decimal


@dataclass(frozen=True)
class SpecialItem(Item):
    discount: Decimal


@dataclass(frozen=True)
class AbstractContainers:
    items: Sequence[Item]
    totals: Mapping[str, Decimal]
    stamps: MutableSequence[datetime]
    ids: AbstractSet[UUID]
    days: MutableSet[date]
    seen: MutableMapping[UUID, datetime]


def test_abstract_collection_hints_round_trip_with_element_types() -> None:
    original = AbstractContainers(
        items=[Item("a", Decimal("1.10")), SpecialItem("b", Decimal("2"), Decimal("0.5"))],
        totals={"EUR": Decimal("1.10")},
        stamps=[datetime(2024, 1, 1, tzinfo=UTC)],
        ids=frozenset({UUID(int=1)}),
        days={date(2024, 1, 2)},
        seen={UUID(int=2): datetime(2024, 1, 3, tzinfo=UTC)},
    )

    restored = _round_trip(original)

    assert restored == original
    assert [type(i) for i in restored.items] == [Item, SpecialItem]
    assert type(restored.totals["EUR"]) is Decimal
    assert type(restored.stamps[0]) is datetime
    assert type(restored.ids) is frozenset
    assert type(restored.days) is set
    assert [type(k) for k in restored.seen] == [UUID]


def test_abstract_collection_wire_format_is_unchanged() -> None:
    serializer = JsonEventSerializer()
    wire = serializer.serialize(
        AbstractContainers(
            items=[Item("a", Decimal("1"))],
            totals={"EUR": Decimal("1")},
            stamps=[],
            ids=frozenset(),
            days=set(),
            seen={},
        )
    )

    assert wire == (
        b'{"days":[],"ids":[],"items":[{"price":"1","sku":"a"}],"seen":{},'
        b'"stamps":[],"totals":{"EUR":"1"}}'
    )


@dataclass(frozen=True)
class Basket:
    items: Sequence[Item]


def test_stored_row_with_an_untagged_subclass_in_an_abstract_collection_is_still_delivered(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(serializers, "_kept_json_warned", set())
    stored = b'{"items":[{"price":"1","sku":"a"},{"discount":"0.5","price":"2","sku":"b"}]}'
    serializer = JsonEventSerializer(allowed_event_types=[Basket])

    with caplog.at_level(logging.WARNING, logger="modulith.serializers"):
        first = serializer.deserialize(stored, _fqcn(Basket))
        second = serializer.deserialize(stored, _fqcn(Basket))

    assert (
        first
        == second
        == Basket(
            items=[{"price": "1", "sku": "a"}, {"discount": "0.5", "price": "2", "sku": "b"}]  # type: ignore[list-item]
        )
    )
    assert caplog.text.count("did not decode by its annotations") == 1


@dataclass(frozen=True)
class SequenceField:
    tags: Sequence[str]


@dataclass(frozen=True)
class ListField:
    tags: list[str]


@dataclass(frozen=True)
class TupleField:
    tags: tuple[str, ...]


@pytest.mark.parametrize(
    ("event", "wire", "decoded"),
    [
        (SequenceField(tags=("a",)), b'{"tags":["a"]}', ["a"]),
        (SequenceField(tags=()), b'{"tags":[]}', []),
        (ListField(tags=("a",)), b'{"tags":["a"]}', ["a"]),  # type: ignore[arg-type]
        (TupleField(tags=["a"]), b'{"tags":["a"]}', ("a",)),  # type: ignore[arg-type]
    ],
)
def test_container_of_another_kind_publishes_as_before_and_decodes_as_the_annotation(
    event: Any, wire: bytes, decoded: Any
) -> None:
    serializer = JsonEventSerializer(allowed_event_types=[type(event)])

    assert serializer.serialize(event) == wire
    assert serializer.deserialize(wire, _fqcn(type(event))).tags == decoded


@dataclass(frozen=True)
class Untyped:
    anything: Any = None
    obj: object = None
    meta: dict[str, Any] | None = None
    bare_list: list = None  # type: ignore[assignment]
    bare_dict: dict = None  # type: ignore[assignment]
    bare_tuple: tuple = ()


def test_untyped_positions_round_trip_json_values_with_unchanged_wire() -> None:
    original = Untyped(
        anything={"a": [1, 2.5, None, True, "x"]},
        obj="text",
        meta={"n": 1, "nested": {"k": ["v"]}},
        bare_list=[1, "a", [2]],
        bare_dict={"k": {"j": 1}},
        bare_tuple=(1, "a", [2]),
    )
    serializer = JsonEventSerializer()

    wire = serializer.serialize(original)

    assert wire == (
        b'{"anything":{"a":[1,2.5,null,true,"x"]},"bare_dict":{"k":{"j":1}},'
        b'"bare_list":[1,"a",[2]],"bare_tuple":[1,"a",[2]],'
        b'"meta":{"n":1,"nested":{"k":["v"]}},"obj":"text"}'
    )
    assert _round_trip(original) == original


@pytest.mark.parametrize(
    ("event", "json_form"),
    [
        (
            Untyped(anything=datetime(2024, 1, 1, tzinfo=UTC)),
            Untyped(anything="2024-01-01T00:00:00+00:00"),
        ),
        (Untyped(obj=Decimal("1.5")), Untyped(obj="1.5")),
        (
            Untyped(meta={"at": datetime(2024, 1, 1, tzinfo=UTC)}),
            Untyped(meta={"at": "2024-01-01T00:00:00+00:00"}),
        ),
        (
            Untyped(meta={"item": Item("a", Decimal("1"))}),
            Untyped(meta={"item": {"price": "1", "sku": "a"}}),
        ),
        (Untyped(anything=(1, 2)), Untyped(anything=[1, 2])),
        (Untyped(anything={1: "int key"}), Untyped(anything={"1": "int key"})),
        (
            Untyped(bare_list=[UUID(int=1)]),
            Untyped(bare_list=["00000000-0000-0000-0000-000000000001"]),
        ),
        (Untyped(bare_dict={"k": {1, 2}}), Untyped(bare_dict={"k": [1, 2]})),
        (Untyped(bare_tuple=((1, 2),)), Untyped(bare_tuple=([1, 2],))),
    ],
)
def test_untyped_position_holding_a_rich_value_sends_and_decodes_its_json_form(
    event: Untyped, json_form: Untyped
) -> None:
    serializer = JsonEventSerializer()

    assert serializer.serialize(event) == serializer.serialize(json_form)
    assert _round_trip(event) == json_form


class Address(TypedDict):
    street: str
    since: datetime


@dataclass(frozen=True)
class WithTypedDict:
    addr: Address


def test_typed_dict_values_decode_by_its_annotations() -> None:
    original = WithTypedDict(addr={"street": "s", "since": datetime(2024, 1, 1, tzinfo=UTC)})

    restored = _round_trip(original)

    assert restored == original
    assert type(restored.addr["since"]) is datetime


class Shape(abc.ABC):  # noqa: B024 - a plain marker base
    pass


@dataclass(frozen=True)
class Circle(Shape):
    r: Decimal


@dataclass(frozen=True)
class Drawing:
    shape: Shape
    backup: Shape | None = None
    either: Shape | str = ""


def test_dataclass_under_a_non_dataclass_base_round_trips_its_class() -> None:
    original = Drawing(
        shape=Circle(Decimal("2.5")), backup=Circle(Decimal("1")), either=Circle(Decimal("3"))
    )

    restored = _round_trip(original)

    assert restored == original
    assert type(restored.shape) is Circle
    assert type(restored.backup) is Circle
    assert type(restored.either) is Circle


def test_untagged_row_under_a_non_dataclass_base_still_decodes() -> None:
    restored = JsonEventSerializer().deserialize(b'{"shape":{"r":"2.5"}}', _fqcn(Drawing))

    assert restored.shape == {"r": "2.5"}


def test_unknown_subclass_tag_under_a_non_dataclass_base_raises() -> None:
    payload = b'{"shape":{"__modulith_union_type__":"elsewhere.Square","value":{"side":1}}}'

    with pytest.raises(ValueError, match=r"elsewhere\.Square"):
        JsonEventSerializer().deserialize(payload, _fqcn(Drawing))


class Sized(Protocol):
    size: int


@dataclass(frozen=True)
class Box:
    size: int


@dataclass(frozen=True)
class ProtocolTyped:
    thing: Sized


@dataclass(frozen=True)
class StrTyped:
    name: str


@pytest.mark.parametrize(
    ("event", "wire"),
    [
        (ProtocolTyped(thing=Box(1)), b'{"thing":{"size":1}}'),  # type: ignore[arg-type]
        (StrTyped(name=Box(1)), b'{"name":{"size":1}}'),  # type: ignore[arg-type]
    ],
)
def test_dataclass_under_a_declared_type_it_does_not_inherit_reaches_the_listener_as_a_dict(
    event: Any, wire: bytes
) -> None:
    serializer = JsonEventSerializer(allowed_event_types=[type(event)])

    assert serializer.serialize(event) == wire
    assert vars(serializer.deserialize(wire, _fqcn(type(event)))) == {
        next(iter(vars(event))): {"size": 1}
    }


# ---------------------------------------------------------------------------
# An Optional or legacy untagged union value that does not decode fails like a
# required field instead of reaching the listener raw
# ---------------------------------------------------------------------------


class Status(Enum):
    PAID = "paid"


@dataclass(frozen=True)
class Street:
    name: str


@dataclass(frozen=True)
class OptionalFields:
    status: Status | None = None
    street: Street | None = None
    when: datetime | None = None
    ref: UUID | datetime | None = None


@pytest.mark.parametrize(
    ("payload", "error", "match"),
    [
        (b'{"status":"refunded"}', ValueError, "refunded"),
        (b'{"street":{"name":"s","country":"BR"}}', TypeError, "country"),
        (b'{"when":"garbage"}', ValueError, "garbage"),
        (b'{"ref":"garbage"}', ValueError, "garbage"),
    ],
)
def test_optional_or_legacy_union_value_that_does_not_decode_raises(
    payload: bytes, error: type[Exception], match: str
) -> None:
    with pytest.raises(error, match=match):
        JsonEventSerializer().deserialize(payload, _fqcn(OptionalFields))


def test_optional_fields_still_round_trip() -> None:
    original = OptionalFields(
        status=Status.PAID,
        street=Street("s"),
        when=datetime(2024, 1, 1, tzinfo=UTC),
        ref=UUID(int=3),
    )

    assert _round_trip(original) == original
    assert _round_trip(OptionalFields()) == OptionalFields()


# ---------------------------------------------------------------------------
# Values that used to publish but could never be decoded
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Shipment:
    due: date
    maybe: date | None = None
    by_day: dict[date, int] | None = None


def test_date_field_holding_a_datetime_decodes_as_that_datetime() -> None:
    at = datetime(2024, 1, 1, 10, 30, tzinfo=UTC)
    original = Shipment(due=at, maybe=at, by_day={at: 1, date(2024, 1, 2): 2})

    restored = _round_trip(original)

    assert restored == original
    assert type(restored.due) is datetime
    assert type(restored.maybe) is datetime
    assert sorted(type(k).__name__ for k in restored.by_day) == ["date", "datetime"]


class Planet(Enum):
    EARTH = (5.97e24, 6.37e6)
    MARS = (6.42e23, 3.39e6)


class Rate(Enum):
    LOW = Decimal("0.05")
    HIGH = Decimal("0.20")


@dataclass(frozen=True)
class Landing:
    planet: Planet
    rate: Rate


def test_enum_with_non_json_values_round_trips_with_unchanged_wire() -> None:
    original = Landing(planet=Planet.MARS, rate=Rate.HIGH)
    serializer = JsonEventSerializer()

    wire = serializer.serialize(original)

    assert wire == b'{"planet":[6.42e+23,3390000.0],"rate":"0.20"}'
    restored = _round_trip(original)
    assert restored == original
    assert restored.planet is Planet.MARS
    assert restored.rate is Rate.HIGH


def test_enum_value_naming_no_member_still_raises() -> None:
    with pytest.raises(ValueError, match="Planet"):
        JsonEventSerializer().deserialize(b'{"planet":[1,2],"rate":"0.05"}', _fqcn(Landing))


class DerivedAttribute:
    def __init__(self, order_id: str) -> None:
        self.order_id = order_id
        self._created = "fixed"


class DroppedParameter:
    def __init__(self, order_id: str, note: str) -> None:
        self.order_id = order_id


@pytest.mark.parametrize(
    ("event", "match"),
    [(DerivedAttribute("o-1"), "_created"), (DroppedParameter("o-1", "n"), "note")],
)
def test_non_dataclass_event_its_constructor_cannot_rebuild_fails_at_serialize(
    event: Any, match: str
) -> None:
    with pytest.raises(TypeError, match=match):
        JsonEventSerializer().serialize(event)


# ---------------------------------------------------------------------------
# event_type must name a class
# ---------------------------------------------------------------------------


recorded_calls: list[dict[str, Any]] = []


def recording_function(**kwargs: Any) -> None:
    recorded_calls.append(kwargs)


@pytest.mark.parametrize(
    "event_type", [f"{__name__}.recording_function", "os.getcwd", "subprocess.check_output"]
)
def test_unrestricted_deserialize_refuses_an_event_type_that_is_not_a_class(
    event_type: str,
) -> None:
    recorded_calls.clear()

    with pytest.warns(RuntimeWarning), pytest.raises(TypeError, match="not a class"):
        JsonEventSerializer().deserialize(b'{"args":["echo","ran"]}', event_type)

    assert recorded_calls == []


# ---------------------------------------------------------------------------
# Decode never changes a value that does not match its annotation
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Mismatched:
    n: int = 0
    pair: tuple[int, int] = (0, 0)
    xs: list[int] | list[str] = field(default_factory=list)


@pytest.mark.parametrize(
    "event",
    [
        Mismatched(n=1.5),  # type: ignore[arg-type]
        Mismatched(pair=(1, 2, 3)),  # type: ignore[arg-type]
        Mismatched(xs=["1", "2"]),
        Mismatched(xs=["a"]),
        Mismatched(xs=[1, 2]),
    ],
)
def test_decode_keeps_values_that_do_not_match_their_annotation(event: Mismatched) -> None:
    restored = _round_trip(event)

    assert restored == event
    assert [type(v) for v in restored.xs] == [type(v) for v in event.xs]


def test_same_class_union_members_are_told_apart_by_their_elements() -> None:
    serializer = JsonEventSerializer()

    assert b'"xs":{"__modulith_union_type__":"list[int]"' in serializer.serialize(
        Mismatched(xs=[1, 2])
    )
    assert b'"xs":{"__modulith_union_type__":"list[str]"' in serializer.serialize(
        Mismatched(xs=["1", "2"])
    )


def test_stored_row_tagged_with_the_wrong_same_class_member_decodes_unchanged() -> None:
    stored = b'{"xs":{"__modulith_union_type__":"list[int]","value":["1","a"]}}'

    restored = JsonEventSerializer().deserialize(stored, _fqcn(Mismatched))

    assert restored.xs == ["1", "a"]


def test_tuple_item_past_its_declared_arity_is_sent_and_kept_in_its_json_form() -> None:
    serializer = JsonEventSerializer()

    wire = serializer.serialize(Mismatched(pair=(1, 2, datetime(2024, 1, 1))))  # type: ignore[arg-type]

    assert b'"pair":[1,2,"2024-01-01T00:00:00"]' in wire
    assert serializer.deserialize(wire, _fqcn(Mismatched)).pair == (1, 2, "2024-01-01T00:00:00")


@dataclass(frozen=True)
class LegacyUnions:
    stamp: int | datetime
    label: int | str


def test_untagged_union_row_decodes_as_the_member_its_value_matches() -> None:
    stored = b'{"label":"7","stamp":"2024-01-01T00:00:00+00:00"}'

    restored = JsonEventSerializer().deserialize(stored, _fqcn(LegacyUnions))

    assert restored == LegacyUnions(stamp=datetime(2024, 1, 1, tzinfo=UTC), label="7")


@dataclass(frozen=True)
class NumberKeyed:
    by_int: dict[int, str]
    by_float: dict[float, str]
    int_or_str: dict[int | str, str]
    str_or_int: dict[int | str, str]


def test_number_dict_keys_still_decode_from_their_json_strings() -> None:
    original = NumberKeyed(
        by_int={1: "a"}, by_float={1.5: "b"}, int_or_str={2: "int"}, str_or_int={"x": "str"}
    )

    restored = _round_trip(original)

    assert restored == original
    assert [type(k) for k in restored.int_or_str] == [int]
    assert [type(k) for k in restored.str_or_int] == [str]
