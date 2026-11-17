"""Round-trip guarantees of the JSON event serializer for annotation shapes
beyond the basic field types: a value decodes back equal to what was
published, or, for a shape that did not round-trip on modulith 0.13.2, it is
still sent with 0.13.2's bytes and decodes to the documented form.
"""

from __future__ import annotations

import abc
import collections.abc
import contextlib
import functools
import gc
import json
import logging
import math
import os
import subprocess
import sys
import types
import typing
import weakref
from collections import Counter, OrderedDict, defaultdict
from collections.abc import (
    Callable,
    Collection,
    Iterable,
    Mapping,
    MutableMapping,
    MutableSequence,
    MutableSet,
    Sequence,
)
from collections.abc import Set as AbstractSet
from dataclasses import InitVar, dataclass, field, make_dataclass
from datetime import UTC, date, datetime
from decimal import Decimal
from enum import Enum, StrEnum
from pathlib import Path
from typing import (  # noqa: UP035
    Any,
    DefaultDict,
    Generic,
    NamedTuple,
    Protocol,
    TypedDict,
    TypeVar,
)
from uuid import UUID

import pytest

from modulith import event, serializers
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


@dataclass(frozen=True)
class MixedKeys:
    by: dict[Any, int]


@dataclass(frozen=True)
class HoldsMixedKeys:
    inner: MixedKeys


@dataclass(frozen=True)
class AnythingGoes:
    anything: Any


@dataclass
class Seeded:
    name: str
    seed: InitVar[int]


@dataclass
class HoldsSeeded:
    inner: Seeded


@pytest.mark.parametrize(
    ("event", "nearest"),
    [
        (MixedKeys({1: 1, "a": 2}), "by"),
        (HoldsMixedKeys(MixedKeys({1: 1, "a": 2})), "by"),
        (AnythingGoes({"k": {None: 1, "a": 2}}), "k"),
        (DerivedAttribute("o-1"), "_created"),
        (DroppedParameter("o-1", "n"), "note"),
        (Seeded("n", seed=1), "seed"),
        (HoldsSeeded(Seeded("n", seed=1)), "seed"),
    ],
    ids=[
        "unsortable-keys",
        "unsortable-nested",
        "unsortable-under-any",
        "extra-attribute",
        "missing-parameter",
        "initvar",
        "initvar-nested",
    ],
)
def test_a_refusal_names_the_event_type_and_the_nearest_field(event: Any, nearest: str) -> None:
    with pytest.raises(TypeError) as excinfo:
        JsonEventSerializer().serialize(event)

    assert f" in field {nearest!r} of {_fqcn(type(event))}: " in str(excinfo.value)


def test_a_dict_under_any_writes_a_rich_key_as_its_string_at_the_top_too() -> None:
    key = UUID(int=1)

    assert _round_trip(AnythingGoes({key: 1})).anything == {str(key): 1}
    assert _round_trip(AnythingGoes({"k": {key: 1}})).anything == {"k": {str(key): 1}}


class Opaque:
    __slots__ = ()


def test_an_event_with_no_attributes_to_read_is_refused_by_its_full_name() -> None:
    with pytest.raises(
        TypeError, match=rf"^cannot serialize {_fqcn(Opaque)}: it is not a dataclass"
    ):
        JsonEventSerializer().serialize(Opaque())


@dataclass(frozen=True)
class BareKeyed:
    by: dict  # type: ignore[type-arg]


@dataclass(frozen=True)
class EitherKeyed:
    by: dict[UUID | str, int]


class Tint(Enum):
    RED = "red"


class Ordinal(Enum):
    ONE = 1


_ID = UUID(int=1)


@pytest.mark.parametrize(
    ("event", "nearest"),
    [
        (AnythingGoes({_ID: 1, str(_ID): 2}), "anything"),
        (AnythingGoes({Tint.RED: 1, "red": 2}), "anything"),
        (AnythingGoes({Decimal("1.5"): 1, "1.5": 2}), "anything"),
        (AnythingGoes({"k": {_ID: 1, str(_ID): 2}}), "k"),
        (MixedKeys({Ordinal.ONE: 1, 1: 2}), "by"),
        (BareKeyed({date(2024, 5, 6): 1, "2024-05-06": 2}), "by"),
        (EitherKeyed({_ID: 1, str(_ID): 2}), "by"),
        (StrTyped(name={_ID: 1, str(_ID): 2}), "name"),  # type: ignore[arg-type]
    ],
    ids=[
        "uuid-under-any",
        "enum-under-any",
        "decimal-under-any",
        "nested-under-any",
        "any-keyed",
        "bare-dict",
        "union-keyed",
        "class-typed",
    ],
)
def test_two_dict_keys_written_as_one_fail_at_serialize(event: Any, nearest: str) -> None:
    with pytest.raises(TypeError, match="so one entry would be lost") as excinfo:
        JsonEventSerializer().serialize(event)

    assert f" in field {nearest!r} of {_fqcn(type(event))}: " in str(excinfo.value)


@dataclass(frozen=True)
class FloatKeyed:
    by: dict[float, int] = field(default_factory=dict)
    mapped: Mapping[float, int] = field(default_factory=dict)


def _two_nans() -> dict[float, int]:
    """Two NaN keys: NaN equals no float, itself included, so a dict keeps both."""
    return {float("nan"): 1, float("nan"): 2}


@pytest.mark.parametrize(
    ("event", "nearest"),
    [
        (AnythingGoes(_two_nans()), "anything"),
        (AnythingGoes({"k": _two_nans()}), "k"),
        (BareKeyed(_two_nans()), "by"),
        (FloatKeyed(by=_two_nans()), "by"),
        (FloatKeyed(mapped=_two_nans()), "mapped"),
    ],
    ids=["under-any", "nested-under-any", "bare-dict", "float-keyed", "mapping"],
)
def test_two_nan_dict_keys_json_writes_as_one_fail_at_serialize(event: Any, nearest: str) -> None:
    with pytest.raises(TypeError, match="so one entry would be lost") as excinfo:
        JsonEventSerializer().serialize(event)

    assert f" in field {nearest!r} of {_fqcn(type(event))}: " in str(excinfo.value)


def test_float_keys_json_writes_apart_still_round_trip() -> None:
    restored = _round_trip(FloatKeyed(by={math.inf: 1, -math.inf: 2, -0.0: 3, math.nan: 4}))

    assert sorted(restored.by.values()) == [1, 2, 3, 4]
    assert {math.inf, -math.inf, -0.0} <= restored.by.keys()
    assert math.copysign(1.0, next(k for k, v in restored.by.items() if v == 3)) == -1.0
    assert math.isnan(next(k for k, v in restored.by.items() if v == 4))


@dataclass(frozen=True)
class ParsedKeys:
    ints: dict[int, str] = field(default_factory=dict)
    maybe_ints: dict[int | None, str] = field(default_factory=dict)
    floats: dict[float, str] = field(default_factory=dict)
    decimals: dict[Decimal, str] = field(default_factory=dict)
    ids: dict[UUID, str] = field(default_factory=dict)
    either: dict[int | str, str] = field(default_factory=dict)


@pytest.mark.parametrize(
    ("name", "keys"),
    [
        ("ints", {"07": "a", "7": "b"}),
        ("maybe_ints", {"07": "a", "7": "b"}),
        ("floats", {"1.0": "a", "1": "b"}),
        ("decimals", {"1.0": "a", "1": "b"}),
        ("ids", {str(_ID): "a", _ID.hex: "b"}),
        ("either", {"01": "a", "1": "b"}),
    ],
)
def test_two_dict_keys_decoded_as_one_fail_at_serialize_and_at_decode(
    name: str, keys: dict[str, str]
) -> None:
    with pytest.raises(TypeError, match="would decode both as") as excinfo:
        JsonEventSerializer().serialize(ParsedKeys(**{name: keys}))  # type: ignore[arg-type]
    assert f" in field {name!r} of {_fqcn(ParsedKeys)}: " in str(excinfo.value)

    stored = json.dumps({name: keys}).encode()  # as modulith 0.13.2 wrote it
    with pytest.raises(ValueError, match="both decode as"):
        JsonEventSerializer(allowed_event_types=[ParsedKeys]).deserialize(stored, _fqcn(ParsedKeys))


@dataclass(frozen=True)
class AbstractParsedKeys:
    mapping: Mapping[int, str] = field(default_factory=dict)
    mutable: MutableMapping[int, str] = field(default_factory=dict)
    default: defaultdict[int, str] = field(default_factory=lambda: defaultdict(str))
    ordered: OrderedDict[int, str] = field(default_factory=OrderedDict)
    ids: Mapping[UUID, str] = field(default_factory=dict)
    nested: Sequence[dict[int, str]] = field(default_factory=list)
    inner: dict[str, Mapping[int, str]] = field(default_factory=dict)
    either: Sequence[dict[int, str] | int] = field(default_factory=list)
    listed: Sequence[list[dict[int, str]] | int] = field(default_factory=list)


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("mapping", {"07": "a", "7": "b"}),
        ("mutable", {"07": "a", "7": "b"}),
        ("default", {"07": "a", "7": "b"}),
        ("ordered", {"07": "a", "7": "b"}),
        ("ids", {str(_ID): "a", _ID.hex: "b"}),
        ("nested", [{"07": "a", "7": "b"}]),
        ("inner", {"k": {"07": "a", "7": "b"}}),
        ("either", [{"07": "a", "7": "b"}]),
        ("listed", [[{"07": "a", "7": "b"}]]),
    ],
)
def test_two_keys_an_abstract_collection_decodes_as_one_fail_at_serialize_but_stored_keep_both(
    name: str, value: Any, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    """0.13.2 delivered a stored abstract collection as its parsed JSON, both entries
    kept, also in a union whose other members reject the dict, where the row
    dead-lettered with their TypeError."""
    with pytest.raises(TypeError, match="would decode both as"):
        JsonEventSerializer().serialize(AbstractParsedKeys(**{name: value}))
    monkeypatch.setattr(serializers, "_kept_json_warned", set())
    stored = json.dumps({name: value}).encode()  # as modulith 0.13.2 wrote it

    with caplog.at_level(logging.WARNING, logger="modulith.serializers"):
        restored = JsonEventSerializer(allowed_event_types=[AbstractParsedKeys]).deserialize(
            stored, _fqcn(AbstractParsedKeys)
        )

    assert getattr(restored, name) == value
    assert "did not decode by its annotations" in caplog.text


@dataclass(frozen=True)
class Slot:
    a: int


class SlotTable(TypedDict):
    m: dict[int, int]


@dataclass(frozen=True)
class ClassNamedParsedKeys:
    mapping: Mapping[int, Slot] = field(default_factory=dict)
    either: Mapping[int, Slot | int] = field(default_factory=dict)
    nested: Sequence[dict[int, Slot]] = field(default_factory=list)
    typed: SlotTable = field(default_factory=lambda: SlotTable(m={}))


@pytest.mark.parametrize(
    ("name", "value", "stored", "nearest"),
    [
        ("mapping", {"+7": Slot(1), "7": Slot(2)}, {"+7": {"a": 1}, "7": {"a": 2}}, "mapping"),
        ("either", {"+7": Slot(1), "7": 2}, {"+7": {"a": 1}, "7": 2}, "either"),
        ("nested", [{"+7": Slot(1), "7": Slot(2)}], [{"+7": {"a": 1}, "7": {"a": 2}}], "nested"),
        ("typed", {"m": {"+7": 1, "7": 2}}, {"m": {"+7": 1, "7": 2}}, "m"),
    ],
)
def test_two_keys_a_class_named_collection_or_typeddict_reads_as_one_fail_at_serialize(
    name: str,
    value: Any,
    stored: Any,
    nearest: str,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Their decode reads the keys by the key type, as a Mapping[int, int]'s does,
    and keeps a stored row's parsed JSON, both entries, when two read as one."""
    with pytest.raises(TypeError, match="would decode both as 7") as excinfo:
        JsonEventSerializer().serialize(ClassNamedParsedKeys(**{name: value}))
    assert f" in field {nearest!r} of {_fqcn(ClassNamedParsedKeys)}: " in str(excinfo.value)
    monkeypatch.setattr(serializers, "_kept_json_warned", set())

    with caplog.at_level(logging.WARNING, logger="modulith.serializers"):
        restored = JsonEventSerializer(allowed_event_types=[ClassNamedParsedKeys]).deserialize(
            json.dumps({name: stored}).encode(), _fqcn(ClassNamedParsedKeys)
        )

    assert getattr(restored, name) == stored
    assert "_MergedKeys" in caplog.text


@pytest.mark.parametrize(
    ("event_type", "name", "value", "stored", "delivered"),
    [
        (ParsedKeys, "ints", {"07": "a", "7": "b"}, {"07": "a", "7": "b"}, False),
        (AbstractParsedKeys, "mapping", {"07": "a", "7": "b"}, {"07": "a", "7": "b"}, True),
        (
            ClassNamedParsedKeys,
            "mapping",
            {"+7": Slot(1), "7": Slot(2)},
            {"+7": {"a": 1}, "7": {"a": 2}},
            True,
        ),
        (ClassNamedParsedKeys, "typed", {"m": {"+7": 1, "7": 2}}, {"m": {"+7": 1, "7": 2}}, True),
    ],
    ids=["dict", "mapping", "class-named-mapping", "typeddict"],
)
def test_refusing_two_keys_read_as_one_says_what_a_consumer_does_with_them(
    event_type: type, name: str, value: Any, stored: Any, delivered: bool
) -> None:
    """In an abstract collection or a TypedDict a consumer keeps both entries, as
    parsed JSON, so "one entry would be lost" was false there."""
    with pytest.raises(TypeError) as excinfo:
        JsonEventSerializer().serialize(event_type(**{name: value}))
    consumer = JsonEventSerializer(allowed_event_types=[event_type])
    row = json.dumps({name: stored}).encode()  # as modulith 0.13.2 wrote it

    if delivered:
        assert "and so deliver it undecoded, as parsed JSON" in str(excinfo.value)
        assert getattr(consumer.deserialize(row, _fqcn(event_type)), name) == stored
    else:
        assert "unable to keep both entries, refuse the event" in str(excinfo.value)
        with pytest.raises(ValueError, match="both decode as"):
            consumer.deserialize(row, _fqcn(event_type))


class PlainTable:
    m: dict[int, int]


@dataclass(frozen=True)
class IntTable:
    m: dict[int, int]


@dataclass(frozen=True)
class UnreadKeys:
    anything: Any = None
    plain: PlainTable | None = None
    either: Sequence[dict[int, Slot] | dict[str, Slot]] = field(default_factory=list)


@pytest.mark.parametrize(
    ("event", "keys_of"),
    [
        (
            UnreadKeys(anything=IntTable(m={"+7": 1, "7": 2})),  # type: ignore[dict-item]
            lambda restored: restored.anything["m"],
        ),
        (
            UnreadKeys(plain={"m": {"+7": 1, "7": 2}}),  # type: ignore[arg-type]
            lambda restored: restored.plain["m"],
        ),
        (
            UnreadKeys(either=[{"+7": Slot(1), "7": Slot(2)}]),
            lambda restored: restored.either[0],
        ),
    ],
    ids=["dataclass-under-any", "dict-under-a-plain-class", "a-str-keyed-member-takes-it"],
)
def test_two_keys_no_consumer_reads_by_the_key_type_are_still_sent(
    event: UnreadKeys, keys_of: Callable[[Any], dict[str, Any]]
) -> None:
    """Decode hands these over as parsed JSON, or by a member that keeps the
    string keys, so both entries arrive."""
    serializer = JsonEventSerializer(allowed_event_types=[UnreadKeys])

    restored = serializer.deserialize(serializer.serialize(event), _fqcn(UnreadKeys))

    assert set(keys_of(restored)) == {"+7", "7"}


# ---------------------------------------------------------------------------
# Without an allowlist, event_type must name a class outside the standard
# library
# ---------------------------------------------------------------------------


recorded_calls: list[dict[str, Any]] = []


def recording_function(**kwargs: Any) -> None:
    recorded_calls.append(kwargs)


@pytest.mark.parametrize("event_type", [f"{__name__}.recording_function"])
def test_unrestricted_deserialize_refuses_an_event_type_that_is_not_a_class(
    event_type: str,
) -> None:
    recorded_calls.clear()

    with pytest.warns(RuntimeWarning), pytest.raises(TypeError, match="not a class"):
        JsonEventSerializer().deserialize(b'{"args":["echo","ran"]}', event_type)

    assert recorded_calls == []


@pytest.mark.parametrize(
    "event_type",
    ["os.getcwd", "subprocess.check_output", "subprocess.Popen", "io.FileIO", "this.Nope"],
)
def test_unrestricted_deserialize_refuses_the_standard_library_before_importing(
    event_type: str, tmp_path: Path
) -> None:
    victim = tmp_path / "victim.txt"
    victim.write_text("kept")
    payload = json.dumps(
        {"args": ["touch", str(tmp_path / "ran")], "file": str(victim), "mode": "w"}
    )
    imported_this = "this" in sys.modules

    with pytest.warns(RuntimeWarning), pytest.raises(TypeError, match="standard library"):
        JsonEventSerializer().deserialize(payload.encode(), event_type)

    assert victim.read_text() == "kept"
    assert not (tmp_path / "ran").exists()
    assert ("this" in sys.modules) == imported_this


ReexportedPopen = subprocess.Popen


def test_unrestricted_deserialize_refuses_a_standard_library_class_another_module_reexports(
    tmp_path: Path,
) -> None:
    payload = json.dumps({"args": ["touch", str(tmp_path / "ran")]})

    with pytest.warns(RuntimeWarning), pytest.raises(TypeError, match="standard library"):
        JsonEventSerializer().deserialize(payload.encode(), f"{__name__}.ReexportedPopen")

    assert not (tmp_path / "ran").exists()


@event
class PlainRecorded:
    def __init__(self, n: int) -> None:
        self.n = n


def test_unrestricted_deserialize_still_builds_a_plain_class_event() -> None:
    with pytest.warns(RuntimeWarning):
        decoded = JsonEventSerializer().deserialize(b'{"n":"3"}', _fqcn(PlainRecorded))

    assert type(decoded) is PlainRecorded
    assert decoded.n == 3


class AppFileHandler(logging.FileHandler):
    pass


def test_unrestricted_deserialize_refuses_a_class_that_is_no_event_before_building_it(
    tmp_path: Path,
) -> None:
    victim = tmp_path / "victim.txt"
    victim.write_text("kept")
    payload = json.dumps({"filename": str(victim), "mode": "w"})

    with (
        pytest.warns(RuntimeWarning),
        pytest.raises(TypeError, match="neither a dataclass nor marked @event"),
    ):
        JsonEventSerializer().deserialize(payload.encode(), _fqcn(AppFileHandler))

    assert victim.read_text() == "kept"


@dataclass
class DataBase:
    path: str


class TruncatingChild(DataBase):
    def __init__(self, path: str) -> None:
        Path(path).write_text("")
        super().__init__(path)


class UndecoratedChild(DataBase):
    pass


@pytest.mark.parametrize("cls", [TruncatingChild, UndecoratedChild], ids=["own-init", "no-init"])
def test_unrestricted_deserialize_builds_a_dataclass_only_when_dataclass_processed_it(
    cls: type, tmp_path: Path
) -> None:
    """A subclass the decorator did not process can add construction code without
    an __init__ (a __post_init__, a __setattr__), so it is no dataclass here."""
    victim = tmp_path / "victim.txt"
    victim.write_text("kept")
    payload = json.dumps({"path": str(victim)})

    with (
        pytest.warns(RuntimeWarning),
        pytest.raises(TypeError, match="neither a dataclass nor marked @event"),
    ):
        JsonEventSerializer().deserialize(payload.encode(), _fqcn(cls))

    assert victim.read_text() == "kept"


@event
@dataclass
class MarkedBase:
    path: str


class UndecoratedMarkedChild(MarkedBase):
    pass


def test_unrestricted_deserialize_builds_an_undecorated_subclass_of_an_event() -> None:
    with pytest.warns(RuntimeWarning):
        decoded = JsonEventSerializer().deserialize(b'{"path":"p"}', _fqcn(UndecoratedMarkedChild))

    assert type(decoded) is UndecoratedMarkedChild
    assert decoded.path == "p"


_meta_lookups: list[str] = []


class _RecordingMeta(type):
    def __getattribute__(cls, name: str) -> Any:
        _meta_lookups.append(name)
        return type.__getattribute__(cls, name)

    def __getattr__(cls, name: str) -> Any:
        if name == "__dataclass_fields__":
            return {}
        raise AttributeError(name)


class MetaclassClaimsFields(metaclass=_RecordingMeta):
    def __init__(self, **kwargs: Any) -> None:
        raise AssertionError("built")

    class Nested:
        pass


@pytest.mark.parametrize(
    "cls", [MetaclassClaimsFields, MetaclassClaimsFields.Nested], ids=["itself", "nested-in-it"]
)
def test_unrestricted_deserialize_runs_no_class_code_before_refusing_a_class(cls: type) -> None:
    event_type = _fqcn(cls)
    _meta_lookups.clear()

    with (
        pytest.warns(RuntimeWarning),
        pytest.raises(TypeError, match="neither a dataclass nor marked @event"),
    ):
        JsonEventSerializer().deserialize(b"{}", event_type)

    assert _meta_lookups == []


class MetaRecordedChild(DataBase, metaclass=_RecordingMeta):
    pass


class PlainCircle(Circle):
    pass


@dataclass
class HoldsData:
    item: DataBase | None = None
    shape: Shape | None = None
    marked: MarkedBase | None = None


@pytest.mark.parametrize(
    ("name", "cls"),
    [
        ("item", TruncatingChild),
        ("item", UndecoratedChild),
        ("item", MetaRecordedChild),
        ("shape", PlainCircle),
    ],
    ids=["own-init", "no-init", "metaclass", "under-a-plain-base"],
)
def test_a_nested_subclass_tag_builds_no_class_the_event_type_gate_refuses(
    name: str, cls: type, tmp_path: Path
) -> None:
    """The allowlist names the event types only: a nested tag can name any imported
    subclass of a field's class, so it passes the same gate as an unlisted event type."""
    victim = tmp_path / "victim.txt"
    victim.write_text("kept")
    value = {"path": str(victim)} if name == "item" else {"r": "1"}
    stored = json.dumps({name: {"__modulith_union_type__": _fqcn(cls), "value": value}})
    _meta_lookups.clear()

    with pytest.raises(TypeError, match="neither a dataclass nor marked @event"):
        JsonEventSerializer(allowed_event_types=[HoldsData]).deserialize(
            stored.encode(), _fqcn(HoldsData)
        )

    assert victim.read_text() == "kept"
    assert _meta_lookups == []


@dataclass
class HoldsDataNamingNoSubclass:
    item: DataBase | None = None


def test_reading_ahead_the_subclasses_a_tag_can_build_runs_none_the_gate_refuses() -> None:
    """Decode reads the hints of each subclass a nested tag can build before it
    starts, as the tag lookup does, running no code of a subclass the event type gate
    refuses (a metaclass's here), also for an event that names none of them."""
    _meta_lookups.clear()

    decoded = JsonEventSerializer(allowed_event_types=[HoldsDataNamingNoSubclass]).deserialize(
        b'{"item":null}', _fqcn(HoldsDataNamingNoSubclass)
    )

    assert decoded == HoldsDataNamingNoSubclass()
    assert _meta_lookups == []


def test_a_nested_subclass_no_consumer_would_build_fails_at_serialize() -> None:
    with pytest.raises(TypeError, match="decorate it @dataclass") as excinfo:
        JsonEventSerializer().serialize(HoldsData(item=UndecoratedChild("p")))

    assert f" in field 'item' of {_fqcn(HoldsData)}: " in str(excinfo.value)


class HoldsDataTyped(TypedDict):
    item: DataBase


@dataclass
class HoldsDataInCollections:
    items: Sequence[DataBase] = field(default_factory=list)
    by_key: Mapping[str, DataBase] = field(default_factory=dict)
    either: Sequence[DataBase | int] = field(default_factory=list)
    typed: HoldsDataTyped | None = None


@pytest.mark.parametrize(
    ("name", "value", "nearest"),
    [
        ("items", [UndecoratedChild("p")], "items"),
        ("by_key", {"k": UndecoratedChild("p")}, "by_key"),
        ("either", [UndecoratedChild("p")], "either"),
        ("typed", {"item": UndecoratedChild("p")}, "item"),
    ],
    ids=["sequence", "mapping", "sequence-of-union", "typeddict"],
)
def test_a_nested_subclass_no_consumer_would_build_fails_at_serialize_in_every_container(
    name: str, value: Any, nearest: str
) -> None:
    """Decode keeps such a value's parsed JSON there, so it would hand the listener
    the internal tag wrapper instead of the value."""
    with pytest.raises(TypeError, match="decorate it @dataclass") as excinfo:
        JsonEventSerializer().serialize(HoldsDataInCollections(**{name: value}))

    assert f" in field {nearest!r} of {_fqcn(HoldsDataInCollections)}: " in str(excinfo.value)


def test_a_subclass_decode_would_not_build_goes_untagged_under_a_plain_base_as_in_0_13_2() -> None:
    wire = JsonEventSerializer().serialize(HoldsData(shape=PlainCircle(Decimal("1"))))

    assert json.loads(wire)["shape"] == {"r": "1"}
    assert _round_trip(HoldsData(shape=PlainCircle(Decimal("1")))).shape == {"r": "1"}


def test_a_nested_undecorated_subclass_of_an_event_still_round_trips() -> None:
    restored = _round_trip(HoldsData(marked=UndecoratedMarkedChild("p")))

    assert type(restored.marked) is UndecoratedMarkedChild
    assert restored.marked.path == "p"


class UnmarkedPlain:
    def __init__(self, n: int) -> None:
        self.n = n


def test_an_allowlisted_plain_class_needs_no_event_marker() -> None:
    serializer = JsonEventSerializer(allowed_event_types=[UnmarkedPlain])

    decoded = serializer.deserialize(b'{"n":"3"}', _fqcn(UnmarkedPlain))

    assert type(decoded) is UnmarkedPlain
    assert decoded.n == 3


def test_an_app_package_named_like_a_standard_library_module_is_told_to_use_the_allowlist() -> None:
    with (
        pytest.warns(RuntimeWarning),
        pytest.raises(
            TypeError,
            match="named like a standard-library module, which must be listed in "
            r"allowed_event_types=\[\.\.\.\]",
        ),
    ):
        JsonEventSerializer().deserialize(b"{}", "sched.events.Booked")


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


# ---------------------------------------------------------------------------
# Scalars decode as in modulith 0.13.2: a string parses under int, float and
# bool, and a Decimal published into a number field decodes as that number
# ---------------------------------------------------------------------------


class Grade(Enum):
    LOW = 1
    HIGH = 2


@dataclass(frozen=True)
class Numbers:
    n: int = 0
    x: float = 0.0
    flag: bool = False
    grade: Grade = Grade.LOW
    maybe: int | None = None


@pytest.mark.parametrize(
    ("stored", "expected"),
    [
        (b'{"n":"7"}', Numbers(n=7)),
        (b'{"n":" 8 "}', Numbers(n=8)),
        (b'{"n":"5.00"}', Numbers(n=5)),
        (b'{"n":2.0}', Numbers(n=2)),
        (b'{"x":"1.5"}', Numbers(x=1.5)),
        (b'{"x":"7"}', Numbers(x=7.0)),
        (b'{"flag":"true"}', Numbers(flag=True)),
        (b'{"grade":"2"}', Numbers(grade=Grade.HIGH)),
        (b'{"maybe":"7"}', Numbers(maybe=7)),
        (b'{"maybe":"abc"}', Numbers(maybe="abc")),  # type: ignore[arg-type]
    ],
)
def test_stored_scalar_strings_decode_as_0_13_2_decoded_them(
    stored: bytes, expected: Numbers
) -> None:
    serializer = JsonEventSerializer(allowed_event_types=[Numbers])

    restored = serializer.deserialize(stored, _fqcn(Numbers))

    assert restored == expected
    assert [type(v) for v in vars(restored).values()] == [type(v) for v in vars(expected).values()]


def test_int_field_string_that_is_no_int_still_fails_to_decode() -> None:
    serializer = JsonEventSerializer(allowed_event_types=[Numbers])

    with pytest.raises(ValueError, match="'abc'"):
        serializer.deserialize(b'{"n":"abc"}', _fqcn(Numbers))


@pytest.mark.parametrize(
    ("event", "wire", "expected"),
    [
        (Numbers(x=Decimal("1.5")), b'"x":"1.5"', Numbers(x=1.5)),  # type: ignore[arg-type]
        (Numbers(n=Decimal("5")), b'"n":"5"', Numbers(n=5)),  # type: ignore[arg-type]
        (Numbers(n=Decimal("5.00")), b'"n":"5.00"', Numbers(n=5)),  # type: ignore[arg-type]
    ],
)
def test_decimal_in_a_number_field_decodes_as_that_number(
    event: Numbers, wire: bytes, expected: Numbers
) -> None:
    serializer = JsonEventSerializer(allowed_event_types=[Numbers])

    payload = serializer.serialize(event)
    restored = serializer.deserialize(payload, _fqcn(Numbers))

    assert wire in payload
    assert restored == expected
    assert (type(restored.n), type(restored.x)) == (int, float)


@pytest.mark.parametrize(
    "event",
    [
        Numbers(n=Decimal("1.5")),  # type: ignore[arg-type]
        Numbers(n="abc"),  # type: ignore[arg-type]
        Numbers(x="abc"),  # type: ignore[arg-type]
    ],
)
def test_number_field_value_no_consumer_could_decode_fails_at_serialize(event: Numbers) -> None:
    with pytest.raises(TypeError, match="no consumer could decode it"):
        JsonEventSerializer().serialize(event)


def test_optional_int_still_sends_a_string_it_cannot_parse_as_0_13_2_did() -> None:
    serializer = JsonEventSerializer(allowed_event_types=[Numbers])

    payload = serializer.serialize(Numbers(maybe="abc"))  # type: ignore[arg-type]

    assert b'"maybe":"abc"' in payload
    assert serializer.deserialize(payload, _fqcn(Numbers)).maybe == "abc"


@dataclass(frozen=True)
class LegacyScalarUnions:
    int_or_str: int | str = 0
    int_or_when: int | datetime = 0
    flag_or_int: bool | int = 0
    whole_or_part: int | float = 0
    tagged: int | str = 0


def test_union_row_parses_a_string_only_when_no_member_takes_it_unchanged() -> None:
    stored = (
        b'{"flag_or_int":"true","int_or_str":"7","int_or_when":"7","whole_or_part":1.5,'
        b'"tagged":{"__modulith_union_type__":"builtins.int","value":"5"}}'
    )
    serializer = JsonEventSerializer(allowed_event_types=[LegacyScalarUnions])

    restored = serializer.deserialize(stored, _fqcn(LegacyScalarUnions))

    assert vars(restored) == {
        "int_or_str": "7",
        "int_or_when": 7,
        "flag_or_int": True,
        "whole_or_part": 1.5,
        "tagged": 5,
    }
    assert [type(v) for v in vars(restored).values()] == [str, int, bool, float, int]


def test_row_0_13_2_tagged_with_the_first_same_class_member_decodes_as_the_one_it_fits() -> None:
    stored = b'{"xs":{"__modulith_union_type__":"list[int]","value":["1","2"]}}'
    serializer = JsonEventSerializer(allowed_event_types=[Mismatched])

    assert serializer.deserialize(stored, _fqcn(Mismatched)).xs == ["1", "2"]


# ---------------------------------------------------------------------------
# A None dict key, which json.dumps writes as "null"
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class OptionalKeys:
    by_maybe_int: dict[int | None, str] = field(default_factory=dict)
    by_maybe_str: dict[str | None, str] = field(default_factory=dict)


def test_none_key_of_an_optional_number_key_type_round_trips() -> None:
    original = OptionalKeys(by_maybe_int={None: "n"})

    restored = _round_trip(original)

    assert restored == original
    assert list(restored.by_maybe_int) == [None]


def test_none_key_of_an_optional_str_key_type_still_decodes_as_the_string_null() -> None:
    restored = _round_trip(OptionalKeys(by_maybe_str={None: "n"}))

    assert restored.by_maybe_str == {"null": "n"}


# ---------------------------------------------------------------------------
# More abstract collection hints, and values every consumer would reject
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class MoreCollections:
    iterable: Iterable[Decimal] = ()
    collection: Collection[Item] = ()
    by_default: DefaultDict[str, Decimal] = field(  # noqa: UP006
        default_factory=lambda: defaultdict(Decimal)
    )
    ordered: OrderedDict[str, Decimal] = field(default_factory=OrderedDict)


def test_iterable_collection_and_dict_subclass_hints_decode_by_element_type() -> None:
    original = MoreCollections(
        iterable=[Decimal("1")],
        collection=[Item("a", Decimal("2"))],
        by_default=defaultdict(Decimal, {"a": Decimal("1")}),
        ordered=OrderedDict(a=Decimal("3")),
    )

    wire = JsonEventSerializer().serialize(original)
    restored = _round_trip(original)

    assert wire == (
        b'{"by_default":{"a":"1"},"collection":[{"price":"2","sku":"a"}],'
        b'"iterable":["1"],"ordered":{"a":"3"}}'
    )
    assert restored == original
    assert [type(restored.iterable), type(next(iter(restored.iterable)))] == [list, Decimal]
    assert [type(i) for i in restored.collection] == [Item]
    assert type(restored.by_default["a"]) is Decimal
    assert type(restored.ordered["a"]) is Decimal


@dataclass(frozen=True)
class Declared:
    status: Status = Status.PAID
    item: Item = field(default_factory=lambda: Item("a", Decimal("1")))
    at: datetime = datetime(2024, 1, 1, tzinfo=UTC)


@pytest.mark.parametrize(
    "event",
    [
        Declared(status="refunded"),  # type: ignore[arg-type]
        Declared(item=Box(1)),  # type: ignore[arg-type]
        Declared(at="soon"),  # type: ignore[arg-type]
    ],
)
def test_value_its_declared_type_would_reject_fails_at_serialize(event: Declared) -> None:
    with pytest.raises(TypeError, match="no consumer could decode it"):
        JsonEventSerializer().serialize(event)


def test_a_refused_value_names_its_event_type_and_nearest_field() -> None:
    event = Declared(item=Item("a", "many"))  # type: ignore[arg-type]

    with pytest.raises(TypeError) as excinfo:
        JsonEventSerializer().serialize(event)

    assert type(excinfo.value) is TypeError
    assert f"str 'many' in field 'price' of {_fqcn(Declared)}: no consumer could decode it" in str(
        excinfo.value
    )


@pytest.mark.parametrize(
    ("event", "expected"),
    [
        (Declared(status="paid"), Declared(status=Status.PAID)),  # type: ignore[arg-type]
        (Declared(at=date(2024, 1, 1)), Declared(at=datetime(2024, 1, 1))),  # type: ignore[arg-type]
    ],
)
def test_value_its_declared_type_converts_is_sent_and_decodes_as_that_type(
    event: Declared, expected: Declared
) -> None:
    assert _round_trip(event) == expected


def test_value_a_consumer_would_reject_inside_an_abstract_collection_is_still_sent() -> None:
    wire = JsonEventSerializer().serialize(Basket(items=[Box(1)]))  # type: ignore[list-item]

    assert wire == b'{"items":[{"size":1}]}'


@dataclass(frozen=True)
class Statuses:
    statuses: Sequence[Status]
    codes: Sequence[int | Status] = ()


def test_an_unknown_enum_value_in_an_abstract_collection_of_enums_fails_like_in_a_list() -> None:
    stored = b'{"statuses":["paid","refunded"]}'

    with pytest.raises(ValueError, match="'refunded' is not a valid Status"):
        JsonEventSerializer(allowed_event_types=[Statuses]).deserialize(stored, _fqcn(Statuses))
    with pytest.raises(TypeError, match="no consumer could decode it"):
        JsonEventSerializer().serialize(Statuses(statuses=["refunded"]))  # type: ignore[list-item]


def test_an_untagged_union_item_is_sent_when_any_member_decodes_it() -> None:
    event = Statuses(statuses=[], codes=["paid"])  # type: ignore[list-item]

    assert _round_trip(event) == Statuses(statuses=[], codes=[Status.PAID])


# ---------------------------------------------------------------------------
# Field hints are cached only once every annotation resolves
# ---------------------------------------------------------------------------


def test_hints_of_a_self_referencing_class_go_with_the_class(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = types.ModuleType("self_ref_events")
    monkeypatch.setitem(sys.modules, "self_ref_events", module)
    freed = []
    for _ in range(3):  # a hot reload rebinds the module's name to a new class
        node = make_dataclass("Node", [("n", int), ("parent", "Node | None", field(default=None))])
        node.__module__ = "self_ref_events"
        module.Node = node  # type: ignore[attr-defined]
        JsonEventSerializer().serialize(node(1, node(2)))
        freed.append(weakref.ref(node))
    del node

    gc.collect()

    assert [ref() is None for ref in freed] == [True, True, False]


def test_a_subclass_does_not_take_its_bases_cached_hints() -> None:
    base = make_dataclass("Base", [("n", int)])
    child = make_dataclass("Child", [("when", datetime)], bases=(base,))

    serializers._event_hints(base)

    assert serializers._event_hints(child) == {"n": int, "when": datetime}


def test_annotation_that_did_not_resolve_resolves_once_its_name_exists(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = types.ModuleType("late_names")
    monkeypatch.setitem(sys.modules, "late_names", module)
    stamped = make_dataclass("Stamped", [("at", "Later")])
    stamped.__module__ = "late_names"
    module.Stamped = stamped  # type: ignore[attr-defined]
    serializer = JsonEventSerializer(allowed_event_types=["late_names.Stamped"])
    payload = b'{"at":"2024-01-01T00:00:00+00:00"}'

    before = serializer.deserialize(payload, "late_names.Stamped")
    module.Later = datetime  # type: ignore[attr-defined]
    after = serializer.deserialize(payload, "late_names.Stamped")

    assert before.at == "2024-01-01T00:00:00+00:00"
    assert after.at == datetime(2024, 1, 1, tzinfo=UTC)


# ---------------------------------------------------------------------------
# Hour 24, which Python 3.14 reads as the next midnight and earlier versions
# refuse, is no time of day on any version
# ---------------------------------------------------------------------------


_HOUR_24 = [
    "2024-05-06T24:00:00",
    "2024-05-06T24:00",
    "2024-05-06T24",
    "2024-05-06 24:00:00",
    "2024-05-06T24:00:00.000000+00:00",
    "2024-05-06T24:00:00Z",
    "20240506T240000",
    "2024-W19-1T24:00",
    "2024-W19-24:00",
    # Python 3.14 takes any one character as the separator, a newline included.
    "2024-05-06\n24:00",
    "20240506\n240000",
    "2024-W19-1\n24",
    "2024-05-06\r24:00",
    "2024-05-06\x0024:00",
    "2024-05-06\u202824:00",
]


@dataclass
class Moments:
    stamp: datetime = datetime(2024, 1, 1)
    at: datetime | None = None
    on: date | None = None
    many: list[datetime] = field(default_factory=list)
    by_time: dict[datetime, int] = field(default_factory=dict)
    by_either: dict[datetime | str, int] = field(default_factory=dict)


@pytest.mark.parametrize("text", _HOUR_24)
@pytest.mark.parametrize("name", ["stamp", "at", "on", "many", "by_time"])
def test_an_hour_24_string_decodes_on_no_python_version(name: str, text: str) -> None:
    value: Any = [text] if name == "many" else {text: 1} if name == "by_time" else text
    stored = json.dumps({name: value}).encode()

    with pytest.raises(ValueError):
        JsonEventSerializer(allowed_event_types=[Moments]).deserialize(stored, _fqcn(Moments))


@pytest.mark.parametrize("text", _HOUR_24)
def test_an_hour_24_string_fails_at_serialize_on_every_python_version(text: str) -> None:
    with pytest.raises(TypeError, match="no consumer could decode it as datetime"):
        JsonEventSerializer().serialize(Moments(stamp=text))  # type: ignore[arg-type]


@pytest.mark.parametrize("text", _HOUR_24)
def test_an_hour_24_key_of_a_datetime_or_str_keyed_dict_stays_its_string(text: str) -> None:
    restored = _round_trip(Moments(by_either={text: 1}))

    assert restored.by_either == {text: 1}


@pytest.mark.parametrize(
    "text",
    [
        "2024-05-24T00:00:00",
        "20240524T000000",
        "2024-W24-1T00:00",
        "2024-05-06T00:00:00+05:24",
        "2024-05-06T12:24",
        "2024-05-06T00:24",
        "2024-05-06\n00:00",
    ],
)
def test_a_24_outside_the_hour_still_decodes(text: str) -> None:
    stored = json.dumps({"stamp": text, "on": text}).encode()

    restored = JsonEventSerializer(allowed_event_types=[Moments]).deserialize(
        stored, _fqcn(Moments)
    )

    assert restored.stamp == restored.on == datetime.fromisoformat(text)


@dataclass
class _Line:
    sku: str
    qty: int
    price: float


@dataclass
class _Lines:
    seq: Sequence[_Line] = ()
    by_sku: Mapping[str, _Line] = field(default_factory=dict)
    listed: list[_Line] = field(default_factory=list)


@pytest.mark.parametrize("shape", ["seq", "by_sku", "listed"])
def test_a_collection_of_dataclasses_encodes_each_item_in_fewer_calls_than_0_13_2(
    shape: str,
) -> None:
    """In a Sequence or Mapping each item's fields are walked by annotation, so
    serialize can refuse what a consumer would reject. The walk made about 19
    Python calls per item, and such an event encoded at 1.4 to 1.7 times the
    time of 0.13.2, which made 11 or 12; a scalar field, and an item of its
    declared class, now cost no calls of their own."""
    lines = [_Line(f"s{i}", i, i * 1.5) for i in range(100)]
    ev = {
        "seq": _Lines(seq=lines),
        "by_sku": _Lines(by_sku={line.sku: line for line in lines}),
        "listed": _Lines(listed=lines),
    }[shape]
    calls = _calls_to_serialize(ev)

    assert calls < 11 * len(lines), calls


def _calls_to_serialize(ev: Any) -> int:
    """The Python calls one encode of ``ev`` makes once its annotations are cached."""
    ser = JsonEventSerializer()
    ser.serialize(ev)  # resolves and caches the annotations
    calls = 0

    def count(frame: types.FrameType, event: str, arg: object) -> None:
        nonlocal calls
        calls += event == "call"

    sys.setprofile(count)
    try:
        ser.serialize(ev)
    finally:
        sys.setprofile(None)
    return calls


class _Status(Enum):
    NEW = "new"
    PAID = "paid"


@dataclass
class _RichLine:
    sku: str
    qty: int
    price: Decimal
    status: _Status
    note: str | None = None


@dataclass
class _Shapes:
    rich: Sequence[_RichLine] = ()
    counts: Mapping[str, int] = field(default_factory=dict)
    ids: list[UUID] = field(default_factory=list)


@pytest.mark.parametrize(("shape", "per_item"), [("rich", 12), ("counts", 1), ("ids", 6)])
def test_rich_items_int_values_and_uuids_encode_in_fewer_calls_than_0_13_2(
    shape: str, per_item: int
) -> None:
    """0.13.2 made about 18 Python calls per item of a dataclass with a Decimal,
    Enum or Optional field in a Sequence, 2.4 per int in a Mapping and 7 to 9
    per UUID in a list. Walked by annotation, these encoded at 1.1 to 4.3 times
    its time; an item's fields now come from a plan kept on its class, and a
    value of its field's plain class goes straight to its JSON form."""
    ev = {
        "rich": _Shapes(rich=[_RichLine(f"s{i}", i, Decimal(i), _Status.PAID) for i in range(100)]),
        "counts": _Shapes(counts={f"k{i}": i for i in range(100)}),
        "ids": _Shapes(ids=[UUID(int=i) for i in range(100)]),
    }[shape]

    calls = _calls_to_serialize(ev)

    assert calls < per_item * 100, calls


@dataclass
class _Collections:
    mixed: Sequence[int | str] = ()
    maybe_lines: Sequence[_Line | None] = ()
    ids: Mapping[str, UUID] = field(default_factory=dict)
    prices: Mapping[str, Decimal] = field(default_factory=dict)
    maybe_counts: Mapping[str, int | None] = field(default_factory=dict)
    statuses: Mapping[str, _Status] = field(default_factory=dict)
    grid: Sequence[Sequence[int]] = ()
    dict_ids: dict[str, UUID] = field(default_factory=dict)
    dict_prices: dict[str, Decimal] = field(default_factory=dict)
    dict_statuses: dict[str, _Status] = field(default_factory=dict)


@pytest.mark.parametrize(
    ("shape", "per_item"),
    [
        ("mixed", 1),
        ("maybe_lines", 6),
        ("ids", 3),
        ("prices", 2),
        ("maybe_counts", 2),
        ("statuses", 5),
        ("grid", 1.2),
        ("dict_ids", 8),
        ("dict_prices", 7),
        ("dict_statuses", 10),
    ],
)
def test_items_of_the_class_their_annotation_names_encode_in_no_more_calls_than_0_13_2(
    shape: str, per_item: float
) -> None:
    """``per_item`` is the fewest Python calls per item 0.13.2 made on 3.11, 3.13
    and 3.14. Walked by annotation, each of these items cost more, up to 49 calls
    for an ``int | str`` in a Sequence, and such an event encoded at 1.1 to 32
    times 0.13.2's time; an item of the exact class its annotation names now
    skips the walk."""
    n = 100
    ev = {
        "mixed": _Collections(mixed=[i if i % 2 else f"s{i}" for i in range(n)]),
        "maybe_lines": _Collections(
            maybe_lines=[_Line(f"s{i}", i, i * 1.5) if i % 2 else None for i in range(n)]
        ),
        "ids": _Collections(ids={f"k{i}": UUID(int=i) for i in range(n)}),
        "prices": _Collections(prices={f"k{i}": Decimal(i) for i in range(n)}),
        "maybe_counts": _Collections(
            maybe_counts={f"k{i}": i if i % 2 else None for i in range(n)}
        ),
        "statuses": _Collections(statuses={f"k{i}": _Status.NEW for i in range(n)}),
        "grid": _Collections(grid=[list(range(10)) for _ in range(n // 10)]),
        "dict_ids": _Collections(dict_ids={f"k{i}": UUID(int=i) for i in range(n)}),
        "dict_prices": _Collections(dict_prices={f"k{i}": Decimal(i) for i in range(n)}),
        "dict_statuses": _Collections(dict_statuses={f"k{i}": _Status.NEW for i in range(n)}),
    }[shape]

    calls = _calls_to_serialize(ev) - _calls_to_serialize(_Collections())

    assert calls <= per_item * n, calls


class _StrStatus(StrEnum):
    NEW = "new"


class _UserId(UUID):
    pass


class _Row(TypedDict):
    a: int
    b: str


@dataclass
class _OtherClasses:
    floats: Sequence[float] = ()
    floats_list: list[float] = field(default_factory=list)
    float_map: Mapping[str, float] = field(default_factory=dict)
    float_dict: dict[str, float] = field(default_factory=dict)
    flags: Sequence[int] = ()
    flags_list: list[int] = field(default_factory=list)
    ids: Sequence[UUID] = ()
    names: Sequence[str] = ()
    days: Sequence[date] = ()
    pairs: Sequence[tuple[int, str]] = ()
    rows: Sequence[_Row] = ()
    anything: Sequence[Any] = ()


@pytest.mark.parametrize(
    ("shape", "per_item"),
    [
        ("floats", 1),
        ("floats_list", 6),
        ("float_map", 2),
        ("float_dict", 7),
        ("flags", 1),
        ("flags_list", 6),
        ("ids", 2),
        ("names", 1),
        ("days", 1),
        ("pairs", 4),
        ("rows", 6),
        ("anything", 2.2),
    ],
)
def test_items_of_another_class_than_their_annotation_encode_in_no_more_calls_than_0_13_2(
    shape: str, per_item: float
) -> None:
    """``per_item`` is the fewest Python calls per item 0.13.2 made on 3.11 to 3.14.
    An int in a float field, a bool in an int one, a UUID subclass, a str Enum
    member in a str field, a datetime in a date one, a fixed tuple, a TypedDict
    and an item under ``Any`` each took the full walk, 7 to 25 calls, and such an
    event encoded at 2 to 12 times 0.13.2's time; each now goes straight to what
    the walk returns for it."""
    n = 100
    ev = {
        "floats": _OtherClasses(floats=list(range(n))),
        "floats_list": _OtherClasses(floats_list=list(range(n))),
        "float_map": _OtherClasses(float_map={f"k{i}": i for i in range(n)}),
        "float_dict": _OtherClasses(float_dict={f"k{i}": i for i in range(n)}),
        "flags": _OtherClasses(flags=[True] * n),
        "flags_list": _OtherClasses(flags_list=[True] * n),
        "ids": _OtherClasses(ids=[_UserId(int=i) for i in range(n)]),
        "names": _OtherClasses(names=[_StrStatus.NEW] * n),
        "days": _OtherClasses(days=[datetime(2024, 1, 2, 3, 4, 5)] * n),
        "pairs": _OtherClasses(pairs=[(i, "a") for i in range(n)]),
        "rows": _OtherClasses(rows=[{"a": i, "b": "x"} for i in range(n)]),
        "anything": _OtherClasses(anything=[1, "a", {"x": 1}, [1, 2], None] * (n // 5)),
    }[shape]
    if shape == "ids" and sys.version_info >= (3, 14):
        per_item += 2  # str() of a UUID calls its hex and bytes there, in 0.13.2 too
    if shape == "names" and sys.version_info < (3, 12):
        per_item += 2  # an Enum class answers a missing attribute in Python there

    calls = _calls_to_serialize(ev) - _calls_to_serialize(_OtherClasses())

    assert calls <= per_item * n, calls


_DEEP_EVENT = """
import sys
from dataclasses import dataclass
from typing import Optional

from modulith.serializers import JsonEventSerializer


@dataclass
class Node:
    a: int
    child: "Optional[Node]" = None


sys.setrecursionlimit(1000)
node = None
for i in range(int(sys.argv[1])):
    node = Node(i, node)
JsonEventSerializer().serialize(node)
"""


def test_an_event_nested_as_deep_as_0_13_2_encoded_still_encodes(tmp_path: Path) -> None:
    """At the default recursion limit 0.13.2 encoded an ``Optional[Node]`` chain
    331 levels deep on Python 3.12+, three frames a level; encoding a field
    through one more call per level stopped it at 248."""
    # The modulith this test imported, not one in the working directory.
    env = {**os.environ, "PYTHONPATH": str(Path(serializers.__file__).parents[1])}
    proc = subprocess.run(
        [sys.executable, "-c", _DEEP_EVENT, "331"],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )

    assert proc.returncode == 0, proc.stderr[-2000:]


_DEEP_COLLECTIONS = """
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Optional

from modulith.serializers import JsonEventSerializer


@dataclass
class InSeq:
    a: int
    kids: "Sequence[InSeq]" = field(default_factory=list)


@dataclass
class InMap:
    a: int
    kids: "Mapping[str, InMap]" = field(default_factory=dict)


@dataclass
class InSeqOpt:
    a: int
    kids: "Sequence[Optional[InSeqOpt]]" = field(default_factory=list)


@dataclass
class InMapOpt:
    a: int
    kids: "Mapping[str, Optional[InMapOpt]]" = field(default_factory=dict)


sys.setrecursionlimit(1000)
kind, depth = globals()[sys.argv[1]], int(sys.argv[2])
node = None
for i in range(depth):
    if kind in (InSeq, InSeqOpt):
        node = kind(i, [] if node is None else [node])
    else:
        node = kind(i, {} if node is None else {"k": node})
ser = JsonEventSerializer(allowed_event_types=[kind])
data = ser.serialize(node)
print("encoded", flush=True)
got = ser.deserialize(data, f"__main__.{kind.__name__}")
levels = 0
while got is not None:
    assert type(got) is kind, type(got)
    levels += 1
    kids = list(got.kids.values()) if isinstance(got.kids, dict) else list(got.kids)
    got = kids[0] if kids else None
assert levels == depth, levels
"""


@pytest.mark.parametrize("kind", ["InSeq", "InMap", "InSeqOpt", "InMapOpt"])
def test_a_chain_nested_in_sequences_or_mappings_as_deep_as_0_13_2_took_round_trips(
    kind: str, tmp_path: Path
) -> None:
    """At the default recursion limit 0.13.2 took a chain of dataclasses, each
    holding the next in a Sequence or Mapping, 495 levels deep on Python 3.12+
    and 248 on 3.11, and handed it over as parsed JSON. Encoded and decoded by
    annotation, through more frames a level, it stopped at 331 levels at encode
    and 199 at decode on 3.12+, and fewer with Optional items or on 3.11, so an
    event encode took could still fail at the consumer."""
    depth = 495 if sys.version_info >= (3, 12) else 248
    # The modulith this test imported, not one in the working directory.
    env = {**os.environ, "PYTHONPATH": str(Path(serializers.__file__).parents[1])}
    proc = subprocess.run(
        [sys.executable, "-c", _DEEP_COLLECTIONS, kind, str(depth)],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )

    assert proc.returncode == 0, proc.stdout + proc.stderr[-2000:]


_DEEPEST_CHAINS = """
from __future__ import annotations

import json
import sys
from collections.abc import Mapping, Sequence
from collections.abc import Set as AbstractSet
from dataclasses import dataclass, field
from datetime import date
from typing import Any, NamedTuple, Optional, TypedDict, Union

from modulith.serializers import JsonEventSerializer


@dataclass
class OptionalChain:
    kid: Optional[OptionalChain] = None


@dataclass
class UnionChain:
    kid: Union[UnionChain, int] = 0


@dataclass
class ListChain:
    kids: list[ListChain] = field(default_factory=list)


@dataclass
class DictChain:
    kids: dict[str, DictChain] = field(default_factory=dict)


@dataclass
class TupleChain:
    kids: tuple[TupleChain, ...] = ()


@dataclass
class FixedTupleChain:
    kids: tuple[int, Optional[FixedTupleChain]] = (0, None)


@dataclass(eq=False)
class SetChain:
    kids: set[SetChain] = field(default_factory=set)


@dataclass(eq=False)
class FrozensetChain:
    kids: frozenset[FrozensetChain] = frozenset()


@dataclass(eq=False)
class AbstractSetChain:
    kids: AbstractSet[AbstractSetChain] = frozenset()


@dataclass
class SequenceChain:
    kids: Sequence[SequenceChain] = field(default_factory=list)


@dataclass
class MappingChain:
    kids: Mapping[str, MappingChain] = field(default_factory=dict)


@dataclass
class SequenceOptionalChain:
    kids: Sequence[Optional[SequenceOptionalChain]] = field(default_factory=list)


@dataclass
class ListOptionalChain:
    kids: list[Optional[ListOptionalChain]] = field(default_factory=list)


@dataclass
class MappingOptionalChain:
    kids: Mapping[str, Optional[MappingOptionalChain]] = field(default_factory=dict)


@dataclass
class DictOptionalChain:
    kids: dict[str, Optional[DictOptionalChain]] = field(default_factory=dict)


@dataclass
class SequenceUnionChain:
    kids: Sequence[Union[SequenceUnionChain, int]] = field(default_factory=list)


@dataclass
class MappingUnionChain:
    kids: Mapping[str, Union[MappingUnionChain, int]] = field(default_factory=dict)


@dataclass
class UnionListChain:
    kids: Union[list[UnionListChain], int] = 0


@dataclass
class OptionalListChain:
    kids: Optional[list[OptionalListChain]] = None


class Fits(TypedDict, total=False):
    kid: Fits


class Parsed(TypedDict, total=False):  # its date does not fit as parsed
    on: date
    kid: Parsed


class Through(TypedDict, total=False):
    kids: Sequence[Through]


@dataclass
class TypedDictChain:
    v: Fits = field(default_factory=dict)


@dataclass
class SequenceTypedDictChain:
    v: Sequence[Fits] = field(default_factory=list)


@dataclass
class ParsedTypedDictChain:
    v: Parsed = field(default_factory=dict)


@dataclass
class SequenceParsedTypedDictChain:
    v: Sequence[Parsed] = field(default_factory=list)


@dataclass
class TypedDictSequenceChain:
    v: Through = field(default_factory=dict)


class Pair(NamedTuple):
    kid: Optional[Pair] = None


@dataclass
class NamedTupleChain:
    v: Pair = Pair()


@dataclass
class AnyChain:
    v: Any = None


def chain(kind, n):
    name = kind.__name__
    if name in ("OptionalChain", "UnionChain"):
        node = kind()
        for _ in range(n):
            node = kind(node)
        return node
    if name in ("TupleChain", "FixedTupleChain", "SetChain", "FrozensetChain", "AbstractSetChain"):
        wrap = {"TupleChain": tuple, "FixedTupleChain": lambda kids: (0, *kids), "SetChain": set}
        node = kind()
        for _ in range(n):
            node = kind(wrap.get(name, frozenset)([node]))
        return node
    if name in ("DictChain", "MappingChain", "MappingOptionalChain", "DictOptionalChain", "MappingUnionChain"):
        node = kind()
        for _ in range(n):
            node = kind({"k": node})
        return node
    if "TypedDict" in name:
        key = "kids" if name == "TypedDictSequenceChain" else "kid"
        value = {"on": date(2024, 1, 2)} if "Parsed" in name else {}
        for _ in range(n):
            value = {**value, key: [value] if key == "kids" else value}
        return kind([value] if name.startswith("Sequence") else value)
    if name == "NamedTupleChain":
        pair = Pair()
        for _ in range(n):
            pair = Pair(pair)
        return kind(pair)
    if name == "AnyChain":
        value = []
        for _ in range(n):
            value = [value]
        return kind(value)
    node = kind()
    for _ in range(n):
        node = kind([node])
    return node


ser = JsonEventSerializer()


def encodes(kind, n):
    try:
        ser.serialize(chain(kind, n))
    except RecursionError:
        return False
    return True


sys.setrecursionlimit(1000)
deepest = {}
for name in sys.argv[1:]:
    kind = globals()[name]
    low, high = 0, 1
    while high < 5000 and encodes(kind, high):
        low, high = high, high * 2
    while high - low > 1:
        mid = (low + high) // 2
        if encodes(kind, mid):
            low = mid
        else:
            high = mid
    try:
        ser.deserialize(ser.serialize(chain(kind, low)), f"__main__.{name}")
        decoded = "decodes"
    except RecursionError as exc:
        decoded = repr(exc)
    deepest[name] = [low, decoded]
print(json.dumps(deepest))
"""

# How deep 0.13.2 encoded each chain at the default recursion limit, on 3.11 and on
# 3.12+, measured; a union in an abstract collection now takes fewer levels on 3.12+
# (see MIGRATION_GUIDE.md): 0.13.2 took 495, as it decoded none of it.
_DEPTH_0_13_2 = {
    "OptionalChain": (247, 330),
    "UnionChain": (247, 330),
    "ListChain": (198, 330),
    "DictChain": (198, 330),
    "TupleChain": (198, 330),
    "FixedTupleChain": (164, 247),
    "SetChain": (198, 330),
    "FrozensetChain": (198, 330),
    "AbstractSetChain": (247, 495),
    "SequenceChain": (247, 495),
    "MappingChain": (247, 495),
    "SequenceOptionalChain": (247, 495),
    "ListOptionalChain": (165, 247),
    "MappingOptionalChain": (247, 495),
    "DictOptionalChain": (165, 247),
    "SequenceUnionChain": (247, 330),
    "MappingUnionChain": (247, 330),
    "UnionListChain": (165, 247),
    "OptionalListChain": (165, 247),
    "TypedDictChain": (329, 496),
    "SequenceTypedDictChain": (493, 990),
    "ParsedTypedDictChain": (329, 496),
    "SequenceParsedTypedDictChain": (493, 990),
    "TypedDictSequenceChain": (247, 495),
    "NamedTupleChain": (494, 991),
    "AnyChain": (494, 991),
}


def test_the_deepest_chain_serialize_takes_decodes_in_every_container_and_is_as_deep_as_0_13_2(
    tmp_path: Path,
) -> None:
    """Decode took fewer levels than encode through a tuple, a set or a frozenset
    (a generator expression, a frame more per level on 3.12+), an abstract Set, or a
    TypedDict it parses, and by a few frames on 3.11: such an event published and
    then failed every consumer attempt with RecursionError. A TypedDict, in a field
    or a Sequence, also took fewer levels than 0.13.2 at encode."""
    # The modulith this test imported, not one in the working directory.
    env = {**os.environ, "PYTHONPATH": str(Path(serializers.__file__).parents[1])}
    proc = subprocess.run(
        [sys.executable, "-c", _DEEPEST_CHAINS, *_DEPTH_0_13_2],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        timeout=300,
    )
    assert proc.returncode == 0, proc.stderr[-2000:]
    deepest = json.loads(proc.stdout)
    line = 1 if sys.version_info >= (3, 12) else 0

    undecodable = {name: got for name, got in deepest.items() if got[1] != "decodes"}
    shallower = {
        name: (got[0], _DEPTH_0_13_2[name][line])
        for name, got in deepest.items()
        if got[0] < _DEPTH_0_13_2[name][line]
    }
    assert undecodable == {}
    assert shallower == {}


_EVERY_SHAPE = """
import abc
import collections.abc
import itertools
import json
import sys
import types
import warnings

from modulith.serializers import JsonEventSerializer

warnings.simplefilter("ignore")  # deserialize's no-allowlist warning
# A shape is a node (dc: the event class; td: a TypedDict, nt: a NamedTuple, each in
# an event's field) holding itself through wrappers, outermost first:
# "dc__U_Seq" is `kids: Union[Sequence[dc__U_Seq], int]`.
ANN = {
    "O": "Optional[{}]", "U": "Union[{}, int]", "Seq": "Sequence[{}]", "L": "list[{}]",
    "Map": "Mapping[str, {}]", "D": "dict[str, {}]", "T": "tuple[{}, ...]",
    "FT": "tuple[int, Optional[{}]]", "FS": "frozenset[{}]", "S": "set[{}]",
    "AS": "AbstractSet[{}]",
}
WRAP = {
    "O": lambda x: x, "U": lambda x: x, "Seq": lambda x: [x], "L": lambda x: [x],
    "Map": lambda x: {"k": x}, "D": lambda x: {"k": x}, "T": lambda x: (x,),
    "FT": lambda x: (0, x), "FS": lambda x: frozenset([x]), "S": lambda x: {x},
    "AS": lambda x: frozenset([x]),
}
EMPTY = {
    "O": "None", "U": "0", "Seq": "field(default_factory=list)",
    "L": "field(default_factory=list)", "Map": "field(default_factory=dict)",
    "D": "field(default_factory=dict)", "T": "()", "FT": "(0, None)", "FS": "frozenset()",
    "S": "field(default_factory=set)", "AS": "frozenset()",
}
NT_EMPTY = {**EMPTY, "Seq": "()", "L": "()", "Map": "{}", "D": "{}"}
CONTAINERS = ["Seq", "L", "Map", "D", "T", "FT", "FS", "S", "AS"]
SETS = {"FS", "S", "AS"}
HASHABLE = {"O", "U", "T", "FT", "FS", "AS"}


def valid(wraps):
    # a set's items hash all the way down (a node hashes by identity), and
    # Optional[Union[...]] is one union
    for i, w in enumerate(wraps):
        if w in SETS and not all(x in HASHABLE for x in wraps[i + 1 :]):
            return False
    return not any(a in "OU" and b in "OU" for a, b in zip(wraps, wraps[1:]))


shapes = []
for node in ("dc", "td", "nt"):
    shapes += [(node, ("O",)), (node, ("U",))]
    for m1, c, m2 in itertools.product(["", "O", "U"], CONTAINERS, ["", "O", "U"]):
        if node == "dc" or c not in SETS:  # a TypedDict is no set item
            shapes.append((node, tuple(w for w in (m1, c, m2) if w)))
pair = ["Seq", "L", "Map", "D", "T", "FS", "S", "AS"]
for m1, c1, mid, c2, m2 in itertools.product(["", "O", "U"], pair, ["", "U"], pair, ["", "U"]):
    shapes.append(("dc", tuple(w for w in (m1, c1, mid, c2, m2) if w)))
shapes = [shape for shape in dict.fromkeys(shapes) if valid(shape[1])]

code = [
    "from __future__ import annotations",
    "from collections.abc import Mapping, Sequence",
    "from collections.abc import Set as AbstractSet",
    "from dataclasses import dataclass, field",
    "from typing import NamedTuple, Optional, TypedDict, Union",
]
for node, wraps in shapes:
    name = f"{node}__{'_'.join(wraps)}"
    ann = "{}"
    for w in reversed(wraps):
        ann = ANN[w].format(ann)
    if node == "dc":
        code.append(f"@dataclass(eq=False)\\nclass {name}:\\n    kids: {ann.format(name)} = {EMPTY[wraps[0]]}")
    elif node == "td":
        code.append(f"class {name}_N(TypedDict, total=False):\\n    kid: {ann.format(name + '_N')}")
        code.append(f"@dataclass\\nclass {name}:\\n    v: {name}_N = field(default_factory=dict)")
    else:
        code.append(f"class {name}_N(NamedTuple):\\n    kid: {ann.format(name + '_N')} = {NT_EMPTY[wraps[0]]}")
        code.append(f"@dataclass\\nclass {name}:\\n    v: {name}_N = {name}_N()")
module = types.ModuleType("shapes")
sys.modules["shapes"] = module
exec("\\n\\n".join(code), module.__dict__)


def chain(node, wraps, n):
    name = f"{node}__{'_'.join(wraps)}"
    inner = getattr(module, name + "_N", None)
    x = getattr(module, name)() if node == "dc" else {} if node == "td" else inner()
    for _ in range(n):
        for w in reversed(wraps):
            x = WRAP[w](x)
        x = getattr(module, name)(x) if node == "dc" else {"kid": x} if node == "td" else inner(x)
    return x if node == "dc" else getattr(module, name)(x)


ser = JsonEventSerializer()


def encodes(node, wraps, n):
    try:
        ser.serialize(chain(node, wraps, n))
    except RecursionError:
        return False
    return True


sys.setrecursionlimit(1000)
deepest = {}
for node, wraps in shapes:
    low, high = 0, 1
    while high < 5000 and encodes(node, wraps, high):
        low, high = high, high * 2
    while high - low > 1:
        mid = (low + high) // 2
        if encodes(node, wraps, mid):
            low = mid
        else:
            high = mid
    name = f"{node}__{'_'.join(wraps)}"
    data = ser.serialize(chain(node, wraps, low))
    for abstract in vars(collections.abc).values():  # as a consumer that never checked one
        if isinstance(abstract, abc.ABCMeta):
            abstract._abc_caches_clear()
    try:
        ser.deserialize(data, f"shapes.{name}")
        deepest[name] = [low, "decodes"]
    except RecursionError as exc:
        deepest[name] = [low, repr(exc)]
print(json.dumps(deepest))
"""


def test_the_deepest_event_serialize_takes_decodes_for_every_union_and_container_shape(
    tmp_path: Path,
) -> None:
    """Decode took a frame or more than encode at the deepest point of a union of
    an abstract collection (``Union[Sequence[Node], int]``), of a container in a
    union, or of one in a TypedDict, also two levels deep: decode read the tag of a
    union member that did not match, reached a member, a field's hints or an
    ``Optional``'s container through a call encode did not make, or, in a process
    that had not yet checked an ``int`` against ``Sequence``, ran ABCMeta's checks.
    Such an event published and then failed every consumer attempt with
    RecursionError. Each decode here starts with the abstract collection classes'
    caches cleared, as in such a process."""
    # The modulith this test imported, not one in the working directory.
    env = {**os.environ, "PYTHONPATH": str(Path(serializers.__file__).parents[1])}
    proc = subprocess.run(
        [sys.executable, "-c", _EVERY_SHAPE],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        timeout=600,
    )
    assert proc.returncode == 0, proc.stderr[-2000:]
    deepest = json.loads(proc.stdout)

    assert len(deepest) == 783
    assert {name: got for name, got in deepest.items() if got[1] != "decodes"} == {}


# A tree whose leaf class a decode first meets at the bottom, where it reads the
# class's hints; its source, executed afresh, is a process that has not read them yet.
_STAMPED_TREE = """
from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Optional, Union
{prelude}

@dataclass
class Leaf:{extra}
    when: {when} = None


@dataclass
class Tree:
    kids: Sequence[Union[Tree, Leaf]] = ()
"""


def _at_each_recursion_limit(
    attempt: Callable[[], str], prepare: Callable[[], object] = lambda: None
) -> list[str]:
    """Run ``attempt`` under each recursion limit from just above this call's stack
    depth up, until it returns ``"ok"`` three times in a row; name each outcome.
    ``prepare`` runs before each attempt, under the limit this call started with."""
    frame: types.FrameType | None = sys._getframe()
    depth = 0
    while frame is not None:
        frame, depth = frame.f_back, depth + 1
    previous = sys.getrecursionlimit()
    outcomes: list[str] = []
    try:
        for limit in range(depth + 5, depth + 2000):
            sys.setrecursionlimit(previous)
            prepare()
            try:
                sys.setrecursionlimit(limit)
            except RecursionError:  # below this call's depth, where 3.11 counts C calls too
                continue
            try:
                outcomes.append(attempt())
            except Exception as exc:
                outcomes.append(type(exc).__name__)
            if outcomes[-3:] == ["ok"] * 3:
                break
    finally:
        sys.setrecursionlimit(previous)
    return outcomes


@pytest.mark.parametrize(
    ("prelude", "when", "extra"),
    [
        pytest.param("", "Optional[datetime]", "", id="annotation"),
        # a name no import gives, read first, sends the read down its fallbacks
        pytest.param(
            "",
            "Optional[datetime]",
            "\n    note: Undefined = None",
            id="fallback",
            marks=pytest.mark.xfail(
                sys.version_info >= (3, 14),
                reason="3.14's FORWARDREF format keeps an annotation it ran out of stack "
                "evaluating as a ForwardRef, as it keeps one that does not resolve",
                strict=True,
            ),
        ),
        pytest.param(
            "type When = Optional[datetime]",
            "When",
            "",
            id="type-alias",
            marks=pytest.mark.skipif(sys.version_info < (3, 12), reason="type statement"),
        ),
    ],
)
def test_a_consumer_out_of_stack_reading_a_class_s_hints_raises_recursion_error(
    prelude: str, when: str, extra: str
) -> None:
    """Reading a class's hints, or a ``type`` alias's value, that ran out of stack
    was taken for an annotation that does not resolve: the field went undecoded, so a
    process decoding the class for the first time near the recursion limit, as at the
    deepest leaf of a tree, delivered its ``datetime`` as the stored string, with no
    error. 0.13.2 consumers did the same."""
    source = _STAMPED_TREE.format(prelude=prelude, when=when, extra=extra)

    def fresh() -> types.ModuleType:
        for clear in typing._cleanups:  # type: ignore[attr-defined]  # cold, as in a new process
            clear()
        module = types.ModuleType("stamped_tree")
        sys.modules["stamped_tree"] = module
        exec(source, module.__dict__)
        return module

    built = fresh()
    tree = built.Leaf(when=datetime(2024, 1, 2, 3, 4, 5))
    for _ in range(30):
        tree = built.Tree(kids=[tree])
    payload = JsonEventSerializer(allowed_event_types=[built.Tree]).serialize(tree)

    def attempt() -> str:
        module = fresh()
        got = JsonEventSerializer(allowed_event_types=[module.Tree]).deserialize(
            payload, "stamped_tree.Tree"
        )
        while isinstance(got, module.Tree):
            got = got.kids[0]
        return "ok" if isinstance(got.when, datetime) else f"when is a {type(got.when).__name__}"

    try:
        outcomes = _at_each_recursion_limit(attempt)
    finally:
        sys.modules.pop("stamped_tree", None)
    assert set(outcomes) == {"RecursionError", "ok"}, outcomes


@dataclass
class CheckedLeafTree:
    kids: list[CheckedLeafTree] = field(default_factory=list)
    stamps: Sequence[datetime | str] = ()


def test_serialize_out_of_stack_checking_a_value_decodes_raises_recursion_error() -> None:
    """``serialize`` decodes an untagged union item to check a consumer takes it; that
    check running out of stack was taken for a consumer refusing the value, so an
    event nested close to the recursion limit raised ``TypeError`` ("no consumer could
    decode it"), not ``RecursionError``."""
    tree = CheckedLeafTree(stamps=[datetime(2024, 1, 2)])
    for _ in range(30):
        tree = CheckedLeafTree(kids=[tree])
    serializer = JsonEventSerializer(allowed_event_types=[CheckedLeafTree])
    expected = serializer.serialize(tree)

    def attempt() -> str:
        return "ok" if serializer.serialize(tree) == expected else "other bytes"

    outcomes = _at_each_recursion_limit(attempt)
    assert set(outcomes) == {"RecursionError", "ok"}, outcomes


# Trees whose deepest value took decode more frames than serialize took there, each
# with a builder of its bottom and of a level around a tree.
_DEEPEST_VALUES = """
from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Union


@dataclass
class Base:
    x: int = 0


@dataclass
class Sub(Base):
    y: int = 0


@dataclass
class Leaf:
    v: int = 0


@dataclass
class Bag:
    d: dict[str, dict[str, int]] = field(default_factory=lambda: {"a": {"b": 1}})


@dataclass
class LeafTree:  # decode first meets Leaf at the bottom
    kids: Sequence[Union[LeafTree, Leaf]] = ()


@dataclass
class SubclassTree:  # decode looks the bottom's tag up among Base's subclasses
    kid: Union[list[SubclassTree], Base] = field(default_factory=list)


@dataclass
class NestedUnionTree:  # decode tries the list member of each union on an int
    kids: Union[list[Union[Sequence[Union[NestedUnionTree, int]], int]], int] = 0


@dataclass
class LeafUnionTree:  # decode tries the Sequence member on the bottom's Leaf
    kids: Union[Sequence[Union[LeafUnionTree, int]], Leaf] = field(default_factory=Leaf)


@dataclass
class KeptTree:  # decode keeps the Bag's dict as parsed JSON under Mapping, warning of it
    kids: Sequence[Union[Mapping[str, Union[KeptTree, Leaf]], Bag]] = ()


TREES = {
    "LeafTree": (lambda: LeafTree(kids=[Leaf()]), lambda kid: LeafTree(kids=[kid])),
    "SubclassTree": (lambda: SubclassTree(kid=Sub()), lambda kid: SubclassTree(kid=[kid])),
    # Late, a subclass of Base created after the consumer decoded a SubclassTree
    "LateSubclassTree": (lambda: SubclassTree(kid=Late()), lambda kid: SubclassTree(kid=[kid])),
    "NestedUnionTree": (NestedUnionTree, lambda kid: NestedUnionTree(kids=[[kid]])),
    "LeafUnionTree": (LeafUnionTree, lambda kid: LeafUnionTree(kids=[kid])),
    "KeptTree": (lambda: KeptTree(kids=[Bag()]), lambda kid: KeptTree(kids=[{"k": kid}])),
}
"""

_LATE_SUBCLASS = """
@dataclass
class Late(Base):
    z: int = 0
"""


@pytest.mark.parametrize(
    "tree",
    [
        "LeafTree",
        "SubclassTree",
        "LateSubclassTree",
        "NestedUnionTree",
        "LeafUnionTree",
        "KeptTree",
    ],
)
def test_a_new_consumer_decodes_an_event_at_the_stack_depth_serialize_wrote_it_at(
    tree: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """In a process that had not decoded the event type yet, decode took more frames
    than serialize at an event's deepest value: it read the hints of a class it first
    met there, also a subclass created after it first decoded the event type, looked
    a tag up among a class's subclasses, tried a union's earlier members, or logged
    that it kept a value as parsed JSON. An event serialize wrote at a stack depth
    then raised RecursionError in a consumer decoding it at that depth."""
    monkeypatch.setattr(serializers, "_kept_json_warned", set())
    monkeypatch.setitem(sys.modules, "deepest_values", types.ModuleType("deepest_values"))

    def load() -> types.ModuleType:
        module = types.ModuleType("deepest_values")
        sys.modules["deepest_values"] = module
        exec(_DEEPEST_VALUES, module.__dict__)
        return module

    module = load()
    exec(_LATE_SUBCLASS, module.__dict__)
    bottom, wrap = module.TREES[tree]
    event = bottom()
    for _ in range(10):
        event = wrap(event)
    producer = JsonEventSerializer(allowed_event_types=[type(event)])
    payload = producer.serialize(event)
    name = f"deepest_values.{type(event).__qualname__}"

    def new_consumer() -> None:
        consumer = load()
        if tree == "LateSubclassTree":
            first = consumer.SubclassTree(kid=[consumer.SubclassTree(kid=consumer.Sub())])
            producer.deserialize(producer.serialize(first), name)
        exec(_LATE_SUBCLASS, consumer.__dict__)
        for clear in typing._cleanups:  # type: ignore[attr-defined]
            clear()
        for abstract in vars(collections.abc).values():
            if isinstance(abstract, abc.ABCMeta):
                abstract._abc_caches_clear()  # type: ignore[attr-defined]
        serializers._kept_json_warned.clear()

    def write() -> str:
        return "ok" if producer.serialize(event) == payload else "other bytes"

    got: list[Any] = []

    def read() -> str:
        got.append(producer.deserialize(payload, name))
        return "ok"

    written = _at_each_recursion_limit(write)
    decoded = _at_each_recursion_limit(read, prepare=new_consumer)
    assert set(written) == set(decoded) == {"RecursionError", "ok"}, (written, decoded)
    more = decoded.index("ok") - written.index("ok")
    assert more <= 0, f"a new consumer needs {more} frames more than serialize took"
    assert producer.serialize(got[-1]) == payload


# ---------------------------------------------------------------------------
# Decode work grows with the event, not exponentially with its nesting
# ---------------------------------------------------------------------------


@dataclass(eq=False)
class OrderedDictUnionNode:
    kids: OrderedDict[str, OrderedDictUnionNode] | int = 0


@dataclass(eq=False)
class DefaultDictUnionNode:
    kids: defaultdict[str, DefaultDictUnionNode] | int = 0


class OrderedDictUnionDict(TypedDict, total=False):
    kid: OrderedDict[str, OrderedDictUnionDict] | int


class SpotPoint(NamedTuple):
    x: int
    y: int


_Held = TypeVar("_Held")


@dataclass
class GenericCell(Generic[_Held]):
    held: int = 0


class CounterBesideUnionDict(TypedDict, total=False):
    kid: Sequence[CounterBesideUnionDict | int]
    counts: Counter[str]


class NamedTupleBesideUnionDict(TypedDict, total=False):
    kid: Sequence[NamedTupleBesideUnionDict | int]
    at: SpotPoint


class GenericBesideUnionDict(TypedDict, total=False):
    kid: Sequence[GenericBesideUnionDict | int]
    cell: GenericCell[int]


class SequenceUnionDict(TypedDict, total=False):
    kid: Sequence[SequenceUnionDict] | int


class StrictIntUnionDict(TypedDict, total=False):
    kid: StrictIntUnionDict | int
    n: int


@dataclass
class TypedDictHolder:
    od: OrderedDictUnionDict = field(default_factory=lambda: OrderedDictUnionDict())
    counter: CounterBesideUnionDict = field(default_factory=lambda: CounterBesideUnionDict())
    named: NamedTupleBesideUnionDict = field(default_factory=lambda: NamedTupleBesideUnionDict())
    generic: GenericBesideUnionDict = field(default_factory=lambda: GenericBesideUnionDict())
    seq: SequenceUnionDict = field(default_factory=lambda: SequenceUnionDict())
    strict: StrictIntUnionDict = field(default_factory=lambda: StrictIntUnionDict())


@dataclass
class TypedDictItemsHolder:
    items: Sequence[CounterBesideUnionDict | int] = ()


@dataclass
class LegacyUnionNode:
    kids: list[LegacyUnionNode | LegacyUnionLeaf] = field(default_factory=list)


@dataclass
class LegacyUnionLeaf:
    m: int = 0


@dataclass
class OneClassUnionNode:
    kids: list[OneClassUnionNode] | list[int] = field(default_factory=list)


def _nest(depth: int, leaf: Any, wrap: Callable[[Any], Any]) -> Any:
    for _ in range(depth):
        leaf = wrap(leaf)
    return leaf


_TAG = "__modulith_union_type__"
_ENCODER = JsonEventSerializer()

# Each case: the event type and its bytes at a nesting depth.
_NESTED_UNION_ROWS: dict[str, tuple[type, Callable[[int], bytes]]] = {
    "an OrderedDict member": (
        OrderedDictUnionNode,
        lambda n: _ENCODER.serialize(
            _nest(n, OrderedDictUnionNode(), lambda x: OrderedDictUnionNode(OrderedDict(k=x)))
        ),
    ),
    "a defaultdict member": (
        DefaultDictUnionNode,
        lambda n: _ENCODER.serialize(
            _nest(
                n,
                DefaultDictUnionNode(),
                lambda x: DefaultDictUnionNode(defaultdict(DefaultDictUnionNode, k=x)),
            )
        ),
    ),
    "a TypedDict's OrderedDict member": (
        TypedDictHolder,
        lambda n: _ENCODER.serialize(
            TypedDictHolder(od=_nest(n, {}, lambda x: {"kid": OrderedDict(k=x)}))
        ),
    ),
    "a TypedDict with a Counter beside its union": (
        TypedDictHolder,
        lambda n: _ENCODER.serialize(
            TypedDictHolder(counter=_nest(n, {}, lambda x: {"kid": [x], "counts": Counter(a=1)}))
        ),
    ),
    "a TypedDict with a NamedTuple beside its union": (
        TypedDictHolder,
        lambda n: _ENCODER.serialize(
            TypedDictHolder(named=_nest(n, {}, lambda x: {"kid": [x], "at": SpotPoint(1, 2)}))
        ),
    ),
    "a TypedDict with a generic dataclass beside its union": (
        TypedDictHolder,
        lambda n: _ENCODER.serialize(
            TypedDictHolder(generic=_nest(n, {}, lambda x: {"kid": [x], "cell": GenericCell(1)}))
        ),
    ),
    "an int where a TypedDict goes": (
        TypedDictHolder,
        lambda n: _ENCODER.serialize(TypedDictHolder(seq=_nest(n, 0, lambda x: {"kid": [x]}))),
    ),
    "a string where a TypedDict's int goes, stored untagged": (
        TypedDictHolder,
        lambda n: json.dumps(
            {"strict": _nest(n, {"n": "7"}, lambda x: {"kid": x, "n": 0})}
        ).encode(),
    ),
    "an untagged row whose deepest item no member decodes": (
        LegacyUnionNode,
        lambda n: json.dumps(_nest(n, {"zz": 1}, lambda x: {"kids": [x]})).encode(),
    ),
    "a tagged union of one class's members whose deepest item none decodes": (
        OneClassUnionNode,
        lambda n: json.dumps(
            _nest(
                n,
                {"zz": 1},
                lambda x: {"kids": {_TAG: f"list[{_fqcn(OneClassUnionNode)}]", "value": [x]}},
            )
        ).encode(),
    ),
}


def _reads(monkeypatch: pytest.MonkeyPatch, run: Callable[[], object]) -> int:
    """How many times ``run`` decodes a value or checks one against its annotation,
    nested ones included."""
    calls = 0

    def counting(read: Callable[[Any, Any], Any]) -> Callable[[Any, Any], Any]:
        def counted(value: Any, hint: Any) -> Any:
            nonlocal calls
            calls += 1
            if calls > 50_000:
                raise AssertionError(f"read a value more than {calls - 1} times")
            return read(value, hint)

        return counted

    with monkeypatch.context() as patch:
        patch.setattr(serializers, "_coerce", counting(serializers._coerce))
        patch.setattr(serializers, "_fits", counting(serializers._fits))
        run()
    return calls


def _decode(event_type: type, data: bytes) -> None:
    serializer = JsonEventSerializer(allowed_event_types=[event_type])
    with contextlib.suppress(TypeError, ValueError):  # a row no member decodes
        serializer.deserialize(data, _fqcn(event_type))


@pytest.mark.parametrize("case", list(_NESTED_UNION_ROWS))
def test_decode_reads_a_nest_of_unions_once_per_level(
    case: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A union retried a member whose decode did not come back as its declared class
    (an ``OrderedDict``, ``defaultdict``, ``Counter``, ``NamedTuple`` or generic
    dataclass decodes as parsed JSON or a ``dict``, and a TypedDict holding one fits
    no better), took a string where an int goes, or raised: it decoded the value a
    second time, and so did each union around it, so the work doubled per nesting
    level. An event of 16 such levels that serialize wrote took seconds to decode,
    and one of 30 never finished. Each level's check of its value against its
    annotation also walked every level below it again."""
    event_type, build = _NESTED_UNION_ROWS[case]
    rows = [build(depth) for depth in (6, 12, 18)]
    reads = [_reads(monkeypatch, functools.partial(_decode, event_type, data)) for data in rows]
    # the same number of reads per level, wherever the level is
    assert reads[2] - reads[1] == reads[1] - reads[0], reads


def test_serialize_checks_a_nest_of_unions_in_an_abstract_collection_once_per_level(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``serialize`` decodes an untagged union item of an abstract collection to check
    a consumer takes it; through a union retried per level, that check doubled its
    work per level too, so publishing such an event hung its producer."""
    events = [
        TypedDictItemsHolder([_nest(depth, {}, lambda x: {"kid": [x], "counts": Counter(a=1)})])
        for depth in (6, 12, 18)
    ]
    reads = [_reads(monkeypatch, functools.partial(_ENCODER.serialize, event)) for event in events]
    assert reads[2] - reads[1] == reads[1] - reads[0], reads


# ---------------------------------------------------------------------------
# A union's attempts hand no class's code what another attempt built or handed it
# ---------------------------------------------------------------------------

# How many instances of each class decode builds.
_built: Counter[str] = Counter()


class Hue(Enum):
    """Its member value is a tuple, which JSON writes as a list: decode asks _missing_."""

    RED = (255, 0, 0)

    @classmethod
    def _missing_(cls, value: object) -> None:
        _built["Hue"] += 1
        return None


@dataclass
class Marked:
    n: int = 0
    hue: Hue = Hue.RED

    def __post_init__(self) -> None:
        _built["Marked"] += 1
        self.handed = 0  # how many classes' code got this instance


# One hint object for every class's field, as an alias gives it.
MarkedOrList = list[Marked] | Marked


def _mark(marked: MarkedOrList, tags: Sequence[str]) -> None:
    """Change in place what a class was given: each Marked, and a parsed list."""
    for each in marked if isinstance(marked, list) else [marked]:
        each.handed += 1
    if isinstance(tags, list):
        tags.append("+")


@dataclass
class Marking:
    marked: MarkedOrList = field(default_factory=list)
    tags: Sequence[str] = field(default_factory=list)

    def __post_init__(self) -> None:
        _built["Marking"] += 1
        _mark(self.marked, self.tags)


@dataclass(init=False)
class MarkingByInit:
    marked: MarkedOrList
    tags: Sequence[str]

    def __init__(self, marked: MarkedOrList, tags: Sequence[str]) -> None:
        _built["Marking"] += 1
        self.marked, self.tags = marked, tags
        _mark(marked, tags)


@dataclass
class Refusing:
    """Takes a Marking's fields, and refuses them once it has marked its Marked."""

    marked: MarkedOrList = field(default_factory=list)
    tags: Sequence[str] = field(default_factory=list)

    def __post_init__(self) -> None:
        _mark(self.marked, ())
        raise ValueError("no Refusing is sent")


class MarkingDict(TypedDict, total=False):
    box: Marking
    counts: Counter[str]


@dataclass
class MarkingHolder:
    first: Sequence[OrderedDict[str, Marking] | int] = ()
    second: Sequence[int | OrderedDict[str, Marking]] = ()
    mapping: Mapping[str, defaultdict[str, Marking] | int] = field(default_factory=dict)
    typed: Iterable[MarkingDict | int] = ()
    by_init: MutableSequence[OrderedDict[str, MarkingByInit] | int] = field(default_factory=list)
    nested: Collection[Sequence[OrderedDict[str, Marking] | int] | int] = ()
    refused: MutableMapping[str, Refusing | Marking] = field(default_factory=dict)
    legacy: list[tuple[Marking, int] | int] = field(default_factory=list)


def _marking() -> Marking:
    return Marking(marked=[Marked(1)], tags=["t"])


# Each case: the field set, a union around each Marking that retries its members.
_MARKING_ROWS: dict[str, Callable[[], bytes]] = {
    "an OrderedDict member, first": lambda: _ENCODER.serialize(
        MarkingHolder(first=[OrderedDict(k=_marking())])
    ),
    "an OrderedDict member, second": lambda: _ENCODER.serialize(
        MarkingHolder(second=[OrderedDict(k=_marking())])
    ),
    "a defaultdict member": lambda: _ENCODER.serialize(
        MarkingHolder(mapping={"m": defaultdict(Marking, k=_marking())})
    ),
    "a TypedDict member with a Counter": lambda: _ENCODER.serialize(
        MarkingHolder(typed=[MarkingDict(box=_marking(), counts=Counter(a=1))])
    ),
    "a class with its own __init__": lambda: _ENCODER.serialize(
        MarkingHolder(by_init=[OrderedDict(k=MarkingByInit(marked=[Marked(1)], tags=["t"]))])
    ),
    "a union in a union": lambda: _ENCODER.serialize(
        MarkingHolder(nested=[[OrderedDict(k=_marking())]])
    ),
    "a member whose own code refuses the value": lambda: _ENCODER.serialize(
        MarkingHolder(refused={"m": _marking()})
    ),
    "a string where an int goes, stored untagged": lambda: json.dumps(
        {"legacy": [[json.loads(_ENCODER.serialize(_marking())), "7"]]}
    ).encode(),
}


def _markings(value: Any) -> list[Any]:
    """Every Marking, MarkingByInit and Marked in a decoded value."""
    found: list[Any] = []
    pending = [value]
    while pending:
        item = pending.pop()
        if isinstance(item, (Marking, MarkingByInit)):
            found.append(item)
            pending.append(item.marked)
        elif isinstance(item, Marked):
            found.append(item)
        elif isinstance(item, MarkingHolder):
            pending.extend(vars(item).values())
        elif isinstance(item, dict):
            pending.extend(item.values())
        elif isinstance(item, (list, tuple)):
            pending.extend(item)
    return found


@pytest.mark.parametrize("case", list(_MARKING_ROWS))
def test_a_union_retrying_its_members_hands_each_class_values_no_attempt_handed_another(
    case: str,
) -> None:
    """A union decodes its first member, and when the value it gets back does not fit
    the member (an OrderedDict or defaultdict decodes as a dict, a TypedDict holding
    one fits no better, a string stays one where an int goes), or that member's own
    code refuses it, decodes another. The second attempt took the objects the first
    had built and handed a class's ``__post_init__`` or ``__init__``, and the parsed
    lists it had handed one, so a class that changes what it is given in place
    changed them twice: a Marked got marked twice, a list two "+". An Enum's
    ``_missing_`` still runs once for a value, as it did then."""
    payload = _MARKING_ROWS[case]()
    _built.clear()

    decoded = JsonEventSerializer(allowed_event_types=[MarkingHolder]).deserialize(
        payload, _fqcn(MarkingHolder)
    )

    found = _markings(decoded)
    markings = [item for item in found if not isinstance(item, Marked)]
    marked = [item for item in found if isinstance(item, Marked)]
    assert len(markings) == len(marked) == 1, found
    # the refused attempt built a Marked of its own; no other attempt built anything
    refused = case == "a member whose own code refuses the value"
    assert (markings[0].tags, marked[0].handed, _built) == (
        ["t", "+", "+"],  # sent with one "+", decoded with one more
        1,
        {"Marking": 1, "Marked": 2 if refused else 1, "Hue": 1},
    )


# ---------------------------------------------------------------------------
# A warm decode walks no subclass tree; one meeting a class defined since decodes
# again, running no class's code twice
# ---------------------------------------------------------------------------


@dataclass
class Crowded:
    n: int = 0


@dataclass
class Uncrowded:
    n: int = 0


@dataclass
class HoldsCrowded:
    item: Crowded = field(default_factory=Crowded)


@dataclass
class HoldsUncrowded:
    item: Uncrowded = field(default_factory=Uncrowded)


def _calls_to_decode(serializer: JsonEventSerializer, event: Any) -> int:
    payload = serializer.serialize(event)
    serializer.deserialize(payload, _fqcn(type(event)))
    calls = 0

    def count(frame: types.FrameType, what: str, arg: object) -> None:
        nonlocal calls
        calls += what in ("call", "c_call")

    sys.setprofile(count)
    try:
        serializer.deserialize(payload, _fqcn(type(event)))
    finally:
        sys.setprofile(None)
    return calls


def test_a_warm_decode_takes_as_many_calls_however_many_subclasses_a_class_it_holds_has() -> None:
    """Decode counted the subclasses of each class in the subclass trees it had read
    the hints of, at every decode, to see whether one had gained a subclass: an event
    that can hold a class with 200 subclasses took more than twice as long to decode
    as one holding a class with none."""
    subclasses = [make_dataclass(f"Crowd{i}", [], bases=(Crowded,)) for i in range(200)]
    serializer = JsonEventSerializer(allowed_event_types=[HoldsCrowded, HoldsUncrowded])

    crowded = _calls_to_decode(serializer, HoldsCrowded())
    uncrowded = _calls_to_decode(serializer, HoldsUncrowded())

    assert crowded == uncrowded, f"{crowded - uncrowded} calls more, {len(subclasses)} subclasses"


_RESTARTING = """
from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from enum import Enum

counts = {}


def count(name):
    counts[name] = counts.get(name, 0) + 1


class Hue(Enum):
    RED = (255, 0, 0)  # JSON writes it as a list, which decode hands to _missing_

    @classmethod
    def _missing_(cls, value):
        count("Hue")


@dataclass
class Counted:
    tags: Sequence[str] = field(default_factory=list)
    hue: Hue = Hue.RED

    def __post_init__(self):
        count("Counted")
        if isinstance(self.tags, list):
            self.tags.append("+")


@dataclass
class Refusing:
    tags: Sequence[str] = field(default_factory=list)
    hue: Hue = Hue.RED

    def __post_init__(self):
        count("Refusing")
        raise ValueError("no Refusing is sent")


@dataclass
class Base:
    x: int = 0


@dataclass
class Restarting:
    counted: Counted = field(default_factory=Counted)
    either: Refusing | Counted = field(default_factory=Counted)
    later: Base = field(default_factory=Base)
"""

_LATER = """
@dataclass
class Later(Base):
    y: int = 0
"""


def test_a_decode_meeting_a_class_defined_since_runs_each_classs_code_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A consumer that has decoded an event type meets a subclass defined since: decode
    reads its hints near the top of the stack and decodes again, so that it goes as
    deep as serialize does. What the first decode's classes built, refused or looked up
    is handed back to the second, which runs none of their code again: each object is
    built once, a list it changes in place changes once, an Enum's _missing_ runs once
    per value, and a member that refused its value is not tried again."""
    monkeypatch.setitem(sys.modules, "restarting", types.ModuleType("restarting"))

    def load() -> types.ModuleType:
        module = types.ModuleType("restarting")
        sys.modules["restarting"] = module
        exec(_RESTARTING, module.__dict__)
        return module

    producer = load()
    exec(_LATER, producer.__dict__)
    wire = json.loads(
        JsonEventSerializer(allowed_event_types=["restarting.Restarting"]).serialize(
            producer.Restarting(
                counted=producer.Counted(tags=["t"]),
                either=producer.Counted(tags=["e"]),
                later=producer.Later(y=1),
            )
        )
    )
    wire["either"] = wire["either"]["value"]  # stored untagged, as before union tags
    payload = json.dumps(wire).encode()
    consumer = load()
    serializer = JsonEventSerializer(allowed_event_types=["restarting.Restarting"])
    serializer.deserialize(serializer.serialize(consumer.Restarting()), "restarting.Restarting")
    exec(_LATER, consumer.__dict__)
    consumer.counts.clear()
    read_ahead = serializers._read_hints_ahead
    reads: list[type] = []

    def reading_ahead(cls: type, *args: Any, **kwargs: Any) -> None:
        reads.append(cls)
        read_ahead(cls, *args, **kwargs)

    monkeypatch.setattr(serializers, "_read_hints_ahead", reading_ahead)

    decoded = serializer.deserialize(payload, "restarting.Restarting")

    assert len(reads) == 2, "decode did not start again"  # before decoding, and again
    assert type(decoded.later) is consumer.Later
    assert (decoded.counted.tags, decoded.either.tags, consumer.counts) == (
        ["t", "+", "+"],  # sent with one "+", decoded with one more
        ["e", "+", "+"],
        {"Counted": 2, "Refusing": 1, "Hue": 2},
    )
