"""What an event may hold, and what becomes of it once it is stored.

``serialize`` accepts an event only if the bytes can be read back, and says so
once when a field reads back as something else. The stored payloads in here were
written by release 0.13.2 and must stay readable.
"""

from __future__ import annotations

import collections
import json
import logging
import sys
import types
import typing
from collections import abc
from collections.abc import Iterator
from dataclasses import dataclass, make_dataclass
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from enum import Enum, IntEnum, StrEnum
from pathlib import Path
from typing import (
    TYPE_CHECKING,
    Any,
    Generic,
    Literal,
    NamedTuple,
    NewType,
    TypedDict,
    TypeVar,
)
from uuid import UUID
from zoneinfo import ZoneInfo

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from typing_extensions import TypeAliasType

from modulith import publish, serializers
from modulith.adapters.postgres_outbox import (
    Base,
    EventPublicationRow,
    PostgresPublicationStore,
)
from modulith.builtin import outbox
from modulith.runtime import _runtime
from modulith.serializers import JsonEventSerializer

if TYPE_CHECKING:
    from datetime import datetime as Moment

ID = UUID("6ba7b810-9dad-11d1-80b4-00c04fd430c8")
NOON = datetime(2026, 1, 1, 12, tzinfo=UTC)


@pytest.fixture(autouse=True)
def _forget_earlier_warnings(caplog: pytest.LogCaptureFixture) -> Iterator[None]:
    """Every test starts as a new process would: with no warning given yet."""
    serializers._warned.clear()
    caplog.set_level(logging.WARNING, logger="modulith.serializers")
    yield
    serializers._warned.clear()


@dataclass(frozen=True)
class Line:
    sku: str
    price: Decimal
    ref: int | str = 0


@dataclass(frozen=True)
class GiftLine(Line):
    message: str = ""


class Point(NamedTuple):
    x: Decimal
    label: str | int


class Address(TypedDict):
    since: date
    code: str | int


class Branch(TypedDict, total=False):
    next: Branch | int
    note: int | str | None


class Color(Enum):
    RED = "red"


class Mixed(Enum):
    ONE = 1
    X = "x"
    HALF = Decimal("0.5")
    PAIR = (1, 2)


class Ratio(Enum):
    HALF = 0.5


class Priority(IntEnum):
    HIGH = 2


class Channel(StrEnum):
    WEB = "web"


T = TypeVar("T")
OrderId = NewType("OrderId", UUID)


@dataclass(frozen=True)
class Page(Generic[T]):
    items: list[T]


def _name(cls: type) -> str:
    return f"{cls.__module__}.{cls.__qualname__}"


def _event(hint: Any, value: Any) -> Any:
    """An event of class ``Published`` whose one field ``f`` is annotated ``hint``."""
    cls = make_dataclass("Published", [("f", hint)], frozen=True)
    cls.__module__ = __name__
    setattr(sys.modules[__name__], cls.__name__, cls)
    return cls(value)


def _receive(data: bytes, cls: type) -> Any:
    return JsonEventSerializer(allowed_event_types=[cls]).deserialize(data, _name(cls))


def _round_trip(event: Any) -> Any:
    return _receive(JsonEventSerializer().serialize(event), type(event))


def _types(value: Any) -> Any:
    """The types in ``value``, all the way down."""
    if isinstance(value, dict):
        return type(value), {(type(k), k): _types(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return type(value), [_types(v) for v in value]
    if isinstance(value, (set, frozenset)):
        return type(value), {type(v) for v in value}
    if hasattr(value, "__dataclass_fields__"):
        return type(value), {n: _types(getattr(value, n)) for n in value.__dataclass_fields__}
    return type(value)


LINE = Line("a", Decimal("1.10"))

SUPPORTED: list[tuple[Any, Any]] = [
    # Abstract containers, the usual annotations of a frozen event.
    (abc.Sequence[Line], [LINE]),
    (typing.Sequence[Line], [LINE]),
    (abc.Iterable[Decimal], [Decimal("1.1")]),
    (abc.Collection[UUID], [ID]),
    (abc.MutableSequence[date], [date(2026, 1, 1)]),
    (abc.Set[UUID], frozenset({ID})),
    (abc.MutableSet[date], {date(2026, 1, 1)}),
    (abc.Mapping[str, Decimal], {"ship": Decimal(2)}),
    (abc.Mapping[UUID, list[Line]], {ID: [LINE]}),
    (abc.MutableMapping[date, Color], {date(2026, 1, 1): Color.RED}),
    (collections.OrderedDict[str, date], collections.OrderedDict(a=date(2026, 1, 1))),
    (abc.Sequence[Line | str], [LINE, "a"]),
    (abc.Sequence[int | str], [5, "5"]),
    (abc.Sequence[Line] | str, [LINE]),
    (abc.Sequence[Line] | str, "a"),
    (abc.Sequence[Line] | None, [LINE]),
    # Named tuples and typed dicts.
    (Point, Point(Decimal("1.5"), "5")),
    (list[Point], [Point(Decimal("1.5"), 5)]),
    (Address, {"since": date(2026, 1, 1), "code": "77"}),
    (abc.Sequence[Address], [{"since": date(2026, 1, 1), "code": 77}]),
    (Branch, {"next": {"next": 1, "note": "5"}, "note": None}),
    (abc.Sequence[Branch | list[Point]], [{"next": {"next": 1}}, [Point(Decimal(1), 2)]]),
    # A union of containers: the items say which one it is.
    (list[date] | list[date | None], [date(2026, 1, 1), None]),
    (abc.Sequence[list[str] | list[date | None]], [[date(2026, 1, 1), None]]),
    (dict[str, int] | dict[str, int | None], {"a": None}),
    (abc.Sequence[list[dict[str, Any]] | list[Line | str]], [[LINE], [{"x": 1}]]),
    # A dict key of one of several types.
    (dict[int | str | None, int], {1: 1}),
    (dict[int | str | None, int], {"a": 1}),
    # A Literal beside another member, in both orders.
    (int | Literal["auto"], "auto"),
    (Literal["auto"] | int, "auto"),
    (Decimal | Literal["market"], "market"),
    (Decimal | Literal["market"], Decimal("1.5")),
    (Literal["market"] | Decimal, "market"),
    (Literal["market"] | Decimal, Decimal("1.5")),
    (float | Literal["inf"], "inf"),
    (float | Literal["inf"], float("inf")),
    (Literal["inf"] | float, float("inf")),
    (Literal[Color.RED] | str, Color.RED),
    (Literal[Color.RED] | str, "red"),
    (date | datetime, NOON),
    (date | datetime, date(2026, 1, 1)),
    # Enums whose members are not all of one JSON type.
    (Mixed, Mixed.ONE),
    (Mixed, Mixed.X),
    (Mixed, Mixed.HALF),
    (Mixed, Mixed.PAIR),
    (dict[Mixed, int], {Mixed.ONE: 1, Mixed.X: 2}),
    (dict[Ratio, int], {Ratio.HALF: 1}),
    # What listeners already received unchanged.
    (list[Line], [Line("a", Decimal(1), "5"), GiftLine("b", Decimal(2), 5, "hi")]),
    (Decimal | str | None, Decimal("1.5")),
    (OrderId | str, ID),
    (dict[Priority, Channel], {Priority.HIGH: Channel.WEB}),
    (tuple[int, Decimal], (1, Decimal(2))),
    (Any, {"a": [1, 2.5, None, True, "x"]}),
]


@pytest.mark.parametrize(("hint", "value"), SUPPORTED, ids=repr)
def test_a_value_that_fits_its_annotation_arrives_unchanged(
    hint: Any, value: Any, caplog: pytest.LogCaptureFixture
) -> None:
    event = _event(hint, value)

    arrived = _round_trip(event)

    assert arrived == event
    assert _types(arrived.f) == _types(value)
    assert caplog.messages == []


@pytest.mark.parametrize(
    ("hint", "value", "expected"),
    [
        (abc.Sequence[Line], (LINE,), [LINE]),
        (abc.Set[int], {1}, frozenset({1})),
        (float, 5, 5.0),
        (datetime | float, 5, 5.0),
        (float | datetime, 5, 5.0),
        (str, Channel.WEB, "web"),
        (int, Priority.HIGH, 2),
    ],
    ids=repr,
)
def test_a_value_may_arrive_as_the_equal_value_its_annotation_names(
    hint: Any, value: Any, expected: Any, caplog: pytest.LogCaptureFixture
) -> None:
    arrived = _round_trip(_event(hint, value)).f

    assert arrived == expected
    assert _types(arrived) == _types(expected)
    assert caplog.messages == []


@pytest.mark.parametrize(
    "value",
    [
        float("nan"),
        datetime(2026, 11, 1, 1, 30, tzinfo=ZoneInfo("America/New_York"), fold=1),
        [NOON.astimezone(ZoneInfo("America/New_York"))],
    ],
    ids=repr,
)
def test_a_value_that_does_not_equal_its_own_copy_is_published_without_a_warning(
    value: Any, caplog: pytest.LogCaptureFixture
) -> None:
    hint = list[datetime] if isinstance(value, list) else type(value)

    arrived = _round_trip(_event(hint, value)).f

    assert json.dumps(arrived, default=str) == json.dumps(value, default=str)
    assert caplog.messages == []


class NumberFirst(Enum):
    UNASSIGNED = 0
    LEGACY = "1"
    PRIMARY = 1


class TextFirst(Enum):
    UNASSIGNED = "none"
    PRIMARY = 1
    LEGACY = "1"


class Padded(Enum):
    ZERO = 0
    PADDED = "001"
    PRIMARY = 1
    ALIAS = PRIMARY


def test_exact_enum_key_precedes_numeric_conversion() -> None:
    event = _event(dict[Padded, int], {Padded.PADDED: 7, Padded.PRIMARY: 9})
    row = b'{"f":{"001":7,"1":9}}'

    assert _receive(row, type(event)) == event
    assert JsonEventSerializer().serialize(event) == row
    assert _receive(b'{"f":{"01":9}}', type(event)).f == {Padded.PRIMARY: 9}
    shape = serializers._Shape(Padded)
    assert isinstance(shape, serializers._EnumShape)
    assert shape.ambiguous_keys == {}


@pytest.mark.parametrize(
    ("hint", "kept", "ambiguous"),
    [
        pytest.param(dict[NumberFirst, int], NumberFirst.PRIMARY, NumberFirst.LEGACY),
        pytest.param(dict[TextFirst, int], TextFirst.LEGACY, TextFirst.PRIMARY),
    ],
)
def test_ambiguous_enum_keys_keep_the_legacy_reading(
    hint: Any, kept: Enum, ambiguous: Enum
) -> None:
    event = _event(hint, {kept: 99})
    row = b'{"f":{"1":99}}'

    shape = serializers._Shape(type(kept))
    assert isinstance(shape, serializers._EnumShape)
    assert shape.ambiguous_keys == {"1": kept}
    assert isinstance(shape.ambiguous_keys, types.MappingProxyType)
    assert _receive(row, type(event)) == event
    assert JsonEventSerializer().serialize(event) == row
    with pytest.raises(TypeError, match=r"dict key.*would be read as"):
        JsonEventSerializer().serialize(_event(hint, {ambiguous: 99}))


@dataclass(frozen=True)
class Versioned:
    version: typing.ClassVar[int] = 1


def test_empty_dataclass_stores_no_class_constants() -> None:
    empty = Versioned()
    nested = _event(Versioned, empty)
    assert JsonEventSerializer().serialize(empty) == b"{}"
    assert JsonEventSerializer().serialize(nested) == b'{"f":{}}'
    assert _round_trip(empty) == empty
    assert _round_trip(nested) == nested


def test_stored_class_constants_are_ignored_at_any_depth(caplog: pytest.LogCaptureFixture) -> None:
    nested = _event(Versioned, Versioned())
    assert _receive(b'{"version":1}', Versioned) == Versioned()
    assert _receive(b'{"f":{"version":2}}', type(nested)) == nested
    assert Versioned.version == 1
    assert caplog.messages == []

    assert _receive(b'{"version":1,"extra":2}', Versioned) == Versioned()
    assert len(caplog.messages) == 1
    assert "'extra'" in caplog.messages[0] and "'version'" not in caplog.messages[0]
    with pytest.raises(TypeError, match="'extra'"):
        _receive(b'{"f":{"version":1,"extra":2}}', type(nested))


@pytest.mark.parametrize("value", [{"id": 3}, 3])
def test_bare_dict_preserves_a_copy_of_a_union_envelope(value: Any) -> None:
    original = _event(dict | int, value)
    envelope = json.loads(JsonEventSerializer().serialize(original))["f"]
    assert "__modulith_union_type__" in envelope
    assert _round_trip(original) == original
    assert _round_trip(_event(dict, envelope)).f == envelope


def test_dict_preserves_copied_tags_and_reads_a_narrowed_union() -> None:
    hint = dict[str, Any]
    original = _event(hint | int, {"id": 3})
    stored = JsonEventSerializer().serialize(original)
    envelope = json.loads(stored)["f"]
    audit = _event(hint, envelope)

    assert _receive(stored, type(audit)).f == {"id": 3}
    assert _round_trip(audit) == audit
    assert _round_trip(_event(list[hint], [envelope])).f == [envelope]
    union = _event(hint | int, envelope)
    copied = JsonEventSerializer().serialize(union)
    assert _receive(copied, type(union)) == union
    narrowed = _event(hint, envelope)
    assert _receive(copied, type(narrowed)) == narrowed


def test_dict_preserves_an_envelope_with_a_scalar_value() -> None:
    hint = dict[str, Any]
    envelope = {"__modulith_union_type__": repr(hint), "value": 3}
    assert _round_trip(_event(hint, envelope)).f == envelope
    assert _round_trip(_event(hint, {**envelope, "value": envelope})).f["value"] == envelope


MaybeId = TypeAliasType("MaybeId", UUID | None)
MaybeList = TypeAliasType("MaybeList", list[UUID] | None)


@pytest.mark.parametrize("hint", [int | MaybeId, MaybeId | int])
@pytest.mark.parametrize("value", [ID, 7, None])
def test_optional_alias_as_union_member(hint: Any, value: Any) -> None:
    event = _event(hint, value)
    wire = JsonEventSerializer().serialize(event)
    if value is not None:
        expected = "MaybeId" if value == ID else "builtins.int"
        assert json.loads(wire)["f"]["__modulith_union_type__"] == expected
    assert _receive(wire, type(event)) == event


@pytest.mark.parametrize("hint", [list[str] | MaybeList, MaybeList | list[str]])
@pytest.mark.parametrize(
    ("value", "tag"),
    [([UUID(int=10)], "MaybeList"), ([str(UUID(int=10))], "list[str]")],
)
def test_optional_alias_competes_with_other_lists(
    hint: Any, value: Any, tag: str, caplog: pytest.LogCaptureFixture
) -> None:
    event = _event(hint, value)
    wire = JsonEventSerializer().serialize(event)
    assert json.loads(wire)["f"]["__modulith_union_type__"] == tag
    assert _receive(wire, type(event)) == event
    assert caplog.messages == []


# Refused when published


@dataclass(frozen=True)
class Basket:
    lines: list[Line]


@dataclass(frozen=True)
class Order:
    order_id: str
    baskets: dict[str, Basket]


class Renamed:
    """Its ``__init__`` does not take the attribute it stores."""

    def __init__(self, amount: Decimal) -> None:
        self.total = amount


REFUSED: list[tuple[Any, Any, str]] = [
    (
        date,
        "soon",
        f"cannot JSON-serialize {__name__}.Published.f: it is annotated date and holds a value of "
        "type str, 'soon', which cannot be read back as date. Annotate the type it holds, or "
        "convert it before publishing",
    ),
    (UUID, "nope", "Published.f: it is annotated UUID and holds a value of type str,"),
    (int | date, "soon", "Published.f: it is annotated int and holds a value of type str,"),
    (abc.Sequence[Decimal], ["n/a"], "Published.f[0]: it is annotated Decimal and holds a value"),
    (Decimal | None, ["n/a"], "Published.f: it is annotated decimal.Decimal | None and holds a"),
    (
        collections.OrderedDict[float, int],
        collections.OrderedDict([(True, 1)]),
        "Published.f.keys(): it is annotated float and holds a value of type bool, True,",
    ),
    (Any, timedelta(1), "Published.f: a timedelta has no JSON form. Publish str, int, float,"),
    (time, time(1), "Published.f: a time has no JSON form."),
    (dict[str, Any], {"a": [b"x"]}, "Published.f['a'][0]: a bytes has no JSON form."),
    (dict[Any, int], {(1, 2): 1}, "Published.f.keys(): a dict key of type tuple has no JSON form."),
    (dict[Any, int], {1: 1, "1": 2}, "Published.f: two of its keys have the same JSON text."),
    (dict[str, int], LINE, "Published.f: it is annotated dict[str, int] and holds a value of type"),
    (list[int | str], [[1]], "Published.f[0]: it is annotated int and holds a value of type list,"),
]


@pytest.mark.parametrize(("hint", "value", "message"), REFUSED, ids=repr)
def test_a_value_that_cannot_be_read_back_is_refused_when_published(
    hint: Any, value: Any, message: str
) -> None:
    with pytest.raises(TypeError) as error:
        JsonEventSerializer().serialize(_event(hint, value))

    assert message in str(error.value)


def test_a_value_is_refused_also_after_a_warning_about_its_field(
    caplog: pytest.LogCaptureFixture,
) -> None:
    JsonEventSerializer().serialize(_event(dict[str, int], {"a": Decimal(5)}))
    assert len(caplog.messages) == 1

    with pytest.raises(TypeError, match=r"Published\.f: it is annotated dict\[str, int\]"):
        JsonEventSerializer().serialize(_event(dict[str, int], LINE))


def test_the_refusal_says_where_in_the_event_the_value_is() -> None:
    lines = [LINE, Line("b", timedelta(1))]  # type: ignore[arg-type]

    with pytest.raises(TypeError) as error:
        JsonEventSerializer().serialize(Order("o-1", {"main": Basket(lines)}))

    assert (
        f"cannot JSON-serialize {_name(Order)}.baskets['main'].lines[1].price: a timedelta"
        in str(error.value)
    )


def test_an_event_its_own_init_cannot_rebuild_is_refused_when_published() -> None:
    with pytest.raises(TypeError) as error:
        JsonEventSerializer().serialize(Renamed(Decimal(1)))

    assert f"cannot JSON-serialize {_name(Renamed)}: no listener could rebuild it" in str(
        error.value
    )
    assert "must accept every stored field by name" in str(error.value)


# Accepted, with a warning


@dataclass(frozen=True)
class Shipped:
    order_id: str
    at: Moment


class Unsummed:
    """Computes ``total`` again whenever a copy is built."""

    def __init__(self, total: int, rate: int = 2) -> None:
        self.total = total * rate
        self.rate = rate


def test_a_field_type_imported_for_type_checking_only_is_named_once(
    caplog: pytest.LogCaptureFixture,
) -> None:
    for _ in range(3):
        arrived = _round_trip(Shipped("o-1", NOON))

    assert arrived.at == NOON.isoformat()
    assert caplog.messages == [
        f"{_name(Shipped)}.at holds a value of type datetime, but listeners receive str once the "
        "event is stored or sent to a broker: its annotation 'Moment' does not resolve at "
        "runtime. Import its names outside `if TYPE_CHECKING:`."
    ]


@pytest.mark.parametrize(
    ("hint", "value", "arrives", "where", "why"),
    [
        (Any, NOON, NOON.isoformat(), "f", "receive str"),
        (Any, (1, 2), [1, 2], "f", "receive list"),
        (dict, {"a": [NOON]}, {"a": [NOON.isoformat()]}, "f[...][...]", "receive str"),
        (dict, {ID: 1}, {str(ID): 1}, "f.keys()", "holds a value of type UUID"),
        (
            Page[Decimal],
            Page([Decimal(1)]),
            {"items": ["1"]},
            "f",
            "dataclasses without type parameters",
        ),
        (int, Decimal(5), 5, "f", "it is annotated int. Annotate the type it holds"),
        (Decimal, 5, Decimal(5), "f", "receive Decimal"),
        (
            abc.Mapping[str, str | Decimal],
            {"a": "1.5", "b": Decimal("1.5")},
            {"a": "1.5", "b": "1.5"},
            "f[...]",
            "below an abstract collection",
        ),
        (
            abc.Sequence[dict[str, int] | dict[int, int]],
            [{2: 1}, {"2": 1}],
            [{"2": 1}, {"2": 1}],
            "f[...].keys()",
            "receive str",
        ),
        (dict[int | str | None, int], {None: 1}, {"null": 1}, "f.keys()", "receive str"),
        (abc.Mapping[int | str, int], {1: 1}, {"1": 1}, "f.keys()", "receive str"),
        (abc.Sequence[Line], [{"sku": "a"}], [{"sku": "a"}], "f", "does not fit its annotation"),
        (Point, (Decimal("1.5"), "m"), Point(Decimal("1.5"), "m"), "f", "receive Point"),
        (abc.Sequence[Point], [("1.5", "m", "extra")], [["1.5", "m", "extra"]], "f[...]", "Point"),
        (
            collections.defaultdict[str, int],
            collections.defaultdict(int, a=1),
            {"a": 1},
            "f",
            "receive dict",
        ),
    ],
    ids=repr,
)
def test_a_value_that_arrives_as_something_else_is_published_with_one_warning(
    hint: Any, value: Any, arrives: Any, where: str, why: str, caplog: pytest.LogCaptureFixture
) -> None:
    event = _event(hint, value)

    for _ in range(2):
        arrived = _round_trip(event).f

    assert (arrived, type(arrived)) == (arrives, type(arrives))
    assert len(caplog.messages) == 1
    assert caplog.messages[0].startswith(f"{__name__}.Published.{where} ")
    assert why in caplog.messages[0]


def test_a_field_computed_again_for_every_copy_is_named(caplog: pytest.LogCaptureFixture) -> None:
    arrived = _round_trip(Unsummed(5))

    assert arrived.total == 20
    assert len(caplog.messages) == 1
    assert caplog.messages[0].startswith(
        f"{_name(Unsummed)}.total reads back with another value: __init__ or __post_init__"
    )


# Data written by earlier releases

# A payload of 0.13.2 for an event with one field ``f``: its annotation, its JSON
# (``@`` is this module) and what it holds.
STORED: list[tuple[Any, str, Any]] = [
    (
        list[Line],
        '[{"price":"1.10","ref":{"__modulith_union_type__":"builtins.int","value":0},"sku":"a"},'
        '{"__modulith_union_type__":"@.GiftLine","value":{"message":"hi","price":"2",'
        '"ref":{"__modulith_union_type__":"builtins.str","value":"5"},"sku":"b"}}]',
        [LINE, GiftLine("b", Decimal(2), "5", "hi")],
    ),
    (
        Decimal | str | None,
        '{"__modulith_union_type__":"decimal.Decimal","value":"1.5"}',
        Decimal("1.5"),
    ),
    (
        OrderId | str,
        '{"__modulith_union_type__":"@.OrderId","value":"6ba7b810-9dad-11d1-80b4-00c04fd430c8"}',
        ID,
    ),
    (
        dict[UUID, tuple[date, bool]],
        '{"6ba7b810-9dad-11d1-80b4-00c04fd430c8":["2026-01-01",true]}',
        {ID: (date(2026, 1, 1), True)},
    ),
    (
        tuple[int | str, int],
        '[{"__modulith_union_type__":"builtins.int","value":5},1]',
        (5, 1),
    ),
    (dict[int, float], '{"2":0.1,"10":0.2}', {10: 0.2, 2: 0.1}),
    (dict[float, int], '{"1.5":1,"Infinity":2}', {float("inf"): 2, 1.5: 1}),
    (
        Literal["market"] | Decimal,
        '{"__modulith_union_type__":"typing.Literal[\'market\']","value":"market"}',
        "market",
    ),
    (abc.Sequence[int | str], '[5,"5"]', [5, "5"]),
    # Listeners received these as the raw JSON.
    (abc.Sequence[Line], '[{"price":"1.10","ref":0,"sku":"a"}]', [LINE]),
    (abc.Sequence[Line] | None, '[{"price":"1.10","ref":0,"sku":"a"}]', [LINE]),
    (
        abc.Sequence[Line] | str,
        '{"__modulith_union_type__":"collections.abc.Sequence[@.Line]",'
        '"value":[{"price":"1.10","ref":0,"sku":"a"}]}',
        [LINE],
    ),
    (abc.Mapping[str, Decimal], '{"ship":"2"}', {"ship": Decimal(2)}),
    (abc.Set[UUID], '["6ba7b810-9dad-11d1-80b4-00c04fd430c8"]', frozenset({ID})),
    (Point, '["1.5","5"]', Point(Decimal("1.5"), "5")),
    (
        Address,
        '{"code":{"__modulith_union_type__":"builtins.str","value":"77"},"since":"2026-01-01"}',
        {"since": date(2026, 1, 1), "code": "77"},
    ),
    (
        abc.Sequence[Address],
        '[{"code":"77","since":"2026-01-01"}]',
        [{"since": date(2026, 1, 1), "code": "77"}],
    ),
    # No listener could receive these at all.
    (Mixed, '"x"', Mixed.X),
    (Mixed, "[1,2]", Mixed.PAIR),
    (dict[Ratio, int], '{"0.5":1}', {Ratio.HALF: 1}),
]

# Its tag named another member of the union, so no listener could receive it.
MISTAGGED: list[tuple[Any, str, Any]] = [
    (
        Decimal | Literal["market"],
        '{"__modulith_union_type__":"decimal.Decimal","value":"market"}',
        "market",
    ),
    (
        int | Literal["auto"],
        '{"__modulith_union_type__":"builtins.int","value":"auto"}',
        "auto",
    ),
]


@pytest.mark.parametrize(("hint", "stored", "value"), [*STORED, *MISTAGGED], ids=repr)
def test_a_payload_stored_by_an_earlier_release_is_read(hint: Any, stored: str, value: Any) -> None:
    event = _event(hint, value)

    arrived = _receive(f'{{"f":{stored}}}'.replace("@", __name__).encode(), type(event))

    assert arrived == event
    assert _types(arrived.f) == _types(value)


@pytest.mark.parametrize(("hint", "stored", "value"), STORED, ids=repr)
def test_an_earlier_release_still_finds_the_bytes_it_would_have_written(
    hint: Any, stored: str, value: Any
) -> None:
    data = JsonEventSerializer().serialize(_event(hint, value))

    assert data.decode() == f'{{"f":{stored}}}'.replace("@", __name__)


@pytest.mark.parametrize(
    "tag",
    [
        "typing.List[typing.Optional[decimal.Decimal]]",  # Python 3.11 to 3.13
        "typing.List[decimal.Decimal | None]",  # Python 3.14
    ],
)
def test_a_union_tag_is_read_as_any_python_version_spells_it(tag: str) -> None:
    hint = typing.List[typing.Optional[Decimal]] | str  # noqa: UP006, UP045
    stored = {"f": {"__modulith_union_type__": tag, "value": ["1", None]}}

    arrived = _receive(json.dumps(stored).encode(), type(_event(hint, "")))

    assert arrived.f == [Decimal(1), None]


# Data written by a newer version of the application


class PlainOrder:
    def __init__(self, order_id: str) -> None:
        self.order_id = order_id


class OpenOrder:
    def __init__(self, order_id: str, **extra: Any) -> None:
        self.order_id = order_id
        self.extra = extra


@pytest.mark.parametrize("cls", [Shipped, PlainOrder])
def test_a_stored_field_the_event_class_does_not_declare_is_left_out(
    cls: type, caplog: pytest.LogCaptureFixture
) -> None:
    stored = {"order_id": "o-1", "gift": True, "wrap": "red"}
    if cls is Shipped:
        stored["at"] = "soon"

    for _ in range(3):
        arrived = _receive(json.dumps(stored).encode(), cls)

    assert arrived.order_id == "o-1"
    assert not hasattr(arrived, "gift")
    assert caplog.messages == [
        f"{_name(cls)}: ignored stored field(s) this version of the class does not declare: "
        "'gift', 'wrap'. A newer version of the application wrote them, or they were removed "
        "from the class."
    ]


def test_an_event_class_that_takes_any_field_receives_the_undeclared_ones() -> None:
    assert _receive(b'{"order_id":"o-1","gift":true}', OpenOrder).extra == {"gift": True}


def test_an_undeclared_field_of_a_nested_value_is_an_error() -> None:
    stored = b'{"lines":[{"sku":"a","price":"1","gift":true}]}'

    with pytest.raises(TypeError, match=r"cannot decode .*\.Basket\.lines\[0\]: .*'gift'"):
        _receive(stored, Basket)


def test_a_declared_field_missing_from_the_stored_event_is_an_error() -> None:
    with pytest.raises(TypeError, match=r"cannot decode .*\.PlainOrder: .*'order_id'"):
        _receive(b'{"id":"o-1"}', PlainOrder)


@pytest.mark.parametrize(
    ("stored", "message"),
    [
        (
            '{"lines":[{"sku":"a","price":"1"},{"sku":"b","price":"free"}]}',
            "@.Basket.lines[1].price: a stored str is not a valid Decimal",
        ),
        ("[1]", "@.Basket: the payload is not a JSON object"),
        ("{", "@.Basket: Expecting property name"),
    ],
)
def test_a_decode_error_names_the_event_and_the_field(stored: str, message: str) -> None:
    with pytest.raises((ValueError, ArithmeticError)) as error:  # as the original error is
        _receive(stored.encode(), Basket)

    assert f"cannot decode {message}".replace("@", __name__) in str(error.value)


# Annotations are worked out once


@dataclass(frozen=True)
class Parcel:
    size: Dimensions  # type: ignore[name-defined]  # noqa: F821
    at: datetime


def test_annotations_are_resolved_once_per_class(monkeypatch: pytest.MonkeyPatch) -> None:
    resolved: list[Any] = []
    get_type_hints = typing.get_type_hints

    def counting(obj: Any, **options: Any) -> dict[str, Any]:
        resolved.append(obj)
        return get_type_hints(obj, **options)

    monkeypatch.setattr(typing, "get_type_hints", counting)
    item = make_dataclass("Item", [("price", Decimal)], frozen=True)
    event = _event(list[item], [item(Decimal(1))] * 50)  # type: ignore[valid-type]

    for _ in range(3):
        _round_trip(event)

    assert resolved == [type(event), item]


def test_an_annotation_whose_name_is_defined_later_is_used_from_then_on(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    before = _round_trip(Parcel(Point(Decimal(1), "m"), NOON))
    monkeypatch.setitem(globals(), "Dimensions", Point)
    after = _round_trip(Parcel(Point(Decimal(1), "m"), NOON))

    assert before == Parcel(["1", "m"], NOON)
    assert after == Parcel(Point(Decimal(1), "m"), NOON)


# Through the outbox


@dataclass(frozen=True)
class Invoice:
    lines: abc.Sequence[Line]
    due: date


@pytest.mark.asyncio
async def test_a_listener_behind_the_outbox_receives_the_event_or_publish_raises(
    tmp_path: Path,
) -> None:
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'outbox.db'}")
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    store = PostgresPublicationStore(engine=engine)
    received: list[Invoice] = []

    async def collect(invoice: Invoice) -> None:
        received.append(invoice)

    async def publish_and_commit(invoice: Invoice) -> None:
        async with async_sessionmaker(engine)() as session:
            token = outbox.bind_session(session)
            try:
                await publish(invoice)
                await session.commit()
            finally:
                outbox.unbind_session(token)

    try:
        outbox.configure(
            store, JsonEventSerializer(allowed_event_types=[Invoice]), start_loop=False
        )
        _runtime.configure(package="contracttest", auto_discover=False)
        _runtime.ensure_bootstrapped()
        assert _runtime.event_bus is not None
        _runtime.event_bus.register(Invoice, collect)
        invoice = Invoice([LINE], date(2026, 1, 31))

        await publish_and_commit(invoice)
        with pytest.raises(TypeError, match=r"Invoice\.due: it is annotated date"):
            await publish_and_commit(Invoice([LINE], "soon"))  # type: ignore[arg-type]
        await store.wait_for_dispatch()

        assert received == [invoice]
        async with engine.connect() as connection:
            rows = await connection.execute(select(EventPublicationRow.completed_at))
            assert [completed is not None for (completed,) in rows] == [True]
    finally:
        await outbox.shutdown()
        await store.dispose()
        await engine.dispose()
        _runtime._reset_for_testing()
        outbox._reset_for_testing()
