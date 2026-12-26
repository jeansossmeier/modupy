"""Wire compatibility with modupy 0.13.2's JSON event serializer.

Rolling deploys and rollbacks run 0.13.2 and current code side by side, and
outbox rows 0.13.2 wrote are decoded later. ``GOLDEN`` records, for every event
in the corpus below, what 0.13.2 did: the bytes its ``serialize`` wrote, and
what its ``deserialize`` built from those bytes (in the type-aware ``canon``
form). ``LEGACY_GOLDEN`` does the same for hand-written rows in the shapes older
versions wrote (union values without a type tag) and for odd dict keys. Both
were recorded once with the 0.13.2 serializer.

The tests assert that the current serializer writes 0.13.2's bytes and that the
current decoder reads 0.13.2's bytes as 0.13.2 did, except for the cases listed
in ``WIRE_CHANGES``, ``DECODE_CHANGES`` and ``LEGACY_CHANGES``, each with its
reason. No listed case may be one 0.13.2 round-tripped: a change is allowed
only where 0.13.2 lost data, changed a value or could never decode it, or for
an event in ``UPGRADE_REFUSALS``. ``REFUSED`` lists the events ``serialize``
refuses, which must be ones no consumer of this release decodes, and
``UPGRADE_REFUSALS`` the refused events a 0.13.2 consumer did deliver, which
the upgrade note lists. ``LOSSY`` lists the events that publish but do not
decode back equal, each with its reason.
"""

from __future__ import annotations

import abc
import collections
import collections.abc as cabc
import dataclasses
import json
import math
import typing
from dataclasses import InitVar, dataclass, field
from datetime import UTC, date, datetime, time, timedelta, timezone
from decimal import Decimal
from enum import Enum, Flag, IntEnum, StrEnum
from typing import Any, Generic, Literal, NewType, Optional, TypedDict, TypeVar, Union
from uuid import UUID

import pytest
from typing_extensions import TypeAliasType

from modulith.serializers import JsonEventSerializer

U1 = UUID("12345678-1234-5678-1234-567812345678")
U2 = UUID("87654321-4321-8765-4321-876543218765")
DT = datetime(2024, 5, 6, 7, 8, 9, 123456)
DT_UTC = datetime(2024, 5, 6, 7, 8, 9, tzinfo=UTC)
DT_IST = datetime(2024, 5, 6, 7, 8, 9, tzinfo=timezone(timedelta(hours=5, minutes=30)))
D = date(2024, 5, 6)


class Color(Enum):
    RED = "red"
    BLUE = "blue"


class Level(Enum):
    LOW = 1
    HIGH = 2


class Prio(IntEnum):
    P1 = 1
    P2 = 2


class Mood(StrEnum):
    HAPPY = "happy"
    SAD = "sad"


class Perm(Flag):
    R = 1
    W = 2


class Pair(Enum):
    A = (1, 2)
    B = (3, 4)


class Money(Enum):
    ONE = Decimal("1.00")
    TWO = Decimal("2.00")


class Mixed(Enum):
    ONE = 1
    TWO = "two"


UserId = NewType("UserId", int)
OrderId = NewType("OrderId", UUID)
Sku = NewType("Sku", str)


@dataclass(frozen=True)
class Item:
    sku: str
    qty: int
    price: Decimal


@dataclass(frozen=True)
class SpecialItem(Item):
    discount: Decimal


@dataclass
class Other:
    name: str


@dataclass
class Labelled:
    label: int | str


class Shape(abc.ABC):
    @abc.abstractmethod
    def area(self) -> float: ...


@dataclass
class Circle(Shape):
    r: float

    def area(self) -> float:
        return 3.14 * self.r * self.r


class PlainBase:
    pass


@dataclass
class PlainChild(PlainBase):
    x: int


class Settings:
    """An annotated class that is not a dataclass: decode hands a dict under it over as is."""

    retries: int
    when: datetime


class TD(TypedDict):
    n: int
    when: datetime
    either: int | str


class TDPlain(TypedDict):
    ratio: float
    either: int | str


IntOrStr = TypeAliasType("IntOrStr", int | str)
ItemOrDates = TypeAliasType("ItemOrDates", Item | list[date])
T = TypeVar("T")


@dataclass
class Box(Generic[T]):
    item: T


CASES: list[tuple[str, type, Any]] = []


def case(name: str, hint: Any, *values: Any) -> None:
    """One single-field event class ``name`` with field ``v: hint``, one case per value."""
    cls = dataclasses.make_dataclass(name, [("v", hint)])
    cls.__module__ = __name__  # make_dataclass takes module= only from Python 3.12
    globals()[name] = cls
    for i, value in enumerate(values):
        CASES.append((f"{name}[{i}]", cls, cls(value)))


# scalars
case("C_int", int, 0, -5, 2**70, 1.5, True, "7", 2.0)
case("C_float", float, 1.5, 3, float("inf"), Decimal("1.5"), Decimal("0.1"), "1.5")
case("C_str", str, "x", "", 5, U1)
case("C_bool", bool, True, False, "true", 1)
case("C_int_dec", int, Decimal("5"), Decimal("1.5"))
case("C_int_bad", int, "abc")
case("C_decimal", Decimal, Decimal("1.10"), Decimal("-0"), Decimal("1E+3"))
case("C_decimal_dict", Decimal, {"a": 1})
case("C_uuid", UUID, U1)
case("C_datetime", datetime, DT, DT_UTC, DT_IST, D)
case("C_date", date, D, DT, DT_UTC)
case("C_time", time, time(1, 2))
case("C_timedelta", timedelta, timedelta(seconds=5))
case("C_bytes", bytes, b"ab")
# enums
case("C_color", Color, Color.RED, "red")
case("C_color_bad", Color, "green")
case("C_level", Level, Level.HIGH, "2")
case("C_prio", Prio, Prio.P2)
case("C_mood", Mood, Mood.SAD)
case("C_perm", Perm, Perm.R | Perm.W, Perm.R)
case("C_pair", Pair, Pair.B)
case("C_money", Money, Money.TWO)
case("C_mixed", Mixed, Mixed.ONE, Mixed.TWO)
# literal / newtype
case("C_lit_s", Literal["a", "b"], "a")
case("C_lit_i", Literal[1, 2], 2)
case("C_userid", UserId, UserId(5))
case("C_orderid", OrderId, OrderId(U1))
case("C_sku", Sku, Sku("abc"))
# optional
case("C_opt_int", Optional[int], None, 3, "7", "abc", 1.5)  # noqa: UP045
case("C_opt_float", Optional[float], Decimal("2.5"))  # noqa: UP045
case("C_opt_dt", Optional[datetime], None, DT_UTC)  # noqa: UP045
case("C_opt_item", Optional[Item], None, Item("a", 1, Decimal("2")))  # noqa: UP045
case("C_opt_color", Optional[Color], None, Color.BLUE)  # noqa: UP045
case("C_opt_dec", Optional[Decimal], Decimal("3.3"))  # noqa: UP045
case("C_opt_date", Optional[date], D, DT)  # noqa: UP045
case("C_opt_list_item", Optional[list[Item]], [Item("a", 1, Decimal("2"))], None)  # noqa: UP045
case("C_opt_level", Optional[Level], Level.LOW)  # noqa: UP045
# A value X's decode rejects under Optional[X]: 0.13.2 sent it, and its consumers
# delivered it unchanged; Optional[X] now decodes like X (see UPGRADE_REFUSALS).
case("C_opt_bad_uuid", Optional[UUID], "legacy-ref-17")  # noqa: UP045
# A UUID field holding a value that is no string: refused with TypeError.
case("C_uuid_not_str", UUID, 5, [1], True, {"a": 1})
case("C_opt_uuid_not_str", Optional[UUID], 5)  # noqa: UP045
case("L_uuid_not_str", list[UUID], [5])
case("U_uuid_int_float", UUID | int, 1.5)
case("C_opt_bad_dt", Optional[datetime], "yesterday")  # noqa: UP045
case("C_opt_bad_date", Optional[date], "soon")  # noqa: UP045
case("C_opt_bad_color", Optional[Color], "green")  # noqa: UP045
case("C_opt_bad_level", Optional[Level], "x")  # noqa: UP045
case("C_opt_bad_dec", Optional[Decimal], "n/a")  # noqa: UP045
case("C_opt_bad_item", Optional[Item], Other("n"))  # noqa: UP045
case("C_opt_bad_items", Optional[list[Item]], [Other("n")])  # noqa: UP045
case("C_opt_bad_ints", Optional[list[int]], ["a"])  # noqa: UP045
# unions
case("U_int_str", int | str, 7, "7", "x", Decimal("5"))
case("U_str_int", str | int, 7, "7")
case("U_int_dt", int | datetime, 7, DT_UTC)
case("U_dt_int", datetime | int, 7, DT_UTC)
case("U_dec_int", Decimal | int, Decimal("1.5"), 3)
case("U_int_dec", int | Decimal, Decimal("1.5"), 3)
case("U_int_float", int | float, 1.5, 1)
case("U_float_int", float | int, 1.5, 1)
case("U_uuid_str", UUID | str, U1, "abc")
case("U_date_dt", date | datetime, DT, D)
case("U_dt_date", datetime | date, DT, D)
case("U_listint_liststr", list[int] | list[str], [1, 2], ["1", "2"], ["a"], [])
case("U_dict_int_str", dict[str, int] | dict[str, str], {"a": 1}, {"a": "x"})
case("U_item_other", Item | Other, Item("a", 1, Decimal("2")), Other("n"))
case("U_item_int", Item | int, Item("a", 1, Decimal("2")), 4)
case("U_lit_int", Literal["a"] | int, "a", 4)
case("U_userid_str", UserId | str, UserId(3), "x")
case("U_bool_int", bool | int, True, 1)
case("U_int_bool", int | bool, True, 1)
case("U_tuple_list", tuple[int, int] | list[int], (1, 2), [1, 2])
case("U_set_list", set[int] | list[int], {1, 2}, [1, 2])
case("U_color_level", Color | Level, Color.RED, Level.LOW)
case("U_item_special_other", Item | Other, SpecialItem("a", 1, Decimal("2"), Decimal("1")))
case("U_typing_union", Union[int, str, None], 3, "s", None)  # noqa: UP007
# An Optional of an alias of a union: serialize tags the value with that union's
# member, the bytes of the union written out, which 0.13.2's decode refused.
case("U_alias_int_str", IntOrStr, 7, "x")
case("U_opt_alias_int_str", Optional[IntOrStr], 7, "x", None)  # noqa: UP045
case("U_opt_alias_item_dates", Optional[ItemOrDates], Item("a", 1, Decimal("2")), [D], None)  # noqa: UP045
case("L_opt_alias_int_str", list[Optional[IntOrStr]], [7, None, "x"])  # noqa: UP045
case("D_opt_alias_int_str", dict[str, Optional[IntOrStr]], {"a": 7, "b": None})  # noqa: UP045
# containers
case("L_int", list[int], [1, 2])
case("L_dec", list[Decimal], [Decimal("1"), Decimal("2.5")])
case("L_float_dec", list[float], [Decimal("1.5")])
case("L_dt", list[datetime], [DT, DT_UTC])
case(
    "L_item",
    list[Item],
    [Item("a", 1, Decimal("2")), SpecialItem("b", 2, Decimal("3"), Decimal("1"))],
)
case("L_list_item", list[list[Item]], [[Item("a", 1, Decimal("2"))]])
case("L_opt_int", list[Optional[int]], [1, None])  # noqa: UP045
case("L_int_str", list[int | str], [1, "a"])
case("L_int_tuple", list[int], (1, 2))
case("L_int_set", list[int], {1, 2})
# Sets hold only elements whose hash, and so iteration order, is the same in
# every process: str hashes are salted per process.
case("S_int", set[int], {1, 2})
case("S_uuid", set[UUID], {U1, U2})
case("S_frozen_str", frozenset[str], frozenset({"a"}))
case("S_bare", set, {(1, 2), 3})
case("S_bare_frozen", frozenset, frozenset({1, 2.5}))
case("S_int_list", set[int], [1, 2])
case("S_frozen_set", frozenset[int], {1, 2})
case("T_int_str", tuple[int, str], (1, "a"))
case("T_var", tuple[int, ...], (1, 2, 3))
case("T_date_dec", tuple[date, Decimal], (D, Decimal("1.1")))
case("T_bare", tuple, (1, "a", None))
case("T_arity", tuple[int, int], (1, 2, 3))
case("T_arity_dt", tuple[int, int], (1, 2, DT))
case("T_arity_bad", tuple[int, int], (1, 2, Item("a", "abc", Decimal("1"))))  # type: ignore[arg-type]
case("T_list", tuple[int, ...], [1, 2])
case("T_int_str_u", tuple[int | str, ...], (1, "a"))
case("D_str_int", dict[str, int], {"a": 1})
case("D_int_str", dict[int, str], {1: "a", -2: "b"})
case("D_uuid_dec", dict[UUID, Decimal], {U1: Decimal("1.1")})
case("D_color_int", dict[Color, int], {Color.RED: 1})
case("D_level_int", dict[Level, int], {Level.HIGH: 1})
case("D_prio_int", dict[Prio, int], {Prio.P1: 1})
case("D_bool_str", dict[bool, str], {True: "t", False: "f"})
case("D_float_str", dict[float, str], {1.5: "a", 2.0: "b"})
case("D_date_int", dict[date, int], {D: 1})
case("D_dt_int", dict[datetime, int], {DT_UTC: 1})
case("D_dec_int", dict[Decimal, int], {Decimal("1.5"): 1})
case("D_int_key_bad", dict[int, str], {"a": "x"}, {True: "x"})
case("D_union_key", dict[int | str, int], {1: 1, "a": 2})
# A union key carries no tag: it decodes as the first member that takes its string.
case("D_int_str_key", dict[int | str, str], {"1": "a"}, {1: "a"}, {"a": "b"})
case("D_str_int_key", dict[str | int, str], {1: "a"}, {"1": "a"})
case("D_optint_key", dict[Optional[int], str], {None: "n", 1: "a"}, {None: "n"})  # noqa: UP045
case("D_optstr_key", dict[Optional[str], int], {None: 1, "a": 2}, {None: 1})  # noqa: UP045
# A key no member of its key type decodes: 0.13.2 delivered its string.
case("D_optint_key_bad", dict[Optional[int], str], {"abc": "x"}, {1.5: "x"})  # noqa: UP045
case("D_optuuid_key_bad", dict[Optional[UUID], str], {"bogus": "x"})  # noqa: UP045
case("D_optdate_key_bad", dict[Optional[date], str], {5: "x"})  # noqa: UP045
case("D_optcolor_key_bad", dict[Optional[Color], str], {"zzz": "x"})  # noqa: UP045
case("D_uuid_int_key_bad", dict[UUID | int, str], {"bogus": "x"})
# A Decimal key type raises InvalidOperation, not ValueError, on a string it cannot parse.
case("D_dec_str_key", dict[Decimal | str, str], {"bogus": "x"})
case("D_optdec_key", dict[Optional[Decimal], str], {None: "x"})  # noqa: UP045
case("D_str_list_item", dict[str, list[Item]], {"k": [Item("a", 1, Decimal("2"))]})
case("D_nested", dict[str, dict[int, Decimal]], {"k": {1: Decimal("2")}})
case("D_userid_int", dict[UserId, int], {UserId(4): 1})
case("D_str_any_dt", dict[str, Any], {"a": DT})
case("D_str_any_ok", dict[str, Any], {"a": 1, "b": [1, "x"], "c": {"d": None}})
case("D_str_any_dc", dict[str, Any], {"a": Labelled(1)})
case("D_str_any_bad", dict[str, Any], {"a": Item("a", "abc", Decimal("1"))})  # type: ignore[arg-type]
case("D_mixed_key", dict[Mixed, int], {Mixed.ONE: 1, Mixed.TWO: 2})
case("D_str_int_str", dict[str, int | str], {"a": 1, "b": "x"})
# abstract collections
case("A_seq_int", cabc.Sequence[int], [1, 2], (1, 2), ())
case("A_seq_item", cabc.Sequence[Item], [Item("a", 1, Decimal("2"))])
case("A_seq_special", cabc.Sequence[Item], [SpecialItem("a", 1, Decimal("2"), Decimal("1"))])
case("A_seq_union", cabc.Sequence[int | str], [1, "a"], (1, "7"))
case("A_seq_opt_union", Optional[cabc.Sequence[int | str]], [1, "a"])  # noqa: UP045
case("A_seq_dec_str", cabc.Sequence[Decimal | str], ["1.5"], [Decimal("1.5")])
case("A_seq_item_other", cabc.Sequence[Item | Other], [Item("a", 1, Decimal("2")), Other("n")])
case("A_seq_float", cabc.Sequence[float], [1, 2.5])
case("A_seq_color", cabc.Sequence[Color], [Color.RED])
case("A_seq_labelled", cabc.Sequence[Labelled], [Labelled(1), Labelled("x")])
case("A_seq_td", cabc.Sequence[TDPlain], [{"ratio": 1, "either": "x"}])
case("A_map_dec", cabc.Mapping[str, Decimal], {"a": Decimal("1")})
case("A_map_union", cabc.Mapping[str, int | str], {"a": 1, "b": "x"})
case("A_map_int_key", cabc.Mapping[int, str], {1: "a"})
case("A_map_union_key", cabc.Mapping[int | str, str], {"1": "a", 2: "b"})
case("A_mutseq", cabc.MutableSequence[datetime], [DT])
case("A_mutseq_tuple", cabc.MutableSequence[int], (1, 2))
case("A_absset", typing.AbstractSet[int], {1, 2}, frozenset({1}))
case("A_iterable", cabc.Iterable[Decimal], [Decimal("1")])
case("A_collection", cabc.Collection[Item], [Item("a", 1, Decimal("2"))])
case("A_typing_seq", typing.Sequence[int | str], [1, "a"])
case("A_typing_list", typing.List[Decimal], [Decimal("1")])  # noqa: UP006
case("A_typing_dict", typing.Dict[int, str], {1: "a"})  # noqa: UP006
# An abstract collection naming no class a dataclass fills checks its items like a list.
case("A_seq_color_bad", cabc.Sequence[Color], ["green"])
case("A_seq_int_bad", cabc.Sequence[int], ["abc"])
case("A_map_dec_bad", cabc.Mapping[str, Decimal], {"k": "n/a"})
case("A_seq_int_color", cabc.Sequence[int | Color], [1, Color.RED], ["green"])
case("A_list_seq_color_bad", list[cabc.Sequence[Color]], [["green"]])
case("A_seq_labelled_bad", cabc.Sequence[Labelled], [Item("a", 1, Decimal("2"))])
case(
    "A_defaultdict",
    typing.DefaultDict[str, Decimal],  # noqa: UP006
    collections.defaultdict(Decimal, {"a": Decimal("1")}),
)
case(
    "A_ordered",
    typing.OrderedDict[str, Decimal],
    collections.OrderedDict({"a": Decimal("1")}),
)
case("A_str_seq_union", dict[str, cabc.Sequence[int | str]], {"k": [1, "a"]})
# A dict under Any inside an abstract collection: untagged and unchecked, as 0.13.2 wrote it.
case("A_seq_any_dc", cabc.Sequence[Any], [{"line": Labelled(2)}])
case("A_map_any_dc", cabc.Mapping[str, Any], {"k": {"line": Labelled("x")}})
case("A_seq_dict_any", cabc.Sequence[dict[str, Any]], [{"a": {"line": Labelled(2)}}])
case("A_seq_any_bad", cabc.Sequence[Any], [{"s": Item("a", "abc", Decimal("1"))}])  # type: ignore[arg-type]
# Any / object / bare containers
case(
    "X_any",
    Any,
    1,
    "x",
    [1, "a"],
    {"a": 1},
    None,
    DT,
    Item("a", 1, Decimal("2")),
    (1, 2),
    {1: "a"},
)
case("X_object", object, 1, DT)
case("X_any_bad", Any, Item("a", "abc", Decimal("1")))  # type: ignore[arg-type]
case("X_list", list, [1, "a"], [Decimal("1")], [(1, 2)])
case("X_dict", dict, {"a": 1}, {1: "a"}, {"a": DT})
case("X_typevar", T, DT, 5)
case("X_box_int", Box[int], Box(5))
case(
    "X_box_item",
    Box[Item],
    Box(Item("a", 1, Decimal("2"))),
    Box(SpecialItem("a", 1, Decimal("2"), Decimal("1"))),
)
case("X_box", Box, Box(DT))
# TypedDict / non-dataclass base
case("TD_field", TD, {"n": 1, "when": DT_UTC, "either": "s"})
case("TD_plain", TDPlain, {"ratio": 1, "either": "7"})
case("NB_shape", Shape, Circle(2.0))
case("NB_plain", PlainBase, PlainChild(3))
case("NB_plain_dict", PlainBase, {"x": 1})
case("NB_settings", Settings, {"retries": "many", "when": "soon"})
case("NB_seq_shape", cabc.Sequence[Shape], [Circle(1.0)])
case("NB_str_holds_dc", str, Other("n"))
# dataclass base / subclass tag
case("DC_item", Item, Item("a", 1, Decimal("2")), SpecialItem("a", 1, Decimal("2"), Decimal("0.5")))
case("DC_other_in_item", Item, Other("n"))
case(
    "DC_dict_in_item",
    Item,
    {"name": "n"},
    {"sku": "a", "qty": 1, "price": "2"},
    {"sku": "a", "qty": "many", "price": "2"},
)


@dataclass(frozen=True)
class FrozenEvt:
    tags: frozenset[str]
    when: datetime
    items: tuple[Item, ...] = ()


@dataclass
class InitVarEvt:
    a: int
    secret: InitVar[str] = "x"
    b: int = field(init=False, default=0)

    def __post_init__(self, secret: str) -> None:
        self.b = self.a * 2


@dataclass
class DefaultsEvt:
    a: int = 1
    items: list[Item] = field(default_factory=list)
    when: Optional[datetime] = None  # noqa: UP045
    seq: cabc.Sequence[int] = ()


@dataclass
class OrderEvt:
    order_id: OrderId
    customer: UserId
    items: list[Item]
    totals: dict[str, Decimal]
    placed: datetime
    status: Color
    note: Optional[str] = None  # noqa: UP045


class PlainEvt:
    def __init__(self, a: int, when: datetime) -> None:
        self.a = a
        self.when = when


class PlainPrivEvt:
    def __init__(self, a: int) -> None:
        self.a = a
        self._cache: dict[str, int] = {}


class SlotEvt:
    __slots__ = ("a", "b")

    def __init__(self, a: int, b: Decimal) -> None:
        self.a = a
        self.b = b


CASES += [
    ("FrozenEvt", FrozenEvt, FrozenEvt(frozenset({"a"}), DT_UTC, (Item("a", 1, Decimal("1")),))),
    ("FrozenEvt_default", FrozenEvt, FrozenEvt(frozenset(), DT_UTC)),
    ("InitVarEvt", InitVarEvt, InitVarEvt(3)),
    ("DefaultsEvt", DefaultsEvt, DefaultsEvt()),
    ("DefaultsEvt_list_seq", DefaultsEvt, DefaultsEvt(seq=[1, 2])),
    (
        "OrderEvt",
        OrderEvt,
        OrderEvt(
            OrderId(U1),
            UserId(9),
            [Item("a", 1, Decimal("2"))],
            {"t": Decimal("9.99")},
            DT_UTC,
            Color.RED,
        ),
    ),
    ("PlainEvt", PlainEvt, PlainEvt(1, DT_UTC)),
    ("PlainPrivEvt", PlainPrivEvt, PlainPrivEvt(1)),
    ("SlotEvt", SlotEvt, SlotEvt(1, Decimal("2"))),
]


def legacy(name: str, hint: Any, *raws: Any) -> None:
    """Rows ``{"v": raw}`` for a single-field class ``name`` with field ``v: hint``."""
    cls = dataclasses.make_dataclass(name, [("v", hint)])
    cls.__module__ = __name__  # make_dataclass takes module= only from Python 3.12
    globals()[name] = cls
    for i, raw in enumerate(raws):
        LEGACY.append((f"{name}[{i}]", cls, json.dumps({"v": raw}).encode()))


LEGACY: list[tuple[str, type, bytes]] = []

# Union values as versions before union tags wrote them.
legacy("UT_int_str", int | str, 7, "7", "x")
legacy("UT_str_int", str | int, 7, "7")
legacy("UT_int_dt", int | datetime, 7, "2024-01-01T00:00:00", "7")
legacy("UT_dt_int", datetime | int, 7, "2024-01-01T00:00:00")
legacy("UT_int_float", int | float, 1, 1.5)
legacy("UT_float_int", float | int, 1, 1.5)
legacy("UT_dec_str", Decimal | str, "1.5", "abc")
legacy("UT_str_dec", str | Decimal, "1.5")
legacy("UT_int_dec", int | Decimal, 3, "1.5")
legacy("UT_uuid_str", UUID | str, str(U1), "abc")
legacy("UT_uuid_int", UUID | int, 5, [1])
legacy("AT_seq_color_skew", cabc.Sequence[Color], ["red", "purple"])
legacy("AT_seq_item_skew", cabc.Sequence[Item], [{"sku": "a", "qty": 1, "price": "2", "new": 1}])
legacy("UT_date_dt", date | datetime, "2024-01-01", "2024-01-01T10:00:00")
legacy("UT_dt_date", datetime | date, "2024-01-01", "2024-01-01T10:00:00")
legacy("UT_li_ls", list[int] | list[str], [1], ["1"], ["a"])
legacy("UT_item_int", Item | int, {"sku": "a", "qty": 1, "price": "2"}, 4)
legacy("UT_item_other", Item | Other, {"name": "n"}, {"sku": "a", "qty": 1, "price": "2"})
legacy("UT_color_int", Color | int, "red", 3, "green")
legacy("UT_level_str", Level | str, 1, "x", "1")
legacy("UT_lit_int", Literal["a"] | int, "a", 3, "b")
legacy("UT_bool_int", bool | int, True, 1, "true")
legacy("UT_int_none_str", Optional[int | str], None, 7, "7")  # noqa: UP045
legacy("UT_dt_dec", datetime | Decimal, "1.5", "2024-01-01")
legacy("UT_dict_dt", dict[str, datetime] | dict[str, int], {"a": "2024-01-01T00:00:00"}, {"a": 1})
legacy("UT_li_dt", list[int] | list[datetime], ["2024-01-01T00:00:00"], [1])
# Tagged rows 0.13.2 wrote for a same-class union member that did not fit the value.
legacy(
    "UT_tagged_li_ls",
    list[int] | list[str],
    {"__modulith_union_type__": "list[int]", "value": ["1", "2"]},
    {"__modulith_union_type__": "list[int]", "value": ["1", "a"]},
)
# Strings where a number or bool is declared.
legacy("V_int_str", int, "7", "abc", " 8 ")
legacy("V_float_str", float, "1.5", "7")
legacy("V_bool_str", bool, "true", "false", "yes")
legacy("V_opt_int", Optional[int], "7")  # noqa: UP045
legacy("V_opt_float", Optional[float], "2.5")  # noqa: UP045
legacy("V_opt_status", Optional[Color], "refunded")  # noqa: UP045
legacy("V_opt_item", Optional[Item], {"sku": "a", "qty": 1, "price": "2", "new_field": 1})  # noqa: UP045
legacy(
    "V_seq_item_extra", cabc.Sequence[Item], [{"sku": "a", "qty": 1, "price": "2", "new_field": 1}]
)
legacy("V_seq_int_str", cabc.Sequence[int], ["7"])
# Dict keys.
legacy("K_optint", dict[Optional[int], str], {"null": "n", "1": "a"})  # noqa: UP045
legacy("K_int", dict[int, str], {"1": "a"})
legacy("K_intstr", dict[int | str, str], {"1": "a", "x": "b"})
legacy("K_strint", dict[str | int, str], {"1": "a"})
legacy("K_bool", dict[bool, str], {"true": "a", "false": "b"})
legacy("K_float", dict[float, str], {"1.5": "a", "NaN": "n", "Infinity": "i"})
legacy("K_lit", dict[Literal[1, 2], str], {"1": "a"})
legacy("K_level", dict[Level, str], {"1": "a"})
legacy("K_prio", dict[Prio, str], {"1": "a"})
legacy("K_mixed", dict[Mixed, str], {"1": "a", "two": "b"})
legacy("K_dt_int", dict[datetime | int, str], {"1": "a", "2024-01-01T00:00:00": "b"})
legacy("K_int_dt", dict[int | datetime, str], {"1": "a", "2024-01-01T00:00:00": "b"})


def canon(x: Any) -> Any:
    """A type-aware structural form: equal only when types and values match."""
    if isinstance(x, BaseException):
        return f"!{type(x).__name__}"
    if isinstance(x, float) and math.isnan(x):
        return ("float", "nan")
    if isinstance(x, Enum):
        return (type(x).__qualname__, x.name)
    if dataclasses.is_dataclass(x) and not isinstance(x, type):
        return (type(x).__qualname__, tuple((k, canon(v)) for k, v in sorted(vars(x).items())))
    if isinstance(x, dict):
        return (
            type(x).__name__,
            tuple(sorted((repr(canon(k)), canon(v)) for k, v in x.items())),
        )
    if isinstance(x, (list, tuple)):
        return (type(x).__name__, tuple(canon(v) for v in x))
    if isinstance(x, (set, frozenset)):
        return (type(x).__name__, tuple(sorted(repr(canon(v)) for v in x)))
    if type(x).__module__ == __name__:  # a non-dataclass corpus event
        slots = getattr(type(x), "__slots__", None)
        attrs = {s: getattr(x, s) for s in slots} if slots else dict(vars(x))
        return (type(x).__qualname__, canon(attrs))
    return (type(x).__name__, repr(x))


def _fqcn(cls: type) -> str:
    return f"{cls.__module__}.{cls.__qualname__}"


def _serialize(event: Any) -> bytes | str:
    """The bytes the current serializer writes, or the repr of its error's canon."""
    try:
        return JsonEventSerializer().serialize(event)
    except Exception as exc:
        return repr(canon(exc))


def _decode(payload: bytes, cls: type) -> str:
    """The repr of the canon of what the current decoder builds from ``payload``."""
    serializer = JsonEventSerializer(allowed_event_types=[cls])
    try:
        return repr(canon(serializer.deserialize(payload, _fqcn(cls))))
    except Exception as exc:
        return repr(canon(exc))


# Recorded with the 0.13.2 serializer: label -> (its bytes, or its error's canon;
# the canon of what it decoded from those bytes).
# fmt: off
GOLDEN: dict[str, tuple[bytes | str, str | None]] = {
    'C_int[0]': (b'{"v":0}', "('C_int', (('v', ('int', '0')),))"),
    'C_int[1]': (b'{"v":-5}', "('C_int', (('v', ('int', '-5')),))"),
    'C_int[2]': (b'{"v":1180591620717411303424}', "('C_int', (('v', ('int', '1180591620717411303424')),))"),
    'C_int[3]': (b'{"v":1.5}', "('C_int', (('v', ('int', '1')),))"),
    'C_int[4]': (b'{"v":true}', "('C_int', (('v', ('bool', 'True')),))"),
    'C_int[5]': (b'{"v":"7"}', "('C_int', (('v', ('int', '7')),))"),
    'C_int[6]': (b'{"v":2.0}', "('C_int', (('v', ('int', '2')),))"),
    'C_float[0]': (b'{"v":1.5}', "('C_float', (('v', ('float', '1.5')),))"),
    'C_float[1]': (b'{"v":3}', "('C_float', (('v', ('float', '3.0')),))"),
    'C_float[2]': (b'{"v":Infinity}', "('C_float', (('v', ('float', 'inf')),))"),
    'C_float[3]': (b'{"v":"1.5"}', "('C_float', (('v', ('float', '1.5')),))"),
    'C_float[4]': (b'{"v":"0.1"}', "('C_float', (('v', ('float', '0.1')),))"),
    'C_float[5]': (b'{"v":"1.5"}', "('C_float', (('v', ('float', '1.5')),))"),
    'C_str[0]': (b'{"v":"x"}', '(\'C_str\', ((\'v\', (\'str\', "\'x\'")),))'),
    'C_str[1]': (b'{"v":""}', '(\'C_str\', ((\'v\', (\'str\', "\'\'")),))'),
    'C_str[2]': (b'{"v":5}', "('C_str', (('v', ('int', '5')),))"),
    'C_str[3]': (b'{"v":"12345678-1234-5678-1234-567812345678"}', '(\'C_str\', ((\'v\', (\'str\', "\'12345678-1234-5678-1234-567812345678\'")),))'),
    'C_bool[0]': (b'{"v":true}', "('C_bool', (('v', ('bool', 'True')),))"),
    'C_bool[1]': (b'{"v":false}', "('C_bool', (('v', ('bool', 'False')),))"),
    'C_bool[2]': (b'{"v":"true"}', "('C_bool', (('v', ('bool', 'True')),))"),
    'C_bool[3]': (b'{"v":1}', "('C_bool', (('v', ('int', '1')),))"),
    'C_int_dec[0]': (b'{"v":"5"}', "('C_int_dec', (('v', ('int', '5')),))"),
    'C_int_dec[1]': (b'{"v":"1.5"}', "'!ValueError'"),
    'C_int_bad[0]': (b'{"v":"abc"}', "'!ValueError'"),
    'C_decimal[0]': (b'{"v":"1.10"}', '(\'C_decimal\', ((\'v\', (\'Decimal\', "Decimal(\'1.10\')")),))'),
    'C_decimal[1]': (b'{"v":"-0"}', '(\'C_decimal\', ((\'v\', (\'Decimal\', "Decimal(\'-0\')")),))'),
    'C_decimal[2]': (b'{"v":"1E+3"}', '(\'C_decimal\', ((\'v\', (\'Decimal\', "Decimal(\'1E+3\')")),))'),
    'C_decimal_dict[0]': (b'{"v":{"a":1}}', "'!TypeError'"),
    'C_uuid[0]': (b'{"v":"12345678-1234-5678-1234-567812345678"}', '(\'C_uuid\', ((\'v\', (\'UUID\', "UUID(\'12345678-1234-5678-1234-567812345678\')")),))'),
    'C_datetime[0]': (b'{"v":"2024-05-06T07:08:09.123456"}', "('C_datetime', (('v', ('datetime', 'datetime.datetime(2024, 5, 6, 7, 8, 9, 123456)')),))"),
    'C_datetime[1]': (b'{"v":"2024-05-06T07:08:09+00:00"}', "('C_datetime', (('v', ('datetime', 'datetime.datetime(2024, 5, 6, 7, 8, 9, tzinfo=datetime.timezone.utc)')),))"),
    'C_datetime[2]': (b'{"v":"2024-05-06T07:08:09+05:30"}', "('C_datetime', (('v', ('datetime', 'datetime.datetime(2024, 5, 6, 7, 8, 9, tzinfo=datetime.timezone(datetime.timedelta(seconds=19800)))')),))"),
    'C_datetime[3]': (b'{"v":"2024-05-06"}', "('C_datetime', (('v', ('datetime', 'datetime.datetime(2024, 5, 6, 0, 0)')),))"),
    'C_date[0]': (b'{"v":"2024-05-06"}', "('C_date', (('v', ('date', 'datetime.date(2024, 5, 6)')),))"),
    'C_date[1]': (b'{"v":"2024-05-06T07:08:09.123456"}', "'!ValueError'"),
    'C_date[2]': (b'{"v":"2024-05-06T07:08:09+00:00"}', "'!ValueError'"),
    'C_time[0]': ("'!TypeError'", None),
    'C_timedelta[0]': ("'!TypeError'", None),
    'C_bytes[0]': ("'!TypeError'", None),
    'C_color[0]': (b'{"v":"red"}', "('C_color', (('v', ('Color', 'RED')),))"),
    'C_color[1]': (b'{"v":"red"}', "('C_color', (('v', ('Color', 'RED')),))"),
    'C_color_bad[0]': (b'{"v":"green"}', "'!ValueError'"),
    'C_level[0]': (b'{"v":2}', "('C_level', (('v', ('Level', 'HIGH')),))"),
    'C_level[1]': (b'{"v":"2"}', "('C_level', (('v', ('Level', 'HIGH')),))"),
    'C_prio[0]': (b'{"v":2}', "('C_prio', (('v', ('Prio', 'P2')),))"),
    'C_mood[0]': (b'{"v":"sad"}', "('C_mood', (('v', ('Mood', 'SAD')),))"),
    'C_perm[0]': (b'{"v":3}', "('C_perm', (('v', ('Perm', 'R|W')),))"),
    'C_perm[1]': (b'{"v":1}', "('C_perm', (('v', ('Perm', 'R')),))"),
    'C_pair[0]': (b'{"v":[3,4]}', "'!ValueError'"),
    'C_money[0]': (b'{"v":"2.00"}', "'!ValueError'"),
    'C_mixed[0]': (b'{"v":1}', "('C_mixed', (('v', ('Mixed', 'ONE')),))"),
    'C_mixed[1]': (b'{"v":"two"}', "'!ValueError'"),
    'C_lit_s[0]': (b'{"v":"a"}', '(\'C_lit_s\', ((\'v\', (\'str\', "\'a\'")),))'),
    'C_lit_i[0]': (b'{"v":2}', "('C_lit_i', (('v', ('int', '2')),))"),
    'C_userid[0]': (b'{"v":5}', "('C_userid', (('v', ('int', '5')),))"),
    'C_orderid[0]': (b'{"v":"12345678-1234-5678-1234-567812345678"}', '(\'C_orderid\', ((\'v\', (\'UUID\', "UUID(\'12345678-1234-5678-1234-567812345678\')")),))'),
    'C_sku[0]': (b'{"v":"abc"}', '(\'C_sku\', ((\'v\', (\'str\', "\'abc\'")),))'),
    'C_opt_int[0]': (b'{"v":null}', "('C_opt_int', (('v', ('NoneType', 'None')),))"),
    'C_opt_int[1]': (b'{"v":3}', "('C_opt_int', (('v', ('int', '3')),))"),
    'C_opt_int[2]': (b'{"v":"7"}', "('C_opt_int', (('v', ('int', '7')),))"),
    'C_opt_int[3]': (b'{"v":"abc"}', '(\'C_opt_int\', ((\'v\', (\'str\', "\'abc\'")),))'),
    'C_opt_int[4]': (b'{"v":1.5}', "('C_opt_int', (('v', ('int', '1')),))"),
    'C_opt_float[0]': (b'{"v":"2.5"}', "('C_opt_float', (('v', ('float', '2.5')),))"),
    'C_opt_dt[0]': (b'{"v":null}', "('C_opt_dt', (('v', ('NoneType', 'None')),))"),
    'C_opt_dt[1]': (b'{"v":"2024-05-06T07:08:09+00:00"}', "('C_opt_dt', (('v', ('datetime', 'datetime.datetime(2024, 5, 6, 7, 8, 9, tzinfo=datetime.timezone.utc)')),))"),
    'C_opt_item[0]': (b'{"v":null}', "('C_opt_item', (('v', ('NoneType', 'None')),))"),
    'C_opt_item[1]': (b'{"v":{"price":"2","qty":1,"sku":"a"}}', '(\'C_opt_item\', ((\'v\', (\'Item\', ((\'price\', (\'Decimal\', "Decimal(\'2\')")), (\'qty\', (\'int\', \'1\')), (\'sku\', (\'str\', "\'a\'"))))),))'),
    'C_opt_color[0]': (b'{"v":null}', "('C_opt_color', (('v', ('NoneType', 'None')),))"),
    'C_opt_color[1]': (b'{"v":"blue"}', "('C_opt_color', (('v', ('Color', 'BLUE')),))"),
    'C_opt_dec[0]': (b'{"v":"3.3"}', '(\'C_opt_dec\', ((\'v\', (\'Decimal\', "Decimal(\'3.3\')")),))'),
    'C_opt_date[0]': (b'{"v":"2024-05-06"}', "('C_opt_date', (('v', ('date', 'datetime.date(2024, 5, 6)')),))"),
    'C_opt_date[1]': (b'{"v":"2024-05-06T07:08:09.123456"}', '(\'C_opt_date\', ((\'v\', (\'str\', "\'2024-05-06T07:08:09.123456\'")),))'),
    'C_opt_list_item[0]': (b'{"v":[{"price":"2","qty":1,"sku":"a"}]}', '(\'C_opt_list_item\', ((\'v\', (\'list\', ((\'Item\', ((\'price\', (\'Decimal\', "Decimal(\'2\')")), (\'qty\', (\'int\', \'1\')), (\'sku\', (\'str\', "\'a\'")))),))),))'),
    'C_opt_list_item[1]': (b'{"v":null}', "('C_opt_list_item', (('v', ('NoneType', 'None')),))"),
    'C_opt_level[0]': (b'{"v":1}', "('C_opt_level', (('v', ('Level', 'LOW')),))"),
    'C_opt_bad_uuid[0]': (b'{"v":"legacy-ref-17"}', '(\'C_opt_bad_uuid\', ((\'v\', (\'str\', "\'legacy-ref-17\'")),))'),
    'C_uuid_not_str[0]': (b'{"v":5}', "'!AttributeError'"),
    'C_uuid_not_str[1]': (b'{"v":[1]}', "'!AttributeError'"),
    'C_uuid_not_str[2]': (b'{"v":true}', "'!AttributeError'"),
    'C_uuid_not_str[3]': (b'{"v":{"a":1}}', "'!AttributeError'"),
    'C_opt_uuid_not_str[0]': (b'{"v":5}', "'!AttributeError'"),
    'L_uuid_not_str[0]': (b'{"v":[5]}', "'!AttributeError'"),
    'U_uuid_int_float[0]': (b'{"v":{"__modulith_union_type__":"uuid.UUID","value":1.5}}', "'!AttributeError'"),
    'C_opt_bad_dt[0]': (b'{"v":"yesterday"}', '(\'C_opt_bad_dt\', ((\'v\', (\'str\', "\'yesterday\'")),))'),
    'C_opt_bad_date[0]': (b'{"v":"soon"}', '(\'C_opt_bad_date\', ((\'v\', (\'str\', "\'soon\'")),))'),
    'C_opt_bad_color[0]': (b'{"v":"green"}', '(\'C_opt_bad_color\', ((\'v\', (\'str\', "\'green\'")),))'),
    'C_opt_bad_level[0]': (b'{"v":"x"}', '(\'C_opt_bad_level\', ((\'v\', (\'str\', "\'x\'")),))'),
    'C_opt_bad_dec[0]': (b'{"v":"n/a"}', "'!InvalidOperation'"),
    'C_opt_bad_item[0]': (b'{"v":{"name":"n"}}', '(\'C_opt_bad_item\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'name\\\'")\', (\'str\', "\'n\'")),))),))'),
    'C_opt_bad_items[0]': (b'{"v":[{"name":"n"}]}', '(\'C_opt_bad_items\', ((\'v\', (\'list\', ((\'dict\', ((\'(\\\'str\\\', "\\\'name\\\'")\', (\'str\', "\'n\'")),)),))),))'),
    'C_opt_bad_ints[0]': (b'{"v":["a"]}', '(\'C_opt_bad_ints\', ((\'v\', (\'list\', ((\'str\', "\'a\'"),))),))'),
    'U_int_str[0]': (b'{"v":{"__modulith_union_type__":"builtins.int","value":7}}', "('U_int_str', (('v', ('int', '7')),))"),
    'U_int_str[1]': (b'{"v":{"__modulith_union_type__":"builtins.str","value":"7"}}', '(\'U_int_str\', ((\'v\', (\'str\', "\'7\'")),))'),
    'U_int_str[2]': (b'{"v":{"__modulith_union_type__":"builtins.str","value":"x"}}', '(\'U_int_str\', ((\'v\', (\'str\', "\'x\'")),))'),
    'U_int_str[3]': (b'{"v":{"__modulith_union_type__":"builtins.int","value":"5"}}', "('U_int_str', (('v', ('int', '5')),))"),
    'U_str_int[0]': (b'{"v":{"__modulith_union_type__":"builtins.int","value":7}}', "('U_str_int', (('v', ('int', '7')),))"),
    'U_str_int[1]': (b'{"v":{"__modulith_union_type__":"builtins.str","value":"7"}}', '(\'U_str_int\', ((\'v\', (\'str\', "\'7\'")),))'),
    'U_int_dt[0]': (b'{"v":{"__modulith_union_type__":"builtins.int","value":7}}', "('U_int_dt', (('v', ('int', '7')),))"),
    'U_int_dt[1]': (b'{"v":{"__modulith_union_type__":"datetime.datetime","value":"2024-05-06T07:08:09+00:00"}}', "('U_int_dt', (('v', ('datetime', 'datetime.datetime(2024, 5, 6, 7, 8, 9, tzinfo=datetime.timezone.utc)')),))"),
    'U_dt_int[0]': (b'{"v":{"__modulith_union_type__":"builtins.int","value":7}}', "('U_dt_int', (('v', ('int', '7')),))"),
    'U_dt_int[1]': (b'{"v":{"__modulith_union_type__":"datetime.datetime","value":"2024-05-06T07:08:09+00:00"}}', "('U_dt_int', (('v', ('datetime', 'datetime.datetime(2024, 5, 6, 7, 8, 9, tzinfo=datetime.timezone.utc)')),))"),
    'U_dec_int[0]': (b'{"v":{"__modulith_union_type__":"decimal.Decimal","value":"1.5"}}', '(\'U_dec_int\', ((\'v\', (\'Decimal\', "Decimal(\'1.5\')")),))'),
    'U_dec_int[1]': (b'{"v":{"__modulith_union_type__":"builtins.int","value":3}}', "('U_dec_int', (('v', ('int', '3')),))"),
    'U_int_dec[0]': (b'{"v":{"__modulith_union_type__":"decimal.Decimal","value":"1.5"}}', '(\'U_int_dec\', ((\'v\', (\'Decimal\', "Decimal(\'1.5\')")),))'),
    'U_int_dec[1]': (b'{"v":{"__modulith_union_type__":"builtins.int","value":3}}', "('U_int_dec', (('v', ('int', '3')),))"),
    'U_int_float[0]': (b'{"v":{"__modulith_union_type__":"builtins.float","value":1.5}}', "('U_int_float', (('v', ('float', '1.5')),))"),
    'U_int_float[1]': (b'{"v":{"__modulith_union_type__":"builtins.int","value":1}}', "('U_int_float', (('v', ('int', '1')),))"),
    'U_float_int[0]': (b'{"v":{"__modulith_union_type__":"builtins.float","value":1.5}}', "('U_float_int', (('v', ('float', '1.5')),))"),
    'U_float_int[1]': (b'{"v":{"__modulith_union_type__":"builtins.int","value":1}}', "('U_float_int', (('v', ('int', '1')),))"),
    'U_uuid_str[0]': (b'{"v":{"__modulith_union_type__":"uuid.UUID","value":"12345678-1234-5678-1234-567812345678"}}', '(\'U_uuid_str\', ((\'v\', (\'UUID\', "UUID(\'12345678-1234-5678-1234-567812345678\')")),))'),
    'U_uuid_str[1]': (b'{"v":{"__modulith_union_type__":"builtins.str","value":"abc"}}', '(\'U_uuid_str\', ((\'v\', (\'str\', "\'abc\'")),))'),
    'U_date_dt[0]': (b'{"v":{"__modulith_union_type__":"datetime.datetime","value":"2024-05-06T07:08:09.123456"}}', "('U_date_dt', (('v', ('datetime', 'datetime.datetime(2024, 5, 6, 7, 8, 9, 123456)')),))"),
    'U_date_dt[1]': (b'{"v":{"__modulith_union_type__":"datetime.date","value":"2024-05-06"}}', "('U_date_dt', (('v', ('date', 'datetime.date(2024, 5, 6)')),))"),
    'U_dt_date[0]': (b'{"v":{"__modulith_union_type__":"datetime.datetime","value":"2024-05-06T07:08:09.123456"}}', "('U_dt_date', (('v', ('datetime', 'datetime.datetime(2024, 5, 6, 7, 8, 9, 123456)')),))"),
    'U_dt_date[1]': (b'{"v":{"__modulith_union_type__":"datetime.date","value":"2024-05-06"}}', "('U_dt_date', (('v', ('date', 'datetime.date(2024, 5, 6)')),))"),
    'U_listint_liststr[0]': (b'{"v":{"__modulith_union_type__":"list[int]","value":[1,2]}}', "('U_listint_liststr', (('v', ('list', (('int', '1'), ('int', '2')))),))"),
    'U_listint_liststr[1]': (b'{"v":{"__modulith_union_type__":"list[int]","value":["1","2"]}}', "('U_listint_liststr', (('v', ('list', (('int', '1'), ('int', '2')))),))"),
    'U_listint_liststr[2]': (b'{"v":{"__modulith_union_type__":"list[int]","value":["a"]}}', "'!ValueError'"),
    'U_listint_liststr[3]': (b'{"v":{"__modulith_union_type__":"list[int]","value":[]}}', "('U_listint_liststr', (('v', ('list', ())),))"),
    'U_dict_int_str[0]': (b'{"v":{"__modulith_union_type__":"dict[str, int]","value":{"a":1}}}', '(\'U_dict_int_str\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'a\\\'")\', (\'int\', \'1\')),))),))'),
    'U_dict_int_str[1]': (b'{"v":{"__modulith_union_type__":"dict[str, int]","value":{"a":"x"}}}', "'!ValueError'"),
    'U_item_other[0]': (b'{"v":{"__modulith_union_type__":"test_serializer_wire_compat.Item","value":{"price":"2","qty":1,"sku":"a"}}}', '(\'U_item_other\', ((\'v\', (\'Item\', ((\'price\', (\'Decimal\', "Decimal(\'2\')")), (\'qty\', (\'int\', \'1\')), (\'sku\', (\'str\', "\'a\'"))))),))'),
    'U_item_other[1]': (b'{"v":{"__modulith_union_type__":"test_serializer_wire_compat.Other","value":{"name":"n"}}}', '(\'U_item_other\', ((\'v\', (\'Other\', ((\'name\', (\'str\', "\'n\'")),))),))'),
    'U_item_int[0]': (b'{"v":{"__modulith_union_type__":"test_serializer_wire_compat.Item","value":{"price":"2","qty":1,"sku":"a"}}}', '(\'U_item_int\', ((\'v\', (\'Item\', ((\'price\', (\'Decimal\', "Decimal(\'2\')")), (\'qty\', (\'int\', \'1\')), (\'sku\', (\'str\', "\'a\'"))))),))'),
    'U_item_int[1]': (b'{"v":{"__modulith_union_type__":"builtins.int","value":4}}', "('U_item_int', (('v', ('int', '4')),))"),
    'U_lit_int[0]': (b'{"v":{"__modulith_union_type__":"typing.Literal[\'a\']","value":"a"}}', '(\'U_lit_int\', ((\'v\', (\'str\', "\'a\'")),))'),
    'U_lit_int[1]': (b'{"v":{"__modulith_union_type__":"builtins.int","value":4}}', "('U_lit_int', (('v', ('int', '4')),))"),
    'U_userid_str[0]': (b'{"v":{"__modulith_union_type__":"test_serializer_wire_compat.UserId","value":3}}', "('U_userid_str', (('v', ('int', '3')),))"),
    'U_userid_str[1]': (b'{"v":{"__modulith_union_type__":"builtins.str","value":"x"}}', '(\'U_userid_str\', ((\'v\', (\'str\', "\'x\'")),))'),
    'U_bool_int[0]': (b'{"v":{"__modulith_union_type__":"builtins.bool","value":true}}', "('U_bool_int', (('v', ('bool', 'True')),))"),
    'U_bool_int[1]': (b'{"v":{"__modulith_union_type__":"builtins.int","value":1}}', "('U_bool_int', (('v', ('int', '1')),))"),
    'U_int_bool[0]': (b'{"v":{"__modulith_union_type__":"builtins.bool","value":true}}', "('U_int_bool', (('v', ('bool', 'True')),))"),
    'U_int_bool[1]': (b'{"v":{"__modulith_union_type__":"builtins.int","value":1}}', "('U_int_bool', (('v', ('int', '1')),))"),
    'U_tuple_list[0]': (b'{"v":{"__modulith_union_type__":"tuple[int, int]","value":[1,2]}}', "('U_tuple_list', (('v', ('tuple', (('int', '1'), ('int', '2')))),))"),
    'U_tuple_list[1]': (b'{"v":{"__modulith_union_type__":"list[int]","value":[1,2]}}', "('U_tuple_list', (('v', ('list', (('int', '1'), ('int', '2')))),))"),
    'U_set_list[0]': (b'{"v":{"__modulith_union_type__":"set[int]","value":[1,2]}}', '(\'U_set_list\', ((\'v\', (\'set\', ("(\'int\', \'1\')", "(\'int\', \'2\')"))),))'),
    'U_set_list[1]': (b'{"v":{"__modulith_union_type__":"list[int]","value":[1,2]}}', "('U_set_list', (('v', ('list', (('int', '1'), ('int', '2')))),))"),
    'U_color_level[0]': (b'{"v":{"__modulith_union_type__":"test_serializer_wire_compat.Color","value":"red"}}', "('U_color_level', (('v', ('Color', 'RED')),))"),
    'U_color_level[1]': (b'{"v":{"__modulith_union_type__":"test_serializer_wire_compat.Level","value":1}}', "('U_color_level', (('v', ('Level', 'LOW')),))"),
    'U_item_special_other[0]': (b'{"v":{"__modulith_union_type__":"test_serializer_wire_compat.Item","value":{"__modulith_union_type__":"test_serializer_wire_compat.SpecialItem","value":{"discount":"1","price":"2","qty":1,"sku":"a"}}}}', '(\'U_item_special_other\', ((\'v\', (\'SpecialItem\', ((\'discount\', (\'Decimal\', "Decimal(\'1\')")), (\'price\', (\'Decimal\', "Decimal(\'2\')")), (\'qty\', (\'int\', \'1\')), (\'sku\', (\'str\', "\'a\'"))))),))'),
    'U_typing_union[0]': (b'{"v":{"__modulith_union_type__":"builtins.int","value":3}}', "('U_typing_union', (('v', ('int', '3')),))"),
    'U_typing_union[1]': (b'{"v":{"__modulith_union_type__":"builtins.str","value":"s"}}', '(\'U_typing_union\', ((\'v\', (\'str\', "\'s\'")),))'),
    'U_typing_union[2]': (b'{"v":{"__modulith_union_type__":"builtins.int","value":null}}', "('U_typing_union', (('v', ('NoneType', 'None')),))"),
    'U_alias_int_str[0]': (b'{"v":{"__modulith_union_type__":"builtins.int","value":7}}', "('U_alias_int_str', (('v', ('int', '7')),))"),
    'U_alias_int_str[1]': (b'{"v":{"__modulith_union_type__":"builtins.str","value":"x"}}', '(\'U_alias_int_str\', ((\'v\', (\'str\', "\'x\'")),))'),
    'U_opt_alias_int_str[0]': (b'{"v":{"__modulith_union_type__":"builtins.int","value":7}}', "'!ValueError'"),
    'U_opt_alias_int_str[1]': (b'{"v":{"__modulith_union_type__":"builtins.str","value":"x"}}', "'!ValueError'"),
    'U_opt_alias_int_str[2]': (b'{"v":{"__modulith_union_type__":"builtins.int","value":null}}', "'!ValueError'"),
    'U_opt_alias_item_dates[0]': (b'{"v":{"__modulith_union_type__":"test_serializer_wire_compat.Item","value":{"price":"2","qty":1,"sku":"a"}}}', "'!ValueError'"),
    'U_opt_alias_item_dates[1]': (b'{"v":{"__modulith_union_type__":"list[datetime.date]","value":["2024-05-06"]}}', "'!ValueError'"),
    'U_opt_alias_item_dates[2]': (b'{"v":{"__modulith_union_type__":"test_serializer_wire_compat.Item","value":null}}', "'!ValueError'"),
    'L_opt_alias_int_str[0]': (b'{"v":[{"__modulith_union_type__":"builtins.int","value":7},{"__modulith_union_type__":"builtins.int","value":null},{"__modulith_union_type__":"builtins.str","value":"x"}]}', "'!ValueError'"),
    'D_opt_alias_int_str[0]': (b'{"v":{"a":{"__modulith_union_type__":"builtins.int","value":7},"b":{"__modulith_union_type__":"builtins.int","value":null}}}', "'!ValueError'"),
    'L_int[0]': (b'{"v":[1,2]}', "('L_int', (('v', ('list', (('int', '1'), ('int', '2')))),))"),
    'L_dec[0]': (b'{"v":["1","2.5"]}', '(\'L_dec\', ((\'v\', (\'list\', ((\'Decimal\', "Decimal(\'1\')"), (\'Decimal\', "Decimal(\'2.5\')")))),))'),
    'L_float_dec[0]': (b'{"v":["1.5"]}', "('L_float_dec', (('v', ('list', (('float', '1.5'),))),))"),
    'L_dt[0]': (b'{"v":["2024-05-06T07:08:09.123456","2024-05-06T07:08:09+00:00"]}', "('L_dt', (('v', ('list', (('datetime', 'datetime.datetime(2024, 5, 6, 7, 8, 9, 123456)'), ('datetime', 'datetime.datetime(2024, 5, 6, 7, 8, 9, tzinfo=datetime.timezone.utc)')))),))"),
    'L_item[0]': (b'{"v":[{"price":"2","qty":1,"sku":"a"},{"__modulith_union_type__":"test_serializer_wire_compat.SpecialItem","value":{"discount":"1","price":"3","qty":2,"sku":"b"}}]}', '(\'L_item\', ((\'v\', (\'list\', ((\'Item\', ((\'price\', (\'Decimal\', "Decimal(\'2\')")), (\'qty\', (\'int\', \'1\')), (\'sku\', (\'str\', "\'a\'")))), (\'SpecialItem\', ((\'discount\', (\'Decimal\', "Decimal(\'1\')")), (\'price\', (\'Decimal\', "Decimal(\'3\')")), (\'qty\', (\'int\', \'2\')), (\'sku\', (\'str\', "\'b\'"))))))),))'),
    'L_list_item[0]': (b'{"v":[[{"price":"2","qty":1,"sku":"a"}]]}', '(\'L_list_item\', ((\'v\', (\'list\', ((\'list\', ((\'Item\', ((\'price\', (\'Decimal\', "Decimal(\'2\')")), (\'qty\', (\'int\', \'1\')), (\'sku\', (\'str\', "\'a\'")))),)),))),))'),
    'L_opt_int[0]': (b'{"v":[1,null]}', "('L_opt_int', (('v', ('list', (('int', '1'), ('NoneType', 'None')))),))"),
    'L_int_str[0]': (b'{"v":[{"__modulith_union_type__":"builtins.int","value":1},{"__modulith_union_type__":"builtins.str","value":"a"}]}', '(\'L_int_str\', ((\'v\', (\'list\', ((\'int\', \'1\'), (\'str\', "\'a\'")))),))'),
    'L_int_tuple[0]': (b'{"v":[1,2]}', "('L_int_tuple', (('v', ('list', (('int', '1'), ('int', '2')))),))"),
    'L_int_set[0]': (b'{"v":[1,2]}', "('L_int_set', (('v', ('list', (('int', '1'), ('int', '2')))),))"),
    'S_int[0]': (b'{"v":[1,2]}', '(\'S_int\', ((\'v\', (\'set\', ("(\'int\', \'1\')", "(\'int\', \'2\')"))),))'),
    'S_uuid[0]': (b'{"v":["87654321-4321-8765-4321-876543218765","12345678-1234-5678-1234-567812345678"]}', '(\'S_uuid\', ((\'v\', (\'set\', (\'(\\\'UUID\\\', "UUID(\\\'12345678-1234-5678-1234-567812345678\\\')")\', \'(\\\'UUID\\\', "UUID(\\\'87654321-4321-8765-4321-876543218765\\\')")\'))),))'),
    'S_frozen_str[0]': (b'{"v":["a"]}', '(\'S_frozen_str\', ((\'v\', (\'frozenset\', (\'(\\\'str\\\', "\\\'a\\\'")\',))),))'),
    'S_bare[0]': (b'{"v":[3,[1,2]]}', '(\'S_bare\', ((\'v\', (\'set\', ("(\'int\', \'3\')", "(\'tuple\', ((\'int\', \'1\'), (\'int\', \'2\')))"))),))'),
    'S_bare_frozen[0]': (b'{"v":[1,2.5]}', '(\'S_bare_frozen\', ((\'v\', (\'frozenset\', ("(\'float\', \'2.5\')", "(\'int\', \'1\')"))),))'),
    'S_int_list[0]': (b'{"v":[1,2]}', '(\'S_int_list\', ((\'v\', (\'set\', ("(\'int\', \'1\')", "(\'int\', \'2\')"))),))'),
    'S_frozen_set[0]': (b'{"v":[1,2]}', '(\'S_frozen_set\', ((\'v\', (\'frozenset\', ("(\'int\', \'1\')", "(\'int\', \'2\')"))),))'),
    'T_int_str[0]': (b'{"v":[1,"a"]}', '(\'T_int_str\', ((\'v\', (\'tuple\', ((\'int\', \'1\'), (\'str\', "\'a\'")))),))'),
    'T_var[0]': (b'{"v":[1,2,3]}', "('T_var', (('v', ('tuple', (('int', '1'), ('int', '2'), ('int', '3')))),))"),
    'T_date_dec[0]': (b'{"v":["2024-05-06","1.1"]}', '(\'T_date_dec\', ((\'v\', (\'tuple\', ((\'date\', \'datetime.date(2024, 5, 6)\'), (\'Decimal\', "Decimal(\'1.1\')")))),))'),
    'T_bare[0]': (b'{"v":[1,"a",null]}', '(\'T_bare\', ((\'v\', (\'tuple\', ((\'int\', \'1\'), (\'str\', "\'a\'"), (\'NoneType\', \'None\')))),))'),
    'T_arity[0]': (b'{"v":[1,2,3]}', "('T_arity', (('v', ('tuple', (('int', '1'), ('int', '2')))),))"),
    'T_arity_dt[0]': (b'{"v":[1,2,"2024-05-06T07:08:09.123456"]}', "('T_arity_dt', (('v', ('tuple', (('int', '1'), ('int', '2')))),))"),
    'T_arity_bad[0]': (b'{"v":[1,2,{"price":"1","qty":"abc","sku":"a"}]}', "('T_arity_bad', (('v', ('tuple', (('int', '1'), ('int', '2')))),))"),
    'T_list[0]': (b'{"v":[1,2]}', "('T_list', (('v', ('tuple', (('int', '1'), ('int', '2')))),))"),
    'T_int_str_u[0]': (b'{"v":[{"__modulith_union_type__":"builtins.int","value":1},{"__modulith_union_type__":"builtins.str","value":"a"}]}', '(\'T_int_str_u\', ((\'v\', (\'tuple\', ((\'int\', \'1\'), (\'str\', "\'a\'")))),))'),
    'D_str_int[0]': (b'{"v":{"a":1}}', '(\'D_str_int\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'a\\\'")\', (\'int\', \'1\')),))),))'),
    'D_int_str[0]': (b'{"v":{"-2":"b","1":"a"}}', '(\'D_int_str\', ((\'v\', (\'dict\', (("(\'int\', \'-2\')", (\'str\', "\'b\'")), ("(\'int\', \'1\')", (\'str\', "\'a\'"))))),))'),
    'D_uuid_dec[0]': (b'{"v":{"12345678-1234-5678-1234-567812345678":"1.1"}}', '(\'D_uuid_dec\', ((\'v\', (\'dict\', ((\'(\\\'UUID\\\', "UUID(\\\'12345678-1234-5678-1234-567812345678\\\')")\', (\'Decimal\', "Decimal(\'1.1\')")),))),))'),
    'D_color_int[0]': (b'{"v":{"red":1}}', '(\'D_color_int\', ((\'v\', (\'dict\', (("(\'Color\', \'RED\')", (\'int\', \'1\')),))),))'),
    'D_level_int[0]': (b'{"v":{"2":1}}', '(\'D_level_int\', ((\'v\', (\'dict\', (("(\'Level\', \'HIGH\')", (\'int\', \'1\')),))),))'),
    'D_prio_int[0]': (b'{"v":{"1":1}}', '(\'D_prio_int\', ((\'v\', (\'dict\', (("(\'Prio\', \'P1\')", (\'int\', \'1\')),))),))'),
    'D_bool_str[0]': (b'{"v":{"false":"f","true":"t"}}', '(\'D_bool_str\', ((\'v\', (\'dict\', (("(\'bool\', \'False\')", (\'str\', "\'f\'")), ("(\'bool\', \'True\')", (\'str\', "\'t\'"))))),))'),
    'D_float_str[0]': (b'{"v":{"1.5":"a","2.0":"b"}}', '(\'D_float_str\', ((\'v\', (\'dict\', (("(\'float\', \'1.5\')", (\'str\', "\'a\'")), ("(\'float\', \'2.0\')", (\'str\', "\'b\'"))))),))'),
    'D_date_int[0]': (b'{"v":{"2024-05-06":1}}', '(\'D_date_int\', ((\'v\', (\'dict\', (("(\'date\', \'datetime.date(2024, 5, 6)\')", (\'int\', \'1\')),))),))'),
    'D_dt_int[0]': (b'{"v":{"2024-05-06T07:08:09+00:00":1}}', '(\'D_dt_int\', ((\'v\', (\'dict\', (("(\'datetime\', \'datetime.datetime(2024, 5, 6, 7, 8, 9, tzinfo=datetime.timezone.utc)\')", (\'int\', \'1\')),))),))'),
    'D_dec_int[0]': (b'{"v":{"1.5":1}}', '(\'D_dec_int\', ((\'v\', (\'dict\', ((\'(\\\'Decimal\\\', "Decimal(\\\'1.5\\\')")\', (\'int\', \'1\')),))),))'),
    'D_int_key_bad[0]': (b'{"v":{"a":"x"}}', "'!ValueError'"),
    'D_int_key_bad[1]': (b'{"v":{"true":"x"}}', "'!ValueError'"),
    'D_union_key[0]': ("'!TypeError'", None),
    'D_int_str_key[0]': (b'{"v":{"1":"a"}}', '(\'D_int_str_key\', ((\'v\', (\'dict\', (("(\'int\', \'1\')", (\'str\', "\'a\'")),))),))'),
    'D_int_str_key[1]': (b'{"v":{"1":"a"}}', '(\'D_int_str_key\', ((\'v\', (\'dict\', (("(\'int\', \'1\')", (\'str\', "\'a\'")),))),))'),
    'D_int_str_key[2]': (b'{"v":{"a":"b"}}', '(\'D_int_str_key\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'a\\\'")\', (\'str\', "\'b\'")),))),))'),
    'D_str_int_key[0]': (b'{"v":{"1":"a"}}', '(\'D_str_int_key\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'1\\\'")\', (\'str\', "\'a\'")),))),))'),
    'D_str_int_key[1]': (b'{"v":{"1":"a"}}', '(\'D_str_int_key\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'1\\\'")\', (\'str\', "\'a\'")),))),))'),
    'D_optint_key[0]': ("'!TypeError'", None),
    'D_optint_key[1]': (b'{"v":{"null":"n"}}', '(\'D_optint_key\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'null\\\'")\', (\'str\', "\'n\'")),))),))'),
    'D_optstr_key[0]': ("'!TypeError'", None),
    'D_optstr_key[1]': (b'{"v":{"null":1}}', '(\'D_optstr_key\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'null\\\'")\', (\'int\', \'1\')),))),))'),
    'D_optint_key_bad[0]': (b'{"v":{"abc":"x"}}', '(\'D_optint_key_bad\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'abc\\\'")\', (\'str\', "\'x\'")),))),))'),
    'D_optint_key_bad[1]': (b'{"v":{"1.5":"x"}}', '(\'D_optint_key_bad\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'1.5\\\'")\', (\'str\', "\'x\'")),))),))'),
    'D_optuuid_key_bad[0]': (b'{"v":{"bogus":"x"}}', '(\'D_optuuid_key_bad\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'bogus\\\'")\', (\'str\', "\'x\'")),))),))'),
    'D_optdate_key_bad[0]': (b'{"v":{"5":"x"}}', '(\'D_optdate_key_bad\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'5\\\'")\', (\'str\', "\'x\'")),))),))'),
    'D_optcolor_key_bad[0]': (b'{"v":{"zzz":"x"}}', '(\'D_optcolor_key_bad\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'zzz\\\'")\', (\'str\', "\'x\'")),))),))'),
    'D_uuid_int_key_bad[0]': (b'{"v":{"bogus":"x"}}', '(\'D_uuid_int_key_bad\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'bogus\\\'")\', (\'str\', "\'x\'")),))),))'),
    'D_dec_str_key[0]': (b'{"v":{"bogus":"x"}}', "'!InvalidOperation'"),
    'D_optdec_key[0]': (b'{"v":{"null":"x"}}', "'!InvalidOperation'"),
    'D_str_list_item[0]': (b'{"v":{"k":[{"price":"2","qty":1,"sku":"a"}]}}', '(\'D_str_list_item\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'k\\\'")\', (\'list\', ((\'Item\', ((\'price\', (\'Decimal\', "Decimal(\'2\')")), (\'qty\', (\'int\', \'1\')), (\'sku\', (\'str\', "\'a\'")))),))),))),))'),
    'D_nested[0]': (b'{"v":{"k":{"1":"2"}}}', '(\'D_nested\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'k\\\'")\', (\'dict\', (("(\'int\', \'1\')", (\'Decimal\', "Decimal(\'2\')")),))),))),))'),
    'D_userid_int[0]': (b'{"v":{"4":1}}', '(\'D_userid_int\', ((\'v\', (\'dict\', (("(\'int\', \'4\')", (\'int\', \'1\')),))),))'),
    'D_str_any_dt[0]': (b'{"v":{"a":"2024-05-06T07:08:09.123456"}}', '(\'D_str_any_dt\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'a\\\'")\', (\'str\', "\'2024-05-06T07:08:09.123456\'")),))),))'),
    'D_str_any_ok[0]': (b'{"v":{"a":1,"b":[1,"x"],"c":{"d":null}}}', '(\'D_str_any_ok\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'a\\\'")\', (\'int\', \'1\')), (\'(\\\'str\\\', "\\\'b\\\'")\', (\'list\', ((\'int\', \'1\'), (\'str\', "\'x\'")))), (\'(\\\'str\\\', "\\\'c\\\'")\', (\'dict\', ((\'(\\\'str\\\', "\\\'d\\\'")\', (\'NoneType\', \'None\')),)))))),))'),
    'D_str_any_dc[0]': (b'{"v":{"a":{"label":{"__modulith_union_type__":"builtins.int","value":1}}}}', '(\'D_str_any_dc\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'a\\\'")\', (\'dict\', ((\'(\\\'str\\\', "\\\'label\\\'")\', (\'dict\', ((\'(\\\'str\\\', "\\\'__modulith_union_type__\\\'")\', (\'str\', "\'builtins.int\'")), (\'(\\\'str\\\', "\\\'value\\\'")\', (\'int\', \'1\'))))),))),))),))'),
    'D_str_any_bad[0]': (b'{"v":{"a":{"price":"1","qty":"abc","sku":"a"}}}', '(\'D_str_any_bad\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'a\\\'")\', (\'dict\', ((\'(\\\'str\\\', "\\\'price\\\'")\', (\'str\', "\'1\'")), (\'(\\\'str\\\', "\\\'qty\\\'")\', (\'str\', "\'abc\'")), (\'(\\\'str\\\', "\\\'sku\\\'")\', (\'str\', "\'a\'"))))),))),))'),
    'D_mixed_key[0]': ("'!TypeError'", None),
    'D_str_int_str[0]': (b'{"v":{"a":{"__modulith_union_type__":"builtins.int","value":1},"b":{"__modulith_union_type__":"builtins.str","value":"x"}}}', '(\'D_str_int_str\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'a\\\'")\', (\'int\', \'1\')), (\'(\\\'str\\\', "\\\'b\\\'")\', (\'str\', "\'x\'"))))),))'),
    'A_seq_int[0]': (b'{"v":[1,2]}', "('A_seq_int', (('v', ('list', (('int', '1'), ('int', '2')))),))"),
    'A_seq_int[1]': (b'{"v":[1,2]}', "('A_seq_int', (('v', ('list', (('int', '1'), ('int', '2')))),))"),
    'A_seq_int[2]': (b'{"v":[]}', "('A_seq_int', (('v', ('list', ())),))"),
    'A_seq_item[0]': (b'{"v":[{"price":"2","qty":1,"sku":"a"}]}', '(\'A_seq_item\', ((\'v\', (\'list\', ((\'dict\', ((\'(\\\'str\\\', "\\\'price\\\'")\', (\'str\', "\'2\'")), (\'(\\\'str\\\', "\\\'qty\\\'")\', (\'int\', \'1\')), (\'(\\\'str\\\', "\\\'sku\\\'")\', (\'str\', "\'a\'")))),))),))'),
    'A_seq_special[0]': (b'{"v":[{"discount":"1","price":"2","qty":1,"sku":"a"}]}', '(\'A_seq_special\', ((\'v\', (\'list\', ((\'dict\', ((\'(\\\'str\\\', "\\\'discount\\\'")\', (\'str\', "\'1\'")), (\'(\\\'str\\\', "\\\'price\\\'")\', (\'str\', "\'2\'")), (\'(\\\'str\\\', "\\\'qty\\\'")\', (\'int\', \'1\')), (\'(\\\'str\\\', "\\\'sku\\\'")\', (\'str\', "\'a\'")))),))),))'),
    'A_seq_union[0]': (b'{"v":[1,"a"]}', '(\'A_seq_union\', ((\'v\', (\'list\', ((\'int\', \'1\'), (\'str\', "\'a\'")))),))'),
    'A_seq_union[1]': (b'{"v":[1,"7"]}', '(\'A_seq_union\', ((\'v\', (\'list\', ((\'int\', \'1\'), (\'str\', "\'7\'")))),))'),
    'A_seq_opt_union[0]': (b'{"v":[1,"a"]}', '(\'A_seq_opt_union\', ((\'v\', (\'list\', ((\'int\', \'1\'), (\'str\', "\'a\'")))),))'),
    'A_seq_dec_str[0]': (b'{"v":["1.5"]}', '(\'A_seq_dec_str\', ((\'v\', (\'list\', ((\'str\', "\'1.5\'"),))),))'),
    'A_seq_dec_str[1]': (b'{"v":["1.5"]}', '(\'A_seq_dec_str\', ((\'v\', (\'list\', ((\'str\', "\'1.5\'"),))),))'),
    'A_seq_item_other[0]': (b'{"v":[{"price":"2","qty":1,"sku":"a"},{"name":"n"}]}', '(\'A_seq_item_other\', ((\'v\', (\'list\', ((\'dict\', ((\'(\\\'str\\\', "\\\'price\\\'")\', (\'str\', "\'2\'")), (\'(\\\'str\\\', "\\\'qty\\\'")\', (\'int\', \'1\')), (\'(\\\'str\\\', "\\\'sku\\\'")\', (\'str\', "\'a\'")))), (\'dict\', ((\'(\\\'str\\\', "\\\'name\\\'")\', (\'str\', "\'n\'")),))))),))'),
    'A_seq_float[0]': (b'{"v":[1,2.5]}', "('A_seq_float', (('v', ('list', (('int', '1'), ('float', '2.5')))),))"),
    'A_seq_color[0]': (b'{"v":["red"]}', '(\'A_seq_color\', ((\'v\', (\'list\', ((\'str\', "\'red\'"),))),))'),
    'A_seq_labelled[0]': (b'{"v":[{"label":1},{"label":"x"}]}', '(\'A_seq_labelled\', ((\'v\', (\'list\', ((\'dict\', ((\'(\\\'str\\\', "\\\'label\\\'")\', (\'int\', \'1\')),)), (\'dict\', ((\'(\\\'str\\\', "\\\'label\\\'")\', (\'str\', "\'x\'")),))))),))'),
    'A_seq_td[0]': (b'{"v":[{"either":"x","ratio":1}]}', '(\'A_seq_td\', ((\'v\', (\'list\', ((\'dict\', ((\'(\\\'str\\\', "\\\'either\\\'")\', (\'str\', "\'x\'")), (\'(\\\'str\\\', "\\\'ratio\\\'")\', (\'int\', \'1\')))),))),))'),
    'A_map_dec[0]': (b'{"v":{"a":"1"}}', '(\'A_map_dec\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'a\\\'")\', (\'str\', "\'1\'")),))),))'),
    'A_map_union[0]': (b'{"v":{"a":1,"b":"x"}}', '(\'A_map_union\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'a\\\'")\', (\'int\', \'1\')), (\'(\\\'str\\\', "\\\'b\\\'")\', (\'str\', "\'x\'"))))),))'),
    'A_map_int_key[0]': (b'{"v":{"1":"a"}}', '(\'A_map_int_key\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'1\\\'")\', (\'str\', "\'a\'")),))),))'),
    'A_map_union_key[0]': ("'!TypeError'", None),
    'A_mutseq[0]': (b'{"v":["2024-05-06T07:08:09.123456"]}', '(\'A_mutseq\', ((\'v\', (\'list\', ((\'str\', "\'2024-05-06T07:08:09.123456\'"),))),))'),
    'A_mutseq_tuple[0]': (b'{"v":[1,2]}', "('A_mutseq_tuple', (('v', ('list', (('int', '1'), ('int', '2')))),))"),
    'A_absset[0]': (b'{"v":[1,2]}', "('A_absset', (('v', ('list', (('int', '1'), ('int', '2')))),))"),
    'A_absset[1]': (b'{"v":[1]}', "('A_absset', (('v', ('list', (('int', '1'),))),))"),
    'A_iterable[0]': (b'{"v":["1"]}', '(\'A_iterable\', ((\'v\', (\'list\', ((\'str\', "\'1\'"),))),))'),
    'A_collection[0]': (b'{"v":[{"price":"2","qty":1,"sku":"a"}]}', '(\'A_collection\', ((\'v\', (\'list\', ((\'dict\', ((\'(\\\'str\\\', "\\\'price\\\'")\', (\'str\', "\'2\'")), (\'(\\\'str\\\', "\\\'qty\\\'")\', (\'int\', \'1\')), (\'(\\\'str\\\', "\\\'sku\\\'")\', (\'str\', "\'a\'")))),))),))'),
    'A_typing_seq[0]': (b'{"v":[1,"a"]}', '(\'A_typing_seq\', ((\'v\', (\'list\', ((\'int\', \'1\'), (\'str\', "\'a\'")))),))'),
    'A_typing_list[0]': (b'{"v":["1"]}', '(\'A_typing_list\', ((\'v\', (\'list\', ((\'Decimal\', "Decimal(\'1\')"),))),))'),
    'A_typing_dict[0]': (b'{"v":{"1":"a"}}', '(\'A_typing_dict\', ((\'v\', (\'dict\', (("(\'int\', \'1\')", (\'str\', "\'a\'")),))),))'),
    'A_seq_color_bad[0]': (b'{"v":["green"]}', '(\'A_seq_color_bad\', ((\'v\', (\'list\', ((\'str\', "\'green\'"),))),))'),
    'A_seq_int_bad[0]': (b'{"v":["abc"]}', '(\'A_seq_int_bad\', ((\'v\', (\'list\', ((\'str\', "\'abc\'"),))),))'),
    'A_map_dec_bad[0]': (b'{"v":{"k":"n/a"}}', '(\'A_map_dec_bad\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'k\\\'")\', (\'str\', "\'n/a\'")),))),))'),
    'A_seq_int_color[0]': (b'{"v":[1,"red"]}', '(\'A_seq_int_color\', ((\'v\', (\'list\', ((\'int\', \'1\'), (\'str\', "\'red\'")))),))'),
    'A_seq_int_color[1]': (b'{"v":["green"]}', '(\'A_seq_int_color\', ((\'v\', (\'list\', ((\'str\', "\'green\'"),))),))'),
    'A_list_seq_color_bad[0]': (b'{"v":[["green"]]}', '(\'A_list_seq_color_bad\', ((\'v\', (\'list\', ((\'list\', ((\'str\', "\'green\'"),)),))),))'),
    'A_seq_labelled_bad[0]': (b'{"v":[{"price":"2","qty":1,"sku":"a"}]}', '(\'A_seq_labelled_bad\', ((\'v\', (\'list\', ((\'dict\', ((\'(\\\'str\\\', "\\\'price\\\'")\', (\'str\', "\'2\'")), (\'(\\\'str\\\', "\\\'qty\\\'")\', (\'int\', \'1\')), (\'(\\\'str\\\', "\\\'sku\\\'")\', (\'str\', "\'a\'")))),))),))'),
    'A_defaultdict[0]': (b'{"v":{"a":"1"}}', '(\'A_defaultdict\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'a\\\'")\', (\'str\', "\'1\'")),))),))'),
    'A_ordered[0]': (b'{"v":{"a":"1"}}', '(\'A_ordered\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'a\\\'")\', (\'str\', "\'1\'")),))),))'),
    'A_str_seq_union[0]': (b'{"v":{"k":[1,"a"]}}', '(\'A_str_seq_union\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'k\\\'")\', (\'list\', ((\'int\', \'1\'), (\'str\', "\'a\'")))),))),))'),
    'A_seq_any_dc[0]': (b'{"v":[{"line":{"label":2}}]}', '(\'A_seq_any_dc\', ((\'v\', (\'list\', ((\'dict\', ((\'(\\\'str\\\', "\\\'line\\\'")\', (\'dict\', ((\'(\\\'str\\\', "\\\'label\\\'")\', (\'int\', \'2\')),))),)),))),))'),
    'A_map_any_dc[0]': (b'{"v":{"k":{"line":{"label":"x"}}}}', '(\'A_map_any_dc\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'k\\\'")\', (\'dict\', ((\'(\\\'str\\\', "\\\'line\\\'")\', (\'dict\', ((\'(\\\'str\\\', "\\\'label\\\'")\', (\'str\', "\'x\'")),))),))),))),))'),
    'A_seq_dict_any[0]': (b'{"v":[{"a":{"line":{"label":2}}}]}', '(\'A_seq_dict_any\', ((\'v\', (\'list\', ((\'dict\', ((\'(\\\'str\\\', "\\\'a\\\'")\', (\'dict\', ((\'(\\\'str\\\', "\\\'line\\\'")\', (\'dict\', ((\'(\\\'str\\\', "\\\'label\\\'")\', (\'int\', \'2\')),))),))),)),))),))'),
    'A_seq_any_bad[0]': (b'{"v":[{"s":{"price":"1","qty":"abc","sku":"a"}}]}', '(\'A_seq_any_bad\', ((\'v\', (\'list\', ((\'dict\', ((\'(\\\'str\\\', "\\\'s\\\'")\', (\'dict\', ((\'(\\\'str\\\', "\\\'price\\\'")\', (\'str\', "\'1\'")), (\'(\\\'str\\\', "\\\'qty\\\'")\', (\'str\', "\'abc\'")), (\'(\\\'str\\\', "\\\'sku\\\'")\', (\'str\', "\'a\'"))))),)),))),))'),
    'X_any[0]': (b'{"v":1}', "('X_any', (('v', ('int', '1')),))"),
    'X_any[1]': (b'{"v":"x"}', '(\'X_any\', ((\'v\', (\'str\', "\'x\'")),))'),
    'X_any[2]': (b'{"v":[1,"a"]}', '(\'X_any\', ((\'v\', (\'list\', ((\'int\', \'1\'), (\'str\', "\'a\'")))),))'),
    'X_any[3]': (b'{"v":{"a":1}}', '(\'X_any\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'a\\\'")\', (\'int\', \'1\')),))),))'),
    'X_any[4]': (b'{"v":null}', "('X_any', (('v', ('NoneType', 'None')),))"),
    'X_any[5]': (b'{"v":"2024-05-06T07:08:09.123456"}', '(\'X_any\', ((\'v\', (\'str\', "\'2024-05-06T07:08:09.123456\'")),))'),
    'X_any[6]': (b'{"v":{"price":"2","qty":1,"sku":"a"}}', '(\'X_any\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'price\\\'")\', (\'str\', "\'2\'")), (\'(\\\'str\\\', "\\\'qty\\\'")\', (\'int\', \'1\')), (\'(\\\'str\\\', "\\\'sku\\\'")\', (\'str\', "\'a\'"))))),))'),
    'X_any[7]': (b'{"v":[1,2]}', "('X_any', (('v', ('list', (('int', '1'), ('int', '2')))),))"),
    'X_any[8]': (b'{"v":{"1":"a"}}', '(\'X_any\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'1\\\'")\', (\'str\', "\'a\'")),))),))'),
    'X_object[0]': (b'{"v":1}', "('X_object', (('v', ('int', '1')),))"),
    'X_object[1]': (b'{"v":"2024-05-06T07:08:09.123456"}', '(\'X_object\', ((\'v\', (\'str\', "\'2024-05-06T07:08:09.123456\'")),))'),
    'X_any_bad[0]': (b'{"v":{"price":"1","qty":"abc","sku":"a"}}', '(\'X_any_bad\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'price\\\'")\', (\'str\', "\'1\'")), (\'(\\\'str\\\', "\\\'qty\\\'")\', (\'str\', "\'abc\'")), (\'(\\\'str\\\', "\\\'sku\\\'")\', (\'str\', "\'a\'"))))),))'),
    'X_list[0]': (b'{"v":[1,"a"]}', '(\'X_list\', ((\'v\', (\'list\', ((\'int\', \'1\'), (\'str\', "\'a\'")))),))'),
    'X_list[1]': (b'{"v":["1"]}', '(\'X_list\', ((\'v\', (\'list\', ((\'str\', "\'1\'"),))),))'),
    'X_list[2]': (b'{"v":[[1,2]]}', "('X_list', (('v', ('list', (('list', (('int', '1'), ('int', '2'))),))),))"),
    'X_dict[0]': (b'{"v":{"a":1}}', '(\'X_dict\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'a\\\'")\', (\'int\', \'1\')),))),))'),
    'X_dict[1]': (b'{"v":{"1":"a"}}', '(\'X_dict\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'1\\\'")\', (\'str\', "\'a\'")),))),))'),
    'X_dict[2]': (b'{"v":{"a":"2024-05-06T07:08:09.123456"}}', '(\'X_dict\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'a\\\'")\', (\'str\', "\'2024-05-06T07:08:09.123456\'")),))),))'),
    'X_typevar[0]': (b'{"v":"2024-05-06T07:08:09.123456"}', '(\'X_typevar\', ((\'v\', (\'str\', "\'2024-05-06T07:08:09.123456\'")),))'),
    'X_typevar[1]': (b'{"v":5}', "('X_typevar', (('v', ('int', '5')),))"),
    'X_box_int[0]': (b'{"v":{"item":5}}', '(\'X_box_int\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'item\\\'")\', (\'int\', \'5\')),))),))'),
    'X_box_item[0]': (b'{"v":{"item":{"price":"2","qty":1,"sku":"a"}}}', '(\'X_box_item\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'item\\\'")\', (\'dict\', ((\'(\\\'str\\\', "\\\'price\\\'")\', (\'str\', "\'2\'")), (\'(\\\'str\\\', "\\\'qty\\\'")\', (\'int\', \'1\')), (\'(\\\'str\\\', "\\\'sku\\\'")\', (\'str\', "\'a\'"))))),))),))'),
    'X_box_item[1]': (b'{"v":{"item":{"discount":"1","price":"2","qty":1,"sku":"a"}}}', '(\'X_box_item\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'item\\\'")\', (\'dict\', ((\'(\\\'str\\\', "\\\'discount\\\'")\', (\'str\', "\'1\'")), (\'(\\\'str\\\', "\\\'price\\\'")\', (\'str\', "\'2\'")), (\'(\\\'str\\\', "\\\'qty\\\'")\', (\'int\', \'1\')), (\'(\\\'str\\\', "\\\'sku\\\'")\', (\'str\', "\'a\'"))))),))),))'),
    'X_box[0]': (b'{"v":{"item":"2024-05-06T07:08:09.123456"}}', '(\'X_box\', ((\'v\', (\'Box\', ((\'item\', (\'str\', "\'2024-05-06T07:08:09.123456\'")),))),))'),
    'TD_field[0]': (b'{"v":{"either":{"__modulith_union_type__":"builtins.str","value":"s"},"n":1,"when":"2024-05-06T07:08:09+00:00"}}', '(\'TD_field\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'either\\\'")\', (\'dict\', ((\'(\\\'str\\\', "\\\'__modulith_union_type__\\\'")\', (\'str\', "\'builtins.str\'")), (\'(\\\'str\\\', "\\\'value\\\'")\', (\'str\', "\'s\'"))))), (\'(\\\'str\\\', "\\\'n\\\'")\', (\'int\', \'1\')), (\'(\\\'str\\\', "\\\'when\\\'")\', (\'str\', "\'2024-05-06T07:08:09+00:00\'"))))),))'),
    'TD_plain[0]': (b'{"v":{"either":{"__modulith_union_type__":"builtins.str","value":"7"},"ratio":1}}', '(\'TD_plain\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'either\\\'")\', (\'dict\', ((\'(\\\'str\\\', "\\\'__modulith_union_type__\\\'")\', (\'str\', "\'builtins.str\'")), (\'(\\\'str\\\', "\\\'value\\\'")\', (\'str\', "\'7\'"))))), (\'(\\\'str\\\', "\\\'ratio\\\'")\', (\'int\', \'1\'))))),))'),
    'NB_shape[0]': (b'{"v":{"r":2.0}}', '(\'NB_shape\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'r\\\'")\', (\'float\', \'2.0\')),))),))'),
    'NB_plain[0]': (b'{"v":{"x":3}}', '(\'NB_plain\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'x\\\'")\', (\'int\', \'3\')),))),))'),
    'NB_plain_dict[0]': (b'{"v":{"x":1}}', '(\'NB_plain_dict\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'x\\\'")\', (\'int\', \'1\')),))),))'),
    'NB_settings[0]': (b'{"v":{"retries":"many","when":"soon"}}', '(\'NB_settings\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'retries\\\'")\', (\'str\', "\'many\'")), (\'(\\\'str\\\', "\\\'when\\\'")\', (\'str\', "\'soon\'"))))),))'),
    'NB_seq_shape[0]': (b'{"v":[{"r":1.0}]}', '(\'NB_seq_shape\', ((\'v\', (\'list\', ((\'dict\', ((\'(\\\'str\\\', "\\\'r\\\'")\', (\'float\', \'1.0\')),)),))),))'),
    'NB_str_holds_dc[0]': (b'{"v":{"name":"n"}}', '(\'NB_str_holds_dc\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'name\\\'")\', (\'str\', "\'n\'")),))),))'),
    'DC_item[0]': (b'{"v":{"price":"2","qty":1,"sku":"a"}}', '(\'DC_item\', ((\'v\', (\'Item\', ((\'price\', (\'Decimal\', "Decimal(\'2\')")), (\'qty\', (\'int\', \'1\')), (\'sku\', (\'str\', "\'a\'"))))),))'),
    'DC_item[1]': (b'{"v":{"__modulith_union_type__":"test_serializer_wire_compat.SpecialItem","value":{"discount":"0.5","price":"2","qty":1,"sku":"a"}}}', '(\'DC_item\', ((\'v\', (\'SpecialItem\', ((\'discount\', (\'Decimal\', "Decimal(\'0.5\')")), (\'price\', (\'Decimal\', "Decimal(\'2\')")), (\'qty\', (\'int\', \'1\')), (\'sku\', (\'str\', "\'a\'"))))),))'),
    'DC_other_in_item[0]': (b'{"v":{"name":"n"}}', "'!TypeError'"),
    'DC_dict_in_item[0]': (b'{"v":{"name":"n"}}', "'!TypeError'"),
    'DC_dict_in_item[1]': (b'{"v":{"price":"2","qty":1,"sku":"a"}}', '(\'DC_dict_in_item\', ((\'v\', (\'Item\', ((\'price\', (\'Decimal\', "Decimal(\'2\')")), (\'qty\', (\'int\', \'1\')), (\'sku\', (\'str\', "\'a\'"))))),))'),
    'DC_dict_in_item[2]': (b'{"v":{"price":"2","qty":"many","sku":"a"}}', "'!ValueError'"),
    'FrozenEvt': (b'{"items":[{"price":"1","qty":1,"sku":"a"}],"tags":["a"],"when":"2024-05-06T07:08:09+00:00"}', '(\'FrozenEvt\', ((\'items\', (\'tuple\', ((\'Item\', ((\'price\', (\'Decimal\', "Decimal(\'1\')")), (\'qty\', (\'int\', \'1\')), (\'sku\', (\'str\', "\'a\'")))),))), (\'tags\', (\'frozenset\', (\'(\\\'str\\\', "\\\'a\\\'")\',))), (\'when\', (\'datetime\', \'datetime.datetime(2024, 5, 6, 7, 8, 9, tzinfo=datetime.timezone.utc)\'))))'),
    'FrozenEvt_default': (b'{"items":[],"tags":[],"when":"2024-05-06T07:08:09+00:00"}', "('FrozenEvt', (('items', ('tuple', ())), ('tags', ('frozenset', ())), ('when', ('datetime', 'datetime.datetime(2024, 5, 6, 7, 8, 9, tzinfo=datetime.timezone.utc)'))))"),
    'InitVarEvt': (b'{"a":3,"b":6}', "('InitVarEvt', (('a', ('int', '3')), ('b', ('int', '6'))))"),
    'DefaultsEvt': (b'{"a":1,"items":[],"seq":[],"when":null}', "('DefaultsEvt', (('a', ('int', '1')), ('items', ('list', ())), ('seq', ('list', ())), ('when', ('NoneType', 'None'))))"),
    'DefaultsEvt_list_seq': (b'{"a":1,"items":[],"seq":[1,2],"when":null}', "('DefaultsEvt', (('a', ('int', '1')), ('items', ('list', ())), ('seq', ('list', (('int', '1'), ('int', '2')))), ('when', ('NoneType', 'None'))))"),
    'OrderEvt': (b'{"customer":9,"items":[{"price":"2","qty":1,"sku":"a"}],"note":null,"order_id":"12345678-1234-5678-1234-567812345678","placed":"2024-05-06T07:08:09+00:00","status":"red","totals":{"t":"9.99"}}', '(\'OrderEvt\', ((\'customer\', (\'int\', \'9\')), (\'items\', (\'list\', ((\'Item\', ((\'price\', (\'Decimal\', "Decimal(\'2\')")), (\'qty\', (\'int\', \'1\')), (\'sku\', (\'str\', "\'a\'")))),))), (\'note\', (\'NoneType\', \'None\')), (\'order_id\', (\'UUID\', "UUID(\'12345678-1234-5678-1234-567812345678\')")), (\'placed\', (\'datetime\', \'datetime.datetime(2024, 5, 6, 7, 8, 9, tzinfo=datetime.timezone.utc)\')), (\'status\', (\'Color\', \'RED\')), (\'totals\', (\'dict\', ((\'(\\\'str\\\', "\\\'t\\\'")\', (\'Decimal\', "Decimal(\'9.99\')")),)))))'),
    'PlainEvt': (b'{"a":1,"when":"2024-05-06T07:08:09+00:00"}', '(\'PlainEvt\', (\'dict\', ((\'(\\\'str\\\', "\\\'a\\\'")\', (\'int\', \'1\')), (\'(\\\'str\\\', "\\\'when\\\'")\', (\'datetime\', \'datetime.datetime(2024, 5, 6, 7, 8, 9, tzinfo=datetime.timezone.utc)\')))))'),
    'PlainPrivEvt': (b'{"_cache":{},"a":1}', "'!TypeError'"),
    'SlotEvt': (b'{"a":1,"b":"2"}', '(\'SlotEvt\', (\'dict\', ((\'(\\\'str\\\', "\\\'a\\\'")\', (\'int\', \'1\')), (\'(\\\'str\\\', "\\\'b\\\'")\', (\'Decimal\', "Decimal(\'2\')")))))'),
}
LEGACY_GOLDEN: dict[str, str] = {
    'UT_int_str[0]': "('UT_int_str', (('v', ('int', '7')),))",
    'UT_int_str[1]': "('UT_int_str', (('v', ('int', '7')),))",
    'UT_int_str[2]': '(\'UT_int_str\', ((\'v\', (\'str\', "\'x\'")),))',
    'UT_str_int[0]': "('UT_str_int', (('v', ('int', '7')),))",
    'UT_str_int[1]': '(\'UT_str_int\', ((\'v\', (\'str\', "\'7\'")),))',
    'UT_int_dt[0]': "('UT_int_dt', (('v', ('int', '7')),))",
    'UT_int_dt[1]': "('UT_int_dt', (('v', ('datetime', 'datetime.datetime(2024, 1, 1, 0, 0)')),))",
    'UT_int_dt[2]': "('UT_int_dt', (('v', ('int', '7')),))",
    'UT_dt_int[0]': "('UT_dt_int', (('v', ('int', '7')),))",
    'UT_dt_int[1]': "('UT_dt_int', (('v', ('datetime', 'datetime.datetime(2024, 1, 1, 0, 0)')),))",
    'UT_int_float[0]': "('UT_int_float', (('v', ('int', '1')),))",
    'UT_int_float[1]': "('UT_int_float', (('v', ('int', '1')),))",
    'UT_float_int[0]': "('UT_float_int', (('v', ('float', '1.0')),))",
    'UT_float_int[1]': "('UT_float_int', (('v', ('float', '1.5')),))",
    'UT_dec_str[0]': '(\'UT_dec_str\', ((\'v\', (\'Decimal\', "Decimal(\'1.5\')")),))',
    'UT_dec_str[1]': "'!InvalidOperation'",
    'UT_str_dec[0]': '(\'UT_str_dec\', ((\'v\', (\'str\', "\'1.5\'")),))',
    'UT_int_dec[0]': "('UT_int_dec', (('v', ('int', '3')),))",
    'UT_int_dec[1]': '(\'UT_int_dec\', ((\'v\', (\'Decimal\', "Decimal(\'1.5\')")),))',
    'UT_uuid_str[0]': '(\'UT_uuid_str\', ((\'v\', (\'UUID\', "UUID(\'12345678-1234-5678-1234-567812345678\')")),))',
    'UT_uuid_str[1]': '(\'UT_uuid_str\', ((\'v\', (\'str\', "\'abc\'")),))',
    'UT_uuid_int[0]': "'!AttributeError'",
    'UT_uuid_int[1]': "'!AttributeError'",
    'AT_seq_color_skew[0]': '(\'AT_seq_color_skew\', ((\'v\', (\'list\', ((\'str\', "\'red\'"), (\'str\', "\'purple\'")))),))',
    'AT_seq_item_skew[0]': '(\'AT_seq_item_skew\', ((\'v\', (\'list\', ((\'dict\', ((\'(\\\'str\\\', "\\\'new\\\'")\', (\'int\', \'1\')), (\'(\\\'str\\\', "\\\'price\\\'")\', (\'str\', "\'2\'")), (\'(\\\'str\\\', "\\\'qty\\\'")\', (\'int\', \'1\')), (\'(\\\'str\\\', "\\\'sku\\\'")\', (\'str\', "\'a\'")))),))),))',
    'UT_date_dt[0]': "('UT_date_dt', (('v', ('date', 'datetime.date(2024, 1, 1)')),))",
    'UT_date_dt[1]': "('UT_date_dt', (('v', ('datetime', 'datetime.datetime(2024, 1, 1, 10, 0)')),))",
    'UT_dt_date[0]': "('UT_dt_date', (('v', ('datetime', 'datetime.datetime(2024, 1, 1, 0, 0)')),))",
    'UT_dt_date[1]': "('UT_dt_date', (('v', ('datetime', 'datetime.datetime(2024, 1, 1, 10, 0)')),))",
    'UT_li_ls[0]': "('UT_li_ls', (('v', ('list', (('int', '1'),))),))",
    'UT_li_ls[1]': "('UT_li_ls', (('v', ('list', (('int', '1'),))),))",
    'UT_li_ls[2]': '(\'UT_li_ls\', ((\'v\', (\'list\', ((\'str\', "\'a\'"),))),))',
    'UT_item_int[0]': '(\'UT_item_int\', ((\'v\', (\'Item\', ((\'price\', (\'Decimal\', "Decimal(\'2\')")), (\'qty\', (\'int\', \'1\')), (\'sku\', (\'str\', "\'a\'"))))),))',
    'UT_item_int[1]': "('UT_item_int', (('v', ('int', '4')),))",
    'UT_item_other[0]': '(\'UT_item_other\', ((\'v\', (\'Other\', ((\'name\', (\'str\', "\'n\'")),))),))',
    'UT_item_other[1]': '(\'UT_item_other\', ((\'v\', (\'Item\', ((\'price\', (\'Decimal\', "Decimal(\'2\')")), (\'qty\', (\'int\', \'1\')), (\'sku\', (\'str\', "\'a\'"))))),))',
    'UT_color_int[0]': "('UT_color_int', (('v', ('Color', 'RED')),))",
    'UT_color_int[1]': "('UT_color_int', (('v', ('int', '3')),))",
    'UT_color_int[2]': '(\'UT_color_int\', ((\'v\', (\'str\', "\'green\'")),))',
    'UT_level_str[0]': "('UT_level_str', (('v', ('Level', 'LOW')),))",
    'UT_level_str[1]': '(\'UT_level_str\', ((\'v\', (\'str\', "\'x\'")),))',
    'UT_level_str[2]': "('UT_level_str', (('v', ('Level', 'LOW')),))",
    'UT_lit_int[0]': '(\'UT_lit_int\', ((\'v\', (\'str\', "\'a\'")),))',
    'UT_lit_int[1]': "('UT_lit_int', (('v', ('int', '3')),))",
    'UT_lit_int[2]': '(\'UT_lit_int\', ((\'v\', (\'str\', "\'b\'")),))',
    'UT_bool_int[0]': "('UT_bool_int', (('v', ('bool', 'True')),))",
    'UT_bool_int[1]': "('UT_bool_int', (('v', ('int', '1')),))",
    'UT_bool_int[2]': "('UT_bool_int', (('v', ('bool', 'True')),))",
    'UT_int_none_str[0]': "('UT_int_none_str', (('v', ('NoneType', 'None')),))",
    'UT_int_none_str[1]': "('UT_int_none_str', (('v', ('int', '7')),))",
    'UT_int_none_str[2]': "('UT_int_none_str', (('v', ('int', '7')),))",
    'UT_dt_dec[0]': '(\'UT_dt_dec\', ((\'v\', (\'Decimal\', "Decimal(\'1.5\')")),))',
    'UT_dt_dec[1]': "('UT_dt_dec', (('v', ('datetime', 'datetime.datetime(2024, 1, 1, 0, 0)')),))",
    'UT_dict_dt[0]': '(\'UT_dict_dt\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'a\\\'")\', (\'datetime\', \'datetime.datetime(2024, 1, 1, 0, 0)\')),))),))',
    'UT_dict_dt[1]': '(\'UT_dict_dt\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'a\\\'")\', (\'int\', \'1\')),))),))',
    'UT_li_dt[0]': "('UT_li_dt', (('v', ('list', (('datetime', 'datetime.datetime(2024, 1, 1, 0, 0)'),))),))",
    'UT_li_dt[1]': "('UT_li_dt', (('v', ('list', (('int', '1'),))),))",
    'UT_tagged_li_ls[0]': "('UT_tagged_li_ls', (('v', ('list', (('int', '1'), ('int', '2')))),))",
    'UT_tagged_li_ls[1]': "'!ValueError'",
    'V_int_str[0]': "('V_int_str', (('v', ('int', '7')),))",
    'V_int_str[1]': "'!ValueError'",
    'V_int_str[2]': "('V_int_str', (('v', ('int', '8')),))",
    'V_float_str[0]': "('V_float_str', (('v', ('float', '1.5')),))",
    'V_float_str[1]': "('V_float_str', (('v', ('float', '7.0')),))",
    'V_bool_str[0]': "('V_bool_str', (('v', ('bool', 'True')),))",
    'V_bool_str[1]': "('V_bool_str', (('v', ('bool', 'False')),))",
    'V_bool_str[2]': '(\'V_bool_str\', ((\'v\', (\'str\', "\'yes\'")),))',
    'V_opt_int[0]': "('V_opt_int', (('v', ('int', '7')),))",
    'V_opt_float[0]': "('V_opt_float', (('v', ('float', '2.5')),))",
    'V_opt_status[0]': '(\'V_opt_status\', ((\'v\', (\'str\', "\'refunded\'")),))',
    'V_opt_item[0]': '(\'V_opt_item\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'new_field\\\'")\', (\'int\', \'1\')), (\'(\\\'str\\\', "\\\'price\\\'")\', (\'str\', "\'2\'")), (\'(\\\'str\\\', "\\\'qty\\\'")\', (\'int\', \'1\')), (\'(\\\'str\\\', "\\\'sku\\\'")\', (\'str\', "\'a\'"))))),))',
    'V_seq_item_extra[0]': '(\'V_seq_item_extra\', ((\'v\', (\'list\', ((\'dict\', ((\'(\\\'str\\\', "\\\'new_field\\\'")\', (\'int\', \'1\')), (\'(\\\'str\\\', "\\\'price\\\'")\', (\'str\', "\'2\'")), (\'(\\\'str\\\', "\\\'qty\\\'")\', (\'int\', \'1\')), (\'(\\\'str\\\', "\\\'sku\\\'")\', (\'str\', "\'a\'")))),))),))',
    'V_seq_int_str[0]': '(\'V_seq_int_str\', ((\'v\', (\'list\', ((\'str\', "\'7\'"),))),))',
    'K_optint[0]': '(\'K_optint\', ((\'v\', (\'dict\', (("(\'int\', \'1\')", (\'str\', "\'a\'")), (\'(\\\'str\\\', "\\\'null\\\'")\', (\'str\', "\'n\'"))))),))',
    'K_int[0]': '(\'K_int\', ((\'v\', (\'dict\', (("(\'int\', \'1\')", (\'str\', "\'a\'")),))),))',
    'K_intstr[0]': '(\'K_intstr\', ((\'v\', (\'dict\', (("(\'int\', \'1\')", (\'str\', "\'a\'")), (\'(\\\'str\\\', "\\\'x\\\'")\', (\'str\', "\'b\'"))))),))',
    'K_strint[0]': '(\'K_strint\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'1\\\'")\', (\'str\', "\'a\'")),))),))',
    'K_bool[0]': '(\'K_bool\', ((\'v\', (\'dict\', (("(\'bool\', \'False\')", (\'str\', "\'b\'")), ("(\'bool\', \'True\')", (\'str\', "\'a\'"))))),))',
    'K_float[0]': '(\'K_float\', ((\'v\', (\'dict\', (("(\'float\', \'1.5\')", (\'str\', "\'a\'")), ("(\'float\', \'inf\')", (\'str\', "\'i\'")), ("(\'float\', \'nan\')", (\'str\', "\'n\'"))))),))',
    'K_lit[0]': '(\'K_lit\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'1\\\'")\', (\'str\', "\'a\'")),))),))',
    'K_level[0]': '(\'K_level\', ((\'v\', (\'dict\', (("(\'Level\', \'LOW\')", (\'str\', "\'a\'")),))),))',
    'K_prio[0]': '(\'K_prio\', ((\'v\', (\'dict\', (("(\'Prio\', \'P1\')", (\'str\', "\'a\'")),))),))',
    'K_mixed[0]': "'!ValueError'",
    'K_dt_int[0]': '(\'K_dt_int\', ((\'v\', (\'dict\', (("(\'datetime\', \'datetime.datetime(2024, 1, 1, 0, 0)\')", (\'str\', "\'b\'")), ("(\'int\', \'1\')", (\'str\', "\'a\'"))))),))',
    'K_int_dt[0]': '(\'K_int_dt\', ((\'v\', (\'dict\', (("(\'datetime\', \'datetime.datetime(2024, 1, 1, 0, 0)\')", (\'str\', "\'b\'")), ("(\'int\', \'1\')", (\'str\', "\'a\'"))))),))',
}
# fmt: on


@dataclass(frozen=True)
class Change:
    """What the current code does instead of 0.13.2, and why that is allowed."""

    now: bytes | str
    reason: str


# changes: begin
# fmt: off
# Cases whose bytes differ from 0.13.2's: label -> the bytes written now (or the
# canon of the error serialize raises now).
WIRE_CHANGES: dict[str, Change] = {
    'A_map_union_key[0]': Change(
        b'{"v":{"1":"a","2":"b"}}',
        '0.13.2 refused dict keys that do not sort together; they are now sent as the text JSON makes of them, which its consumers read',
    ),
    'D_mixed_key[0]': Change(
        b'{"v":{"1":1,"two":2}}',
        '0.13.2 refused dict keys that do not sort together; they are now sent as the text JSON makes of them, which its consumers read',
    ),
    'D_optint_key[0]': Change(
        b'{"v":{"1":"a","null":"n"}}',
        '0.13.2 refused dict keys that do not sort together; they are now sent as the text JSON makes of them, which its consumers read',
    ),
    'D_optstr_key[0]': Change(
        b'{"v":{"a":2,"null":1}}',
        '0.13.2 refused dict keys that do not sort together; they are now sent as the text JSON makes of them, which its consumers read',
    ),
    'D_union_key[0]': Change(
        b'{"v":{"1":1,"a":2}}',
        '0.13.2 refused dict keys that do not sort together; they are now sent as the text JSON makes of them, which its consumers read',
    ),
    'A_list_seq_color_bad[0]': Change(
        "'!TypeError'",
        '0.13.2 consumers delivered this value unchanged, but this release decodes Optional[X] like X and raises on it, so serialize refuses the event at publish (the upgrade note lists it)',
    ),
    'A_map_dec_bad[0]': Change(
        "'!TypeError'",
        '0.13.2 consumers delivered this value unchanged, but this release decodes Optional[X] like X and raises on it, so serialize refuses the event at publish (the upgrade note lists it)',
    ),
    'A_seq_color_bad[0]': Change(
        "'!TypeError'",
        '0.13.2 consumers delivered this value unchanged, but this release decodes Optional[X] like X and raises on it, so serialize refuses the event at publish (the upgrade note lists it)',
    ),
    'A_seq_int_bad[0]': Change(
        "'!TypeError'",
        '0.13.2 consumers delivered this value unchanged, but this release decodes Optional[X] like X and raises on it, so serialize refuses the event at publish (the upgrade note lists it)',
    ),
    'A_seq_int_color[1]': Change(
        "'!TypeError'",
        '0.13.2 consumers delivered this value unchanged, but this release decodes Optional[X] like X and raises on it, so serialize refuses the event at publish (the upgrade note lists it)',
    ),
    'A_seq_item_other[0]': Change(
        b'{"v":[{"__modulith_union_type__":"test_serializer_wire_compat.Item","value":{"price":"2","qty":1,"sku":"a"}},{"__modulith_union_type__":"test_serializer_wire_compat.Other","value":{"name":"n"}}]}',
        'a dataclass in a union inside an abstract collection reached 0.13.2 consumers as a plain dict, and its bare fields can fit another member; it now carries the tag a list item already had, so a 0.13.2 consumer gets the tagged dict instead of the field dict',
    ),
    'A_seq_special[0]': Change(
        b'{"v":[{"__modulith_union_type__":"test_serializer_wire_compat.SpecialItem","value":{"discount":"1","price":"2","qty":1,"sku":"a"}}]}',
        'a dataclass subclass value did not survive 0.13.2 (consumers got a plain dict); it now carries the subclass tag a nested dataclass field already used, so a 0.13.2 consumer gets the tagged dict instead of the field dict',
    ),
    'C_color_bad[0]': Change(
        "'!TypeError'",
        'every 0.13.2 consumer raised on these bytes, so serialize refuses the event instead of writing a row nobody can decode',
    ),
    'C_decimal_dict[0]': Change(
        "'!TypeError'",
        'every 0.13.2 consumer raised on these bytes, so serialize refuses the event instead of writing a row nobody can decode',
    ),
    'C_int_bad[0]': Change(
        "'!TypeError'",
        'every 0.13.2 consumer raised on these bytes, so serialize refuses the event instead of writing a row nobody can decode',
    ),
    'C_int_dec[1]': Change(
        "'!TypeError'",
        'every 0.13.2 consumer raised on these bytes, so serialize refuses the event instead of writing a row nobody can decode',
    ),
    'C_opt_bad_color[0]': Change(
        "'!TypeError'",
        '0.13.2 consumers delivered this value unchanged, but this release decodes Optional[X] like X and raises on it, so serialize refuses the event at publish (the upgrade note lists it)',
    ),
    'C_opt_bad_date[0]': Change(
        "'!TypeError'",
        '0.13.2 consumers delivered this value unchanged, but this release decodes Optional[X] like X and raises on it, so serialize refuses the event at publish (the upgrade note lists it)',
    ),
    'C_opt_bad_dec[0]': Change(
        "'!TypeError'",
        'every 0.13.2 consumer raised on these bytes, so serialize refuses the event instead of writing a row nobody can decode',
    ),
    'C_opt_bad_dt[0]': Change(
        "'!TypeError'",
        '0.13.2 consumers delivered this value unchanged, but this release decodes Optional[X] like X and raises on it, so serialize refuses the event at publish (the upgrade note lists it)',
    ),
    'C_opt_bad_ints[0]': Change(
        "'!TypeError'",
        '0.13.2 consumers delivered this value unchanged, but this release decodes Optional[X] like X and raises on it, so serialize refuses the event at publish (the upgrade note lists it)',
    ),
    'C_opt_bad_item[0]': Change(
        "'!TypeError'",
        '0.13.2 consumers delivered this value unchanged, but this release decodes Optional[X] like X and raises on it, so serialize refuses the event at publish (the upgrade note lists it)',
    ),
    'C_opt_bad_items[0]': Change(
        "'!TypeError'",
        '0.13.2 consumers delivered this value unchanged, but this release decodes Optional[X] like X and raises on it, so serialize refuses the event at publish (the upgrade note lists it)',
    ),
    'C_opt_bad_level[0]': Change(
        "'!TypeError'",
        '0.13.2 consumers delivered this value unchanged, but this release decodes Optional[X] like X and raises on it, so serialize refuses the event at publish (the upgrade note lists it)',
    ),
    'C_opt_bad_uuid[0]': Change(
        "'!TypeError'",
        '0.13.2 consumers delivered this value unchanged, but this release decodes Optional[X] like X and raises on it, so serialize refuses the event at publish (the upgrade note lists it)',
    ),
    'C_opt_uuid_not_str[0]': Change(
        "'!TypeError'",
        'every 0.13.2 consumer raised on these bytes, so serialize refuses the event instead of writing a row nobody can decode',
    ),
    'C_uuid_not_str[0]': Change(
        "'!TypeError'",
        'every 0.13.2 consumer raised on these bytes, so serialize refuses the event instead of writing a row nobody can decode',
    ),
    'C_uuid_not_str[1]': Change(
        "'!TypeError'",
        'every 0.13.2 consumer raised on these bytes, so serialize refuses the event instead of writing a row nobody can decode',
    ),
    'C_uuid_not_str[2]': Change(
        "'!TypeError'",
        'every 0.13.2 consumer raised on these bytes, so serialize refuses the event instead of writing a row nobody can decode',
    ),
    'C_uuid_not_str[3]': Change(
        "'!TypeError'",
        'every 0.13.2 consumer raised on these bytes, so serialize refuses the event instead of writing a row nobody can decode',
    ),
    'DC_dict_in_item[0]': Change(
        "'!TypeError'",
        'every 0.13.2 consumer raised on these bytes, so serialize refuses the event instead of writing a row nobody can decode',
    ),
    'DC_dict_in_item[2]': Change(
        "'!TypeError'",
        'every 0.13.2 consumer raised on these bytes, so serialize refuses the event instead of writing a row nobody can decode',
    ),
    'DC_other_in_item[0]': Change(
        "'!TypeError'",
        'every 0.13.2 consumer raised on these bytes, so serialize refuses the event instead of writing a row nobody can decode',
    ),
    'D_int_key_bad[0]': Change(
        "'!TypeError'",
        'every 0.13.2 consumer raised on these bytes, so serialize refuses the event instead of writing a row nobody can decode',
    ),
    'D_int_key_bad[1]': Change(
        "'!TypeError'",
        'every 0.13.2 consumer raised on these bytes, so serialize refuses the event instead of writing a row nobody can decode',
    ),
    'L_uuid_not_str[0]': Change(
        "'!TypeError'",
        'every 0.13.2 consumer raised on these bytes, so serialize refuses the event instead of writing a row nobody can decode',
    ),
    'NB_plain[0]': Change(
        b'{"v":{"__modulith_union_type__":"test_serializer_wire_compat.PlainChild","value":{"x":3}}}',
        'a dataclass subclass value did not survive 0.13.2 (consumers got a plain dict); it now carries the subclass tag a nested dataclass field already used, so a 0.13.2 consumer gets the tagged dict instead of the field dict',
    ),
    'NB_seq_shape[0]': Change(
        b'{"v":[{"__modulith_union_type__":"test_serializer_wire_compat.Circle","value":{"r":1.0}}]}',
        'a dataclass subclass value did not survive 0.13.2 (consumers got a plain dict); it now carries the subclass tag a nested dataclass field already used, so a 0.13.2 consumer gets the tagged dict instead of the field dict',
    ),
    'NB_shape[0]': Change(
        b'{"v":{"__modulith_union_type__":"test_serializer_wire_compat.Circle","value":{"r":2.0}}}',
        'a dataclass subclass value did not survive 0.13.2 (consumers got a plain dict); it now carries the subclass tag a nested dataclass field already used, so a 0.13.2 consumer gets the tagged dict instead of the field dict',
    ),
    'PlainPrivEvt': Change(
        "'!TypeError'",
        'every 0.13.2 consumer raised on these bytes, so serialize refuses the event instead of writing a row nobody can decode',
    ),
    'U_dict_int_str[1]': Change(
        b'{"v":{"__modulith_union_type__":"dict[str, str]","value":{"a":"x"}}}',
        "0.13.2 tagged the first member of one class (list[int] for a list[str] value), so its consumers rebuilt the wrong type or raised; the tag now names the member the items fit, which 0.13.2's decoder reads correctly",
    ),
    'U_listint_liststr[1]': Change(
        b'{"v":{"__modulith_union_type__":"list[str]","value":["1","2"]}}',
        "0.13.2 tagged the first member of one class (list[int] for a list[str] value), so its consumers rebuilt the wrong type or raised; the tag now names the member the items fit, which 0.13.2's decoder reads correctly",
    ),
    'U_listint_liststr[2]': Change(
        b'{"v":{"__modulith_union_type__":"list[str]","value":["a"]}}',
        "0.13.2 tagged the first member of one class (list[int] for a list[str] value), so its consumers rebuilt the wrong type or raised; the tag now names the member the items fit, which 0.13.2's decoder reads correctly",
    ),
    'U_uuid_int_float[0]': Change(
        "'!TypeError'",
        'every 0.13.2 consumer raised on these bytes, so serialize refuses the event instead of writing a row nobody can decode',
    ),
}

# 0.13.2's bytes the current decoder reads differently: label -> the canon of
# what it decodes now.
DECODE_CHANGES: dict[str, Change] = {
    'A_absset[0]': Change(
        '(\'A_absset\', ((\'v\', (\'frozenset\', ("(\'int\', \'1\')", "(\'int\', \'2\')"))),))',
        '0.13.2 handed an abstract collection (or TypedDict) over as parsed JSON; its elements now decode by their annotation (Set as a frozenset)',
    ),
    'A_absset[1]': Change(
        '(\'A_absset\', ((\'v\', (\'frozenset\', ("(\'int\', \'1\')",))),))',
        '0.13.2 handed an abstract collection (or TypedDict) over as parsed JSON; its elements now decode by their annotation (Set as a frozenset)',
    ),
    'A_collection[0]': Change(
        '(\'A_collection\', ((\'v\', (\'list\', ((\'Item\', ((\'price\', (\'Decimal\', "Decimal(\'2\')")), (\'qty\', (\'int\', \'1\')), (\'sku\', (\'str\', "\'a\'")))),))),))',
        '0.13.2 handed an abstract collection (or TypedDict) over as parsed JSON; its elements now decode by their annotation',
    ),
    'A_defaultdict[0]': Change(
        '(\'A_defaultdict\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'a\\\'")\', (\'Decimal\', "Decimal(\'1\')")),))),))',
        '0.13.2 handed an abstract collection (or TypedDict) over as parsed JSON; its elements now decode by their annotation',
    ),
    'A_iterable[0]': Change(
        '(\'A_iterable\', ((\'v\', (\'list\', ((\'Decimal\', "Decimal(\'1\')"),))),))',
        '0.13.2 handed an abstract collection (or TypedDict) over as parsed JSON; its elements now decode by their annotation',
    ),
    'A_list_seq_color_bad[0]': Change(
        "'!ValueError'",
        'an abstract collection naming no class a dataclass fills decodes like its concrete form and raises on an item its type rejects, where 0.13.2 delivered the parsed JSON',
    ),
    'A_map_dec[0]': Change(
        '(\'A_map_dec\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'a\\\'")\', (\'Decimal\', "Decimal(\'1\')")),))),))',
        '0.13.2 handed an abstract collection (or TypedDict) over as parsed JSON; its elements now decode by their annotation',
    ),
    'A_map_dec_bad[0]': Change(
        "'!InvalidOperation'",
        'an abstract collection naming no class a dataclass fills decodes like its concrete form and raises on an item its type rejects, where 0.13.2 delivered the parsed JSON',
    ),
    'A_map_int_key[0]': Change(
        '(\'A_map_int_key\', ((\'v\', (\'dict\', (("(\'int\', \'1\')", (\'str\', "\'a\'")),))),))',
        '0.13.2 handed an abstract collection (or TypedDict) over as parsed JSON; its elements now decode by their annotation',
    ),
    'A_mutseq[0]': Change(
        "('A_mutseq', (('v', ('list', (('datetime', 'datetime.datetime(2024, 5, 6, 7, 8, 9, 123456)'),))),))",
        '0.13.2 handed an abstract collection (or TypedDict) over as parsed JSON; its elements now decode by their annotation',
    ),
    'A_ordered[0]': Change(
        '(\'A_ordered\', ((\'v\', (\'OrderedDict\', ((\'(\\\'str\\\', "\\\'a\\\'")\', (\'Decimal\', "Decimal(\'1\')")),))),))',
        '0.13.2 handed an OrderedDict over as parsed JSON, a dict; it is now rebuilt, its values by their annotation',
    ),
    'PlainPrivEvt': Change(
        '(\'PlainPrivEvt\', (\'dict\', ((\'(\\\'str\\\', "\\\'_cache\\\'")\', (\'dict\', ())), (\'(\\\'str\\\', "\\\'a\\\'")\', (\'int\', \'1\')))))',
        'every 0.13.2 consumer raised on a stored field the event class does not take; it is now left out, with a WARNING',
    ),
    'A_seq_color[0]': Change(
        "('A_seq_color', (('v', ('list', (('Color', 'RED'),))),))",
        '0.13.2 handed an abstract collection (or TypedDict) over as parsed JSON; its elements now decode by their annotation',
    ),
    'A_seq_color_bad[0]': Change(
        "'!ValueError'",
        'an abstract collection naming no class a dataclass fills decodes like its concrete form and raises on an item its type rejects, where 0.13.2 delivered the parsed JSON',
    ),
    'A_seq_int_bad[0]': Change(
        "'!ValueError'",
        'an abstract collection naming no class a dataclass fills decodes like its concrete form and raises on an item its type rejects, where 0.13.2 delivered the parsed JSON',
    ),
    'A_seq_int_color[0]': Change(
        "('A_seq_int_color', (('v', ('list', (('int', '1'), ('Color', 'RED')))),))",
        '0.13.2 handed an abstract collection (or TypedDict) over as parsed JSON; its elements now decode by their annotation',
    ),
    'A_seq_int_color[1]': Change(
        "'!ValueError'",
        'an abstract collection naming no class a dataclass fills decodes like its concrete form and raises on an item its type rejects, where 0.13.2 delivered the parsed JSON',
    ),
    'A_seq_item[0]': Change(
        '(\'A_seq_item\', ((\'v\', (\'list\', ((\'Item\', ((\'price\', (\'Decimal\', "Decimal(\'2\')")), (\'qty\', (\'int\', \'1\')), (\'sku\', (\'str\', "\'a\'")))),))),))',
        '0.13.2 handed an abstract collection (or TypedDict) over as parsed JSON; its elements now decode by their annotation',
    ),
    'A_seq_item_other[0]': Change(
        '(\'A_seq_item_other\', ((\'v\', (\'list\', ((\'Item\', ((\'price\', (\'Decimal\', "Decimal(\'2\')")), (\'qty\', (\'int\', \'1\')), (\'sku\', (\'str\', "\'a\'")))), (\'Other\', ((\'name\', (\'str\', "\'n\'")),))))),))',
        '0.13.2 handed an abstract collection (or TypedDict) over as parsed JSON; its elements now decode by their annotation',
    ),
    'A_seq_labelled[0]': Change(
        '(\'A_seq_labelled\', ((\'v\', (\'list\', ((\'Labelled\', ((\'label\', (\'int\', \'1\')),)), (\'Labelled\', ((\'label\', (\'str\', "\'x\'")),))))),))',
        '0.13.2 handed an abstract collection (or TypedDict) over as parsed JSON; its elements now decode by their annotation',
    ),
    'C_date[1]': Change(
        "('C_date', (('v', ('datetime', 'datetime.datetime(2024, 5, 6, 7, 8, 9, 123456)')),))",
        '0.13.2 raised on a datetime in a date field (a datetime is a date); it now decodes as that datetime',
    ),
    'C_date[2]': Change(
        "('C_date', (('v', ('datetime', 'datetime.datetime(2024, 5, 6, 7, 8, 9, tzinfo=datetime.timezone.utc)')),))",
        '0.13.2 raised on a datetime in a date field (a datetime is a date); it now decodes as that datetime',
    ),
    'C_int[3]': Change(
        "('C_int', (('v', ('float', '1.5')),))",
        '0.13.2 truncated 1.5 to 1 in an int field; decode no longer truncates',
    ),
    'C_mixed[1]': Change(
        "('C_mixed', (('v', ('Mixed', 'TWO')),))",
        "0.13.2 parsed a mixed-value Enum's string as an int and raised; the member is now found by its value",
    ),
    'C_money[0]': Change(
        "('C_money', (('v', ('Money', 'TWO')),))",
        '0.13.2 raised on an Enum member whose value JSON lacks; its JSON form now decodes to the member',
    ),
    'C_opt_bad_color[0]': Change(
        "'!ValueError'",
        "Optional[X] decodes like X: a value X's decode rejects raises instead of reaching the listener unchanged",
    ),
    'C_opt_bad_date[0]': Change(
        "'!ValueError'",
        "Optional[X] decodes like X: a value X's decode rejects raises instead of reaching the listener unchanged",
    ),
    'C_opt_bad_dt[0]': Change(
        "'!ValueError'",
        "Optional[X] decodes like X: a value X's decode rejects raises instead of reaching the listener unchanged",
    ),
    'C_opt_bad_ints[0]': Change(
        "'!ValueError'",
        "Optional[X] decodes like X: a value X's decode rejects raises instead of reaching the listener unchanged",
    ),
    'C_opt_bad_item[0]': Change(
        "'!TypeError'",
        "Optional[X] decodes like X: a value X's decode rejects raises instead of reaching the listener unchanged",
    ),
    'C_opt_bad_items[0]': Change(
        "'!TypeError'",
        "Optional[X] decodes like X: a value X's decode rejects raises instead of reaching the listener unchanged",
    ),
    'C_opt_bad_level[0]': Change(
        "'!ValueError'",
        "Optional[X] decodes like X: a value X's decode rejects raises instead of reaching the listener unchanged",
    ),
    'C_opt_bad_uuid[0]': Change(
        "'!ValueError'",
        "Optional[X] decodes like X: a value X's decode rejects raises instead of reaching the listener unchanged",
    ),
    'C_opt_date[1]': Change(
        "('C_opt_date', (('v', ('datetime', 'datetime.datetime(2024, 5, 6, 7, 8, 9, 123456)')),))",
        '0.13.2 delivered a datetime in a date field as its string; it now decodes as that datetime',
    ),
    'C_opt_int[4]': Change(
        "('C_opt_int', (('v', ('float', '1.5')),))",
        '0.13.2 truncated 1.5 to 1 in an int field; decode no longer truncates',
    ),
    'C_opt_uuid_not_str[0]': Change(
        "'!TypeError'",
        'a UUID decode of a value that is no string raises TypeError, where 0.13.2 raised AttributeError',
    ),
    'C_pair[0]': Change(
        "('C_pair', (('v', ('Pair', 'B')),))",
        '0.13.2 raised on an Enum member whose value JSON lacks; its JSON form now decodes to the member',
    ),
    'C_uuid_not_str[0]': Change(
        "'!TypeError'",
        'a UUID decode of a value that is no string raises TypeError, where 0.13.2 raised AttributeError',
    ),
    'C_uuid_not_str[1]': Change(
        "'!TypeError'",
        'a UUID decode of a value that is no string raises TypeError, where 0.13.2 raised AttributeError',
    ),
    'C_uuid_not_str[2]': Change(
        "'!TypeError'",
        'a UUID decode of a value that is no string raises TypeError, where 0.13.2 raised AttributeError',
    ),
    'C_uuid_not_str[3]': Change(
        "'!TypeError'",
        'a UUID decode of a value that is no string raises TypeError, where 0.13.2 raised AttributeError',
    ),
    'D_dec_str_key[0]': Change(
        '(\'D_dec_str_key\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'bogus\\\'")\', (\'str\', "\'x\'")),))),))',
        'a Decimal key member that cannot parse the string raises InvalidOperation, which 0.13.2 did not catch; the str member now takes it',
    ),
    'D_opt_alias_int_str[0]': Change(
        '(\'D_opt_alias_int_str\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'a\\\'")\', (\'int\', \'7\')), (\'(\\\'str\\\', "\\\'b\\\'")\', (\'NoneType\', \'None\'))))),))',
        '0.13.2 read an Optional of an alias of a union as the alias alone, so the tag of the union member serialize wrote named no member and every consumer raised; it now decodes as the union written out does',
    ),
    'D_optdec_key[0]': Change(
        '(\'D_optdec_key\', ((\'v\', (\'dict\', (("(\'NoneType\', \'None\')", (\'str\', "\'x\'")),))),))',
        "a Decimal key member that cannot parse 'null' raises InvalidOperation, which 0.13.2 did not catch; it now decodes back to None",
    ),
    'D_optint_key[1]': Change(
        '(\'D_optint_key\', ((\'v\', (\'dict\', (("(\'NoneType\', \'None\')", (\'str\', "\'n\'")),))),))',
        "json.dumps writes a None key as 'null'; under Optional[int] it decodes back to None (0.13.2 delivered 'null')",
    ),
    'L_opt_alias_int_str[0]': Change(
        '(\'L_opt_alias_int_str\', ((\'v\', (\'list\', ((\'int\', \'7\'), (\'NoneType\', \'None\'), (\'str\', "\'x\'")))),))',
        '0.13.2 read an Optional of an alias of a union as the alias alone, so the tag of the union member serialize wrote named no member and every consumer raised; it now decodes as the union written out does',
    ),
    'L_uuid_not_str[0]': Change(
        "'!TypeError'",
        'a UUID decode of a value that is no string raises TypeError, where 0.13.2 raised AttributeError',
    ),
    'TD_field[0]': Change(
        '(\'TD_field\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'either\\\'")\', (\'str\', "\'s\'")), (\'(\\\'str\\\', "\\\'n\\\'")\', (\'int\', \'1\')), (\'(\\\'str\\\', "\\\'when\\\'")\', (\'datetime\', \'datetime.datetime(2024, 5, 6, 7, 8, 9, tzinfo=datetime.timezone.utc)\'))))),))',
        '0.13.2 handed an abstract collection (or TypedDict) over as parsed JSON; its elements now decode by their annotation',
    ),
    'TD_plain[0]': Change(
        '(\'TD_plain\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'either\\\'")\', (\'str\', "\'7\'")), (\'(\\\'str\\\', "\\\'ratio\\\'")\', (\'float\', \'1.0\'))))),))',
        '0.13.2 handed an abstract collection (or TypedDict) over as parsed JSON; its elements now decode by their annotation',
    ),
    'T_arity[0]': Change(
        "('T_arity', (('v', ('tuple', (('int', '1'), ('int', '2'), ('int', '3')))),))",
        '0.13.2 dropped tuple items past the declared length; decode keeps them',
    ),
    'T_arity_bad[0]': Change(
        '(\'T_arity_bad\', ((\'v\', (\'tuple\', ((\'int\', \'1\'), (\'int\', \'2\'), (\'dict\', ((\'(\\\'str\\\', "\\\'price\\\'")\', (\'str\', "\'1\'")), (\'(\\\'str\\\', "\\\'qty\\\'")\', (\'str\', "\'abc\'")), (\'(\\\'str\\\', "\\\'sku\\\'")\', (\'str\', "\'a\'"))))))),))',
        '0.13.2 dropped tuple items past the declared length; decode keeps them, in their JSON form',
    ),
    'T_arity_dt[0]': Change(
        '(\'T_arity_dt\', ((\'v\', (\'tuple\', ((\'int\', \'1\'), (\'int\', \'2\'), (\'str\', "\'2024-05-06T07:08:09.123456\'")))),))',
        '0.13.2 dropped tuple items past the declared length; decode keeps them, in their JSON form',
    ),
    'U_dict_int_str[1]': Change(
        '(\'U_dict_int_str\', ((\'v\', (\'dict\', ((\'(\\\'str\\\', "\\\'a\\\'")\', (\'str\', "\'x\'")),))),))',
        '0.13.2 mis-tagged this dict[str, str] value dict[str, int] and raised; it now decodes as the member its values have',
    ),
    'U_listint_liststr[1]': Change(
        '(\'U_listint_liststr\', ((\'v\', (\'list\', ((\'str\', "\'1\'"), (\'str\', "\'2\'")))),))',
        '0.13.2 mis-tagged this list[str] value list[int] and rebuilt ints or raised; it now decodes as the member its items have, unparsed',
    ),
    'U_listint_liststr[2]': Change(
        '(\'U_listint_liststr\', ((\'v\', (\'list\', ((\'str\', "\'a\'"),))),))',
        '0.13.2 mis-tagged this list[str] value list[int] and rebuilt ints or raised; it now decodes as the member its items have, unparsed',
    ),
    'U_opt_alias_int_str[0]': Change(
        "('U_opt_alias_int_str', (('v', ('int', '7')),))",
        '0.13.2 read an Optional of an alias of a union as the alias alone, so the tag of the union member serialize wrote named no member and every consumer raised; it now decodes as the union written out does',
    ),
    'U_opt_alias_int_str[1]': Change(
        '(\'U_opt_alias_int_str\', ((\'v\', (\'str\', "\'x\'")),))',
        '0.13.2 read an Optional of an alias of a union as the alias alone, so the tag of the union member serialize wrote named no member and every consumer raised; it now decodes as the union written out does',
    ),
    'U_opt_alias_int_str[2]': Change(
        "('U_opt_alias_int_str', (('v', ('NoneType', 'None')),))",
        '0.13.2 read an Optional of an alias of a union as the alias alone, so the tag of the union member serialize wrote named no member and every consumer raised; it now decodes as the union written out does',
    ),
    'U_opt_alias_item_dates[0]': Change(
        '(\'U_opt_alias_item_dates\', ((\'v\', (\'Item\', ((\'price\', (\'Decimal\', "Decimal(\'2\')")), (\'qty\', (\'int\', \'1\')), (\'sku\', (\'str\', "\'a\'"))))),))',
        '0.13.2 read an Optional of an alias of a union as the alias alone, so the tag of the union member serialize wrote named no member and every consumer raised; it now decodes as the union written out does',
    ),
    'U_opt_alias_item_dates[1]': Change(
        "('U_opt_alias_item_dates', (('v', ('list', (('date', 'datetime.date(2024, 5, 6)'),))),))",
        '0.13.2 read an Optional of an alias of a union as the alias alone, so the tag of the union member serialize wrote named no member and every consumer raised; it now decodes as the union written out does',
    ),
    'U_opt_alias_item_dates[2]': Change(
        "('U_opt_alias_item_dates', (('v', ('NoneType', 'None')),))",
        '0.13.2 read an Optional of an alias of a union as the alias alone, so the tag of the union member serialize wrote named no member and every consumer raised; it now decodes as the union written out does',
    ),
    'U_uuid_int_float[0]': Change(
        "'!TypeError'",
        'a UUID decode of a value that is no string raises TypeError, where 0.13.2 raised AttributeError',
    ),
}

# Legacy rows the current decoder reads differently from 0.13.2.
LEGACY_CHANGES: dict[str, Change] = {
    'K_lit[0]': Change(
        '(\'K_lit\', ((\'v\', (\'dict\', (("(\'int\', \'1\')", (\'str\', "\'a\'")),))),))',
        'the key of a dict[Literal[1, 2], str] is read as the member it was, not as the text JSON makes of it',
    ),
    'K_mixed[0]': Change(
        '(\'K_mixed\', ((\'v\', (\'dict\', (("(\'Mixed\', \'ONE\')", (\'str\', "\'a\'")), ("(\'Mixed\', \'TWO\')", (\'str\', "\'b\'"))))),))',
        'every 0.13.2 consumer raised on a key of an Enum whose members are not all of one type',
    ),
    'UT_float_int[0]': Change(
        "('UT_float_int', (('v', ('int', '1')),))",
        'an int in a float | int field stays one: as a float, one of more than 15 digits is another number',
    ),
    'AT_seq_color_skew[0]': Change(
        "'!ValueError'",
        'an Enum value the consumer does not know in a Sequence[Enum] raises, as in a list[Enum]; 0.13.2 delivered the parsed JSON',
    ),
    'K_optint[0]': Change(
        '(\'K_optint\', ((\'v\', (\'dict\', (("(\'NoneType\', \'None\')", (\'str\', "\'n\'")), ("(\'int\', \'1\')", (\'str\', "\'a\'"))))),))',
        "json.dumps writes a None key as 'null'; under Optional[int] it decodes back to None",
    ),
    'UT_color_int[2]': Change(
        "'!ValueError'",
        "no member decodes 'green': it raises like a required field instead of reaching the listener raw (version skew fails loudly)",
    ),
    'UT_dec_str[1]': Change(
        '(\'UT_dec_str\', ((\'v\', (\'str\', "\'abc\'")),))',
        "0.13.2 raised (Decimal('abc')); the str member takes the value unchanged",
    ),
    'UT_int_float[1]': Change(
        "('UT_int_float', (('v', ('float', '1.5')),))",
        'an untagged 1.5 takes the float member instead of being truncated by int',
    ),
    'UT_int_none_str[2]': Change(
        '(\'UT_int_none_str\', ((\'v\', (\'str\', "\'7\'")),))',
        "an untagged '7' takes the str member unchanged instead of being parsed by int (0.13.2 altered the value)",
    ),
    'UT_int_str[1]': Change(
        '(\'UT_int_str\', ((\'v\', (\'str\', "\'7\'")),))',
        "an untagged '7' takes the str member unchanged instead of being parsed by int (0.13.2 altered the value)",
    ),
    'UT_level_str[2]': Change(
        '(\'UT_level_str\', ((\'v\', (\'str\', "\'1\'")),))',
        "an untagged '1' takes the str member unchanged instead of being parsed into the Enum (0.13.2 altered the value)",
    ),
    'UT_li_ls[1]': Change(
        '(\'UT_li_ls\', ((\'v\', (\'list\', ((\'str\', "\'1\'"),))),))',
        "an untagged ['1'] takes list[str] unchanged instead of being parsed by list[int] (0.13.2 altered the value)",
    ),
    'UT_tagged_li_ls[0]': Change(
        '(\'UT_tagged_li_ls\', ((\'v\', (\'list\', ((\'str\', "\'1\'"), (\'str\', "\'2\'")))),))',
        '0.13.2 tagged list[str] values list[int]; such a row decodes as the member its items have, unparsed',
    ),
    'UT_tagged_li_ls[1]': Change(
        '(\'UT_tagged_li_ls\', ((\'v\', (\'list\', ((\'str\', "\'1\'"), (\'str\', "\'a\'")))),))',
        '0.13.2 tagged list[str] values list[int]; such a row decodes as the member its items have, unparsed',
    ),
    'UT_uuid_int[0]': Change(
        "('UT_uuid_int', (('v', ('int', '5')),))",
        "an untagged int in a UUID | int field: 0.13.2's decode crashed on the UUID member (AttributeError); the int member now takes it",
    ),
    'UT_uuid_int[1]': Change(
        "'!TypeError'",
        'a UUID decode of a value that is no string raises TypeError, where 0.13.2 raised AttributeError',
    ),
    'V_opt_item[0]': Change(
        "'!TypeError'",
        'Optional[X] decodes like X: a nested field the consumer does not know raises instead of arriving as a dict (version skew fails loudly)',
    ),
    'V_opt_status[0]': Change(
        "'!ValueError'",
        'Optional[X] decodes like X: an Enum value the consumer does not know raises instead of arriving as a str (version skew fails loudly)',
    ),
    'V_seq_int_str[0]': Change(
        "('V_seq_int_str', (('v', ('list', (('int', '7'),))),))",
        "an abstract collection's elements decode by their annotation, as a list[int] field's always did",
    ),
}

# Events serialize refuses, with the reason no consumer could rebuild them.
REFUSED: dict[str, str] = {
    'A_list_seq_color_bad[0]': 'a non-member in a list[Sequence[Enum]] field: 0.13.2 consumers delivered it as parsed JSON; this release decodes it like a list and raises',
    'A_map_dec_bad[0]': 'a string that is not a number in a Mapping[str, Decimal] field: 0.13.2 consumers delivered it as parsed JSON; this release decodes it like a list and raises',
    'A_seq_color_bad[0]': 'a non-member in a Sequence[Enum] field: 0.13.2 consumers delivered it as parsed JSON; this release decodes it like a list and raises',
    'A_seq_int_bad[0]': 'a string int() rejects in a Sequence[int] field: 0.13.2 consumers delivered it as parsed JSON; this release decodes it like a list and raises',
    'A_seq_int_color[1]': 'a string no member takes in a Sequence[int | Enum] field: 0.13.2 consumers delivered it as parsed JSON; this release decodes it like a list and raises',
    'C_bytes[0]': 'JSON cannot hold bytes; 0.13.2 refused it too',
    'C_color_bad[0]': 'a non-member in an Enum field: every 0.13.2 consumer raised',
    'C_decimal_dict[0]': 'a dict in a Decimal field: every 0.13.2 consumer raised',
    'C_int_bad[0]': "'abc' in an int field: every 0.13.2 consumer raised on int('abc')",
    'C_int_dec[1]': "Decimal('1.5') in an int field: every 0.13.2 consumer raised on int('1.5')",
    'C_opt_bad_color[0]': 'a non-member in an Optional[Enum] field: 0.13.2 consumers delivered it unchanged; this release decodes it like X and raises',
    'C_opt_bad_date[0]': 'a string that is not an ISO date in an Optional[date] field: 0.13.2 consumers delivered it unchanged; this release decodes it like X and raises',
    'C_opt_bad_dec[0]': 'a string that is not a number in an Optional[Decimal] field: every 0.13.2 consumer raised',
    'C_opt_bad_dt[0]': 'a string that is not an ISO datetime in an Optional[datetime] field: 0.13.2 consumers delivered it unchanged; this release decodes it like X and raises',
    'C_opt_bad_ints[0]': 'a string int() rejects in an Optional[list[int]] field: 0.13.2 consumers delivered it unchanged; this release decodes it like X and raises',
    'C_opt_bad_item[0]': 'an unrelated dataclass in an Optional[dataclass] field: 0.13.2 consumers delivered it unchanged; this release decodes it like X and raises',
    'C_opt_bad_items[0]': 'an unrelated dataclass in an Optional[list[dataclass]] field: 0.13.2 consumers delivered it unchanged; this release decodes it like X and raises',
    'C_opt_bad_level[0]': 'a non-member in an Optional[Enum] field: 0.13.2 consumers delivered it unchanged; this release decodes it like X and raises',
    'C_opt_bad_uuid[0]': 'a string that is not a UUID in an Optional[UUID] field: 0.13.2 consumers delivered it unchanged; this release decodes it like X and raises',
    'C_opt_uuid_not_str[0]': 'an int in an Optional[UUID] field: every 0.13.2 consumer raised AttributeError',
    'C_time[0]': 'JSON cannot hold a time; 0.13.2 refused it too',
    'C_timedelta[0]': 'JSON cannot hold a timedelta; 0.13.2 refused it too',
    'C_uuid_not_str[0]': 'an int in a UUID field: every 0.13.2 consumer raised AttributeError',
    'C_uuid_not_str[1]': 'a list in a UUID field: every 0.13.2 consumer raised AttributeError',
    'C_uuid_not_str[2]': 'a bool in a UUID field: every 0.13.2 consumer raised AttributeError',
    'C_uuid_not_str[3]': 'a dict in a UUID field: every 0.13.2 consumer raised AttributeError',
    'DC_dict_in_item[0]': 'a dict with a field its declared dataclass does not take: every 0.13.2 consumer raised',
    'DC_dict_in_item[2]': "a dict with a field value its declared dataclass's decode rejects: every 0.13.2 consumer raised",
    'DC_other_in_item[0]': 'an unrelated dataclass whose fields the declared dataclass does not take: every 0.13.2 consumer raised',
    'D_int_key_bad[0]': 'a key an int-keyed dict cannot parse: every 0.13.2 consumer raised',
    'D_int_key_bad[1]': "a bool key in an int-keyed dict, which JSON writes as 'true': every 0.13.2 consumer raised",
    'L_uuid_not_str[0]': 'an int in a list[UUID] field: every 0.13.2 consumer raised AttributeError',
    'PlainPrivEvt': 'a non-dataclass event whose constructor rejects its stored attributes: every 0.13.2 consumer raised',
    'U_uuid_int_float[0]': 'a float in a UUID | int field, which 0.13.2 tagged as UUID: every 0.13.2 consumer raised AttributeError',
}

# Refused events that 0.13.2 sent and its consumers delivered: no consumer of this
# release decodes them, so the upgrade note tells users to find them first.
UPGRADE_REFUSALS: dict[str, str] = {
    'A_list_seq_color_bad[0]': 'a non-member in a list[Sequence[Enum]] field',
    'A_map_dec_bad[0]': 'a string that is not a number in a Mapping[str, Decimal] field',
    'A_seq_color_bad[0]': 'a non-member in a Sequence[Enum] field',
    'A_seq_int_bad[0]': 'a string int() rejects in a Sequence[int] field',
    'A_seq_int_color[1]': 'a string no member takes in a Sequence[int | Enum] field',
    'C_opt_bad_color[0]': 'a non-member in an Optional[Enum] field',
    'C_opt_bad_date[0]': 'a string that is not an ISO date in an Optional[date] field',
    'C_opt_bad_dt[0]': 'a string that is not an ISO datetime in an Optional[datetime] field',
    'C_opt_bad_ints[0]': 'a string int() rejects in an Optional[list[int]] field',
    'C_opt_bad_item[0]': 'an unrelated dataclass in an Optional[dataclass] field',
    'C_opt_bad_items[0]': 'an unrelated dataclass in an Optional[list[dataclass]] field',
    'C_opt_bad_level[0]': 'a non-member in an Optional[Enum] field',
    'C_opt_bad_uuid[0]': 'a string that is not a UUID in an Optional[UUID] field',
}

# Events that publish but do not decode back equal (type-aware), with why.
LOSSY: dict[str, str] = {
    'A_map_union_key[0]': 'a union key carries no tag, so it decodes as the first member that takes its string, as on 0.13.2',
    'D_optstr_key[0]': "an Optional[str] key cannot tell a None key from the string 'null', which JSON writes for it",
    'A_absset[0]': "a container of another kind than its field decodes as the field's container, as on 0.13.2",
    'A_defaultdict[0]': "a container of another kind than its field decodes as the field's container, as on 0.13.2",
    'A_map_any_dc[0]': 'a position with no type to decode by (Any, object, a bare container, a TypeVar, a generic dataclass) gets the JSON form, as on 0.13.2',
    'A_mutseq_tuple[0]': "a container of another kind than its field decodes as the field's container, as on 0.13.2",
    'A_seq_any_bad[0]': 'a position with no type to decode by (Any, object, a bare container, a TypeVar, a generic dataclass) gets the JSON form, as on 0.13.2',
    'A_seq_any_dc[0]': 'a position with no type to decode by (Any, object, a bare container, a TypeVar, a generic dataclass) gets the JSON form, as on 0.13.2',
    'A_seq_dec_str[1]': "scalar union items inside an abstract collection carry no tag, as on 0.13.2: '1.5' takes the first member, str",
    'A_seq_dict_any[0]': 'a position with no type to decode by (Any, object, a bare container, a TypeVar, a generic dataclass) gets the JSON form, as on 0.13.2',
    'A_seq_int[1]': "a container of another kind than its field decodes as the field's container, as on 0.13.2",
    'A_seq_int[2]': "a container of another kind than its field decodes as the field's container, as on 0.13.2",
    'A_seq_labelled_bad[0]': "an abstract collection of a dataclass keeps 0.13.2's fallback: an item its class does not take is sent and delivered as parsed JSON",
    'A_seq_union[1]': "a container of another kind than its field decodes as the field's container, as on 0.13.2",
    'C_bool[2]': "a value of another type than its annotation decodes as the annotation's type, as on 0.13.2",
    'C_color[1]': "a value of another type than its annotation decodes as the annotation's type, as on 0.13.2",
    'C_datetime[3]': 'a date in a datetime field decodes as midnight, as on 0.13.2',
    'C_float[1]': "a value of another type than its annotation decodes as the annotation's type, as on 0.13.2",
    'C_float[3]': "a value of another type than its annotation decodes as the annotation's type, as on 0.13.2",
    'C_float[4]': "a value of another type than its annotation decodes as the annotation's type, as on 0.13.2",
    'C_float[5]': "a value of another type than its annotation decodes as the annotation's type, as on 0.13.2",
    'C_int[5]': "a value of another type than its annotation decodes as the annotation's type, as on 0.13.2",
    'C_int[6]': "a value of another type than its annotation decodes as the annotation's type, as on 0.13.2",
    'C_int_dec[0]': "a value of another type than its annotation decodes as the annotation's type, as on 0.13.2",
    'C_level[1]': "a value of another type than its annotation decodes as the annotation's type, as on 0.13.2",
    'C_opt_float[0]': "a value of another type than its annotation decodes as the annotation's type, as on 0.13.2",
    'C_opt_int[2]': "a value of another type than its annotation decodes as the annotation's type, as on 0.13.2",
    'C_str[3]': 'a UUID in a str field arrives as its string, as on 0.13.2',
    'DC_dict_in_item[1]': 'a dict in a dataclass field decodes as that dataclass, as on 0.13.2',
    'D_int_str_key[0]': 'a union key carries no tag, so it decodes as the first member that takes its string, as on 0.13.2',
    'D_optdate_key_bad[0]': 'a key no member of its key type decodes arrives as the string JSON wrote, as on 0.13.2',
    'D_optint_key_bad[1]': 'a key no member of its key type decodes arrives as the string JSON wrote, as on 0.13.2',
    'D_optstr_key[1]': "an Optional[str] key cannot tell a None key from the string 'null', which JSON writes for it",
    'D_str_any_bad[0]': 'a position with no type to decode by (Any, object, a bare container, a TypeVar, a generic dataclass) gets the JSON form, as on 0.13.2',
    'D_str_any_dc[0]': 'a position with no type to decode by (Any, object, a bare container, a TypeVar, a generic dataclass) gets the JSON form, as on 0.13.2',
    'D_str_any_dt[0]': 'a position with no type to decode by (Any, object, a bare container, a TypeVar, a generic dataclass) gets the JSON form, as on 0.13.2',
    'D_str_int_key[0]': 'a union key carries no tag, so it decodes as the first member that takes its string, as on 0.13.2',
    'DefaultsEvt': "a container of another kind than its field decodes as the field's container, as on 0.13.2",
    'L_float_dec[0]': "a value of another type than its annotation decodes as the annotation's type, as on 0.13.2",
    'L_int_set[0]': "a container of another kind than its field decodes as the field's container, as on 0.13.2",
    'L_int_tuple[0]': "a container of another kind than its field decodes as the field's container, as on 0.13.2",
    'NB_str_holds_dc[0]': 'a dataclass in a str field arrives as the dict of its fields, as on 0.13.2',
    'S_frozen_set[0]': "a container of another kind than its field decodes as the field's container, as on 0.13.2",
    'S_int_list[0]': "a container of another kind than its field decodes as the field's container, as on 0.13.2",
    'TD_plain[0]': "a value of another type than its annotation decodes as the annotation's type, as on 0.13.2",
    'T_arity_bad[0]': 'a tuple item past the declared length has no annotation and keeps its JSON form',
    'T_arity_dt[0]': 'a tuple item past the declared length has no annotation and keeps its JSON form',
    'T_list[0]': "a container of another kind than its field decodes as the field's container, as on 0.13.2",
    'U_int_str[3]': "a value of another type than its annotation decodes as the annotation's type, as on 0.13.2",
    'X_any[5]': 'a position with no type to decode by (Any, object, a bare container, a TypeVar, a generic dataclass) gets the JSON form, as on 0.13.2',
    'X_any[6]': 'a position with no type to decode by (Any, object, a bare container, a TypeVar, a generic dataclass) gets the JSON form, as on 0.13.2',
    'X_any[7]': 'a position with no type to decode by (Any, object, a bare container, a TypeVar, a generic dataclass) gets the JSON form, as on 0.13.2',
    'X_any[8]': 'a position with no type to decode by (Any, object, a bare container, a TypeVar, a generic dataclass) gets the JSON form, as on 0.13.2',
    'X_any_bad[0]': 'a position with no type to decode by (Any, object, a bare container, a TypeVar, a generic dataclass) gets the JSON form, as on 0.13.2',
    'X_box[0]': 'a position with no type to decode by (Any, object, a bare container, a TypeVar, a generic dataclass) gets the JSON form, as on 0.13.2',
    'X_box_int[0]': 'a position with no type to decode by (Any, object, a bare container, a TypeVar, a generic dataclass) gets the JSON form, as on 0.13.2',
    'X_box_item[0]': 'a position with no type to decode by (Any, object, a bare container, a TypeVar, a generic dataclass) gets the JSON form, as on 0.13.2',
    'X_box_item[1]': 'a position with no type to decode by (Any, object, a bare container, a TypeVar, a generic dataclass) gets the JSON form, as on 0.13.2',
    'X_dict[1]': 'a position with no type to decode by (Any, object, a bare container, a TypeVar, a generic dataclass) gets the JSON form, as on 0.13.2',
    'X_dict[2]': 'a position with no type to decode by (Any, object, a bare container, a TypeVar, a generic dataclass) gets the JSON form, as on 0.13.2',
    'X_list[1]': 'a position with no type to decode by (Any, object, a bare container, a TypeVar, a generic dataclass) gets the JSON form, as on 0.13.2',
    'X_list[2]': 'a position with no type to decode by (Any, object, a bare container, a TypeVar, a generic dataclass) gets the JSON form, as on 0.13.2',
    'X_object[1]': 'a position with no type to decode by (Any, object, a bare container, a TypeVar, a generic dataclass) gets the JSON form, as on 0.13.2',
    'X_typevar[0]': 'a position with no type to decode by (Any, object, a bare container, a TypeVar, a generic dataclass) gets the JSON form, as on 0.13.2',
}
# fmt: on
# changes: end

_BY_LABEL = {label: (cls, event) for label, cls, event in CASES}
_LEGACY_BY_LABEL = {label: (cls, payload) for label, cls, payload in LEGACY}
_ROUND_TRIPPED_ON_0_13_2 = {
    label
    for label, (wire, decoded) in GOLDEN.items()
    if isinstance(wire, bytes) and decoded == repr(canon(_BY_LABEL[label][1]))
}


def test_golden_data_covers_the_corpus() -> None:
    assert set(GOLDEN) == set(_BY_LABEL)
    assert set(LEGACY_GOLDEN) == set(_LEGACY_BY_LABEL)
    assert set(WIRE_CHANGES) | set(DECODE_CHANGES) | set(REFUSED) | set(LOSSY) <= set(_BY_LABEL)
    assert set(LEGACY_CHANGES) <= set(_LEGACY_BY_LABEL)


def test_no_change_covers_a_shape_0_13_2_round_tripped() -> None:
    assert _ROUND_TRIPPED_ON_0_13_2 & set(WIRE_CHANGES) <= set(UPGRADE_REFUSALS)
    assert _ROUND_TRIPPED_ON_0_13_2 & set(DECODE_CHANGES) <= set(UPGRADE_REFUSALS)


def test_serialize_refuses_events_0_13_2_delivered_only_where_the_upgrade_note_lists_them() -> None:
    delivered = {
        label
        for label, (wire, decoded) in GOLDEN.items()
        if isinstance(wire, bytes) and decoded is not None and not decoded.startswith("'!")
    }

    assert delivered & set(REFUSED) == set(UPGRADE_REFUSALS)


@pytest.mark.parametrize(
    "label",
    # PlainPrivEvt: its consumers leave the attribute out, so its publisher has to hear of it
    sorted(
        label
        for label in REFUSED
        if isinstance(GOLDEN[label][0], bytes) and label != "PlainPrivEvt"
    ),
)
def test_serialize_refuses_only_events_no_consumer_of_this_release_decodes(label: str) -> None:
    cls, _ = _BY_LABEL[label]
    wire, _ = GOLDEN[label]
    assert isinstance(wire, bytes)

    assert _decode(wire, cls).startswith("'!")


@pytest.mark.parametrize("label", sorted(_BY_LABEL))
def test_serialize_writes_the_bytes_0_13_2_wrote(label: str) -> None:
    _, event = _BY_LABEL[label]
    expected = WIRE_CHANGES[label].now if label in WIRE_CHANGES else GOLDEN[label][0]

    assert _serialize(event) == expected


@pytest.mark.parametrize(
    "label", sorted(label for label, (wire, _) in GOLDEN.items() if isinstance(wire, bytes))
)
def test_deserialize_reads_0_13_2_bytes_as_0_13_2_did(label: str) -> None:
    cls, _ = _BY_LABEL[label]
    wire, decoded = GOLDEN[label]
    assert isinstance(wire, bytes)
    expected = DECODE_CHANGES[label].now if label in DECODE_CHANGES else decoded

    assert _decode(wire, cls) == expected


@pytest.mark.parametrize("label", sorted(_LEGACY_BY_LABEL))
def test_deserialize_reads_legacy_rows_as_0_13_2_did(label: str) -> None:
    cls, payload = _LEGACY_BY_LABEL[label]
    expected = LEGACY_CHANGES[label].now if label in LEGACY_CHANGES else LEGACY_GOLDEN[label]

    assert _decode(payload, cls) == expected


@pytest.mark.parametrize("label", sorted(_BY_LABEL))
def test_every_event_round_trips_or_is_listed(label: str) -> None:
    cls, event = _BY_LABEL[label]
    wire = _serialize(event)

    if not isinstance(wire, bytes):
        assert label in REFUSED, wire
        return
    assert label not in REFUSED
    decoded = _decode(wire, cls)
    assert not decoded.startswith("'!"), decoded
    assert (decoded != repr(canon(event))) == (label in LOSSY)
