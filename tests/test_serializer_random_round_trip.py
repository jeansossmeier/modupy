"""Randomized round trips over the field shapes an event may use.

Each case makes up an annotation, publishes a value that fits it, and checks
that the listener's copy holds equal values of the same types, or that one
WARNING says it does not: a union's value below an abstract collection carries
no member's name, for the sake of older readers. The seed is fixed, so a failure
repeats; its message holds the annotation and the bytes.
"""

from __future__ import annotations

import collections
import logging
import sys
import typing
from collections import abc
from collections.abc import Callable
from dataclasses import dataclass, field, make_dataclass
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal
from enum import Enum, Flag, IntEnum, StrEnum
from random import Random
from typing import Any, Literal, NamedTuple, NewType, TypedDict, Union
from uuid import UUID

import pytest

from modulith import serializers
from modulith.serializers import JsonEventSerializer

SEED = 20261225
CLASSES = 200
EVENTS_PER_CLASS = 3


class Color(Enum):
    RED = "red"
    BLUE = "blue"


class Priority(IntEnum):
    LOW = 1
    HIGH = 2


class Channel(StrEnum):
    WEB = "web"
    APP = "app"


class Odd(Enum):
    ONE = 1
    X = "x"
    HALF = Decimal("0.5")
    PAIR = (1, 2)


class Permission(Flag):
    READ = 1
    WRITE = 2


OrderId = NewType("OrderId", UUID)


@dataclass(frozen=True)
class Line:
    sku: str
    price: Decimal
    tag: int | str = 0


@dataclass(frozen=True)
class Payment:
    amount: Decimal


@dataclass(frozen=True)
class CardPayment(Payment):
    paid_at: datetime
    total: Decimal = field(init=False, default=Decimal(0))


class Point(NamedTuple):
    x: Decimal
    label: str | int


class Address(TypedDict):
    city: str
    since: date
    code: str | int


# An annotation and a factory of values that fit it.
Shape = tuple[Any, Callable[[], Any]]


def _scalars(rng: Random) -> list[Shape]:
    """Shapes whose values are hashable, so they also serve as set items and dict keys."""
    zone = timezone(timedelta(hours=rng.randrange(-11, 12)))
    return [
        (str, lambda: rng.choice(["", "a", "5", "true", "null", "é\u2028", "1.5", "2026-01-01"])),
        (int, lambda: rng.randrange(-(10**20), 10**20)),
        (float, lambda: rng.choice([0.1, -2.5, 1e300, 5.0, float("inf")])),
        (bool, lambda: rng.random() < 0.5),
        (Decimal, lambda: Decimal(rng.randrange(10**6)).scaleb(-rng.randrange(6))),
        (UUID, lambda: UUID(int=rng.getrandbits(128))),
        (OrderId, lambda: OrderId(UUID(int=rng.getrandbits(128)))),
        (date, lambda: date(2026, 1, 1) + timedelta(days=rng.randrange(900))),
        (datetime, lambda: datetime(2026, 1, 1, 12, tzinfo=rng.choice([None, UTC, zone]))),
        (Color, lambda: rng.choice(list(Color))),
        (Priority, lambda: rng.choice(list(Priority))),
        (Channel, lambda: rng.choice(list(Channel))),
        (Odd, lambda: rng.choice(list(Odd)[:3])),
        (Literal["auto", 3, Color.RED], lambda: rng.choice(["auto", 3, Color.RED])),
    ]


def _records(rng: Random) -> list[Shape]:
    refs: list[int | str] = [5, "5"]

    def line() -> Line:
        return Line("s", Decimal("1.10"), rng.choice(refs))

    def payment() -> Payment:
        card = CardPayment(Decimal(2), datetime(2026, 1, 1, tzinfo=UTC))
        object.__setattr__(card, "total", Decimal("9.5"))
        return rng.choice([Payment(Decimal(1)), card])

    return [
        (Line, line),
        (Payment, payment),
        (Point, lambda: Point(Decimal("1.5"), rng.choice(refs))),
        (Address, lambda: {"city": "x", "since": date(2026, 1, 2), "code": rng.choice(refs)}),
        (Permission, lambda: Permission.READ | Permission.WRITE),
        (Odd, lambda: Odd.PAIR),
        (Any, lambda: rng.choice([1, "a", None, [1, {"k": [True, 2.5]}]])),
    ]


def _many(rng: Random, item: Callable[[], Any], build: Callable[[list[Any]], Any]) -> Any:
    return lambda: build([item() for _ in range(rng.randrange(4))])


def _of(generic: Any, *args: Any) -> Any:
    """``generic[args]``, spelled for arguments only known when the test runs."""
    return generic[args]


def _shape(rng: Random, depth: int) -> Shape:
    """One annotation, up to ``depth`` containers or unions deep."""
    if depth == 0 or rng.random() < 0.2:
        return rng.choice(_scalars(rng) + _records(rng))
    item, make = _shape(rng, depth - 1)
    key, make_key = rng.choice(_scalars(rng)[:13])
    hashable, make_hashable = rng.choice([*_scalars(rng), (Line, _records(rng)[0][1])])
    listed = _many(rng, make, rng.choice([list, tuple]))
    pairs = _many(rng, lambda: (make_key(), make()), dict)
    unique = _many(rng, make_hashable, rng.choice([set, frozenset]))
    other, make_other = _shape(rng, depth - 1)
    third, make_third = rng.choice(_scalars(rng))
    either = rng.choice([make, make_other, make_third])
    ordered = _many(rng, lambda: (make_key(), make()), collections.OrderedDict)
    return rng.choice(
        [
            (_of(list, item), _many(rng, make, list)),
            (_of(typing.List, item), _many(rng, make, list)),  # noqa: UP006
            (_of(tuple, item, ...), _many(rng, make, tuple)),
            (_of(tuple, key, item), lambda: (make_key(), make())),
            (_of(set, hashable), _many(rng, make_hashable, set)),
            (_of(frozenset, hashable), _many(rng, make_hashable, frozenset)),
            (_of(dict, key, item), pairs),
            (_of(abc.Sequence, item), listed),
            (_of(typing.Sequence, item), listed),
            (_of(abc.Iterable, item), listed),
            (_of(abc.Collection, item), listed),
            (_of(abc.Set, hashable), unique),
            (_of(abc.Mapping, key, item), pairs),
            (_of(abc.MutableMapping, key, item), pairs),
            (_of(collections.OrderedDict, key, item), ordered),
            (_of(Union, item, None), lambda: rng.choice([None, make()])),
            (_of(Union, item, other, third), either),
            (_of(Union, third, item, None), rng.choice([make, make_third, lambda: None])),
        ]
    )


def make_events(rng: Random, index: int) -> list[Any]:
    """Events of one new class with a few random fields."""
    shapes = [_shape(rng, rng.randrange(4)) for _ in range(rng.randrange(1, 4))]
    cls = make_dataclass(f"Case{index}", [(f"f{i}", hint) for i, (hint, _) in enumerate(shapes)])
    cls.__module__ = __name__
    setattr(sys.modules[__name__], cls.__name__, cls)
    return [cls(*[make() for _, make in shapes]) for _ in range(EVENTS_PER_CLASS)]


def same(published: Any, arrived: Any) -> bool:
    """Equal values of the same types; an abstract annotation leaves the exact container open."""
    if isinstance(published, (set, frozenset)):
        return isinstance(arrived, (set, frozenset)) and {(type(v), v) for v in published} == {
            (type(v), v) for v in arrived
        }
    if type(published) in (list, tuple):
        return (
            type(arrived) in (list, tuple)
            and len(published) == len(arrived)
            and all(map(same, published, arrived))
        )
    if type(published) is not type(arrived):
        return False
    if isinstance(published, dict):
        return same(set(published), set(arrived)) and all(
            same(published[key], arrived[key]) for key in published
        )
    if isinstance(published, tuple):
        return all(map(same, published, arrived))
    if hasattr(published, "__dataclass_fields__"):
        return all(
            same(getattr(published, name), getattr(arrived, name))
            for name in published.__dataclass_fields__
        )
    if isinstance(published, datetime):
        return published.isoformat() == arrived.isoformat()
    return bool(published == arrived)


@pytest.mark.parametrize("block", range(10))
def test_any_supported_shape_arrives_as_it_was_published_or_a_warning_says_not(
    block: int, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    rng = Random(SEED + block)
    caplog.set_level(logging.WARNING, logger="modulith.serializers")
    for index in range(CLASSES // 10):
        for event in make_events(rng, index):
            serializer = JsonEventSerializer(allowed_event_types=[type(event)])
            monkeypatch.setattr(serializers, "_warned", set())
            caplog.clear()

            data = serializer.serialize(event)
            arrived = serializer.deserialize(data, f"{__name__}.{type(event).__qualname__}")

            told = [m for m in caplog.messages if "below an abstract collection or a Nam" in m]
            if same(event, arrived) is bool(told) or told != caplog.messages:
                hints = typing.get_type_hints(type(event))
                pytest.fail(f"{hints}\n{event}\n{data!r}\n{arrived}\n{caplog.messages}")
