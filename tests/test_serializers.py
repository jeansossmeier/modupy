"""Tests for the default JSON event serializer.

The serializer round-trips dataclass events to/from bytes. It must
preserve dataclass equality and correctly reconstruct rich field types
(datetime, date, UUID, Decimal) that JSON cannot represent natively.
"""

from __future__ import annotations

import abc
import gc
import json
import logging
import re
import subprocess
import sys
import traceback
import types
import warnings
from collections.abc import Callable, Sequence
from dataclasses import InitVar, dataclass, field, make_dataclass
from datetime import UTC, date, datetime
from decimal import Decimal, InvalidOperation
from enum import Enum, IntEnum
from typing import (  # noqa: UP035
    TYPE_CHECKING,
    Annotated,
    Any,
    NewType,
    Set,
    Tuple,
    TypedDict,
    cast,
)
from uuid import UUID, uuid4

import pytest
from typing_extensions import TypeAliasType

from modulith import event
from modulith.config import (
    DEFAULT_MAX_PAYLOAD_BYTES,
    MAX_PAYLOAD_BYTES,
    Configuration,
    ConfigurationError,
)
from modulith.protocols import EventSerializer
from modulith.runtime import _runtime
from modulith.serializers import JsonEventSerializer, _resolve_max_payload_bytes

if TYPE_CHECKING:
    # Deliberately unimportable at runtime — mirrors an event module whose
    # annotation-only dependency isn't installed in the worker process
    # (scaffolding for the TYPE_CHECKING-forward-reference regression below).
    from nonexistent_debug_module import DebugInfo

# ---------------------------------------------------------------------------
# Test event types — defined at module scope so they're importable by their
# fully-qualified name during deserialization (mirrors real event modules).
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class SimpleEvent:
    order_id: str
    quantity: int


@dataclass(frozen=True)
class RichEvent:
    order_id: str
    amount: Decimal
    created_at: datetime
    due: date
    correlation_id: UUID


@dataclass(frozen=True)
class OptionalEvent:
    name: str
    note: str | None = None


@dataclass(frozen=True)
class ContainerEvent:
    stamps: list[datetime]
    amounts: dict[str, Decimal]
    ids: frozenset[UUID]
    days: tuple[date, ...]


@dataclass(frozen=True)
class LineItem:
    sku: str
    price: Decimal
    added_at: datetime


@dataclass(frozen=True)
class NestedEvent:
    order_id: str
    item: LineItem
    extra: list[LineItem]


@event
class PlainEvent:
    """Non-dataclass event exercising the documented vars() fallback."""

    def __init__(self, when: datetime, uid: UUID, amount: Decimal) -> None:
        self.when = when
        self.uid = uid
        self.amount = amount

    def __eq__(self, other: object) -> bool:
        return isinstance(other, PlainEvent) and vars(self) == vars(other)


@event
class SlottedEvent:
    """Non-dataclass event with __slots__ (no __dict__)."""

    __slots__ = ("order_id", "stamp")

    def __init__(self, order_id: str, stamp: datetime) -> None:
        self.order_id = order_id
        self.stamp = stamp


@dataclass(frozen=True)
class FlagCounts:
    counts: dict[bool, int]


@dataclass(frozen=True)
class UuidKeyed:
    scores: dict[UUID, int]


@dataclass(frozen=True)
class ForwardRefEvent:
    order_id: str
    amount: Decimal
    debug: DebugInfo | None = None


def _fqcn(cls: type) -> str:
    return f"{cls.__module__}.{cls.__qualname__}"


def test_serialize_returns_bytes() -> None:
    serializer = JsonEventSerializer()
    data = serializer.serialize(SimpleEvent(order_id="o1", quantity=3))
    assert isinstance(data, bytes)


def test_conforms_to_protocol() -> None:
    # runtime_checkable Protocol — duck-typed conformance check.
    assert isinstance(JsonEventSerializer(), EventSerializer)


def test_round_trip_simple_dataclass_preserves_equality() -> None:
    serializer = JsonEventSerializer()
    original = SimpleEvent(order_id="abc", quantity=7)
    data = serializer.serialize(original)
    restored = serializer.deserialize(data, _fqcn(SimpleEvent))
    assert restored == original
    assert isinstance(restored, SimpleEvent)


def test_round_trip_rich_types_preserve_equality() -> None:
    serializer = JsonEventSerializer()
    original = RichEvent(
        order_id="o-9",
        amount=Decimal("19.99"),
        created_at=datetime(2026, 6, 26, 12, 30, 45, tzinfo=UTC),
        due=date(2026, 7, 1),
        correlation_id=uuid4(),
    )
    data = serializer.serialize(original)
    restored = serializer.deserialize(data, _fqcn(RichEvent))
    assert restored == original
    assert isinstance(restored.amount, Decimal)
    assert isinstance(restored.created_at, datetime)
    assert isinstance(restored.due, date)
    assert isinstance(restored.correlation_id, UUID)


def test_decimal_precision_preserved() -> None:
    serializer = JsonEventSerializer()
    original = RichEvent(
        order_id="o",
        amount=Decimal("0.10000000000000001"),
        created_at=datetime(2026, 1, 1, tzinfo=UTC),
        due=date(2026, 1, 1),
        correlation_id=uuid4(),
    )
    data = serializer.serialize(original)
    restored = serializer.deserialize(data, _fqcn(RichEvent))
    # Decimal carried as string, so precision survives (a float would not).
    assert restored.amount == Decimal("0.10000000000000001")


def test_optional_field_none_round_trips() -> None:
    serializer = JsonEventSerializer()
    original = OptionalEvent(name="x")
    restored = serializer.deserialize(serializer.serialize(original), _fqcn(OptionalEvent))
    assert restored == original
    assert restored.note is None


def test_deserialize_resolves_class_from_fqcn() -> None:
    serializer = JsonEventSerializer()
    data = serializer.serialize(SimpleEvent(order_id="z", quantity=1))
    restored = serializer.deserialize(data, _fqcn(SimpleEvent))
    assert type(restored) is SimpleEvent


def test_resolve_max_payload_bytes_defaults_when_unset(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("MODULITH_BROKER_MAX_PAYLOAD_BYTES", raising=False)
    assert _resolve_max_payload_bytes(None) == DEFAULT_MAX_PAYLOAD_BYTES
    assert _resolve_max_payload_bytes({}) == DEFAULT_MAX_PAYLOAD_BYTES


def test_resolve_max_payload_bytes_reads_broker_options(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("MODULITH_BROKER_MAX_PAYLOAD_BYTES", raising=False)
    assert _resolve_max_payload_bytes({"max_payload_bytes": 33554432}) == 33554432


def test_resolve_max_payload_bytes_env_overrides_broker_options(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MODULITH_BROKER_MAX_PAYLOAD_BYTES", "1048576")
    assert _resolve_max_payload_bytes({"max_payload_bytes": 33554432}) == 1048576


def test_resolve_max_payload_bytes_rejects_non_integer(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("MODULITH_BROKER_MAX_PAYLOAD_BYTES", raising=False)
    with pytest.raises(ConfigurationError, match="max_payload_bytes"):
        _resolve_max_payload_bytes({"max_payload_bytes": "not-a-number"})


@pytest.mark.parametrize("bad_value", [0, -1, MAX_PAYLOAD_BYTES + 1])
def test_resolve_max_payload_bytes_rejects_out_of_range(
    monkeypatch: pytest.MonkeyPatch, bad_value: int
) -> None:
    monkeypatch.delenv("MODULITH_BROKER_MAX_PAYLOAD_BYTES", raising=False)
    with pytest.raises(ConfigurationError, match="max_payload_bytes"):
        _resolve_max_payload_bytes({"max_payload_bytes": bad_value})


@pytest.mark.parametrize("good_value", [1, MAX_PAYLOAD_BYTES])
def test_resolve_max_payload_bytes_accepts_the_range_boundaries(
    monkeypatch: pytest.MonkeyPatch, good_value: int
) -> None:
    monkeypatch.delenv("MODULITH_BROKER_MAX_PAYLOAD_BYTES", raising=False)
    assert _resolve_max_payload_bytes({"max_payload_bytes": good_value}) == good_value


@pytest.mark.parametrize("bad_value", [True, False, 2.9, 1.0, [5]], ids=repr)
def test_resolve_max_payload_bytes_rejects_bool_and_float(
    monkeypatch: pytest.MonkeyPatch, bad_value: object
) -> None:
    monkeypatch.delenv("MODULITH_BROKER_MAX_PAYLOAD_BYTES", raising=False)
    with pytest.raises(ConfigurationError, match="max_payload_bytes must be an integer"):
        _resolve_max_payload_bytes({"max_payload_bytes": bad_value})


@pytest.mark.parametrize("bad_env", ["2.9", "True", "abc", "0", str(MAX_PAYLOAD_BYTES + 1)])
def test_resolve_max_payload_bytes_rejects_a_bad_env_value_naming_the_variable(
    monkeypatch: pytest.MonkeyPatch, bad_env: str
) -> None:
    monkeypatch.setenv("MODULITH_BROKER_MAX_PAYLOAD_BYTES", bad_env)
    with pytest.raises(ConfigurationError, match="MODULITH_BROKER_MAX_PAYLOAD_BYTES"):
        _resolve_max_payload_bytes({"max_payload_bytes": 33554432})


@pytest.mark.parametrize("blank", ["", "   ", "\t"], ids=repr)
def test_resolve_max_payload_bytes_treats_a_blank_env_value_as_unset(
    monkeypatch: pytest.MonkeyPatch, blank: str
) -> None:
    monkeypatch.setenv("MODULITH_BROKER_MAX_PAYLOAD_BYTES", blank)
    assert _resolve_max_payload_bytes(None) == DEFAULT_MAX_PAYLOAD_BYTES
    assert _resolve_max_payload_bytes({"max_payload_bytes": 33554432}) == 33554432


@pytest.mark.parametrize("blank", ["", "   "], ids=repr)
def test_resolve_max_payload_bytes_treats_a_blank_broker_option_as_unset(
    monkeypatch: pytest.MonkeyPatch, blank: str
) -> None:
    monkeypatch.delenv("MODULITH_BROKER_MAX_PAYLOAD_BYTES", raising=False)
    assert _resolve_max_payload_bytes({"max_payload_bytes": blank}) == DEFAULT_MAX_PAYLOAD_BYTES


def test_default_serializer_resolves_cap_from_env_at_first_deserialize(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MODULITH_BROKER_MAX_PAYLOAD_BYTES", "10")
    serializer = JsonEventSerializer()
    assert serializer._max_payload_bytes is None

    data = serializer.serialize(SimpleEvent(order_id="oversized-payload", quantity=1))
    assert len(data) > 10

    with pytest.raises(ConfigurationError, match="max_payload_bytes"):
        serializer.deserialize(data, _fqcn(SimpleEvent))

    assert serializer._max_payload_bytes == 10


def test_default_serializer_resolves_cap_from_loaded_configuration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("MODULITH_BROKER_MAX_PAYLOAD_BYTES", raising=False)
    _runtime._config = Configuration(broker_options={"max_payload_bytes": 12})
    try:
        serializer = JsonEventSerializer()
        data = serializer.serialize(SimpleEvent(order_id="x", quantity=1))
        assert len(data) > 12

        with pytest.raises(ConfigurationError, match="max_payload_bytes"):
            serializer.deserialize(data, _fqcn(SimpleEvent))

        assert serializer._max_payload_bytes == 12
    finally:
        _runtime._reset_for_testing()


def test_explicit_max_payload_bytes_ignores_env_and_configuration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MODULITH_BROKER_MAX_PAYLOAD_BYTES", "999999999")
    _runtime._config = Configuration(broker_options={"max_payload_bytes": 999999999})
    try:
        serializer = JsonEventSerializer(max_payload_bytes=10)
        assert serializer._max_payload_bytes == 10

        data = serializer.serialize(SimpleEvent(order_id="oversized-payload", quantity=1))
        with pytest.raises(ConfigurationError, match="max_payload_bytes"):
            serializer.deserialize(data, _fqcn(SimpleEvent))

        assert serializer._max_payload_bytes == 10
    finally:
        _runtime._reset_for_testing()


def test_deserialize_unknown_module_raises() -> None:
    serializer = JsonEventSerializer()
    data = serializer.serialize(SimpleEvent(order_id="z", quantity=1))
    with pytest.raises((ImportError, ModuleNotFoundError, AttributeError)):
        serializer.deserialize(data, "no.such.module.Nope")


def test_deserialize_rejects_payload_exceeding_max_payload_bytes() -> None:
    serializer = JsonEventSerializer(max_payload_bytes=10)
    data = serializer.serialize(SimpleEvent(order_id="oversized-payload", quantity=1))
    assert len(data) > 10

    with pytest.raises(ConfigurationError, match="max_payload_bytes"):
        serializer.deserialize(data, _fqcn(SimpleEvent))


def test_check_payload_size_admits_a_payload_exactly_at_the_cap_and_rejects_one_byte_over() -> None:
    serializer = JsonEventSerializer(max_payload_bytes=10)

    serializer.check_payload_size(b"x" * 10, "persist")
    with pytest.raises(
        ConfigurationError, match=r"persist payload is 11 bytes.*max_payload_bytes=10"
    ):
        serializer.check_payload_size(b"x" * 11, "persist")


def test_deserialize_rejects_oversized_payload_before_parsing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _boom(*args: object, **kwargs: object) -> None:
        raise AssertionError("json.loads must not run on an oversized payload")

    monkeypatch.setattr("modulith.serializers.json.loads", _boom)
    serializer = JsonEventSerializer(max_payload_bytes=5)

    with pytest.raises(ConfigurationError):
        serializer.deserialize(b"x" * 6, _fqcn(SimpleEvent))


def test_default_max_payload_bytes_rejects_payload_over_the_configured_default_cap() -> None:
    serializer = JsonEventSerializer()
    oversized = b"{" + b"1" * (DEFAULT_MAX_PAYLOAD_BYTES + 1) + b"}"

    with pytest.raises(ConfigurationError, match="max_payload_bytes"):
        serializer.deserialize(oversized, _fqcn(SimpleEvent))


def test_allowlist_blocks_importable_but_unregistered_event_type() -> None:
    serializer = JsonEventSerializer(allowed_event_types=[_fqcn(SimpleEvent)])
    data = serializer.serialize(
        RichEvent(
            order_id="o",
            amount=Decimal("1.00"),
            created_at=datetime(2026, 1, 1, tzinfo=UTC),
            due=date(2026, 1, 1),
            correlation_id=uuid4(),
        )
    )

    with pytest.raises(ValueError, match="not in the allowed event types"):
        serializer.deserialize(data, _fqcn(RichEvent))


def test_allowlist_allows_registered_event_type() -> None:
    serializer = JsonEventSerializer(allowed_event_types=[SimpleEvent])
    original = SimpleEvent(order_id="allowed", quantity=2)

    restored = serializer.deserialize(serializer.serialize(original), _fqcn(SimpleEvent))

    assert restored == original


def test_deserialize_without_allowlist_warns_on_import_resolution() -> None:
    """Hardening: an unrestricted serializer resolves an arbitrary importable
    class from the wire ``event_type`` (see the class docstring). It must not
    do so silently — a warning gives an operator a chance to notice before a
    forged record ships unnoticed."""
    serializer = JsonEventSerializer()
    data = serializer.serialize(SimpleEvent(order_id="z", quantity=1))

    with pytest.warns(RuntimeWarning, match="allowed_event_types"):
        serializer.deserialize(data, _fqcn(SimpleEvent))


def test_deserialize_without_allowlist_also_logs(caplog) -> None:
    """A RuntimeWarning alone is not enough: ``PYTHONWARNINGS=ignore`` and
    ``-W ignore`` silence the warnings channel wholesale, and warnings go to
    stderr rather than the app's log pipeline. The fail-open configuration
    must also reach the logs a deployment actually collects."""
    serializer = JsonEventSerializer()
    data = serializer.serialize(SimpleEvent(order_id="z", quantity=1))

    with caplog.at_level(logging.WARNING, logger="modulith.serializers"):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", RuntimeWarning)
            serializer.deserialize(data, _fqcn(SimpleEvent))

    assert [r.getMessage() for r in caplog.records if "allowed_event_types" in r.getMessage()]


def test_unrestricted_deserialize_announces_once_per_instance(caplog) -> None:
    """Bounded to one announcement per serializer so a hot dispatch loop
    cannot flood the log with the same advisory."""
    serializer = JsonEventSerializer()
    data = serializer.serialize(SimpleEvent(order_id="z", quantity=1))

    with caplog.at_level(logging.WARNING, logger="modulith.serializers"):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", RuntimeWarning)
            for _ in range(5):
                serializer.deserialize(data, _fqcn(SimpleEvent))

    matching = [r for r in caplog.records if "allowed_event_types" in r.getMessage()]
    assert len(matching) == 1


def test_deserialize_with_allowlist_does_not_warn(caplog) -> None:
    serializer = JsonEventSerializer(allowed_event_types=[SimpleEvent])
    data = serializer.serialize(SimpleEvent(order_id="z", quantity=1))

    with caplog.at_level(logging.WARNING, logger="modulith.serializers"):
        with warnings.catch_warnings():
            warnings.simplefilter("error")
            restored = serializer.deserialize(data, _fqcn(SimpleEvent))

    assert restored == SimpleEvent(order_id="z", quantity=1)
    assert caplog.records == []


def test_round_trip_parameterized_containers_coerce_inner_types() -> None:
    # list[datetime] / dict[str, Decimal] / set[UUID] / tuple[date, ...] must
    # coerce their *inner* elements, not leave them as raw JSON strings.
    serializer = JsonEventSerializer()
    original = ContainerEvent(
        stamps=[datetime(2026, 1, 1, tzinfo=UTC), datetime(2026, 2, 2, tzinfo=UTC)],
        amounts={"usd": Decimal("19.99"), "eur": Decimal("17.50")},
        ids=frozenset({uuid4(), uuid4()}),
        days=(date(2026, 1, 1), date(2026, 1, 2)),
    )
    restored = serializer.deserialize(serializer.serialize(original), _fqcn(ContainerEvent))
    assert restored == original
    assert all(isinstance(s, datetime) for s in restored.stamps)
    assert all(isinstance(v, Decimal) for v in restored.amounts.values())
    assert all(isinstance(i, UUID) for i in restored.ids)
    assert all(isinstance(d, date) for d in restored.days)


def test_round_trip_nested_dataclass_fields() -> None:
    # A field typed as another @dataclass (and a list of them) must serialize
    # and reconstruct, not raise TypeError.
    serializer = JsonEventSerializer()
    original = NestedEvent(
        order_id="o-1",
        item=LineItem(sku="A", price=Decimal("3.50"), added_at=datetime(2026, 1, 1, tzinfo=UTC)),
        extra=[
            LineItem(sku="B", price=Decimal("9.00"), added_at=datetime(2026, 1, 2, tzinfo=UTC)),
        ],
    )
    restored = serializer.deserialize(serializer.serialize(original), _fqcn(NestedEvent))
    assert restored == original
    assert isinstance(restored.item, LineItem)
    assert isinstance(restored.item.price, Decimal)
    assert isinstance(restored.extra[0], LineItem)
    assert isinstance(restored.extra[0].added_at, datetime)


def test_non_dataclass_event_round_trip_coerces_types() -> None:
    """The non-dataclass deserialize path silently reverted rich
    fields (datetime/UUID/Decimal) to raw strings — it must coerce using the
    class/__init__ annotations, like the dataclass path does."""
    serializer = JsonEventSerializer()
    original = PlainEvent(
        when=datetime(2022, 3, 3, tzinfo=UTC), uid=uuid4(), amount=Decimal("9.99")
    )
    restored = serializer.deserialize(serializer.serialize(original), _fqcn(PlainEvent))
    assert isinstance(restored.when, datetime)
    assert isinstance(restored.uid, UUID)
    assert isinstance(restored.amount, Decimal)
    assert restored == original


def test_dict_bool_keys_round_trip() -> None:
    """json.dumps stringifies bool dict keys to "true"/"false"
    without consulting the default hook; the round trip must restore real
    bool keys so dataclass equality survives."""
    serializer = JsonEventSerializer()
    original = FlagCounts(counts={True: 3, False: 7})
    restored = serializer.deserialize(serializer.serialize(original), _fqcn(FlagCounts))
    assert restored == original
    assert all(isinstance(k, bool) for k in restored.counts)


def test_dict_uuid_keys_serialize_and_round_trip() -> None:
    """dict[UUID, X] fields crashed serialize() with the json
    module's own opaque TypeError (keys never hit the default hook); keys
    must be pre-encoded and coerced back on the way in."""
    serializer = JsonEventSerializer()
    original = UuidKeyed(scores={uuid4(): 1, uuid4(): 2})
    data = serializer.serialize(original)  # must not raise the raw json TypeError
    restored = serializer.deserialize(data, _fqcn(UuidKeyed))
    assert restored == original
    assert all(isinstance(k, UUID) for k in restored.scores)


def test_unsupported_dict_key_type_raises_serializer_error() -> None:
    """Unsupported key types must fail loudly with the serializer's
    own message, not the json module's generic one."""

    @dataclass(frozen=True)
    class Weird:
        mapping: dict[object, int]

    serializer = JsonEventSerializer()
    with pytest.raises(TypeError, match="dict key"):
        serializer.serialize(Weird(mapping={object(): 1}))


def test_type_checking_forward_ref_does_not_block_deserialize() -> None:
    """A TYPE_CHECKING-only forward-referenced field made
    get_type_hints raise NameError, blocking reconstruction of the whole
    event even though the offending field needed no coercion."""
    serializer = JsonEventSerializer()
    original = ForwardRefEvent(order_id="o1", amount=Decimal("5.00"))
    restored = serializer.deserialize(serializer.serialize(original), _fqcn(ForwardRefEvent))
    assert restored == original
    assert restored.debug is None
    assert isinstance(restored.amount, Decimal)  # resolvable fields still coerce


@pytest.mark.skipif(sys.version_info < (3, 14), reason="deferred annotations (PEP 649) need 3.14+")
def test_unresolvable_annotation_keeps_hints_of_other_fields_under_deferred_annotations(
    monkeypatch,
) -> None:
    source = (
        "from dataclasses import dataclass\n"
        "from datetime import datetime\n"
        "from decimal import Decimal\n"
        "from uuid import UUID\n"
        "@dataclass\n"
        "class DeferredEvent:\n"
        "    amount: Decimal\n"
        "    created_at: datetime\n"
        "    ref: UUID\n"
        "    debug: DebugInfo | None = None\n"
    )
    namespace: dict[str, object] = {"__name__": __name__}
    # dont_inherit: this module's postponed annotations would store strings,
    # hiding the 3.14 deferred-annotation path under test.
    exec(compile(source, "<deferred>", "exec", dont_inherit=True), namespace)
    event_type = cast(type, namespace["DeferredEvent"])
    monkeypatch.setattr(sys.modules[__name__], "DeferredEvent", event_type, raising=False)
    serializer = JsonEventSerializer()
    original = event_type(
        amount=Decimal("5.00"), created_at=datetime(2026, 1, 5, tzinfo=UTC), ref=uuid4()
    )

    restored = serializer.deserialize(serializer.serialize(original), _fqcn(event_type))

    assert restored == original
    assert type(restored.amount) is Decimal
    assert type(restored.created_at) is datetime
    assert type(restored.ref) is UUID
    assert restored.debug is None


def test_slotted_event_serializes_and_round_trips() -> None:
    """The documented vars() fallback crashed with a raw TypeError
    for __slots__ classes; slots must be read as the instance attributes."""
    serializer = JsonEventSerializer()
    original = SlottedEvent(order_id="o-slot", stamp=datetime(2026, 1, 5, tzinfo=UTC))
    restored = serializer.deserialize(serializer.serialize(original), _fqcn(SlottedEvent))
    assert restored.order_id == "o-slot"
    assert isinstance(restored.stamp, datetime)
    assert restored.stamp == original.stamp


# ---------------------------------------------------------------------------
# Enum / IntEnum round-tripping
# ---------------------------------------------------------------------------


class Color(Enum):
    RED = "red"
    BLUE = "blue"


class Priority(IntEnum):
    LOW = 1
    HIGH = 2


@dataclass(frozen=True)
class PriorityKeyed:
    counts: dict[Priority, int]


@dataclass(frozen=True)
class IntOrStringEvent:
    value: int | str


@dataclass(frozen=True)
class StringOrIntEvent:
    value: str | int


@dataclass(frozen=True)
class NestedUnionEvent:
    values: list[int | str]


@dataclass(frozen=True)
class EnumEvent:
    color: Color
    priority: Priority


def test_enum_field_round_trips_with_exact_json() -> None:
    """A str-valued Enum field encodes as its value (via the
    serializer's dedicated Enum branch) and decodes back to the member —
    both the wire format and the restored type identity are pinned."""
    serializer = JsonEventSerializer()
    original = EnumEvent(color=Color.BLUE, priority=Priority.HIGH)

    raw = serializer.serialize(original)
    assert raw == b'{"color":"blue","priority":2}'

    restored = serializer.deserialize(raw, _fqcn(EnumEvent))
    assert restored == original
    assert isinstance(restored.color, Color)
    assert restored.color is Color.BLUE


def test_int_enum_field_round_trips_to_member_identity() -> None:
    """IntEnum members are int subclasses, so encode bypasses the
    Enum branch entirely (json's native int encoder wins) — only decode-side
    coercion restores the member. A reordering of _coerce's checks (e.g. an
    early int fast-path) would silently break this; pin it."""
    serializer = JsonEventSerializer()
    original = EnumEvent(color=Color.RED, priority=Priority.LOW)

    restored = serializer.deserialize(serializer.serialize(original), _fqcn(EnumEvent))

    assert restored == original
    assert isinstance(restored.priority, Priority)
    assert restored.priority is Priority.LOW


def test_numeric_enum_dict_keys_round_trip() -> None:
    """Numeric enum keys become JSON strings, then must restore their members."""
    serializer = JsonEventSerializer()
    original = PriorityKeyed(counts={Priority.LOW: 2, Priority.HIGH: 9})

    restored = serializer.deserialize(serializer.serialize(original), _fqcn(PriorityKeyed))

    assert restored == original
    assert set(restored.counts) == {Priority.LOW, Priority.HIGH}


@pytest.mark.parametrize(
    "event",
    [
        IntOrStringEvent(value=7),
        IntOrStringEvent(value="7"),
        StringOrIntEvent(value=7),
        StringOrIntEvent(value="7"),
    ],
)
def test_non_optional_union_round_trips_independently_of_member_order(
    event: IntOrStringEvent | StringOrIntEvent,
) -> None:
    """A tagged union payload keeps the original member when coercions overlap."""
    serializer = JsonEventSerializer()

    restored = serializer.deserialize(serializer.serialize(event), _fqcn(type(event)))

    assert restored == event
    typed = cast(IntOrStringEvent | StringOrIntEvent, restored)
    assert type(typed.value) is type(event.value)


def test_nested_non_optional_union_round_trips() -> None:
    """Union tags apply recursively inside containers, not just top-level fields."""
    serializer = JsonEventSerializer()
    original = NestedUnionEvent(values=[1, "1"])

    restored = serializer.deserialize(serializer.serialize(original), _fqcn(NestedUnionEvent))

    assert restored == original
    assert [type(value) for value in restored.values] == [int, str]


def test_legacy_untagged_union_payload_still_decodes() -> None:
    """Existing payloads predate union tags and remain readable."""
    serializer = JsonEventSerializer()

    restored = serializer.deserialize(b'{"value":7}', _fqcn(StringOrIntEvent))

    # Legacy payloads retain the historic first-member coercion behavior.
    assert restored == StringOrIntEvent(value=7)


@dataclass(frozen=True)
class BasePayment:
    amount: int


@dataclass(frozen=True)
class CardPayment(BasePayment):
    card_last4: str


@dataclass(frozen=True)
class PremiumCardPayment(CardPayment):
    tier: str


@dataclass(frozen=True)
class OrderPaid:
    order_id: str
    payment: BasePayment
    history: list[BasePayment] = field(default_factory=list)


@dataclass(frozen=True)
class OrderPaidUnion:
    backup: BasePayment | None
    alternative: str | BasePayment


forged_instantiations: list[str] = []


@dataclass(frozen=True)
class ForgedTarget:
    """Importable dataclass outside ``BasePayment``'s tree; records instantiation."""

    amount: int

    def __post_init__(self) -> None:
        forged_instantiations.append("instantiated")


def test_base_typed_nested_field_round_trips_subclass_instances() -> None:
    serializer = JsonEventSerializer(allowed_event_types=[OrderPaid])
    original = OrderPaid(
        order_id="o-1",
        payment=CardPayment(amount=500, card_last4="4242"),
        history=[BasePayment(amount=1), PremiumCardPayment(amount=2, card_last4="1", tier="gold")],
    )

    restored = serializer.deserialize(serializer.serialize(original), _fqcn(OrderPaid))

    assert restored == original
    assert type(restored.payment) is CardPayment
    assert [type(p) for p in restored.history] == [BasePayment, PremiumCardPayment]


def test_base_typed_union_field_round_trips_subclass_instances() -> None:
    serializer = JsonEventSerializer(allowed_event_types=[OrderPaidUnion])
    original = OrderPaidUnion(
        backup=PremiumCardPayment(amount=3, card_last4="9", tier="gold"),
        alternative=CardPayment(amount=4, card_last4="7"),
    )

    restored = serializer.deserialize(serializer.serialize(original), _fqcn(OrderPaidUnion))

    assert restored == original
    assert type(restored.backup) is PremiumCardPayment
    assert type(restored.alternative) is CardPayment


def test_exact_type_nested_dataclass_keeps_untagged_wire_format() -> None:
    """A value of exactly the declared class encodes as it always did, so rows
    written before subclass envelopes existed still decode."""
    serializer = JsonEventSerializer(allowed_event_types=[OrderPaid])
    legacy = b'{"history":[],"order_id":"o-1","payment":{"amount":5}}'

    assert serializer.serialize(OrderPaid(order_id="o-1", payment=BasePayment(amount=5))) == legacy
    assert serializer.deserialize(legacy, _fqcn(OrderPaid)) == OrderPaid(
        order_id="o-1", payment=BasePayment(amount=5)
    )


@pytest.mark.parametrize(
    ("event_type", "payload"),
    [
        (
            OrderPaid,
            b'{"order_id":"o","payment":'
            b'{"__modulith_union_type__":"' + __name__.encode() + b'.ForgedTarget",'
            b'"value":{"amount":1}}}',
        ),
        (
            OrderPaidUnion,
            b'{"alternative":"x","backup":'
            b'{"__modulith_union_type__":"' + __name__.encode() + b'.ForgedTarget",'
            b'"value":{"amount":1}}}',
        ),
    ],
)
def test_subclass_tag_outside_declared_tree_is_never_instantiated(
    event_type: type, payload: bytes
) -> None:
    """The nested type tag is resolved only among the declared class's
    subclasses: a tag naming any other class decodes as the declared class
    when the fields fit, and the named class is never instantiated."""
    serializer = JsonEventSerializer(allowed_event_types=[event_type])
    forged_instantiations.clear()

    restored = serializer.deserialize(payload, _fqcn(event_type))

    decoded = getattr(restored, "payment", None) or restored.backup
    assert type(decoded) is BasePayment
    assert decoded == BasePayment(amount=1)
    assert forged_instantiations == []


def test_unimported_subclass_tag_decodes_as_declared_base_without_importing(
    tmp_path, monkeypatch, caplog
) -> None:
    """A consumer that never imported the subclass's module decodes a
    field-compatible value as the declared class, warns once per tag, and
    never imports the module the tag names."""
    module_name = f"unimported_payments_{uuid4().hex}"
    (tmp_path / f"{module_name}.py").write_text("raise RuntimeError('tag was imported')\n")
    monkeypatch.syspath_prepend(str(tmp_path))
    serializer = JsonEventSerializer(allowed_event_types=[OrderPaid])
    payload = (
        b'{"order_id":"o","payment":{"__modulith_union_type__":"'
        + module_name.encode()
        + b'.Pix","value":{"amount":5}}}'
    )

    with caplog.at_level(logging.WARNING, logger="modulith.serializers"):
        first = serializer.deserialize(payload, _fqcn(OrderPaid))
        second = serializer.deserialize(payload, _fqcn(OrderPaid))

    assert first == second == OrderPaid(order_id="o", payment=BasePayment(amount=5))
    assert type(first.payment) is BasePayment
    assert module_name not in sys.modules
    warnings_for_tag = [r for r in caplog.records if f"{module_name}.Pix" in r.getMessage()]
    assert [r.levelno for r in warnings_for_tag] == [logging.WARNING]


def test_unimported_subclass_tag_with_extra_fields_fails_to_decode() -> None:
    serializer = JsonEventSerializer(allowed_event_types=[OrderPaid])
    payload = (
        b'{"order_id":"o","payment":{"__modulith_union_type__":"elsewhere.CardOnFile",'
        b'"value":{"amount":5,"card":"x"}}}'
    )

    with pytest.raises(TypeError, match="card"):
        serializer.deserialize(payload, _fqcn(OrderPaid))


@pytest.mark.parametrize(
    "payload",
    [
        b'{"alternative":"x","backup":{"__modulith_union_type__":"'
        + __name__.encode()
        + b'.CardPayment","value":{"amount":5,"card_last4":"1","network":"visa"}}}',
        b'{"backup":null,"alternative":{"__modulith_union_type__":"'
        + __name__.encode()
        + b'.CardPayment","value":{"amount":5,"card_last4":"1","network":"visa"}}}',
        b'{"backup":null,"alternative":{"__modulith_union_type__":"elsewhere.Gone",'
        b'"value":{"amount":5,"network":"visa"}}}',
    ],
)
def test_union_field_tagged_value_that_fails_to_reconstruct_raises(payload: bytes) -> None:
    serializer = JsonEventSerializer(allowed_event_types=[OrderPaidUnion])

    with pytest.raises(TypeError, match="network"):
        serializer.deserialize(payload, _fqcn(OrderPaidUnion))


def test_union_field_tag_matching_no_member_raises() -> None:
    serializer = JsonEventSerializer(allowed_event_types=[StringOrIntEvent])
    payload = b'{"value":{"__modulith_union_type__":"elsewhere.Gone","value":"x"}}'

    with pytest.raises(ValueError, match=r"elsewhere\.Gone"):
        serializer.deserialize(payload, _fqcn(StringOrIntEvent))


OrderId = NewType("OrderId", UUID)
CustomerId = NewType("CustomerId", str)
Money = NewType("Money", Decimal)
When = NewType("When", datetime)
Stamp = TypeAliasType("Stamp", datetime)


@dataclass(frozen=True)
class NewTypeEvent:
    order_id: OrderId
    amount: Money
    at: When
    maybe: OrderId | None = None
    ids: list[OrderId] = field(default_factory=list)


@dataclass(frozen=True)
class NewTypeUnionEvent:
    ref: OrderId | CustomerId


@dataclass(frozen=True)
class AliasEvent:
    at: Stamp


def test_newtype_fields_deserialize_as_their_supertype() -> None:
    serializer = JsonEventSerializer(allowed_event_types=[NewTypeEvent])
    oid = OrderId(uuid4())
    original = NewTypeEvent(
        order_id=oid,
        amount=Money(Decimal("9.99")),
        at=When(datetime(2026, 9, 28, tzinfo=UTC)),
        maybe=oid,
        ids=[oid],
    )

    restored = serializer.deserialize(serializer.serialize(original), _fqcn(NewTypeEvent))

    assert restored == original
    assert type(restored.order_id) is UUID
    assert type(restored.amount) is Decimal
    assert type(restored.at) is datetime
    assert type(restored.maybe) is UUID
    assert [type(i) for i in restored.ids] == [UUID]


def test_stored_tagged_union_of_newtypes_still_matches_its_member() -> None:
    """Union tags name NewType members by repr; rows already stored with
    those tags must keep matching, and new rows must keep writing them."""
    serializer = JsonEventSerializer(allowed_event_types=[NewTypeUnionEvent])
    oid = UUID("12345678-1234-5678-1234-567812345678")
    stored = (
        b'{"ref":{"__modulith_union_type__":"' + __name__.encode() + b'.OrderId",'
        b'"value":"12345678-1234-5678-1234-567812345678"}}'
    )

    assert serializer.serialize(NewTypeUnionEvent(ref=OrderId(oid))) == stored
    restored = serializer.deserialize(stored, _fqcn(NewTypeUnionEvent))
    assert restored.ref == oid
    assert type(restored.ref) is UUID


def test_type_alias_field_deserializes_as_its_value() -> None:
    serializer = JsonEventSerializer(allowed_event_types=[AliasEvent])
    original = AliasEvent(at=datetime(2026, 9, 28, 12, tzinfo=UTC))

    restored = serializer.deserialize(serializer.serialize(original), _fqcn(AliasEvent))

    assert restored == original
    assert type(restored.at) is datetime


Price = TypeAliasType("Price", Annotated[Decimal, "EUR"])
Prices = TypeAliasType("Prices", list[Annotated[Decimal, "EUR"]])
PriceOrDay = TypeAliasType("PriceOrDay", Annotated[Decimal | date, "either"])


@dataclass(frozen=True)
class AnnotatedAliases:
    price: Price
    maybe: Price | None
    many: list[Price]
    by_price: dict[Price, Price]
    seen: Sequence[Price]
    either: str | Price
    inner: Prices
    union: PriceOrDay


def test_an_alias_of_an_annotated_type_decodes_as_that_type() -> None:
    one = Decimal("1.50")
    serializer = JsonEventSerializer(allowed_event_types=[AnnotatedAliases])
    event = AnnotatedAliases(one, one, [one], {one: one}, [one], one, [one], date(2020, 1, 2))

    restored = serializer.deserialize(serializer.serialize(event), _fqcn(AnnotatedAliases))

    assert repr(restored) == repr(event)  # each value of its own class


class ShippingState(Enum):
    NEW = "new"


class RejectedNote(Exception):
    pass


@dataclass
class Note:
    text: str

    def __post_init__(self) -> None:
        if not self.text:
            raise RejectedNote("empty")


@dataclass
class DecodeFailures:
    fee: Decimal = Decimal(0)
    paid_at: datetime | None = None
    state: ShippingState = ShippingState.NEW
    note: Note | None = None
    amount: int = 0

    def __post_init__(self) -> None:
        if self.amount < 0:
            raise ValueError("negative")


@pytest.mark.parametrize(
    ("payload", "raised", "cause", "message"),
    [
        (
            b'{"fee":""}',
            InvalidOperation,
            InvalidOperation,
            r"cannot decode {event}\.fee: a stored str is not a valid Decimal \(InvalidOperation: ",
        ),
        (
            b'{"paid_at":1714953600}',
            TypeError,
            TypeError,
            r"cannot decode {event}\.paid_at: a stored int is not a valid datetime\.datetime \| None "
            r"\(TypeError: fromisoformat: argument must be str",
        ),
        (
            b'{"state":"shipped"}',
            ValueError,
            ValueError,
            r"cannot decode {event}\.state: a stored str is not a valid ShippingState "
            r"\(ValueError: 'shipped' is not a valid ",
        ),
        (
            b'{"note":{"text":""}}',
            ValueError,
            RejectedNote,
            r"cannot decode {event}\.note: RejectedNote: empty$",
        ),
        (b'{"amount":-1}', ValueError, ValueError, r"cannot decode {event}: negative$"),
        (b"{", ValueError, json.JSONDecodeError, r"cannot decode {event}: Expecting "),
    ],
)
def test_a_decode_error_names_the_event_type_and_the_field(
    payload: bytes, raised: type[Exception], cause: type[Exception], message: str
) -> None:
    """A stored last_error read "[<class 'decimal.ConversionSyntax'>]", with no field."""
    serializer = JsonEventSerializer(allowed_event_types=[DecodeFailures])
    pattern = "^" + message.replace("{event}", re.escape(_fqcn(DecodeFailures)))

    with pytest.raises(raised, match=pattern) as excinfo:
        serializer.deserialize(payload, _fqcn(DecodeFailures))

    assert type(excinfo.value.__cause__) is cause


_LONG = "x" * 100_000


@pytest.mark.parametrize(
    ("payload", "longest"),
    [
        pytest.param({"paid_at": _LONG}, 200, id="value"),
        pytest.param({"state": _LONG}, 200, id="enum-value"),
        pytest.param(
            {"note": {"__modulith_union_type__": _LONG, "value": {"text": "a"}}, "amount": -1},
            200,
            id="tag",
        ),
        # Python quotes the name itself, so only the whole reason is cut.
        pytest.param({"note": {_LONG: 1}}, 1000, id="field-of-a-nested-value"),
        pytest.param({_LONG: 1, "amount": -1}, 200, id="undeclared-field"),
        pytest.param({**{f"{_LONG}{n}": 1 for n in range(50)}, "amount": -1}, 200, id="fields"),
    ],
)
def test_a_decode_error_quotes_the_start_of_a_long_name_or_value(
    payload: dict[str, Any], longest: int, caplog: pytest.LogCaptureFixture
) -> None:
    """Whoever can publish could fill the log and the dead letter with 16 MiB lines."""
    serializer = JsonEventSerializer(allowed_event_types=[DecodeFailures])

    with pytest.raises((TypeError, ValueError)) as excinfo:
        serializer.deserialize(json.dumps(payload).encode(), _fqcn(DecodeFailures))

    logged = "".join(traceback.format_exception(excinfo.value)) + caplog.text
    assert "x" * 150 in logged
    assert "x" * (longest + 1) not in logged
    assert len(logged) < 10_000


@pytest.mark.parametrize("allowed", [None, [DecodeFailures]], ids=["any", "allowlist"])
@pytest.mark.filterwarnings("ignore:JsonEventSerializer with no allowed_event_types")
def test_an_unknown_event_type_is_quoted_up_to_200_characters(allowed: list[type] | None) -> None:
    with pytest.raises((ImportError, ValueError), match=r"event type 'x{200}\W") as excinfo:
        JsonEventSerializer(allowed_event_types=allowed).deserialize(b"{}", f"{_LONG}.Event")
    assert len(str(excinfo.value)) < 300


def _pep695_event(alias_source: str) -> type:
    namespace: dict[str, object] = {"dataclass": dataclass, "__name__": __name__}
    source = f"{alias_source}\n@dataclass\nclass PepAliasEvent:\n    sku: SkuRef\n    maybe: SkuRef | None\n"
    # dont_inherit: this module's postponed annotations would turn the hints
    # into strings that never reach the alias object.
    code = compile(source, "<pep695>", "exec", dont_inherit=True)
    exec(code, namespace)  # PEP 695 syntax does not parse on the 3.11 floor
    return cast(type, namespace["PepAliasEvent"])


@pytest.mark.skipif(sys.version_info < (3, 12), reason="PEP 695 type statements need 3.12+")
@pytest.mark.parametrize(
    "alias_source",
    [
        "type SkuRef = Sku",  # Sku importable only for the type checker
        "type SkuRef = SkuRef",
        "type SkuRef = Other\ntype Other = SkuRef",
    ],
)
@pytest.mark.timeout(10)
def test_unevaluable_or_cyclic_type_alias_field_passes_through(
    alias_source: str, monkeypatch
) -> None:
    event_type = _pep695_event(alias_source)
    monkeypatch.setattr(sys.modules[__name__], "PepAliasEvent", event_type, raising=False)
    serializer = JsonEventSerializer()

    wire = serializer.serialize(event_type(sku="ABC-1", maybe="X"))
    restored = serializer.deserialize(wire, _fqcn(event_type))

    assert wire == b'{"maybe":"X","sku":"ABC-1"}'
    assert (restored.sku, restored.maybe) == ("ABC-1", "X")


@dataclass(frozen=True)
class FixedArityTupleEvent:
    stamped: tuple[datetime, Decimal, UUID]
    keyed: tuple[int, BasePayment]
    nothing: tuple[()]


@dataclass(frozen=True)
class VariadicTupleEvent:
    payments: tuple[BasePayment, ...]
    days: tuple[date, ...]


@dataclass(frozen=True)
class BareContainerEvent:
    plain_tuple: tuple
    plain_set: set
    plain_frozenset: frozenset
    typing_tuple: Tuple  # noqa: UP006
    typing_set: Set  # noqa: UP006


@dataclass(frozen=True)
class WireStableEvent:
    pair: tuple[int, int]
    labelled: tuple[int, str]
    days: tuple[date, ...]
    ids: frozenset[UUID]
    order: list[Decimal]


def test_fixed_arity_tuple_encodes_each_element_with_its_own_hint() -> None:
    serializer = JsonEventSerializer(allowed_event_types=[FixedArityTupleEvent])
    original = FixedArityTupleEvent(
        stamped=(datetime(2026, 1, 1, tzinfo=UTC), Decimal("1.50"), uuid4()),
        keyed=(7, CardPayment(amount=1, card_last4="4242")),
        nothing=(),
    )

    wire = serializer.serialize(original)
    restored = serializer.deserialize(wire, _fqcn(FixedArityTupleEvent))

    assert restored == original
    assert [type(e) for e in restored.stamped] == [datetime, Decimal, UUID]
    assert type(restored.keyed[1]) is CardPayment
    assert (
        b'"keyed":[7,{"__modulith_union_type__":"' + _fqcn(CardPayment).encode() + b'","value":'
    ) in wire


def test_variadic_tuple_keeps_using_its_one_element_hint() -> None:
    serializer = JsonEventSerializer(allowed_event_types=[VariadicTupleEvent])
    original = VariadicTupleEvent(
        payments=(
            BasePayment(amount=1),
            CardPayment(amount=2, card_last4="1"),
            PremiumCardPayment(amount=3, card_last4="2", tier="gold"),
        ),
        days=(date(2026, 1, 1), date(2026, 1, 2), date(2026, 1, 3)),
    )

    restored = serializer.deserialize(serializer.serialize(original), _fqcn(VariadicTupleEvent))

    assert restored == original
    assert [type(p) for p in restored.payments] == [BasePayment, CardPayment, PremiumCardPayment]
    assert all(type(d) is date for d in restored.days)


def test_unparameterized_containers_decode_to_their_declared_type() -> None:
    serializer = JsonEventSerializer(allowed_event_types=[BareContainerEvent])
    original = BareContainerEvent(
        plain_tuple=(1, "a"),
        plain_set={1, 2},
        plain_frozenset=frozenset({3, 4}),
        typing_tuple=(5, "b"),
        typing_set={6, 7},
    )

    restored = serializer.deserialize(serializer.serialize(original), _fqcn(BareContainerEvent))

    assert restored == original
    assert type(restored.plain_tuple) is tuple
    assert type(restored.plain_set) is set
    assert type(restored.plain_frozenset) is frozenset
    assert type(restored.typing_tuple) is tuple
    assert type(restored.typing_set) is set


def test_unparameterized_set_of_tuples_round_trips() -> None:
    serializer = JsonEventSerializer(allowed_event_types=[BareContainerEvent])
    original = BareContainerEvent(
        plain_tuple=(),
        plain_set={(1, 2), (3, 4)},
        plain_frozenset=frozenset({(5, "a")}),
        typing_tuple=(),
        typing_set=set(),
    )

    restored = serializer.deserialize(serializer.serialize(original), _fqcn(BareContainerEvent))

    assert restored == original


def test_container_wire_format_that_round_trips_today_is_unchanged() -> None:
    serializer = JsonEventSerializer(allowed_event_types=[WireStableEvent])
    original = WireStableEvent(
        pair=(1, 2),
        labelled=(3, "x"),
        days=(date(2026, 1, 1),),
        ids=frozenset({UUID(int=1)}),
        order=[Decimal("1.5")],
    )

    wire = serializer.serialize(original)

    assert wire == (
        b'{"days":["2026-01-01"],"ids":["00000000-0000-0000-0000-000000000001"],'
        b'"labelled":[3,"x"],"order":["1.5"],"pair":[1,2]}'
    )
    assert serializer.deserialize(wire, _fqcn(WireStableEvent)) == original


@dataclass
class DerivedTotalEvent:
    order_id: str
    total: Decimal = field(init=False, default=Decimal(0))


@dataclass(frozen=True)
class FrozenDerivedItem:
    label: str
    made_at: datetime = field(init=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "made_at", datetime(2000, 1, 1, tzinfo=UTC))


@dataclass(frozen=True)
class DerivedItemEvent:
    item: FrozenDerivedItem
    items: list[FrozenDerivedItem]


@dataclass
class SeededEvent:
    name: str
    seed: InitVar[int]


@dataclass
class SeedWrapperEvent:
    inner: SeededEvent


@dataclass
class DefaultedSeedEvent:
    name: str
    seed: InitVar[int] = 5


def test_init_false_field_is_restored_after_construction() -> None:
    serializer = JsonEventSerializer()
    original = DerivedTotalEvent(order_id="o-1")
    original.total = Decimal("9.50")

    restored = serializer.deserialize(serializer.serialize(original), _fqcn(DerivedTotalEvent))

    assert restored == original
    assert restored.total == Decimal("9.50")
    assert isinstance(restored.total, Decimal)


def test_init_false_field_of_a_frozen_nested_dataclass_is_restored() -> None:
    serializer = JsonEventSerializer()
    first = FrozenDerivedItem(label="a")
    object.__setattr__(first, "made_at", datetime(2026, 3, 4, tzinfo=UTC))
    second = FrozenDerivedItem(label="b")
    object.__setattr__(second, "made_at", datetime(2026, 5, 6, tzinfo=UTC))
    original = DerivedItemEvent(item=first, items=[second])

    restored = serializer.deserialize(serializer.serialize(original), _fqcn(DerivedItemEvent))

    assert restored == original
    assert restored.item.made_at == datetime(2026, 3, 4, tzinfo=UTC)
    assert restored.items[0].made_at == datetime(2026, 5, 6, tzinfo=UTC)


def test_serialize_rejects_an_initvar_without_a_default() -> None:
    with pytest.raises(TypeError, match=r"SeededEvent.*'seed'|'seed'.*SeededEvent"):
        JsonEventSerializer().serialize(SeededEvent("n", seed=1))


def test_serialize_rejects_an_initvar_without_a_default_on_a_nested_dataclass() -> None:
    with pytest.raises(TypeError, match=r"SeededEvent.*'seed'|'seed'.*SeededEvent"):
        JsonEventSerializer().serialize(SeedWrapperEvent(SeededEvent("n", seed=1)))


def test_initvar_with_a_default_round_trips() -> None:
    serializer = JsonEventSerializer()
    original = DefaultedSeedEvent("n", seed=9)

    wire = serializer.serialize(original)

    assert wire == b'{"name":"n"}'
    assert serializer.deserialize(wire, _fqcn(DefaultedSeedEvent)) == DefaultedSeedEvent("n")


@dataclass
class VirtualBase(metaclass=abc.ABCMeta):
    x: int


@dataclass
class RegisteredOnly:
    x: int


VirtualBase.register(RegisteredOnly)


@dataclass
class ClaimedBase:
    x: int


@dataclass
class ClaimedOnly:
    x: int
    impostor: bool = True


@dataclass
class VirtualFieldEvent:
    item: VirtualBase


@dataclass
class VirtualListEvent:
    items: list[VirtualBase]


@dataclass
class VirtualNestedEvent:
    inner: VirtualFieldEvent


@dataclass
class VirtualUnionEvent:
    item: VirtualBase | str


@dataclass
class RealVirtualSub(VirtualBase):
    y: int = 0


class _ClaimsEverythingMeta(type):
    def __instancecheck__(cls, obj: object) -> bool:
        return hasattr(obj, "impostor") or super().__instancecheck__(obj)


@dataclass
class ClaimingBase(metaclass=_ClaimsEverythingMeta):
    x: int


@dataclass
class ClaimingEvent:
    item: ClaimingBase


_REGISTERED: Any = RegisteredOnly(x=1)
_CLAIMED: Any = ClaimedOnly(x=1)


@pytest.mark.parametrize(
    ("event", "virtual", "path"),
    [
        (VirtualFieldEvent(item=_REGISTERED), RegisteredOnly, ".item"),
        (VirtualListEvent(items=[_REGISTERED]), RegisteredOnly, ".items[0]"),
        (
            VirtualNestedEvent(inner=VirtualFieldEvent(item=_REGISTERED)),
            RegisteredOnly,
            ".inner.item",
        ),
        (VirtualUnionEvent(item=_REGISTERED), RegisteredOnly, ".item"),
        (ClaimingEvent(item=_CLAIMED), ClaimedOnly, ".item"),
    ],
)
def test_serialize_rejects_a_virtual_subclass_naming_class_and_path(
    event: object, virtual: type, path: str
) -> None:
    """An ABC-registered class or an ``__instancecheck__`` override satisfies
    ``isinstance`` but is not in the hint's MRO, so the tag written for it could
    never be decoded; the publisher gets the error instead of the consumer."""
    with pytest.raises(TypeError) as excinfo:
        JsonEventSerializer().serialize(event)

    message = str(excinfo.value)
    assert virtual.__qualname__ in message
    assert f"{_fqcn(type(event))}{path}: " in message
    assert "virtual subclass" in message


def test_serialize_tags_a_real_subclass_of_a_hint_that_also_has_virtual_subclasses() -> None:
    serializer = JsonEventSerializer(allowed_event_types=[VirtualFieldEvent])
    event = VirtualFieldEvent(item=RealVirtualSub(x=1, y=2))

    wire = serializer.serialize(event)

    assert wire == (
        b'{"item":{"__modulith_union_type__":"' + _fqcn(RealVirtualSub).encode() + b'",'
        b'"value":{"x":1,"y":2}}}'
    )
    assert serializer.deserialize(wire, _fqcn(VirtualFieldEvent)) == event


@dataclass
class TwinBase:
    x: int = 0


@dataclass
class TwinHolder:
    twin: TwinBase


def _make_twin() -> type[TwinBase]:
    @dataclass
    class Twin(TwinBase):
        pass

    return Twin


def test_decoding_a_tag_carried_by_two_subclasses_raises_naming_tag_and_candidates() -> None:
    first, second = _make_twin(), _make_twin()
    tag = _fqcn(first)
    assert tag == _fqcn(second)
    payload = b'{"twin":{"__modulith_union_type__":"' + tag.encode() + b'","value":{"x":1}}}'

    with pytest.raises(ValueError) as excinfo:
        JsonEventSerializer(allowed_event_types=[TwinHolder]).deserialize(
            payload, _fqcn(TwinHolder)
        )

    message = str(excinfo.value)
    assert tag in message
    assert f"0x{id(first):x}" in message
    assert f"0x{id(second):x}" in message


def test_a_slots_dataclass_subclass_decodes_while_the_class_it_replaced_is_uncollected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """@dataclass(slots=True) returns a new class and leaves the one it replaced among
    the base's subclasses, with the same tag, until a gc cycle frees it."""
    module = types.ModuleType("slots_events")
    monkeypatch.setitem(sys.modules, "slots_events", module)
    namespace = {"__module__": "slots_events", "__qualname__": "Kid", "__annotations__": {"y": int}}
    gc.disable()
    try:
        replaced = type("Kid", (TwinBase,), namespace | {"y": 0})
        kid: Any = dataclass(slots=True)(replaced)
        module.Kid = kid  # type: ignore[attr-defined]
        del replaced
        carriers = [c for c in type.__subclasses__(TwinBase) if _fqcn(c) == "slots_events.Kid"]
        serializer = JsonEventSerializer(allowed_event_types=[TwinHolder])
        wire = serializer.serialize(TwinHolder(twin=kid(x=1, y=2)))
        restored = serializer.deserialize(wire, _fqcn(TwinHolder))
    finally:
        gc.enable()

    assert len(carriers) == 2
    assert type(restored.twin) is kid
    assert restored.twin == kid(x=1, y=2)


def test_dataclass_slots_builds_its_class_from_the_replaced_ones_own_fields_dict() -> None:
    """Decode tells the class @dataclass(slots=True) replaced from the one it
    returned by this CPython detail alone; if a Python release changes it,
    decode needs a gc cycle for such a class again, or raises where a method
    calls zero-arg super() on Python < 3.14."""
    from modulith.serializers import _replaced_by_slots

    replaced = type("Kid", (TwinBase,), {"__annotations__": {"y": int}, "y": 0})
    kid: Any = dataclass(slots=True)(replaced)

    assert kid is not replaced
    assert kid.__dict__["__dataclass_fields__"] is replaced.__dict__["__dataclass_fields__"]
    assert "__slots__" in kid.__dict__
    assert "__slots__" not in replaced.__dict__
    assert _replaced_by_slots(replaced, [replaced, kid])
    assert not _replaced_by_slots(kid, [replaced, kid])


def _make_slots_kid() -> Any:
    @dataclass(slots=True)
    class SlotsKid(TwinBase):
        y: int = 0

    return SlotsKid


@pytest.mark.parametrize("binding", ["function-local", "nothing", "another-name", "another-object"])
def test_a_slots_dataclass_subclass_its_module_does_not_bind_decodes_before_gc(
    monkeypatch: pytest.MonkeyPatch, binding: str
) -> None:
    """With no class bound under the qualname to prefer, decode still never builds
    the class @dataclass(slots=True) replaced, which lingers until a gc cycle."""
    module = types.ModuleType("unbound_slots_" + binding.replace("-", "_"))
    monkeypatch.setitem(sys.modules, module.__name__, module)
    namespace = {
        "__module__": module.__name__,
        "__qualname__": "Kid",
        "__annotations__": {"y": int},
    }
    gc.disable()
    try:
        if binding == "function-local":
            kid = _make_slots_kid()
        else:
            kid = dataclass(slots=True)(type("Kid", (TwinBase,), namespace | {"y": 0}))
        if binding == "another-name":
            module.Alias = kid  # type: ignore[attr-defined]
        if binding == "another-object":
            module.Kid = None  # type: ignore[attr-defined]
        tag = _fqcn(kid)
        carriers = sum(1 for c in type.__subclasses__(TwinBase) if _fqcn(c) == tag)
        serializer = JsonEventSerializer(allowed_event_types=[TwinHolder])
        wire = serializer.serialize(TwinHolder(twin=kid(x=1, y=2)))
        restored = serializer.deserialize(wire, _fqcn(TwinHolder))
    finally:
        gc.enable()

    assert carriers == 2
    assert type(restored.twin) is kid
    assert restored.twin == kid(x=1, y=2)


def _make_slots_kid_calling_super() -> Any:
    @dataclass(slots=True)
    class SuperKid(TwinBase):
        y: int = 0

        def describe(self) -> str:
            return f"kid of {super().__repr__()}"

    return SuperKid


def _make_slots_twin_calling_super() -> Any:
    @dataclass(slots=True)
    class SuperTwin(TwinBase):
        def describe(self) -> str:
            return f"twin of {super().__repr__()}"

    return SuperTwin


def test_a_slots_dataclass_subclass_calling_super_decodes_with_no_gc(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """On Python < 3.14 the method's zero-arg super() cell keeps the class
    @dataclass(slots=True) replaced alive, so the gc cycle decode ran could not
    free it and the tag raised "carried by 2 subclasses"; 3.14 rewrites the cell,
    and decode needed that gc cycle."""
    collect = gc.collect
    collections: list[object] = []

    def counting_collect(*args: int) -> int:
        collections.append(args)
        return collect(*args)

    monkeypatch.setattr(gc, "collect", counting_collect)
    gc.disable()
    try:
        kid = _make_slots_kid_calling_super()
        serializer = JsonEventSerializer(allowed_event_types=[TwinHolder])
        restored = serializer.deserialize(
            serializer.serialize(TwinHolder(twin=kid(x=1, y=2))), _fqcn(TwinHolder)
        )
    finally:
        gc.enable()

    assert type(restored.twin) is kid
    assert restored.twin == kid(x=1, y=2)
    assert collections == []


def test_two_live_slots_dataclass_subclasses_calling_super_still_raise_naming_both() -> None:
    """Decode skips only the classes @dataclass(slots=True) replaced, so two live
    classes, none bound under the qualname, still tie."""
    first, second = _make_slots_twin_calling_super(), _make_slots_twin_calling_super()
    payload = (
        b'{"twin":{"__modulith_union_type__":"' + _fqcn(first).encode() + b'","value":{"x":1}}}'
    )

    with pytest.raises(ValueError, match="carried by 2 subclasses") as excinfo:
        JsonEventSerializer(allowed_event_types=[TwinHolder]).deserialize(
            payload, _fqcn(TwinHolder)
        )

    assert f"0x{id(first):x}" in str(excinfo.value)
    assert f"0x{id(second):x}" in str(excinfo.value)


def test_a_tag_two_live_classes_carry_costs_one_gc_cycle_however_often_it_is_decoded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The tag comes from an untrusted payload, so repeating it must not make every
    decode collect garbage."""
    twins = [_make_twin(), _make_twin()]
    payload = (
        b'{"twin":{"__modulith_union_type__":"' + _fqcn(twins[0]).encode() + b'","value":{"x":1}}}'
    )
    collect = gc.collect
    collections: list[object] = []

    def counting_collect(*args: int) -> int:
        collections.append(args)
        return collect(*args)

    monkeypatch.setattr(gc, "collect", counting_collect)
    serializer = JsonEventSerializer(allowed_event_types=[TwinHolder])

    for _ in range(3):
        with pytest.raises(ValueError, match="carried by 2 subclasses"):
            serializer.deserialize(payload, _fqcn(TwinHolder))

    assert len(collections) == 1


def test_a_tag_two_live_classes_carry_costs_one_gc_cycle_when_threads_first_decode_it_at_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Threads decoding the tag at the same time each found it not yet
    collected for and each ran a gc cycle of its own."""
    import threading
    import time

    twins = [_make_twin(), _make_twin()]
    payload = (
        b'{"twin":{"__modulith_union_type__":"' + _fqcn(twins[0]).encode() + b'","value":{"x":1}}}'
    )
    collect = gc.collect
    collections: list[object] = []
    threads = 8

    def counting_collect(*args: int) -> int:
        collections.append(args)
        if len(collections) == 1:  # the first cycle waits for any other to start
            deadline = time.monotonic() + 0.5
            while len(collections) < threads and time.monotonic() < deadline:
                time.sleep(0.001)
        return collect(*args)

    monkeypatch.setattr(gc, "collect", counting_collect)
    serializer = JsonEventSerializer(allowed_event_types=[TwinHolder])
    start = threading.Barrier(threads)
    errors: list[BaseException] = []

    def decode() -> None:
        start.wait()
        try:
            serializer.deserialize(payload, _fqcn(TwinHolder))
        except BaseException as exc:
            errors.append(exc)

    workers = [threading.Thread(target=decode) for _ in range(threads)]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join()

    assert len(errors) == threads
    assert all("carried by 2 subclasses" in str(error) for error in errors), errors
    assert len(collections) == 1


def test_a_decode_needing_no_gc_cycle_runs_while_another_thread_s_cycle_waits_for_a_lock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A finalizer the cycle runs may take a lock another thread holds while it
    decodes any subclass tag. That decode waited for the lock held through the
    cycle, which waited for the decoding thread's lock: both hung."""
    import threading

    @dataclass
    class Lone(TwinBase):
        pass

    twins = [_make_twin(), _make_twin()]
    tied = (
        b'{"twin":{"__modulith_union_type__":"' + _fqcn(twins[0]).encode() + b'","value":{"x":1}}}'
    )
    serializer = JsonEventSerializer(allowed_event_types=[TwinHolder])
    lone_payload = serializer.serialize(TwinHolder(twin=Lone(x=1)))
    held = threading.Lock()
    lone_holds, collecting = threading.Event(), threading.Event()
    collect = gc.collect

    def collect_taking_the_lock(*args: int) -> int:
        collecting.set()
        with held:  # what a finalizer the cycle runs may do
            return collect(*args)

    monkeypatch.setattr(gc, "collect", collect_taking_the_lock)
    outcomes: list[object] = []

    def decode_lone_holding_the_lock() -> None:
        with held:
            lone_holds.set()
            collecting.wait(5)
            outcomes.append(serializer.deserialize(lone_payload, _fqcn(TwinHolder)))

    def decode_tied() -> None:
        try:
            serializer.deserialize(tied, _fqcn(TwinHolder))
        except ValueError as exc:
            outcomes.append(exc)

    lone = threading.Thread(target=decode_lone_holding_the_lock, daemon=True)
    lone.start()
    assert lone_holds.wait(5)
    tie = threading.Thread(target=decode_tied, daemon=True)
    tie.start()
    lone.join(10)
    tie.join(10)

    assert not lone.is_alive() and not tie.is_alive()
    assert outcomes[0] == TwinHolder(twin=Lone(x=1))
    assert "carried by 2 subclasses" in str(outcomes[1])


def test_threads_waiting_for_a_gc_cycle_wake_when_the_lookup_after_it_raises(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The thread that ran the cycle looks the tag's classes up again before it
    marks the cycle done. A ``KeyboardInterrupt`` in that lookup left the cycle
    marked running for good: every thread decoding a tied tag, then or later,
    waited for it forever."""
    import threading

    from modulith import serializers

    twins = [_make_twin(), _make_twin()]
    payload = (
        b'{"twin":{"__modulith_union_type__":"' + _fqcn(twins[0]).encode() + b'","value":{"x":1}}}'
    )
    # Put back at teardown, so a cycle left marked running cannot hang later tests.
    monkeypatch.setattr(serializers, "_collecting", None)
    lookup, collect = serializers._tagged_subclasses, gc.collect
    first: list[int] = []
    calls: dict[int, int] = {}
    collecting, other_looked = threading.Event(), threading.Event()

    def lookup_raising_after_the_cycle(base: type, tag: str) -> list[type]:
        me = threading.get_ident()
        calls[me] = calls.get(me, 0) + 1
        if me != first[0]:
            other_looked.set()
        elif calls[me] == 2:  # the first thread's lookup after its cycle
            raise KeyboardInterrupt
        return lookup(base, tag)

    def collect_once_another_thread_looked(*args: int) -> int:
        if threading.get_ident() == first[0]:
            collecting.set()
            other_looked.wait(5)
        return collect(*args)

    monkeypatch.setattr(serializers, "_tagged_subclasses", lookup_raising_after_the_cycle)
    monkeypatch.setattr(gc, "collect", collect_once_another_thread_looked)
    serializer = JsonEventSerializer(allowed_event_types=[TwinHolder])
    outcomes: dict[str, BaseException] = {}

    def decode(name: str) -> None:
        if name == "first":
            first.append(threading.get_ident())
        try:
            serializer.deserialize(payload, _fqcn(TwinHolder))
        except BaseException as exc:
            outcomes[name] = exc

    cycle = threading.Thread(target=decode, args=("first",), daemon=True)
    cycle.start()
    assert collecting.wait(5)
    waiter = threading.Thread(target=decode, args=("waiter",), daemon=True)
    waiter.start()
    cycle.join(10)
    waiter.join(10)
    later = threading.Thread(target=decode, args=("later",), daemon=True)
    later.start()
    later.join(10)

    assert not cycle.is_alive()
    assert isinstance(outcomes["first"], KeyboardInterrupt)
    assert not waiter.is_alive() and not later.is_alive()
    assert "carried by 2 subclasses" in str(outcomes["waiter"])
    assert "carried by 2 subclasses" in str(outcomes["later"])


def test_a_gc_cycle_marked_running_is_unmarked_when_releasing_the_lock_that_marked_it_raises(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A ``KeyboardInterrupt`` landing as the thread that marked the cycle running
    released the lock, before the block that unmarks it began, left it marked
    running for good: every later decode of a tied tag waited for it forever."""
    import threading

    from modulith import serializers

    twins = [_make_twin(), _make_twin()]
    payload = (
        b'{"twin":{"__modulith_union_type__":"' + _fqcn(twins[0]).encode() + b'","value":{"x":1}}}'
    )
    # Put back at teardown, so a cycle left marked running cannot hang later tests.
    monkeypatch.setattr(serializers, "_collecting", None)
    lock = threading.RLock()
    raised: list[int] = []

    class LockInterruptedOnceTheCycleIsMarked:
        def __enter__(self) -> None:
            lock.acquire()

        def __exit__(self, *exc_info: object) -> None:
            lock.release()
            marked = serializers._collecting
            if not raised and marked is not None and marked[0] == threading.get_ident():
                raised.append(marked[0])
                raise KeyboardInterrupt

    monkeypatch.setattr(serializers, "_tie_lock", LockInterruptedOnceTheCycleIsMarked())
    serializer = JsonEventSerializer(allowed_event_types=[TwinHolder])
    outcomes: dict[str, BaseException] = {}
    first_decoded, later_decoded = threading.Event(), threading.Event()

    def decode(name: str, decoded: threading.Event) -> None:
        try:
            serializer.deserialize(payload, _fqcn(TwinHolder))
        except BaseException as exc:
            outcomes[name] = exc
        decoded.set()
        if name == "first":  # alive, so the later decode runs under another thread ident
            later_decoded.wait(10)

    first = threading.Thread(target=decode, args=("first", first_decoded), daemon=True)
    first.start()
    assert first_decoded.wait(10)
    later = threading.Thread(target=decode, args=("later", later_decoded), daemon=True)
    later.start()
    later.join(5)
    later_decoded.set()
    first.join(10)

    assert raised and isinstance(outcomes["first"], KeyboardInterrupt)
    assert not later.is_alive()
    # Twins an earlier test made may still be alive too.
    assert re.search(r"carried by \d+ subclasses", str(outcomes["later"]))


@dataclass
class FanBase:
    x: int = 0


@dataclass
class FanHolder:
    items: list[FanBase]


def test_forged_unknown_tags_walk_the_subclass_tree_once_per_distinct_tag(
    monkeypatch, caplog
) -> None:
    import modulith.serializers as serializers

    keep = [make_dataclass(f"Fan{i}", [("k", int, 0)], bases=(FanBase,)) for i in range(200)]
    real_hint_tag = serializers._hint_tag
    examined: list[object] = []

    def counting(hint: object) -> str:
        examined.append(hint)
        return real_hint_tag(hint)

    monkeypatch.setattr(serializers, "_hint_tag", counting)
    values = b",".join(
        [b'{"__modulith_union_type__":"nope","value":{"x":1}}'] * 2_000
        + [b'{"__modulith_union_type__":"nope2","value":{"x":1}}'] * 2_000
    )

    with caplog.at_level(logging.ERROR, logger="modulith.serializers"):
        restored = JsonEventSerializer(allowed_event_types=[FanHolder]).deserialize(
            b'{"items":[' + values + b"]}", _fqcn(FanHolder)
        )

    assert len(restored.items) == 4_000
    candidates_examined = [hint for hint in examined if hint is not FanBase]
    assert len(candidates_examined) == len(keep)


def _make_late_subclass() -> type[FanBase]:
    @dataclass
    class Late(FanBase):
        pass

    return Late


def test_unknown_tag_lookup_is_not_remembered_across_deserialize_calls(caplog) -> None:
    serializer = JsonEventSerializer(allowed_event_types=[FanHolder])
    tag = f"{__name__}._make_late_subclass.<locals>.Late"
    payload = b'{"items":[{"__modulith_union_type__":"' + tag.encode() + b'","value":{"x":1}}]}'

    with caplog.at_level(logging.ERROR, logger="modulith.serializers"):
        before = serializer.deserialize(payload, _fqcn(FanHolder))
    late = _make_late_subclass()
    after = serializer.deserialize(payload, _fqcn(FanHolder))

    assert type(before.items[0]) is FanBase
    assert type(after.items[0]) is late


UnionUserId = NewType("UnionUserId", int)
UnionStamp = TypeAliasType("UnionStamp", datetime)


@dataclass(frozen=True)
class UnionPoint:
    x: int
    when: datetime


UnionPointRef = NewType("UnionPointRef", UnionPoint)


@dataclass(frozen=True)
class UnionAliasMembers:
    ref: date | UnionUserId
    dates: str | list[date]
    point: str | UnionPointRef
    at: int | UnionStamp
    keyed: str | dict[str, date]
    fixed: str | tuple[date, ...]


@pytest.mark.parametrize(
    "event",
    [
        UnionAliasMembers(
            ref=UnionUserId(5),
            dates="x",
            point="p",
            at=1,
            keyed="k",
            fixed="f",
        ),
        UnionAliasMembers(
            ref=date(2020, 1, 1),
            dates=[date(2020, 1, 1)],
            point="p",
            at=1,
            keyed="k",
            fixed="f",
        ),
        UnionAliasMembers(
            ref=date(2020, 1, 1),
            dates="x",
            point=UnionPointRef(UnionPoint(1, datetime(2020, 1, 1, tzinfo=UTC))),
            at=datetime(2020, 1, 2, tzinfo=UTC),
            keyed={"a": date(2020, 1, 3)},
            fixed=(date(2020, 1, 4),),
        ),
    ],
)
def test_union_members_that_are_newtypes_aliases_or_generics_round_trip(
    event: UnionAliasMembers,
) -> None:
    serializer = JsonEventSerializer(allowed_event_types=[UnionAliasMembers])

    restored = serializer.deserialize(serializer.serialize(event), _fqcn(UnionAliasMembers))

    assert restored == event
    assert type(restored.ref) is type(event.ref)
    assert type(restored.point) is type(event.point)


def test_union_tag_for_a_newtype_member_is_still_the_members_repr() -> None:
    serializer = JsonEventSerializer(allowed_event_types=[UnionAliasMembers])
    event = UnionAliasMembers(ref=UnionUserId(5), dates="x", point="p", at=1, keyed="k", fixed="f")

    stored = serializer.serialize(event)

    assert b'"ref":{"__modulith_union_type__":"' + __name__.encode() + b'.UnionUserId"' in stored
    assert b'"dates":{"__modulith_union_type__":"builtins.str"' in stored


@dataclass(eq=False)
class FlatUnionNode:
    kids: Sequence[FlatUnionNode | datetime | str | int | None] = ()


@dataclass(eq=False)
class StackedUnionNode:
    kids: Sequence[StackedTop | None] = ()


StackedLow = TypeAliasType("StackedLow", StackedUnionNode | datetime)
StackedMid = TypeAliasType("StackedMid", StackedLow | str)
StackedTop = TypeAliasType("StackedTop", StackedMid | int)


def _frames_needed(call: Callable[[], object]) -> int:
    """The fewest frames above this call's that ``call`` returns what it returns
    now with, the recursion limit bisected."""
    frame: types.FrameType | None = sys._getframe()
    depth = 0
    while frame is not None:
        frame, depth = frame.f_back, depth + 1
    previous = sys.getrecursionlimit()
    want = repr(call())

    def works(frames: int) -> bool:
        try:
            sys.setrecursionlimit(depth + frames)  # 3.11 refuses one below its depth
            got = repr(call())
        except RecursionError:
            return False
        finally:
            sys.setrecursionlimit(previous)
        return got == want

    low, high = 1, 4000  # low fails, high works
    assert works(high)
    while high - low > 1:
        middle = (low + high) // 2
        low, high = (low, middle) if works(middle) else (middle, high)
    return high


@pytest.mark.parametrize("side", ["serialize", "deserialize"])
def test_stacked_union_aliases_take_the_frames_of_their_union_written_out(side: str) -> None:
    """Each alias of a union among a union's members, and an Optional of one, cost a
    frame a nesting level on each side, so the deepest event serialize writes took
    more stack than the frames the docs give, and with three such aliases a consumer
    350 frames down failed it with RecursionError. Each side now reads such an alias
    as its members, a level taking the frames of the same union written out."""
    serializer = JsonEventSerializer(allowed_event_types=[FlatUnionNode, StackedUnionNode])

    def frames(node_type: type[FlatUnionNode] | type[StackedUnionNode]) -> int:
        node: Any = node_type()
        for _ in range(40):
            node = node_type([node, None])
        payload = serializer.serialize(node)
        if side == "serialize":
            return _frames_needed(lambda: serializer.serialize(node))
        return _frames_needed(lambda: serializer.deserialize(payload, _fqcn(node_type)))

    stacked, flat = frames(StackedUnionNode), frames(FlatUnionNode)

    assert stacked <= flat + 3, (stacked, flat)


class _PassedThrough:
    """No dataclass: decode hands it its parsed JSON."""


class _AnyTupleMeta(type):
    def __instancecheck__(cls, obj: object) -> bool:
        return isinstance(obj, tuple)


class _AnyTuple(metaclass=_AnyTupleMeta):
    """Every tuple is an instance."""


PassedOrTuple = TypeAliasType("PassedOrTuple", tuple[_PassedThrough, ...] | _AnyTuple)


@dataclass
class UnionAliasPick:
    aliased: PassedOrTuple | list[int]
    written_out: tuple[_PassedThrough, ...] | _AnyTuple | list[int]


def test_an_alias_of_a_union_among_untagged_union_members_picks_as_its_own_decode() -> None:
    """A row without union tags reads an alias of a union among a union's members as
    the alias's own decode would: no member of the alias both decodes ``[1]`` and
    fits it, so the alias takes its first member's ``(1,)``, which fits the alias,
    before ``list[int]`` is tried. The same members written out in one union give
    ``[1]``. Pins the pick a call per alias made, before aliases read as members."""
    serializer = JsonEventSerializer(allowed_event_types=[UnionAliasPick])

    restored = serializer.deserialize(b'{"aliased":[1],"written_out":[1]}', _fqcn(UnionAliasPick))

    assert restored.aliased == (1,)
    assert restored.written_out == [1]


class _KeyNumber(IntEnum):
    ONE = 1


@dataclass
class _NeedsX:
    x: int


ByNumberOrNeedsX = TypeAliasType("ByNumberOrNeedsX", dict[_KeyNumber, str] | _NeedsX)


@dataclass
class UnionAliasRefusal:
    value: dict[int, str] | ByNumberOrNeedsX


@dataclass
class UnionAliasRefusalWrittenOut:
    value: dict[int, str] | dict[_KeyNumber, str] | _NeedsX


@pytest.mark.parametrize(
    ("event_type", "refusal"),
    [
        (UnionAliasRefusal, "both decode as <_KeyNumber.ONE: 1> under _KeyNumber;"),
        (UnionAliasRefusalWrittenOut, "both decode as <_KeyNumber.ONE: 1> under _KeyNumber;"),
    ],
)
def test_an_alias_of_a_union_among_untagged_union_members_refuses_as_its_members_would(
    event_type: type, refusal: str
) -> None:
    """When no member decodes a row without union tags, the refusal raised is the one
    of the last member that read two keys as one, the same for an alias as for its
    members written out in one union."""
    serializer = JsonEventSerializer(allowed_event_types=[event_type])

    with pytest.raises(ValueError, match=re.escape(f"keys '1' and '01' {refusal}")):
        serializer.deserialize(b'{"value":{"1":"a","01":"b"}}', _fqcn(event_type))


@pytest.mark.skipif(sys.version_info < (3, 12), reason="PEP 695 type statements need 3.12+")
@pytest.mark.parametrize(
    ("alias_source", "annotation", "value", "row"),
    [
        ("type Itself = Itself | None", "Itself", 5, 5),  # an Optional of itself
        ("type Itself = Itself | int", "Sequence[Itself]", ["x"], ["x"]),
        (
            "type Itself = Other | str\ntype Other = Itself | int",
            "Sequence[Itself | None]",
            ["x"],
            ["x"],
        ),
    ],
)
@pytest.mark.timeout(10)
def test_a_union_alias_that_reaches_itself_raises_recursion_error_rather_than_looping(
    alias_source: str, annotation: str, value: object, row: object, monkeypatch
) -> None:
    """An alias of a union that reaches itself with no container in between is read
    by a call, as before, when it comes round again, so a value none of its members
    take raises RecursionError, on either side, rather than looping forever."""
    namespace: dict[str, object] = {
        "dataclass": dataclass,
        "Sequence": Sequence,
        "__name__": __name__,
    }
    source = f"{alias_source}\n@dataclass\nclass SelfReaching:\n    value: {annotation}\n"
    exec(compile(source, "<pep695>", "exec", dont_inherit=True), namespace)  # 3.11 can't parse
    event_type = cast(type, namespace["SelfReaching"])
    monkeypatch.setattr(sys.modules[__name__], "SelfReaching", event_type, raising=False)
    serializer = JsonEventSerializer(allowed_event_types=[event_type])

    with pytest.raises(RecursionError):
        serializer.serialize(event_type(value))
    with pytest.raises(RecursionError):
        serializer.deserialize(json.dumps({"value": row}).encode(), _fqcn(event_type))


# Each alias kind and position below, as a field of one event: an alias of a union
# reaching itself with no container in between, and a recursive alias that is legal.
_REACHES_ITSELF = """
import json
import re
import sys
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Optional, TypedDict

from modulith.serializers import JsonEventSerializer

POSITIONS = {
    "field": ("{a}", "x"),
    "Optional": ("Optional[{a}]", "x"),
    "union": ("{a} | int", "x"),
    "Sequence": ("Sequence[{a}]", ["x"]),
    "list": ("list[{a}]", ["x"]),
    "tuple": ("tuple[{a}, ...]", ["x"]),
    "set": ("set[{a}]", ["x"]),
    "Mapping": ("Mapping[str, {a}]", {"k": "x"}),
    "dict": ("dict[str, {a}]", {"k": "x"}),
    "TypedDict": ("Item", {"x": "x"}),
}
aliases, first = sys.argv[1], sys.argv[2]
source = aliases + "\\nclass Item(TypedDict):\\n    x: " + first + "\\n"
source += "type Tree = Sequence[Tree | None] | Leaf\\n@dataclass\\nclass Leaf:\\n    n: int\\n"
source += "@dataclass\\nclass Grown:\\n    tree: Tree\\n"
for name, (annotation, _) in POSITIONS.items():
    source += f"@dataclass\\nclass In_{name}:\\n    v: {annotation.format(a=first)}\\n"
exec(compile(source, "<pep695>", "exec", dont_inherit=True), globals())
classes = {name: globals()["In_" + name] for name in POSITIONS}
serializer = JsonEventSerializer(allowed_event_types=[Grown, *classes.values()])
grown = Grown([Leaf(1), None, [Leaf(2), [None]]])
assert serializer.deserialize(serializer.serialize(grown), "__main__.Grown") == grown
report = {}
for name, (_, value) in POSITIONS.items():
    row = json.dumps({"v": value}).encode()
    for side, call in (
        ("serialize", lambda: serializer.serialize(classes[name](value))),
        ("deserialize", lambda: serializer.deserialize(row, "__main__.In_" + name)),
    ):
        start = time.monotonic()
        try:
            call()
            got = "no error"
        except RecursionError as exc:
            got = str(exc)
        report[f"{name} {side}"] = (got, time.monotonic() - start)
print(json.dumps(report))
"""


@pytest.mark.skipif(sys.version_info < (3, 12), reason="PEP 695 type statements need 3.12+")
@pytest.mark.parametrize(
    ("aliases", "first"),
    [
        ("type Hole = Hole | None", "Hole"),
        ("type X = Y | None\ntype Y = X | None", "X"),
        ("type X = Y | None\ntype Y = Z | None\ntype Z = X | None", "X"),
        ("type X = X | int", "X"),
    ],
)
def test_an_alias_of_a_union_that_reaches_itself_is_refused_at_once_naming_it(
    aliases: str, first: str
) -> None:
    """An alias of a union that reaches itself with no container in between was read
    again for the same value. Under ``Sequence``, ``Mapping`` or a ``TypedDict``,
    decoding one only ``None`` fits (``type Hole = Hole | None``, or two or three such
    aliases in a ring) went round one loop forever, calling nothing, so no
    ``RecursionError`` ever came and the consumer stopped for good; anywhere else each
    side raised ``RecursionError`` only when the stack ran out, naming nothing. 0.13.2
    raised that too, but passed a value under ``Sequence``, ``Mapping`` or a ``TypedDict``
    through as parsed JSON. Each side now raises ``RecursionError`` naming the alias as
    soon as it comes round again, and a recursive alias with a container between still
    works."""
    names = "|".join(re.findall(r"type (\w+)", aliases))

    done = subprocess.run(
        [sys.executable, "-c", _REACHES_ITSELF, aliases, first],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )

    assert done.returncode == 0, done.stderr
    for case, (error, seconds) in json.loads(done.stdout).items():
        assert re.match(rf"type alias ({names}) reaches itself", error), (case, error)
        assert seconds < 1, (case, seconds)


@dataclass(frozen=True)
class AliasedShape:
    x: int


@dataclass(frozen=True)
class AliasedShapeSub(AliasedShape):
    y: int


IntOrStr = TypeAliasType("IntOrStr", int | str)
IntOrStrAgain = TypeAliasType("IntOrStrAgain", IntOrStr)
IntOrStrOrNone = TypeAliasType("IntOrStrOrNone", int | str | None)
PointOrDates = TypeAliasType("PointOrDates", UnionPoint | list[date])
MaybeShape = TypeAliasType("MaybeShape", AliasedShape | None)


class OptionalAliasItem(TypedDict):
    x: IntOrStr | None


@dataclass(frozen=True)
class OptionalUnionAliases:
    value: IntOrStr | None = None
    again: IntOrStrAgain | None = None
    with_none: IntOrStrOrNone | None = None
    point: PointOrDates | None = None
    shape: MaybeShape | None = None
    items: list[IntOrStr | None] = field(default_factory=list)
    by_key: dict[str, IntOrStr | None] = field(default_factory=dict)
    fixed: tuple[PointOrDates | None, ...] = ()
    item: OptionalAliasItem = field(default_factory=lambda: OptionalAliasItem(x=None))


_OPTIONAL_UNION_ALIASES_695 = """
type IntOrStr = int | str
type IntOrStrAgain = IntOrStr
type IntOrStrOrNone = int | str | None
type PointOrDates = UnionPoint | list[date]
type MaybeShape = AliasedShape | None


class OptionalAliasItem695(TypedDict):
    x: IntOrStr | None


@dataclass(frozen=True)
class OptionalUnionAliases695:
    value: IntOrStr | None = None
    again: IntOrStrAgain | None = None
    with_none: IntOrStrOrNone | None = None
    point: PointOrDates | None = None
    shape: MaybeShape | None = None
    items: list[IntOrStr | None] = field(default_factory=list)
    by_key: dict[str, IntOrStr | None] = field(default_factory=dict)
    fixed: tuple[PointOrDates | None, ...] = ()
    item: OptionalAliasItem695 = field(default_factory=lambda: {"x": None})
"""


@pytest.mark.parametrize(
    "kind",
    [
        "TypeAliasType",
        pytest.param(
            "type statement",
            marks=pytest.mark.skipif(sys.version_info < (3, 12), reason="PEP 695 needs 3.12+"),
        ),
    ],
)
@pytest.mark.parametrize(
    "values",
    [
        {
            "value": 5,
            "again": "s",
            "with_none": 7,
            "point": UnionPoint(1, datetime(2020, 1, 1, tzinfo=UTC)),
            "shape": AliasedShapeSub(1, 2),
            "items": [5, None, "s"],
            "by_key": {"a": "s", "b": None},
            "fixed": ([date(2020, 1, 2)], None),
            "item": {"x": 5},
        },
        {
            "value": "s",
            "again": 5,
            "with_none": "t",
            "point": [date(2020, 1, 3)],
            "item": {"x": "s"},
        },
        {"shape": AliasedShape(3)},
        {},
    ],
)
def test_an_optional_of_an_alias_of_a_union_round_trips(
    kind: str, values: dict[str, Any], monkeypatch
) -> None:
    """``serialize`` writes a value under an Optional of an alias of a union with the
    tag of the union's member that holds it, as it writes the union written out (``int
    | str | None``, ``None`` with the first member's tag), and so did 0.13.2. But
    decode looked for a tag naming the alias itself and raised "union type tag ...
    names no member", in a field, a list, a dict or a tuple, ``None`` included, so
    every such event dead-lettered, and a ``TypedDict`` got the tagged dict. Decode
    now reads the tag among the alias's members, and a row tagged with the alias
    itself still decodes."""
    event_type: type = OptionalUnionAliases
    if kind == "type statement":
        namespace: dict[str, Any] = {**globals(), "__name__": __name__}
        exec(compile(_OPTIONAL_UNION_ALIASES_695, "<pep695>", "exec", dont_inherit=True), namespace)
        event_type = namespace["OptionalUnionAliases695"]
        monkeypatch.setattr(sys.modules[__name__], event_type.__name__, event_type, raising=False)
    serializer = JsonEventSerializer(allowed_event_types=[event_type])
    event = event_type(**values)

    restored = serializer.deserialize(serializer.serialize(event), _fqcn(event_type))
    alias_tagged = serializer.deserialize(
        b'{"value":{"__modulith_union_type__":"IntOrStr",'
        b'"value":{"__modulith_union_type__":"builtins.int","value":5}}}',
        _fqcn(event_type),
    )

    assert restored == event
    assert repr(restored) == repr(event)  # each value of its own class
    assert alias_tagged == event_type(value=5)


class UnionMemberItem(TypedDict):
    a: int


TypedDictOrInt = TypeAliasType("TypedDictOrInt", UnionMemberItem | int)


class TaggedUnionItems(TypedDict, total=False):
    shape_first: AliasedShape | UnionMemberItem
    typed_dict_first: UnionMemberItem | int
    aliased: TypedDictOrInt | None
    items: list[UnionMemberItem | int]


@dataclass(frozen=True)
class TypedDictUnionMembers:
    item: TaggedUnionItems
    shapes: Sequence[UnionMemberItem | AliasedShape] = field(default_factory=list)


@pytest.mark.parametrize(
    ("item", "shapes"),
    [
        ({"shape_first": AliasedShape(1)}, []),
        ({"shape_first": AliasedShapeSub(1, 2)}, []),
        ({"aliased": {"a": 2}, "typed_dict_first": {"a": 1}}, []),
        ({"aliased": 6, "typed_dict_first": 5}, []),
        ({"aliased": None, "items": [{"a": 1}, 5]}, []),
        ({}, [AliasedShapeSub(1, 2)]),
    ],
)
def test_a_tagged_union_value_under_a_typeddict_decodes_as_the_member_its_tag_names(
    item: dict[str, Any], shapes: list[AliasedShape]
) -> None:
    """Decode hands a ``TypedDict`` item over unchanged when its parsed JSON already
    fits the item's annotation, and any dict fitted a ``TypedDict``, a tagged union
    value too. So where the union holds a ``TypedDict`` member the listener got the
    tagged dict, for a dataclass member's value (``Shape | Item``), the
    ``TypedDict``'s own and an ``int`` alike, in a list and under an alias too, and a
    ``Sequence`` holding such a union did the same for a dataclass subclass's tagged
    value. 0.13.2 wrote the same bytes and handed every ``TypedDict`` item over as
    parsed JSON. A tagged dict now fits no ``TypedDict``, so each value decodes as the
    member its tag names."""
    serializer = JsonEventSerializer(allowed_event_types=[TypedDictUnionMembers])
    event = TypedDictUnionMembers(cast(TaggedUnionItems, item), shapes)

    restored = serializer.deserialize(serializer.serialize(event), _fqcn(TypedDictUnionMembers))

    assert restored == event
    assert repr(restored) == repr(event)  # each value of its own class


@dataclass
class ShapeBase:
    x: int


@dataclass
class ShapeSub(ShapeBase):
    y: int


class InitOnlyAnnotated:
    def __init__(self, shape: ShapeBase, when: datetime | str) -> None:
        self.shape = shape
        self.when = when

    def __eq__(self, other: object) -> bool:
        return isinstance(other, InitOnlyAnnotated) and vars(self) == vars(other)


class ClassOnlyAnnotated:
    shape: ShapeBase

    def __init__(self, shape):  # type: ignore[no-untyped-def]
        self.shape = shape

    def __eq__(self, other: object) -> bool:
        return isinstance(other, ClassOnlyAnnotated) and vars(self) == vars(other)


@pytest.mark.parametrize(
    "event",
    [
        InitOnlyAnnotated(ShapeSub(x=1, y=2), datetime(2020, 1, 1, tzinfo=UTC)),
        InitOnlyAnnotated(ShapeBase(x=1), "text"),
        ClassOnlyAnnotated(ShapeSub(x=1, y=2)),
    ],
)
def test_non_dataclass_event_is_encoded_and_decoded_from_the_same_hints(event: Any) -> None:
    serializer = JsonEventSerializer(allowed_event_types=[type(event)])

    restored = serializer.deserialize(serializer.serialize(event), _fqcn(type(event)))

    assert restored == event
    assert type(restored.shape) is type(event.shape)


_DATETIME = datetime


class _PassesForDatetime(type):
    def __instancecheck__(cls, instance: object) -> bool:
        return isinstance(instance, _DATETIME)

    def __subclasscheck__(cls, subclass: type) -> bool:
        return issubclass(subclass, _DATETIME)


class FrozenDatetime(datetime, metaclass=_PassesForDatetime):
    """What ``freezegun.freeze_time`` puts in the place of ``datetime`` in every module."""


@dataclass(frozen=True)
class Stamped:
    at: datetime


def test_an_event_first_stored_while_a_test_froze_the_time(monkeypatch: pytest.MonkeyPatch) -> None:
    """The annotation then names freezegun's class. The field stays a datetime, also in
    the tests that come after, which reuse what was read from the annotation."""
    serializer = JsonEventSerializer(allowed_event_types=[Stamped])
    event = Stamped(datetime(2026, 1, 1, tzinfo=UTC))
    with monkeypatch.context() as frozen:
        frozen.setitem(globals(), "datetime", FrozenDatetime)
        stored = serializer.serialize(event)

    assert serializer.deserialize(stored, _fqcn(Stamped)) == event


@dataclass(frozen=True)
class StampedOrNamed:
    at: datetime | str


def test_a_union_tag_written_while_a_test_froze_the_time_names_datetime(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A process that never froze the time reads the row too."""
    event = StampedOrNamed(datetime(2026, 1, 1, tzinfo=UTC))
    monkeypatch.setitem(globals(), "datetime", FrozenDatetime)

    stored = JsonEventSerializer().serialize(event)

    assert json.loads(stored)["at"]["__modulith_union_type__"] == "datetime.datetime"


@dataclass(frozen=True)
class IntHolder:
    count: int


@pytest.mark.parametrize("raw", [b'{"count":NaN}', b'{"count":Infinity}', b'{"count":-Infinity}'])
def test_non_finite_json_float_is_rejected_for_int_field(raw: bytes) -> None:
    serializer = JsonEventSerializer(allowed_event_types=[IntHolder])
    with pytest.raises(ValueError, match="cannot decode"):
        serializer.deserialize(raw, _fqcn(IntHolder))


@dataclass(frozen=True)
class ColorOrList:
    value: Priority | list[Any]


def test_enum_and_literal_union_decode_does_not_repr_nested_containers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Enum/Literal members in a union must short-circuit non-matching
    container types in O(1) without calling repr() on nested lists."""
    serializer = JsonEventSerializer(allowed_event_types=[ColorOrList])
    payload = b'{"value":[' + b",".join([b"1"] * 500) + b"]}"
    restored = serializer.deserialize(payload, _fqcn(ColorOrList))
    assert len(restored.value) == 500
