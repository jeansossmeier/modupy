"""Read the bytes from an earlier release with the next release's event class."""

from __future__ import annotations

import json
import sys
from dataclasses import make_dataclass
from datetime import date
from enum import Enum, IntEnum
from pathlib import Path
from typing import Any, Literal

import pytest

from modulith import serializers
from modulith._schemas import EventClass, EventClasses, compare, event_fields
from modulith.serializers import JsonEventSerializer

EVENT = f"{__name__}.Published"
CODEC = JsonEventSerializer(allowed_event_types=[EVENT])


def _release(monkeypatch: pytest.MonkeyPatch, hint: Any) -> type:
    cls = make_dataclass("Published", [("field", hint)], frozen=True)
    cls.__module__ = __name__
    monkeypatch.setattr(sys.modules[__name__], cls.__name__, cls, raising=False)
    return cls


def _changes(before: type, after: type) -> list[str]:
    recorded = json.loads(json.dumps({EVENT: event_fields(before)}))
    events = EventClasses({EVENT: EventClass(after, __file__)})
    return [change.message for change in compare(recorded, events) if change.breaking]


def _code(**members: Any) -> Any:
    """Each release publishes the same qualified enum name in its union."""
    return Enum("Code", members)


def _mapping(key: Any) -> Any:
    return dict[key, int]


class Mixed(Enum):
    ZERO = 0
    TEXT = "1"
    NUMBER = 1


def test_ambiguous_stored_key_keeps_the_released_meaning_and_warns_once(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setattr(serializers, "_warned", set())
    cls = _release(monkeypatch, dict[Mixed, int])
    # Both 0.13.2's NUMBER and 9c43d9e's TEXT produced these exact bytes.
    row = b'{"field":{"1":7}}'
    assert CODEC.serialize(cls({Mixed.NUMBER: 7})) == row
    with pytest.raises(TypeError, match="would be read as"):
        CODEC.serialize(cls({Mixed.TEXT: 7}))
    assert not caplog.messages

    for _ in range(2):
        assert CODEC.deserialize(row, EVENT).field == {Mixed.NUMBER: 7}
    assert len(caplog.messages) == 1
    assert "ambiguous" in caplog.messages[0]
    assert "Mixed.NUMBER" in caplog.messages[0]
    assert "'1'" in caplog.messages[0]


def test_verify_flags_ambiguous_old_keys_only_until_refresh(
    make_fake_app, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from typer.testing import CliRunner

    from modulith.cli import app

    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app(
        {
            "orders": "",
            "contracts": """\
from dataclasses import dataclass
from enum import Enum
from modulith import event

class Code(Enum):
    ZERO = 0
    TEXT = "1"
    NUMBER = 1

@event
@dataclass(frozen=True)
class Prices:
    amounts: dict[Code, int]
""",
        }
    )
    fields = {
        "amounts": {"type": "dict"},
        "amounts{key}": {"type": "enum", "values": ["1", 0, 1]},
        "amounts{}": {"type": "int"},
    }
    old = {"version": 2, "events": {"fakeapp.contracts.Prices": fields}}
    (tmp_path / ".modulith-event-schemas.json").write_text(json.dumps(old), encoding="utf-8")
    runner = CliRunner()
    result = runner.invoke(app, ["verify"])
    assert result.exit_code == 0, result.output
    assert "ambiguous" in result.stdout and "amounts{key}" in result.stdout
    migrated = runner.invoke(app, ["events", "--migrate-schemas"])
    assert migrated.exit_code == 0, migrated.output
    assert "ambiguous" in migrated.output and "amounts{key}" in migrated.output
    result = runner.invoke(app, ["verify"])
    assert result.exit_code == 0, result.output
    assert "event-schema" not in result.stdout


class Padded(Enum):
    KEY = "001"


@pytest.mark.parametrize(("other", "key"), [(str, "001"), (Padded, Padded.KEY)])
def test_reordering_an_enum_changes_which_union_member_reads_padded_keys(
    monkeypatch: pytest.MonkeyPatch, other: type, key: Any
) -> None:
    old = _code(TEXT="other", NUMBER=1)
    before = _release(monkeypatch, _mapping(old | other))
    single = CODEC.serialize(before({key: 4}))
    pair = CODEC.serialize(before({key: 4, old.NUMBER: 9}))
    assert CODEC.deserialize(pair, EVENT).field == {key: 4, old.NUMBER: 9}

    new = _code(NUMBER=1, TEXT="other")
    after = _release(monkeypatch, _mapping(new | other))
    assert CODEC.deserialize(single, EVENT).field == {new.NUMBER: 4}
    with pytest.raises(ValueError, match="both decode as"):
        CODEC.deserialize(pair, EVENT)
    assert any("field{key}" in message for message in _changes(before, after))
    assert _changes(after, before)


@pytest.mark.parametrize("value", ["001", 1])
@pytest.mark.parametrize(("other", "key"), [(str, "001"), (Padded, Padded.KEY)])
def test_earlier_enum_gains_a_key_previously_read_by_another_member(
    monkeypatch: pytest.MonkeyPatch, value: str | int, other: type, key: Any
) -> None:
    old = _code(ZERO=0)
    before = _release(monkeypatch, _mapping(old | other))
    row = CODEC.serialize(before({key: 7}))
    new = _code(ZERO=0, EXTRA=value)
    after = _release(monkeypatch, _mapping(new | other))
    assert CODEC.deserialize(row, EVENT).field == {new.EXTRA: 7}
    assert _changes(before, after)


def test_an_earlier_string_reader_masks_numeric_enum_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    before = _release(monkeypatch, _mapping(str | _code(TEXT="other", NUMBER=1)))
    row = CODEC.serialize(before({"001": 7}))
    after = _release(monkeypatch, _mapping(str | _code(NUMBER=1, TEXT="other")))
    assert CODEC.deserialize(row, EVENT).field == {"001": 7}
    assert event_fields(before) == event_fields(after)


@pytest.mark.parametrize(
    ("rich", "native", "key"),
    [
        (date(2025, 1, 1), "2025-01-01", False),
        (date(2025, 1, 1), "2025-01-01", True),
        ((1, 2), [1, 2], False),
        ([date(2025, 1, 1)], ["2025-01-01"], False),
    ],
)
def test_new_native_member_takes_over_the_same_json(
    monkeypatch: pytest.MonkeyPatch, rich: Any, native: Any, key: bool
) -> None:
    old = _code(ORIGINAL=rich)
    before = _release(monkeypatch, _mapping(old) if key else old)
    row = CODEC.serialize(before({old.ORIGINAL: 7} if key else old.ORIGINAL))
    new = _code(ORIGINAL=rich, NATIVE=native)
    after = _release(monkeypatch, _mapping(new) if key else new)
    arrived = CODEC.deserialize(row, EVENT).field
    assert (next(iter(arrived)) if key else arrived) is new.NATIVE
    assert any("enum member" in message for message in _changes(before, after))
    assert _changes(after, before)


def test_a_rich_key_can_displace_a_native_key_when_the_first_member_is_numeric(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    old = _code(ZERO=0, TEXT="2025-01-01")
    before = _release(monkeypatch, _mapping(old))
    row = CODEC.serialize(before({old.TEXT: 7}))
    new = _code(ZERO=0, DATE=date(2025, 1, 1), TEXT="2025-01-01")
    after = _release(monkeypatch, _mapping(new))
    assert CODEC.deserialize(row, EVENT).field == {new.DATE: 7}
    assert _changes(before, after)


def test_recording_rich_objects_does_not_require_calling_the_enum(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    data = {"z": date(2025, 1, 1), "a": 1}

    class Object(Enum):
        DATA = data

        @classmethod
        def _missing_(cls, value: object) -> None:
            raise AssertionError("verification must not invoke application lookup hooks")

    fields = event_fields(_release(monkeypatch, Object))
    assert fields["field"]["values"] == [{"a": 1, "z": "2025-01-01"}]


def test_renaming_a_rich_member_or_adding_a_shadowed_member_is_safe(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    old = _code(PAIR=(1, 2), TEXT="2025-01-01")
    new = _code(DATE=date(2025, 1, 1), TEXT="2025-01-01", RENAMED=(1, 2))
    before = _release(monkeypatch, old)
    after = _release(monkeypatch, new)
    assert not _changes(before, after)


class First(Enum):
    X = "x"


class Second(Enum):
    Y = "x"
    OTHER = "y"


class One(IntEnum):
    X = 1


class AnotherOne(IntEnum):
    Y = 1


@pytest.mark.parametrize(
    ("hint", "first", "second"),
    [
        (First | Second, First.X, Second.Y),
        (Literal[First.X, Second.Y], First.X, Second.Y),
        (One | AnotherOne, One.X, AnotherOne.Y),
        (Literal[One.X, AnotherOne.Y], One.X, AnotherOne.Y),
    ],
)
def test_the_writer_refuses_a_key_that_would_change_enum_class(
    monkeypatch: pytest.MonkeyPatch, hint: Any, first: Enum, second: Enum
) -> None:
    cls = _release(monkeypatch, _mapping(hint))
    row = CODEC.serialize(cls({first: 7}))
    assert next(iter(CODEC.deserialize(row, EVENT).field)) is first
    with pytest.raises(TypeError, match=r"dict key.*would be read as"):
        CODEC.serialize(cls({second: 7}))
