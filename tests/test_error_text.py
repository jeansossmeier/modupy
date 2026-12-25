"""How an exception becomes a log line, a stored ``last_error`` and a CLI error."""

from __future__ import annotations

import sqlite3

import pytest

from modulith._error_text import error_text, storable_text, store_failure


class _BrokenStrError(Exception):
    def __str__(self) -> str:
        raise RuntimeError("no text")


def test_error_text_names_the_exception_type() -> None:
    assert error_text(KeyError("sku")) == "KeyError: 'sku'"
    assert error_text(AssertionError()) == "AssertionError"
    assert error_text(_BrokenStrError()).startswith("_BrokenStrError: ")


@pytest.mark.parametrize(
    ("text", "stored"),
    [
        ("plain é 漢 🎉", "plain é 漢 🎉"),
        ("bad\x00sku", "bad\\x00sku"),
        ("bad\ud800sku", "bad\\ud800sku"),
        ("x" * 600, "x" * 500),
        ("\ud800" * 500, ("\\ud800" * 500)[:500]),
    ],
)
def test_storable_text_is_short_and_encodable(text: str, stored: str) -> None:
    result = storable_text(text)

    assert result == stored
    assert "\x00" not in result
    result.encode("utf-8")


def test_store_failure_is_one_line_for_store_and_network_errors_only() -> None:
    class Broker:
        store_location = "/state/broker.db"

    broken = sqlite3.DatabaseError("file is not a database\nsecond line")

    assert store_failure("shm", Broker(), broken) == (
        "cannot use the shm broker at /state/broker.db: DatabaseError: file is not a database"
    )
    assert store_failure("redis-streams", object(), ConnectionRefusedError("refused")) == (
        "cannot use the redis-streams broker: ConnectionRefusedError: refused"
    )
    assert store_failure("shm", Broker(), KeyError("sku")) is None
