"""Exercise the documented pre-deployment check against a real SQLite file."""

from __future__ import annotations

import runpy
import sqlite3
import sys
from contextlib import closing
from pathlib import Path

import pytest


@pytest.mark.parametrize("case", ["valid", "malformed", "constructor_exit"])
def test_stored_event_check_includes_dead_letters(
    make_fake_app, tmp_path, monkeypatch, capsys, case
):
    pytest.importorskip("aiosqlite")
    pytest.importorskip("sqlalchemy")
    guide = Path(__file__).resolve().parents[1] / "MIGRATION_GUIDE.md"
    source = guide.read_text(encoding="utf-8").split("# check_stored_events.py\n", 1)[1]
    script = tmp_path / "check_stored_events.py"
    script.write_text(source.split("\n```", 1)[0], encoding="utf-8")
    make_fake_app(
        {
            "contracts": """
                from dataclasses import dataclass
                from uuid import UUID

                @dataclass(frozen=True)
                class Placed:
                    order: UUID

                    def __post_init__(self):
                        if self.order.int == 0:
                            raise SystemExit(0)
            """
        }
    )
    path = tmp_path / "events.db"
    valid = b'{"order":"00000000-0000-0000-0000-000000000001"}'
    payload = {
        "valid": valid,
        "malformed": b'{"order":"nope"}',
        "constructor_exit": b'{"order":"00000000-0000-0000-0000-000000000000"}',
    }
    with closing(sqlite3.connect(path)) as db, db:
        db.execute(
            "CREATE TABLE event_publications "
            "(id, event_type, payload, completed_at, is_dead_lettered)"
        )
        db.executemany(
            "INSERT INTO event_publications VALUES (?, 'fakeapp.contracts.Placed', ?, ?, ?)",
            [("dead", payload[case], None, 1), ("done", payload["malformed"], 1, 0)],
        )

    monkeypatch.setattr(sys, "argv", [str(script), f"sqlite+aiosqlite:///{path}"])
    monkeypatch.setattr(sys, "path", sys.path.copy())
    with pytest.raises(SystemExit) as result:
        runpy.run_path(str(script), run_name="__main__")
    output = capsys.readouterr().out
    unreadable = case != "valid"
    assert result.value.code == int(unreadable)
    assert f"1 waiting, {int(unreadable)} cannot be read" in output
    assert ("CANNOT READ dead" in output) == unreadable
