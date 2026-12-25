"""``--json``: stdout holds one document, whatever else the command has to say."""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
from collections.abc import Callable
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner, Result

from modulith.cli import app

runner = CliRunner()

_CROSSING = "from fakeapp.billing._secret import x\n"


@pytest.fixture
def project(make_fake_app: Callable[..., str], tmp_path: Path) -> Callable[..., None]:
    def _make(modules: dict[str, str], toml: str = "") -> None:
        make_fake_app(modules, extra_files={"billing/_secret.py": "x = 1\n"})
        (tmp_path / "pyproject.toml").write_text(
            f'[tool.modulith]\npackage = "fakeapp"\n{toml}', encoding="utf-8"
        )

    return _make


def _document(result: Result) -> dict[str, Any]:
    document = json.loads(result.stdout)
    assert isinstance(document, dict)
    return document


def test_verify_reports_a_clean_application(project: Callable[..., None]) -> None:
    project({"orders": "", "billing": ""})

    result = runner.invoke(app, ["verify", "--json"])

    assert result.exit_code == 0, result.output
    assert _document(result) == {
        "status": "ok",
        "modules": 2,
        "files": 3,
        "not_checked": [],
        "errors": 0,
        "warnings": 0,
        "baselined": 0,
        "violations": [],
    }


def test_verify_reports_each_violation_where_a_script_can_annotate_it(
    project: Callable[..., None],
) -> None:
    project({"orders": "import os\n" + _CROSSING, "billing": ""})

    result = runner.invoke(app, ["verify", "--json"])

    assert result.exit_code == 1
    document = _document(result)
    assert (document["status"], document["errors"]) == ("error", 1)
    (violation,) = document["violations"]
    assert violation.pop("message")
    assert violation == {
        "rule": "no-internal-imports",
        "severity": "error",
        "module": "orders",
        "file": "fakeapp/orders/__init__.py",
        "line": 2,
    }


@pytest.mark.parametrize("command", ["verify", "doctor", "info"])
def test_notes_and_what_the_application_prints_stay_off_stdout(
    project: Callable[..., None], tmp_path: Path, command: str
) -> None:
    source = (
        "import importlib\nprint('hello')\nNAME = 'x'\ndef f(): importlib.import_module(NAME)\n"
    )
    project({"orders": source, "billing": ""})
    env = {k: v for k, v in os.environ.items() if not k.startswith("MODULITH_")}

    result = subprocess.run(
        [sys.executable, "-m", "modulith", command, "--json"],
        cwd=tmp_path,
        env={**env, "MODULITH_BROKR": "shm"},
        capture_output=True,
        text=True,
        timeout=60,
    )

    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout)
    assert "hello" in result.stderr
    assert "MODULITH_BROKR" in (result.stdout if command == "doctor" else result.stderr)


def test_verify_says_which_files_it_did_not_read(project: Callable[..., None]) -> None:
    project({"orders": "", "billing": ""})
    Path("fakeapp/orders/api.py").write_text("def broken(:\n", encoding="utf-8")

    document = _document(runner.invoke(app, ["verify", "--json"]))

    assert document["not_checked"] == ["fakeapp/orders/api.py"]


def test_verify_counts_what_the_baseline_accepts(project: Callable[..., None]) -> None:
    project({"orders": _CROSSING, "billing": ""})

    recorded = runner.invoke(app, ["verify", "--update-baseline", "--json"])
    checked = runner.invoke(app, ["verify", "--mode=ratchet", "--json"])

    assert (recorded.exit_code, checked.exit_code) == (0, 0)
    assert "baseline updated: 1 violation(s)" in recorded.stderr
    for document in (_document(recorded), _document(checked)):
        assert document["status"] == "ok"
        assert (document["baselined"], document["violations"]) == (1, [])


def test_info_lists_modules_settings_plugins_and_brokers(project: Callable[..., None]) -> None:
    project(
        {"orders": "", "billing": ""},
        'outbox = "sqlite"\noutbox_url = "sqlite+aiosqlite:///o.db"\nbroker = "shm"\n',
    )

    result = runner.invoke(app, ["info", "--json"])

    assert result.exit_code == 0, result.output
    document = _document(result)
    assert document["package"] == "fakeapp"
    assert document["modules"] == [
        {"name": "billing", "package": "fakeapp.billing", "manifest": False},
        {"name": "orders", "package": "fakeapp.orders", "manifest": False},
    ]
    assert document["configuration"] == {
        "outbox": "sqlite",
        "broker": "shm",
        "topology": "single",
        "observability": None,
        "production": False,
    }
    assert "modulith.builtin.discovery" in document["plugins"]
    assert document["brokers"] == ["shm"]


def test_a_broker_nothing_answers_to_is_marked_in_info(project: Callable[..., None]) -> None:
    project({"orders": ""}, 'broker = "redis"\n')

    result = runner.invoke(app, ["info"])

    (line,) = [line for line in result.stdout.splitlines() if line.startswith("    broker:")]
    assert "redis" in line
    assert "no adapter is registered" in line
    assert "Did you mean 'redis-streams'?" in line


def test_info_says_what_an_unset_setting_means(project: Callable[..., None]) -> None:
    project({"orders": ""})

    lines = runner.invoke(app, ["info"]).stdout.splitlines()

    assert "    observability: auto" in lines
    assert "  brokers: (none needed: events stay in this process)" in lines


@pytest.fixture
def dead_delivery(project: Callable[..., None], tmp_path: Path) -> str:
    """The id of a delivery the database broker gave up on."""
    from modulith.adapters.db_broker import DatabaseBroker

    url = f"sqlite+aiosqlite:///{(tmp_path / 'broker.db').as_posix()}"
    project({"orders": ""}, f'broker = "database"\n[tool.modulith.broker_options]\nurl = "{url}"\n')

    async def seed() -> str:
        broker = DatabaseBroker(url=url)
        try:
            await broker.subscribe(["t.Order"], "modulith-orders")
            await broker.publish("t.Order", b"{}", {"event_type": "t.Order"})
            (row,) = await broker.claim_batch("modulith-orders", batch_size=5, consumer_name="c")
            await broker.fail(row["id"], "boom:\nraised", consumer_name="c", max_attempts=1)
            return str(row["id"])
        finally:
            await broker.close()

    return asyncio.run(seed())


def test_broker_dead_letter_lists_each_delivery(dead_delivery: str) -> None:
    result = runner.invoke(app, ["broker", "dead-letter", "--list", "--json"])

    assert result.exit_code == 0, result.output
    (entry,) = _document(result)["dead_letters"]
    assert datetime.fromisoformat(entry.pop("created_at")).tzinfo is not None
    assert entry == {
        "id": dead_delivery,
        "event_type": "t.Order",
        "target": "t.Order",
        "consumer_group": "modulith-orders",
        "attempts": 1,
        "last_error": "boom:\nraised",
    }


def test_broker_dead_letter_counts_what_it_resubmitted(dead_delivery: str) -> None:
    result = runner.invoke(app, ["broker", "dead-letter", "--retry-all", "--json"])

    assert result.exit_code == 0, result.output
    assert _document(result) == {"resubmitted": 1}
