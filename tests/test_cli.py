"""Tests for the modulith CLI (typer-based).

The CLI is a thin orchestration layer over already-tested subsystems:
bootstrap (runtime), the boundary verifier, the docs generator, and the
outbox maintenance API. These tests verify the CLI *wiring and contracts* —
exit codes, argument parsing, output shape, and that each command drives the
right subsystem — using typer's ``CliRunner``. The subsystems' own behavior
is covered exhaustively in their dedicated test modules.

``modulith dev``/``run`` are verified by mocking ``os.execvp`` (they replace
the process in production). ``verify`` is exercised against fake apps with and
without real boundary violations, including ratchet/baseline flows. The outbox
commands run against a stub store, with one full end-to-end dispatch to prove
``retry`` actually delivers.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import re
import select
import shlex
import signal
import socket
import sqlite3
import subprocess
import sys
import threading
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import alembic.config
import click
import pytest
import typer
from rich.text import Text
from typer.testing import CliRunner

from modulith import EventPublication, Violation, hookimpl
from modulith.builtin import outbox
from modulith.cli import _parse_duration, app
from modulith.serializers import JsonEventSerializer

from conftest import (
    _disposable_mysql_database,
    _disposable_postgres_database,
    _free_port,
    replace_current_event_loop,
)

runner = CliRunner()

REPO_ROOT = Path(__file__).resolve().parent.parent


# ---------------------------------------------------------------------------
# Test doubles
# ---------------------------------------------------------------------------


class StubStore:
    """In-memory PublicationStore for CLI outbox tests.

    Mirrors the five-method protocol plus the two duck-typed maintenance
    capabilities (``count_completed``, ``purge_completed``) the outbox plugin
    probes for. State is a dict keyed by publication id so completion and
    deletion are observable by assertions.
    """

    def __init__(self) -> None:
        self.pubs: dict[UUID, EventPublication] = {}
        self.purged = 0

    async def save(self, publication: EventPublication) -> None:
        self.pubs[publication.id] = publication

    async def mark_complete(self, publication_id: UUID) -> None:
        pub = self.pubs.get(publication_id)
        if pub is not None and pub.completed_at is None:
            pub.completed_at = datetime.now(UTC)

    async def find_incomplete(self, older_than: timedelta) -> list[EventPublication]:
        cutoff = datetime.now(UTC) - older_than
        return [
            p
            for p in self.pubs.values()
            if p.completed_at is None and (p.published_at is None or p.published_at <= cutoff)
        ]

    async def archive(self, publication_id: UUID) -> None:
        self.pubs.pop(publication_id, None)

    async def delete(self, publication_id: UUID) -> None:
        self.pubs.pop(publication_id, None)

    async def count_completed(self) -> int:
        return sum(1 for p in self.pubs.values() if p.completed_at is not None)

    async def purge_completed(self, older_than: timedelta) -> int:
        return self.purged


@pytest.fixture(autouse=True)
def _reset_outbox_state(monkeypatch):
    """Keep outbox + runtime state isolated per test.

    ``make_fake_app`` resets the runtime singleton, but not the outbox
    plugin's module globals — and tests that do NOT use ``make_fake_app``
    (e.g. the ``dev`` tests, whose startup verify pass bootstraps the
    runtime) would otherwise leak a bootstrapped singleton into later
    tests, breaking their ``configure()`` calls.

    The outbox CLI commands call ``asyncio.run()``, which leaves the thread
    with no current event loop. In production each command is its own
    process, so that is harmless — but under pytest it pollutes the shared
    process, breaking later (sync) tests that rely on the implicit current
    loop via ``asyncio.get_event_loop()``. Re-establish a fresh loop on
    teardown so this module's tests stay self-contained.
    """
    from modulith.runtime import _runtime

    outbox._reset_for_testing()
    monkeypatch.setattr("modulith.cli._exit_if_port_in_use", lambda *_: None)
    yield
    outbox._reset_for_testing()
    _runtime._reset_for_testing()
    replace_current_event_loop()
    # dev() and run() set these directly on os.environ (not via monkeypatch —
    # they must survive an os.execvp that replaces the process), so they need
    # their own explicit cleanup or they leak into every later test in this
    # process.
    os.environ.pop("MODULITH_DEV_WARN_ONLY", None)
    os.environ.pop("MODULITH_TOPOLOGY", None)


# ---------------------------------------------------------------------------
# modulith info
# ---------------------------------------------------------------------------


def test_info_reports_package_modules_config_and_plugins(make_fake_app, monkeypatch):
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app({"orders": "", "inventory": ""})

    result = runner.invoke(app, ["info"])

    assert result.exit_code == 0, result.output
    out = result.output
    assert "fakeapp" in out
    assert "orders" in out
    assert "inventory" in out
    # Config surface.
    assert "memory" in out  # default outbox + broker
    assert "single" in out  # default topology
    # At least one built-in plugin is listed.
    assert "modulith.builtin.verifier" in out


# ---------------------------------------------------------------------------
# modulith dev / run
# ---------------------------------------------------------------------------


def test_dev_invokes_uvicorn_with_reload(monkeypatch):
    captured: dict[str, object] = {}

    def fake_execvp(file: str, args: list[str]) -> None:
        captured["file"] = file
        captured["args"] = args

    monkeypatch.setattr(os, "execvp", fake_execvp)

    result = runner.invoke(app, ["dev", "myapp:app", "--port", "9001"])

    assert result.exit_code == 0, result.output
    assert captured["file"] == "uvicorn"
    args = captured["args"]
    assert "myapp:app" in args
    assert "--reload" in args
    assert "9001" in args


def test_run_invokes_uvicorn_without_reload(monkeypatch):
    captured: dict[str, object] = {}

    monkeypatch.setenv("MODULITH_DEV_WARN_ONLY", "1")

    def fake_execvp(file: str, args: list[str]) -> None:
        captured["file"] = file
        captured["args"] = args

    monkeypatch.setattr(os, "execvp", fake_execvp)

    result = runner.invoke(app, ["run", "myapp:app"])

    assert result.exit_code == 0, result.output
    assert captured["file"] == "uvicorn"
    assert "--reload" not in captured["args"]
    assert "MODULITH_DEV_WARN_ONLY" not in os.environ


# ---------------------------------------------------------------------------
# --log-level
# ---------------------------------------------------------------------------


def test_run_configures_the_root_logger_and_tells_uvicorn(monkeypatch):
    """README's two remedies both say "enable INFO logging" — this is the
    mechanism that makes them possible. Without it the root logger has no
    handler, ``logging.lastResort`` drops everything under WARNING, and every
    INFO diagnostic modulith emits is unreachable from any CLI flag."""
    argv: list[str] = []
    monkeypatch.setattr(os, "execvp", lambda file, args: argv.extend(args))
    logging.getLogger().setLevel(logging.CRITICAL)

    result = runner.invoke(app, ["run", "myapp:app", "--log-level", "debug"])

    assert result.exit_code == 0, result.output
    assert logging.getLogger().level == logging.DEBUG
    assert argv[argv.index("--log-level") + 1] == "debug"


def test_dev_accepts_a_log_level_in_any_case(monkeypatch):
    argv: list[str] = []
    monkeypatch.setattr(os, "execvp", lambda file, args: argv.extend(args))

    result = runner.invoke(app, ["dev", "myapp:app", "--log-level", "WARNING"])

    assert result.exit_code == 0, result.output
    assert logging.getLogger().level == logging.WARNING
    assert argv[argv.index("--log-level") + 1] == "warning"


def test_unknown_log_level_exits_one_instead_of_defaulting(monkeypatch):
    """Silently keeping the previous level on a typo is the exact failure the
    flag exists to end, so an unrecognized name is a user error."""
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))

    result = runner.invoke(app, ["run", "myapp:app", "--log-level", "verbose"])

    assert result.exit_code == 1
    assert "verbose" in result.stderr
    assert "critical" in result.stderr


def test_processes_topology_forwards_the_log_level_to_workers(make_fake_app, monkeypatch):
    """A worker is its own process with its own logging config, so the flag has
    to cross the process boundary or it only quiets the supervisor."""
    make_fake_app({"orders": ""})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_BROKER", "testbroker")
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))
    captured: dict[str, object] = {}

    async def fake_run_supervised(specs, host, port, **kwargs):
        captured["specs"] = specs

    monkeypatch.setattr("modulith.supervisor.run_supervised", fake_run_supervised)

    result = runner.invoke(
        app, ["run", "fakeapp:app", "--topology", "processes", "--log-level", "warning"]
    )

    assert result.exit_code == 0, result.output
    specs = captured["specs"]
    assert [s.env["UVICORN_LOG_LEVEL"] for s in specs] == ["warning"]


def test_processes_topology_forwards_the_project_root_to_workers(
    make_fake_app, tmp_path, monkeypatch
):
    """A worker is `python -m uvicorn`, so its sys.path starts at the inherited
    working directory. Run from a subdirectory of the project, the parent still
    finds the application package (it walks up to pyproject.toml) while every
    worker dies importing it — a restart loop behind a proxy that stays up."""
    make_fake_app({"orders": ""})
    (tmp_path / "pyproject.toml").write_text('[project]\nname = "fakeapp"\n')
    monkeypatch.chdir(tmp_path / "fakeapp" / "orders")
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_BROKER", "testbroker")
    monkeypatch.delenv("PYTHONPATH", raising=False)
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))
    captured: dict[str, object] = {}

    async def fake_run_supervised(specs, host, port, **kwargs):
        captured["specs"] = specs

    monkeypatch.setattr("modulith.supervisor.run_supervised", fake_run_supervised)

    result = runner.invoke(app, ["run", "fakeapp:app", "--topology", "processes"])

    assert result.exit_code == 0, result.output
    specs = captured["specs"]
    assert [s.env["PYTHONPATH"] for s in specs] == [str(tmp_path)]


@pytest.mark.parametrize(
    ("pyproject_base", "argv", "expected"),
    [
        (None, [], [9001, 9002]),
        (19001, [], [19001, 19002]),
        (19001, ["--worker-port-base", "29001"], [29001, 29002]),
    ],
)
def test_processes_topology_assigns_worker_ports_from_the_configured_base(
    make_fake_app, tmp_path, monkeypatch, pyproject_base, argv, expected
):
    make_fake_app({"orders": "", "inventory": ""})
    if pyproject_base is not None:
        (tmp_path / "pyproject.toml").write_text(
            f'[tool.modulith]\npackage = "fakeapp"\nworker_port_base = {pyproject_base}\n'
        )
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_BROKER", "testbroker")
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))
    captured: dict[str, object] = {}

    async def fake_run_supervised(specs, host, port, **kwargs):
        captured["specs"] = specs

    monkeypatch.setattr("modulith.supervisor.run_supervised", fake_run_supervised)

    result = runner.invoke(app, ["run", "fakeapp:app", "--topology", "processes", *argv])

    assert result.exit_code == 0, result.output
    assert [s.port for s in captured["specs"]] == expected


def test_run_refuses_a_proxy_port_inside_the_worker_range(make_fake_app, monkeypatch):
    """Exit 1 with the collision named, before any worker is spawned."""
    make_fake_app({"orders": "", "inventory": ""})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_BROKER", "testbroker")
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))
    monkeypatch.setattr(
        "modulith.supervisor.Supervisor.start",
        lambda self: pytest.fail("no worker may be spawned"),
    )

    result = runner.invoke(
        app,
        ["run", "fakeapp:app", "--topology", "processes", "--port", "9002"],
    )

    assert result.exit_code == 1, result.output
    assert "port 9002" in result.output
    assert "orders" in result.output


def test_run_refuses_a_proxy_port_another_process_listens_on(make_fake_app, monkeypatch):
    """Exit 1 naming the port, not uvicorn's bare exit 3 after workers spawned."""
    import socket

    make_fake_app({"orders": ""})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_BROKER", "testbroker")
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))
    monkeypatch.setattr(
        "modulith.supervisor.Supervisor.start",
        lambda self: pytest.fail("no worker may be spawned"),
    )

    with socket.socket() as holder:
        holder.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        holder.bind(("127.0.0.1", 0))
        holder.listen()
        port = holder.getsockname()[1]

        argv = ["run", "fakeapp:app", "--topology", "processes", "--host", "127.0.0.1"]
        result = runner.invoke(app, [*argv, "--port", str(port)])

    assert result.exit_code == 1, result.output
    assert f"port {port} is already in use; choose another --port" in result.output


def test_dev_port_collision_names_only_remedies_dev_accepts(make_fake_app, monkeypatch):
    make_fake_app({"orders": "", "inventory": ""})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_BROKER", "testbroker")
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))
    monkeypatch.setattr(
        "modulith.supervisor.Supervisor.start",
        lambda self: pytest.fail("no worker may be spawned"),
    )

    result = runner.invoke(
        app,
        ["dev", "fakeapp:app", "--topology", "processes", "--port", "9002"],
    )

    assert result.exit_code == 1, result.output
    assert "--worker-port-base" in result.output
    assert "MODULITH_WORKER_PORT_BASE" in result.output


@pytest.mark.parametrize(
    "pyproject_base,argv,expected",
    [
        (None, [], [9001, 9002]),
        (19001, [], [19001, 19002]),
        (19001, ["--worker-port-base", "29001"], [29001, 29002]),
    ],
)
def test_dev_processes_topology_accepts_worker_port_base(
    make_fake_app, tmp_path, monkeypatch, pyproject_base, argv, expected
):
    make_fake_app({"orders": "", "inventory": ""})
    if pyproject_base is not None:
        (tmp_path / "pyproject.toml").write_text(
            f'[tool.modulith]\npackage = "fakeapp"\nworker_port_base = {pyproject_base}\n'
        )
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_BROKER", "testbroker")
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))
    captured: dict[str, object] = {}

    async def fake_run_supervised(specs, host, port, **kwargs):
        captured["specs"] = specs

    monkeypatch.setattr("modulith.supervisor.run_supervised", fake_run_supervised)

    result = runner.invoke(app, ["dev", "fakeapp:app", "--topology", "processes", *argv])

    assert result.exit_code == 0, result.output
    assert [s.port for s in captured["specs"]] == expected


@pytest.mark.parametrize(
    "flag", ["--port=99999", "--port=-5", "--worker-port-base=0", "--worker-port-base=65536"]
)
@pytest.mark.parametrize("command", ["run", "dev"])
def test_port_outside_the_tcp_range_is_rejected_before_anything_starts(
    command: str, flag: str, make_fake_app, monkeypatch
) -> None:
    """An invalid flag value exits 1, as SPEC's exit codes say. The process
    topology used to spawn every worker before the proxy's bind() failed
    with an OverflowError."""
    make_fake_app({"orders": ""})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_BROKER", "testbroker")
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))

    async def fake_run_supervised(specs, host, port, **kwargs):
        pytest.fail("must not spawn workers")

    monkeypatch.setattr("modulith.supervisor.run_supervised", fake_run_supervised)

    result = runner.invoke(app, [command, "fakeapp:app", "--topology", "processes", flag])

    assert result.exit_code == 1, result.output
    assert f"{flag.partition('=')[0]} must be " in result.stderr


@pytest.mark.parametrize("command", ["run", "dev"])
def test_port_zero_asks_uvicorn_for_any_free_port(command: str, monkeypatch) -> None:
    """uvicorn binds an ephemeral port for 0 and logs the one it got."""
    launched: list[list[str]] = []
    monkeypatch.setattr(os, "execvp", lambda file, args: launched.append(args))
    monkeypatch.setattr("modulith.cli._echo_dev_verify_warnings", lambda app_module: None)

    result = runner.invoke(app, [command, "myapp:app", "--topology", "single", "--port", "0"])

    assert result.exit_code == 0, result.output
    assert launched[0][launched[0].index("--port") + 1] == "0"


def test_single_process_run_banner_has_a_space_after_the_arrow(monkeypatch):
    monkeypatch.setattr(os, "execvp", lambda file, args: None)

    result = runner.invoke(app, ["run", "myapp:app", "--port", "8123"])

    assert result.exit_code == 0, result.output
    assert "modulith run → myapp:app on http://0.0.0.0:8123" in result.output


# ---------------------------------------------------------------------------
# python -m modulith
# ---------------------------------------------------------------------------


def test_cli_is_reachable_as_a_module():
    """``python -m modulith`` must work, not just the console script: it is the
    only entry point available when the script directory is off PATH — an
    unactivated virtualenv, a shadowed name, a sandbox that permits only an
    interpreter invoked by path."""
    completed = subprocess.run(
        [sys.executable, "-m", "modulith", "--help"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
    )

    assert completed.returncode == 0, completed.stderr
    assert "run" in completed.stdout


def test_dev_processes_topology_runs_supervisor(make_fake_app, monkeypatch):
    # The process-per-module path derives one worker per discovered module and
    # hands them to the supervisor — it must NOT exec a single uvicorn.
    make_fake_app({"orders": "", "inventory": ""})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_BROKER", "testbroker")
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))

    captured: dict[str, object] = {}

    async def fake_run_supervised(specs, host, port, **kwargs):
        captured["specs"] = specs
        captured["host"] = host
        captured["port"] = port

    monkeypatch.setattr("modulith.supervisor.run_supervised", fake_run_supervised)

    result = runner.invoke(app, ["dev", "myapp:app", "--topology", "processes", "--port", "8080"])

    assert result.exit_code == 0, result.output
    assert {s.module_name for s in captured["specs"]} == {"orders", "inventory"}
    assert captured["port"] == 8080


def test_dev_isolate_warns_that_every_other_module_is_dropped(make_fake_app, monkeypatch):
    """SPEC.md's own usage line ('--isolate=reports  # only reports gets its
    own process') reads as if the rest of the app keeps running. It does
    not: derive_specs_from_config hard-filters to just the isolated module,
    so every other module gets no worker and 404s through the proxy. The CLI
    must say so instead of leaving that silent."""
    make_fake_app({"orders": "", "inventory": ""})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_BROKER", "testbroker")
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))

    captured: dict[str, object] = {}

    async def fake_run_supervised(specs, host, port, **kwargs):
        captured["specs"] = specs

    monkeypatch.setattr("modulith.supervisor.run_supervised", fake_run_supervised)

    result = runner.invoke(app, ["dev", "myapp:app", "--isolate", "orders"])

    assert result.exit_code == 0, result.output
    assert {s.module_name for s in captured["specs"]} == {"orders"}
    assert "orders" in result.stderr
    assert "not start" in result.stderr


def test_dev_isolate_help_states_it_excludes_other_modules():
    """The option help previously read 'Module to isolate in its own
    process', which implies the rest keeps running — the opposite of the
    actual hard-filter behavior in derive_specs_from_config."""
    result = runner.invoke(app, ["dev", "--help"])

    assert result.exit_code == 0, result.output
    assert "only" in result.stdout.lower()


def test_extract_force_help_states_the_import_check_is_never_overridden():
    result = runner.invoke(app, ["extract", "--help"])

    assert result.exit_code == 0, result.output
    help_text = " ".join(click.unstyle(result.stdout).replace("│", " ").split())
    assert "never overrides the import check" in help_text


def test_dev_processes_topology_uses_app_module_package_and_worker_env(make_fake_app, monkeypatch):
    """CLI-only process runs must hand package/broker config to workers.

    A user should not need ``MODULITH_PACKAGE`` just because they chose the
    process topology: the required ``app_module`` argument already names the
    application package. The spawned worker specs also need the same broker
    name, otherwise child processes validate ``topology=processes`` against the
    default in-memory broker and fail at startup.
    """
    make_fake_app(
        {"orders": ""},
        extra_files={"main.py": "from fastapi import FastAPI\napp = FastAPI()\n"},
    )
    monkeypatch.setenv("MODULITH_BROKER", "testbroker")
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))

    captured: dict[str, object] = {}

    async def fake_run_supervised(specs, host, port, **kwargs):
        captured["specs"] = specs

    monkeypatch.setattr("modulith.supervisor.run_supervised", fake_run_supervised)

    result = runner.invoke(app, ["dev", "fakeapp.main:app", "--topology", "processes"])

    assert result.exit_code == 0, result.output
    (spec,) = captured["specs"]
    assert spec.package == "fakeapp"
    assert spec.env["MODULITH_BROKER"] == "testbroker"


def test_dev_processes_topology_forwards_broker_options_to_workers(
    make_fake_app, monkeypatch, tmp_path
):
    """MEDIUM-6: broker_options the parent resolved (here from pyproject) must
    reach each worker as MODULITH_BROKER_<KEY> env vars — a re-bootstrapping
    worker can't otherwise get e.g. the database broker's URL, so it would fail
    to build an engine."""
    make_fake_app(
        {"orders": ""},
        extra_files={
            "main.py": "from fastapi import FastAPI\napp = FastAPI()\n",
        },
    )
    (tmp_path / "pyproject.toml").write_text(
        "[tool.modulith]\n"
        'broker = "database"\n'
        "[tool.modulith.broker_options]\n"
        'url = "sqlite+aiosqlite:///wf.db"\n'
        "poll_interval_ms = 250\n"
        'expected_consumer_groups = { "fakeapp.orders.WidgetCreated" = ["inventory"] }\n'
    )
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))

    captured: dict[str, object] = {}

    async def fake_run_supervised(specs, host, port, **kwargs):
        captured["specs"] = specs

    monkeypatch.setattr("modulith.supervisor.run_supervised", fake_run_supervised)

    result = runner.invoke(app, ["dev", "fakeapp.main:app", "--topology", "processes"])

    assert result.exit_code == 0, result.output
    (spec,) = captured["specs"]
    assert spec.env["MODULITH_BROKER"] == "database"
    assert spec.env["MODULITH_BROKER_URL"] == "sqlite+aiosqlite:///wf.db"
    assert spec.env["MODULITH_BROKER_POLL_INTERVAL_MS"] == "250"
    assert json.loads(spec.env["MODULITH_BROKER_EXPECTED_CONSUMER_GROUPS"]) == {
        "fakeapp.orders.WidgetCreated": ["inventory"]
    }


def test_run_processes_workers_accept_the_broker_variables_it_generated(
    make_fake_app, monkeypatch, tmp_path
):
    """Every broker_options key reaches the workers as MODULITH_BROKER_<KEY>,
    and a worker running a built-in broker took those names for typos: a
    third-party broker's ca_path became 'MODULITH_BROKER_CA_PATH' ->
    'MODULITH_BROKER_HINT_PATH', so every worker exited and restarted forever
    while the parent stayed up."""
    make_fake_app(
        {"orders": ""},
        extra_files={"main.py": "from fastapi import FastAPI\napp = FastAPI()\n"},
    )
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith]\nbroker = "kafka"\n\n[tool.modulith.broker_options]\n'
        'bootstrap_servers = "k:9092"\nca_path = "/etc/ssl/kafka-ca.pem"\n'
    )
    monkeypatch.setenv("MODULITH_BROKER", "shm")
    monkeypatch.setenv("MODULITH_BROKER_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))
    captured: dict[str, object] = {}

    async def fake_run_supervised(specs, host, port, **kwargs):
        captured["specs"] = specs

    monkeypatch.setattr("modulith.supervisor.run_supervised", fake_run_supervised)

    result = runner.invoke(app, ["run", "fakeapp.main:app", "--topology", "processes"])

    assert result.exit_code == 0, result.output
    from modulith.config import load_configuration
    from modulith.supervisor import _build_worker_env

    (spec,) = captured["specs"]
    worker_env = _build_worker_env(spec)
    assert worker_env["MODULITH_BROKER_CA_PATH"] == "/etc/ssl/kafka-ca.pem"
    for name, value in worker_env.items():
        monkeypatch.setenv(name, value)
    # Load as the worker would: a child of the process the marker names.
    monkeypatch.setattr(os, "getppid", lambda: int(worker_env["MODULITH_SUPERVISOR_PID"]))
    # What modulith/_worker.py passes to configure().
    cfg = load_configuration(package="fakeapp", auto_discover=False, topology="processes")
    assert cfg.broker == "shm"


def test_run_processes_warns_of_a_misspelled_broker_variable(make_fake_app, monkeypatch, tmp_path):
    make_fake_app(
        {"orders": ""},
        extra_files={"main.py": "from fastapi import FastAPI\napp = FastAPI()\n"},
    )
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith]\nbroker = "database"\n\n[tool.modulith.broker_options]\n'
        'url = "sqlite+aiosqlite:///b.db"\n'
    )
    monkeypatch.setenv("MODULITH_BROKER_URLL", "sqlite+aiosqlite:///other.db")
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))

    async def fake_run_supervised(specs, host, port, **kwargs):
        pass

    monkeypatch.setattr("modulith.supervisor.run_supervised", fake_run_supervised)

    result = runner.invoke(app, ["run", "fakeapp.main:app", "--topology", "processes"])

    assert result.exit_code == 0, result.output
    assert re.search("MODULITH_BROKER_URLL.*Did you mean .?MODULITH_BROKER_URL", result.stderr)


def test_process_topology_resolves_shm_paths_once_before_worker_cwd_changes(
    make_fake_app, monkeypatch, tmp_path
):
    make_fake_app(
        {"orders": ""},
        extra_files={"main.py": "from fastapi import FastAPI\napp = FastAPI()\n"},
    )
    state_home = tmp_path / "state-home"
    monkeypatch.setenv("XDG_STATE_HOME", str(state_home))
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))
    captured: dict[str, object] = {}

    async def fake_run_supervised(specs, host, port, **kwargs):
        captured["specs"] = specs

    monkeypatch.setattr("modulith.supervisor.run_supervised", fake_run_supervised)

    result = runner.invoke(app, ["dev", "fakeapp.main:app", "--topology", "processes"])

    assert result.exit_code == 0, result.output
    (spec,) = captured["specs"]
    expected_dir = Path(spec.env["MODULITH_BROKER_STATE_DIR"])
    assert expected_dir.parent == state_home / "modulith"
    assert expected_dir.name.startswith("fakeapp-")
    expected_sqlite = expected_dir / ".modulith-shm-broker.db"
    expected_hint = expected_dir / ".modulith-shm-broker.hints"
    assert Path(spec.env["MODULITH_BROKER_SQLITE_PATH"]) == expected_sqlite
    assert Path(spec.env["MODULITH_BROKER_HINT_PATH"]) == expected_hint

    different_cwd = tmp_path / "worker-cwd"
    different_cwd.mkdir()
    monkeypatch.chdir(different_cwd)
    from modulith.supervisor import _build_worker_env

    worker_env = _build_worker_env(spec)
    assert Path(worker_env["MODULITH_BROKER_SQLITE_PATH"]) == expected_sqlite
    assert Path(worker_env["MODULITH_BROKER_HINT_PATH"]) == expected_hint


def _state_dir_warnings(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [
        record
        for record in caplog.records
        if record.levelno == logging.WARNING and "state_dir" in record.getMessage()
    ]


def test_run_processes_warns_once_when_shm_state_dir_is_defaulted(
    make_fake_app, monkeypatch, tmp_path, caplog
):
    make_fake_app(
        {"orders": ""},
        extra_files={"main.py": "from fastapi import FastAPI\napp = FastAPI()\n"},
    )
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "state-home"))
    monkeypatch.delenv("MODULITH_BROKER_STATE_DIR", raising=False)
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))

    async def fake_run_supervised(specs, host, port, **kwargs):
        return None

    monkeypatch.setattr("modulith.supervisor.run_supervised", fake_run_supervised)

    with caplog.at_level(logging.WARNING):
        result = runner.invoke(app, ["run", "fakeapp.main:app", "--topology", "processes"])

    assert result.exit_code == 0, result.output
    (record,) = _state_dir_warnings(caplog)
    message = record.getMessage()
    assert "install path" in message
    assert "[tool.modulith.broker_options].state_dir" in message
    assert "MODULITH_BROKER_STATE_DIR" in message
    assert "Production deploys must set" in message


def test_run_processes_does_not_warn_when_shm_state_dir_is_explicit(
    make_fake_app, monkeypatch, tmp_path, caplog
):
    make_fake_app(
        {"orders": ""},
        extra_files={"main.py": "from fastapi import FastAPI\napp = FastAPI()\n"},
    )
    monkeypatch.setenv("MODULITH_BROKER_STATE_DIR", str(tmp_path / "explicit-state"))
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))

    async def fake_run_supervised(specs, host, port, **kwargs):
        return None

    monkeypatch.setattr("modulith.supervisor.run_supervised", fake_run_supervised)

    with caplog.at_level(logging.WARNING):
        result = runner.invoke(app, ["run", "fakeapp.main:app", "--topology", "processes"])

    assert result.exit_code == 0, result.output
    assert _state_dir_warnings(caplog) == []


@pytest.mark.parametrize(
    ("env_key", "absolute", "warns"),
    [
        ("MODULITH_BROKER_SQLITE_PATH", True, False),
        ("MODULITH_BROKER_URL", True, False),
        ("MODULITH_BROKER_SQLITE_PATH", False, True),
    ],
)
def test_run_processes_warns_only_when_the_shm_store_itself_is_defaulted(
    make_fake_app, monkeypatch, tmp_path, caplog, env_key, absolute, warns
):
    make_fake_app(
        {"orders": ""},
        extra_files={"main.py": "from fastapi import FastAPI\napp = FastAPI()\n"},
    )
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "state-home"))
    monkeypatch.delenv("MODULITH_BROKER_STATE_DIR", raising=False)
    store = str(tmp_path / "pinned" / "broker.db") if absolute else "broker.db"
    monkeypatch.setenv(env_key, store)
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))

    async def fake_run_supervised(specs, host, port, **kwargs):
        return None

    monkeypatch.setattr("modulith.supervisor.run_supervised", fake_run_supervised)

    with caplog.at_level(logging.WARNING):
        result = runner.invoke(app, ["run", "fakeapp.main:app", "--topology", "processes"])

    assert result.exit_code == 0, result.output
    assert len(_state_dir_warnings(caplog)) == (1 if warns else 0)


def test_dev_processes_topology_env_url_beats_pyproject_url(make_fake_app, monkeypatch, tmp_path):
    """Parent MODULITH_BROKER_URL must reach workers, not the pyproject URL."""
    make_fake_app(
        {"orders": ""},
        extra_files={"main.py": "from fastapi import FastAPI\napp = FastAPI()\n"},
    )
    (tmp_path / "pyproject.toml").write_text(
        "[tool.modulith]\n"
        'broker = "database"\n'
        "[tool.modulith.broker_options]\n"
        'url = "sqlite+aiosqlite:///dev.db"\n'
    )
    monkeypatch.setenv("MODULITH_BROKER_URL", "sqlite+aiosqlite:///prod.db")
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))

    captured: dict[str, object] = {}

    async def fake_run_supervised(specs, host, port, **kwargs):
        captured["specs"] = specs

    monkeypatch.setattr("modulith.supervisor.run_supervised", fake_run_supervised)

    result = runner.invoke(app, ["dev", "fakeapp.main:app", "--topology", "processes"])

    assert result.exit_code == 0, result.output
    (spec,) = captured["specs"]
    # CLI must not forward the lower-priority pyproject URL into spec.env.
    assert "MODULITH_BROKER_URL" not in (spec.env or {})
    # Supervisor still inherits the parent's env for the worker process.
    from modulith.supervisor import _build_worker_env

    assert _build_worker_env(spec)["MODULITH_BROKER_URL"] == "sqlite+aiosqlite:///prod.db"


def _dev_processes_worker_env(make_fake_app, monkeypatch, tmp_path) -> dict[str, str]:
    make_fake_app(
        {"orders": ""},
        extra_files={"main.py": "from fastapi import FastAPI\napp = FastAPI()\n"},
    )
    (tmp_path / "pyproject.toml").write_text(
        "[tool.modulith]\n"
        'broker = "database"\n'
        'outbox = "postgres"\n'
        'outbox_url = "sqlite+aiosqlite:///outbox.db"\n'
        "[tool.modulith.broker_options]\n"
        'url = "sqlite+aiosqlite:///wf.db"\n'
    )
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))
    captured: dict[str, object] = {}

    async def fake_run_supervised(specs, host, port, **kwargs):
        captured["specs"] = specs

    monkeypatch.setattr("modulith.supervisor.run_supervised", fake_run_supervised)

    result = runner.invoke(app, ["dev", "fakeapp.main:app", "--topology", "processes"])

    assert result.exit_code == 0, result.output
    (spec,) = captured["specs"]
    return dict(spec.env or {})


def test_dev_processes_topology_forwards_outbox_settings_to_workers(
    make_fake_app, monkeypatch, tmp_path
):
    env = _dev_processes_worker_env(make_fake_app, monkeypatch, tmp_path)

    assert (env.get("MODULITH_OUTBOX"), env.get("MODULITH_OUTBOX_URL")) == (
        "postgres",
        "sqlite+aiosqlite:///outbox.db",
    )


def test_dev_processes_topology_leaves_env_outbox_settings_to_the_workers_env(
    make_fake_app, monkeypatch, tmp_path
):
    monkeypatch.setenv("MODULITH_OUTBOX", "postgres")
    monkeypatch.setenv("MODULITH_OUTBOX_URL", "sqlite+aiosqlite:///prod.db")

    env = _dev_processes_worker_env(make_fake_app, monkeypatch, tmp_path)

    assert ("MODULITH_OUTBOX" in env, "MODULITH_OUTBOX_URL" in env) == (False, False)


def test_run_processes_topology_runs_supervisor(make_fake_app, monkeypatch):
    make_fake_app({"orders": "", "inventory": ""})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_BROKER", "testbroker")
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))

    captured: dict[str, object] = {}

    async def fake_run_supervised(specs, host, port, **kwargs):
        captured["specs"] = specs

    monkeypatch.setattr("modulith.supervisor.run_supervised", fake_run_supervised)

    result = runner.invoke(
        app,
        ["run", "myapp:app", "--topology", "processes", "--workers", '{"orders": 2}'],
    )

    assert result.exit_code == 0, result.output
    by_name = {s.module_name: s for s in captured["specs"]}
    assert set(by_name) == {"orders", "inventory"}
    assert by_name["orders"].worker_count == 2
    # The banner names every process, the second worker of a module too.
    assert "process topology: 3 worker(s) [inventory:9001, orders:9002-9003]" in result.output


def test_run_processes_topology_uses_pyproject_worker_counts(make_fake_app, monkeypatch, tmp_path):
    """[tool.modulith.workers] must feed process-topology worker specs."""
    make_fake_app(
        {"orders": "", "inventory": ""},
        extra_files={"main.py": "from fastapi import FastAPI\napp = FastAPI()\n"},
    )
    (tmp_path / "pyproject.toml").write_text(
        "[tool.modulith]\n"
        'package = "fakeapp"\n'
        'broker = "testbroker"\n'
        "[tool.modulith.workers]\n"
        "orders = 3\n"
    )
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))

    captured: dict[str, object] = {}

    async def fake_run_supervised(specs, host, port, **kwargs):
        captured["specs"] = specs

    monkeypatch.setattr("modulith.supervisor.run_supervised", fake_run_supervised)

    result = runner.invoke(app, ["run", "fakeapp.main:app", "--topology", "processes"])

    assert result.exit_code == 0, result.output
    by_name = {s.module_name: s for s in captured["specs"]}
    assert by_name["orders"].worker_count == 3
    assert by_name["inventory"].worker_count == 1


def test_run_processes_topology_honors_own_process(make_fake_app, monkeypatch, tmp_path):
    make_fake_app({"orders": "", "inventory": "", "payments": ""})
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith]\npackage = "fakeapp"\nbroker = "testbroker"\nown_process = ["orders"]\n'
    )
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))
    captured: dict[str, object] = {}

    async def fake_run_supervised(specs, host, port, **kwargs):
        captured["specs"] = specs

    monkeypatch.setattr("modulith.supervisor.run_supervised", fake_run_supervised)

    result = runner.invoke(app, ["run", "fakeapp:app", "--topology", "processes"])

    assert result.exit_code == 0, result.output
    assert [s.module_name for s in captured["specs"]] == ["inventory,payments", "orders"]


def test_run_tells_the_shared_worker_which_events_a_module_elsewhere_consumes(
    make_fake_app, monkeypatch, tmp_path
):
    """``orders`` and ``billing`` alone consume ``OrderPlaced``, so their shared
    worker keeps it in memory. A listener in a shared file belongs to whichever
    module's import loads that file first, which may differ in each worker, so
    its event counts as consumed elsewhere."""
    make_fake_app(
        {
            "contracts": """
                from dataclasses import dataclass
                from modulith import event

                @event
                @dataclass(frozen=True)
                class OrderPlaced:
                    order_id: str

                @event
                @dataclass(frozen=True)
                class ShipmentBooked:
                    order_id: str

                @event
                @dataclass(frozen=True)
                class Noted:
                    text: str
            """,
            "orders": """
                from modulith import listener
                from fakeapp.contracts import OrderPlaced

                @listener
                async def on_placed(evt: OrderPlaced) -> None:
                    pass
            """,
            "billing": """
                from modulith import listener
                from fakeapp.contracts import OrderPlaced
                import fakeapp.shared

                @listener
                async def bill(evt: OrderPlaced) -> None:
                    pass
            """,
            "agent": """
                from modulith import listener
                from fakeapp.contracts import ShipmentBooked

                @listener
                async def triage(evt: ShipmentBooked) -> None:
                    pass
            """,
        },
        extra_files={
            "shared.py": """
                from modulith import listener
                from fakeapp.contracts import Noted

                @listener
                async def note(evt: Noted) -> None:
                    pass
            """
        },
    )
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith]\npackage = "fakeapp"\nbroker = "shm"\nown_process = ["agent"]\n'
        '[tool.modulith.broker_options]\nstate_dir = "."\n'
    )
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))
    captured: dict[str, object] = {}

    async def fake_run_supervised(specs, host, port, **kwargs):
        captured["specs"] = specs

    monkeypatch.setattr("modulith.supervisor.run_supervised", fake_run_supervised)

    result = runner.invoke(app, ["run", "fakeapp:app", "--topology", "processes"])

    assert result.exit_code == 0, result.output
    known = {
        s.module_name: json.loads(s.env["MODULITH_EVENT_CONSUMERS"]) for s in captured["specs"]
    }
    assert known["billing,orders"] == {
        "modules": ["agent", "billing", "orders"],
        "consumers": {
            "fakeapp.contracts.Noted": ["agent", "billing", "orders"],
            "fakeapp.contracts.OrderPlaced": ["billing", "orders"],
            "fakeapp.contracts.ShipmentBooked": ["agent"],
        },
    }
    assert known["agent"] == known["billing,orders"]


def test_run_processes_topology_passes_the_worker_liveness_timeout(
    make_fake_app, monkeypatch, tmp_path
):
    make_fake_app({"orders": ""})
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith]\npackage = "fakeapp"\nbroker = "testbroker"\n'
        "worker_liveness_timeout_seconds = 7\n"
    )
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))
    captured: dict[str, object] = {}

    async def fake_run_supervised(specs, host, port, **kwargs):
        captured.update(kwargs)

    monkeypatch.setattr("modulith.supervisor.run_supervised", fake_run_supervised)

    result = runner.invoke(app, ["run", "fakeapp:app", "--topology", "processes"])

    assert result.exit_code == 0, result.output
    assert captured["liveness_timeout"] == 7


def test_the_supervisor_process_imports_no_application_module(make_fake_app, monkeypatch):
    """A subprocess discovers the modules, so an own_process module's import-time
    memory, threads or crash never reach the process serving the proxy."""
    make_fake_app({"orders": "", "inventory": ""})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_BROKER", "testbroker")
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))
    captured: dict[str, object] = {}

    async def fake_run_supervised(specs, host, port, **kwargs):
        captured["specs"] = specs

    monkeypatch.setattr("modulith.supervisor.run_supervised", fake_run_supervised)

    result = runner.invoke(app, ["run", "fakeapp:app", "--topology", "processes"])

    assert result.exit_code == 0, result.output
    assert {s.module_name for s in captured["specs"]} == {"orders", "inventory"}
    assert "fakeapp.orders" not in sys.modules
    assert "fakeapp.inventory" not in sys.modules


def test_run_processes_topology_fails_on_a_module_that_cannot_import(make_fake_app, monkeypatch):
    make_fake_app({"orders": "raise RuntimeError('orders is broken at import')", "inventory": ""})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_BROKER", "testbroker")
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))

    async def must_not_supervise(specs, host, port, **kwargs):
        pytest.fail("no worker may start for an application that fails to bootstrap")

    monkeypatch.setattr("modulith.supervisor.run_supervised", must_not_supervise)

    result = runner.invoke(app, ["run", "fakeapp:app", "--topology", "processes"])

    assert result.exit_code == 1, result.output
    assert "orders is broken at import" in result.stderr


@pytest.mark.timeout(60)
@pytest.mark.parametrize(
    "failure",
    [
        pytest.param("import sys\nsys.exit('orders: DATABASE_URL is not set')", id="sys-exit"),
        pytest.param("raise RuntimeError('orders: DATABASE_URL is not set')", id="exception"),
    ],
)
def test_run_processes_topology_fails_fast_when_another_module_left_a_thread_running(
    make_fake_app, monkeypatch, failure: str
):
    """A failed bootstrap ends the inspecting child at once, as a successful
    one does, instead of waiting for a thread another module's import started."""
    make_fake_app(
        {
            "inventory": "import threading\nthreading.Thread(target=threading.Event().wait).start()",
            "orders": failure,
        }
    )
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_BROKER", "testbroker")
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))

    async def must_not_supervise(specs, host, port, **kwargs):
        pytest.fail("no worker may start for an application that fails to bootstrap")

    monkeypatch.setattr("modulith.supervisor.run_supervised", must_not_supervise)

    result = runner.invoke(app, ["run", "fakeapp:app", "--topology", "processes"])

    assert result.exit_code == 1, result.output
    assert "orders: DATABASE_URL is not set" in result.stderr


@pytest.mark.timeout(60)
@pytest.mark.parametrize(
    ("exit_call", "reason"),
    [
        pytest.param(
            "import sys\nsys.exit(0)",
            "module 'fakeapp.orders' failed to import: SystemExit(0): it calls sys.exit()",
            id="sys-exit-0",
        ),
        pytest.param(
            "import sys\nsys.exit()",
            "module 'fakeapp.orders' failed to import: SystemExit(): it calls sys.exit()",
            id="sys-exit-none",
        ),
        pytest.param(
            "import os\nos._exit(0)",
            "inspecting package 'fakeapp' ended without a report: something it imports "
            "ends the process, for example with os._exit(0)",
            id="os-exit-0",
        ),
    ],
)
def test_run_processes_topology_fails_cleanly_when_a_module_exits_0_on_import(
    make_fake_app, monkeypatch, exit_call: str, reason: str
):
    """A module whose import asks for exit code 0 is a failed bootstrap all
    the same, and the error names what ended the import."""
    make_fake_app({"inventory": "", "orders": exit_call})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_BROKER", "testbroker")
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))

    async def must_not_supervise(specs, host, port, **kwargs):
        pytest.fail("no worker may start for an application that fails to bootstrap")

    monkeypatch.setattr("modulith.supervisor.run_supervised", must_not_supervise)

    result = runner.invoke(app, ["run", "fakeapp:app", "--topology", "processes"])

    assert result.exit_code == 1, result.output
    assert isinstance(result.exception, SystemExit), result.exception
    assert reason in result.stderr.partition("error: ")[2]


_GUARDED_ORDERS = """
from fastapi import APIRouter, Depends

def require_user():
    pass

router = APIRouter(dependencies=[Depends(require_user)])

@router.get("/")
def index():
    return {}
"""


def _run_processes_with_main(
    make_fake_app,
    monkeypatch,
    tmp_path,
    main: str,
    *,
    target: str = "fakeapp.main:app",
    **modules: str,
) -> Any:
    make_fake_app({"orders": _GUARDED_ORDERS, **modules}, extra_files={"main.py": main})
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith]\npackage = "fakeapp"\nbroker = "testbroker"\n'
    )
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))

    async def fake_run_supervised(specs, host, port, **kwargs):
        pass

    monkeypatch.setattr("modulith.supervisor.run_supervised", fake_run_supervised)
    return runner.invoke(app, ["run", target, "--topology", "processes"])


@pytest.mark.parametrize(
    ("setup", "reported"),
    [
        pytest.param(
            "app = FastAPI()\n"
            "app.add_middleware(CORSMiddleware, allow_origins=['*'])\n"
            "@app.middleware('http')\n"
            "async def check_login(request, call_next):\n"
            "    return await call_next(request)\n"
            "app.include_router(router, prefix='/orders')\n",
            "middleware: check_login, CORSMiddleware",
            id="middleware",
        ),
        pytest.param(
            "app = FastAPI(dependencies=[Depends(require_login)])\n"
            "app.include_router(router, prefix='/orders')\n",
            "app dependencies: require_login",
            id="app-dependencies",
        ),
        pytest.param(
            "app = FastAPI()\n"
            "app.include_router(router, prefix='/orders', dependencies=[Depends(require_login)])\n",
            "dependencies added to the routes of orders: require_login",
            id="include-router-dependencies",
        ),
        pytest.param(
            "from fastapi import APIRouter\n"
            "api = APIRouter()\n"
            "api.include_router(router, prefix='/orders', dependencies=[Depends(require_login)])\n"
            "app = FastAPI()\n"
            "app.include_router(api, prefix='/api')\n",
            "dependencies added to the routes of orders: require_login",
            id="nested-include-router-dependencies",
        ),
        pytest.param(
            "app = FastAPI()\n"
            "@app.exception_handler(ValueError)\n"
            "async def on_value_error(request, exc):\n"
            "    return None\n"
            "app.include_router(router, prefix='/orders')\n",
            "exception handlers: ValueError",
            id="exception-handlers",
        ),
        pytest.param(
            "from contextlib import asynccontextmanager\n"
            "from modulith import bootstrap\n"
            "from modulith.builtin import outbox\n"
            "async def create_tables():\n"
            "    pass\n"
            "@asynccontextmanager\n"
            "async def lifespan(app):\n"
            "    await create_tables()\n"
            "    bootstrap()\n"
            "    outbox.start()\n"
            "    yield\n"
            "    await outbox.shutdown()\n"
            "app = FastAPI(lifespan=lifespan)\n"
            "app.include_router(router, prefix='/orders')\n",
            "calls at startup: create_tables\n",
            id="lifespan",
        ),
    ],
)
def test_run_processes_warns_about_what_the_app_adds_that_no_worker_runs(
    make_fake_app, monkeypatch, tmp_path, setup, reported
):
    """A worker mounts only each module's ``router``; the app ``main.py`` builds
    never runs there, so a login check kept on it stops guarding the routes."""
    main = (
        "from fastapi import Depends, FastAPI\n"
        "from starlette.middleware.cors import CORSMiddleware\n"
        "from fakeapp.orders import router\n"
        "def require_login():\n"
        "    pass\n"
    ) + setup

    result = _run_processes_with_main(make_fake_app, monkeypatch, tmp_path, main)

    assert result.exit_code == 0, result.output
    assert reported in result.stderr
    assert "require_user" not in result.stderr
    assert "APIRouter(dependencies=[Depends(...)])" in result.stderr
    assert "github.com/jeansossmeier/modupy#lay-out-your-project" in result.stderr


_LOGIN_IN_MAIN = """\
from fastapi import Depends, FastAPI
from fakeapp.orders import router
def require_login():
    pass
"""


@pytest.mark.parametrize(
    ("main", "target", "also_reported"),
    [
        pytest.param(
            "from modulith import configure\n"
            "configure(outbox='postgres', production=False)\n"
            "app = FastAPI(dependencies=[Depends(require_login)])\n"
            "app.include_router(router, prefix='/orders')\n",
            "fakeapp.main:app",
            "or a configure() call in fakeapp/__init__.py only: outbox\n",
            id="configure-call",
        ),
        pytest.param(
            "def create_app():\n"
            "    app = FastAPI(dependencies=[Depends(require_login)])\n"
            "    app.include_router(router, prefix='/orders')\n"
            "    return app\n",
            "fakeapp.main:create_app",
            "",
            id="factory",
        ),
        pytest.param(
            "from starlette.middleware.gzip import GZipMiddleware\n"
            "app = FastAPI(dependencies=[Depends(require_login)])\n"
            "app.include_router(router, prefix='/orders')\n"
            "app = GZipMiddleware(app)\n",
            "fakeapp.main:app",
            "middleware: GZipMiddleware",
            id="wrapped-in-middleware",
        ),
        pytest.param(
            "api = FastAPI(dependencies=[Depends(require_login)])\n"
            "api.include_router(router, prefix='/orders')\n"
            "app = FastAPI()\n"
            "app.mount('', api)\n",
            "fakeapp.main:app",
            "",
            id="mounted-app",
        ),
    ],
)
def test_run_processes_finds_the_login_check_however_main_builds_the_app(
    make_fake_app, monkeypatch, tmp_path, main, target, also_reported
):
    result = _run_processes_with_main(
        make_fake_app, monkeypatch, tmp_path, _LOGIN_IN_MAIN + main, target=target
    )

    assert result.exit_code == 0, result.output
    assert "app dependencies: require_login" in result.stderr
    assert also_reported in result.stderr
    assert "skipped" not in result.stderr
    assert "404" not in result.stderr


@pytest.mark.parametrize(
    ("main", "target", "reason"),
    [
        pytest.param("", "fakeapp.main:app", '"app" not found in module', id="no-such-name"),
        pytest.param(
            "",
            "fakeapp.web:app",
            "there is no module 'fakeapp.web': check the name for a typo",
            id="no-such-module",
        ),
        pytest.param(
            "import sys\nsys.exit('set DATABASE_URL')\n",
            "fakeapp.main:app",
            "SystemExit: set DATABASE_URL",
            id="exits",
        ),
        pytest.param(
            _LOGIN_IN_MAIN + "api = FastAPI(dependencies=[Depends(require_login)])\n"
            "async def app(scope, receive, send):\n"
            "    await api(scope, receive, send)\n",
            "fakeapp.main:app",
            "it is a function, not a FastAPI app",
            id="plain-asgi-function",
        ),
    ],
)
def test_run_processes_says_what_to_check_by_hand_when_it_cannot_read_the_app(
    make_fake_app, monkeypatch, tmp_path, main, target, reason
):
    """Silence would read as "nothing on the app guards a route"."""
    result = _run_processes_with_main(make_fake_app, monkeypatch, tmp_path, main, target=target)

    assert result.exit_code == 0, result.output
    assert f"check of {target} skipped (" in result.stderr
    assert reason in result.stderr
    assert "no route relies on a login check" in result.stderr
    assert "every route on a module's `router` may be public" in result.stderr
    assert "Traceback" not in result.output


def test_run_processes_names_the_routes_only_the_workers_make_public(
    make_fake_app, monkeypatch, tmp_path
):
    """A module whose router the app leaves out, and a route it registers under
    no URL at all, answer to anyone once a worker serves the module."""
    result = _run_processes_with_main(
        make_fake_app,
        monkeypatch,
        tmp_path,
        "from fastapi import FastAPI\n"
        "from fakeapp.orders import router\n"
        "app = FastAPI(openapi_url=None)\n"
        "app.include_router(router, prefix='/orders')\n",
        debugtools="from fastapi import APIRouter\n"
        "router = APIRouter()\n"
        "@router.get('/env')\n"
        "def env(): ...\n"
        "@router.post('/reset')\n"
        "def reset(): ...\n",
    )

    assert result.exit_code == 0, result.output
    assert (
        "fakeapp.main:app does not serve these routes, but workers do, so the process "
        "topology makes them public:\n"
        "  debugtools: GET /debugtools/env, POST /debugtools/reset\n"
        "  API docs, which fakeapp.main turns off: /<module>/openapi.json, /<module>/docs, "
        "/<module>/redoc"
    ) in result.stderr
    assert "404" not in result.stderr


def test_run_processes_names_the_urls_that_stop_answering(make_fake_app, monkeypatch, tmp_path):
    result = _run_processes_with_main(
        make_fake_app,
        monkeypatch,
        tmp_path,
        "from fastapi import FastAPI\n"
        "from starlette.staticfiles import StaticFiles\n"
        "from fakeapp.orders import router\n"
        "app = FastAPI()\n"
        "app.include_router(router, prefix='/api/v1/orders')\n"
        "app.mount('/static', StaticFiles(directory='.'))\n"
        "@app.get('/healthz')\n"
        "def healthz(): ...\n",
    )

    assert result.exit_code == 0, result.output
    assert "fakeapp.main:app serves URLs that answer 404 under the process topology" in (
        result.stderr
    )
    assert "  moved: GET /api/v1/orders/ -> /orders/\n" in result.stderr
    assert "  not served: /static/*, GET /healthz\n" in result.stderr
    assert "makes them public" not in result.stderr


def test_run_processes_warns_that_the_proxy_forwards_no_websocket(
    make_fake_app, monkeypatch, tmp_path
):
    result = _run_processes_with_main(
        make_fake_app,
        monkeypatch,
        tmp_path,
        "from fastapi import FastAPI\n"
        "from fakeapp import chat, orders\n"
        "app = FastAPI()\n"
        "app.include_router(orders.router, prefix='/orders')\n"
        "app.include_router(chat.router, prefix='/chat')\n",
        chat="from fastapi import APIRouter\n"
        "router = APIRouter()\n"
        "@router.websocket('/ws')\n"
        "async def ws(websocket): ...\n",
    )

    assert result.exit_code == 0, result.output
    assert "WebSocket routes answer 403 under the process topology" in result.stderr
    assert "  chat: /chat/ws\n" in result.stderr
    assert "404" not in result.stderr


def test_run_processes_inspects_a_plain_app_without_a_warning(make_fake_app, monkeypatch, tmp_path):
    """Mounting the module routers, with a lifespan that bootstraps as every
    example's does, adds nothing a worker lacks."""
    main = """
        from contextlib import asynccontextmanager
        from pathlib import Path

        from fastapi import FastAPI
        from modulith import bootstrap

        from fakeapp.orders import router

        Path("main-imported").touch()

        @asynccontextmanager
        async def lifespan(app):
            bootstrap()
            yield

        app = FastAPI(lifespan=lifespan)
        app.include_router(router, prefix="/orders")
    """

    result = _run_processes_with_main(make_fake_app, monkeypatch, tmp_path, main)

    assert result.exit_code == 0, result.output
    assert (tmp_path / "main-imported").exists()
    assert "no worker runs" not in result.stderr
    assert "skipped" not in result.stderr
    assert "process topology" not in result.stderr


def test_run_processes_still_starts_when_the_app_fails_to_import(
    make_fake_app, monkeypatch, tmp_path
):
    result = _run_processes_with_main(
        make_fake_app, monkeypatch, tmp_path, "raise RuntimeError('main is broken')\n"
    )

    assert result.exit_code == 0, result.output
    assert "main is broken" in result.stderr


@pytest.mark.timeout(60)
def test_run_processes_still_starts_when_the_app_leaves_a_thread_running(
    make_fake_app, monkeypatch, tmp_path
):
    result = _run_processes_with_main(
        make_fake_app,
        monkeypatch,
        tmp_path,
        "import threading\n"
        "from fastapi import FastAPI\n"
        "threading.Thread(target=threading.Event().wait).start()\n"
        "app = FastAPI()\n",
    )

    assert result.exit_code == 0, result.output
    assert "skipped" not in result.stderr


@pytest.mark.timeout(60)
def test_run_processes_still_starts_when_the_app_import_blocks(
    make_fake_app, monkeypatch, tmp_path
):
    result = _run_processes_with_main(
        make_fake_app,
        monkeypatch,
        tmp_path,
        "import time\nprint('waiting for the license server')\ntime.sleep(3600)\n",
    )

    assert result.exit_code == 0, result.output
    assert "waiting for the license server" in result.stderr
    assert "check of fakeapp.main:app skipped (its import took over 5 s)" in result.stderr


# ---------------------------------------------------------------------------
# modulith verify
# ---------------------------------------------------------------------------


def test_verify_clean_exits_zero(make_fake_app, monkeypatch):
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app({"orders": "", "inventory": ""})

    result = runner.invoke(app, ["verify"])

    assert result.exit_code == 0, result.output


def test_verify_dirty_exits_one_and_reports_violation(make_fake_app, monkeypatch):
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    # orders reaches into inventory's private package — a hard boundary break.
    make_fake_app(
        {
            "orders": "from fakeapp.inventory._internal import secret\n",
            "inventory": "",
        },
        extra_files={"inventory/_internal.py": "secret = 1\n"},
    )

    result = runner.invoke(app, ["verify"])

    assert result.exit_code == 1, result.output
    assert "no-internal-imports" in result.output
    assert "orders" in result.output


def test_verify_checks_the_modules_with_auto_discover_off(make_fake_app, monkeypatch):
    """With discovery off, verify must not pass silently over a violation."""
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_AUTO_DISCOVER", "0")
    make_fake_app(
        {"orders": "from fakeapp.inventory._internal import secret\n", "inventory": ""},
        extra_files={"inventory/_internal.py": "secret = 1\n"},
    )

    result = runner.invoke(app, ["verify"])

    assert result.exit_code == 1, result.output
    assert "no-internal-imports" in result.stdout


def test_verify_fails_when_the_package_has_no_module_subpackages(make_fake_app, monkeypatch):
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app({}, extra_files={"orders.py": "", "inventory.py": ""})

    result = runner.invoke(app, ["verify"])

    assert result.exit_code == 1, result.output
    assert "has no modules, so there is nothing to check" in result.stderr
    assert "found inventory.py, orders.py" in result.stderr


def test_verify_under_strict_boundaries_reports_violations_and_exits_one(
    make_fake_app, monkeypatch
):
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_STRICT_BOUNDARIES", "1")
    make_fake_app(
        {
            "orders": "from fakeapp.inventory._internal import secret\n",
            "inventory": "",
        },
        extra_files={"inventory/_internal.py": "secret = 1\n"},
    )

    result = runner.invoke(app, ["verify"])

    assert result.exit_code == 1, result.output
    assert "no-internal-imports" in result.output
    assert "boundary violations detected with strict_boundaries" not in result.output


class _TeamRulePlugin:
    @hookimpl
    def modulith_verify_module(self, module, all_modules):
        return [Violation(rule="team-rule", message="team convention broken", module=module.name)]


def test_verify_fails_on_a_plugin_rule_violation(make_fake_app, monkeypatch):
    from modulith.runtime import _runtime

    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app({"orders": ""})
    _runtime._extra_plugins.append(_TeamRulePlugin())

    result = runner.invoke(app, ["verify"])

    assert result.exit_code == 1, result.output
    assert "team-rule" in result.output


def test_verify_disabled_rules_turns_off_a_plugin_rule(make_fake_app, monkeypatch, tmp_path):
    from modulith.runtime import _runtime

    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app({"orders": ""})
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith.verify]\ndisabled_rules = ["team-rule"]\n'
    )
    _runtime._extra_plugins.append(_TeamRulePlugin())

    result = runner.invoke(app, ["verify"])

    assert result.exit_code == 0, result.output
    assert "team-rule" not in result.output


def test_verify_unknown_disabled_rule_still_reports_builtin_violations(
    make_fake_app, monkeypatch, tmp_path
):
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app(
        {"orders": "from fakeapp.inventory._internal import secret\n", "inventory": ""},
        extra_files={"inventory/_internal.py": "secret = 1\n"},
    )
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith.verify]\ndisabled_rules = ["team-rule"]\n'
    )

    result = runner.invoke(app, ["verify"])

    assert result.exit_code == 1, result.output
    assert "no-internal-imports" in result.output


def test_verify_unimportable_package_exits_one(make_fake_app, monkeypatch):
    """An application package whose own __init__ raises must fail `modulith
    verify` (exit 1 with the cause) — not report '✓ no boundary violations'
    and exit 0, going CI-green on an unimportable app."""
    monkeypatch.setenv("MODULITH_PACKAGE", "brokenrootapp")
    make_fake_app(
        {},
        package_name="brokenrootapp",
        extra_files={"__init__.py": "raise NameError('simulated bug in application __init__')\n"},
    )

    result = runner.invoke(app, ["verify"])

    assert result.exit_code == 1, result.output
    assert "brokenrootapp" in result.output
    assert "no boundary violations" not in result.output


def test_verify_missing_package_exits_one(monkeypatch):
    """A package that doesn't exist at all must also fail verify."""
    monkeypatch.setenv("MODULITH_PACKAGE", "w3_ghost_pkg_does_not_exist")

    result = runner.invoke(app, ["verify"])

    assert result.exit_code == 1, result.output
    assert "w3_ghost_pkg_does_not_exist" in result.output


def test_verify_ratchet_update_writes_baseline(make_fake_app, monkeypatch, tmp_path):
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app(
        {
            "orders": "from fakeapp.inventory._internal import secret\n",
            "inventory": "",
        },
        extra_files={"inventory/_internal.py": "secret = 1\n"},
    )
    baseline = tmp_path / "baseline.json"

    result = runner.invoke(
        app,
        ["verify", "--mode", "ratchet", "--baseline", str(baseline), "--update-baseline"],
    )

    assert result.exit_code == 0, result.output
    assert baseline.exists()
    assert "no-internal-imports" in baseline.read_text()


def test_verify_ratchet_grandfathers_baselined_violation(make_fake_app, monkeypatch, tmp_path):
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app(
        {
            "orders": "from fakeapp.inventory._internal import secret\n",
            "inventory": "",
        },
        extra_files={"inventory/_internal.py": "secret = 1\n"},
    )
    baseline = tmp_path / "baseline.json"

    # First, bless the current violations.
    seed = runner.invoke(
        app,
        ["verify", "--mode", "ratchet", "--baseline", str(baseline), "--update-baseline"],
    )
    assert seed.exit_code == 0, seed.output

    # Now a plain ratchet run sees no *new* violations → clean.
    result = runner.invoke(app, ["verify", "--mode", "ratchet", "--baseline", str(baseline)])

    assert result.exit_code == 0, result.output


# ---------------------------------------------------------------------------
# modulith docs
# ---------------------------------------------------------------------------


def test_docs_command_produces_files(make_fake_app, monkeypatch, tmp_path):
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app({"orders": "", "inventory": ""})
    out_dir = tmp_path / "generated-docs"

    result = runner.invoke(app, ["docs", "--output-dir", str(out_dir)])

    assert result.exit_code == 0, result.output
    assert (out_dir / "architecture.mmd").exists()


def test_docs_under_strict_boundaries_still_generates_files(make_fake_app, monkeypatch, tmp_path):
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_STRICT_BOUNDARIES", "1")
    make_fake_app(
        {
            "orders": "from fakeapp.inventory._internal import secret\n",
            "inventory": "",
        },
        extra_files={"inventory/_internal.py": "secret = 1\n"},
    )
    out_dir = tmp_path / "generated-docs"

    result = runner.invoke(app, ["docs", "--output-dir", str(out_dir)])

    assert result.exit_code == 0, result.output
    assert (out_dir / "architecture.mmd").exists()
    assert (out_dir / "events.mmd").exists()
    assert "architecture.mmd" in result.output


# ---------------------------------------------------------------------------
# modulith outbox
# ---------------------------------------------------------------------------


def test_outbox_status_reports_counts(make_fake_app, monkeypatch):
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app({"orders": ""})
    store = StubStore()
    now = datetime.now(UTC)
    # one incomplete, one dead-lettered (>= default threshold of 10), one done
    store.pubs[uuid4()] = EventPublication(
        id=uuid4(), payload=b"{}", event_type="x", listener="a", published_at=now
    )
    store.pubs[uuid4()] = EventPublication(
        id=uuid4(),
        payload=b"{}",
        event_type="x",
        listener="b",
        published_at=now,
        attempt_count=10,
    )
    done = EventPublication(
        id=uuid4(),
        payload=b"{}",
        event_type="x",
        listener="c",
        published_at=now,
        completed_at=now,
    )
    store.pubs[done.id] = done
    outbox.configure(store=store, serializer=JsonEventSerializer(), start_loop=False)

    result = runner.invoke(app, ["outbox", "status"])

    assert result.exit_code == 0, result.output
    out = result.output.lower()
    assert "incomplete" in out
    assert "dead" in out
    assert "completed" in out


def test_outbox_status_without_store_errors(make_fake_app, monkeypatch):
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app({"orders": ""})
    # No outbox.configure() — memory mode, no durable store.

    result = runner.invoke(app, ["outbox", "status"])

    assert result.exit_code == 1
    assert "outbox" in result.output.lower()


def test_outbox_purge_reports_deleted_count(make_fake_app, monkeypatch):
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app({"orders": ""})
    store = StubStore()
    store.purged = 7
    outbox.configure(store=store, serializer=JsonEventSerializer(), start_loop=False)

    result = runner.invoke(app, ["outbox", "purge", "--older-than", "30d"])

    assert result.exit_code == 0, result.output
    assert "7" in result.output


def test_outbox_retry_invalid_id_errors(make_fake_app, monkeypatch):
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app({"orders": ""})
    outbox.configure(store=StubStore(), serializer=JsonEventSerializer(), start_loop=False)

    result = runner.invoke(app, ["outbox", "retry", "not-a-uuid"])

    assert result.exit_code == 1
    assert "id" in result.output.lower()


def test_outbox_retry_dispatches_to_listener(make_fake_app, monkeypatch):
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app(
        {
            "orders": """
                from dataclasses import dataclass
                from modulith import event, listener

                @event
                @dataclass(frozen=True)
                class Ping:
                    value: str

                seen = []

                @listener
                async def on_ping(evt: Ping) -> None:
                    seen.append(evt)
            """
        }
    )
    from modulith.runtime import _runtime

    _runtime.ensure_bootstrapped()
    import fakeapp.orders as orders

    store = StubStore()
    outbox.configure(store=store, serializer=JsonEventSerializer(), start_loop=False)
    pub = EventPublication(
        id=uuid4(),
        payload=JsonEventSerializer().serialize(orders.Ping(value="x")),
        event_type="fakeapp.orders.Ping",
        # Module-qualified identity, mirroring persist() — so _resolve_listener
        # matches the registered @listener on the dispatch round trip.
        listener=outbox._listener_id(orders.on_ping),
        published_at=datetime.now(UTC),
    )
    store.pubs[pub.id] = pub

    result = runner.invoke(app, ["outbox", "retry", str(pub.id)])

    assert result.exit_code == 0, result.output
    assert len(orders.seen) == 1
    assert store.pubs[pub.id].completed_at is not None


class CappedScanStore(StubStore):
    """A store with ``find_by_id`` whose ``find_incomplete`` always misses.

    Simulates a real durable store's capped scan window (LIMIT 100): the
    targeted publication sits further back in a large backlog, so
    ``find_incomplete``/``list_dead_lettered`` return nothing for it, but the
    dedicated ``find_by_id`` point lookup still finds it directly.
    """

    async def find_incomplete(self, older_than: timedelta) -> list[EventPublication]:
        return []

    async def find_by_id(self, publication_id: UUID) -> EventPublication | None:
        return self.pubs.get(publication_id)


def test_outbox_retry_uses_direct_lookup_outside_capped_scan_window(make_fake_app, monkeypatch):
    """`outbox retry` must use the store's ``find_by_id`` direct point
    lookup — mirroring ``force_retry`` — rather than only the capped
    ``find_incomplete``/``list_dead_lettered`` scan, which can miss a
    targeted row further back in a large backlog."""
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app(
        {
            "orders": """
                from dataclasses import dataclass
                from modulith import event, listener

                @event
                @dataclass(frozen=True)
                class Ping:
                    value: str

                seen = []

                @listener
                async def on_ping(evt: Ping) -> None:
                    seen.append(evt)
            """
        }
    )
    from modulith.runtime import _runtime

    _runtime.ensure_bootstrapped()
    import fakeapp.orders as orders

    store = CappedScanStore()
    outbox.configure(store=store, serializer=JsonEventSerializer(), start_loop=False)
    pub = EventPublication(
        id=uuid4(),
        payload=JsonEventSerializer().serialize(orders.Ping(value="x")),
        event_type="fakeapp.orders.Ping",
        listener=outbox._listener_id(orders.on_ping),
        published_at=datetime.now(UTC),
    )
    store.pubs[pub.id] = pub

    result = runner.invoke(app, ["outbox", "retry", str(pub.id)])

    assert result.exit_code == 0, result.output
    assert len(orders.seen) == 1
    assert store.pubs[pub.id].completed_at is not None


def test_outbox_dead_letter_lists_dead_publications(make_fake_app, monkeypatch):
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app({"orders": ""})
    store = StubStore()
    now = datetime.now(UTC)
    dead = EventPublication(
        id=uuid4(),
        payload=b"{}",
        event_type="fakeapp.orders.Boom",
        listener="handler",
        published_at=now,
        attempt_count=10,
        last_error="kaboom",
    )
    store.pubs[dead.id] = dead
    # a healthy incomplete one should NOT appear in the dead-letter listing
    store.pubs[uuid4()] = EventPublication(
        id=uuid4(), payload=b"{}", event_type="x", listener="ok", published_at=now
    )
    outbox.configure(store=store, serializer=JsonEventSerializer(), start_loop=False)

    result = runner.invoke(app, ["outbox", "dead-letter"])

    assert result.exit_code == 0, result.output
    assert str(dead.id) in result.output
    assert "kaboom" in result.output


class FailingStore(StubStore):
    """StubStore plus the optional keyset-paged ``find_failing`` capability."""

    async def find_failing(
        self, *, after: tuple[datetime, UUID] | None = None, limit: int = 100
    ) -> list[EventPublication]:
        rows = sorted(
            (p for p in self.pubs.values() if p.completed_at is None and 0 < p.attempt_count < 10),
            key=lambda p: (p.published_at, p.id),
        )
        if after is not None:
            rows = [p for p in rows if (p.published_at, p.id) > after]
        return rows[:limit]


def _failing_pub(**overrides) -> EventPublication:
    fields = dict(
        id=uuid4(),
        payload=b"{}",
        event_type="fakeapp.orders.Boom",
        listener="handler",
        published_at=datetime(2026, 1, 1, 11, 0, tzinfo=UTC),
        attempt_count=3,
        last_error="kaboom",
        last_attempt_at=datetime(2026, 1, 1, 12, 0, tzinfo=UTC),
    )
    fields.update(overrides)
    return EventPublication(**fields)


def test_outbox_failing_lists_failing_publications_with_next_retry(make_fake_app, monkeypatch):
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app({"orders": ""})
    store = FailingStore()
    failing = _failing_pub()  # attempt 3 → 2 ** 2 = 4s after the last attempt
    never_attempted = _failing_pub(attempt_count=0, last_error=None, last_attempt_at=None)
    dead = _failing_pub(attempt_count=10)
    done = _failing_pub(completed_at=datetime(2026, 1, 1, 12, 5, tzinfo=UTC))
    for pub in (failing, never_attempted, dead, done):
        store.pubs[pub.id] = pub
    outbox.configure(store=store, serializer=JsonEventSerializer(), start_loop=False)

    result = runner.invoke(app, ["outbox", "failing"])

    assert result.exit_code == 0, result.output
    lines = [line for line in result.output.splitlines() if str(failing.id) in line]
    assert len(lines) == 1
    for expected in (
        "fakeapp.orders.Boom",
        "listener=handler",
        "attempts=3",
        "last_error=kaboom",
        "next_retry_at=2026-01-01T12:00:04+00:00",
    ):
        assert expected in lines[0]
    for other in (never_attempted, dead, done):
        assert str(other.id) not in result.output


def test_outbox_failing_shows_now_for_a_row_without_timestamps(make_fake_app, monkeypatch):
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app({"orders": ""})
    store = FailingStore()
    undated = _failing_pub(published_at=None, last_attempt_at=None)
    store.pubs[undated.id] = undated
    outbox.configure(store=store, serializer=JsonEventSerializer(), start_loop=False)

    result = runner.invoke(app, ["outbox", "failing"])

    assert result.exit_code == 0, result.output
    lines = [line for line in result.output.splitlines() if str(undated.id) in line]
    assert len(lines) == 1
    assert lines[0].endswith("next_retry_at=now")


def test_outbox_failing_pages_past_one_page(make_fake_app, monkeypatch):
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app({"orders": ""})
    store = FailingStore()
    base = datetime(2026, 1, 1, tzinfo=UTC)
    for i in range(101):
        pub = _failing_pub(published_at=base + timedelta(seconds=i))
        store.pubs[pub.id] = pub
    outbox.configure(store=store, serializer=JsonEventSerializer(), start_loop=False)

    result = runner.invoke(app, ["outbox", "failing"])

    assert result.exit_code == 0, result.output
    assert "101 failing publication(s):" in result.output
    assert all(str(pub_id) in result.output for pub_id in store.pubs)


def test_outbox_failing_with_nothing_failing_says_so(make_fake_app, monkeypatch):
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app({"orders": ""})
    outbox.configure(store=FailingStore(), serializer=JsonEventSerializer(), start_loop=False)

    result = runner.invoke(app, ["outbox", "failing"])

    assert result.exit_code == 0, result.output
    assert "no failing publications" in result.output


def test_outbox_failing_exits_1_for_a_store_without_find_failing(make_fake_app, monkeypatch):
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app({"orders": ""})
    outbox.configure(store=StubStore(), serializer=JsonEventSerializer(), start_loop=False)

    result = runner.invoke(app, ["outbox", "failing"])

    assert result.exit_code == 1
    assert "find_failing" in result.output


@pytest.mark.parametrize(
    ("argv", "method"),
    [(["log"], "find_recent"), (["purge", "--dry-run"], "count_purgeable")],
    ids=["log", "purge-dry-run"],
)
def test_outbox_command_names_the_method_its_store_lacks(make_fake_app, monkeypatch, argv, method):
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app({"orders": ""})
    outbox.configure(store=StubStore(), serializer=JsonEventSerializer(), start_loop=False)

    result = runner.invoke(app, ["outbox", *argv])

    assert result.exit_code == 1
    assert f"StubStore does not implement {method}" in result.stderr


def test_outbox_failing_without_store_errors(make_fake_app, monkeypatch):
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app({"orders": ""})

    result = runner.invoke(app, ["outbox", "failing"])

    assert result.exit_code == 1
    assert result.stderr.splitlines() == [
        "error: no outbox store: the outbox is off, and the default 'memory' outbox persists "
        "nothing.",
        'To turn it on, set [tool.modulith].outbox to "postgres" and outbox_url to the URL of '
        "your database (or MODULITH_OUTBOX and MODULITH_OUTBOX_URL), then run `modulith migrate`.",
    ]


def test_outbox_dead_letter_retry_all_redispatches(make_fake_app, monkeypatch):
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app(
        {
            "orders": """
                from dataclasses import dataclass
                from modulith import event, listener

                @event
                @dataclass(frozen=True)
                class Ping:
                    value: str

                seen = []

                @listener
                async def on_ping(evt: Ping) -> None:
                    seen.append(evt)
            """
        }
    )
    from modulith.runtime import _runtime

    _runtime.ensure_bootstrapped()
    import fakeapp.orders as orders

    store = StubStore()
    outbox.configure(store=store, serializer=JsonEventSerializer(), start_loop=False)
    dead = EventPublication(
        id=uuid4(),
        payload=JsonEventSerializer().serialize(orders.Ping(value="z")),
        event_type="fakeapp.orders.Ping",
        listener=outbox._listener_id(orders.on_ping),
        published_at=datetime.now(UTC),
        attempt_count=10,
    )
    store.pubs[dead.id] = dead

    result = runner.invoke(app, ["outbox", "dead-letter", "--retry-all"])

    assert result.exit_code == 0, result.output
    assert len(orders.seen) == 1
    assert store.pubs[dead.id].completed_at is not None


def test_outbox_dead_letter_retry_all_delivers_the_events_its_listeners_publish(
    make_fake_app, monkeypatch, tmp_path
):
    """A listener that publishes inside a bound session schedules after-commit
    dispatches on the command's event loop. The command waits for them, so the
    cascaded event is delivered and no row is left for a lease to expire on."""
    from sqlalchemy import select
    from sqlalchemy.ext.asyncio import create_async_engine

    from modulith.adapters import postgres_outbox
    from modulith.adapters.postgres_outbox import (
        Base,
        EventPublicationRow,
        PostgresPublicationStore,
    )

    url = f"sqlite+aiosqlite:///{tmp_path / 'app.db'}"
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_OUTBOX", "postgres")
    monkeypatch.setenv("MODULITH_OUTBOX_URL", url)
    make_fake_app(
        {
            "orders": """
                import asyncio
                import os
                from dataclasses import dataclass

                from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

                from modulith import event, listener, publish
                from modulith.adapters.postgres_outbox import bind_session, unbind_session

                @event
                @dataclass(frozen=True)
                class Ping:
                    value: str

                @event
                @dataclass(frozen=True)
                class Pong:
                    value: str

                seen_pong = []

                @listener
                async def on_ping(evt: Ping) -> None:
                    engine = create_async_engine(os.environ["MODULITH_OUTBOX_URL"])
                    async with async_sessionmaker(engine)() as session:
                        token = bind_session(session)
                        try:
                            await publish(Pong(value=evt.value))
                            await session.commit()
                        finally:
                            unbind_session(token)
                    await engine.dispose()

                @listener
                async def on_pong(evt: Pong) -> None:
                    await asyncio.sleep(0.2)
                    seen_pong.append(evt.value)
            """
        }
    )

    async def seed_and_read(seed: bool) -> list[bool]:
        engine = create_async_engine(url)
        try:
            if seed:
                async with engine.begin() as conn:
                    await conn.run_sync(Base.metadata.create_all)
                import fakeapp.orders as orders

                seeder = PostgresPublicationStore(engine=engine, dead_letter_after_attempts=1)
                await seeder.save(
                    EventPublication(
                        id=uuid4(),
                        payload=JsonEventSerializer().serialize(orders.Ping(value="z")),
                        event_type="fakeapp.orders.Ping",
                        listener=outbox._listener_id(orders.on_ping),
                        published_at=datetime.now(UTC),
                        attempt_count=1,
                        last_error="boom",
                    )
                )
                await seeder.dispose()
                return []
            async with engine.connect() as conn:
                rows = (await conn.execute(select(EventPublicationRow))).all()
            return [row.completed_at is not None for row in rows]
        finally:
            await engine.dispose()

    from modulith.runtime import _runtime

    try:
        _runtime.ensure_bootstrapped()
        import fakeapp.orders as orders

        asyncio.run(seed_and_read(seed=True))

        result = runner.invoke(app, ["outbox", "dead-letter", "--retry-all"])

        rows = asyncio.run(seed_and_read(seed=False))
    finally:
        postgres_outbox._reset_for_testing()

    assert result.exit_code == 0, result.output
    assert orders.seen_pong == ["z"]
    assert rows == [True, True]


# ---------------------------------------------------------------------------
# Duration parsing helper
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("30d", timedelta(days=30)),
        ("7d", timedelta(days=7)),
        ("24h", timedelta(hours=24)),
        ("30m", timedelta(minutes=30)),
        ("90s", timedelta(seconds=90)),
    ],
)
def test_parse_duration_valid(text: str, expected: timedelta) -> None:
    assert _parse_duration(text) == expected


@pytest.mark.parametrize(
    "text",
    ["", "30", "abc", "10y", "-5d", "d30", "999999999999999999999d"],
)
def test_parse_duration_invalid(text: str) -> None:
    # The last case is syntactically valid but overflows timedelta's C int —
    # it must surface as ValueError (clean CLI error), not OverflowError.
    with pytest.raises(ValueError):
        _parse_duration(text)


def test_parse_duration_overflow_message_is_clean() -> None:
    with pytest.raises(ValueError, match="too large"):
        _parse_duration("999999999999999999999d")


# ---------------------------------------------------------------------------
# regression: --version, stderr streams, dead-letter flag exclusivity
# ---------------------------------------------------------------------------


def test_version_flag_prints_version() -> None:
    from modulith import __version__

    result = runner.invoke(app, ["--version"])
    assert result.exit_code == 0
    assert "modulith" in result.output
    assert __version__ in result.output


def test_audit_missing_path_error_goes_to_stderr() -> None:
    result = runner.invoke(app, ["audit", "/no/such/path/xyzzy"])
    assert result.exit_code == 1
    assert "does not exist" in result.stderr
    assert "does not exist" not in result.stdout


def test_outbox_purge_overflow_duration_is_clean_cli_error(make_fake_app, monkeypatch) -> None:
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app({"orders": ""})
    outbox.configure(store=StubStore(), serializer=JsonEventSerializer(), start_loop=False)

    result = runner.invoke(app, ["outbox", "purge", "--older-than", "999999999999999999999d"])

    assert result.exit_code == 1
    assert "too large" in result.stderr
    # The fix: a clean ValueError-driven exit, NOT a raw OverflowError traceback.
    assert not isinstance(result.exception, OverflowError)


@pytest.mark.parametrize("older_than", ["800000d", "999999999d"])
def test_outbox_purge_rejects_a_cutoff_before_the_earliest_date(
    older_than: str, make_fake_app, monkeypatch
) -> None:
    """These fit a timedelta, but the cutoff they name (now minus the
    duration) predates year 1, which no store can compute."""
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app({"orders": ""})
    outbox.configure(store=StubStore(), serializer=JsonEventSerializer(), start_loop=False)

    result = runner.invoke(app, ["outbox", "purge", "--older-than", older_than])

    assert result.exit_code == 1, result.output
    assert "too large" in result.stderr


def test_outbox_purge_reports_a_bad_duration_before_a_missing_store(
    make_fake_app, monkeypatch
) -> None:
    """Argument validation precedes environment checks, as in verify."""
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app({"orders": ""})

    result = runner.invoke(app, ["outbox", "purge", "--older-than", "bogus"])

    assert result.exit_code == 1
    assert "invalid duration 'bogus'" in result.stderr
    assert "no outbox store" not in result.stderr


def test_dead_letter_list_and_retry_all_are_mutually_exclusive(make_fake_app, monkeypatch) -> None:
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app({"orders": ""})
    outbox.configure(store=StubStore(), serializer=JsonEventSerializer(), start_loop=False)

    result = runner.invoke(app, ["outbox", "dead-letter", "--list", "--retry-all"])

    assert result.exit_code == 1
    assert "mutually exclusive" in result.stderr


# ---------------------------------------------------------------------------
# regression: W2 audit fixes (G06_cli)
# ---------------------------------------------------------------------------


def test_dev_rejects_unknown_topology(monkeypatch) -> None:
    """A typo'd --topology must error loudly (echoing the actual value),
    not silently launch the process-per-module supervisor."""
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))

    result = runner.invoke(app, ["dev", "myapp:app", "--topology", "sngle"])

    assert result.exit_code == 1
    assert "sngle" in result.stderr
    assert "topology" in result.stderr


def test_run_rejects_unknown_topology(monkeypatch) -> None:
    """`run` validates --topology the same way `dev` does."""
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))

    result = runner.invoke(app, ["run", "myapp:app", "--topology", "processess"])

    assert result.exit_code == 1
    assert "processess" in result.stderr


def test_verify_rejects_unknown_mode(make_fake_app, monkeypatch) -> None:
    """`verify --mode ratchset` must error loudly instead of silently
    taking the strict branch and ignoring the baseline."""
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app({"orders": ""})

    result = runner.invoke(app, ["verify", "--mode", "ratchset"])

    assert result.exit_code == 1
    assert "ratchset" in result.stderr


def test_run_help_names_the_table_workers_replaces() -> None:
    """`run --help` must name the pyproject table ``--workers`` overrides.

    typer renders help through rich, which treats square-bracketed text as a
    style tag and deletes it: unescaped, both the option help and the command
    description read "replaces the pyproject  table entirely" — dropping the
    one fact a user needs before overwriting their worker counts.
    """
    result = runner.invoke(app, ["run", "--help"], env={"COLUMNS": "200"})

    assert result.exit_code == 0, result.output
    # Once in the --workers option help, once in the command description.
    assert result.output.count("[tool.modulith.workers]") == 2


def test_run_workers_json_non_object_is_clean_error(make_fake_app, monkeypatch) -> None:
    """A syntactically-valid but non-object --workers JSON value must be a
    clean CLI error, not an AttributeError traceback."""
    make_fake_app({"orders": ""})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_BROKER", "testbroker")
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))

    result = runner.invoke(
        app, ["run", "myapp:app", "--topology", "processes", "--workers", "[1, 2, 3]"]
    )

    assert result.exit_code == 1
    assert "invalid --workers JSON" in result.stderr
    assert not isinstance(result.exception, AttributeError)


@pytest.mark.parametrize("command", ["run", "dev"])
def test_an_unknown_broker_stops_the_process_topology_before_a_worker_starts(
    make_fake_app, monkeypatch, command: str
) -> None:
    """``broker = "redis"`` started, then every worker with a listener crash-looped."""
    make_fake_app(
        {
            "orders": """
                from dataclasses import dataclass
                from modulith import event, listener

                @event
                @dataclass
                class OrderCreated:
                    order_id: str

                @listener
                async def on_created(event: OrderCreated) -> None: ...
            """,
        }
    )
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_BROKER", "redis")

    async def fake_run_supervised(specs, host, port, **kwargs):
        pytest.fail("must not spawn workers")

    monkeypatch.setattr("modulith.supervisor.run_supervised", fake_run_supervised)

    result = runner.invoke(app, [command, "fakeapp:app", "--topology", "processes"])

    assert result.exit_code == 1, result.output
    (error,) = [line for line in result.stderr.splitlines() if line.startswith("error:")]
    assert "nothing installed delivers broker = 'redis'" in error
    assert "Did you mean 'redis-streams'?" in error


def test_run_workers_json_unknown_module_is_clean_error(make_fake_app, monkeypatch) -> None:
    """A mistyped module name in --workers used to be ignored, leaving the
    intended module on one worker. It must exit 1 naming the bad key and the
    modules that exist."""
    make_fake_app({"orders": "", "inventory": ""})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_BROKER", "testbroker")
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))

    async def fake_run_supervised(specs, host, port, **kwargs):
        pytest.fail("must not spawn workers")

    monkeypatch.setattr("modulith.supervisor.run_supervised", fake_run_supervised)

    result = runner.invoke(
        app, ["run", "myapp:app", "--topology", "processes", "--workers", '{"ordrs": 4}']
    )

    assert result.exit_code == 1, result.output
    assert "ordrs" in result.stderr
    assert "inventory, orders" in result.stderr


def test_dev_isolate_unknown_module_is_clean_error(make_fake_app, monkeypatch) -> None:
    make_fake_app({"orders": "", "inventory": ""})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_BROKER", "testbroker")
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))

    async def fake_run_supervised(specs, host, port, **kwargs):
        pytest.fail("must not spawn workers")

    monkeypatch.setattr("modulith.supervisor.run_supervised", fake_run_supervised)

    result = runner.invoke(app, ["dev", "myapp:app", "--isolate", "ordrs"])

    assert result.exit_code == 1, result.output
    assert "ordrs" in result.stderr
    assert "inventory, orders" in result.stderr


@pytest.mark.parametrize(("command", "option"), [("run", "--workers"), ("dev", "--isolate")])
def test_help_states_that_the_names_must_be_discovered_modules(command, option) -> None:
    result = runner.invoke(app, [command, "--help"], env={"COLUMNS": "200"})

    assert result.exit_code == 0, result.output
    help_text = " ".join(click.unstyle(result.stdout).replace("│", " ").split())
    assert option in help_text
    assert "must name a discovered module" in help_text


@pytest.mark.parametrize("count", ["0", "-3", '"many"', '"2"', "true"])
def test_run_workers_json_bad_count_is_clean_error(count, make_fake_app, monkeypatch) -> None:
    """A bad worker count reached derive_specs_from_config and surfaced as a
    ValueError traceback with exit 2 — while the identical value written to
    [tool.modulith.workers] is a clean exit 1. Same input, same contract:
    positive int, never a bool or a numeric string."""
    make_fake_app({"orders": ""})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_BROKER", "testbroker")
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))

    result = runner.invoke(
        app,
        ["run", "myapp:app", "--topology", "processes", "--workers", f'{{"orders": {count}}}'],
    )

    assert result.exit_code == 1, result.output
    assert "positive integer counts" in result.stderr


@pytest.mark.parametrize(
    ("command", "flags"),
    [
        ("run", ["--workers", '{"orders": 2}']),
        ("run", ["--worker-port-base", "9500"]),
        ("dev", ["--worker-port-base", "9500", "--no-reload"]),
    ],
)
def test_process_only_flags_warn_that_the_single_topology_ignores_them(
    command: str, flags: list[str], make_fake_app, monkeypatch
) -> None:
    make_fake_app({"orders": ""})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    launched = _capture_launched_topology(monkeypatch)

    result = runner.invoke(app, [command, "fakeapp:app", "--topology", "single", *flags])

    assert result.exit_code == 0, result.output
    assert launched == ["single"]
    assert f"warning: {flags[0]} applies to --topology processes only" in result.stderr


def test_run_single_topology_without_process_flags_does_not_warn(
    make_fake_app, monkeypatch
) -> None:
    make_fake_app({"orders": ""})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    launched = _capture_launched_topology(monkeypatch)

    result = runner.invoke(app, ["run", "fakeapp:app", "--topology", "single"])

    assert result.exit_code == 0, result.output
    assert launched == ["single"]
    assert "applies to --topology processes only" not in result.stderr


def test_run_process_topology_config_error_exits_one(make_fake_app, monkeypatch) -> None:
    """A ConfigurationError raised inside run_supervised used to escape to
    main()'s catch-all: a raw traceback and exit 2, which CI reads as a
    modulith crash rather than the user's own bad configuration."""
    make_fake_app({"orders": ""})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_BROKER", "testbroker")
    monkeypatch.setenv("MODULITH_PROXY_MAX_BODY_BYTES", "10MB")
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))

    result = runner.invoke(
        app, ["run", "myapp:app", "--topology", "processes", "--port", str(_free_port())]
    )

    assert result.exit_code == 1, result.output
    assert "MODULITH_PROXY_MAX_BODY_BYTES" in result.stderr
    assert "Traceback" not in result.stderr


def test_outbox_retry_unknown_id_errors(make_fake_app, monkeypatch) -> None:
    """Retrying a nonexistent publication must exit 1 with a 'not found'
    message, not print unconditional success."""
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app({"orders": ""})
    outbox.configure(store=StubStore(), serializer=JsonEventSerializer(), start_loop=False)

    result = runner.invoke(app, ["outbox", "retry", str(uuid4())])

    assert result.exit_code == 1
    assert "not found" in result.stderr
    assert result.stdout == "outbox database: behind StubStore\n"


@pytest.fixture
def two_orders_one_declined(make_fake_app, monkeypatch) -> tuple[StubStore, UUID, UUID]:
    """A store holding an event whose listener delivers it, and one whose
    listener raises: their ids, in that order."""
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app(
        {
            "orders": """
                from dataclasses import dataclass
                from modulith import event, listener

                @event
                @dataclass(frozen=True)
                class Ping:
                    value: str

                @listener
                async def on_ping(evt: Ping) -> None:
                    if evt.value == "bad":
                        raise RuntimeError("card declined")
            """
        }
    )
    from modulith.runtime import _runtime

    _runtime.ensure_bootstrapped()
    import fakeapp.orders as orders

    store = StubStore()
    outbox.configure(store=store, serializer=JsonEventSerializer(), start_loop=False)
    for value in ("good", "bad"):
        pub = EventPublication(
            id=uuid4(),
            payload=JsonEventSerializer().serialize(orders.Ping(value=value)),
            event_type="fakeapp.orders.Ping",
            listener=outbox._listener_id(orders.on_ping),
            published_at=datetime.now(UTC),
        )
        store.pubs[pub.id] = pub
    good, bad = store.pubs
    return store, good, bad


def test_outbox_retry_whose_listener_fails_prints_its_error_and_exits_1(
    two_orders_one_declined,
) -> None:
    """The command printed "requested retry" and exited 0 when the listener
    raised again, so a script took the event for delivered."""
    store, good, bad = two_orders_one_declined

    delivered = runner.invoke(app, ["outbox", "retry", str(good)])
    failed = runner.invoke(app, ["outbox", "retry", str(bad)])

    assert delivered.exit_code == 0
    assert delivered.stdout.endswith(f"\ndelivered publication {good}\n")
    assert (failed.exit_code, failed.stdout) == (1, "outbox database: behind StubStore\n")
    assert f"error: publication {bad} failed again: RuntimeError: card declined" in failed.stderr
    assert store.pubs[bad].completed_at is None


def test_outbox_retry_all_counts_what_failed_again_and_exits_1(two_orders_one_declined) -> None:
    """``--retry-all`` printed how many rows it resubmitted and exited 0,
    whether or not their listeners failed again."""
    store, good, bad = two_orders_one_declined
    for pub in store.pubs.values():
        pub.attempt_count = 10

    first = runner.invoke(app, ["outbox", "dead-letter", "--retry-all"])
    nothing_dead = runner.invoke(app, ["outbox", "dead-letter", "--retry-all"])
    store.pubs[bad].payload = store.pubs[good].payload
    store.pubs[bad].attempt_count = 10
    fixed = runner.invoke(app, ["outbox", "dead-letter", "--retry-all"])

    assert first.exit_code == 1
    assert first.stdout == (
        "outbox database: behind StubStore\n"
        f"  {good}  fakeapp.orders.Ping  listener=fakeapp.orders.on_ping  delivered\n"
        f"  {bad}  fakeapp.orders.Ping  listener=fakeapp.orders.on_ping  "
        "failed again: RuntimeError: card declined\n"
        "resubmitted 2 dead-lettered publication(s)\n"
    )
    assert "error: 1 of 2 failed again." in first.stderr
    assert (nothing_dead.exit_code, nothing_dead.stdout) == (
        0,
        "outbox database: behind StubStore\nresubmitted 0 dead-lettered publication(s)\n",
    )
    assert fixed.exit_code == 0
    assert fixed.stdout.endswith("  delivered\nresubmitted 1 dead-lettered publication(s)\n")


class PeerHoldsEveryClaimStore(CappedScanStore):
    """``claim_publication`` finds every row claimed by a live peer."""

    async def find_dead_lettered(self) -> list[EventPublication]:
        return [pub for pub in self.pubs.values() if pub.attempt_count >= 10]

    async def claim_publication(
        self, publication_id: UUID, *, owner: str, lease_seconds: float
    ) -> EventPublication | None:
        return None


def test_outbox_retry_of_a_row_a_peer_holds_exits_1_and_says_it_was_left_to_its_holder(
    make_fake_app, monkeypatch
) -> None:
    """A row a live peer's claim holds is not delivered, so the command exits 1
    like the not-found path: a script must not read it as a retry."""
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app({"orders": ""})
    store = PeerHoldsEveryClaimStore()
    outbox.configure(store=store, serializer=JsonEventSerializer(), start_loop=False)
    pub = EventPublication(
        id=uuid4(),
        payload=b"{}",
        event_type="fakeapp.orders.Ping",
        listener="handler",
        published_at=datetime.now(UTC),
    )
    store.pubs[pub.id] = pub

    result = runner.invoke(app, ["outbox", "retry", str(pub.id)])

    assert result.exit_code == 1
    pub.attempt_count = 10
    retry_all = runner.invoke(app, ["outbox", "dead-letter", "--retry-all"])

    assert (retry_all.exit_code, retry_all.stdout) == (
        0,
        "outbox database: behind PeerHoldsEveryClaimStore\n"
        f"  {pub.id}  fakeapp.orders.Ping  listener=handler  "
        "not attempted: another process holds it and delivers it\n"
        "resubmitted 0 dead-lettered publication(s)\n",
    )
    assert "left to its holder" in result.stderr
    assert str(pub.id) in result.stderr
    assert result.stdout == "outbox database: behind PeerHoldsEveryClaimStore\n"
    assert store.pubs[pub.id].completed_at is None


def test_dev_empty_app_module_is_clean_error(monkeypatch) -> None:
    """An empty app_module must be a clean CLI error, not an unhandled
    `ValueError: Empty module name` traceback."""
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))

    result = runner.invoke(app, ["dev", "", "--topology", "processes"])

    assert result.exit_code == 1
    assert "app module" in result.stderr.lower()
    assert not isinstance(result.exception, ValueError)


def test_dead_letter_flag_conflict_reported_before_store_precondition(
    make_fake_app, monkeypatch
) -> None:
    """The --list/--retry-all conflict is an argument error and must be
    reported even when no outbox store is configured."""
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app({"orders": ""})
    # Deliberately no outbox.configure(): the store precondition would fail.

    result = runner.invoke(app, ["outbox", "dead-letter", "--list", "--retry-all"])

    assert result.exit_code == 1
    assert "mutually exclusive" in result.stderr
    assert "no outbox store" not in result.stderr


def test_outbox_store_error_does_not_prescribe_already_set_config(
    make_fake_app, monkeypatch
) -> None:
    """The missing-store error must not send a configured user in a circle.

    A durable adapter is already named, so "set [tool.modulith].outbox =
    'postgres'" is a dead end: the value selects an adapter, it never binds a
    store. The message has to name the real cause — nothing called
    ``outbox.configure()`` in *this* process — and the real remedy.
    """
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_OUTBOX", "postgres")
    make_fake_app({"orders": ""})
    # Deliberately no outbox.configure(): this is the state the message describes.

    result = runner.invoke(app, ["outbox", "status"])

    assert result.exit_code == 1
    assert "outbox = 'postgres'" not in result.stderr
    assert "no store is bound in this process" in result.stderr
    assert "outbox.configure(" in result.stderr
    assert "MODULITH_OUTBOX_URL" in result.stderr


def test_outbox_store_error_with_discovery_off_points_at_auto_discover(
    make_fake_app, monkeypatch
) -> None:
    """With auto_discover off, bootstrap binds no store and imports no module.

    outbox_url is already set, and an import-time ``outbox.configure()`` never
    runs in a process that imports nothing, so neither is the remedy.
    """
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_OUTBOX", "postgres")
    monkeypatch.setenv("MODULITH_OUTBOX_URL", "postgresql+asyncpg://u:p@localhost/db")
    monkeypatch.setenv("MODULITH_AUTO_DISCOVER", "false")
    make_fake_app({"orders": ""})

    result = runner.invoke(app, ["outbox", "status"])

    assert result.exit_code == 1
    assert "auto_discover is off" in result.stderr
    assert "MODULITH_AUTO_DISCOVER=true" in result.stderr
    assert "Set [tool.modulith].outbox_url" not in result.stderr
    assert "module import time" not in result.stderr


def test_outbox_store_error_with_discovery_off_names_the_plugin_route(
    make_fake_app, monkeypatch
) -> None:
    """Bootstrap loads entry-point plugins even with auto_discover off, so the
    message must say it imports none of *your* modules itself and offer the
    plugin import as the second way to bind a store."""
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_OUTBOX", "postgres")
    monkeypatch.setenv("MODULITH_AUTO_DISCOVER", "false")
    make_fake_app({"orders": ""})

    result = runner.invoke(app, ["outbox", "status"])

    assert result.exit_code == 1
    stderr = " ".join(result.stderr.split())
    assert "bootstrap itself imports none of your modules" in stderr
    assert "MODULITH_AUTO_DISCOVER=true" in stderr
    assert "bind the store from an entry-point plugin's import" in stderr


def test_outbox_status_uses_store_built_from_outbox_url(make_fake_app, monkeypatch, tmp_path):
    from sqlalchemy.ext.asyncio import create_async_engine

    from modulith.adapters.postgres_outbox import Base

    url = f"sqlite+aiosqlite:///{tmp_path / 'app.db'}"

    async def create_schema() -> None:
        engine = create_async_engine(url)
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        await engine.dispose()

    asyncio.run(create_schema())
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_OUTBOX", "postgres")
    monkeypatch.setenv("MODULITH_OUTBOX_URL", url)
    make_fake_app({"orders": ""})

    result = runner.invoke(app, ["outbox", "status"])

    assert (result.exit_code, result.output.splitlines()[:1]) == (0, ["incomplete:    0"])


_OUTBOX_ENV = {"MODULITH_OUTBOX": "postgres"}
_DATABASE_BROKER_ENV = {"MODULITH_TOPOLOGY": "processes", "MODULITH_BROKER": "database"}


@pytest.mark.parametrize(
    ("env", "named"),
    [
        (
            {**_OUTBOX_ENV, "MODULITH_OUTBOX_URL": "postgres://alice:TOPSECRET@db:5432/app"},
            "MODULITH_OUTBOX_URL uses postgres://, which SQLAlchemy does not know",
        ),
        (
            {
                **_OUTBOX_ENV,
                "MODULITH_OUTBOX_URL": "postgresql+psycopg2://alice:TOPSECRET@db:5432/app",
            },
            "MODULITH_OUTBOX_URL uses postgresql+psycopg2://",
        ),
        (
            {**_OUTBOX_ENV, "MODULITH_OUTBOX_URL": "localhost:5432/app"},
            "MODULITH_OUTBOX_URL is not a valid database URL",
        ),
        (
            {
                **_OUTBOX_ENV,
                "MODULITH_OUTBOX_URL": "postgresql+psycopg2://alice:x/TOPSECRET@db:5432/app",
            },
            "MODULITH_OUTBOX_URL uses postgresql+psycopg2://",
        ),
        (
            {
                **_OUTBOX_ENV,
                "MODULITH_OUTBOX_URL": "postgresql+psycopg2://alice:8/TOPSECRET@db:5432/app",
            },
            "outbox_url (env MODULITH_OUTBOX_URL) cannot be read as written",
        ),
        (
            {**_DATABASE_BROKER_ENV, "MODULITH_BROKER_URL": "postgres://alice:TOPSECRET@db/app"},
            "Use postgresql+asyncpg:// instead",
        ),
        (
            {
                **_DATABASE_BROKER_ENV,
                "MODULITH_BROKER_URL": "postgresql+psycopg2://alice:TOPSECRET@db/app",
            },
            "psycopg2",
        ),
    ],
    ids=[
        "outbox-heroku-scheme",
        "outbox-sync-driver",
        "outbox-unparsable",
        "outbox-raw-slash-in-password",
        "outbox-password-read-as-a-port",
        "broker-heroku-scheme",
        "broker-sync-driver",
    ],
)
def test_an_unusable_database_url_is_a_one_line_error(
    env: dict[str, str], named: str, make_fake_app, monkeypatch
) -> None:
    """An unknown dialect, a driver that is not installed or an unparsable
    URL is a configuration error: exit 1 with a message, never the internal
    error's traceback and exit 2, and never the password."""
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    make_fake_app({"orders": ""})

    result = runner.invoke(app, ["verify"])

    assert result.exit_code == 1, result.output
    assert isinstance(result.exception, SystemExit), result.exception
    assert "error:" in result.stderr
    assert named in result.stderr
    assert "TOPSECRET" not in result.output


@pytest.mark.parametrize(
    ("source", "error"),
    [
        ("import missing_dep_xyz  # noqa: F401\n", "No module named 'missing_dep_xyz'"),
        (
            "from sqlalchemy import create_engine\ncreate_engine('nosuchdialect://x')\n",
            "NoSuchModuleError",
        ),
    ],
    ids=["missing-dependency", "sqlalchemy-error"],
)
def test_a_plugin_s_own_import_error_keeps_its_traceback(
    source: str, error: str, make_fake_app, monkeypatch, tmp_path, capsys
) -> None:
    """Only an error SQLAlchemy raises while modulith builds an engine from a
    configured URL is the URL's fault: a third-party plugin's import failure
    must still name the plugin's file, not blame the broker and outbox URLs."""
    import sys

    from modulith.cli import main

    dist_info = tmp_path / "brokenplug-1.0.dist-info"
    dist_info.mkdir()
    (dist_info / "METADATA").write_text("Metadata-Version: 2.1\nName: brokenplug\nVersion: 1.0\n")
    (dist_info / "entry_points.txt").write_text("[modulith]\nbrokenplug = brokenplug_mod\n")
    (tmp_path / "brokenplug_mod.py").write_text(source)
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app({"orders": ""})
    monkeypatch.setattr(sys, "argv", ["modulith", "verify"])
    monkeypatch.delitem(sys.modules, "brokenplug_mod", raising=False)

    with pytest.raises(SystemExit) as excinfo:
        main()

    err = capsys.readouterr().err
    assert excinfo.value.code == 2, err
    assert "broker and outbox URLs" not in err
    assert f'File "{tmp_path / "brokenplug_mod.py"}"' in err, err
    assert error in err


@pytest.mark.parametrize(
    "command",
    [
        ["outbox", "status"],
        ["outbox", "failing"],
        ["broker", "dead-letter"],
        ["broker", "drop-group", "modulith-gone", "--yes"],
    ],
)
def test_a_database_that_refuses_connections_is_a_one_line_error(
    command: list[str], make_fake_app, monkeypatch
) -> None:
    from conftest import _free_port

    _point_both_stores_at(
        f"postgresql+asyncpg://alice:TOPSECRET@127.0.0.1:{_free_port()}/app", monkeypatch
    )
    make_fake_app({"orders": ""})

    result = runner.invoke(app, command)

    assert result.exit_code == 1, result.output
    assert isinstance(result.exception, SystemExit), result.exception
    store = "outbox database" if command[0] == "outbox" else "database broker at"
    assert f"error: cannot use the {store} postgresql" in result.stderr
    assert "TOPSECRET" not in result.output


def _point_both_stores_at(url: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """Configure fakeapp's outbox and database broker on ``url``."""
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    for key, value in {**_OUTBOX_ENV, **_DATABASE_BROKER_ENV}.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("MODULITH_OUTBOX_URL", url)
    monkeypatch.setenv("MODULITH_BROKER_URL", url)


@pytest.mark.parametrize(
    "command", [["outbox", "status"], ["outbox", "failing"], ["broker", "dead-letter"]]
)
def test_an_asyncpg_url_with_sslmode_is_a_one_line_error_naming_ssl(
    command: list[str], make_fake_app, monkeypatch
) -> None:
    """Managed Postgres hosts hand out libpq's ``?sslmode=require``, which
    asyncpg's connect() rejects with a TypeError before it opens a socket."""
    _point_both_stores_at(
        "postgresql+asyncpg://alice:TOPSECRET@127.0.0.1:5432/app?sslmode=require", monkeypatch
    )
    make_fake_app({"orders": ""})

    result = runner.invoke(app, command)

    assert result.exit_code == 1, result.output
    assert isinstance(result.exception, SystemExit), result.exception
    assert "error: cannot connect: TypeError:" in result.stderr
    assert "asyncpg takes ssl=require" in result.stderr
    assert "TOPSECRET" not in result.output


def test_a_redis_server_that_refuses_connections_is_a_one_line_error(
    make_fake_app, monkeypatch
) -> None:
    from conftest import _free_port

    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_TOPOLOGY", "processes")
    monkeypatch.setenv("MODULITH_BROKER", "redis-streams")
    monkeypatch.setenv("REDIS_URL", f"redis://:TOPSECRET@127.0.0.1:{_free_port()}/0")
    make_fake_app({"orders": ""})

    result = runner.invoke(app, ["broker", "dead-letter"])

    assert result.exit_code == 1, result.output
    assert isinstance(result.exception, SystemExit), result.exception
    assert "error: cannot use the redis-streams broker at redis://" in result.stderr
    assert ": ConnectionError:" in result.stderr
    assert "TOPSECRET" not in result.output


@pytest.mark.parametrize(
    ("setting", "url"),
    [
        # redis-py ends the netloc at a raw "/" and quotes the text before it
        # in its port error, or reads digits there as the port of localhost.
        ("REDIS_URL", "redis://:SECa/SECb@127.0.0.1:1/0"),
        ("REDIS_URL", "redis://:SECa SECb/x@127.0.0.1:1/0"),
        ("REDIS_URL", "redis://:54321/SECb@127.0.0.1:1/0"),
        ("MODULITH_BROKER_URL", "redis://:54321?SECb@127.0.0.1:1/0"),
        # A password written without "@host" after it is read as the port.
        ("REDIS_URL", "redis://cache:SECa/0"),
    ],
)
def test_a_redis_url_redis_py_would_misread_is_a_one_line_error_without_the_password(
    setting: str, url: str, make_fake_app, monkeypatch
) -> None:
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_TOPOLOGY", "processes")
    monkeypatch.setenv("MODULITH_BROKER", "redis-streams")
    monkeypatch.delenv("REDIS_URL", raising=False)
    monkeypatch.setenv(setting, url)
    make_fake_app({"orders": ""})

    result = runner.invoke(app, ["broker", "dead-letter"])

    assert result.exit_code == 1, result.output
    assert isinstance(result.exception, SystemExit), result.exception
    assert result.stderr.startswith(f"error: {setting} cannot be read as written"), result.stderr
    assert len(result.stderr.splitlines()) == 1, result.stderr
    assert "SEC" not in result.output
    assert "54321" not in result.output


@pytest.mark.parametrize(
    ("url", "shown"),
    [
        ("http://127.0.0.1:1/0", "http://127.0.0.1:1/0"),
        ("redis://127.0.0.1:1/0?socket_timeout=abc", "redis://127.0.0.1:1/0?***"),
        ("redis://[::1/0", "<redacted broker URL>"),
        ("redis://:SECa[SECb@127.0.0.1:1/0", "<redacted broker URL>"),
        ("redis://127.0.0.1:99999/0", "<redacted broker URL>"),
        # urllib quotes the whole netloc when NFKC normalization turns a
        # character into "/", "?", "#", "@" or ":" (here "℀" into "a/c").
        ("redis://:SECa℀SECb@127.0.0.1:1/0", "<redacted broker URL>"),
    ],
)
def test_a_redis_url_redis_py_cannot_parse_is_a_one_line_error(
    url: str, shown: str, make_fake_app, monkeypatch
) -> None:
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_TOPOLOGY", "processes")
    monkeypatch.setenv("MODULITH_BROKER", "redis-streams")
    monkeypatch.setenv("REDIS_URL", url)
    make_fake_app({"orders": ""})

    result = runner.invoke(app, ["broker", "dead-letter"])

    assert result.exit_code == 1, result.output
    assert isinstance(result.exception, SystemExit), result.exception
    assert result.stderr.startswith(f"error: REDIS_URL is not a valid Redis URL: {shown}. ")
    assert "Expected redis://[user:password@]host[:port][/db]" in result.stderr
    assert len(result.stderr.splitlines()) == 1, result.stderr
    assert "SEC" not in result.output


@pytest.mark.parametrize(
    ("command", "env"),
    [
        (["outbox", "status"], {"MODULITH_OUTBOX": "postgres"}),
        (["broker", "dead-letter"], {"MODULITH_TOPOLOGY": "processes"}),
        (["info"], {"MODULITH_TOPOLOGY": "processes"}),
        # Its store line prints before it connects.
        (["broker", "drop-group", "modulith-orders", "--yes"], {"MODULITH_TOPOLOGY": "processes"}),
    ],
)
@pytest.mark.parametrize(
    "url",
    [
        "postgresql+psycopg://app:SECa@SECb@127.0.0.1:1/app",
        # With no password, SQLAlchemy reads "1/app?application_name=me" as one
        # and the rest of the query as the host.
        "postgresql+asyncpg://app@127.0.0.1:1/app?application_name=me@SECa&password=SECb",
    ],
)
def test_a_database_url_sqlalchemy_would_misread_is_a_one_line_error_without_the_password(
    url: str, command: list[str], env: dict[str, str], make_fake_app, monkeypatch
) -> None:
    """SQLAlchemy ends a password at its first "@" and reads the rest as the
    host, which psycopg and PyMySQL quote when it does not resolve."""
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    setting = "outbox_url" if command[0] == "outbox" else "MODULITH_BROKER_URL"
    monkeypatch.setenv("MODULITH_OUTBOX_URL" if setting == "outbox_url" else setting, url)
    make_fake_app({"orders": ""})

    result = runner.invoke(app, command)

    assert result.exit_code == 1, result.output
    assert isinstance(result.exception, SystemExit), result.exception
    assert result.stderr.startswith(f"error: {setting}"), result.stderr
    assert "Percent-encode" in result.stderr
    assert len(result.stderr.splitlines()) == 1, result.stderr
    assert "SEC" not in result.output


@pytest.mark.parametrize(
    ("command", "env"),
    [
        (["outbox", "status"], {"MODULITH_OUTBOX": "postgres"}),
        (["broker", "dead-letter"], {"MODULITH_TOPOLOGY": "processes"}),
        (["info"], {"MODULITH_TOPOLOGY": "processes"}),
    ],
)
@pytest.mark.parametrize(
    "url", ["postgresql+asyncpg://app:SECa", "mysql+aiomysql://app:SECa SECb/app"]
)
def test_a_database_url_whose_port_is_not_a_number_is_a_one_line_error_without_it(
    url: str, command: list[str], env: dict[str, str], make_fake_app, monkeypatch
) -> None:
    """SQLAlchemy reads a password written without "@host" as the port and
    quotes it in its ``int()`` error."""
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    setting = "outbox_url" if command[0] == "outbox" else "MODULITH_BROKER_URL"
    monkeypatch.setenv("MODULITH_OUTBOX_URL" if setting == "outbox_url" else setting, url)
    make_fake_app({"orders": ""})

    result = runner.invoke(app, command)

    assert result.exit_code == 1, result.output
    assert isinstance(result.exception, SystemExit), result.exception
    assert result.stderr.startswith(f"error: {setting}"), result.stderr
    assert "port is not a number" in result.stderr
    assert len(result.stderr.splitlines()) == 1, result.stderr
    assert "SEC" not in result.output


@pytest.mark.parametrize(
    "url",
    [
        "mysql+pymysql://app:SECa@SECb@127.0.0.1:1/app",
        # With no password, SQLAlchemy reads "1/app?user=app&password=SECa" as one.
        "postgresql+psycopg://127.0.0.1:1/app?user=app&password=SECa@SECb",
        "mysql+pymysql://app@127.0.0.1:1/app?application_name=me@box&password=SECa",
        # A port that is not a number, here a password written without "@host".
        "postgresql+psycopg://app:SECa",
        "postgresql://alice:s3cret@127.0.0.1:SECa/db",
    ],
)
def test_migrate_refuses_a_url_sqlalchemy_would_misread_without_showing_it(
    url: str, tmp_path, monkeypatch
) -> None:
    _migrate_project(tmp_path, monkeypatch)

    result = runner.invoke(app, ["migrate", "--url", url])

    assert result.exit_code == 1, result.output
    assert result.stderr.startswith("error: --url cannot be read as written"), result.stderr
    assert len(result.stderr.splitlines()) == 1, result.stderr
    assert "SEC" not in result.output


def test_migrate_under_a_held_sqlite_lock_is_one_line_with_the_lock_hint(
    tmp_path, monkeypatch
) -> None:
    """As for the other commands that open a store: another process holding
    the write lock past the busy wait is an operational condition."""
    db = tmp_path / "app.db"
    _migrate_project(tmp_path, monkeypatch)
    holder = sqlite3.connect(db, isolation_level=None)
    holder.execute("BEGIN EXCLUSIVE")
    try:
        result = runner.invoke(app, ["migrate", "--url", f"sqlite:///{db}?timeout=0.1"])
    finally:
        holder.close()

    assert result.exit_code == 1, result.output
    assert isinstance(result.exception, SystemExit), result.exception
    assert result.stderr.startswith(f"error: migration failed on sqlite:///{db}"), result.stderr
    assert "database is locked" in result.stderr
    assert result.stderr.endswith(
        ". Another process holds its write lock past the busy wait; retry once it is done, "
        "or stop that process\n"
    ), result.stderr
    assert len(result.stderr.splitlines()) == 1, result.stderr


@pytest.mark.parametrize("command", [["outbox", "status"], ["outbox", "failing"]])
def test_an_outbox_that_was_never_migrated_says_to_run_migrate(
    command: list[str], make_fake_app, monkeypatch, tmp_path
) -> None:
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_OUTBOX", "postgres")
    monkeypatch.setenv("MODULITH_OUTBOX_URL", f"sqlite+aiosqlite:///{tmp_path / 'empty.db'}")
    make_fake_app({"orders": ""})

    result = runner.invoke(app, command)

    assert result.exit_code == 1, result.output
    assert isinstance(result.exception, SystemExit), result.exception
    assert "the outbox tables in sqlite:///" in result.stderr
    assert "are missing" in result.stderr
    assert "modulith migrate" in result.stderr
    assert len(result.stderr.splitlines()) == 1, result.stderr


def test_an_error_in_a_store_command_s_own_code_keeps_its_traceback(
    outbox_url_app, monkeypatch
) -> None:
    """Only a failure to connect is the user's to fix: a TypeError raised by
    modulith once the database answered is a bug, so it stays an exception."""
    from modulith.adapters.postgres_outbox import PostgresPublicationStore

    count_open = PostgresPublicationStore.count_open

    async def count_open_then_raise(self, *args, **kwargs):
        await count_open(self, *args, **kwargs)  # the database was reached
        raise TypeError("a bug in modulith")

    monkeypatch.setattr(PostgresPublicationStore, "count_open", count_open_then_raise)

    result = runner.invoke(app, ["outbox", "status"])

    assert isinstance(result.exception, TypeError), result.output


def test_outbox_status_counts_rows_whose_listener_no_module_registers(
    make_fake_app, monkeypatch, tmp_path
):
    """A row naming a listener no module registers (renamed or removed) is
    never delivered or charged by a process-per-module worker. The CLI imports
    every module, so it can tell such a row from that of a listener registered
    at import, and counts it per listener id; broker-route rows belong to no
    listener. It never runs the app's lifespan, so a listener registered there
    is counted too although the app delivers its rows: the output says so
    rather than calling every counted row's listener gone."""
    from sqlalchemy.ext.asyncio import create_async_engine

    from modulith.adapters.postgres_outbox import Base, PostgresPublicationStore

    url = f"sqlite+aiosqlite:///{tmp_path / 'app.db'}"
    listeners = [
        "fakeapp.orders.on_ping",
        "fakeapp.orders.on_ping_v1",
        "fakeapp.orders.on_ping_v1",
        "fakeapp.orders.on_ping_in_lifespan",
        outbox._BROKER_ROUTE_LISTENER_PREFIX + "redis:events",
    ]

    async def seed() -> None:
        engine = create_async_engine(url)
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        store = PostgresPublicationStore(engine=engine)
        for listener in listeners:
            await store.save(
                EventPublication(
                    id=uuid4(),
                    payload=b'{"value": "x"}',
                    event_type="fakeapp.orders.Ping",
                    listener=listener,
                    published_at=datetime.now(UTC),
                )
            )
        await engine.dispose()

    asyncio.run(seed())
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_OUTBOX", "postgres")
    monkeypatch.setenv("MODULITH_OUTBOX_URL", url)
    make_fake_app(
        {
            "orders": """
                from dataclasses import dataclass
                from modulith import event, listener

                @event
                @dataclass(frozen=True)
                class Ping:
                    value: str

                @listener
                async def on_ping(evt: Ping) -> None:
                    pass

                async def on_ping_in_lifespan(evt: Ping) -> None:
                    pass
            """
        }
    )

    result = runner.invoke(app, ["outbox", "status"])

    assert result.exit_code == 0, result.output
    assert result.output.splitlines() == [
        "incomplete:    5",
        "completed:     0",
        "dead-lettered: 0",
        "no listener:   3",
        "  fakeapp.orders.on_ping_in_lifespan: 1",
        "  fakeapp.orders.on_ping_v1: 2",
        "No module registers these listeners as it is imported. One registered later, "
        "such as in the app's lifespan, is listed too: check that no running process "
        "delivers a listener's rows before removing them.",
    ]


def test_outbox_status_adds_no_note_when_every_listener_is_registered(
    make_fake_app, monkeypatch, tmp_path
):
    from sqlalchemy.ext.asyncio import create_async_engine

    from modulith.adapters.postgres_outbox import Base

    url = f"sqlite+aiosqlite:///{tmp_path / 'app.db'}"

    async def create() -> None:
        engine = create_async_engine(url)
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        await engine.dispose()

    asyncio.run(create())
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_OUTBOX", "postgres")
    monkeypatch.setenv("MODULITH_OUTBOX_URL", url)
    make_fake_app({"orders": ""})

    result = runner.invoke(app, ["outbox", "status"])

    assert result.exit_code == 0, result.output
    assert result.output.splitlines()[-1] == "no listener:   0"


def _undefined_helper() -> None:
    raise NameError("name 'undefined_helper' is not defined")


@pytest.mark.parametrize(
    ("identifier", "options", "style"),
    [
        ("connect", {}, "plain"),
        ("connect", {"once": True}, "plain"),
        ("do_connect", {}, "plain"),
        ("connect", {"named": True}, "plain"),
        ("first_connect", {}, "plain"),
        ("engine_connect", {}, "plain"),
        ("checkout", {}, "plain"),
        ("connect", {}, "helper"),
        ("connect", {}, "wraps"),
        ("connect", {}, "sql"),
        ("connect", {"once": True}, "sql"),
        ("first_connect", {}, "sql"),
    ],
    ids=[
        "connect",
        "connect-once",
        "do-connect",
        "connect-named",
        "first-connect",
        "engine-connect",
        "pool-checkout",
        "helper",
        "wraps",
        "sql",
        "connect-once-sql",
        "first-connect-sql",
    ],
)
def test_a_bug_in_the_application_s_connect_listener_keeps_its_traceback(
    outbox_url_app, identifier: str, options: dict[str, bool], style: str
) -> None:
    """The application's own ``connect`` listener (the usual SQLite PRAGMA
    hook) or ``do_connect`` one (SQLAlchemy's hook for a fresh token) runs
    while a connection opens, but its error is the application's bug, not a
    database that could not be reached, however SQLAlchemy calls it
    (``once=True`` and ``named=True`` wrap it in SQLAlchemy helpers),
    wherever in the application's code it raises, and when its own SQL
    fails in the driver."""
    import functools
    import gc

    from sqlalchemy import event
    from sqlalchemy.engine import Engine
    from sqlalchemy.exc import DBAPIError, SAWarning
    from sqlalchemy.pool import Pool

    def hook(*args: Any, **_kwargs: object) -> None:
        if style == "helper":
            _undefined_helper()
        if style == "sql":
            args[0].cursor().execute("SELECT nosuchfunc()")
        raise NameError("name 'undefined_helper' is not defined")

    def wrapper(*args: object, **kwargs: object) -> None:
        hook(*args, **kwargs)

    listener = functools.wraps(hook)(wrapper) if style == "wraps" else hook
    target = Pool if identifier == "checkout" else Engine
    event.listen(target, identifier, listener, **options)
    try:
        result = runner.invoke(app, ["outbox", "status"])
    finally:
        event.remove(target, identifier, listener)

    expected = DBAPIError if style == "sql" else NameError
    assert isinstance(result.exception, expected), result.output
    assert "could not reach" not in result.output
    if identifier == "engine_connect":
        # SQLAlchemy never returns the connection that Connection() checked out
        # when an engine_connect listener raises; collect it here, not in a later test.
        with pytest.warns(SAWarning, match="non-checked-in connection"):
            del result
            gc.collect()


def test_a_refused_connection_stays_one_line_with_healthy_connect_listeners(
    make_fake_app, monkeypatch
) -> None:
    """A ``do_connect`` listener runs, and returns, before the driver is
    called: the refusal is still the server's."""
    from sqlalchemy import event
    from sqlalchemy.engine import Engine

    from conftest import _free_port

    def hook(*_args: object) -> None:
        pass

    _point_both_stores_at(
        f"postgresql+asyncpg://alice:TOPSECRET@127.0.0.1:{_free_port()}/app", monkeypatch
    )
    make_fake_app({"orders": ""})
    event.listen(Engine, "do_connect", hook)
    event.listen(Engine, "connect", hook)
    try:
        result = runner.invoke(app, ["outbox", "status"])
    finally:
        event.remove(Engine, "do_connect", hook)
        event.remove(Engine, "connect", hook)

    assert result.exit_code == 1, result.output
    assert isinstance(result.exception, SystemExit), result.exception
    assert result.stderr.startswith("error: cannot use the outbox database postgresql")
    assert len(result.stderr.splitlines()) == 1, result.stderr


def test_a_refused_connection_through_a_third_party_connect_wrapper_stays_one_line(
    make_fake_app, monkeypatch, tmp_path
) -> None:
    """Instrumentation libraries wrap the driver's connect function; the
    refusal still raises in the driver, whichever package called it."""
    import importlib

    from conftest import _free_port

    asyncpg = importlib.import_module("asyncpg")  # it ships no type information
    (tmp_path / "wrapper_lib").mkdir()
    (tmp_path / "wrapper_lib" / "instrumentor.py").write_text(
        "import functools\n\n\n"
        "def instrument(original):\n"
        "    @functools.wraps(original)\n"
        "    async def traced(*args, **kwargs):\n"
        "        return await original(*args, **kwargs)\n\n"
        "    return traced\n"
    )
    monkeypatch.syspath_prepend(str(tmp_path / "wrapper_lib"))
    monkeypatch.delitem(sys.modules, "instrumentor", raising=False)
    instrumentor = importlib.import_module("instrumentor")
    monkeypatch.setattr(asyncpg, "connect", instrumentor.instrument(asyncpg.connect))
    _point_both_stores_at(
        f"postgresql+asyncpg://alice:TOPSECRET@127.0.0.1:{_free_port()}/app", monkeypatch
    )
    make_fake_app({"orders": ""})

    result = runner.invoke(app, ["outbox", "status"])

    assert result.exit_code == 1, result.output
    assert isinstance(result.exception, SystemExit), result.exception
    assert result.stderr.startswith("error: cannot use the outbox database postgresql")
    assert len(result.stderr.splitlines()) == 1, result.stderr
    assert "TOPSECRET" not in result.output


def test_a_locked_sqlite_store_is_a_one_line_error(outbox_url_app, monkeypatch, tmp_path) -> None:
    """Another process holding the write lock past the busy wait is an
    operational condition, not a bug: one line saying so, exit 1."""
    import sqlite3

    db = tmp_path / "app.db"
    monkeypatch.setenv("MODULITH_OUTBOX_URL", f"sqlite+aiosqlite:///{db}?timeout=0.1")
    holder = sqlite3.connect(db, isolation_level=None)
    holder.execute("BEGIN EXCLUSIVE")
    try:
        result = runner.invoke(app, ["outbox", "status"])
    finally:
        holder.close()

    assert result.exit_code == 1, result.output
    assert isinstance(result.exception, SystemExit), result.exception
    assert "database is locked" in result.stderr
    assert "Another process holds its write lock" in result.stderr
    assert len(result.stderr.splitlines()) == 1, result.stderr


def test_a_locked_shm_broker_store_is_a_one_line_error(
    make_fake_app, monkeypatch, tmp_path
) -> None:
    """The SHM broker's store raises sqlite3's own lock error, not
    SQLAlchemy's, once its busy wait runs out."""
    import sqlite3

    from modulith.adapters._shm_schema import open_database
    from modulith.config import DEFAULT_SHM_BROKER_DB_FILENAME

    state = tmp_path / "state"
    state.mkdir(mode=0o700)
    db = state / DEFAULT_SHM_BROKER_DB_FILENAME
    open_database(str(db), "NORMAL", 10**9).close()
    db.chmod(0o600)
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_TOPOLOGY", "processes")
    monkeypatch.setenv("MODULITH_BROKER", "shm")
    monkeypatch.setenv("MODULITH_BROKER_STATE_DIR", str(state))
    make_fake_app({"orders": ""})
    holder = sqlite3.connect(db, isolation_level=None)
    holder.execute("BEGIN EXCLUSIVE")
    try:
        result = runner.invoke(app, ["broker", "dead-letter"])
    finally:
        holder.close()

    assert result.exit_code == 1, result.output
    assert isinstance(result.exception, SystemExit), result.exception
    assert result.stderr.startswith("error: cannot use the shm broker at ")
    assert "database is locked" in result.stderr
    assert "Another process holds its write lock" in result.stderr
    assert len(result.stderr.splitlines()) == 1, result.stderr


@pytest.fixture
def outbox_url_app(make_fake_app, monkeypatch, tmp_path) -> None:
    """A fake app whose outbox store bootstrap builds from a SQLite ``outbox_url``."""
    from sqlalchemy.ext.asyncio import create_async_engine

    from modulith.adapters.postgres_outbox import Base

    url = f"sqlite+aiosqlite:///{tmp_path / 'app.db'}"

    async def create_schema() -> None:
        engine = create_async_engine(url)
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        await engine.dispose()

    asyncio.run(create_schema())
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_OUTBOX", "postgres")
    monkeypatch.setenv("MODULITH_OUTBOX_URL", url)
    make_fake_app({"orders": ""})


def _outbox_url_engine_state() -> tuple[object, int]:
    """The ownership record bootstrap made for its ``outbox_url`` engine (None
    once shutdown disposed it) and that engine's pool's idle connections."""
    from modulith.runtime import _runtime

    assert _runtime._owned_outbox is not None
    _, engine = _runtime._owned_outbox
    return outbox._owned_resources, engine.pool.checkedin()


@pytest.mark.parametrize(
    ("argv", "exit_code"),
    [
        pytest.param(["status"], 0, id="status"),
        # An id naming no publication still runs the coroutine, finds nothing, exits 1.
        pytest.param(["retry", "00000000-0000-4000-8000-000000000000"], 1, id="retry"),
        pytest.param(["purge", "--older-than", "7d"], 0, id="purge"),
        pytest.param(["dead-letter"], 0, id="dead-letter"),
        pytest.param(["dead-letter", "--retry-all"], 0, id="dead-letter-retry-all"),
        pytest.param(["failing"], 0, id="failing"),
        pytest.param(["log"], 0, id="log"),
    ],
)
def test_outbox_command_closes_the_engine_built_from_outbox_url(outbox_url_app, argv, exit_code):
    result = runner.invoke(app, ["outbox", *argv])

    assert result.exit_code == exit_code, result.output
    assert _outbox_url_engine_state() == (None, 0)


def test_outbox_command_closes_the_engine_when_its_coroutine_raises(outbox_url_app, monkeypatch):
    from modulith.adapters.postgres_outbox import PostgresPublicationStore

    find_failing = PostgresPublicationStore.find_failing

    async def find_failing_then_raise(self, **kwargs):
        await find_failing(self, **kwargs)  # leaves a pooled connection for shutdown to close
        raise NotImplementedError("PostgresPublicationStore does not implement find_failing")

    monkeypatch.setattr(PostgresPublicationStore, "find_failing", find_failing_then_raise)

    result = runner.invoke(app, ["outbox", "failing"])

    assert result.exit_code == 1, result.output
    assert "cannot list failing publications" in result.stderr
    assert _outbox_url_engine_state() == (None, 0)


def test_outbox_store_error_on_memory_outbox_names_the_config_key(
    make_fake_app, monkeypatch
) -> None:
    """With the default memory outbox, pointing at the config key IS the fix."""
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app({"orders": ""})

    result = runner.invoke(app, ["outbox", "status"])

    assert result.exit_code == 1
    assert "[tool.modulith].outbox" in result.stderr
    assert "'memory' outbox persists nothing" in result.stderr


def test_processes_topology_warns_on_app_module_package_mismatch(
    make_fake_app, monkeypatch
) -> None:
    """When configuration already names a package, a conflicting app_module
    argument must produce a loud warning naming both packages, not silently
    launch the configured package's workers."""
    make_fake_app({"orders": ""})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_BROKER", "testbroker")
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))

    async def fake_run_supervised(specs, host, port, **kwargs):
        pass

    monkeypatch.setattr("modulith.supervisor.run_supervised", fake_run_supervised)

    result = runner.invoke(app, ["dev", "totallydifferent.main:app", "--topology", "processes"])

    assert result.exit_code == 0, result.output
    assert "totallydifferent" in result.stderr
    assert "fakeapp" in result.stderr


@pytest.fixture
def supervised(monkeypatch) -> dict[str, Any]:
    """Run the process topology without starting it; holds the specs it derived."""
    captured: dict[str, Any] = {}

    async def fake_run_supervised(specs, host, port, **kwargs):
        captured["specs"] = specs

    monkeypatch.setattr("modulith.supervisor.run_supervised", fake_run_supervised)
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))
    monkeypatch.setenv("MODULITH_BROKER", "testbroker")
    return captured


def test_processes_topology_accepts_an_app_module_inside_a_dotted_package(
    supervised, monkeypatch, tmp_path
) -> None:
    shop = tmp_path / "company" / "shop"
    (shop / "orders").mkdir(parents=True)
    for package in (shop, shop / "orders"):
        (package / "__init__.py").write_text("")
    (shop / "main.py").write_text("")
    (tmp_path / "pyproject.toml").write_text('[tool.modulith]\npackage = "company.shop"\n')
    monkeypatch.chdir(tmp_path)
    monkeypatch.syspath_prepend(str(tmp_path))
    argv = ["run", "company.shop.main:app", "--topology", "processes"]

    result = runner.invoke(app, argv)

    assert result.exit_code == 0, result.output
    assert [s.module_name for s in supervised["specs"]] == ["orders"]
    assert "warning" not in result.stderr


def test_processes_topology_names_an_app_module_that_does_not_exist(
    make_fake_app, supervised, monkeypatch
) -> None:
    make_fake_app({"orders": ""})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")

    result = runner.invoke(app, ["run", "fakeapp.mian:app", "--topology", "processes"])

    assert result.exit_code == 0, result.output
    assert supervised["specs"]
    [warning] = [line for line in result.stderr.splitlines() if "fakeapp.mian'" in line]
    assert "there is no module 'fakeapp.mian'" in warning
    assert "typo" in warning
    assert result.stderr.count("fakeapp.mian:app") == 1


def test_processes_topology_says_once_that_it_ignores_an_app_of_another_package(
    make_fake_app, supervised, monkeypatch
) -> None:
    make_fake_app({"orders": ""})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")

    result = runner.invoke(app, ["run", "elsewhere.main:app", "--topology", "processes"])

    assert result.exit_code == 0, result.output
    assert supervised["specs"]
    [line] = [line for line in result.stderr.splitlines() if "elsewhere" in line]
    assert "ignores the app-module argument" in line


def _write_starter(root: Path) -> None:
    """The layout ``modulith init shop`` writes: a project directory holding its package."""
    (root / "shop" / "orders").mkdir(parents=True)
    for package in (root / "shop", root / "shop" / "orders"):
        (package / "__init__.py").write_text("")
    (root / "shop" / "main.py").write_text("")
    (root / "pyproject.toml").write_text('[project]\nname = "shop"\n')


@pytest.mark.parametrize("topology", ["single", "processes"])
@pytest.mark.parametrize("command", ["dev", "run"])
def test_started_above_the_project_directory_exits_1_and_names_it(
    supervised, monkeypatch, tmp_path, command, topology
) -> None:
    _write_starter(tmp_path / "shop")
    monkeypatch.chdir(tmp_path)

    result = runner.invoke(app, [command, "shop.main:app", "--topology", topology])

    assert result.exit_code == 1, result.output
    assert "there is no module 'shop.main' here" in result.stderr
    assert f"{tmp_path / 'shop'} is a project directory" in result.stderr
    assert not supervised


def test_a_package_without_init_py_or_a_pyproject_above_it_still_starts(
    supervised, monkeypatch, tmp_path
) -> None:
    (tmp_path / "flat" / "orders").mkdir(parents=True)
    (tmp_path / "flat" / "orders" / "__init__.py").write_text("")
    (tmp_path / "flat" / "main.py").write_text("")
    (tmp_path / "flat" / "pyproject.toml").write_text("")
    monkeypatch.chdir(tmp_path)

    result = runner.invoke(app, ["run", "flat.main:app", "--topology", "processes"])

    assert result.exit_code == 0, result.output
    assert [s.module_name for s in supervised["specs"]] == ["orders"]


@pytest.mark.parametrize("command", ["verify", "info", "docs", "doctor", "k8s-manifest"])
def test_a_command_started_outside_any_project_says_so(monkeypatch, tmp_path, command) -> None:
    monkeypatch.delenv("MODULITH_PACKAGE", raising=False)
    monkeypatch.chdir(tmp_path)

    result = runner.invoke(app, [command])

    assert result.exit_code == 1, result.output
    assert "no pyproject.toml here or above" in result.stderr
    assert "your project's directory" in result.stderr


@pytest.mark.parametrize("command", ["dev", "run"])
def test_the_app_is_importable_from_a_directory_inside_the_project(tmp_path, command) -> None:
    """uvicorn is a new interpreter, so it needs the project root handed over."""
    _write_starter(tmp_path)
    (tmp_path / "shop" / "main.py").write_text(
        "import os\nprint('imported from', os.getcwd(), flush=True)\nos._exit(7)\n"
    )
    argv = [command, "shop.main:app", *(["--no-reload"] if command == "dev" else [])]

    done = subprocess.run(
        [sys.executable, "-m", "modulith", *argv],
        cwd=tmp_path / "shop",
        env={**os.environ, "PYTHONPATH": str(REPO_ROOT), "MODULITH_AUTO_DISCOVER": "false"},
        capture_output=True,
        text=True,
        timeout=120,
    )

    assert f"imported from {tmp_path / 'shop'}" in done.stdout, done.stderr
    assert done.returncode == 7


def test_dev_inside_the_project_watches_the_whole_project(monkeypatch, tmp_path) -> None:
    _write_starter(tmp_path)
    captured: list[list[str]] = []
    monkeypatch.setattr(os, "execvp", lambda file, args: captured.append(args))
    monkeypatch.setenv("PYTHONPATH", "elsewhere")

    monkeypatch.chdir(tmp_path)
    assert runner.invoke(app, ["dev", "shop.main:app"]).exit_code == 0
    assert os.environ["PYTHONPATH"] == "elsewhere"
    monkeypatch.chdir(tmp_path / "shop" / "orders")
    assert runner.invoke(app, ["dev", "shop.main:app"]).exit_code == 0

    at_root, inside = captured
    assert "--reload-dir" not in at_root
    assert inside[-2:] == ["--reload-dir", str(tmp_path)]
    assert os.environ["PYTHONPATH"] == f"{tmp_path}{os.pathsep}elsewhere"


@pytest.mark.parametrize(
    "argv,named",
    [
        (["run", "myapp.main:app", "--workers", "4"], "--workers"),
        (["run", "myapp.main:app", "--workers", '{"nope": 3'], "--workers"),
        (["run", "myapp.main:app", "--worker-port-base", "9100"], "--worker-port-base"),
        (["dev", "myapp.main:app", "--worker-port-base", "9100"], "--worker-port-base"),
    ],
)
def test_an_option_the_single_topology_ignores_is_reported(monkeypatch, argv, named) -> None:
    started: list[str] = []
    monkeypatch.setattr(os, "execvp", lambda file, args: started.append(file))

    result = runner.invoke(app, argv)

    assert (result.exit_code, started) == (0, ["uvicorn"]), result.output
    assert f"warning: {named} applies to --topology processes only and is ignored" in result.stderr
    if named == "--workers":
        assert "uvicorn myapp.main:app --workers 4" in result.stderr


def test_dev_processes_topology_starts_again_when_a_source_file_changes(
    make_fake_app, monkeypatch, tmp_path
) -> None:
    from modulith import cli

    make_fake_app({"orders": ""})
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_BROKER", "testbroker")
    billing = tmp_path / "fakeapp" / "billing" / "__init__.py"
    rounds: list[list[str]] = []

    async def fake_run_supervised(specs, host, port, *, restart, **kwargs):
        rounds.append([s.module_name for s in specs])
        if len(rounds) == 1:
            billing.parent.mkdir()
            billing.write_text("def (")
            await asyncio.wait_for(restart.wait(), 60.0)

    monkeypatch.setattr("modulith.supervisor.run_supervised", fake_run_supervised)
    monkeypatch.setattr(cli, "_RELOAD_POLL_SECONDS", 0.05)
    # Runs only while a version that does not start waits for the next edit.
    monkeypatch.setattr(cli.time, "sleep", lambda seconds: billing.write_text(""))

    result = runner.invoke(app, ["dev", "fakeapp:app", "--topology", "processes"])

    assert result.exit_code == 0, result.output
    assert rounds == [["orders"], ["billing", "orders"]]
    assert f"a change to a Python file under {tmp_path} restarts the workers" in result.stdout
    changed = os.path.join("fakeapp", "billing", "__init__.py")
    assert result.stdout.count(f"modulith dev: {changed} changed; restarting the workers") == 2
    assert "not started; waiting for the next change" in result.stderr
    assert "the configure() values changed" not in result.stderr


@pytest.mark.real_process
@pytest.mark.skipif(sys.platform == "win32", reason="sends SIGINT")
@pytest.mark.parametrize("interrupted_in", [1, 2], ids=["first round", "after a reload"])
def test_dev_processes_topology_ends_on_ctrl_c_although_a_file_is_saved_after_it(
    make_fake_app, monkeypatch, tmp_path, interrupted_in
) -> None:
    """In the first round it started again; after a reload it did so on the closed port."""
    from modulith import cli

    make_fake_app({"orders": ""})
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_BROKER", "testbroker")
    source = tmp_path / "fakeapp" / "orders" / "__init__.py"
    rounds: list[int] = []
    seen = threading.Event()
    changed = cli._SourceFiles.changed

    def noticed(self: Any) -> bool:
        found = changed(self)
        if found:
            seen.set()
        return found

    class _Workers:
        def __init__(self, specs: Any, **options: Any) -> None:
            rounds.append(len(rounds) + 1)

        async def start(self) -> None:
            assert len(rounds) <= interrupted_in, "started again after Ctrl-C"

        async def announce_ready(self, url: str) -> None:
            if rounds[-1] == interrupted_in:
                os.kill(os.getpid(), signal.SIGINT)
            else:
                source.write_text("# edited\n")

        async def stop(self) -> None:
            if rounds[-1] == interrupted_in:
                seen.clear()
                source.write_text("# saved after Ctrl-C\n")
                assert await asyncio.to_thread(seen.wait, 30.0)
                await asyncio.sleep(0.2)  # for the watcher to act on it

        def failed_instances(self) -> frozenset[str]:
            return frozenset()

        starting_instances = failed_instances

        def add_spawn_listener(self, listener: Any) -> None: ...

        def hold_restarts(self) -> None: ...

    monkeypatch.setattr(cli._SourceFiles, "changed", noticed)
    monkeypatch.setattr("modulith.supervisor.Supervisor", _Workers)
    monkeypatch.setattr(cli, "_RELOAD_POLL_SECONDS", 0.05)
    port, base = _free_port(), _free_port()

    result = runner.invoke(
        app,
        [
            "dev",
            "fakeapp:app",
            "--topology",
            "processes",
            "--port",
            str(port),
            "--worker-port-base",
            str(base),
        ],
    )

    assert (result.exit_code, result.exception) == (0, None), result.output
    assert rounds == [1, 2][:interrupted_in]
    assert result.stdout.count("restarting the workers") == interrupted_in - 1


def test_dev_processes_topology_says_when_a_reload_cannot_apply_new_configure_values(
    make_fake_app, monkeypatch, tmp_path
) -> None:
    from modulith import cli

    make_fake_app({"orders": ""})
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_BROKER", "testbroker")
    package = tmp_path / "fakeapp" / "__init__.py"
    rounds: list[object] = []

    async def fake_run_supervised(specs, host, port, *, restart, **kwargs):
        rounds.append(specs)
        if len(rounds) == 1:
            package.write_text("import modulith\nmodulith.configure(worker_port_base=9500)\n")
            await asyncio.wait_for(restart.wait(), 60.0)

    monkeypatch.setattr("modulith.supervisor.run_supervised", fake_run_supervised)
    monkeypatch.setattr(cli, "_RELOAD_POLL_SECONDS", 0.05)
    # Runs only when the edited version does not start: fail instead of waiting.
    monkeypatch.setattr(cli.time, "sleep", lambda seconds: pytest.fail("did not start again"))

    result = runner.invoke(app, ["dev", "fakeapp:app", "--topology", "processes"])

    assert result.exit_code == 0, result.output
    assert len(rounds) == 2
    assert "the configure() values changed" in result.stderr
    assert "stop `modulith dev` and start it again" in result.stderr


@pytest.mark.parametrize(
    "argv", [["dev", "fakeapp:app", "--no-reload"], ["run", "fakeapp:app"]], ids=["dev", "run"]
)
def test_processes_topology_without_reload_asks_for_no_restart(
    make_fake_app, monkeypatch, argv
) -> None:
    make_fake_app({"orders": ""})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_BROKER", "testbroker")
    asked: list[object] = []

    async def fake_run_supervised(specs, host, port, *, restart, **kwargs):
        asked.append(restart)

    monkeypatch.setattr("modulith.supervisor.run_supervised", fake_run_supervised)

    result = runner.invoke(app, [*argv, "--topology", "processes"])

    assert result.exit_code == 0, result.output
    assert asked == [None]
    assert "restarts the workers" not in result.output


def test_reload_watches_the_projects_own_python_files(monkeypatch, tmp_path) -> None:
    from modulith.cli import _SourceFiles

    (tmp_path / "pyproject.toml").write_text("")
    for directory in ("shop/orders", ".venv/lib", "env/lib", "node_modules/x"):
        (tmp_path / directory).mkdir(parents=True)
    (tmp_path / "env" / "pyvenv.cfg").write_text("")
    module = tmp_path / "shop" / "orders" / "__init__.py"
    module.write_text("")
    monkeypatch.chdir(tmp_path / "shop")
    sources = _SourceFiles()

    for ignored in (".venv/lib/a.py", "env/lib/a.py", "node_modules/x/a.py", "shop/notes.txt"):
        (tmp_path / ignored).write_text("")
    assert not sources.changed()

    (tmp_path / "shop" / "added.py").write_text("")
    assert sources.changed()
    assert sources.last_change == f"{os.path.join('shop', 'added.py')} changed"
    sources.accept()
    assert not sources.changed()
    module.unlink()
    assert sources.changed()


def test_dev_isolate_contradicts_an_explicit_single_topology(supervised) -> None:
    argv = ["dev", "myapp.main:app", "--topology", "single", "--isolate", "orders"]

    result = runner.invoke(app, argv)

    assert result.exit_code == 1, result.output
    assert "--isolate" in result.stderr
    assert "--topology processes" in result.stderr


@pytest.mark.parametrize("command", ["dev", "run", "extract", "k8s-manifest", "openapi"])
def test_every_parameter_of_a_command_is_described(command) -> None:
    group: Any = typer.main.get_command(app)
    parameters = group.commands[command].params
    assert parameters
    assert [p.name for p in parameters if not getattr(p, "help", None)] == []


def test_verify_uses_pyproject_project_name_not_cli_frame(
    make_fake_app, monkeypatch, tmp_path
) -> None:
    """With no explicit package config, CLI bootstrap must resolve the
    package from pyproject [project].name — the caller-stack heuristic
    'detects' the CLI framework itself ('typer'), so `verify` exited 0
    without ever scanning the real app."""
    monkeypatch.delenv("MODULITH_PACKAGE", raising=False)
    make_fake_app(
        {"orders": "from realapp2.inventory._internal import secret\n", "inventory": ""},
        package_name="realapp2",
        extra_files={"inventory/_internal.py": "secret = 1\n"},
    )
    (tmp_path / "pyproject.toml").write_text('[project]\nname = "realapp2"\n')

    result = runner.invoke(app, ["verify"])

    assert result.exit_code == 1, result.output
    assert "no-internal-imports" in result.output


def test_info_without_any_package_config_errors_cleanly(make_fake_app, monkeypatch) -> None:
    """No package config anywhere → clean actionable error, never a silent
    bootstrap against the CLI framework's own package."""
    monkeypatch.delenv("MODULITH_PACKAGE", raising=False)
    make_fake_app({})  # importable dir exists, but nothing names the package

    result = runner.invoke(app, ["info"])

    assert result.exit_code == 1
    assert "package" in result.stderr
    assert "typer" not in result.stdout


@pytest.mark.parametrize("command", ["dev", "run"])
@pytest.mark.parametrize(
    ("app_module", "example"),
    [("fakeapp", "fakeapp.main:app"), ("fakeapp.server", "fakeapp.server:app")],
)
def test_an_app_module_without_its_attribute_is_refused_before_the_server_starts(
    monkeypatch, command, app_module, example
) -> None:
    monkeypatch.setattr(os, "execvp", lambda file, args: pytest.fail("the server started"))

    result = runner.invoke(app, [command, app_module])

    assert result.exit_code == 1
    assert f"such as {example}" in result.stderr


def test_dev_echoes_boundary_warnings_at_startup(make_fake_app, monkeypatch, caplog) -> None:
    """`modulith dev` runs the verifier at startup and echoes violations
    as non-fatal warnings — the dev server still starts."""
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app(
        {"orders": "from fakeapp.inventory._internal import secret\n", "inventory": ""},
        extra_files={"inventory/_internal.py": "secret = 1\n"},
    )
    captured: dict[str, object] = {}
    monkeypatch.setattr(os, "execvp", lambda file, args: captured.update(file=file, args=args))

    with caplog.at_level(logging.INFO, logger="modulith"):
        result = runner.invoke(app, ["dev", "fakeapp.main:app"])

    assert result.exit_code == 0, result.output
    assert captured["file"] == "uvicorn"  # violations never block dev
    assert "no-internal-imports" in result.stderr
    banner = [r.getMessage() for r in caplog.records if r.name == "modulith"]
    assert banner[0] == "discovered 2 module(s): inventory, orders"


def test_dev_single_process_strict_boundaries_warns_not_raises(
    make_fake_app, monkeypatch, caplog
) -> None:
    """Per README's "CLI" section (the `modulith dev` warn-only note),
    single-process `modulith dev`'s interactive development
    contract is inviolable: a boundary violation under
    strict_boundaries=True must warn and let the dev server start, never
    crash bootstrap. Before the fix, ensure_bootstrapped() raised
    ConfigurationError here (caught only by the broad except in
    _echo_dev_verify_warnings, which left the runtime un-bootstrapped and
    rolled back) — the crash then hit unprotected on the next lazy
    bootstrap (e.g. the first publish()) once uvicorn's app actually ran."""
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_STRICT_BOUNDARIES", "1")
    make_fake_app(
        {"orders": "from fakeapp.inventory._internal import secret\n", "inventory": ""},
        extra_files={"inventory/_internal.py": "secret = 1\n"},
    )
    captured: dict[str, object] = {}
    monkeypatch.setattr(os, "execvp", lambda file, args: captured.update(file=file, args=args))

    with caplog.at_level(logging.WARNING, logger="modulith"):
        result = runner.invoke(app, ["dev", "fakeapp.main:app"])

    assert result.exit_code == 0, result.output
    assert captured["file"] == "uvicorn"  # dev server still launches
    from modulith.runtime import _runtime

    assert _runtime._bootstrapped  # bootstrap completed, was not rolled back
    assert any(
        "boundary violations detected" in r.message and "no-internal-imports" in r.message
        for r in caplog.records
    )


def test_dev_processes_topology_strict_boundaries_still_raises(make_fake_app, monkeypatch) -> None:
    """Scope check on the same README "CLI" section note: the warn-only
    downgrade is exclusive to
    single-process dev. `modulith dev --topology=processes` must still fail
    fast on a boundary violation under strict_boundaries=True."""
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_STRICT_BOUNDARIES", "1")
    monkeypatch.setenv("MODULITH_DEV_WARN_ONLY", "1")
    make_fake_app(
        {"orders": "from fakeapp.inventory._internal import secret\n", "inventory": ""},
        extra_files={"inventory/_internal.py": "secret = 1\n"},
    )
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))

    result = runner.invoke(app, ["dev", "fakeapp.main:app", "--topology", "processes"])

    assert result.exit_code == 1
    assert "boundary violations detected" in result.stderr
    assert "MODULITH_DEV_WARN_ONLY" not in os.environ


def test_dev_resolves_topology_from_pyproject_toml(make_fake_app, tmp_path, monkeypatch) -> None:
    """Without --topology flag, `modulith dev` uses topology from [tool.modulith]."""
    make_fake_app({"orders": "", "inventory": ""})
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith]\npackage = "fakeapp"\ntopology = "processes"\n'
    )
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_BROKER", "testbroker")
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))
    captured: dict[str, object] = {}

    async def fake_run_supervised(specs, host, port, **kwargs):
        captured["specs"] = specs

    monkeypatch.setattr("modulith.supervisor.run_supervised", fake_run_supervised)

    result = runner.invoke(app, ["dev", "fakeapp:app"])

    assert result.exit_code == 0, result.output
    assert "specs" in captured  # processes topology was used


def test_dev_resolves_topology_from_env_var(make_fake_app, tmp_path, monkeypatch) -> None:
    """Without --topology flag, `modulith dev` uses MODULITH_TOPOLOGY env var."""
    make_fake_app({"orders": "", "inventory": ""})
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_TOPOLOGY", "processes")
    monkeypatch.setenv("MODULITH_BROKER", "testbroker")
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))
    captured: dict[str, object] = {}

    async def fake_run_supervised(specs, host, port, **kwargs):
        captured["specs"] = specs

    monkeypatch.setattr("modulith.supervisor.run_supervised", fake_run_supervised)

    result = runner.invoke(app, ["dev", "fakeapp:app"])

    assert result.exit_code == 0, result.output
    assert "specs" in captured  # processes topology was used


def _capture_launched_topology(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Stub the uvicorn exec with one that records the topology the exec'd
    app would resolve: the same configuration load, in the environment and
    working directory the exec would hand it."""
    from modulith.config import load_configuration

    launched: list[str] = []
    monkeypatch.setattr(
        os, "execvp", lambda file, args: launched.append(load_configuration().topology)
    )
    return launched


def test_dev_flag_overrides_configured_topology(make_fake_app, tmp_path, monkeypatch) -> None:
    """The --topology flag overrides [tool.modulith] topology setting."""
    make_fake_app({"orders": "", "inventory": ""})
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith]\npackage = "fakeapp"\ntopology = "processes"\n'
    )
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    launched = _capture_launched_topology(monkeypatch)

    result = runner.invoke(app, ["dev", "fakeapp:app", "--topology", "single"])

    assert result.exit_code == 0, result.output
    # The exec'd app resolves its configuration from scratch: it must see the
    # flag's topology, not the pyproject's.
    assert launched == ["single"]
    # single-process dev shows the banner with reload status
    assert "modulith dev →" in result.output and "reload=" in result.output


def test_run_resolves_topology_from_pyproject_toml(make_fake_app, tmp_path, monkeypatch) -> None:
    """Without --topology flag, `modulith run` uses topology from [tool.modulith]."""
    make_fake_app({"orders": "", "inventory": ""})
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith]\npackage = "fakeapp"\ntopology = "processes"\n'
    )
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_BROKER", "testbroker")
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))
    captured: dict[str, object] = {}

    async def fake_run_supervised(specs, host, port, **kwargs):
        captured["specs"] = specs

    monkeypatch.setattr("modulith.supervisor.run_supervised", fake_run_supervised)

    result = runner.invoke(app, ["run", "fakeapp:app"])

    assert result.exit_code == 0, result.output
    assert "specs" in captured  # processes topology was used


def test_run_resolves_topology_from_env_var(make_fake_app, tmp_path, monkeypatch) -> None:
    """Without --topology flag, `modulith run` uses MODULITH_TOPOLOGY env var."""
    make_fake_app({"orders": "", "inventory": ""})
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_TOPOLOGY", "processes")
    monkeypatch.setenv("MODULITH_BROKER", "testbroker")
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))
    captured: dict[str, object] = {}

    async def fake_run_supervised(specs, host, port, **kwargs):
        captured["specs"] = specs

    monkeypatch.setattr("modulith.supervisor.run_supervised", fake_run_supervised)

    result = runner.invoke(app, ["run", "fakeapp:app"])

    assert result.exit_code == 0, result.output
    assert "specs" in captured  # processes topology was used


@pytest.mark.parametrize("command", ["run", "dev"])
def test_unflagged_topology_reports_an_invalid_configuration(
    command: str, make_fake_app, tmp_path, monkeypatch
) -> None:
    """Without --topology the command reads the configuration to pick one, so
    an invalid configuration is the documented one-line error and exit 1, not
    a silent single-process launch."""
    make_fake_app({"orders": ""})
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_TOPOLOGY", "procesess")
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))

    result = runner.invoke(app, [command, "fakeapp:app"])

    assert result.exit_code == 1, result.output
    assert "procesess" in result.stderr
    assert "Traceback" not in result.stderr


def test_run_flag_overrides_configured_topology(make_fake_app, tmp_path, monkeypatch) -> None:
    """The --topology flag overrides [tool.modulith] topology setting for run."""
    make_fake_app({"orders": "", "inventory": ""})
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith]\npackage = "fakeapp"\ntopology = "processes"\n'
    )
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    launched = _capture_launched_topology(monkeypatch)

    result = runner.invoke(app, ["run", "fakeapp:app", "--topology", "single"])

    assert result.exit_code == 0, result.output
    # single-process run shows the banner
    assert "modulith run →" in result.output
    assert launched == ["single"]


def test_app_bootstrap_still_raises_under_strict_boundaries_after_a_tool_command(
    make_fake_app, monkeypatch
) -> None:
    """The tolerance is private to the inspection commands: once `verify`
    has run in this process, bootstrapping the application itself must
    still refuse to start on a boundary violation."""
    import modulith
    from modulith.config import ConfigurationError
    from modulith.runtime import _runtime

    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_STRICT_BOUNDARIES", "1")
    make_fake_app(
        {"orders": "from fakeapp.inventory._internal import secret\n", "inventory": ""},
        extra_files={"inventory/_internal.py": "secret = 1\n"},
    )

    assert runner.invoke(app, ["verify"]).exit_code == 1
    _runtime._reset_for_testing()

    with pytest.raises(ConfigurationError, match="boundary violations detected"):
        modulith.bootstrap()


def test_verify_warning_only_violations_pass_unless_fail_on_warnings(
    make_fake_app, monkeypatch
) -> None:
    """WARNING-severity violations are reported but exit 0 by default;
    --fail-on-warnings opts in to exit 1."""
    from modulith import manifest as manifest_module

    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app(
        {
            "orders": "",
            "reporting": """
                from sqlalchemy import MetaData, Table
                metadata = MetaData()
                orders_table = Table("orders", metadata)
            """,
        },
        extra_files={
            "orders/_manifest.py": """
                from modulith.manifest import declare_module
                declare_module(owns_tables=["orders"])
            """
        },
    )

    try:
        default = runner.invoke(app, ["verify"])
        assert default.exit_code == 0, default.output
        assert "WARNING" in default.output

        strict = runner.invoke(app, ["verify", "--fail-on-warnings"])
        assert strict.exit_code == 1, strict.output
    finally:
        manifest_module._reset_for_testing()


def test_main_unexpected_internal_error_exits_2(monkeypatch) -> None:
    """Design decision: exit 2 = unexpected internal error (user errors and
    violations exit 1, success exits 0)."""
    import sys as _sys

    import modulith.cli as cli

    def _boom() -> None:
        raise RuntimeError("boom")

    monkeypatch.setattr(cli, "_bootstrap_or_exit", _boom)
    monkeypatch.setattr(_sys, "argv", ["modulith", "info"])

    with pytest.raises(SystemExit) as excinfo:
        cli.main()

    assert excinfo.value.code == 2


# ---------------------------------------------------------------------------
# uvicorn console script missing from PATH
# ---------------------------------------------------------------------------


def test_run_missing_uvicorn_binary_is_a_clean_user_error(monkeypatch, capsys) -> None:
    """When the uvicorn console script is not on PATH, the CLI should print
    an actionable error naming uvicorn and exit 1 (user/environment error)
    — never a raw traceback with the internal-error code."""
    import sys as _sys

    import modulith.cli as cli

    def missing_execvp(file: str, args: list[str]) -> None:
        # What the real os.execvp raises for an unresolvable executable.
        raise FileNotFoundError(2, "No such file or directory", file)

    monkeypatch.setattr(os, "execvp", missing_execvp)
    monkeypatch.setattr(_sys, "argv", ["modulith", "run", "myapp:app"])

    with pytest.raises(SystemExit) as excinfo:
        cli.main()

    captured = capsys.readouterr()
    assert excinfo.value.code == 1  # user/environment error, not internal (2)
    assert "uvicorn" in captured.err.lower()
    assert "Traceback" not in captured.err


def test_dev_missing_uvicorn_binary_is_a_clean_user_error(monkeypatch, capsys) -> None:
    """The `dev` single-process path execs uvicorn too — a missing binary
    must be the same clean exit-1 user error as `run`, never a raw
    FileNotFoundError traceback with exit code 2."""
    import sys as _sys

    import modulith.cli as cli

    def missing_execvp(file: str, args: list[str]) -> None:
        raise FileNotFoundError(2, "No such file or directory", file)

    monkeypatch.setattr(os, "execvp", missing_execvp)
    monkeypatch.setattr(_sys, "argv", ["modulith", "dev", "myapp:app"])

    with pytest.raises(SystemExit) as excinfo:
        cli.main()

    captured = capsys.readouterr()
    assert excinfo.value.code == 1  # user/environment error, not internal (2)
    assert "uvicorn" in captured.err.lower()
    assert "Traceback" not in captured.err


# ---------------------------------------------------------------------------
# corrupt ratchet baseline is a user error
# ---------------------------------------------------------------------------


def test_verify_ratchet_corrupt_baseline_is_clean_user_error(
    make_fake_app, monkeypatch, capsys, tmp_path
) -> None:
    """`verify --mode=ratchet` on a corrupt baseline must surface
    load_baseline's actionable ConfigurationError and exit 1 (user error)
    — never the raw traceback + exit 2 reserved for internal bugs."""
    import sys as _sys

    import modulith.cli as cli

    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app({"orders": ""})
    baseline = tmp_path / "baseline.json"
    baseline.write_text("{not valid json", encoding="utf-8")
    monkeypatch.setattr(
        _sys,
        "argv",
        ["modulith", "verify", "--mode", "ratchet", "--baseline", str(baseline)],
    )

    with pytest.raises(SystemExit) as excinfo:
        cli.main()

    captured = capsys.readouterr()
    assert excinfo.value.code == 1  # user error, not internal (2)
    assert "baseline" in captured.err
    assert "Traceback" not in captured.err


def test_verify_update_baseline_unwritable_path_is_clean_user_error(
    make_fake_app, monkeypatch, capsys, tmp_path
) -> None:
    """`verify --update-baseline` with a --baseline path in a nonexistent
    directory must exit 1 with a clean actionable message — never the raw
    FileNotFoundError traceback + exit 2 reserved for internal bugs."""
    import sys as _sys

    import modulith.cli as cli

    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app({"orders": ""})
    baseline = tmp_path / "no_such_dir" / "baseline.json"
    monkeypatch.setattr(
        _sys,
        "argv",
        [
            "modulith",
            "verify",
            "--mode",
            "ratchet",
            "--baseline",
            str(baseline),
            "--update-baseline",
        ],
    )

    with pytest.raises(SystemExit) as excinfo:
        cli.main()

    captured = capsys.readouterr()
    assert excinfo.value.code == 1  # user error, not internal (2)
    assert "baseline" in captured.err
    assert "Traceback" not in captured.err


def test_docs_command_config_error_from_render_hook_is_clean_user_error(
    make_fake_app, monkeypatch, capsys, tmp_path
) -> None:
    """The docs generator raises ConfigurationError for duplicate/unsafe
    module names — the `docs` command must map it to the documented exit 1
    (user error), never the exit-2 traceback reserved for internal bugs."""
    import sys as _sys

    import modulith.cli as cli
    from modulith import hookimpl as _hookimpl
    from modulith.config import ConfigurationError
    from modulith.runtime import _runtime

    class _BadDocsPlugin:
        @_hookimpl
        def modulith_render_documentation(self, modules: list, output_dir: str) -> list[str]:
            raise ConfigurationError("duplicate module name(s) in documentation render")

    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app({"orders": ""})
    _runtime._extra_plugins.append(_BadDocsPlugin())
    monkeypatch.setattr(
        _sys, "argv", ["modulith", "docs", "--output-dir", str(tmp_path / "gen-docs")]
    )

    with pytest.raises(SystemExit) as excinfo:
        cli.main()

    captured = capsys.readouterr()
    assert excinfo.value.code == 1  # user error, not internal (2)
    assert "duplicate module name" in captured.err


def test_docs_output_dir_collides_with_file_is_clean_user_error(
    make_fake_app, monkeypatch, capsys, tmp_path
) -> None:
    """`--output-dir` colliding with an existing file raises FileExistsError
    from the generator's own ``mkdir`` — a filesystem/user error per the
    documented exit codes, never the exit-2 traceback reserved for internal
    bugs."""
    import sys as _sys

    import modulith.cli as cli

    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app({"orders": ""})
    blocking_file = tmp_path / "gen-docs"
    blocking_file.write_text("not a directory", encoding="utf-8")
    monkeypatch.setattr(_sys, "argv", ["modulith", "docs", "--output-dir", str(blocking_file)])

    with pytest.raises(SystemExit) as excinfo:
        cli.main()

    captured = capsys.readouterr()
    assert excinfo.value.code == 1  # user/filesystem error, not internal (2)
    assert "Traceback" not in captured.err


def test_audit_unwritable_output_path_is_clean_user_error(
    make_fake_app, monkeypatch, capsys, tmp_path
) -> None:
    """`audit --output` in a nonexistent directory raises FileNotFoundError
    from ``Path.write_text`` — a filesystem/user error per the documented
    exit codes, never the exit-2 traceback reserved for internal bugs."""
    import sys as _sys

    import modulith.cli as cli

    app_dir = tmp_path / "myapp"
    (app_dir / "orders").mkdir(parents=True)
    (app_dir / "__init__.py").write_text("", encoding="utf-8")
    (app_dir / "orders" / "__init__.py").write_text("", encoding="utf-8")
    bad_output = tmp_path / "no_such_dir" / "report.md"
    monkeypatch.setattr(
        _sys, "argv", ["modulith", "audit", str(app_dir), "--output", str(bad_output)]
    )

    with pytest.raises(SystemExit) as excinfo:
        cli.main()

    captured = capsys.readouterr()
    assert excinfo.value.code == 1  # user/filesystem error, not internal (2)
    assert "Traceback" not in captured.err


# ---------------------------------------------------------------------------
# the entry point makes the discovered project root importable
# ---------------------------------------------------------------------------


def test_entry_point_imports_app_package_at_project_root(tmp_path) -> None:
    """An app package at the project root must import from the console script.

    A console script's ``sys.path[0]`` is the directory holding the script
    (``.venv/bin``), never the working directory — so the application package
    sitting next to ``pyproject.toml``, which is what every quickstart layout
    produces, is invisible to ``import`` unless the CLI puts that root on the
    path itself. Reproduced with a launcher outside the project and no
    PYTHONPATH: ``modulith info`` must still discover and import ``shop``.
    """
    import subprocess
    import sys as _sys

    project = tmp_path / "project"
    (project / "shop" / "orders").mkdir(parents=True)
    (project / "pyproject.toml").write_text(
        '[project]\nname = "shop"\nversion = "0.1.0"\n\n[tool.modulith]\npackage = "shop"\n',
        encoding="utf-8",
    )
    (project / "shop" / "__init__.py").write_text("", encoding="utf-8")
    (project / "shop" / "orders" / "__init__.py").write_text("", encoding="utf-8")

    # Stands in for the installed console script: a launcher that lives
    # outside the project, so sys.path[0] is its own directory and the
    # project root is reachable only if the CLI adds it.
    launcher_dir = tmp_path / "bin"
    launcher_dir.mkdir()
    launcher = launcher_dir / "modulith_launcher.py"
    launcher.write_text(
        "import sys\nfrom modulith.cli import main\nsys.exit(main())\n", encoding="utf-8"
    )

    env = {k: v for k, v in os.environ.items() if not k.startswith("MODULITH_")}
    env.pop("PYTHONPATH", None)

    proc = subprocess.run(
        [_sys.executable, str(launcher), "info"],
        cwd=project,
        env=env,
        capture_output=True,
        text=True,
    )

    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "package: shop" in proc.stdout
    assert "orders" in proc.stdout


def _seed_shm_groups(tmp_path: Path, monkeypatch, groups: dict[str, int]) -> Path:
    """Subscribe each group in the app's default SHM store and publish its backlog."""
    from modulith.adapters.shm_broker import ShmBroker, _resolve_shm_paths

    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "state-home"))
    _, db_path, hint_path = _resolve_shm_paths("fakeapp", {})

    async def seed() -> None:
        broker = ShmBroker(shm_name=str(hint_path), db_path=str(db_path))
        try:
            for group, count in groups.items():
                target = f"fakeapp.contracts.{group}"
                await broker.subscribe([target], group)
                for _ in range(count):
                    await broker.publish(target, b"x", {"event_type": target})
        finally:
            await broker.close()

    asyncio.run(seed())
    return db_path


def _shm_group_backlog(db_path: Path) -> dict[str, int]:
    import sqlite3

    conn = sqlite3.connect(db_path)
    try:
        subscribed = {
            row[0]: 0 for row in conn.execute("SELECT consumer_group FROM shm_subscription")
        }
        for group, count in conn.execute(
            "SELECT consumer_group, COUNT(*) FROM shm_delivery GROUP BY consumer_group"
        ):
            subscribed[group] = count
        return subscribed
    finally:
        conn.close()


def test_process_run_warns_about_subscribed_groups_no_module_derives(
    make_fake_app, monkeypatch, tmp_path, caplog
):
    make_fake_app(
        {"orders": ""},
        extra_files={"main.py": "from fastapi import FastAPI\napp = FastAPI()\n"},
    )
    _seed_shm_groups(tmp_path, monkeypatch, {"modulith-orders": 2, "modulith-retired": 3})
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))

    async def fake_run_supervised(specs, host, port, **kwargs):
        return None

    monkeypatch.setattr("modulith.supervisor.run_supervised", fake_run_supervised)

    with caplog.at_level(logging.WARNING, logger="modulith"):
        result = runner.invoke(app, ["run", "fakeapp.main:app", "--topology", "processes"])

    assert result.exit_code == 0, result.output
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    retired = [m for m in warnings if "modulith-retired" in m]
    assert len(retired) == 1, warnings
    assert "3 pending" in retired[0]
    assert "modulith broker drop-group modulith-retired" in retired[0]
    assert "Every later publication to its targets is queued for it too" in retired[0]
    assert not [m for m in warnings if "modulith-orders" in m]


def _run_processes_warnings(monkeypatch, caplog) -> list[str]:
    """Start ``modulith run --topology processes`` with a no-op supervisor; return its WARNINGs."""
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))

    async def fake_run_supervised(specs, host, port, **kwargs):
        return None

    monkeypatch.setattr("modulith.supervisor.run_supervised", fake_run_supervised)
    with caplog.at_level(logging.WARNING, logger="modulith"):
        result = runner.invoke(app, ["run", "fakeapp.main:app", "--topology", "processes"])
    assert result.exit_code == 0, result.output
    return [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]


_FAKE_MAIN = {"main.py": "from fastapi import FastAPI\napp = FastAPI()\n"}


def _assert_leftover_backlog_wording(message: str) -> None:
    assert "3 pending" in message
    assert "no subscription" in message
    assert "no new publication reaches it" in message
    assert "only its leftover backlog remains" in message
    assert "queued for it" not in message
    assert "modulith broker drop-group modulith-retired" in message


def test_process_run_says_an_unsubscribed_shm_group_receives_no_new_publications(
    make_fake_app, monkeypatch, tmp_path, caplog
):
    make_fake_app({"orders": ""}, extra_files=_FAKE_MAIN)
    db_path = _seed_shm_groups(tmp_path, monkeypatch, {"modulith-orders": 2, "modulith-retired": 3})
    conn = sqlite3.connect(db_path)
    conn.execute("DELETE FROM shm_subscription WHERE consumer_group='modulith-retired'")
    conn.commit()
    conn.close()

    warnings = _run_processes_warnings(monkeypatch, caplog)

    retired = [m for m in warnings if "modulith-retired" in m]
    assert len(retired) == 1, warnings
    _assert_leftover_backlog_wording(retired[0])


def _seed_database_groups(url: str, groups: dict[str, int]) -> None:
    from modulith.adapters.db_broker import DatabaseBroker

    async def seed() -> None:
        broker = DatabaseBroker(url=url)
        try:
            for group, count in groups.items():
                target = f"fakeapp.contracts.{group}"
                await broker.subscribe([target], group)
                for _ in range(count):
                    await broker.publish(target, b"x", {"event_type": target})
        finally:
            await broker.close()

    asyncio.run(seed())


@pytest.mark.parametrize("subscribed", [True, False], ids=["subscribed", "unsubscribed"])
def test_process_run_words_the_database_retired_group_warning_by_its_subscription(
    make_fake_app, monkeypatch, tmp_path, caplog, subscribed
):
    make_fake_app({"orders": ""}, extra_files=_FAKE_MAIN)
    db_file = tmp_path / "broker.db"
    url = _database_project(tmp_path, monkeypatch, db_file)
    _seed_database_groups(url, {"modulith-orders": 2, "modulith-retired": 3})
    conn = sqlite3.connect(db_file)
    conn.execute("UPDATE broker_subscription SET updated_at='2000-01-01 00:00:00.000000'")
    if not subscribed:
        conn.execute("DELETE FROM broker_subscription WHERE consumer_group='modulith-retired'")
    conn.commit()
    conn.close()

    warnings = _run_processes_warnings(monkeypatch, caplog)

    retired = [m for m in warnings if "modulith-retired" in m]
    assert len(retired) == 1, warnings
    if subscribed:
        assert "Every later publication to its targets is queued for it too" in retired[0]
        assert "leftover backlog" not in retired[0]
    else:
        _assert_leftover_backlog_wording(retired[0])


@pytest.mark.timeout(30)
def test_process_run_continues_when_the_broker_never_answers_the_retired_group_check(
    make_fake_app, monkeypatch, tmp_path, caplog
):
    from modulith.adapters.shm_broker import ShmBroker

    make_fake_app({"orders": ""}, extra_files=_FAKE_MAIN)
    _seed_shm_groups(tmp_path, monkeypatch, {"modulith-orders": 2, "modulith-retired": 3})

    async def never_returns(self):
        await asyncio.Event().wait()

    monkeypatch.setattr(ShmBroker, "group_backlog", never_returns)
    monkeypatch.setattr("modulith.cli._RETIRED_CHECK_TIMEOUT_S", 0.05)
    started: list[bool] = []

    async def fake_run_supervised(specs, host, port, **kwargs):
        started.append(True)

    monkeypatch.setattr("modulith.supervisor.run_supervised", fake_run_supervised)
    with caplog.at_level(logging.WARNING, logger="modulith"):
        result = runner.invoke(app, ["run", "fakeapp.main:app", "--topology", "processes"])

    assert result.exit_code == 0, result.output
    assert started == [True]
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    skipped = [m for m in warnings if "shm" in m and "retired" in m]
    assert len(skipped) == 1, warnings
    assert "within" in skipped[0]


def test_process_run_names_an_unreachable_broker_in_one_line(
    make_fake_app, monkeypatch, tmp_path, caplog
):
    make_fake_app({"orders": ""}, extra_files=_FAKE_MAIN)
    _database_project(tmp_path, monkeypatch, tmp_path / "missing-dir" / "broker.db")

    warnings = _run_processes_warnings(monkeypatch, caplog)

    [skipped] = [r for r in caplog.records if "retired-group" in r.getMessage()]
    assert skipped.getMessage() in warnings
    assert skipped.getMessage().startswith("cannot use the database broker at sqlite+aiosqlite://")
    assert not skipped.exc_info


def test_broker_drop_group_removes_a_retired_groups_backlog(make_fake_app, monkeypatch, tmp_path):
    make_fake_app({"orders": ""})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    db_path = _seed_shm_groups(tmp_path, monkeypatch, {"modulith-orders": 2, "modulith-retired": 3})

    result = runner.invoke(app, ["broker", "drop-group", "modulith-retired", "--yes"])

    assert result.exit_code == 0, result.output
    assert "1 subscription(s)" in result.output
    assert "3 pending or claimed delivery(ies)" in result.output
    assert _shm_group_backlog(db_path) == {"modulith-orders": 2}


def test_broker_drop_group_target_removes_only_that_targets_subscription_and_backlog(
    make_fake_app, monkeypatch, tmp_path
):
    from modulith.adapters.shm_broker import ShmBroker, _resolve_shm_paths

    make_fake_app({"orders": ""})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "state-home"))
    _, db_path, hint_path = _resolve_shm_paths("fakeapp", {})

    async def seed() -> None:
        broker = ShmBroker(shm_name=str(hint_path), db_path=str(db_path))
        try:
            await broker.subscribe(["t.Stale", "t.Live"], "modulith-orders")
            for target, count in (("t.Stale", 2), ("t.Live", 3)):
                for _ in range(count):
                    await broker.publish(target, b"x", {"event_type": target})
        finally:
            await broker.close()

    asyncio.run(seed())

    declined = runner.invoke(
        app, ["broker", "drop-group", "modulith-orders", "--target", "t.Stale"], input="n\n"
    )
    assert declined.exit_code == 1, declined.output
    assert _shm_group_backlog(db_path) == {"modulith-orders": 5}

    from modulith.runtime import _runtime

    _runtime._reset_for_testing()
    result = runner.invoke(
        app, ["broker", "drop-group", "modulith-orders", "--target", "t.Stale", "--yes"]
    )

    assert result.exit_code == 0, result.output
    assert "1 subscription(s)" in result.output
    assert "2 pending or claimed delivery(ies)" in result.output
    assert _shm_group_backlog(db_path) == {"modulith-orders": 3}


def test_broker_drop_group_asks_before_removing(make_fake_app, monkeypatch, tmp_path):
    make_fake_app({"orders": ""})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    db_path = _seed_shm_groups(tmp_path, monkeypatch, {"modulith-retired": 3})

    result = runner.invoke(app, ["broker", "drop-group", "modulith-retired"], input="n\n")

    assert result.exit_code == 1, result.output
    assert _shm_group_backlog(db_path) == {"modulith-retired": 3}


def _seed_shm_target_backlogs(tmp_path: Path, monkeypatch, backlogs: dict[str, int]) -> Path:
    """Subscribe 'modulith-retired' to each target and queue that many deliveries on it."""
    from modulith.adapters.shm_broker import ShmBroker, _resolve_shm_paths

    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "state-home"))
    _, db_path, hint_path = _resolve_shm_paths("fakeapp", {})

    async def seed() -> None:
        broker = ShmBroker(shm_name=str(hint_path), db_path=str(db_path))
        try:
            await broker.subscribe(list(backlogs), "modulith-retired")
            for target, count in backlogs.items():
                for _ in range(count):
                    await broker.publish(target, b"x", {"event_type": target})
        finally:
            await broker.close()

    asyncio.run(seed())
    return db_path


def test_broker_drop_group_prompt_states_how_many_deliveries_the_drop_deletes(
    make_fake_app, monkeypatch, tmp_path
):
    make_fake_app({"orders": ""})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    db_path = _seed_shm_groups(tmp_path, monkeypatch, {"modulith-orders": 2, "modulith-retired": 3})

    result = runner.invoke(app, ["broker", "drop-group", "modulith-retired"], input="y\n")

    assert result.exit_code == 0, result.output
    assert "Drop group 'modulith-retired' and delete its 3 pending and claimed messages?" in (
        result.output
    )
    assert "3 pending or claimed delivery(ies)" in result.output
    assert _shm_group_backlog(db_path) == {"modulith-orders": 2}


def test_broker_drop_group_target_prompt_counts_only_that_target(
    make_fake_app, monkeypatch, tmp_path
):
    make_fake_app({"orders": ""})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    db_path = _seed_shm_target_backlogs(tmp_path, monkeypatch, {"t.Stale": 2, "t.Live": 3})

    result = runner.invoke(
        app, ["broker", "drop-group", "modulith-retired", "--target", "t.Stale"], input="y\n"
    )

    assert result.exit_code == 0, result.output
    assert (
        "Drop targets ['t.Stale'] of group 'modulith-retired' and delete its pending and "
        "claimed messages (t.Stale: 2)?"
    ) in result.output
    assert "2 pending or claimed delivery(ies)" in result.output
    assert _shm_group_backlog(db_path) == {"modulith-retired": 3}


def test_broker_drop_group_prompt_lists_each_targets_count_and_the_drop_deletes_their_sum(
    make_fake_app, monkeypatch, tmp_path
):
    make_fake_app({"orders": ""})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    db_path = _seed_shm_target_backlogs(
        tmp_path, monkeypatch, {"t.Stale": 2, "t.Other": 4, "t.Live": 3}
    )

    result = runner.invoke(
        app,
        [
            "broker",
            "drop-group",
            "modulith-retired",
            "--target",
            "t.Stale",
            "--target",
            "t.Other",
        ],
        input="y\n",
    )

    assert result.exit_code == 0, result.output
    assert "(t.Stale: 2, t.Other: 4)?" in result.output
    assert "6 pending or claimed delivery(ies)" in result.output
    assert _shm_group_backlog(db_path) == {"modulith-retired": 3}


def test_broker_drop_group_prompt_counts_the_database_brokers_deliveries(
    make_fake_app, monkeypatch, tmp_path
):
    from modulith.adapters.db_broker import DatabaseBroker

    make_fake_app({"orders": ""})
    db_file = tmp_path / "broker.db"
    url = _database_project(tmp_path, monkeypatch, db_file)

    async def seed() -> None:
        broker = DatabaseBroker(url=url)
        try:
            await broker.subscribe(["t.A", "t.B"], "modulith-retired")
            for target, count in (("t.A", 2), ("t.B", 1)):
                for _ in range(count):
                    await broker.publish(target, b"x", {"event_type": target})
        finally:
            await broker.close()

    asyncio.run(seed())
    conn = sqlite3.connect(db_file)
    conn.execute("UPDATE broker_subscription SET updated_at='2000-01-01 00:00:00.000000'")
    conn.commit()
    conn.close()

    result = runner.invoke(
        app, ["broker", "drop-group", "modulith-retired", "--target", "t.A"], input="y\n"
    )

    assert result.exit_code == 0, result.output
    assert "claimed messages (t.A: 2)?" in result.output
    assert "2 pending or claimed delivery(ies)" in result.output


def test_broker_drop_group_with_yes_neither_prompts_nor_reads_the_backlog(
    make_fake_app, monkeypatch, tmp_path
):
    from modulith.adapters.shm_broker import ShmBroker

    make_fake_app({"orders": ""})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    _seed_shm_groups(tmp_path, monkeypatch, {"modulith-retired": 3})

    async def unreachable(self, *, targets=None):
        raise AssertionError("--yes must not read the backlog")

    monkeypatch.setattr(ShmBroker, "group_backlog", unreachable)

    result = runner.invoke(app, ["broker", "drop-group", "modulith-retired", "--yes"])

    assert result.exit_code == 0, result.output
    assert "pending and claimed messages" not in result.output
    assert "3 pending or claimed delivery(ies)" in result.output


def test_broker_drop_group_still_prompts_without_a_count_on_a_broker_without_group_backlog(
    make_fake_app, monkeypatch, tmp_path
):
    from modulith.adapters.shm_broker import ShmBroker

    make_fake_app({"orders": ""})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    db_path = _seed_shm_groups(tmp_path, monkeypatch, {"modulith-retired": 3})
    monkeypatch.delattr(ShmBroker, "group_backlog")

    result = runner.invoke(app, ["broker", "drop-group", "modulith-retired"], input="y\n")

    assert result.exit_code == 0, result.output
    assert "Drop group 'modulith-retired' and delete its pending and claimed messages?" in (
        result.output
    )
    assert _shm_group_backlog(db_path) == {}


def test_broker_drop_group_refuses_a_current_modules_group_without_force(
    make_fake_app, monkeypatch, tmp_path
):
    make_fake_app({"orders": ""})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    db_path = _seed_shm_groups(tmp_path, monkeypatch, {"modulith-orders": 2})

    refused = runner.invoke(app, ["broker", "drop-group", "modulith-orders", "--yes"])

    assert refused.exit_code == 1, refused.output
    assert "--force" in refused.output
    assert _shm_group_backlog(db_path) == {"modulith-orders": 2}

    from modulith.runtime import _runtime

    _runtime._reset_for_testing()  # each CLI invocation is a fresh process
    forced = runner.invoke(app, ["broker", "drop-group", "modulith-orders", "--yes", "--force"])

    assert forced.exit_code == 0, forced.output
    assert _shm_group_backlog(db_path) == {}


def _claim_one(db_path: Path, group: str) -> None:
    from modulith.adapters.shm_broker import ShmBroker

    async def claim() -> None:
        broker = ShmBroker(shm_name=str(db_path.with_suffix(".hints")), db_path=str(db_path))
        try:
            assert await broker.claim_batch(group, batch_size=1, consumer_name=f"{group}:w")
        finally:
            await broker.close()

    asyncio.run(claim())


def test_process_run_does_not_warn_about_a_group_another_service_consumes(
    make_fake_app, monkeypatch, tmp_path, caplog
):
    make_fake_app(
        {"orders": ""},
        extra_files={"main.py": "from fastapi import FastAPI\napp = FastAPI()\n"},
    )
    db_path = _seed_shm_groups(
        tmp_path, monkeypatch, {"modulith-orders": 2, "modulith-extracted": 3}
    )
    _claim_one(db_path, "modulith-extracted")
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))

    async def fake_run_supervised(specs, host, port, **kwargs):
        return None

    monkeypatch.setattr("modulith.supervisor.run_supervised", fake_run_supervised)

    with caplog.at_level(logging.WARNING, logger="modulith"):
        result = runner.invoke(app, ["run", "fakeapp.main:app", "--topology", "processes"])

    assert result.exit_code == 0, result.output
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert not [m for m in warnings if "modulith-extracted" in m], warnings


def test_broker_drop_group_refuses_a_recently_active_group_without_force(
    make_fake_app, monkeypatch, tmp_path
):
    make_fake_app({"orders": ""})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    db_path = _seed_shm_groups(tmp_path, monkeypatch, {"modulith-extracted": 3})
    _claim_one(db_path, "modulith-extracted")

    refused = runner.invoke(app, ["broker", "drop-group", "modulith-extracted", "--yes"])

    assert refused.exit_code == 1, refused.output
    assert "--force" in refused.output
    assert _shm_group_backlog(db_path) == {"modulith-extracted": 3}


def test_broker_drop_group_rechecks_liveness_after_the_confirmation_prompt(
    make_fake_app, monkeypatch, tmp_path
):
    import threading

    import typer

    make_fake_app({"orders": ""})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    db_path = _seed_shm_groups(tmp_path, monkeypatch, {"modulith-retired": 3})

    def consumer_starts_while_the_prompt_waits(prompt: str) -> bool:
        worker = threading.Thread(target=_claim_one, args=(db_path, "modulith-retired"))
        worker.start()
        worker.join()
        return True

    monkeypatch.setattr(typer, "confirm", consumer_starts_while_the_prompt_waits)

    result = runner.invoke(app, ["broker", "drop-group", "modulith-retired"])

    assert result.exit_code == 1, result.output
    assert "'modulith-retired'" in result.output
    assert "--force" in result.output
    assert _shm_group_backlog(db_path) == {"modulith-retired": 3}


def test_broker_drop_group_confirmation_prompt_is_interruptible_by_ctrl_c(
    make_fake_app, monkeypatch, tmp_path
):
    """asyncio.run installs its own SIGINT handler, which defers the interrupt until a
    blocking input() returns; the prompt must run under the default handler so the
    first Ctrl-C aborts it and a later "y" cannot drop the group."""
    import signal

    import typer

    make_fake_app({"orders": ""})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    db_path = _seed_shm_groups(tmp_path, monkeypatch, {"modulith-retired": 3})
    handlers: list[object] = []

    def interrupted(prompt: str) -> bool:
        handlers.append(signal.getsignal(signal.SIGINT))
        raise KeyboardInterrupt

    monkeypatch.setattr(typer, "confirm", interrupted)
    before = signal.getsignal(signal.SIGINT)

    result = runner.invoke(app, ["broker", "drop-group", "modulith-retired"])

    assert handlers == [signal.default_int_handler]
    assert result.exit_code != 0, result.output
    assert signal.getsignal(signal.SIGINT) is before
    assert _shm_group_backlog(db_path) == {"modulith-retired": 3}


def test_a_consumer_missing_two_subscription_refreshes_still_counts_as_live() -> None:
    """A failed refresh is retried one interval later, so two failures in a row age the
    subscription to three intervals; the group must still read as live then."""
    from modulith.adapters._polling_consumer import SUBSCRIPTION_REFRESH_S
    from modulith.cli import _LIVE_GROUP_WINDOW_S

    assert SUBSCRIPTION_REFRESH_S * 3 <= _LIVE_GROUP_WINDOW_S


def test_broker_drop_group_of_an_unknown_group_fails(make_fake_app, monkeypatch, tmp_path):
    make_fake_app({"orders": ""})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    db_path = _seed_shm_groups(tmp_path, monkeypatch, {"modulith-retired": 3})

    result = runner.invoke(app, ["broker", "drop-group", "modulith-retierd", "--yes"])

    assert result.exit_code == 1, result.output
    assert "no subscription or undelivered work" in result.output
    assert _shm_group_backlog(db_path) == {"modulith-retired": 3}


def test_broker_drop_group_names_the_shm_store_before_confirming(
    make_fake_app, monkeypatch, tmp_path
):
    make_fake_app({"orders": ""})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    db_path = _seed_shm_groups(tmp_path, monkeypatch, {"modulith-retired": 3})

    result = runner.invoke(app, ["broker", "drop-group", "modulith-retired"], input="n\n")

    assert result.exit_code == 1, result.output
    assert f"shm broker store: {db_path}" in result.output
    assert result.output.index(str(db_path)) < result.output.index("Drop group")


def test_broker_drop_group_does_not_create_a_missing_shm_store(
    make_fake_app, monkeypatch, tmp_path
):
    make_fake_app({"orders": ""})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    state_home = tmp_path / "empty-state-home"
    monkeypatch.setenv("XDG_STATE_HOME", str(state_home))

    result = runner.invoke(app, ["broker", "drop-group", "modulith-retired", "--yes"])

    assert result.exit_code == 1, result.output
    assert "no shm broker store" in result.output
    assert not state_home.exists()


def test_broker_drop_group_refuses_a_broker_without_a_group_ledger_before_connecting(
    make_fake_app, monkeypatch
):
    make_fake_app({"orders": ""})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_BROKER", "redis-streams")
    with socket.socket() as redis_stand_in:
        redis_stand_in.bind(("127.0.0.1", 0))
        redis_stand_in.listen()
        monkeypatch.setenv("REDIS_URL", f"redis://127.0.0.1:{redis_stand_in.getsockname()[1]}")

        result = runner.invoke(app, ["broker", "drop-group", "modulith-retired", "--yes"])

        assert result.exit_code == 1, result.output
        assert (
            "error: broker 'redis-streams' keeps no per-group subscription ledger; "
            "drop-group applies to shm and database"
        ) in result.stderr
        pending, _, _ = select.select([redis_stand_in], [], [], 0)
        assert not pending, "drop-group connected to the broker before refusing it"


def _database_project(tmp_path: Path, monkeypatch, db_file: Path) -> str:
    url = f"sqlite+aiosqlite:///{db_file}"
    (tmp_path / "pyproject.toml").write_text(
        f'[tool.modulith]\nbroker = "database"\n[tool.modulith.broker_options]\nurl = "{url}"\n'
    )
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    return url


def test_broker_drop_group_on_the_database_broker_names_its_store_and_sole_targets(
    make_fake_app, monkeypatch, tmp_path
):
    from modulith.adapters.db_broker import DatabaseBroker

    make_fake_app({"orders": ""})
    db_file = tmp_path / "broker.db"
    url = _database_project(tmp_path, monkeypatch, db_file)

    async def seed() -> None:
        broker = DatabaseBroker(url=url)
        try:
            await broker.subscribe(["t.Only", "t.Shared"], "modulith-retired")
            await broker.subscribe(["t.Shared"], "modulith-orders")
        finally:
            await broker.close()

    asyncio.run(seed())
    conn = sqlite3.connect(db_file)
    conn.execute("UPDATE broker_subscription SET updated_at='2000-01-01 00:00:00.000000'")
    conn.commit()
    conn.close()

    result = runner.invoke(app, ["broker", "drop-group", "modulith-retired"], input="n\n")

    assert result.exit_code == 1, result.output
    assert f"database broker store: {url}" in result.output
    assert "only subscriber of 't.Only'" in result.output
    assert "t.Shared" not in result.output
    assert "NoSubscribersError" in result.output


def _seed_database_subscriptions(
    url: str, db_file: Path, subscriptions: dict[str, list[str]], *, served_recently: bool
) -> None:
    from modulith.adapters.db_broker import DatabaseBroker

    async def seed() -> None:
        broker = DatabaseBroker(url=url)
        try:
            for group, targets in subscriptions.items():
                await broker.subscribe(targets, group)
        finally:
            await broker.close()

    asyncio.run(seed())
    if not served_recently:
        conn = sqlite3.connect(db_file)
        conn.execute("UPDATE broker_subscription SET updated_at='2000-01-01 00:00:00.000000'")
        conn.commit()
        conn.close()


@pytest.mark.parametrize(
    ("options", "expected", "absent"),
    [
        (
            {"NO_SUBSCRIBER_POLICY": "store", "ORPHAN_RETENTION_SECONDS": "3600"},
            [
                "kept for 3600 s (orphan_retention_seconds)",
                "replayed to every group that subscribes before then",
                "pruned undelivered",
            ],
            ["retained until a group subscribes", "NoSubscribersError"],
        ),
        (
            {"NO_SUBSCRIBER_POLICY": "store", "ORPHAN_REPLAY_POLICY": "first_groups"},
            [
                "kept for 86400 s (orphan_retention_seconds)",
                "replayed to the first group that subscribes before then",
            ],
            ["retained until a group subscribes"],
        ),
        (
            {
                "NO_SUBSCRIBER_POLICY": "store",
                "ORPHAN_REPLAY_POLICY": "expected_groups",
                "EXPECTED_CONSUMER_GROUPS": '{"t.Only": ["modulith-orders"]}',
            },
            [
                "go at once to the groups expected_consumer_groups lists for each target",
                "a group that subscribes later receives none of them",
                "a publish to a target with no expected_consumer_groups entry "
                "raises ConfigurationError",
            ],
            ["retained until a group subscribes", "kept for", "fanned out"],
        ),
        (
            {"NO_SUBSCRIBER_POLICY": "wait", "NO_SUBSCRIBER_WAIT_TIMEOUT_SECONDS": "5"},
            [
                "each later publish to them waits up to 5 s (no_subscriber_wait_timeout_seconds)",
                "succeeds if a group subscribes meanwhile",
                "raises NoSubscribersError otherwise",
            ],
            [],
        ),
        (
            {"NO_SUBSCRIBER_POLICY": "store", "ORPHAN_RETENTION_SECONDS": "2592000"},
            ["kept for 2592000 s (orphan_retention_seconds)"],
            ["e+06"],
        ),
        (
            {"NO_SUBSCRIBER_POLICY": "wait", "NO_SUBSCRIBER_WAIT_TIMEOUT_SECONDS": "1234567"},
            ["waits up to 1234567 s (no_subscriber_wait_timeout_seconds)"],
            ["e+06"],
        ),
    ],
    ids=[
        "store-ttl_all_groups",
        "store-first_groups",
        "store-expected_groups",
        "wait",
        "store-retention-in-plain-seconds",
        "wait-timeout-in-plain-seconds",
    ],
)
def test_broker_drop_group_on_the_database_broker_states_what_happens_to_later_publishes(
    make_fake_app, monkeypatch, tmp_path, options, expected, absent
):
    make_fake_app({"orders": ""})
    db_file = tmp_path / "broker.db"
    url = _database_project(tmp_path, monkeypatch, db_file)
    for key, value in options.items():
        monkeypatch.setenv(f"MODULITH_BROKER_{key}", value)
    _seed_database_subscriptions(
        url, db_file, {"modulith-retired": ["t.Only"]}, served_recently=False
    )

    result = runner.invoke(app, ["broker", "drop-group", "modulith-retired"], input="n\n")

    assert result.exit_code == 1, result.output
    assert "only subscriber of 't.Only'" in result.output
    for fragment in expected:
        assert fragment in result.output
    for fragment in absent:
        assert fragment not in result.output


def test_broker_drop_group_on_the_shm_broker_states_the_orphan_retention(
    make_fake_app, monkeypatch, tmp_path
):
    make_fake_app({"orders": ""})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_BROKER_ORPHAN_RETENTION_SECONDS", "7200")
    _seed_shm_groups(tmp_path, monkeypatch, {"modulith-retired": 1})

    result = runner.invoke(app, ["broker", "drop-group", "modulith-retired"], input="n\n")

    assert result.exit_code == 1, result.output
    assert "only subscriber of 'fakeapp.contracts.modulith-retired'" in result.output
    assert (
        "kept for 7200 s (orphan_retention_seconds) and replayed to a group that "
        "subscribes within that time" in result.output
    )
    assert (
        "as far as the replay's page limit allows: 8 pages below the store's publish "
        "budget (max_store_bytes), or halfway from the used pages to there under "
        'completion_mode="mark"' in result.output
    )
    assert "reach no consumer" not in result.output


def test_broker_drop_group_on_the_shm_broker_prints_retention_in_plain_seconds(
    make_fake_app, monkeypatch, tmp_path
):
    make_fake_app({"orders": ""})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_BROKER_ORPHAN_RETENTION_SECONDS", "2592000")
    _seed_shm_groups(tmp_path, monkeypatch, {"modulith-retired": 1})

    result = runner.invoke(app, ["broker", "drop-group", "modulith-retired"], input="n\n")

    assert result.exit_code == 1, result.output
    assert "kept for 2592000 s (orphan_retention_seconds)" in result.output
    assert "e+06" not in result.output


def test_broker_drop_group_refusal_on_the_shm_broker_says_a_resubscribing_group_is_replayed(
    make_fake_app, monkeypatch, tmp_path
):
    make_fake_app({"orders": ""})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    db_path = _seed_shm_groups(tmp_path, monkeypatch, {"modulith-orders": 2})

    refused = runner.invoke(app, ["broker", "drop-group", "modulith-orders", "--yes"])

    assert refused.exit_code == 1, refused.output
    assert "deletes its queued messages undelivered" not in refused.output
    assert (
        "a group that subscribes again within orphan_retention_seconds is replayed "
        "the retained ones" in refused.output
    )
    assert "--force" in refused.output
    assert _shm_group_backlog(db_path) == {"modulith-orders": 2}


def test_broker_drop_group_refusal_on_the_database_broker_still_says_queued_messages_go(
    make_fake_app, monkeypatch, tmp_path
):
    make_fake_app({"orders": ""})
    db_file = tmp_path / "broker.db"
    url = _database_project(tmp_path, monkeypatch, db_file)
    _seed_database_subscriptions(
        url, db_file, {"modulith-orders": ["t.Only"]}, served_recently=True
    )

    refused = runner.invoke(app, ["broker", "drop-group", "modulith-orders", "--yes"])

    assert refused.exit_code == 1, refused.output
    assert "deletes its queued messages undelivered" in refused.output
    assert "is replayed the retained ones" not in refused.output


def test_broker_drop_group_help_qualifies_the_deleted_messages_on_shm() -> None:
    result = runner.invoke(app, ["broker", "drop-group", "--help"], env={"COLUMNS": "400"})

    assert result.exit_code == 0, result.output
    text = " ".join(result.output.split())
    assert "a group that subscribes again within the retention window is replayed" in text


def _expected_groups_options(monkeypatch, groups: dict[str, list[str]]) -> None:
    monkeypatch.setenv("MODULITH_BROKER_NO_SUBSCRIBER_POLICY", "store")
    monkeypatch.setenv("MODULITH_BROKER_ORPHAN_REPLAY_POLICY", "expected_groups")
    monkeypatch.setenv("MODULITH_BROKER_EXPECTED_CONSUMER_GROUPS", json.dumps(groups))


def test_broker_drop_group_says_expected_consumer_groups_still_routes_to_the_group(
    make_fake_app, monkeypatch, tmp_path
):
    make_fake_app({"orders": ""})
    db_file = tmp_path / "broker.db"
    url = _database_project(tmp_path, monkeypatch, db_file)
    _expected_groups_options(
        monkeypatch, {"t.Only": ["modulith-retired"], "t.Other": ["modulith-orders"]}
    )
    _seed_database_subscriptions(
        url, db_file, {"modulith-retired": ["t.Only"]}, served_recently=False
    )

    result = runner.invoke(app, ["broker", "drop-group", "modulith-retired", "--yes"])

    assert result.exit_code == 0, result.output
    assert "expected_consumer_groups still lists 'modulith-retired' for 't.Only'" in result.output
    assert "every later publish to them queues a pending message for it again" in result.output
    assert "delete the 't.Only' key from expected_consumer_groups" in result.output
    assert "from the group list of 't.Only'" not in result.output
    assert "reports it again" not in result.output
    assert "modulith run --topology processes" in result.output
    assert "no module derives it" in result.output
    assert "t.Other" not in result.output
    assert "dropped group 'modulith-retired'" in result.output


def test_broker_drop_group_says_which_expected_consumer_groups_entries_to_delete_or_trim(
    make_fake_app, monkeypatch, tmp_path
):
    make_fake_app({"orders": ""})
    db_file = tmp_path / "broker.db"
    url = _database_project(tmp_path, monkeypatch, db_file)
    _expected_groups_options(
        monkeypatch,
        {
            "t.Sole": ["modulith-retired"],
            "t.Shared": ["modulith-orders", "modulith-retired"],
        },
    )
    _seed_database_subscriptions(
        url, db_file, {"modulith-retired": ["t.Sole", "t.Shared"]}, served_recently=False
    )

    result = runner.invoke(app, ["broker", "drop-group", "modulith-retired", "--yes"])

    assert result.exit_code == 0, result.output
    assert "delete the 't.Sole' key from expected_consumer_groups" in result.output
    assert (
        "remove 'modulith-retired' from the group list of 't.Shared' in expected_consumer_groups"
        in result.output
    )
    assert "delete the 't.Shared' key" not in result.output
    assert "from the group list of 't.Sole'" not in result.output


def test_broker_drop_group_no_entry_warning_matches_what_a_publish_does(
    make_fake_app, monkeypatch, tmp_path
):
    from modulith.adapters.db_broker import DatabaseBroker
    from modulith.config import ConfigurationError

    make_fake_app({"orders": ""})
    db_file = tmp_path / "broker.db"
    url = _database_project(tmp_path, monkeypatch, db_file)
    _expected_groups_options(monkeypatch, {"t.Other": ["modulith-orders"]})
    _seed_database_subscriptions(
        url, db_file, {"modulith-retired": ["t.Only"]}, served_recently=False
    )

    result = runner.invoke(app, ["broker", "drop-group", "modulith-retired", "--yes"])

    assert result.exit_code == 0, result.output
    assert (
        "a publish to a target with no expected_consumer_groups entry raises ConfigurationError"
        in result.output
    )

    async def publish() -> None:
        broker = DatabaseBroker(
            url=url,
            no_subscriber_policy="store",
            orphan_replay_policy="expected_groups",
            expected_consumer_groups={"t.Other": ["modulith-orders"]},
        )
        try:
            await broker.publish("t.Only", b"x", {"event_type": "t.Only"})
        finally:
            await broker.close()

    with pytest.raises(ConfigurationError, match="expected_consumer_groups"):
        asyncio.run(publish())


def test_broker_drop_group_refusal_names_expected_consumer_groups_routing(
    make_fake_app, monkeypatch, tmp_path
):
    make_fake_app({"orders": ""})
    db_file = tmp_path / "broker.db"
    url = _database_project(tmp_path, monkeypatch, db_file)
    _expected_groups_options(monkeypatch, {"t.Only": ["modulith-retired"]})
    _seed_database_subscriptions(
        url, db_file, {"modulith-retired": ["t.Only"]}, served_recently=True
    )

    refused = runner.invoke(app, ["broker", "drop-group", "modulith-retired", "--yes"])

    assert refused.exit_code == 1, refused.output
    assert "receive no new publications until" not in refused.output
    assert "expected_consumer_groups keeps queueing publishes to 't.Only' for it" in (
        refused.output
    )
    assert "--force" in refused.output


def test_broker_drop_group_force_help_describes_the_live_group_guard() -> None:
    result = runner.invoke(app, ["broker", "drop-group", "--help"], env={"COLUMNS": "400"})

    assert result.exit_code == 0, result.output
    assert (
        "Drop the group even though a current module derives it or a consumer served "
        "it in the last 24 h." in result.output
    )


def test_broker_drop_group_does_not_create_a_missing_database_store(
    make_fake_app, monkeypatch, tmp_path
):
    make_fake_app({"orders": ""})
    db_file = tmp_path / "absent.db"
    _database_project(tmp_path, monkeypatch, db_file)

    result = runner.invoke(app, ["broker", "drop-group", "modulith-retired", "--yes"])

    assert result.exit_code == 1, result.output
    assert "no database broker tables" in result.output
    assert not db_file.exists()


def _embedded_database_project(monkeypatch, tmp_path: Path) -> Path:
    """A database broker with no URL; returns the empty state home its SQLite file would go in."""
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_BROKER", "database")
    state_home = tmp_path / "empty-state-home"
    monkeypatch.setenv("XDG_STATE_HOME", str(state_home))
    monkeypatch.setenv("LOCALAPPDATA", str(state_home))
    return state_home


@pytest.mark.parametrize(
    ("args", "outcome"),
    [
        (["drop-group", "modulith-retired", "--yes"], "nothing was removed"),
        (["dead-letter"], "nothing was listed or resubmitted"),
    ],
    ids=["drop-group", "dead-letter"],
)
def test_broker_commands_do_not_create_the_embedded_database_file(
    make_fake_app, monkeypatch, tmp_path, args, outcome
):
    from modulith.adapters._state_path import default_state_directory
    from modulith.config import DEFAULT_BROKER_DB_FILENAME

    make_fake_app({"orders": ""})
    state_home = _embedded_database_project(monkeypatch, tmp_path)
    db_file = default_state_directory("fakeapp") / DEFAULT_BROKER_DB_FILENAME

    result = runner.invoke(app, ["broker", *args])

    assert result.exit_code == 1, result.output
    assert not state_home.exists()
    assert f"error: no database broker store at {db_file}; {outcome}." in result.stderr
    assert "The first start with --topology processes makes it." in result.stderr


@pytest.mark.skipif(
    os.name == "nt" or os.geteuid() == 0, reason="needs a directory the user cannot enter"
)
@pytest.mark.parametrize("broker", ["shm", "database"])
@pytest.mark.parametrize(
    ("args", "outcome"),
    [
        (["drop-group", "modulith-retired", "--yes"], "nothing was removed"),
        (["dead-letter"], "nothing was listed or resubmitted"),
    ],
    ids=["drop-group", "dead-letter"],
)
def test_broker_commands_report_a_state_directory_they_may_not_enter(
    make_fake_app, monkeypatch, tmp_path, broker, args, outcome
):
    """The service runs as its own user, whose state directory is private."""
    make_fake_app({"orders": ""})
    _embedded_database_project(monkeypatch, tmp_path)
    monkeypatch.setenv("MODULITH_BROKER", broker)
    state_dir = tmp_path / "service-state"
    monkeypatch.setenv("MODULITH_BROKER_STATE_DIR", str(state_dir))
    state_dir.mkdir(mode=0o000)
    try:
        result = runner.invoke(app, ["broker", *args])
    finally:
        state_dir.chmod(0o700)

    assert result.exit_code == 1, result.output
    assert result.stderr.startswith(f"error: cannot read the {broker} broker store at {state_dir}")
    assert f"Permission denied; {outcome}. Run this as the user" in result.stderr
    assert len(result.stderr.splitlines()) == 1


@pytest.mark.parametrize(
    ("args", "expected"),
    [
        (
            ["drop-group", "modulith-retired", "--yes"],
            "dropped group 'modulith-retired': 1 subscription(s)",
        ),
        (["dead-letter"], "no dead-lettered messages"),
    ],
    ids=["drop-group", "dead-letter"],
)
@pytest.mark.parametrize("state_dir", [None, "custom-state"], ids=["default-dir", "state_dir"])
def test_broker_commands_use_the_embedded_database_file_the_service_creates(
    make_fake_app, monkeypatch, tmp_path, args, expected, state_dir
):
    from modulith.adapters._state_path import default_state_directory
    from modulith.config import DEFAULT_BROKER_DB_FILENAME

    make_fake_app({"orders": ""})
    _embedded_database_project(monkeypatch, tmp_path)
    if state_dir is None:
        directory = default_state_directory("fakeapp")
    else:
        directory = tmp_path / state_dir
        monkeypatch.setenv("MODULITH_BROKER_STATE_DIR", str(directory))
    directory.mkdir(parents=True, mode=0o700)
    db_file = directory / DEFAULT_BROKER_DB_FILENAME
    _seed_database_subscriptions(
        f"sqlite+aiosqlite:///{db_file}",
        db_file,
        {"modulith-retired": ["t.Order"]},
        served_recently=False,
    )

    result = runner.invoke(app, ["broker", *args])

    assert result.exit_code == 0, result.output
    assert expected in result.output


@pytest.mark.filterwarnings("ignore:Query string argument:sqlalchemy.exc.SAWarning")
@pytest.mark.parametrize(
    "args",
    [["drop-group", "modulith-retired", "--yes"], ["dead-letter"]],
    ids=["drop-group", "dead-letter"],
)
def test_broker_commands_mask_query_string_secrets_in_the_store_they_name(
    make_fake_app, monkeypatch, tmp_path, args
):
    make_fake_app({"orders": ""})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_BROKER", "database")
    db_file = tmp_path / "absent.db"
    monkeypatch.setenv("MODULITH_BROKER_URL", f"sqlite+aiosqlite:///{db_file}?password=hunter2")

    result = runner.invoke(app, ["broker", *args])

    assert result.exit_code == 1, result.output
    assert "no database broker tables" in result.output
    assert "hunter2" not in result.output
    assert f"{db_file}?***" in result.output


def _seed_dead_delivery(url: str) -> str:
    """One message fanned out to two groups: orders dead-letters it, billing completes it."""
    from modulith.adapters.db_broker import DatabaseBroker

    async def seed() -> str:
        broker = DatabaseBroker(url=url)
        try:
            await broker.subscribe(["t.Order"], "modulith-orders")
            await broker.subscribe(["t.Order"], "modulith-billing")
            await broker.publish("t.Order", b"{}", {"event_type": "t.Order"})
            (orders,) = await broker.claim_batch(
                "modulith-orders", batch_size=5, consumer_name="o1"
            )
            (billing,) = await broker.claim_batch(
                "modulith-billing", batch_size=5, consumer_name="b1"
            )
            await broker.fail(
                orders["id"], "boom: listener raised", consumer_name="o1", max_attempts=1
            )
            await broker.ack(billing["id"], consumer_name="b1")
            return str(orders["id"])
        finally:
            await broker.close()

    return asyncio.run(seed())


def _claim_for(url: str, group: str) -> list[dict]:
    from modulith.adapters.db_broker import DatabaseBroker

    async def claim() -> list[dict]:
        broker = DatabaseBroker(url=url)
        try:
            return await broker.claim_batch(group, batch_size=5, consumer_name="again")
        finally:
            await broker.close()

    return asyncio.run(claim())


@pytest.mark.parametrize("flags", [[], ["--list"]])
def test_broker_dead_letter_lists_an_exhausted_delivery_with_its_error(
    make_fake_app, monkeypatch, tmp_path, flags
):
    make_fake_app({"orders": ""})
    url = _database_project(tmp_path, monkeypatch, tmp_path / "broker.db")
    row_id = _seed_dead_delivery(url)

    result = runner.invoke(app, ["broker", "dead-letter", *flags])

    assert result.exit_code == 0, result.output
    assert "1 dead-lettered message(s):" in result.output
    assert (
        f"  {row_id}  t.Order  target=t.Order  group=modulith-orders  attempts=1  "
        "last_error=boom: listener raised"
    ) in result.output


def test_broker_dead_letter_retry_all_reaches_only_the_group_whose_delivery_died(
    make_fake_app, monkeypatch, tmp_path
):
    make_fake_app({"orders": ""})
    url = _database_project(tmp_path, monkeypatch, tmp_path / "broker.db")
    row_id = _seed_dead_delivery(url)

    result = runner.invoke(app, ["broker", "dead-letter", "--retry-all"])

    assert result.exit_code == 0, result.output
    assert "resubmitted 1 dead-lettered message(s)" in result.output
    assert _claim_for(url, "modulith-billing") == []
    assert [row["id"] for row in _claim_for(url, "modulith-orders")] == [row_id]


def _seed_shm_dead_delivery(tmp_path: Path, monkeypatch) -> Path:
    """One message fanned out to two groups: orders dead-letters it, billing completes it."""
    from modulith.adapters.shm_broker import ShmBroker, _resolve_shm_paths

    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "state-home"))
    _, db_path, hint_path = _resolve_shm_paths("fakeapp", {})

    async def seed() -> None:
        broker = ShmBroker(shm_name=str(hint_path), db_path=str(db_path), completion_mode="mark")
        try:
            await broker.subscribe(["t.Order"], "modulith-orders")
            await broker.subscribe(["t.Order"], "modulith-billing")
            await broker.publish("t.Order", b"{}", {"event_type": "t.Order"})
            (orders,) = await broker.claim_batch(
                "modulith-orders", batch_size=5, consumer_name="o1"
            )
            (billing,) = await broker.claim_batch(
                "modulith-billing", batch_size=5, consumer_name="b1"
            )
            await broker.fail(
                orders["id"], "boom: listener raised", consumer_name="o1", max_attempts=1
            )
            await broker.ack(billing["id"], consumer_name="b1")
        finally:
            await broker.close()

    asyncio.run(seed())
    return db_path


def _claim_from_shm(db_path: Path, group: str) -> list[dict]:
    from modulith.adapters.shm_broker import ShmBroker, _resolve_shm_paths

    _, _, hint_path = _resolve_shm_paths("fakeapp", {})

    async def claim() -> list[dict]:
        broker = ShmBroker(shm_name=str(hint_path), db_path=str(db_path))
        try:
            return await broker.claim_batch(group, batch_size=5, consumer_name="again")
        finally:
            await broker.close()

    return asyncio.run(claim())


def test_shm_broker_dead_letter_lists_an_exhausted_delivery_with_its_error(
    make_fake_app, monkeypatch, tmp_path
):
    make_fake_app({"orders": ""})
    import sqlite3

    db_path = _seed_shm_dead_delivery(tmp_path, monkeypatch)
    conn = sqlite3.connect(db_path)
    try:
        (row_id,) = conn.execute("SELECT id FROM shm_delivery WHERE status='dead'").fetchone()
    finally:
        conn.close()

    result = runner.invoke(app, ["broker", "dead-letter"])

    assert result.exit_code == 0, result.output
    assert "1 dead-lettered message(s):" in result.output
    assert (
        f"  {row_id}  t.Order  target=t.Order  group=modulith-orders  attempts=1  "
        "last_error=boom: listener raised"
    ) in result.output


def test_shm_broker_dead_letter_retry_all_reaches_only_the_group_whose_delivery_died(
    make_fake_app, monkeypatch, tmp_path
):
    make_fake_app({"orders": ""})
    db_path = _seed_shm_dead_delivery(tmp_path, monkeypatch)

    result = runner.invoke(app, ["broker", "dead-letter", "--retry-all"])

    assert result.exit_code == 0, result.output
    assert "resubmitted 1 dead-lettered message(s)" in result.output
    assert _claim_from_shm(db_path, "modulith-billing") == []
    assert [row["consumer_group"] for row in _claim_from_shm(db_path, "modulith-orders")] == [
        "modulith-orders"
    ]


def test_shm_broker_dead_letter_does_not_create_a_missing_store(
    make_fake_app, monkeypatch, tmp_path
):
    make_fake_app({"orders": ""})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    state_home = tmp_path / "empty-state-home"
    monkeypatch.setenv("XDG_STATE_HOME", str(state_home))

    result = runner.invoke(app, ["broker", "dead-letter", "--retry-all"])

    assert result.exit_code == 1, result.output
    assert "no shm broker store" in result.output
    assert not state_home.exists()


def test_broker_dead_letter_with_nothing_dead_says_so(make_fake_app, monkeypatch, tmp_path):
    from modulith.adapters.db_broker import DatabaseBroker

    make_fake_app({"orders": ""})
    url = _database_project(tmp_path, monkeypatch, tmp_path / "broker.db")

    async def seed() -> None:
        broker = DatabaseBroker(url=url)
        try:
            await broker.subscribe(["t.Order"], "modulith-orders")
        finally:
            await broker.close()

    asyncio.run(seed())

    result = runner.invoke(app, ["broker", "dead-letter", "--list"])

    assert result.exit_code == 0, result.output
    assert result.output.strip().endswith("no dead-lettered messages")


def test_broker_dead_letter_retry_all_reports_a_refusal_and_exits_1(
    make_fake_app, monkeypatch, tmp_path
):
    from modulith.adapters._dead_letter import DeadLetterRetryRefused
    from modulith.adapters.db_broker import DatabaseBroker

    make_fake_app({"orders": ""})
    url = _database_project(tmp_path, monkeypatch, tmp_path / "broker.db")

    async def seed() -> None:
        broker = DatabaseBroker(url=url)
        try:
            await broker.subscribe(["t.Order"], "modulith-orders")
        finally:
            await broker.close()

    asyncio.run(seed())

    async def refuse(self: DatabaseBroker) -> int:
        raise DeadLetterRetryRefused("t.Order has consumer groups modulith-a, modulith-b")

    monkeypatch.setattr(DatabaseBroker, "retry_dead_letters", refuse)

    result = runner.invoke(app, ["broker", "dead-letter", "--retry-all"])

    assert result.exit_code == 1, result.output
    assert "error: t.Order has consumer groups modulith-a, modulith-b" in result.stderr


def test_broker_dead_letter_flag_conflict_is_reported_before_any_environment_check(
    make_fake_app, monkeypatch, tmp_path
):
    make_fake_app({"orders": ""})
    state_home = tmp_path / "empty-state-home"
    monkeypatch.setenv("XDG_STATE_HOME", str(state_home))
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")

    result = runner.invoke(app, ["broker", "dead-letter", "--list", "--retry-all"])

    assert result.exit_code == 1
    assert "--list and --retry-all are mutually exclusive" in result.stderr
    assert "no shm broker store" not in result.output
    assert not state_home.exists()


@pytest.mark.parametrize("flags", [[], ["--retry-all"]])
def test_broker_dead_letter_names_a_broker_without_the_methods(
    make_fake_app, monkeypatch, tmp_path, flags
):
    from modulith.adapters.db_broker import DatabaseBroker

    make_fake_app({"orders": ""})
    _database_project(tmp_path, monkeypatch, tmp_path / "broker.db")
    monkeypatch.delattr(DatabaseBroker, "list_dead_letters")
    monkeypatch.delattr(DatabaseBroker, "retry_dead_letters")

    result = runner.invoke(app, ["broker", "dead-letter", *flags])

    assert result.exit_code == 1, result.output
    assert "broker 'database' does not support dead-letter inspection" in result.stderr


def test_broker_dead_letter_does_not_create_a_missing_database_store(
    make_fake_app, monkeypatch, tmp_path
):
    make_fake_app({"orders": ""})
    db_file = tmp_path / "absent.db"
    _database_project(tmp_path, monkeypatch, db_file)

    result = runner.invoke(app, ["broker", "dead-letter"])

    assert result.exit_code == 1, result.output
    assert "no database broker tables" in result.stderr
    assert not db_file.exists()


def test_broker_dead_letter_prints_a_multi_line_error_on_one_line(
    make_fake_app, monkeypatch, tmp_path
):
    from modulith.adapters.db_broker import DatabaseBroker

    make_fake_app({"orders": ""})
    url = _database_project(tmp_path, monkeypatch, tmp_path / "broker.db")

    async def seed() -> None:
        broker = DatabaseBroker(url=url)
        try:
            await broker.subscribe(["t.Order"], "modulith-orders")
            await broker.publish("t.Order", b"{}", {"event_type": "t.Order"})
            [row] = await broker.claim_batch("modulith-orders", batch_size=1, consumer_name="o1")
            await broker.fail(
                row["id"], "ValueError: bad\nsecond line", consumer_name="o1", max_attempts=1
            )
        finally:
            await broker.close()

    asyncio.run(seed())

    result = runner.invoke(app, ["broker", "dead-letter"])

    assert result.exit_code == 0, result.output
    header, entry = result.output.splitlines()
    assert header == "1 dead-lettered message(s):"
    assert entry.endswith(r"last_error=ValueError: bad\nsecond line")


_BROKER_COMMANDS = pytest.mark.parametrize(
    "args",
    [["dead-letter"], ["dead-letter", "--retry-all"], ["drop-group", "modulith-old", "--yes"]],
    ids=["list", "retry-all", "drop-group"],
)


@_BROKER_COMMANDS
def test_broker_commands_report_an_unreachable_database_in_one_line(
    make_fake_app, monkeypatch, args
):
    make_fake_app({"orders": ""})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_BROKER", "database")
    where = f"127.0.0.1:{_free_port()}/shop"
    monkeypatch.setenv("MODULITH_BROKER_URL", f"postgresql+asyncpg://app:s3cret@{where}")

    result = runner.invoke(app, ["broker", *args])

    assert result.exit_code == 1, result.output
    [error] = result.stderr.splitlines()
    assert error.startswith(
        f"error: cannot use the database broker at postgresql+asyncpg://***@{where}: "
        "ConnectionRefusedError: "
    )


def test_broker_dead_letter_reports_an_unreachable_redis_in_one_line(make_fake_app, monkeypatch):
    make_fake_app({"orders": ""})
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_BROKER", "redis-streams")
    address = f"127.0.0.1:{_free_port()}"
    monkeypatch.setenv("REDIS_URL", f"redis://:s3cret@{address}/0")

    result = runner.invoke(app, ["broker", "dead-letter"])

    assert result.exit_code == 1, result.output
    [error] = result.stderr.splitlines()
    assert error.startswith(
        f"error: cannot use the redis-streams broker at redis://***@{address}/0: ConnectionError: "
    )
    assert "s3cret" not in result.output


@_BROKER_COMMANDS
def test_broker_commands_name_an_unknown_package_before_looking_for_its_store(
    monkeypatch, tmp_path, args
):
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("MODULITH_PACKAGE", raising=False)

    result = runner.invoke(app, ["broker", *args])

    assert result.exit_code == 1, result.output
    assert "could not determine the application package" in result.stderr
    assert "broker store" not in result.output


@pytest.mark.parametrize("args", [["broker", "dead-letter"], ["k8s-manifest"]])
def test_a_command_does_not_warn_about_the_topology_it_chose_itself(
    make_fake_app, monkeypatch, tmp_path, caplog, args
):
    make_fake_app({"orders": ""})
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")

    result = runner.invoke(app, args)

    assert result.exit_code == 1, result.output
    assert "topology='processes'" not in caplog.text


@pytest.fixture
def redis_dead_letter_project(make_fake_app, monkeypatch, tmp_path, redis_url, redis_key_prefix):
    """A Redis-configured app holding one dead letter for group ``modulith-orders``."""
    from modulith.adapters.redis_broker import RedisStreamsBroker

    make_fake_app({"orders": ""})
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith]\nbroker = "redis-streams"\n[tool.modulith.broker_options]\n'
        f'url = "{redis_url}"\nstream_prefix = "{redis_key_prefix}"\n'
    )
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.delenv("REDIS_URL", raising=False)
    monkeypatch.delenv("MODULITH_STREAM_PREFIX", raising=False)

    async def seed() -> None:
        broker = RedisStreamsBroker(url=redis_url, stream_prefix=redis_key_prefix)
        try:
            await broker.ensure_group("t.Order", "modulith-orders")
            await broker.publish("t.Order", b"{}", {"event_type": "t.Order"})
            [(_key, [(message_id, fields)])] = await broker.read(
                "t.Order", consumer="o1", group="modulith-orders", block_ms=50
            )
            # As the consumer does: the renewal marks it started, its first delivery.
            await broker.renew_claim(
                "t.Order", message_id.decode(), consumer="o1", group="modulith-orders"
            )
            await broker.dead_letter("t.Order", message_id.decode(), fields, "modulith-orders")
        finally:
            await broker.close()

    asyncio.run(seed())
    yield redis_key_prefix

    import redis

    client = redis.Redis.from_url(redis_url)
    try:
        for key in client.scan_iter(match=f"{redis_key_prefix}*"):
            client.delete(key)
    finally:
        client.close()


@pytest.mark.integration
def test_broker_dead_letter_lists_a_redis_dead_letter(redis_dead_letter_project):
    result = runner.invoke(app, ["broker", "dead-letter"])

    assert result.exit_code == 0, result.output
    assert "1 dead-lettered message(s):" in result.output
    assert "t.Order  target=t.Order  group=modulith-orders  attempts=1  last_error=None" in (
        result.output
    )


@pytest.mark.integration
def test_broker_dead_letter_retry_all_resubmits_a_redis_dead_letter(
    redis_dead_letter_project, redis_url
):
    from modulith.adapters.redis_broker import RedisStreamsBroker

    result = runner.invoke(app, ["broker", "dead-letter", "--retry-all"])

    assert result.exit_code == 0, result.output
    assert "resubmitted 1 dead-lettered message(s)" in result.output

    async def remaining() -> int:
        broker = RedisStreamsBroker(url=redis_url, stream_prefix=redis_dead_letter_project)
        try:
            return len(await broker.list_dead_letters())
        finally:
            await broker.close()

    assert asyncio.run(remaining()) == 0


@pytest.mark.integration
def test_broker_dead_letter_retry_all_exits_1_rather_than_trim_unread_events(
    redis_dead_letter_project, redis_url, monkeypatch
):
    """Five events no consumer has read fill a stream capped at five, so
    re-adding the dead letter would trim one of them."""
    import redis

    monkeypatch.setenv("MODULITH_STREAM_MAXLEN", "5")
    stream = f"{redis_dead_letter_project}.t.Order"
    client = redis.Redis.from_url(redis_url)
    try:
        for _ in range(5):
            client.xadd(stream, {b"data": b"{}"})

        result = runner.invoke(app, ["broker", "dead-letter", "--retry-all"])

        assert result.exit_code == 1, result.output
        assert "0 dead-lettered message(s) were resubmitted" in result.stderr
        assert "t.Order" in result.stderr
        assert "run it again once the consumers have caught up" in result.stderr
        assert client.xlen(f"{stream}.dead") == 1
        assert client.xlen(stream) == 6
    finally:
        client.close()


@pytest.mark.integration
def test_broker_dead_letter_retry_all_reports_a_redis_timeout_in_one_line(
    redis_dead_letter_project, redis_url, monkeypatch
):
    """A retry whose script outlived the client's socket timeout ended in a
    redis TimeoutError traceback, although Redis went on to finish it."""
    import redis

    from modulith.adapters.redis_broker import RedisStreamsBroker

    separator = "&" if "?" in redis_url else "?"
    monkeypatch.setenv("REDIS_URL", f"{redis_url}{separator}socket_timeout=0.3")
    client = redis.Redis.from_url(redis_url)
    resubmit = RedisStreamsBroker._resubmit

    async def pause_writes(broker, *args, **kwargs):
        # CLI startup and discovery can outlast the pause on a busy machine.
        # Pause only when the real retry is ready to read and run its script.
        client.execute_command("CLIENT", "PAUSE", 3000, "WRITE")
        return await resubmit(broker, *args, **kwargs)

    monkeypatch.setattr(RedisStreamsBroker, "_resubmit", pause_writes)
    try:
        result = runner.invoke(app, ["broker", "dead-letter", "--retry-all"])
    finally:
        client.execute_command("CLIENT", "UNPAUSE")
        client.close()

    assert result.exit_code == 1, result.output
    assert result.stderr.startswith("error: cannot use the redis-streams broker at redis://")
    assert "TimeoutError: " in result.stderr
    assert result.stderr.count("\n") == 1
    assert "Some may have been resubmitted: list them to see what is left" in result.stderr


@pytest.mark.integration
@pytest.mark.parametrize("backend", ["postgres", "mysql"])
@pytest.mark.parametrize("command", [["outbox", "status"], ["broker", "dead-letter"]])
def test_a_store_whose_tables_the_user_may_not_read_is_a_one_line_error(
    backend: str, command: list[str], request, make_fake_app, monkeypatch
) -> None:
    """A database user without privileges on the tables `modulith migrate`
    made got a traceback of about 200 lines and exit 2."""
    from sqlalchemy import create_engine, text
    from sqlalchemy.engine import make_url

    disposable = {"postgres": _disposable_postgres_database, "mysql": _disposable_mysql_database}
    # A database of its own: the session's would keep the tables migrate makes.
    with contextlib.contextmanager(disposable[backend])(
        request.getfixturevalue(f"{backend}_url")
    ) as url:
        admin = make_url(url)
        migrated = runner.invoke(app, ["migrate", "--url", admin.render_as_string(False)])
        assert migrated.exit_code == 0, migrated.output
        user = f"ro_{uuid4().hex[:12]}"
        sync = "postgresql+psycopg" if backend == "postgres" else "mysql+pymysql"
        engine = create_engine(admin.set(drivername=sync), isolation_level="AUTOCOMMIT")
        if backend == "postgres":
            create = [f"CREATE ROLE {user} LOGIN PASSWORD 'SECro'"]
            drop = f"DROP ROLE IF EXISTS {user}"
        else:
            # A user with no privilege in the database cannot open a connection to it.
            create = [
                f"CREATE USER '{user}'@'%' IDENTIFIED BY 'SECro'",
                f"GRANT SELECT ON `{admin.database}`.modulith_alembic_version TO '{user}'@'%'",
            ]
            drop = f"DROP USER IF EXISTS '{user}'@'%'"
        try:
            with engine.connect() as conn:
                for statement in create:
                    conn.execute(text(statement))
            restricted = admin.set(username=user, password="SECro")
            _point_both_stores_at(restricted.render_as_string(False), monkeypatch)
            make_fake_app({"orders": ""})

            result = runner.invoke(app, command)
        finally:
            with engine.connect() as conn:
                conn.execute(text(drop))
            engine.dispose()

    assert result.exit_code == 1, result.output
    assert isinstance(result.exception, SystemExit), result.exception
    assert result.stderr.startswith("error: cannot use the "), result.stderr
    assert " denied " in result.stderr
    assert "Grant the configured user access to the tables" in result.stderr
    assert len(result.stderr.splitlines()) == 1, result.stderr
    assert "SECro" not in result.output


# ---------------------------------------------------------------------------
# modulith k8s-manifest / openapi — where --output goes and what it may replace
# ---------------------------------------------------------------------------

_HAND_EDITED = "# hand-edited\n"


@pytest.fixture
def generated_output(make_fake_app, monkeypatch, tmp_path) -> Path:
    """An app both generators accept, and an --output file that already exists."""
    make_fake_app(
        {
            "orders": "from fastapi import APIRouter\nrouter = APIRouter()\n\n"
            "@router.get('/x')\nasync def x() -> dict[str, str]:\n    return {}\n"
        }
    )
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith]\npackage = "fakeapp"\nbroker = "database"\n'
        '[tool.modulith.broker_options]\nurl = "postgresql+asyncpg://u@db/app"\n'
    )
    monkeypatch.chdir(tmp_path)
    output = tmp_path / "generated.out"
    output.write_text(_HAND_EDITED)
    return output


@pytest.mark.parametrize("command", ["k8s-manifest", "openapi"])
def test_generated_output_does_not_replace_an_existing_file_without_force(
    command: str, generated_output: Path
) -> None:
    result = runner.invoke(app, [command, "--output", str(generated_output)])

    assert result.exit_code == 1, result.output
    assert f"{generated_output} already exists" in result.stderr
    assert "--force" in result.stderr
    assert generated_output.read_text() == _HAND_EDITED


@pytest.mark.parametrize("command", ["k8s-manifest", "openapi"])
def test_generated_output_replaces_an_existing_file_with_force(
    command: str, generated_output: Path
) -> None:
    result = runner.invoke(app, [command, "--output", str(generated_output), "--force"])

    assert result.exit_code == 0, result.output
    assert generated_output.read_text() != _HAND_EDITED


def test_openapi_regenerates_its_own_document_without_force(generated_output: Path) -> None:
    """As CI scripts do that were written when the command never refused."""
    generated_output.write_text('{"openapi": "3.0.3", "info": {}, "paths": {"/old": {}}}')

    result = runner.invoke(app, ["openapi", "--output", str(generated_output)])

    assert result.exit_code == 0, result.output
    assert list(json.loads(generated_output.read_text())["paths"]) == ["/orders/x"]


@pytest.mark.parametrize(
    "content",
    [b"", b"[]", b'{"name": "shop"}', b"openapi: 3.1.0\n", b"\xff\xfe", b"[" * 100_000],
)
def test_openapi_refuses_any_other_existing_file_without_force(
    content: bytes, generated_output: Path
) -> None:
    generated_output.write_bytes(content)

    result = runner.invoke(app, ["openapi", "--output", str(generated_output)])

    assert result.exit_code == 1, result.output
    assert "--force" in result.stderr
    assert generated_output.read_bytes() == content


def test_k8s_manifest_needs_force_to_replace_an_earlier_manifest(generated_output: Path) -> None:
    first = runner.invoke(app, ["k8s-manifest", "--output", str(generated_output), "--force"])
    assert first.exit_code == 0, first.output

    result = runner.invoke(app, ["k8s-manifest", "--output", str(generated_output)])

    assert result.exit_code == 1, result.output
    assert "--force" in result.stderr


@pytest.mark.parametrize(("command", "starts"), [("k8s-manifest", "# "), ("openapi", "{")])
def test_generated_stdout_holds_the_document_alone(
    command: str, starts: str, make_fake_app, monkeypatch, tmp_path
) -> None:
    """What the application prints while it is imported is not part of it."""
    make_fake_app(
        {
            "orders": "print('loading settings')\nfrom fastapi import APIRouter\n"
            "router = APIRouter()\n\n@router.get('/x')\nasync def x() -> None: ...\n",
            "listening": "",
        }
    )
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith]\npackage = "fakeapp"\nbroker = "database"\n'
    )
    monkeypatch.chdir(tmp_path)

    result = runner.invoke(app, [command, "--output", "-"])

    assert result.exit_code == 0, result.output
    assert result.stdout.startswith(starts)
    assert "loading settings" not in result.stdout
    assert "loading settings" in result.stderr
    assert not (tmp_path / "-").exists()
    if command == "openapi":
        assert list(json.loads(result.stdout)["paths"]) == ["/orders/x"]


# ---------------------------------------------------------------------------
# modulith migrate
# ---------------------------------------------------------------------------


def _packaged_head() -> str:
    from alembic.config import Config
    from alembic.script import ScriptDirectory

    import modulith

    ini = Path(modulith.__file__).parent / "adapters" / "alembic.ini"
    head = ScriptDirectory.from_config(Config(str(ini))).get_current_head()
    assert head is not None
    return head


def _sqlite_tables(db_file: Path) -> set[str]:
    with sqlite3.connect(db_file) as conn:
        rows = conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'").fetchall()
    return {name for (name,) in rows}


def _sqlite_revision(db_file: Path) -> str:
    with sqlite3.connect(db_file) as conn:
        (revision,) = conn.execute("SELECT version_num FROM modulith_alembic_version").fetchone()
    return str(revision)


def _migrate_project(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, tool_modulith: str = ""
) -> Path:
    """A project whose pyproject holds ``tool_modulith``, with no MODULITH_* env."""
    for name in list(os.environ):
        if name.startswith("MODULITH_"):
            monkeypatch.delenv(name)
    project = tmp_path / "project"
    project.mkdir()
    (project / "pyproject.toml").write_text(
        f'[project]\nname = "migrateapp"\n\n[tool.modulith]\n{tool_modulith}', encoding="utf-8"
    )
    monkeypatch.chdir(project)
    return project


def test_migrate_applies_the_packaged_chain_to_the_configured_outbox_url(
    tmp_path, monkeypatch
) -> None:
    db_file = tmp_path / "durable.db"
    _migrate_project(
        tmp_path, monkeypatch, tool_modulith=f'outbox_url = "sqlite+aiosqlite:///{db_file}"\n'
    )

    result = runner.invoke(app, ["migrate"])

    assert result.exit_code == 0, result.output
    assert f"migrated sqlite:///{db_file} to head" in result.output
    assert {
        "event_publications",
        "event_publications_archive",
        "broker_subscription",
        "broker_message",
    } <= _sqlite_tables(db_file)
    assert _sqlite_revision(db_file) == _packaged_head()


def test_migrate_moves_a_revision_tracked_in_alembic_version_to_its_own_table(
    tmp_path, monkeypatch
) -> None:
    db_file = tmp_path / "legacy.db"
    _migrate_project(tmp_path, monkeypatch)
    assert runner.invoke(app, ["migrate", "--url", f"sqlite:///{db_file}"]).exit_code == 0
    with sqlite3.connect(db_file) as conn:
        conn.execute("DROP TABLE IF EXISTS modulith_alembic_version")
        conn.execute("DROP TABLE IF EXISTS alembic_version")
        conn.execute("CREATE TABLE alembic_version (version_num VARCHAR(32) PRIMARY KEY)")
        conn.execute("INSERT INTO alembic_version VALUES (?)", (_packaged_head(),))

    result = runner.invoke(app, ["migrate", "--url", f"sqlite:///{db_file}"])

    assert result.exit_code == 0, result.output
    assert "alembic_version" not in _sqlite_tables(db_file)
    assert _sqlite_revision(db_file) == _packaged_head()


def test_migrate_never_bootstraps_the_application_under_strict_boundaries(
    tmp_path, monkeypatch
) -> None:
    db_file = tmp_path / "strict.db"
    project = _migrate_project(
        tmp_path,
        monkeypatch,
        tool_modulith=(
            'package = "migrateapp"\n'
            "strict_boundaries = true\n"
            f'outbox_url = "sqlite+aiosqlite:///{db_file}"\n'
        ),
    )
    package = project / "migrateapp"
    (package / "orders").mkdir(parents=True)
    (package / "__init__.py").write_text("", encoding="utf-8")
    (package / "orders" / "__init__.py").write_text(
        'raise RuntimeError("bootstrap imported the application")\n', encoding="utf-8"
    )
    monkeypatch.syspath_prepend(str(project))

    result = runner.invoke(app, ["migrate"])

    assert result.exit_code == 0, result.output
    assert "migrateapp.orders" not in sys.modules
    assert _sqlite_revision(db_file) == _packaged_head()


def test_migrate_url_option_wins_over_the_configured_outbox_url(tmp_path, monkeypatch) -> None:
    unreachable = tmp_path / "missing-dir" / "configured.db"
    target = tmp_path / "target.db"
    _migrate_project(
        tmp_path, monkeypatch, tool_modulith=f'outbox_url = "sqlite+aiosqlite:///{unreachable}"\n'
    )

    result = runner.invoke(app, ["migrate", "--url", f"sqlite:///{target}"])

    assert result.exit_code == 0, result.output
    assert f"migrated sqlite:///{target} to head" in result.output
    assert _sqlite_revision(target) == _packaged_head()
    assert not unreachable.parent.exists()


def test_migrate_url_option_accepts_an_async_driver_url(tmp_path, monkeypatch) -> None:
    target = tmp_path / "async.db"
    _migrate_project(tmp_path, monkeypatch)

    result = runner.invoke(app, ["migrate", "--url", f"sqlite+aiosqlite:///{target}"])

    assert result.exit_code == 0, result.output
    assert f"migrated sqlite:///{target} to head" in result.output


def test_migrate_reports_the_missing_extra_when_alembic_is_not_installed(
    tmp_path, monkeypatch
) -> None:
    _migrate_project(tmp_path, monkeypatch)
    monkeypatch.setitem(sys.modules, "alembic", None)

    result = runner.invoke(app, ["migrate", "--url", f"sqlite:///{tmp_path / 'x.db'}"])

    assert result.exit_code == 1, result.output
    assert "modupy[postgres]" in result.output
    assert "modupy[database]" in result.output


def test_migrate_url_option_needs_no_readable_configuration(tmp_path, monkeypatch) -> None:
    target = tmp_path / "target.db"
    _migrate_project(tmp_path, monkeypatch, tool_modulith='topology = "nonsense"\n')

    result = runner.invoke(app, ["migrate", "--url", f"sqlite:///{target}"])

    assert result.exit_code == 0, result.output
    assert _sqlite_revision(target) == _packaged_head()


def test_migrate_revision_argument_stops_at_that_revision(tmp_path, monkeypatch) -> None:
    db_file = tmp_path / "stepwise.db"
    _migrate_project(tmp_path, monkeypatch)

    result = runner.invoke(app, ["migrate", "0001_initial", "--url", f"sqlite:///{db_file}"])

    assert result.exit_code == 0, result.output
    assert f"migrated sqlite:///{db_file} to 0001_initial" in result.output
    assert _sqlite_revision(db_file) == "0001_initial"
    assert "broker_message" not in _sqlite_tables(db_file)


def test_migrate_by_steps_prints_the_revision_it_reached(tmp_path, monkeypatch) -> None:
    db_file = tmp_path / "steps.db"
    _migrate_project(tmp_path, monkeypatch)
    url = f"sqlite:///{db_file}"

    first = runner.invoke(app, ["migrate", "+1", "--url", url])
    abbreviated = runner.invoke(app, ["migrate", "0002", "--url", url])

    assert first.output == f"migrated {url} to 0001_initial\n"
    assert abbreviated.output == f"migrated {url} to 0002_broker_message\n"


def test_migrate_to_an_older_revision_says_that_nothing_changed(tmp_path, monkeypatch) -> None:
    db_file = tmp_path / "head.db"
    _migrate_project(tmp_path, monkeypatch)
    url = f"sqlite:///{db_file}"
    assert runner.invoke(app, ["migrate", "--url", url]).exit_code == 0

    for older in ("0001_initial", "0001", "base"):
        result = runner.invoke(app, ["migrate", older, "--url", url])

        assert result.exit_code == 1, result.output
        assert "migrated" not in result.output
        assert result.output.count("\n") == 1
        assert f"{url} is at {_packaged_head()}, which is newer than {older}" in result.output
        assert "only upgrades. Nothing was changed" in result.output
        assert _sqlite_revision(db_file) == _packaged_head()

    way_back = shlex.split(result.output.split("`")[-2].replace("url=URL", f"url={url}"))
    assert way_back[0] == "alembic"
    alembic.config.main(argv=way_back[1:])

    assert "event_publications" not in _sqlite_tables(db_file)


def test_migrate_names_the_revision_reached_by_a_partial_id_or_a_step(
    tmp_path, monkeypatch
) -> None:
    db_file = tmp_path / "stepwise.db"
    _migrate_project(tmp_path, monkeypatch)
    url = f"sqlite:///{db_file}"

    first = runner.invoke(app, ["migrate", "0001", "--url", url])
    second = runner.invoke(app, ["migrate", "+1", "--url", url])

    assert (first.exit_code, second.exit_code) == (0, 0), first.output + second.output
    assert f"migrated {url} to 0001_initial" in first.output
    reached = _sqlite_revision(db_file)
    assert reached.startswith("0002")
    assert f"migrated {url} to {reached}" in second.output


@pytest.mark.parametrize(
    ("url", "says"),
    [
        ("not-a-url", "is not a valid database URL"),
        ("postgresql+asyncpg://app:s3cret@db.example:port/app", "its port is not a number"),
        ("nosuchdb://app:s3cret@db.example/app", "nosuchdb://"),
    ],
)
@pytest.mark.parametrize("given_as", ["--url", "MODULITH_OUTBOX_URL", "[tool.modulith].outbox_url"])
def test_migrate_names_the_setting_that_holds_an_unusable_url(
    tmp_path, monkeypatch, url: str, says: str, given_as: str
) -> None:
    configured = given_as.startswith("[")
    _migrate_project(
        tmp_path, monkeypatch, tool_modulith=f'outbox_url = "{url}"\n' if configured else ""
    )
    if given_as.startswith("MODULITH"):
        monkeypatch.setenv(given_as, url)

    result = runner.invoke(app, ["migrate", *(["--url", url] if given_as == "--url" else [])])

    assert result.exit_code == 1, result.output
    setting = "outbox_url (env MODULITH_OUTBOX_URL)" if "port" in says else given_as
    assert result.output.startswith(f"error: {'--url' if given_as == '--url' else setting} ")
    assert says in result.output
    assert result.output.count("\n") == 1
    assert "s3cret" not in result.output


def test_migrate_without_a_url_names_both_accepted_forms(tmp_path, monkeypatch) -> None:
    _migrate_project(tmp_path, monkeypatch)

    result = runner.invoke(app, ["migrate"])

    assert result.exit_code == 1, result.output
    assert "--url <sqlalchemy url>" in result.output
    assert "[tool.modulith] outbox_url" in result.output
    assert "MODULITH_OUTBOX_URL" in result.output


@pytest.mark.parametrize(
    ("configured", "expected"),
    [
        ("postgresql+asyncpg://u:p@h:5432/db", "postgresql+psycopg://u:p@h:5432/db"),
        ("sqlite+aiosqlite:///rel.db", "sqlite:///rel.db"),
        ("sqlite+aiosqlite:////abs/x.db", "sqlite:////abs/x.db"),
        ("mysql+aiomysql://u:p@h/db?charset=utf8mb4", "mysql+pymysql://u:p@h/db?charset=utf8mb4"),
        ("mysql+asyncmy://u:p@h/db", "mysql+pymysql://u:p@h/db"),
        ("postgresql+psycopg://u:p@h/db", "postgresql+psycopg://u:p@h/db"),
        ("sqlite:///plain.db", "sqlite:///plain.db"),
    ],
)
def test_migration_url_swaps_the_async_driver_for_the_sync_one(configured, expected) -> None:
    from modulith.cli import _migration_url

    assert _migration_url(configured) == expected


def test_migrate_reads_the_outbox_url_environment_variable(tmp_path, monkeypatch) -> None:
    db_file = tmp_path / "env.db"
    _migrate_project(tmp_path, monkeypatch)
    monkeypatch.setenv("MODULITH_OUTBOX_URL", f"sqlite+aiosqlite:///{db_file}")

    result = runner.invoke(app, ["migrate"])

    assert result.exit_code == 0, result.output
    assert _sqlite_revision(db_file) == _packaged_head()


def test_the_database_broker_store_line_shows_no_part_of_a_password() -> None:
    """SQLAlchemy ends a password at its first "@" and reads the rest as the host."""
    from sqlalchemy.engine import make_url

    from modulith.adapters.db_broker import DatabaseBroker

    # A URL object, as code may build one: the string form is refused at load.
    broker = DatabaseBroker(
        url=make_url("postgresql+asyncpg://app:SECa@SECb@127.0.0.1:1/app?access_key=SECc")
    )

    shown = broker.store_location

    assert [secret for secret in ("SECa", "SECb", "SECc") if secret in shown] == [], shown


def test_the_database_broker_store_line_names_a_database_holding_an_at() -> None:
    """The engine holds the database name decoded ("%40" is an "@"), which
    SQLAlchemy 2.0 renders raw; the line still shows the host and database."""
    from sqlalchemy.engine import make_url

    from modulith.adapters.db_broker import DatabaseBroker

    url = make_url("postgresql+asyncpg://adm@srv:SECa/b@127.0.0.1:1/x").set(database="app@db")
    broker = DatabaseBroker(url=url)

    assert broker.store_location == "postgresql+asyncpg://***@127.0.0.1:1/app%40db"


@pytest.mark.parametrize(
    "url",
    [
        "postgresql+asyncpg://app:SECa@127.0.0.1:1/app%3Fx",
        "postgresql+asyncpg://127.0.0.1:1/a%2540b",
        "sqlite+aiosqlite:////srv/a%3Fb.db",
        "sqlite+aiosqlite:////srv/a%2540b.db",
    ],
)
def test_the_database_broker_store_line_shows_the_database_name_as_configured(url: str) -> None:
    """The engine holds the name decoded once; the line must not decode it again."""
    from modulith.adapters.db_broker import DatabaseBroker

    shown = DatabaseBroker(url=url).store_location

    assert shown == url.replace("app:SECa@", "***@"), shown


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("sqlite+aiosqlite:///relative.db", "sqlite+aiosqlite:///relative.db"),
        ("sqlite+aiosqlite:////abs/path.db", "sqlite+aiosqlite:////abs/path.db"),
        ("sqlite+aiosqlite://", "sqlite+aiosqlite://"),
        ("sqlite+aiosqlite:///relative.db?password=secret", "sqlite+aiosqlite:///relative.db?***"),
        # A "#" ends the path; what follows it, the query included, is hidden.
        ("sqlite+aiosqlite:///a#b.db?password=secret", "sqlite+aiosqlite:///a#***"),
        (
            "postgresql+psycopg://user:s3cret@db.example:5432/app?access_key=abc&sslmode=require",
            "postgresql+psycopg://***@db.example:5432/app?***",
        ),
        # A raw "&" in a secret value would show its tail as a key.
        ("redis://cache:6379/0?password=SECa&SECb", "redis://cache:6379/0?***"),
    ],
)
def test_the_store_and_migrate_lines_keep_the_url_form_and_hide_every_secret(
    url: str, expected: str
) -> None:
    """The database broker's store line and `migrate`'s success line hide the user
    name and the whole query."""
    from modulith.config import _redact_broker_url

    assert _redact_broker_url(url) == expected


@pytest.mark.parametrize(
    ("url", "shown"),
    [
        # A raw "/" or "#" in the password, an "@" in the user name.
        (
            "postgresql+asyncpg://adm@srv:SECa/SECb#SECd@db.example.com:5432/app",
            "postgresql+psycopg://***@db.example.com:5432/app",
        ),
        (
            "mysql+aiomysql://app:SECa/SECb@db.example.com/app",
            "mysql+pymysql://***@db.example.com/app",
        ),
        (
            "postgresql+psycopg://app:SECa@db.example.com/app%40x?sslmode=require",
            "postgresql+psycopg://***@db.example.com/app%40x?***",
        ),
    ],
)
def test_migrate_s_success_line_names_the_host_and_database_it_migrated(
    url: str, shown: str, monkeypatch
) -> None:
    """Every URL the --url refusal lets through keeps its host and database."""
    from alembic.script import ScriptDirectory

    upgraded: list[str] = []

    def upgrade(config, revision: str) -> None:
        upgraded.append(revision)
        # What migrations/env.py leaves there: the revision the database reached.
        config.attributes["revision"] = ScriptDirectory.from_config(config).get_current_head()

    monkeypatch.setattr("alembic.command.upgrade", upgrade)

    result = runner.invoke(app, ["migrate", "--url", url])

    assert result.exit_code == 0, result.output
    assert upgraded == ["head"]
    assert result.output == f"migrated {shown} to head\n"
    assert "SEC" not in result.output
    assert "adm" not in result.output


def test_migrate_failure_reports_an_error_without_leaking_the_password(
    tmp_path, monkeypatch
) -> None:
    # The error text under test is psycopg's refused connection; no sqlite URL produces it.
    pytest.importorskip("psycopg", reason="needs the modupy[postgres] extra (psycopg)")
    _migrate_project(
        tmp_path,
        monkeypatch,
        tool_modulith='outbox_url = "postgresql+asyncpg://user:s3cret@127.0.0.1:1/app"\n',
    )

    result = runner.invoke(app, ["migrate"])

    assert result.exit_code == 1, result.output
    assert result.output.startswith("error: migration failed")
    assert result.output.count("\n") == 1
    assert "s3cret" not in result.output


@pytest.mark.parametrize(
    ("url", "named"),
    [
        ("postgresql+pg8000://alice:s3cret@127.0.0.1:1/db", "pg8000"),
    ],
    ids=["missing-driver"],
)
def test_migrate_reports_a_missing_driver_in_one_line(
    url: str, named: str, tmp_path, monkeypatch
) -> None:
    import importlib.util

    if importlib.util.find_spec("pg8000") is not None:
        pytest.skip("pg8000 is installed; the missing-driver case needs it absent")
    _migrate_project(tmp_path, monkeypatch)

    result = runner.invoke(app, ["migrate", "--url", url])

    assert result.exit_code == 1, result.output
    assert isinstance(result.exception, SystemExit), result.exception
    assert result.output.startswith("error: --url uses postgresql+pg8000://, whose driver ")
    assert named in result.output
    assert result.output.count("\n") == 1
    assert "s3cret" not in result.output


@pytest.mark.parametrize(
    ("url", "module", "remedy"),
    [
        ("postgresql+asyncpg://u@127.0.0.1:1/db", "psycopg", "Run: pip install 'modupy[postgres]'"),
        (
            "postgresql+psycopg2://u@127.0.0.1:1/db",
            "psycopg2",
            "Use postgresql+asyncpg:// (pip install 'modupy[postgres]')",
        ),
        ("mysql+aiomysql://u@127.0.0.1:1/db", "pymysql", "Run: pip install 'modupy[database]'"),
        (
            "mysql://u@127.0.0.1:1/db",
            "MySQLdb",
            "Use mysql+aiomysql:// (pip install 'modupy[database]')",
        ),
    ],
)
def test_migrate_without_its_driver_names_the_extra_to_install(
    url: str, module: str, remedy: str, tmp_path, monkeypatch
) -> None:
    """Alembic connects with a sync driver the application itself never
    imports, so ``No module named 'psycopg'`` alone did not say what to do."""
    _migrate_project(tmp_path, monkeypatch)
    monkeypatch.setitem(sys.modules, module, None)

    result = runner.invoke(app, ["migrate", "--url", url])

    assert result.exit_code == 1, result.output
    assert module in result.stderr
    assert result.stderr.endswith(f"{remedy}\n")


def test_migrate_schema_option_reaches_the_migration_environment(tmp_path, monkeypatch) -> None:
    db_file = tmp_path / "schema.db"
    _migrate_project(tmp_path, monkeypatch)

    result = runner.invoke(
        app, ["migrate", "--url", f"sqlite:///{db_file}", "--schema", "not a schema"]
    )

    assert result.exit_code == 1, result.output
    assert "schema must be a valid unquoted SQL identifier" in result.output
    assert not db_file.exists()


def test_migrate_schema_option_is_ignored_on_sqlite_as_the_migrations_do(
    tmp_path, monkeypatch, caplog
) -> None:
    db_file = tmp_path / "ignored-schema.db"
    _migrate_project(tmp_path, monkeypatch)

    with caplog.at_level(logging.WARNING, logger="modulith.adapters.migrations.env"):
        result = runner.invoke(
            app, ["migrate", "--url", f"sqlite:///{db_file}", "--schema", "orders_outbox"]
        )

    assert result.exit_code == 0, result.output
    assert "only supported on PostgreSQL" in caplog.text
    assert _sqlite_revision(db_file) == _packaged_head()


def _collect_all_commands(
    cmd_obj: Any, prefix: list[str] | None = None
) -> list[tuple[list[str], Any]]:
    """Recursively collect all commands from the typer app and subcommands."""
    if prefix is None:
        prefix = []
    commands = []

    # Get all commands from the current object
    if hasattr(cmd_obj, "registered_commands"):
        for cmd in cmd_obj.registered_commands:
            commands.append(([*prefix, cmd.name], cmd))

    # Get subcommand groups
    if hasattr(cmd_obj, "registered_groups"):
        for group in cmd_obj.registered_groups:
            # Recursively collect from the group
            sub_commands = _collect_all_commands(group, [*prefix, group.name])
            commands.extend(sub_commands)

    return commands


@pytest.mark.parametrize(
    "command_path",
    [
        ["run"],
        ["dev"],
        ["verify"],
        ["docs"],
        ["extract"],
        ["audit"],
        ["k8s-manifest"],
        ["doctor"],
        ["openapi"],
        ["migrate"],
        ["info"],
        ["outbox", "status"],
        ["outbox", "retry"],
        ["outbox", "purge"],
        ["outbox", "dead-letter"],
        ["outbox", "failing"],
        ["outbox", "log"],
        ["broker", "drop-group"],
        ["broker", "dead-letter"],
    ],
)
def test_cli_help_output_has_no_raw_double_backticks(command_path: list[str]) -> None:
    """Verify that --help output contains no raw double backticks.

    Rich markup interprets double backticks as special formatting; raw backticks
    break the help text display. All backticks must be escaped or removed.
    """
    result = runner.invoke(app, [*command_path, "--help"])
    assert result.exit_code == 0, (
        f"Failed to get help for {' '.join(command_path)}: {result.output}"
    )
    assert "``" not in result.output, (
        f"Raw double backticks found in {' '.join(command_path)} help output. "
        f"Backticks must be escaped or removed for rich markup compatibility."
    )


_HELP_PANELS = {
    "Start a project": ["init", "add", "skill"],
    "Develop": ["dev", "events", "docs", "info"],
    "Check": ["verify", "audit", "doctor"],
    "Deploy": ["run", "extract", "k8s-manifest", "openapi", "migrate"],
    "Operate": ["outbox", "broker"],
}


@pytest.mark.parametrize("rich", ["1", "0"], ids=["rich", "plain"])
def test_help_groups_the_commands_by_what_they_are_for(rich: str) -> None:
    """In a child, since typer decides on rich as it is imported."""
    env = {**os.environ, "TYPER_USE_RICH": rich, "COLUMNS": "80", "PYTHONIOENCODING": "utf-8"}
    if rich == "0":
        code = "import sys; sys.modules['rich'] = None; import modulith.cli as c; c.app(['--help'])"
    else:
        code = "import modulith.cli as c; c.app(['--help'])"

    shown = subprocess.run(
        [sys.executable, "-c", code], env=env, capture_output=True, encoding="utf-8", check=True
    ).stdout

    panels: dict[str, list[str]] = {}
    current = ""
    for line in shown.splitlines():
        text = line.strip("│╭╰─╮╯ :")
        if text in _HELP_PANELS:
            current = text
        elif current and text:
            name, _, description = text.partition(" ")
            assert description.strip().endswith("."), line  # whole, on one line
            panels.setdefault(current, []).append(name)
    assert panels == _HELP_PANELS


def test_migrate_help_contains_literal_tool_modulith() -> None:
    """Verify that migrate --help contains the literal text [tool.modulith]."""
    result = runner.invoke(app, ["migrate", "--help"])
    assert result.exit_code == 0, result.output
    assert "[tool.modulith]" in result.output, (
        "migrate --help must contain literal '[tool.modulith]' in the help text"
    )
    assert result.output.count("default: head") == 1


@pytest.mark.parametrize(
    ("command", "default_note"),
    [
        ("run", "(default: [tool.modulith] topology, else single)"),
        ("dev", "(default: [tool.modulith] topology, else single)"),
        ("run", "(default: [tool.modulith] worker_port_base, else 9001)"),
        ("dev", "(default: [tool.modulith] worker_port_base, else 9001)"),
        ("migrate", "(default: [tool.modulith] outbox_url)"),
        ("openapi", "(default: [project] version in pyproject.toml, else 0.0.0)"),
    ],
)
def test_option_help_names_the_pyproject_key_it_defaults_to(
    command: str, default_note: str
) -> None:
    """rich deletes a bare ``[tool.modulith]`` as a style tag, and a raw
    ``\\[`` escapes the backslash rather than the bracket, so either spelling
    drops the table name from the option's help."""
    result = runner.invoke(app, [command, "--help"], env={"COLUMNS": "400"})

    assert result.exit_code == 0, result.output
    assert default_note in result.output


def _commands(command: Any, *path: str) -> Iterator[tuple[tuple[str, ...], Any]]:
    yield path, command
    for name, nested in getattr(command, "commands", {}).items():
        yield from _commands(nested, *path, name)


def test_no_help_text_loses_a_bracket_to_rich() -> None:
    lost = [
        (path, text)
        for path, command in _commands(typer.main.get_command(app))
        for text in (command.help, *(getattr(param, "help", None) for param in command.params))
        if text and Text.from_markup(text).plain != text.replace("\\[", "[")
    ]
    assert lost == []
