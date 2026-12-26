"""Tests for what a supervised worker's output looks like to an operator.

The process-per-module topology puts every worker's output behind a pipe, so
the supervisor decides what survives. Re-emitting all of it at one fixed level
made the supervisor's own level filter — not the worker's — the thing that
decided visibility, which silently swallowed every warning a worker raised.
These tests pin the surviving contract: a worker's severity is preserved
across the pipe, and nothing is promoted past what its stream can claim.

They drive real subprocesses through the ``command_builder`` seam (no Docker,
no external service) because the behaviour under test *is* the pipe.
"""

from __future__ import annotations

import asyncio
import logging
import os
import re
import signal
import sys
import time
from collections.abc import Callable
from pathlib import Path

import pytest

import modulith.supervisor as supervisor_module
from modulith.supervisor import Supervisor, WorkerSpec, _line_level, run_supervised

from conftest import _free_port, _free_port_block

# A worker writing one line to the given stream, then idling so the supervisor
# does not race a restart while the assertions run.
_EMIT = (
    "import sys, time; sys.{stream}.write({text!r} + chr(10)); sys.{stream}.flush(); time.sleep(30)"
)


def _emitter(stream: str, text: str) -> list[str]:
    return [sys.executable, "-c", _EMIT.format(stream=stream, text=text)]


async def _run_until_logged(sup: Supervisor, needle: str, caplog, *, seconds: float = 5.0) -> None:
    """Start ``sup``, wait until ``needle`` shows up in the captured log, stop."""
    try:
        await sup.start()
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            if any(needle in record.getMessage() for record in caplog.records):
                break
            await asyncio.sleep(0.05)
    finally:
        await sup.stop()


def _levels_for(caplog, needle: str) -> set[int]:
    return {r.levelno for r in caplog.records if needle in r.getMessage()}


# ---------------------------------------------------------------------------
# Severity preservation across the pipe
# ---------------------------------------------------------------------------


@pytest.mark.real_process
async def test_worker_warning_survives_a_warning_level_supervisor(caplog) -> None:
    """A worker's warning must not be demoted to INFO on the way through.

    modulith's own worker diagnostics are emitted at WARNING precisely so they
    survive a deployment that never configures logging. Re-logging them at a
    fixed INFO threw that away: the line explaining that a module exposes no
    ``router`` — the whole reason its every request 404s — was filtered out by
    the supervisor and reached no terminal at all.
    """
    warning = "module 'reports' exposes no 'router' attribute"
    sup = Supervisor(
        [WorkerSpec("reports", "fakeapp", 9001)],
        command_builder=lambda spec, port: _emitter("stderr", warning),
    )
    with caplog.at_level(logging.WARNING, logger="modulith.supervisor"):
        await _run_until_logged(sup, warning, caplog)

    assert _levels_for(caplog, warning) == {logging.WARNING}


@pytest.mark.real_process
async def test_worker_error_line_is_forwarded_as_an_error(caplog) -> None:
    """uvicorn tags its records with a level name, and that tag is authoritative."""
    message = "[Errno 98] error while attempting to bind on address"
    sup = Supervisor(
        [WorkerSpec("billing", "fakeapp", 9001)],
        command_builder=lambda spec, port: _emitter("stderr", f"ERROR:    {message}"),
    )
    with caplog.at_level(logging.WARNING, logger="modulith.supervisor"):
        await _run_until_logged(sup, message, caplog)

    assert _levels_for(caplog, message) == {logging.ERROR}
    # The record names the level, so the line does not repeat it.
    assert f"[billing] {message}" in [r.getMessage() for r in caplog.records]


@pytest.mark.real_process
async def test_uvicorn_startup_chatter_is_not_promoted_to_a_warning(caplog) -> None:
    """The other half of the contract: routine worker chatter stays routine.

    Forwarding every stderr line at WARNING would surface the diagnostics
    above at the cost of turning each worker's four uvicorn startup lines into
    warnings on every boot — an operator watching for real problems would be
    trained to ignore the level within one restart.
    """
    message = "Started server process [4242]"
    sup = Supervisor(
        [WorkerSpec("orders", "fakeapp", 9001)],
        command_builder=lambda spec, port: _emitter("stderr", f"INFO:     {message}"),
    )
    with caplog.at_level(logging.INFO, logger="modulith.supervisor"):
        await _run_until_logged(sup, message, caplog)

    assert _levels_for(caplog, message) == {logging.INFO}


@pytest.mark.real_process
async def test_a_worker_says_nothing_twice_and_keeps_the_level_of_an_error(
    make_fake_app, tmp_path: Path, caplog
) -> None:
    """The command has named the default broker and the modules without routes, and
    an application that sets up no logging still gets its errors shown as errors."""
    make_fake_app(
        {"orders": "import logging\nlogging.getLogger(__name__).error('stock is negative')\n"}
    )
    env = {"PYTHONPATH": str(tmp_path), "XDG_STATE_HOME": str(tmp_path / "state")}
    sup = Supervisor([WorkerSpec("orders", "fakeapp", _free_port(), env=env)])
    with caplog.at_level(logging.INFO, logger="modulith.supervisor"):
        await sup.start()
        try:
            await _until(lambda: not sup.starting_instances())
        finally:
            await sup.stop()

    relayed = [r for r in caplog.records if r.getMessage().startswith("[orders]")]
<<<<<<< HEAD
    assert ("[orders] fakeapp.orders: stock is negative", logging.ERROR) in [
        (r.getMessage(), r.levelno) for r in relayed
||||||| 26ac8f8
    assert ("[orders] stock is negative", logging.ERROR) in [
        (r.getMessage(), r.levelno) for r in relayed
=======
    assert [(r.getMessage(), r.levelno) for r in relayed] == [
        ("[orders] stock is negative", logging.ERROR)
>>>>>>> 081e4a9
    ]


@pytest.mark.real_process
async def test_a_traceback_keeps_the_level_of_the_error_it_belongs_to(caplog) -> None:
    """At WARNING, the floor of a line without a level, ``--log-level error`` showed
    that a listener failed and not where."""
    script = (
        "import logging, sys, time\n"
        "logging.basicConfig(format='%(levelname)s:  %(message)s')\n"
        "print('a plain line', file=sys.stderr)\n"
        "try:\n    {}['sku']\n"
        "except KeyError:\n    logging.exception('no stock')\n"
        "logging.warning('low')\n"
        "print('another plain line', file=sys.stderr, flush=True)\n"
        "time.sleep(30)\n"
    )
    sup = Supervisor(
        [WorkerSpec("orders", "fakeapp", 9001)],
        command_builder=lambda spec, port: [sys.executable, "-c", script],
    )
    with caplog.at_level(logging.WARNING, logger="modulith.supervisor"):
        await _run_until_logged(sup, "another plain line", caplog, seconds=30.0)

    relayed = [(r.levelname, r.getMessage().removeprefix("[orders] ")) for r in caplog.records]
    assert relayed[:3] == [
        ("WARNING", "a plain line"),
        ("ERROR", "no stock"),
        ("ERROR", "Traceback (most recent call last):"),
    ]
    assert ("ERROR", "KeyError: 'sku'") in relayed
    assert relayed[-2:] == [("WARNING", "low"), ("WARNING", "another plain line")]


# ---------------------------------------------------------------------------
# What the supervisor itself says about a start, a crash and a stop
# ---------------------------------------------------------------------------

# A worker that answers every request with a 404 once its delay is over.
_ANSWERING = """
import http.server, sys, time
time.sleep(float(sys.argv[2]))
class Quiet(http.server.BaseHTTPRequestHandler):
    def do_GET(self): self.send_error(404)
    def log_message(self, *args): pass
http.server.HTTPServer(("127.0.0.1", int(sys.argv[1])), Quiet).serve_forever()
"""
_SILENT = [sys.executable, "-c", "import time; time.sleep(60)"]
_FAILING = [sys.executable, "-c", "raise SystemExit(3)"]


def _answering(port: int, delay: float = 0.0) -> list[str]:
    return [sys.executable, "-c", _ANSWERING, str(port), str(delay)]


async def _until(predicate: Callable[[], object], seconds: float = 60.0) -> None:
    deadline = time.monotonic() + seconds
    while not predicate():
        assert time.monotonic() < deadline, "the condition was not met in time"
        await asyncio.sleep(0.02)


def _said(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [r.getMessage() for r in caplog.records if r.levelno >= logging.INFO]


async def _serve_until(sup: Supervisor, port: int, predicate: Callable[[], object]) -> None:
    """Run ``sup`` behind the proxy as ``modulith run`` does, and end it with a SIGTERM."""
    serving = asyncio.create_task(run_supervised([], "127.0.0.1", port, supervisor=sup))
    try:
        await _until(predicate)
    finally:
        os.kill(os.getpid(), signal.SIGTERM)
        await serving


@pytest.mark.real_process
@pytest.mark.skipif(sys.platform == "win32", reason="sends SIGTERM")
async def test_a_start_and_a_stop_are_one_line_each(caplog) -> None:
    port, workers = _free_port(), _free_port_block(2)
    sup = Supervisor(
        [WorkerSpec("orders", "fakeapp", workers), WorkerSpec("stock", "fakeapp", workers + 1)],
        command_builder=lambda spec, port: _answering(port, 0.5 if spec.port == workers else 0.0),
    )
    caplog.set_level(logging.INFO)

    await _serve_until(sup, port, lambda: any("ready on" in m for m in _said(caplog)))

    ready, stopped = _said(caplog)
    assert re.fullmatch(
        rf"ready on http://127\.0\.0\.1:{port} after \d+\.\ds: every worker answers", ready
    )
    assert float(ready.split(" after ")[1].split("s:")[0]) >= 0.5
    assert stopped == "supervisor stopped"


@pytest.mark.real_process
@pytest.mark.skipif(sys.platform == "win32", reason="sends SIGTERM")
async def test_a_slow_worker_and_one_that_did_not_start_are_named(caplog, monkeypatch) -> None:
    monkeypatch.setattr(supervisor_module, "_SLOW_START", 1.0)
    port, workers = _free_port(), _free_port_block(3)
    commands = {
        "orders": _answering(workers),
        "stock": _answering(workers + 1, 1.5),
        "billing": _FAILING,
    }
    sup = Supervisor(
        [WorkerSpec(name, "fakeapp", workers + i) for i, name in enumerate(commands)],
        command_builder=lambda spec, port: commands[spec.module_name],
        max_restarts=0,
    )
    caplog.set_level(logging.INFO)

    await _serve_until(sup, port, lambda: any("is up without" in m for m in _said(caplog)))

    own = [m for m in _said(caplog) if "giving up" not in m]
    assert own[0].startswith("still starting after 1s: ") and "stock" in own[0]
    assert own[-2:] == [
        f"http://127.0.0.1:{port} is up without billing, which did not start",
        "supervisor stopped",
    ]


@pytest.mark.real_process
async def test_a_crashed_worker_is_reported_again_once_its_successor_answers(caplog) -> None:
    port = _free_port()
    sup = Supervisor(
        [WorkerSpec("orders", "fakeapp", port)],
        command_builder=lambda spec, port: _answering(port),
        restart_initial_delay=0.05,
    )
    caplog.set_level(logging.INFO, logger="modulith.supervisor")
    await sup.start()
    try:
        await _until(lambda: not sup.starting_instances())
        sup._processes["orders"].kill()
        await _until(lambda: len(_said(caplog)) >= 2)
    finally:
        await sup.stop()

    crashed, recovered = _said(caplog)
    assert crashed.startswith("worker orders exited with code ")
    assert re.fullmatch(r"worker orders answers again, \d+\.\ds after it exited", recovered)


@pytest.mark.real_process
@pytest.mark.skipif(sys.platform == "win32", reason="Windows terminates without a signal")
async def test_a_worker_that_is_slow_to_stop_is_named(caplog, monkeypatch) -> None:
    monkeypatch.setattr(supervisor_module, "_SLOW_STOP", 0.2)
    deaf = "import signal, time; signal.signal(15, signal.SIG_IGN); print('up', flush=True)"
    sup = Supervisor(
        [WorkerSpec("orders", "fakeapp", 9001), WorkerSpec("stock", "fakeapp", 9002)],
        command_builder=lambda spec, port: (
            [sys.executable, "-c", f"{deaf}; time.sleep(60)"]
            if spec.module_name == "orders"
            else _SILENT
        ),
        shutdown_timeout=1.0,
    )
    caplog.set_level(logging.INFO, logger="modulith.supervisor")
    await sup.start()
    try:
        await _until(lambda: "[orders] up" in _said(caplog))
    finally:
        await sup.stop()

    assert "still waiting for orders to stop, 1s at most" in _said(caplog)


@pytest.mark.real_process
async def test_only_a_worker_that_may_still_come_up_counts_as_starting() -> None:
    """The proxy makes a request wait for these, so one that keeps failing is not among them."""
    ports = _free_port_block(3)
    commands = {"up": _answering(ports), "coming": _SILENT, "looping": _FAILING}
    sup = Supervisor(
        [WorkerSpec(name, "fakeapp", ports + i) for i, name in enumerate(commands)],
        command_builder=lambda spec, port: commands[spec.module_name],
        restart_initial_delay=0.05,
        restart_max_delay=30.0,
        max_restarts=20,
    )
    assert sup.starting_instances() == {"up", "coming", "looping"}
    await sup.start()
    try:
        await _until(lambda: sup.starting_instances() == {"coming"})
    finally:
        await sup.stop()


@pytest.mark.real_process
async def test_worker_stdout_stays_informational(caplog) -> None:
    """stdout is not a logging stream — a print() there claims no severity."""
    line = "serving 42 cached reports"
    sup = Supervisor(
        [WorkerSpec("reports", "fakeapp", 9001)],
        command_builder=lambda spec, port: _emitter("stdout", line),
    )
    with caplog.at_level(logging.INFO, logger="modulith.supervisor"):
        await _run_until_logged(sup, line, caplog)

    assert _levels_for(caplog, line) == {logging.INFO}


@pytest.mark.real_process
async def test_crash_traceback_reaches_the_operator_with_the_exit_message(caplog) -> None:
    """A crash-looping worker must show WHY it crashed, not only that it did.

    The restart message is a warning, so it survived on its own; the traceback
    explaining it was forwarded at INFO and dropped, leaving an operator with
    "exited with code 1; restarting" repeating and nothing to act on.
    """
    sup = Supervisor(
        [WorkerSpec("billing", "fakeapp", 9001)],
        command_builder=lambda spec, port: [
            sys.executable,
            "-c",
            "raise RuntimeError('billing module blew up')",
        ],
        restart_initial_delay=0.05,
    )
    with caplog.at_level(logging.WARNING, logger="modulith.supervisor"):
        await _run_until_logged(sup, "exited with code 1", caplog)

    messages = [r.getMessage() for r in caplog.records]
    assert any("billing module blew up" in m for m in messages), messages
    assert any("exited with code 1" in m for m in messages), messages


# ---------------------------------------------------------------------------
# _line_level (unit)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("INFO:     Application startup complete.", logging.INFO),
        ("warning:  low disk", logging.WARNING),
        ("CRITICAL: out of file descriptors", logging.CRITICAL),
        # Prose whose first colon is not a level must not be misread as one.
        ("Traceback (most recent call last):", logging.ERROR),
        ("module 'reports' exposes no 'router' attribute", logging.ERROR),
        ("NOTICE: something a level name does not cover", logging.ERROR),
    ],
)
def test_line_level_reads_only_standard_level_tokens(text: str, expected: int) -> None:
    assert _line_level(text, logging.ERROR) == expected
