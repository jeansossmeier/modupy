"""What ``modulith run --topology processes`` checks and says as it starts."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

import httpx
import pytest

from modulith import ConfigurationError
from modulith.supervisor import (
    WorkerSpec,
    _serve_uvicorn,
    _trusting_forwarded_headers,
    run_supervised,
)

from conftest import _free_port, _serve

# ---------------------------------------------------------------------------
# A worker port another program holds
# ---------------------------------------------------------------------------


async def _no_app(scope: Any, receive: Any, send: Any) -> None:
    raise AssertionError("no request reaches this app")


@pytest.mark.parametrize("replica", [0, 1])
async def test_run_supervised_refuses_a_worker_port_another_process_listens_on(
    replica: int, monkeypatch
) -> None:
    """Two apps on the default worker ports: the second one's workers never bound,
    and every request got a 503 while the log blamed the dead worker."""
    spawned: list[str] = []

    async def no_spawn(*argv: str, **_: Any) -> None:
        spawned.append(argv[0])
        raise AssertionError("a worker was spawned")

    monkeypatch.setattr(asyncio, "create_subprocess_exec", no_spawn)
    port = _free_port()
    server, task = await _serve(_no_app, port, "h11")
    try:
        with pytest.raises(ConfigurationError) as exc_info:
            await run_supervised(
                [WorkerSpec("billing", "app", port - replica, worker_count=2)],
                "127.0.0.1",
                _free_port(),
            )
    finally:
        server.should_exit = True
        await task

    assert str(exc_info.value) == (
        f"worker port {port} (billing) is already in use, perhaps by another modupy app; "
        "move the workers with --worker-port-base, [tool.modulith] worker_port_base or "
        "MODULITH_WORKER_PORT_BASE"
    )
    assert spawned == []


# ---------------------------------------------------------------------------
# The ready line
# ---------------------------------------------------------------------------


@pytest.mark.real_process
async def test_the_url_is_logged_only_once_every_worker_answers(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """uvicorn announces the proxy's address while the workers still import the
    application, and their own start-up lines then push it off the screen."""
    caplog.set_level(logging.INFO)

    def ready_lines() -> list[str]:
        return [r.getMessage() for r in caplog.records if "every worker is up" in r.getMessage()]

    async def worker(scope: Any, receive: Any, send: Any) -> None:
        # A worker whose consumer has not connected yet answers, and is up.
        await send({"type": "http.response.start", "status": 503, "headers": []})
        await send({"type": "http.response.body", "body": b""})

    first, second = _free_port(), _free_port()
    first_server, first_task = await _serve(worker, first, "h11")
    # Port 0: the line names the port the system chose.
    proxy = asyncio.create_task(
        _serve_uvicorn(worker, "127.0.0.1", 0, worker_ports=[first, second])
    )
    try:
        await asyncio.sleep(1.5)
        assert ready_lines() == []

        second_server, second_task = await _serve(worker, second, "h11")
        async with asyncio.timeout(15):
            while not ready_lines():
                await asyncio.sleep(0.05)
        (line,) = ready_lines()
        announced, _, url = line.rpartition(" ")
        assert announced == "ready, every worker is up:"
        async with httpx.AsyncClient() as client:
            assert (await client.get(url)).status_code == 503
        second_server.should_exit = True
        await second_task
    finally:
        proxy.cancel()
        first_server.should_exit = True
        await asyncio.gather(proxy, first_task, return_exceptions=True)


# ---------------------------------------------------------------------------
# Forwarding headers from an address FORWARDED_ALLOW_IPS does not list
# ---------------------------------------------------------------------------


async def _seen_client_and_scheme(scope: Any, receive: Any, send: Any) -> None:
    body = json.dumps([scope["client"][0], scope["scheme"]]).encode()
    await send({"type": "http.response.start", "status": 200, "headers": []})
    await send({"type": "http.response.body", "body": body})


@pytest.mark.parametrize(
    ("allowed", "headers", "seen", "warnings"),
    [
        ("", {"x-forwarded-for": "6.6.6.6\x1b[2J"}, ["10.0.0.7", "http"], 1),
        ("192.0.2.1", {"x-forwarded-proto": "https"}, ["10.0.0.7", "http"], 1),
        ("10.0.0.7", {"x-forwarded-for": "6.6.6.6"}, ["6.6.6.6", "http"], 0),
        ("*", {"x-forwarded-proto": "https"}, ["10.0.0.7", "https"], 0),
        ("", {}, ["10.0.0.7", "http"], 0),
    ],
    ids=["none-trusted", "another-trusted", "trusted", "all-trusted", "no-such-header"],
)
async def test_forwarding_headers_the_proxy_ignores_are_reported_once(
    caplog: pytest.LogCaptureFixture,
    allowed: str,
    headers: dict[str, str],
    seen: list[str],
    warnings: int,
) -> None:
    """0.13.2 trusted 127.0.0.1, so behind an nginx on the same host an upgrade
    turned every client into 127.0.0.1 and https into http without a word."""
    app = _trusting_forwarded_headers(_seen_client_and_scheme, allowed)
    transport = httpx.ASGITransport(app=app, client=("10.0.0.7", 40000))

    async with httpx.AsyncClient(transport=transport, base_url="http://proxy") as client:
        answers = [(await client.get("/", headers=headers)).json() for _ in range(3)]

    assert answers == [seen] * 3
    logged = [r.getMessage() for r in caplog.records if r.name == "modulith.supervisor"]
    assert len(logged) == warnings
    for message in logged:
        assert "from 10.0.0.7, which FORWARDED_ALLOW_IPS does not list" in message
        assert "6.6.6.6" not in message


# ---------------------------------------------------------------------------
# Events that stay in their publisher's worker
# ---------------------------------------------------------------------------

_CONTRACTS = """
    from dataclasses import dataclass
    from modulith import event, externalized

    {mark}
    @event
    @dataclass(frozen=True)
    class OrderPlaced:
        order_id: str
"""

_LISTENS = """
    from modulith import listener
    from fakeapp.contracts import OrderPlaced

    @listener
    async def on_order_placed(event: OrderPlaced) -> None: ...
"""

_PUBLISHES = """
    from modulith import publish
    from fakeapp.contracts import OrderPlaced

    async def place_order(order_id: str) -> None:
        await publish(OrderPlaced(order_id=order_id))
"""

_PUBLISHES_A_VARIABLE = """
    from modulith import publish
    from fakeapp.contracts import OrderPlaced

    async def place_order(order_id: str) -> None:
        placed = OrderPlaced(order_id=order_id)
        await publish(placed)
"""

_MANIFEST = """
    from modulith import declare_module

    declare_module(publishes=["OrderPlaced"])
"""


def _fakeapp_inspection(tmp_path: Path, *, own_process: str = "") -> str:
    (tmp_path / "pyproject.toml").write_text(
        f'[tool.modulith]\npackage = "fakeapp"\nbroker = "shm"\n{own_process}\n', encoding="utf-8"
    )
    return _inspection_stderr(tmp_path, "fakeapp", tmp_path)


def _inspection_stderr(project: Path, package: str, tmp_path: Path) -> str:
    """What the child ``modulith run`` inspects the application in prints."""
    out = tmp_path / "report.json"
    child = subprocess.run(
        [sys.executable, "-m", "modulith._inspect", package, "info", "0", "", "", str(out)],
        cwd=project,
        env={
            **os.environ,
            "PYTHONPATH": str(project),
            "MODULITH_BROKER": "shm",
            "MODULITH_BROKER_STATE_DIR": str(tmp_path / "state"),
        },
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert child.returncode == 0, child.stderr
    assert "orders" in json.loads(out.read_text(encoding="utf-8"))["modules"]
    return child.stderr


@pytest.mark.real_process
@pytest.mark.parametrize(
    ("orders", "manifest"),
    [(_PUBLISHES + _LISTENS, ""), (_PUBLISHES_A_VARIABLE + _LISTENS, _MANIFEST)],
    ids=["seen-in-the-source", "declared-in-the-manifest"],
)
def test_an_event_its_own_publisher_hears_warns_naming_who_misses_it(
    make_fake_app, tmp_path: Path, orders: str, manifest: str
) -> None:
    """Such an event never leaves the publisher's worker, and nothing said so: the
    other modules' listeners just never ran."""
    make_fake_app(
        {
            "contracts": _CONTRACTS.format(mark=""),
            "orders": orders,
            "inventory": _LISTENS,
            "payments": _LISTENS,
        },
        extra_files={"orders/_manifest.py": manifest} if manifest else None,
    )

    stderr = _fakeapp_inspection(tmp_path)

    assert stderr.count("an event stays in the worker") == 1
    assert "WARNING:  an event stays in the worker of the module that publishes it" in stderr
    assert (
        "\n  fakeapp.contracts.OrderPlaced from orders never reaches inventory, payments\n"
        in stderr
    )
    assert "@externalized" in stderr


@pytest.mark.real_process
@pytest.mark.parametrize(
    ("mark", "modules", "own_process"),
    [
        ("@externalized", {"orders": _PUBLISHES + _LISTENS, "inventory": _LISTENS}, ""),
        ("", {"orders": _PUBLISHES, "inventory": _LISTENS, "payments": _LISTENS}, ""),
        ("", {"orders": _PUBLISHES + _LISTENS, "inventory": ""}, ""),
        (
            "",
            {"orders": _PUBLISHES + _LISTENS, "inventory": _LISTENS, "reports": _LISTENS},
            'own_process = ["reports"]',
        ),
    ],
    ids=["externalized", "publisher-does-not-listen", "nobody-else-listens", "shared-worker"],
)
def test_an_event_every_listener_receives_does_not_warn(
    make_fake_app, tmp_path: Path, mark: str, modules: dict[str, str], own_process: str
) -> None:
    make_fake_app({"contracts": _CONTRACTS.format(mark=mark), **modules})

    assert "stays in the worker" not in _fakeapp_inspection(tmp_path, own_process=own_process)


@pytest.mark.real_process
@pytest.mark.parametrize(
    ("example", "package"),
    [("quickstart", "myapp"), ("demo_app", "shop"), ("marketplace", "marketplace")],
)
def test_the_examples_events_reach_every_listener(
    tmp_path: Path, example: str, package: str
) -> None:
    project = Path(__file__).parent.parent / "examples" / example

    assert "stays in the worker" not in _inspection_stderr(project, package, tmp_path)
