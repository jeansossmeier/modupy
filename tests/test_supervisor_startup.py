"""What ``modulith run --topology processes`` checks and says as it starts."""

from __future__ import annotations

import asyncio
import json
import logging
import socket
from typing import Any

import httpx
import pytest

from modulith import ConfigurationError
from modulith.supervisor import (
    Supervisor,
    WorkerSpec,
    _port_held,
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


async def test_run_supervised_waits_for_a_worker_port_that_is_about_to_be_free(
    monkeypatch, caplog: pytest.LogCaptureFixture
) -> None:
    """The workers of a supervisor killed with -9 stop a moment after it, so a
    service manager that starts it again finds their ports still held."""
    held_at_spawn: list[bool] = []

    async def start(_: Supervisor) -> None:
        held_at_spawn.append(_port_held(port))

    async def serve(app: Any, host: str, port: int) -> None: ...

    monkeypatch.setattr(Supervisor, "start", start)
    with socket.socket() as holder:
        holder.bind(("127.0.0.1", 0))
        holder.listen()
        port = holder.getsockname()[1]
        asyncio.get_running_loop().call_later(0.5, holder.close)
        await run_supervised(
            [WorkerSpec("billing", "app", port)], "127.0.0.1", _free_port(), serve=serve
        )

    assert held_at_spawn == [False]
    (waiting,) = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert f"worker port {port} (billing) is already in use" in waiting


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
