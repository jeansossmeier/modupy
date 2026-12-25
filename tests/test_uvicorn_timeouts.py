"""How long the servers modupy starts, or writes a start command for, keep an idle
connection and wait for open requests. Commands are read by uvicorn's own parser."""

from __future__ import annotations

import json
import os
import signal
import socket
import subprocess
import sys
import time
from typing import Any

import pytest
import uvicorn
import yaml
from typer.testing import CliRunner
from uvicorn.main import main as uvicorn_command

from modulith.cli import app
from modulith.config import Configuration
from modulith.extract import _render_dockerfile
from modulith.k8s import render_manifests
from modulith.supervisor import WorkerSpec, _serve_uvicorn

from conftest import _free_port

# The idle timeouts of the load balancers people put in front, in seconds.
_AWS = _NGINX = 60
_GOOGLE_CLOUD = 600


def _settings(argv: list[str]) -> dict[str, Any]:
    """What uvicorn makes of ``argv``, the arguments after ``uvicorn``, and of the environment."""
    return uvicorn_command.make_context("uvicorn", list(argv)).params


def _started_with(monkeypatch, *argv: str) -> dict[str, Any]:
    started: list[str] = []
    monkeypatch.setattr(os, "execvp", lambda file, args: started.extend(args))
    result = CliRunner().invoke(app, [*argv])
    assert result.exit_code == 0, result.output
    return _settings(started[1:])


def test_run_outlasts_a_load_balancer_and_ends_requests_that_never_finish(monkeypatch) -> None:
    settings = _started_with(monkeypatch, "run", "myapp:app")

    assert settings["timeout_keep_alive"] > max(_AWS, _NGINX)
    assert settings["timeout_graceful_shutdown"] == 30


def test_the_environment_variables_of_uvicorn_win(monkeypatch) -> None:
    monkeypatch.setenv("UVICORN_TIMEOUT_KEEP_ALIVE", "900")
    monkeypatch.setenv("UVICORN_TIMEOUT_GRACEFUL_SHUTDOWN", "120")

    for command in ("run", "dev"):
        settings = _started_with(monkeypatch, command, "myapp:app")
        assert settings["timeout_keep_alive"] == 900
        assert settings["timeout_graceful_shutdown"] == 120


@pytest.mark.parametrize(("variable", "expected"), [(None, 75), ("900", 900), ("soon", 75)])
async def test_the_proxy_outlasts_a_load_balancer(monkeypatch, variable, expected) -> None:
    configs: list[uvicorn.Config] = []

    async def serve(self: uvicorn.Server, sockets: object = None) -> None:
        configs.append(self.config)
        self.started = True

    monkeypatch.setattr(uvicorn.Server, "serve", serve)
    if variable is None:
        monkeypatch.delenv("UVICORN_TIMEOUT_KEEP_ALIVE", raising=False)
    else:
        monkeypatch.setenv("UVICORN_TIMEOUT_KEEP_ALIVE", variable)

    await _serve_uvicorn(object(), "127.0.0.1", 0)

    assert [config.timeout_keep_alive for config in configs] == [expected]


def _pod() -> tuple[list[str], dict[str, str]]:
    manifest = render_manifests(
        Configuration(package="shop", broker="database"),
        [WorkerSpec("orders", "shop", 9001)],
        image="shop:1",
    )
    [deployment] = [d for d in yaml.safe_load_all(manifest) if d and d["kind"] == "Deployment"]
    [container] = deployment["spec"]["template"]["spec"]["containers"]
    env = {entry["name"]: entry["value"] for entry in container["env"] if "value" in entry}
    return container["command"], env


def _extracted_image() -> tuple[list[str], dict[str, str]]:
    env: dict[str, str] = {}
    command: list[str] = []
    for line in _render_dockerfile(module="orders", package="shop").splitlines():
        instruction, _, rest = line.partition(" ")
        if instruction == "ENV":
            name, _, env[name] = rest.partition("=")
        elif instruction == "CMD":
            command = json.loads(rest)
    return command, env


@pytest.mark.parametrize("container", [_pod, _extracted_image])
def test_a_container_outlasts_every_load_balancer_and_stops_before_it_is_killed(
    monkeypatch, container
) -> None:
    command, env = container()
    for name, value in env.items():
        monkeypatch.setenv(name, value)

    settings = _settings(command[command.index("uvicorn") + 1 :])

    assert settings["app"] == "modulith._worker:create_app"
    assert settings["timeout_keep_alive"] > _GOOGLE_CLOUD
    # Kubernetes kills a pod 30 s after the signal, the shutdown after the requests included.
    assert 0 < settings["timeout_graceful_shutdown"] < 30


_STREAMING_APP = """
import asyncio

async def app(scope, receive, send):
    if scope["type"] == "http":
        await send({"type": "http.response.start", "status": 200, "headers": []})
        while True:
            await send({"type": "http.response.body", "body": b"tick", "more_body": True})
            await asyncio.sleep(0.1)
"""


@pytest.mark.real_process
@pytest.mark.skipif(sys.platform == "win32", reason="sends SIGINT")
def test_ctrl_c_ends_dev_while_a_browser_keeps_a_stream_open(tmp_path) -> None:
    (tmp_path / "streaming.py").write_text(_STREAMING_APP)
    port = _free_port()
    env = {name: value for name, value in os.environ.items() if not name.startswith("UVICORN_")}
    with open(tmp_path / "log", "w") as log:
        server = subprocess.Popen(
            [sys.executable, "-m", "modulith", "dev", "streaming:app", "--port", str(port)],
            cwd=tmp_path,
            env={**env, "MODULITH_AUTO_DISCOVER": "false"},
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
    try:
        deadline = time.monotonic() + 60
        while True:
            try:
                client = socket.create_connection(("127.0.0.1", port), timeout=30)
                break
            except OSError:
                assert server.poll() is None, (tmp_path / "log").read_text()
                assert time.monotonic() < deadline, (tmp_path / "log").read_text()
                time.sleep(0.1)
        with client:
            client.sendall(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
            assert client.recv(65536).startswith(b"HTTP/1.1 200")
            os.killpg(server.pid, signal.SIGINT)
            server.wait(timeout=25)
    finally:
        if server.poll() is None:
            os.killpg(server.pid, signal.SIGKILL)
            server.wait()
