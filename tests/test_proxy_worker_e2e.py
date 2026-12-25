"""The proxy in front of a worker the supervisor really starts, over real sockets.

One user's request shares the proxy's upstream connections with everybody
else's, so what a worker does to a connection after answering decides whether
the next, unrelated request gets a 502.
"""

from __future__ import annotations

import asyncio
import json
import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

import httpx
import pytest

import modulith
from modulith.proxy import create_proxy_app
from modulith.supervisor import Supervisor, WorkerSpec, _rules_from_specs

from conftest import _free_port, _serve

pytestmark = [pytest.mark.real_process, pytest.mark.timeout(180)]

_REPO_ROOT = Path(modulith.__file__).resolve().parent.parent

_WEB = """
import asyncio

from fastapi import APIRouter, Request
from fastapi.responses import Response
from starlette.background import BackgroundTask

router = APIRouter()


async def fail_later():
    await asyncio.sleep(0.1)
    raise RuntimeError("the background task failed")


@router.get("/fails-after-answering")
async def fails_after_answering():
    return Response("ok", background=BackgroundTask(fail_later))


@router.get("/raises")
async def raises():
    raise RuntimeError("the route failed")


@router.get("/slow")
async def slow():
    await asyncio.sleep(0.4)
    return "ok"


@router.post("/order")
async def order(request: Request):
    return {"bytes": len(await request.body())}


@router.get("/link")
async def link(request: Request):
    return str(request.url_for("order"))
"""


@asynccontextmanager
async def _deployment(tmp_path: Path) -> AsyncIterator[tuple[int, int]]:
    """Yields the ports of the proxy and of the worker behind it."""
    package = tmp_path / "webapp"
    (package / "web").mkdir(parents=True)
    (package / "__init__.py").write_text("")
    (package / "web" / "__init__.py").write_text(_WEB)
    worker_port, proxy_port = _free_port(), _free_port()
    specs = [
        WorkerSpec(
            module_name="web",
            package="webapp",
            port=worker_port,
            env={"PYTHONPATH": f"{tmp_path}{os.pathsep}{_REPO_ROOT}"},
        )
    ]
    supervisor = Supervisor(specs)
    server, serving = await _serve(create_proxy_app(_rules_from_specs(specs)), proxy_port, "h11")
    try:
        await supervisor.start()
        async with httpx.AsyncClient(timeout=5.0, trust_env=False) as client:
            for _ in range(600):
                try:
                    if (await client.get(f"http://127.0.0.1:{worker_port}/health")).is_success:
                        break
                except httpx.HTTPError:
                    pass
                await asyncio.sleep(0.1)
            else:
                raise AssertionError("the worker never became healthy")
        yield proxy_port, worker_port
    finally:
        server.should_exit = True
        await serving
        await supervisor.stop()


async def _request(port: int, line: str, headers: str = "", body: bytes = b"") -> tuple[str, bytes]:
    """One request on a connection of its own; the response's head and body."""
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    writer.write(
        f"{line} HTTP/1.1\r\nHost: shop.example.com\r\n{headers}"
        f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n".encode()
        + body
    )
    head, _, content = (await asyncio.wait_for(reader.read(), 30)).partition(b"\r\n\r\n")
    writer.close()
    return head.decode(), content


async def test_a_module_failure_after_its_answer_never_fails_another_request(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """uvicorn closes a connection, unannounced, when an exception reaches it
    after a complete response: a background task's, or a route's own once the
    500 is out. The proxy may have given that connection to the next client."""
    async with _deployment(tmp_path) as (port, _):
        during, after = [], []
        for _ in range(5):
            answered, _ = await _request(port, "GET /web/fails-after-answering")
            assert answered.startswith("HTTP/1.1 200 ")
            during.append((await _request(port, "GET /web/slow"))[0].split("\r\n")[0])
        for _ in range(50):
            failed, text = await _request(port, "GET /web/raises")
            assert failed.startswith("HTTP/1.1 500 ")
            assert text == b"Internal Server Error"
            after.append((await _request(port, "POST /web/order", body=b"abc"))[0].split("\r\n")[0])

    assert set(during) == {"HTTP/1.1 200 OK"}
    assert set(after) == {"HTTP/1.1 200 OK"}
    log = [record.getMessage() for record in caplog.records]
    assert sum("RuntimeError: the background task failed" in line for line in log) == 5
    assert sum("RuntimeError: the route failed" in line for line in log) == 50


async def test_a_worker_serves_an_idle_connection_the_proxy_may_still_reuse(
    tmp_path: Path,
) -> None:
    """The proxy reuses a connection idle for up to 5 seconds. A worker that
    gave up at that same second would close it under a request on its way."""
    async with _deployment(tmp_path) as (_, worker_port):
        reader, writer = await asyncio.open_connection("127.0.0.1", worker_port)
        answers = []
        for idle in (0, 8):
            await asyncio.sleep(idle)
            writer.write(b"GET /web/link HTTP/1.1\r\nHost: h\r\n\r\n")
            answers.append(await asyncio.wait_for(reader.readuntil(b'/web/order"'), 10))
        writer.close()
    assert [answer.split(b"\r\n")[0] for answer in answers] == [b"HTTP/1.1 200 OK"] * 2


async def test_a_response_through_the_proxy_reads_like_the_modules_own(tmp_path: Path) -> None:
    async with _deployment(tmp_path) as (port, _):
        head, body = await _request(
            port,
            "GET /web/link",
            "X-Forwarded-Proto: https\r\nX-Forwarded-Host: evil.example\r\n",
        )
    names = [line.partition(":")[0].lower() for line in head.split("\r\n")[1:]]
    assert (names.count("date"), names.count("server")) == (1, 1)
    assert json.loads(body) == "https://shop.example.com/web/order"
