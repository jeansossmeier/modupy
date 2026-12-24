"""What ``modulith run --topology processes`` checks and says as it starts."""

from __future__ import annotations

import asyncio
import logging
from typing import Any

import httpx
import pytest

from modulith.supervisor import (
    _serve_uvicorn,
)

from conftest import _free_port, _serve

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
