"""``modulith run`` and ``modulith dev`` under the process topology, from a terminal's view.

A terminal sends Ctrl-C to its whole foreground process group, so each test
starts the command as the leader of a session of its own and signals the group.
All start real processes, hence ``@pytest.mark.integration``.
"""

from __future__ import annotations

import os
import re
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from textwrap import dedent
from typing import Any

import httpx
import pytest

import modulith

from conftest import _free_port, _free_port_block

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(sys.platform == "win32", reason="signals a POSIX process group"),
]

_REPO_ROOT = Path(modulith.__file__).resolve().parent.parent

_ORDERS = """
    import asyncio, os, subprocess, sys, time
    from pathlib import Path

    import httpx
    from fastapi import APIRouter

    router = APIRouter()
    here = Path(os.environ["TEST_DIR"])

    @router.get("/price-when-released")
    async def price_when_released() -> str:
        (here / "entered").touch()
        while not (here / "released").exists():
            await asyncio.sleep(0.05)
        async with httpx.AsyncClient() as client:
            answer = await client.get(os.environ["INVENTORY_URL"] + "/inventory/price")
        return answer.json()

    @router.get("/block")
    async def block() -> None:
        helper = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(600)"])
        (here / "helper").write_text(str(helper.pid))
        (here / "entered").touch()
        time.sleep(600)
"""

_INVENTORY = """
    from fastapi import APIRouter

    router = APIRouter()

    @router.get("/price")
    async def price() -> str:
        return "9.90"
"""


_MAIN = """
from fastapi import FastAPI

from shop.inventory import router as inventory
from shop.orders import router as orders

app = FastAPI()
app.include_router(inventory, prefix="/inventory")
app.include_router(orders, prefix="/orders")
"""


class _Command:
    """One ``modulith`` command serving the shop from ``root``."""

    def __init__(self, root: Path, command: str, log_level: str) -> None:
        self.root = root
        self.port, workers = _free_port(), _free_port_block(2)
        self.first_worker_port = workers
        self.log = root / "output.log"
        env = {k: v for k, v in os.environ.items() if not k.startswith("MODULITH_")}
        env |= {
            "PYTHONPATH": str(_REPO_ROOT),
            "MODULITH_BROKER": "shm",
            "MODULITH_BROKER_STATE_DIR": str(root / ".state"),
            "TEST_DIR": str(root),
            "INVENTORY_URL": f"http://127.0.0.1:{workers}",
        }
        argv = [command, "shop.main:app", "--topology", "processes", "--host", "127.0.0.1"]
        argv += ["--port", str(self.port), "--worker-port-base", str(workers)]
        argv += ["--log-level", log_level]
        self.process = subprocess.Popen(
            [sys.executable, "-m", "modulith", *argv],
            cwd=root,
            env=env,
            stdout=self.log.open("w"),
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )

    def get(self, path: str, timeout: float = 5.0) -> Any:
        try:
            answer = httpx.get(f"http://127.0.0.1:{self.port}{path}", timeout=timeout)
        except httpx.HTTPError:
            return None
        return answer.json() if answer.status_code == 200 else answer.status_code

    def ctrl_c(self) -> None:
        os.killpg(self.process.pid, signal.SIGINT)

    def workers(self) -> list[int]:
        """The pid of every worker started so far, which the log names at debug level."""
        lines = [line for line in self.log.read_text().splitlines() if "spawned worker" in line]
        return [int(line.rpartition("(pid ")[2].rstrip(")")) for line in lines]


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return "\nState:\tZ" not in Path(f"/proc/{pid}/status").read_text() if _PROC else True


_PROC = Path("/proc/self/status").exists()


def _until(predicate: Callable[[], object], timeout: float = 300.0) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        assert time.monotonic() < deadline, "the condition was not met in time"
        time.sleep(0.1)


@pytest.fixture
def start(tmp_path: Path) -> Iterator[Callable[..., _Command]]:
    for name, source in {"": "", "orders": _ORDERS, "inventory": _INVENTORY}.items():
        package = tmp_path / "shop" / name
        package.mkdir(parents=True, exist_ok=True)
        (package / "__init__.py").write_text(source and dedent(source))
    (tmp_path / "shop" / "main.py").write_text(dedent(_MAIN))
    (tmp_path / "pyproject.toml").write_text('[tool.modulith]\npackage = "shop"\n')
    running: list[_Command] = []

    def start(command: str, log_level: str = "debug") -> _Command:
        running.append(_Command(tmp_path, command, log_level))
        _until(lambda: running[-1].get("/inventory/price") == "9.90")
        _until(lambda: running[-1].get("/orders/nothing") == 404)
        return running[-1]

    try:
        yield start
    finally:
        for command in running:
            print(command.log.read_text())
            if command.process.poll() is None:
                command.process.kill()
                command.process.wait()


def test_ctrl_c_stops_no_worker_before_the_requests_in_flight_have_finished(
    start: Callable[..., _Command], tmp_path: Path
) -> None:
    shop = start("run")
    workers = shop.workers()
    answers: list[Any] = []
    request = threading.Thread(
        target=lambda: answers.append(shop.get("/orders/price-when-released", timeout=60.0))
    )
    request.start()
    _until((tmp_path / "entered").exists)

    shop.ctrl_c()
    time.sleep(3.0)  # longer than a crashed worker's restart delay
    assert all(map(_alive, workers))
    (tmp_path / "released").touch()
    request.join(60.0)

    assert answers == ["9.90"]  # the answer came from the other module's worker
    assert shop.process.wait(60.0) == 0
    assert shop.workers() == workers  # nothing was started again
    assert not any(map(_alive, workers))


def test_a_second_ctrl_c_ends_everything_at_once(
    start: Callable[..., _Command], tmp_path: Path
) -> None:
    shop = start("run")
    request = threading.Thread(target=lambda: shop.get("/orders/block", timeout=120.0))
    request.start()
    _until((tmp_path / "entered").exists)
    left = [*shop.workers(), int((tmp_path / "helper").read_text())]

    shop.ctrl_c()
    time.sleep(1.0)
    assert shop.process.poll() is None
    shop.ctrl_c()

    # The blocked worker alone would hold the proxy 30 s, and stop() another 30 s.
    assert shop.process.wait(25.0) == 0
    request.join()
    _until(lambda: not any(map(_alive, left)), timeout=5.0)


def test_dev_serves_an_edited_module_and_survives_a_broken_one(
    start: Callable[..., _Command], tmp_path: Path
) -> None:
    shop = start("dev")
    first = shop.workers()
    inventory = tmp_path / "shop" / "inventory" / "__init__.py"
    source = inventory.read_text()

    inventory.write_text(source.replace("9.90", "12.50"))
    _until(lambda: shop.get("/inventory/price") == "12.50")
    assert "shop/inventory/__init__.py changed; restarting the workers" in shop.log.read_text()
    assert not any(map(_alive, first))

    inventory.write_text("def (")
    _until(lambda: "waiting for the next change" in shop.log.read_text())
    assert "SyntaxError" in shop.log.read_text() or "invalid syntax" in shop.log.read_text()
    inventory.write_text(source.replace("9.90", "15.00"))
    _until(lambda: shop.get("/inventory/price") == "15.00")

    shop.ctrl_c()
    assert shop.process.wait(60.0) == 0
    assert not any(map(_alive, shop.workers()))


def test_a_session_prints_one_line_for_each_thing_that_happens(
    start: Callable[..., _Command], tmp_path: Path
) -> None:
    shop = start("run", "info")
    already = shop.log.read_text().count(" HTTP/1.1")
    for _ in range(3):
        assert shop.get("/inventory/price?token=hunter2") == "9.90"

    listing = subprocess.run(["ps", "-eo", "pid,args"], capture_output=True, text=True, check=True)
    [worker] = [x for x in listing.stdout.splitlines() if f"--port {shop.first_worker_port}" in x]
    os.kill(int(worker.split()[0]), signal.SIGKILL)
    _until(lambda: "answers again" in shop.log.read_text())
    assert shop.get("/inventory/price") == "9.90"
    shop.ctrl_c()
    assert shop.process.wait(60.0) == 0

    lines = shop.log.read_text().splitlines()
    requests = [line for line in lines if " HTTP/1.1" in line]
    assert len(requests) == already + 4
    price = r'INFO: +127\.0\.0\.1:\d+ - "GET /inventory/price HTTP/1\.1" 200 OK \(inventory\)'
    assert [line for line in requests[already:] if not re.fullmatch(price, line)] == []
    assert "hunter2" not in shop.log.read_text()

    expected = [
        r"INFO:  shm broker SQLite store: .+",
        r"INFO:  discovered 2 module\(s\): inventory, orders",
        r"INFO:  package=shop, outbox=memory, broker=shm, topology=processes",
        r"INFO:  outbox disabled: .+",
        rf"modulith → process topology: 2 worker\(s\) .+ http://127\.0\.0\.1:{shop.port}",
        rf"INFO:  ready on http://127\.0\.0\.1:{shop.port} after [\d.]+s: every worker answers",
        r"WARNING:  worker inventory exited with code -9; restarting in .+",
        r"INFO:  worker inventory answers again, [\d.]+s after it exited",
        r"INFO:  supervisor stopped",
    ]
    rest = [line for line in lines if line not in requests and "still starting after" not in line]
    assert len(rest) == len(expected), "\n".join(rest)
    for line, pattern in zip(rest, expected, strict=True):
        assert re.fullmatch(pattern, line), line
