"""What a worker process writes to stderr at each ``--log-level``.

uvicorn configures only its own loggers. These tests load the worker factory
the way uvicorn does, in a child process, because the subject is the logging
state a fresh worker process ends up with.
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

# Config() sets uvicorn's logging up and load() calls the factory; no server is needed.
_LOAD_WORKER = """
import logging, sys, uvicorn
uvicorn.Config("modulith._worker:create_app", factory=True, log_level=sys.argv[1]).load()
log = logging.getLogger("fakeapp.orders")
log.debug("a debug line")
log.info("an info line")
log.warning("a warning line")
log.error("an error line")
"""

_LISTENER_ONLY = """
from modulith import event, listener

@event
class OrderPlaced:
    order_id: str

@listener
async def on_order_placed(e: OrderPlaced) -> None: ...
"""


def _worker_stderr(tmp_path: Path, log_level: str, *, then: str = "") -> list[str]:
    child = subprocess.run(
        [sys.executable, "-c", _LOAD_WORKER + then, log_level],
        cwd=tmp_path,
        env={
            **os.environ,
            "PYTHONPATH": str(tmp_path),
            "MODULITH_MODULE": "orders",
            "MODULITH_APP_PACKAGE": "fakeapp",
            "MODULITH_BROKER": "test-noop-broker",
        },
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert child.returncode == 0, child.stderr
    return child.stderr.splitlines()


def _application_lines(lines: list[str]) -> list[str]:
    return [line for line in lines if " line" in line]


@pytest.mark.real_process
@pytest.mark.parametrize(
    ("log_level", "shown"),
    [
        ("debug", ["DEBUG", "INFO", "WARNING", "ERROR"]),
        ("info", ["INFO", "WARNING", "ERROR"]),
        ("error", ["ERROR"]),
    ],
)
def test_the_log_level_reaches_the_applications_loggers(
    make_fake_app, tmp_path: Path, log_level: str, shown: list[str]
) -> None:
    make_fake_app({"orders": "router = None"})

    lines = _application_lines(_worker_stderr(tmp_path, log_level))

    texts = {
        "DEBUG": "DEBUG:    fakeapp.orders: a debug line",
        "INFO": "INFO:     fakeapp.orders: an info line",
        "WARNING": "WARNING:  fakeapp.orders: a warning line",
        "ERROR": "ERROR:    fakeapp.orders: an error line",
    }
    assert lines == [texts[level] for level in shown]


@pytest.mark.real_process
def test_a_record_logged_while_the_module_is_imported_carries_its_level(
    make_fake_app, tmp_path: Path
) -> None:
    make_fake_app(
        {"orders": 'import logging\nlogging.getLogger(__name__).error("no currency table line")'}
    )

    assert "ERROR:    fakeapp.orders: no currency table line" in _worker_stderr(tmp_path, "info")


@pytest.mark.real_process
def test_the_log_level_reaches_modupys_loggers(make_fake_app, tmp_path: Path) -> None:
    """A module that only listens needs no router, so the line about it is INFO."""
    make_fake_app({"orders": _LISTENER_ONLY})

    shown = [line for line in _worker_stderr(tmp_path, "info") if "'router'" in line]
    hidden = [line for line in _worker_stderr(tmp_path, "warning") if "'router'" in line]

    assert len(shown) == 1
    assert shown[0].startswith("INFO:     modulith.worker: module 'orders' exposes no 'router'")
    assert hidden == []


@pytest.mark.real_process
@pytest.mark.parametrize(
    "setup",
    [
        'logging.basicConfig(level=logging.ERROR, format="APP %(message)s")',
        """
handler = logging.StreamHandler()
handler.setFormatter(logging.Formatter("APP %(message)s"))
logging.getLogger("fakeapp").addHandler(handler)
logging.getLogger("fakeapp").setLevel(logging.ERROR)
""",
    ],
    ids=["root-logger", "own-logger"],
)
def test_an_application_that_configures_logging_keeps_its_own_setup(
    make_fake_app, tmp_path: Path, setup: str
) -> None:
    make_fake_app({"orders": f"import logging\n{setup}"})

    assert _application_lines(_worker_stderr(tmp_path, "info")) == ["APP an error line"]


_HTTPX_REQUEST = """
import httpx
client = httpx.Client(transport=httpx.MockTransport(lambda request: httpx.Response(200)))
client.get("http://stock.local/items?token=hunter2")
"""


@pytest.mark.real_process
def test_httpx_request_lines_show_only_when_debugging_and_without_the_query(
    make_fake_app, tmp_path: Path
) -> None:
    make_fake_app({"orders": "router = None"})

    info = _worker_stderr(tmp_path, "info", then=_HTTPX_REQUEST)
    debug = _worker_stderr(tmp_path, "debug", then=_HTTPX_REQUEST)

    assert [line for line in info if "stock.local" in line] == []
    assert [line for line in debug if "stock.local" in line] == [
        'INFO:     httpx: HTTP Request: GET http://stock.local/items "HTTP/1.1 200 OK"'
    ]
