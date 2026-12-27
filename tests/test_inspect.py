"""What the startup check of the process topology finds in an application's lifespan."""

from __future__ import annotations

import functools
import logging
import os
import subprocess
import sys
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi import APIRouter, FastAPI

import modulith
from modulith._inspect import _startup_calls, _startup_functions
from modulith.builtin import outbox

EXAMPLES = Path(__file__).resolve().parent.parent / "examples"

logger = logging.getLogger(__name__)
client = httpx.AsyncClient()


async def create_tables() -> None:
    pass


@asynccontextmanager
async def _only_modupy(app: FastAPI) -> AsyncIterator[None]:
    started = time.monotonic()
    modulith.bootstrap()
    outbox.start()
    logger.info("%d routes after %.1f s", len(app.routes), time.monotonic() - started)
    yield
    await outbox.shutdown()
    await client.aclose()


@asynccontextmanager
async def _more(app: FastAPI) -> AsyncIterator[None]:
    from sqlalchemy import create_engine as connect

    await create_tables()
    engine = connect("sqlite://")
    with engine.connect():
        modulith.bootstrap()
    async with client.stream("GET", "http://127.0.0.1:1/"):
        yield
    engine.dispose()


async def _plain_generator(app: FastAPI) -> AsyncIterator[None]:
    await create_tables()
    yield


def _calls(app: FastAPI) -> list[str]:
    here = {__name__.partition(".")[0]}
    return [call for function in _startup_functions(app) for call in _startup_calls(function, here)]


@pytest.mark.parametrize(
    ("lifespan", "expected"),
    [
        (None, []),
        (_only_modupy, []),
        (_more, ["create_tables", "connect", "client.stream"]),
        (_plain_generator, ["create_tables"]),
        (functools.partial(_plain_generator), ["create_tables"]),
        (lambda app: _only_modupy(app), []),
    ],
    ids=["none", "only-modupy", "more", "plain-generator", "partial", "lambda"],
)
def test_a_lifespan_is_reported_for_what_a_worker_does_not_do(
    lifespan: Any, expected: list[str]
) -> None:
    app = FastAPI(lifespan=lifespan)
    assert _calls(app) == expected

    app.include_router(APIRouter())  # FastAPI puts a function of its own around the lifespan
    app.include_router(APIRouter())
    assert _calls(app) == expected


def test_a_startup_handler_and_a_lifespan_of_a_factory_are_reported() -> None:
    def create_app(warm_up: Any) -> FastAPI:
        @asynccontextmanager
        async def lifespan(app: FastAPI) -> AsyncIterator[None]:
            warm_up()
            yield

        return FastAPI(lifespan=lifespan)

    async def on_startup() -> None:
        await create_tables()

    assert _calls(create_app(_more)) == ["warm_up"]
    assert _calls(FastAPI(on_startup=[on_startup])) == ["create_tables"]


def test_a_lifespan_that_a_library_defines_is_reported_by_its_name() -> None:
    [function] = _startup_functions(FastAPI(lifespan=_more))

    assert _startup_calls(function, {"shop"}) == ["_more"]


def test_no_example_does_more_at_startup_than_a_worker_does(tmp_path: Path) -> None:
    mains = sorted(EXAMPLES.glob("*/*/main.py"))
    packages = [main.parent.name for main in mains]
    script = (
        "import importlib, sys\n"
        "from modulith._inspect import _startup_calls, _startup_functions\n"
        "for name in sys.argv[1:]:\n"
        "    app = importlib.import_module(f'{name}.main').app\n"
        "    found = _startup_functions(app)\n"
        "    print(name, [_startup_calls(f, {name}) for f in found])\n"
    )
    env = {
        **os.environ,
        "PYTHONPATH": os.pathsep.join(
            [str(main.parent.parent) for main in mains] + [str(EXAMPLES.parent)]
        ),
        "MODULITH_OUTBOX_URL": "sqlite+aiosqlite:///examples.db",
    }

    result = subprocess.run(
        [sys.executable, "-c", script, *packages],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
    )

    assert result.returncode == 0, result.stderr
    assert set(packages) == {"desk", "marketplace", "myapp", "shop", "studio"}
    assert result.stdout.splitlines() == [
        f"{name} {[] if name == 'myapp' else [[]]}" for name in packages
    ]
