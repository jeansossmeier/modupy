import asyncio
import os
import shutil
import subprocess
import sys
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from pathlib import Path

import pytest
from modulith.builtin import outbox
from modulith.runtime import _runtime
from modulith.testing import ModulithTestApp

Delivered = Callable[[int], Awaitable[dict[str, int]]]
PROJECT = Path(__file__).resolve().parents[1]


def run_python(
    *args: str, timeout: float = 60, env: Mapping[str, str] | None = None
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, *args],
        cwd=PROJECT,
        capture_output=True,
        text=True,
        timeout=timeout,
        env=env,
    )


@pytest.fixture(scope="session")
def migrated(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """A database with every table and no rows of a test, for the tests to copy."""
    directory = tmp_path_factory.mktemp("migrated")
    path = directory / "marketplace.db"
    env = {
        **os.environ,
        "MODULITH_OUTBOX_URL": f"sqlite+aiosqlite:///{path}",
        "XDG_STATE_HOME": str(directory / "state"),
    }
    for command in (("-m", "modulith", "migrate"), ("-m", "marketplace.schema")):
        result = run_python(*command, env=env)
        assert result.returncode == 0, result.stderr
    return path


@pytest.fixture
def database(migrated: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> str:
    url = f"sqlite+aiosqlite:///{shutil.copy(migrated, tmp_path)}"
    monkeypatch.setenv("MODULITH_OUTBOX_URL", url)
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "state"))
    return url


@pytest.fixture
async def marketplace(
    database: str, modulith_app: ModulithTestApp
) -> AsyncIterator[ModulithTestApp]:
    yield modulith_app
    await _runtime.shutdown()
    from marketplace.db import engine

    await engine().dispose()


@pytest.fixture
def delivered() -> Delivered:
    async def wait_for(completed: int) -> dict[str, int]:
        deadline = time.monotonic() + 60
        while True:
            counts = await outbox.status()
            if counts["incomplete"] == 0 and counts["completed"] == completed:
                return counts
            if time.monotonic() > deadline:
                return counts
            await asyncio.sleep(0.05)

    return wait_for
