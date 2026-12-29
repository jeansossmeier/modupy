"""Which process hears an event, end to end: ``modulith run``, a service apart from it, and pods.

``orders`` publishes three events and listens to all of them itself.
``inventory``, in the same application, listens to the first. ``notifications``
used to be a module of the application and is a service of its own now: it
listens to the first two, runs from another directory, and appears nowhere in
the application's code. The third event concerns ``orders`` alone, so it must
never reach the broker.

All three processes bind the same helper to different local lists for
OrderPlaced. An acknowledgement based on the helper's name alone would
silently discard the copies for inventory and notifications.

The pods of a generated manifest know nothing about each other, so there every
event goes to the broker, and still no listener may hear one twice.

The Redis variants use testcontainers and skip without Docker. All start real
processes, hence ``@pytest.mark.integration``.
"""

from __future__ import annotations

import os
import signal
import sqlite3
import subprocess
import sys
import time
from collections.abc import Callable, Iterator
from contextlib import ExitStack, contextmanager
from pathlib import Path
from textwrap import dedent
from typing import Any

import httpx
import pytest
import yaml

import modulith

from conftest import _free_port, _free_port_block

pytestmark = [pytest.mark.integration]

_REPO_ROOT = Path(modulith.__file__).resolve().parent.parent

_CONTRACTS = """
    from dataclasses import dataclass
    from modulith import event

    @event
    @dataclass(frozen=True)
    class OrderPlaced:
        n: int

    @event
    @dataclass(frozen=True)
    class OrderNoted:
        n: int

    @event
    @dataclass(frozen=True)
    class Recounted:
        n: int

    async def record_order(event: OrderPlaced, *, destination: list[str]) -> None:
        destination.append(f"OrderPlaced-{event.n}")
"""

_ORDERS = """
    import os
    from fastapi import APIRouter
    from modulith import listener, publish
    from modulith.builtin.outbox import bind_session, unbind_session
    from shopapp.contracts import OrderNoted, OrderPlaced, Recounted

    router = APIRouter()
    seen: list[str] = []

    async def publish_all(n: int) -> None:
        for event_type in (OrderPlaced, OrderNoted, Recounted):
            await publish(event_type(n))

    @router.post("/{n}")
    async def place(n: int) -> None:
        url = os.environ.get("MODULITH_OUTBOX_URL")
        if url is None:
            await publish_all(n)
            return
        from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

        async with async_sessionmaker(create_async_engine(url))() as session:
            token = bind_session(session)
            try:
                await publish_all(n)
                await session.commit()
            finally:
                unbind_session(token)
"""

_LISTENS_TO = """
    @listener
    async def on_{event}(event: {event}) -> None:
        seen.append(f"{event}-{{event.n}}")
"""

_RECORD_ORDER = """
    from functools import partial
    from shopapp.contracts import record_order

    listener(partial(record_order, destination=seen))
"""

_SEEN = """
    @router.get("/seen")
    async def get_seen() -> list[str]:
        return sorted(seen)
"""

_CONSUMER = """
    from fastapi import APIRouter
    from modulith import listener
    from shopapp.contracts import OrderNoted, OrderPlaced

    router = APIRouter()
    seen: list[str] = []
"""


def _write_app(root: Path, modules: dict[str, str]) -> None:
    for name, source in {"": "", "contracts": _CONTRACTS, **modules}.items():
        package = root / "shopapp" / name
        package.mkdir(parents=True)
        (package / "__init__.py").write_text(source and dedent(source))


def _listens_to(*events: str) -> str:
    return (
        "".join(
            _RECORD_ORDER if event == "OrderPlaced" else _LISTENS_TO.format(event=event)
            for event in events
        )
        + _SEEN
    )


@contextmanager
def _running(args: list[str], cwd: Path, env: dict[str, str]) -> Iterator[None]:
    """Run ``python -m <args>`` until the block ends, killing whatever is left of it."""
    log_path = cwd / "output.log"
    with log_path.open("w") as log:
        process = subprocess.Popen(
            [sys.executable, "-m", *args],
            cwd=cwd,
            env={**env, "PYTHONPATH": f"{cwd}{os.pathsep}{_REPO_ROOT}"},
            stdout=log,
            stderr=subprocess.STDOUT,
        )
        try:
            yield
        except BaseException:
            print(log_path.read_text())
            raise
        finally:
            process.send_signal(signal.SIGTERM)
            try:
                process.wait(timeout=45)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()


def _get(url: str) -> Any:
    try:
        response = httpx.get(url, timeout=5.0)
    except httpx.HTTPError:
        return None
    return response.json() if response.status_code == 200 else None


def _until(predicate: Callable[[], bool], timeout: float = 180.0) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        assert time.monotonic() < deadline, "the condition was not met in time"
        time.sleep(0.1)


@pytest.fixture
def redis_env(redis_url: str, redis_key_prefix: str) -> dict[str, str]:
    return {
        "MODULITH_BROKER": "redis-streams",
        "MODULITH_BROKER_URL": redis_url,
        "MODULITH_BROKER_STREAM_PREFIX": redis_key_prefix,
    }


@pytest.fixture(params=["shm", "redis-streams"])
def broker_env(request: pytest.FixtureRequest, tmp_path: Path) -> dict[str, str]:
    if request.param == "shm":
        return {"MODULITH_BROKER": "shm", "MODULITH_BROKER_STATE_DIR": str(tmp_path / "state")}
    env: dict[str, str] = request.getfixturevalue("redis_env")
    return env


def _sent_to_the_broker(env: dict[str, str]) -> set[str]:
    """The names of the event types with at least one message on the broker."""
    if env["MODULITH_BROKER"] == "shm":
        (store,) = Path(env["MODULITH_BROKER_STATE_DIR"]).rglob("*.db")
        with sqlite3.connect(store) as conn:
            targets = [row[0] for row in conn.execute("SELECT target FROM shm_publication")]
    else:
        import redis

        with redis.Redis.from_url(env["MODULITH_BROKER_URL"]) as client:
            keys = client.scan_iter(match=f"{env['MODULITH_BROKER_STREAM_PREFIX']}*")
            targets = [k.decode() for k in keys if client.xlen(k)]
    return {target.rpartition(".")[2] for target in targets}


@pytest.mark.parametrize(
    ("own_process", "durable"),
    [("", False), ("", True), ('own_process = ["inventory"]', False)],
    ids=["direct", "outbox", "shared-worker"],
)
def test_every_consumer_hears_an_event_once_wherever_it_runs(
    tmp_path: Path, broker_env: dict[str, str], own_process: str, durable: bool
) -> None:
    platform, service = tmp_path / "platform", tmp_path / "service"
    _write_app(
        platform,
        {
            "orders": _ORDERS + _listens_to("OrderPlaced", "OrderNoted", "Recounted"),
            "inventory": _CONSUMER + _listens_to("OrderPlaced"),
            "reports": "",
        },
    )
    pyproject = f'[tool.modulith]\npackage = "shopapp"\n{own_process}\n'
    (platform / "pyproject.toml").write_text(pyproject)
    _write_app(service, {"notifications": _CONSUMER + _listens_to("OrderPlaced", "OrderNoted")})

    env = {k: v for k, v in os.environ.items() if not k.startswith(("MODULITH_", "REDIS_"))}
    env.update(broker_env)
    platform_env = dict(env)
    if durable:
        platform_env["MODULITH_OUTBOX"] = "postgres"
        platform_env["MODULITH_OUTBOX_URL"] = f"sqlite+aiosqlite:///{tmp_path / 'business.db'}"
        subprocess.run(
            [sys.executable, "-m", "modulith", "migrate"],
            cwd=platform,
            env={**platform_env, "PYTHONPATH": f"{platform}{os.pathsep}{_REPO_ROOT}"},
            check=True,
        )

    port, service_port, worker_ports = _free_port(), _free_port(), _free_port_block(3)
    base = f"http://127.0.0.1:{port}"
    service_seen = f"http://127.0.0.1:{service_port}/notifications/seen"
    run = ["modulith", "run", "shopapp.main:app", "--topology", "processes"]
    run += ["--port", str(port), "--worker-port-base", str(worker_ports)]
    serve = ["uvicorn", "modulith._worker:create_app", "--factory", "--port", str(service_port)]
    service_env = {
        **env,
        "MODULITH_MODULE": "notifications",
        "MODULITH_APP_PACKAGE": "shopapp",
    }
    with _running(serve, service, service_env):
        _until(lambda: _get(service_seen) == [])
        # The outside service has subscribed, so the platform's first look at the
        # broker's subscriptions finds it.
        with _running(run, platform, platform_env):
            _until(lambda: all(_get(f"{base}/{m}/seen") == [] for m in ("orders", "inventory")))
            for n in (1, 2):
                assert httpx.post(f"{base}/orders/{n}", timeout=30.0).status_code == 200

            placed, noted = ["OrderPlaced-1", "OrderPlaced-2"], ["OrderNoted-1", "OrderNoted-2"]
            recounted = ["Recounted-1", "Recounted-2"]
            _until(lambda: len(_get(service_seen) or ()) >= 4, timeout=60.0)
            _until(lambda: len(_get(f"{base}/inventory/seen") or ()) >= 2, timeout=60.0)
            time.sleep(1)  # a second delivery would have arrived by now
            assert _get(service_seen) == noted + placed
            assert _get(f"{base}/inventory/seen") == placed
            assert _get(f"{base}/orders/seen") == noted + placed + recounted
            assert _sent_to_the_broker(broker_env) == {"OrderPlaced", "OrderNoted"}


def test_the_pods_of_a_generated_manifest_deliver_through_the_outbox(
    tmp_path: Path, redis_env: dict[str, str]
) -> None:
    """Each Deployment's own command, with the environment the manifest gives it and no more.

    The pods read the outbox from their Secret, and the manifest is generated where
    the same variables are set, so whatever neither of them carries would be missing.
    """
    modules = {
        "orders": _ORDERS + _listens_to("OrderPlaced", "OrderNoted", "Recounted"),
        "inventory": _CONSUMER + _listens_to("OrderPlaced"),
    }
    platform, database = tmp_path / "platform", tmp_path / "business.db"
    _write_app(platform, modules)
    clean = {k: v for k, v in os.environ.items() if not k.startswith(("MODULITH_", "REDIS_"))}
    secrets = {
        "shopapp-broker": {"url": redis_env["MODULITH_BROKER_URL"]},
        "shopapp-env": {
            "MODULITH_OUTBOX": "postgres",
            "MODULITH_OUTBOX_URL": f"sqlite+aiosqlite:///{database}",
        },
    }

    def modulith_command(*arguments: str) -> str:
        return subprocess.run(
            [sys.executable, "-m", "modulith", *arguments],
            cwd=platform,
            env={
                **clean,
                **redis_env,
                **secrets["shopapp-env"],
                "MODULITH_PACKAGE": "shopapp",
                "PYTHONPATH": f"{platform}{os.pathsep}{_REPO_ROOT}",
            },
            check=True,
            stdout=subprocess.PIPE,
            text=True,
        ).stdout

    modulith_command("migrate")
    documents = list(yaml.safe_load_all(modulith_command("k8s-manifest", "--output", "-")))

    seen: dict[str, str] = {}
    with ExitStack() as pods:
        for deployment in (d for d in documents if d and d["kind"] == "Deployment"):
            (container,) = deployment["spec"]["template"]["spec"]["containers"]
            env = dict(clean)
            for source in container["envFrom"]:
                env |= secrets[source["secretRef"]["name"]]
            for entry in container["env"]:
                if "value" in entry:
                    env[entry["name"]] = entry["value"]
                else:
                    reference = entry["valueFrom"]["secretKeyRef"]
                    env[entry["name"]] = secrets[reference["name"]][reference["key"]]
            module, port = env["MODULITH_MODULE"], str(_free_port())
            _write_app(tmp_path / module, modules)
            command = container["command"]
            assert command[:3] == ["python", "-m", "uvicorn"]
            assert command[-2:] == ["--port", "8000"]
            pods.enter_context(_running([*command[2:-1], port], tmp_path / module, env))
            seen[module] = f"http://127.0.0.1:{port}/{module}/seen"
        _until(lambda: all(_get(url) == [] for url in seen.values()))

        orders = seen["orders"].removesuffix("/seen")
        for n in (1, 2):
            assert httpx.post(f"{orders}/{n}", timeout=30.0).status_code == 200

        placed, noted = ["OrderPlaced-1", "OrderPlaced-2"], ["OrderNoted-1", "OrderNoted-2"]
        recounted = ["Recounted-1", "Recounted-2"]
        _until(lambda: len(_get(seen["inventory"]) or ()) >= 2, timeout=60.0)
        _until(lambda: len(_get(seen["orders"]) or ()) >= 6, timeout=60.0)
        time.sleep(1)  # a second delivery would have arrived by now
        assert _get(seen["inventory"]) == placed
        assert _get(seen["orders"]) == noted + placed + recounted

    assert _sent_to_the_broker(redis_env) == {"OrderPlaced", "OrderNoted", "Recounted"}
    with sqlite3.connect(database) as conn:
        assert conn.execute("SELECT count(*) FROM event_publications").fetchone()[0] >= 6
