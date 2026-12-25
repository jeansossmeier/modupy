"""Durable outbox across real process-per-module workers, on SQLite only.

The real ``Supervisor`` spawns one ``uvicorn`` worker per module of a small
app written to ``tmp_path``. Both workers bind their outbox store from
``MODULITH_OUTBOX_URL``, which points at the same SQLite file as the orders
module's business table. An ``OrderPlaced`` published inside the orders
worker's transaction is stored as an outbox row in that transaction and, after
commit, delivered through the SQLite database broker to the billing worker's
listener.

Spawns real uvicorn subprocesses (slow) -> ``@pytest.mark.integration``; no
server or container is needed.
"""

from __future__ import annotations

import asyncio
import logging
import os
<<<<<<< HEAD
import subprocess
import sys
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
||||||| 4145127
from collections.abc import Sequence
=======
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
>>>>>>> 26ac8f8
from pathlib import Path
from textwrap import dedent
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import insert, select, text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from modulith import EventPublication
from modulith.adapters.db_broker import DatabaseBroker
<<<<<<< HEAD
from modulith.adapters.postgres_outbox import Base, PostgresPublicationStore
||||||| 4145127
from modulith.adapters.postgres_outbox import Base
=======
from modulith.adapters.postgres_outbox import Base, EventPublicationRow
>>>>>>> 26ac8f8
from modulith.supervisor import Supervisor, WorkerSpec

from conftest import _free_port

pytestmark = [pytest.mark.integration]

_REPO_ROOT = Path(__file__).resolve().parent.parent

_APP_FILES = {
    "obx/__init__.py": "",
    "obx/contracts/__init__.py": """
        from dataclasses import dataclass

        from modulith import event, externalized

        @event
        @externalized
        @dataclass(frozen=True)
        class OrderPlaced:
            order_id: str
    """,
    "obx/orders/__init__.py": """
        import os

        from fastapi import APIRouter
        from sqlalchemy import text
        from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

        from modulith import publish
        from modulith.adapters.postgres_outbox import bind_session, unbind_session
        from obx.contracts import OrderPlaced

        router = APIRouter()
        _sessions = async_sessionmaker(
            create_async_engine(os.environ["MODULITH_OUTBOX_URL"]), expire_on_commit=False
        )

        @router.post("/place/{order_id}")
        async def place(order_id: str) -> dict[str, str]:
            async with _sessions() as session:
                token = bind_session(session)
                try:
                    await session.execute(
                        text("INSERT INTO orders (id) VALUES (:id)"), {"id": order_id}
                    )
                    await publish(OrderPlaced(order_id))
                    await session.commit()
                finally:
                    unbind_session(token)
            return {"order_id": order_id}
    """,
    "obx/orders/_manifest.py": """
        from modulith import declare_module

        declare_module(publishes=["OrderPlaced"], declared_dependencies=["contracts"])
    """,
    "obx/billing/__init__.py": """
        from fastapi import APIRouter

        from modulith import listener
        from obx.contracts import OrderPlaced

        router = APIRouter()
        RECEIVED: list[str] = []

        @listener
        async def on_placed(event: OrderPlaced) -> None:
            RECEIVED.append(event.order_id)

        @router.get("/received")
        async def received() -> dict[str, list[str]]:
            return {"received": RECEIVED}
    """,
    "obx/billing/_manifest.py": """
        from modulith import declare_module
        from obx.billing import on_placed

        declare_module(
            consumes=["OrderPlaced"],
            listeners=[on_placed],
            declared_dependencies=["contracts"],
        )
    """,
}


def _write_app(root: Path) -> None:
    for relpath, source in _APP_FILES.items():
        path = root / relpath
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(dedent(source))


async def _eventually(check: object, timeout: float = 30.0) -> object:
    loop = asyncio.get_running_loop()
    end = loop.time() + timeout
    while True:
        result = await check()  # type: ignore[operator]
        if result or loop.time() >= end:
            return result
        await asyncio.sleep(0.2)


@dataclass
class _RunningApp:
    client: httpx.AsyncClient
    orders_port: int
    billing_port: int

    async def received(self) -> list[str]:
        resp = await self.client.get(f"http://127.0.0.1:{self.billing_port}/billing/received")
        return list(resp.json()["received"])


@pytest.fixture
async def business_db(tmp_path: Path) -> AsyncIterator[AsyncEngine]:
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'business.db'}")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
        await conn.execute(text("CREATE TABLE orders (id TEXT PRIMARY KEY)"))
    yield engine
    await engine.dispose()


@asynccontextmanager
async def _running_workers(tmp_path: Path, business_db: AsyncEngine) -> AsyncIterator[_RunningApp]:
    """One worker per module of the app, both healthy, on ``business_db``."""
    _write_app(tmp_path / "app")
    broker_url = f"sqlite+aiosqlite:///{tmp_path / 'broker.db'}"
    broker = DatabaseBroker(url=broker_url)
    await broker._ensure_schema()
    await broker.close()

    env = {
        "PYTHONPATH": f"{tmp_path / 'app'}{os.pathsep}{_REPO_ROOT}",
        "MODULITH_OUTBOX": "postgres",
        "MODULITH_OUTBOX_URL": str(business_db.url),
        "MODULITH_BROKER": "database",
        "MODULITH_BROKER_URL": broker_url,
        "MODULITH_BROKER_POLL_INTERVAL_MS": "100",
    }
    specs = [
        WorkerSpec(module_name=name, package="obx", port=_free_port(), env=dict(env))
        for name in ("orders", "billing")
    ]
    orders_port, billing_port = (spec.port for spec in specs)
    supervisor = Supervisor(specs)
    await supervisor.start()
    try:
        async with httpx.AsyncClient(timeout=5.0) as client:

            async def healthy() -> bool:
                try:
                    responses = [
                        await client.get(f"http://127.0.0.1:{port}/health")
                        for port in (orders_port, billing_port)
                    ]
                except httpx.HTTPError:
                    return False
                return all(r.status_code == 200 for r in responses)

            assert await _eventually(healthy, timeout=40.0)
            yield _RunningApp(client, orders_port, billing_port)
    finally:
        await supervisor.stop()


async def test_transactional_publish_in_one_worker_is_stored_and_delivered_in_another(
    tmp_path: Path, business_db: AsyncEngine
) -> None:
    async with _running_workers(tmp_path, business_db) as app:
        placed = await app.client.post(f"http://127.0.0.1:{app.orders_port}/orders/place/o-1")
        delivered = await _eventually(app.received)

    async with business_db.connect() as conn:
        orders: Sequence[str] = (await conn.execute(text("SELECT id FROM orders"))).scalars().all()
        rows = (
            await conn.execute(
                text("SELECT listener, completed_at IS NOT NULL FROM event_publications")
            )
        ).all()

    assert (placed.status_code, delivered, orders) == (200, ["o-1"], ["o-1"])
    assert [(listener.split(":")[0], bool(done)) for listener, done in rows] == [
        ("__modulith.broker_route__", True)
    ]
<<<<<<< HEAD


# A PEP 562 lazy loader of a package's submodules.
_LAZY_LOADER = """
    import importlib

    def __getattr__(name):
        try:
            return importlib.import_module(f"{__name__}.{name}")
        except ModuleNotFoundError:
            raise AttributeError(name) from None
"""

# The orders package defines ``on_placed`` in a file only billing imports, so
# billing's import registers it and billing's worker delivers it.
_UNREGISTERED_APP_FILES = {
    "obx/__init__.py": "",
    "obx/contracts/__init__.py": """
        from dataclasses import dataclass

        from modulith import event

        @event
        @dataclass(frozen=True)
        class Placed:
            order_id: str
    """,
    "obx/orders/__init__.py": """
        from fastapi import APIRouter

        from obx.orders import lazy, legacy  # noqa: F401

        router = APIRouter()

        async def helper(event):
            pass

        class Svc:
            async def on_paid(self, event):
                pass
    """,
    "obx/orders/legacy.py": """
        async def still_here(event):
            pass
    """,
    # lazy is imported by the orders package, lazysrc by nothing.
    "obx/orders/lazy/__init__.py": _LAZY_LOADER,
    "obx/orders/lazy/plain.py": "async def on_ok(event):\n    pass\n",
    "obx/orders/lazysrc/__init__.py": _LAZY_LOADER,
    "obx/orders/lazysrc/plain.py": "async def on_ok(event):\n    pass\n",
    "obx/orders/updater.py": """
        def apply(row, values):
            for key, value in values.items():
                setattr(row, key, value)

        async def on_kept(event):
            pass
    """,
    "obx/orders/sub/__init__.py": "def helper(x):\n    setattr(x, 'a', 1)\n",
    "obx/orders/sub/deep.py": "async def on_deep(event):\n    pass\n",
    "obx/orders/handlers.py": """
        from obx.contracts import Placed

        async def on_placed(event: Placed) -> None:
            raise RuntimeError("billing ran on_placed")
    """,
    "obx/orders/_manifest.py": """
        from modulith import declare_module

        declare_module(declared_dependencies=["contracts"])
    """,
    "obx/billing/__init__.py": """
        from fastapi import APIRouter

        from modulith import listener
        from obx.orders.handlers import on_placed

        router = APIRouter()
        listener(on_placed)
    """,
    "obx/billing/_manifest.py": """
        from modulith import declare_module

        declare_module(declared_dependencies=["contracts", "orders"])
    """,
}

# Listener id -> whether the orders worker reports its row as one no worker delivers.
_UNREGISTERED_LISTENERS = {
    "obx.orders.handlers.on_placed": False,
    "obx.orders.handlers.on_gone": True,
    "obx.orders.on_gone": True,
    "obx.orders.nofile.on_x": True,
    "obx.orders.helper": False,
    "obx.orders:obx.orders.Svc.on_paid": False,
    "obx.orders:obx.orders.Gone.on_paid": True,
    "obx.orders.legacy.on_old": True,
    "obx.orders.lazy.on_x": False,
    "obx.orders.lazy.plain.on_ok": False,
    "obx.orders.lazy.plain.on_gone": True,
    "obx.orders.lazy.nofile.on_x": True,
    "obx.orders.lazysrc.plain.on_ok": False,
    "obx.orders.lazysrc.plain.on_gone": True,
    "obx.orders.lazysrc.nofile.on_x": True,
    "obx.orders.updater.on_kept": False,
    "obx.orders.updater.on_gone": True,
    "obx.orders.sub.deep.on_deep": False,
    "obx.orders.sub.deep.on_gone": True,
}


async def test_a_worker_reports_the_rows_of_its_listeners_whose_code_is_gone(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """The orders worker judged a function in a file it never imported by the
    file's existence, so a function removed from ``handlers.py``, which only
    billing imports, was reported by no worker, and it reported every
    instance listener of its package, its class still there or not. A
    package's lazy-loading ``__getattr__`` then hid every gone listener of
    its submodules, and a ``setattr`` on any object hid a whole file's. It
    now reports exactly the rows whose code is gone; billing reports none of
    them, and ``modulith outbox status`` still lists every listener no module
    registers."""
    root = tmp_path / "app"
    for relpath, source in _UNREGISTERED_APP_FILES.items():
        path = root / relpath
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(dedent(source))
    outbox_url = f"sqlite+aiosqlite:///{tmp_path / 'business.db'}"
    broker_url = f"sqlite+aiosqlite:///{tmp_path / 'broker.db'}"
    engine = create_async_engine(outbox_url)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    store = PostgresPublicationStore(engine=engine)
    rows = {
        listener: EventPublication(
            id=uuid4(),
            payload=b'{"order_id": "o-1"}',
            event_type="obx.contracts.Placed",
            listener=listener,
            published_at=datetime.now(UTC) - timedelta(minutes=1),
        )
        for listener in _UNREGISTERED_LISTENERS
    }
    for publication in rows.values():
        await store.save(publication)
    await store.dispose()
    broker = DatabaseBroker(url=broker_url)
    await broker._ensure_schema()
    await broker.close()

    env = {
        "PYTHONPATH": f"{root}{os.pathsep}{_REPO_ROOT}",
        "MODULITH_OUTBOX": "postgres",
        "MODULITH_OUTBOX_URL": outbox_url,
        "MODULITH_BROKER": "database",
        "MODULITH_BROKER_URL": broker_url,
    }
    specs = [
        WorkerSpec(module_name=name, package="obx", port=_free_port(), env=dict(env))
        for name in ("orders", "billing")
    ]
    supervisor = Supervisor(specs)
    caplog.set_level(logging.INFO)

    def warnings_of(worker: str) -> list[str]:
        return [
            r.getMessage()
            for r in caplog.records
            if r.getMessage().startswith(f"[{worker}]") and "does not register" in r.getMessage()
        ]

    async def charged_and_warned() -> bool:
        async with engine.connect() as conn:
            attempts = (
                await conn.execute(
                    text("SELECT attempt_count FROM event_publications WHERE id = :id"),
                    {"id": rows["obx.orders.handlers.on_placed"].id.hex},
                )
            ).scalar()
        return bool(attempts) and bool(warnings_of("orders"))

    await supervisor.start()
    try:
        assert await _eventually(charged_and_warned, timeout=60.0)
    finally:
        await supervisor.stop()
    await engine.dispose()

    [warning] = warnings_of("orders")
    named = warning.split("them: ", 1)[1].split(". Rows of", 1)[0]
    reported = {entry.rsplit(" (", 1)[0] for entry in named.split(", ")}
    assert reported == {lid for lid, gone in _UNREGISTERED_LISTENERS.items() if gone}
    assert warnings_of("billing") == []
    assert [r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR] == []

    status = subprocess.run(
        [sys.executable, "-m", "modulith", "outbox", "status"],
        cwd=root,
        env={
            **os.environ,
            "PYTHONPATH": env["PYTHONPATH"],
            "MODULITH_PACKAGE": "obx",
            "MODULITH_OUTBOX": "postgres",
            "MODULITH_OUTBOX_URL": outbox_url,
            "XDG_STATE_HOME": str(tmp_path / "state"),
        },
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert status.returncode == 0, status.stderr
    listed = status.stdout.split("no listener:", 1)[1]
    for listener in _UNREGISTERED_LISTENERS:
        assert (f"  {listener}: 1" in listed) is (listener != "obx.orders.handlers.on_placed")
||||||| 4145127
=======


async def test_events_of_a_listener_gone_since_the_last_deploy_are_delivered_or_reported(
    tmp_path: Path,
    business_db: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The payments module of an earlier version left one event for a listener
    that moved to billing and one for a listener that no longer exists."""
    row = EventPublicationRow
    async with business_db.begin() as conn:
        await conn.execute(
            insert(row),
            [
                {
                    "id": uuid4(),
                    "event_type": "obx.contracts.OrderPlaced",
                    "payload": f'{{"order_id": "{order_id}"}}'.encode(),
                    "listener": listener,
                    "published_at": datetime.now(UTC) - timedelta(hours=1),
                }
                for order_id, listener in [
                    ("o-moved", "obx.payments.on_placed"),
                    ("o-gone", "obx.payments.send_receipt"),
                ]
            ],
        )
    (tmp_path / "pyproject.toml").write_text(
        dedent("""
            [tool.modulith.outbox_options]
            retry_interval_seconds = 0.2
            max_retry_backoff_seconds = 1

            [tool.modulith.outbox_options.renamed_listeners]
            "obx.payments.on_placed" = "obx.billing.on_placed"
        """)
    )
    monkeypatch.chdir(tmp_path)

    async def reported() -> bool:
        return "for listener obx.payments.send_receipt" in caplog.text

    async with _running_workers(tmp_path, business_db) as app:
        assert await _eventually(app.received) == ["o-moved"]
        assert await _eventually(reported), caplog.text

    async with business_db.connect() as conn:
        rows = await conn.execute(
            select(row.listener, row.completed_at.is_not(None), row.attempt_count)
        )
        assert {(listener, bool(done), attempts) for listener, done, attempts in rows} == {
            ("obx.payments.on_placed", True, 0),
            ("obx.payments.send_receipt", False, 0),
        }
>>>>>>> 26ac8f8
