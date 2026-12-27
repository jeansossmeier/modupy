"""What startup says about a wrong or incomplete outbox configuration."""

from __future__ import annotations

import asyncio
import logging
import sys
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from modulith import event, listener, publish
from modulith.adapters import postgres_outbox
from modulith.adapters.postgres_outbox import Base, PostgresPublicationStore
from modulith.builtin import outbox
from modulith.builtin.outbox import transaction
from modulith.config import ConfigurationError
from modulith.runtime import _runtime
from modulith.serializers import JsonEventSerializer


@event
@dataclass(frozen=True)
class InvoicePaid:
    invoice_id: int


async def send_receipt(event: InvoicePaid) -> None:
    pass


@pytest.fixture(autouse=True)
async def _application(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[None]:
    """An empty application package and a runtime nothing has configured."""
    (tmp_path / "configtest").mkdir()
    (tmp_path / "configtest" / "__init__.py").touch()
    monkeypatch.syspath_prepend(tmp_path)
    monkeypatch.delitem(sys.modules, "configtest", raising=False)
    for reset in (_runtime, outbox, postgres_outbox):
        reset._reset_for_testing()
    yield
    await outbox.shutdown()
    for reset in (_runtime, outbox, postgres_outbox):
        reset._reset_for_testing()


@pytest.fixture
def warnings(caplog: pytest.LogCaptureFixture) -> Iterator[list[str]]:
    """The WARNING and ERROR messages logged so far, as a live view."""

    class _Messages(logging.Handler):
        def __init__(self) -> None:
            super().__init__(logging.WARNING)
            self.seen: list[str] = []

        def emit(self, record: logging.LogRecord) -> None:
            self.seen.append(record.getMessage())

    handler = _Messages()
    logging.getLogger("modulith").addHandler(handler)
    yield handler.seen
    logging.getLogger("modulith").removeHandler(handler)


def _bootstrap(**settings: Any) -> None:
    _runtime.configure(package="configtest", auto_discover=True, **settings)
    listener(send_receipt)
    _runtime.ensure_bootstrapped()


def _engine_error(url: str, **settings: Any) -> ConfigurationError:
    with pytest.raises(ConfigurationError) as raised:
        _bootstrap(outbox="postgres", outbox_url=url, **settings)
    assert "hunter2" not in str(raised.value)
    # `raise ... from None`: a traceback must not print the driver's error,
    # which can quote the URL.
    assert raised.value.__suppress_context__
    return raised.value


def test_a_url_without_an_async_driver_names_the_setting_and_the_url_to_use() -> None:
    error = _engine_error("postgresql+psycopg2://app:hunter2@db/app")
    assert "[tool.modulith].outbox_url" in str(error)
    assert "postgresql+asyncpg://" in str(error)
    assert "pip install 'modupy[postgres]'" in str(error)


@pytest.mark.parametrize(
    ("driver", "url", "install"),
    [
        ("asyncpg", "postgresql+asyncpg://app:hunter2@db/app", "pip install 'modupy[postgres]'"),
        ("aiomysql", "mysql+aiomysql://app:hunter2@db/app", "pip install 'modupy[database]'"),
        ("aiosqlite", "sqlite+aiosqlite:///app.db", "pip install 'modupy[database]'"),
    ],
)
def test_a_missing_driver_names_the_install_command(
    monkeypatch: pytest.MonkeyPatch, driver: str, url: str, install: str
) -> None:
    monkeypatch.setitem(sys.modules, driver, None)
    error = _engine_error(url)
    assert driver in str(error)
    assert install in str(error)


def test_a_missing_sqlalchemy_names_the_install_command(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "sqlalchemy.ext.asyncio", None)
    error = _engine_error("postgresql+asyncpg://app:hunter2@db/app")
    assert "SQLAlchemy" in str(error)
    assert "pip install 'modupy[postgres]'" in str(error)


@pytest.mark.parametrize(
    ("url", "advice"),
    [
        ("app:hunter2@db/app", ("postgresql+asyncpg://user:password@host:5432/database", "%40")),
        (
            "postgresql+asyncpg:/app:hunter2@db/app",
            ("postgresql+asyncpg://user:password@host:5432/database", "%40"),
        ),
        ("postgresql+asyncpg://app:hunter2@db:port/app", ("its port is not a number",)),
    ],
)
def test_a_malformed_url_is_refused_without_repeating_it(
    monkeypatch: pytest.MonkeyPatch, url: str, advice: tuple[str, ...]
) -> None:
    monkeypatch.setenv("MODULITH_OUTBOX_URL", url)
    with pytest.raises(ConfigurationError) as raised:
        _bootstrap(outbox="postgres")
    assert "MODULITH_OUTBOX_URL" in str(raised.value)
    assert all(text in str(raised.value) for text in advice)
    assert "hunter2" not in str(raised.value)


@pytest.fixture
def database_url(tmp_path: Path) -> str:
    return f"sqlite+aiosqlite:///{tmp_path / 'app.db'}"


def test_the_outbox_pool_takes_its_size_from_the_options(database_url: str) -> None:
    _bootstrap(
        outbox="postgres",
        outbox_url=database_url,
        outbox_options={"pool_size": 2, "max_overflow": 0},
    )
    assert _runtime._owned_outbox is not None
    _, engine = _runtime._owned_outbox
    pool = engine.sync_engine.pool
    assert (pool.size(), pool._max_overflow) == (2, 0)


@pytest.mark.parametrize("options", [{"pool_size": 0}, {"pool_size": "5"}, {"max_overflow": -1}])
def test_a_pool_size_that_cannot_work_is_refused(
    database_url: str, options: dict[str, Any]
) -> None:
    with pytest.raises(ConfigurationError, match=f"outbox_options.{next(iter(options))} must be"):
        _bootstrap(outbox="postgres", outbox_url=database_url, outbox_options=options)


def test_a_pool_size_for_a_database_without_a_pool_says_so() -> None:
    with pytest.raises(ConfigurationError, match="outbox_options pool_size do not apply"):
        _bootstrap(
            outbox="postgres", outbox_url="sqlite+aiosqlite://", outbox_options={"pool_size": 2}
        )


def test_a_pool_size_beside_a_store_of_the_applications_own_is_reported(
    database_url: str, warnings: list[str]
) -> None:
    store = PostgresPublicationStore(create_async_engine(database_url))
    outbox.configure(store, JsonEventSerializer(allowed_event_types=[InvoicePaid]))
    _bootstrap(outbox="postgres", outbox_url=database_url, outbox_options={"pool_size": 2})
    assert [m for m in warnings if "outbox_options pool_size are ignored" in m]


def test_a_url_without_an_outbox_is_reported_at_startup(
    database_url: str, warnings: list[str]
) -> None:
    _bootstrap(outbox_url=database_url)
    [message] = warnings
    assert "outbox_url is set but outbox is not" in message
    assert "MODULITH_OUTBOX=postgres" in message


def test_a_url_beside_an_explicit_memory_outbox_is_accepted(
    database_url: str, warnings: list[str]
) -> None:
    _bootstrap(outbox="memory", outbox_url=database_url)
    assert warnings == []


@pytest.mark.parametrize(("name", "meant"), [("postgre", "postgres"), ("memroy", "memory")])
def test_an_unknown_outbox_name_beside_a_url_names_the_nearest_one(
    database_url: str, warnings: list[str], name: str, meant: str
) -> None:
    """Every name but ``memory`` turns the outbox on, so a misspelled one did too."""
    _bootstrap(outbox=name, outbox_url=database_url)
    assert outbox._store is not None
    [message] = warnings
    assert f"outbox is {name!r}." in message
    assert f"Did you mean {meant!r}?" in message
    assert "events are saved there" in message


async def test_starting_an_outbox_without_a_url_says_what_is_missing(warnings: list[str]) -> None:
    _bootstrap(outbox="postgres")
    outbox.start()
    outbox.start()
    [message] = [m for m in warnings if "no outbox store is bound" in m]
    assert "MODULITH_OUTBOX_URL" in message
    assert "auto_discover" not in message


async def test_starting_the_memory_outbox_is_quiet(warnings: list[str]) -> None:
    _bootstrap()
    outbox.start()
    assert warnings == []


async def _create_tables(url: str) -> None:
    engine = create_async_engine(url)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    await engine.dispose()


async def _publish_saved(url: str) -> None:
    engine = create_async_engine(url)
    async with transaction(async_sessionmaker(engine, class_=AsyncSession)):
        await publish(InvoicePaid(1))
    await engine.dispose()


def _late_starts(warnings: list[str]) -> list[str]:
    return [m for m in warnings if "retry loop starts only now" in m]


def test_a_retry_loop_that_startup_did_not_start_is_reported_once(
    database_url: str, warnings: list[str]
) -> None:
    _bootstrap(outbox="postgres", outbox_url=database_url)  # no loop is running here

    async def serve() -> None:
        await _create_tables(database_url)
        await _publish_saved(database_url)
        await _publish_saved(database_url)
        await outbox.shutdown()

    asyncio.run(serve())
    [message] = _late_starts(warnings)
    assert "outbox.start()" in message


async def test_a_first_publish_that_bootstraps_reports_the_missing_startup(
    database_url: str, warnings: list[str]
) -> None:
    await _create_tables(database_url)
    _runtime.configure(package="configtest", outbox="postgres", outbox_url=database_url)
    listener(send_receipt)
    await _publish_saved(database_url)
    assert len(_late_starts(warnings)) == 1


async def test_a_retry_loop_started_at_startup_is_quiet(
    database_url: str, warnings: list[str]
) -> None:
    await _create_tables(database_url)
    _bootstrap(outbox="postgres", outbox_url=database_url)
    outbox.start()
    await _publish_saved(database_url)
    assert warnings == []
