"""A database URL reaches every engine modulith builds as SQLAlchemy 2.1 reads
it, and a broker built in code refuses one its driver would misread."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner

from modulith.config import ConfigurationError


@pytest.mark.parametrize(
    ("url", "reason"),
    [
        ("postgresql+asyncpg://app:SECa@SECb@127.0.0.1:1/app", "cannot be read as written"),
        (
            "postgresql+asyncpg://app@127.0.0.1:1/app?application_name=me@box&password=SECa",
            "cannot be read as written",
        ),
        ("mysql+aiomysql://127.0.0.1:1/app?password=SECa@SECb", "cannot be read as written"),
        ("postgresql+asyncpg://app:SECa", "its port is not a number"),
    ],
)
def test_a_database_broker_built_in_code_refuses_a_url_its_driver_would_misread(
    url: str, reason: str
) -> None:
    from modulith.adapters.db_broker import DatabaseBroker

    with pytest.raises(ConfigurationError) as excinfo:
        DatabaseBroker(url=url)

    message = str(excinfo.value)
    assert message.startswith("DatabaseBroker url "), message
    assert reason in message
    assert "SEC" not in message


def test_the_database_broker_engine_reads_a_percent_encoded_at_in_the_database_name() -> None:
    from modulith.adapters.db_broker import DatabaseBroker

    broker = DatabaseBroker(url="postgresql+asyncpg://app:pw@127.0.0.1:1/app%40db")

    assert broker._engine.url.database == "app@db"


def test_the_outbox_engine_reads_a_percent_encoded_at_in_the_database_name(
    make_fake_app, tmp_path: Path, monkeypatch
) -> None:
    import sqlalchemy.ext.asyncio

    from modulith import configure
    from modulith.runtime import _runtime

    engines: list[Any] = []
    real = sqlalchemy.ext.asyncio.create_async_engine

    def capture(url: Any, **kwargs: Any) -> Any:
        engines.append(real(url, **kwargs))
        return engines[-1]

    monkeypatch.setattr(sqlalchemy.ext.asyncio, "create_async_engine", capture)
    make_fake_app({"orders": ""})
    configure(
        package="fakeapp", outbox="postgres", outbox_url=f"sqlite+aiosqlite:///{tmp_path}/a%40b.db"
    )
    _runtime.ensure_bootstrapped()

    assert [engine.url.database for engine in engines] == [f"{tmp_path}/a@b.db"]


def test_migrate_creates_the_database_a_percent_encoded_at_names(tmp_path: Path) -> None:
    from modulith.cli import app

    result = CliRunner().invoke(app, ["migrate", "--url", f"sqlite:///{tmp_path}/a%40b.db"])

    assert result.exit_code == 0, result.output
    assert sorted(p.name for p in tmp_path.iterdir()) == ["a@b.db"]
