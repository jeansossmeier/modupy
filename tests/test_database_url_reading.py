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


def test_a_database_broker_refuses_a_sqlite_path_that_now_names_another_file(
    tmp_path: Path,
) -> None:
    """0.13.2 on SQLAlchemy 2.0 opened "lit%40.db" as written. Decoded, as 2.1
    reads it, the path names "lit@.db", which SQLite would create empty."""
    from modulith.adapters.db_broker import DatabaseBroker

    (tmp_path / "lit%40.db").write_bytes(b"")

    with pytest.raises(ConfigurationError, match='write a literal "%" as "%25"'):
        DatabaseBroker(url=f"sqlite+aiosqlite:///{tmp_path}/lit%40.db")

    assert sorted(p.name for p in tmp_path.iterdir()) == ["lit%40.db"]


def test_migrate_refuses_a_sqlite_path_that_now_names_another_file(tmp_path: Path) -> None:
    from modulith.cli import app

    (tmp_path / "lit%40.db").write_bytes(b"")

    result = CliRunner().invoke(app, ["migrate", "--url", f"sqlite:///{tmp_path}/lit%40.db"])

    assert result.exit_code == 1, result.output
    assert 'write a literal "%" as "%25"' in result.stderr
    assert len(result.stderr.splitlines()) == 1, result.stderr
    assert sorted(p.name for p in tmp_path.iterdir()) == ["lit%40.db"]


@pytest.mark.parametrize("existing", ["lit@.db", None])
def test_a_sqlite_path_that_decodes_to_an_existing_file_or_to_no_old_one_is_opened(
    tmp_path: Path, existing: str | None
) -> None:
    from modulith.config import _sqlalchemy_url

    (tmp_path / "lit%40.db").write_bytes(b"")
    if existing:
        (tmp_path / existing).write_bytes(b"")
    else:
        (tmp_path / "lit%40.db").unlink()

    parsed = _sqlalchemy_url(f"sqlite+aiosqlite:///{tmp_path}/lit%40.db")

    assert parsed.database == f"{tmp_path}/lit@.db"
