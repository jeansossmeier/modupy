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
    assert message.startswith("the database broker url "), message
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


@pytest.mark.parametrize(
    ("old", "path", "fix"),
    [
        # SQLite decodes a URI's path once more: on 2.0, 0.13.2 opened p%40.db.
        ("p%40.db", "file:{}/p%2540.db?mode=rwc&uri=true", 'write each "%" in the path as "%25"'),
        ("q?x.db", "file:{}/q%3Fx.db?mode=rwc&uri=1", 'write each "%" in the path as "%25"'),
        # SQLAlchemy reads uri as a boolean: false is not URI mode.
        ("u%40.db", "{}/u%40.db?uri=false", 'write a literal "%" as "%25"'),
        # SQLite opens a name that does not start with "file:" as written, URI mode or not.
        ("n%40.db", "{}/n%40.db?uri=true", 'write a literal "%" as "%25"'),
    ],
)
def test_a_sqlite_url_refuses_a_path_that_now_names_another_file_in_or_out_of_uri_mode(
    tmp_path: Path, old: str, path: str, fix: str
) -> None:
    from modulith.config import _sqlalchemy_url

    (tmp_path / old).write_bytes(b"")

    with pytest.raises(ConfigurationError) as excinfo:
        _sqlalchemy_url(f"sqlite+aiosqlite:///{path.format(tmp_path)}")

    assert f"{fix} to open that file" in str(excinfo.value)

    assert sorted(p.name for p in tmp_path.iterdir()) == [old]


@pytest.mark.parametrize("existing", [True, False])
def test_a_sqlite_uri_whose_decoded_file_exists_or_whose_old_one_does_not_is_opened(
    tmp_path: Path, existing: bool
) -> None:
    from modulith.config import _sqlalchemy_url

    if existing:
        (tmp_path / "p@.db").write_bytes(b"")
        (tmp_path / "p%40.db").write_bytes(b"")

    parsed = _sqlalchemy_url(f"sqlite+aiosqlite:///file:{tmp_path}/p%2540.db?mode=rwc&uri=true")

    assert parsed.database == f"file:{tmp_path}/p%40.db"


@pytest.mark.parametrize(
    ("old", "path", "fix"),
    [
        ("lit%40.db", "{}/lit%40.db", '; write a literal "%" as "%25"'),
        (
            "p%40.db",
            "file:{}/p%2540.db?mode=rwc&uri=true",
            ', and SQLite decodes a URI\'s path once more; write each "%" in the path as "%25"',
        ),
    ],
)
def test_a_sqlite_url_warns_once_when_the_file_it_named_before_exists_beside_the_one_it_opens(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, old: str, path: str, fix: str
) -> None:
    """With both files on disk the decoded one opened without a word, and the
    URL printed after it reads like the other file's name."""
    from modulith.config import _sqlalchemy_url

    new = old.replace("%40", "@")
    (tmp_path / old).write_bytes(b"")
    (tmp_path / new).write_bytes(b"")

    with caplog.at_level("WARNING", logger="modulith.config"):
        for _ in range(2):
            _sqlalchemy_url(f"sqlite+aiosqlite:///{path.format(tmp_path)}")

    assert [r.getMessage() for r in caplog.records] == [
        f"the SQLite URL opens {tmp_path / new}, and {tmp_path / old} exists too: "
        '"%" in a SQLite URL starts a percent-encoded character, as SQLAlchemy 2.1 reads '
        f"it{fix} to open that file instead"
    ]
    assert sorted(p.name for p in tmp_path.iterdir()) == sorted([old, new])


def test_checking_the_file_a_sqlite_url_opens_adds_no_warning(tmp_path: Path) -> None:
    """The engine warns once of a query argument SQLite ignores; the check must not warn again."""
    import warnings

    from modulith.config import _sqlalchemy_url

    with warnings.catch_warnings():
        warnings.simplefilter("error")
        parsed = _sqlalchemy_url(f"sqlite+aiosqlite:///{tmp_path}/a%40.db?x=1")

    assert parsed.database == f"{tmp_path}/a@.db"


def test_checking_the_file_a_sqlite_url_opens_lets_the_engine_warn_only_once(
    tmp_path: Path,
) -> None:
    """SQLAlchemy 2.1 warns of a query argument SQLite ignores once per place
    in its code. The check hid its own copy inside ``warnings.catch_warnings()``,
    which makes Python forget the warnings it has shown, so the engine's
    warning came back on every engine built after it."""
    import warnings

    from sqlalchemy import create_engine

    from modulith.config import _sqlalchemy_url

    shown = []
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("default")
        for _ in range(3):
            create_engine(_sqlalchemy_url(f"sqlite:///{tmp_path}/a%40.db?x=1")).dispose()
            shown.append(sum("are not accepted" in str(w.message) for w in caught))

    assert shown == shown[:1] * 3


@pytest.mark.parametrize(
    "path", ["{}/z%00x.db", "file:{}/z%00x.db?uri=true", "file:{}/z%00x.db?mode=rwc&uri=true"]
)
@pytest.mark.parametrize("old_exists", [True, False])
def test_a_sqlite_path_whose_percent_00_decodes_to_a_null_byte_is_refused_naming_the_fix(
    tmp_path: Path, path: str, old_exists: bool
) -> None:
    """Every SQLite driver refuses a file name holding a null byte. Engines
    failed at connect with "embedded null byte" and no fix named, or the file
    check's refusal printed the raw null byte inside the path."""
    from modulith.config import _sqlalchemy_url

    if old_exists:
        (tmp_path / "z%00x.db").write_bytes(b"")

    with pytest.raises(ConfigurationError) as excinfo:
        _sqlalchemy_url(f"sqlite+aiosqlite:///{path.format(tmp_path)}")

    message = str(excinfo.value)
    assert f'the SQLite path {path.format(tmp_path).split("?")[0]} holds "%00"' in message
    assert 'write a literal "%" as "%25"' in message
    assert "\0" not in message


def test_an_in_memory_sqlite_uri_is_not_checked_against_a_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from modulith.config import _sqlalchemy_url

    monkeypatch.chdir(tmp_path)
    (tmp_path / "m%40x").write_bytes(b"")

    parsed = _sqlalchemy_url("sqlite+aiosqlite:///file:m%2540x?mode=memory&cache=shared&uri=true")

    assert parsed.database == "file:m%40x"


def test_migrate_refuses_a_sqlite_uri_that_now_names_another_file(tmp_path: Path) -> None:
    from modulith.cli import app

    (tmp_path / "p%40.db").write_bytes(b"")
    url = f"sqlite:///file:{tmp_path}/p%2540.db?mode=rwc&uri=true"

    result = CliRunner().invoke(app, ["migrate", "--url", url])

    assert result.exit_code == 1, result.output
    assert 'write each "%" in the path as "%25"' in result.stderr
    assert len(result.stderr.splitlines()) == 1, result.stderr
    assert sorted(p.name for p in tmp_path.iterdir()) == ["p%40.db"]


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
