"""Connection URLs with a raw "@", "/", "?" or "#" in the password, against real servers.

SQLAlchemy ends a password at its first "@" and redis-py (urllib) ends the userinfo
at the first "/", "?" or "#"; what follows becomes the host, port or path, which
psycopg, PyMySQL and redis-py quote in their errors. modulith refuses such a URL
before any driver sees it, and the same password percent-encoded, or written raw
where the driver reads it whole, logs in.
"""

from __future__ import annotations

import os
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path
from urllib.parse import quote
from uuid import uuid4

import pytest

pytestmark = [pytest.mark.integration]

# Marks found in no host, port, database or message, so any of them in the
# output is part of a password.
_MARKS = ("SECa", "SECb", "54321")


@pytest.fixture
def project(tmp_path: Path) -> Path:
    (tmp_path / "pyproject.toml").write_text(
        '[project]\nname = "credapp"\n\n[tool.modulith]\npackage = "credapp"\n'
    )
    (tmp_path / "credapp").mkdir()
    (tmp_path / "credapp" / "__init__.py").write_text("")
    return tmp_path


def _modulith(project: Path, *args: str, **env: str) -> subprocess.CompletedProcess[str]:
    base = {
        k: v for k, v in os.environ.items() if not k.startswith("MODULITH_") and k != "REDIS_URL"
    }
    return subprocess.run(
        [sys.executable, "-m", "modulith", *args],
        cwd=project,
        env={**base, **env},
        capture_output=True,
        text=True,
        timeout=120,
    )


def _assert_refused(result: subprocess.CompletedProcess[str], setting: str) -> None:
    assert result.returncode == 1, result.stdout + result.stderr
    assert result.stderr.startswith(f"error: {setting} cannot be read as written"), result.stderr
    assert len(result.stderr.splitlines()) == 1, result.stderr
    assert [m for m in _MARKS if m in result.stdout + result.stderr] == []


def _assert_ok(result: subprocess.CompletedProcess[str]) -> str:
    output = result.stdout + result.stderr
    assert result.returncode == 0, output
    assert [m for m in _MARKS if m in output] == []
    return output


@pytest.fixture
def postgres_account(postgres_url: str) -> Iterator[tuple[str, str, str]]:
    """A role named like Azure's ``user@server``, owning a database of its own:
    (role, ``host:port``, database)."""
    from sqlalchemy import create_engine, text
    from sqlalchemy.engine import make_url

    server = make_url(postgres_url)
    admin = create_engine(server.set(drivername="postgresql+psycopg"), isolation_level="AUTOCOMMIT")
    suffix = uuid4().hex[:12]
    role, database = f"modupy@cred_{suffix}", f"modupy_cred_{suffix}"
    try:
        with admin.connect() as conn:
            conn.execute(text(f"CREATE ROLE \"{role}\" LOGIN PASSWORD 'SECa@SECb/c?d#e f'"))
            conn.execute(text(f'CREATE DATABASE "{database}" OWNER "{role}"'))
        yield role, f"{server.host}:{server.port}", database
    finally:
        with admin.connect() as conn:
            conn.execute(
                text(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                    "WHERE datname = :database AND pid <> pg_backend_pid()"
                ),
                {"database": database},
            )
            conn.execute(text(f'DROP DATABASE IF EXISTS "{database}"'))
            conn.execute(text(f'DROP ROLE IF EXISTS "{role}"'))
        admin.dispose()


def test_postgres_refuses_a_raw_at_sign_in_the_password_and_logs_in_once_encoded(
    project: Path, postgres_url: str, postgres_account: tuple[str, str, str]
) -> None:
    from sqlalchemy import create_engine, text
    from sqlalchemy.engine import make_url

    role, server, database = postgres_account
    raw = f"{role}:SECa@SECb/c?d#e f@{server}/{database}"
    encoded = f"{role}:{quote('SECa@SECb/c?d#e f', safe='')}@{server}/{database}"
    outbox = {"MODULITH_OUTBOX": "postgres"}

    _assert_refused(_modulith(project, "migrate", "--url", f"postgresql+psycopg://{raw}"), "--url")
    _assert_refused(
        _modulith(
            project, "outbox", "status", **outbox, MODULITH_OUTBOX_URL=f"postgresql+asyncpg://{raw}"
        ),
        "outbox_url (env MODULITH_OUTBOX_URL)",
    )

    migrated = _assert_ok(_modulith(project, "migrate", "--url", f"postgresql+psycopg://{encoded}"))
    assert f"migrated postgresql+psycopg://***@{server}/{database} to head" in migrated
    _assert_ok(
        _modulith(
            project,
            "outbox",
            "status",
            **outbox,
            MODULITH_OUTBOX_URL=f"postgresql+asyncpg://{encoded}",
        )
    )

    # SQLAlchemy reads a raw "/", "?", "#" or space in a password, and an "@"
    # in a user name, whole. A "?" with an "=" after it is refused: without a
    # password, an option's value holding an "@" reads the same.
    admin = create_engine(
        make_url(postgres_url).set(drivername="postgresql+psycopg"), isolation_level="AUTOCOMMIT"
    )
    try:
        with admin.connect() as conn:
            conn.execute(text(f"ALTER ROLE \"{role}\" PASSWORD 'SECa/SECb?c#d e'"))
    finally:
        admin.dispose()
    raw_whole = f"postgresql+asyncpg://{role}:SECa/SECb?c#d e@{server}/{database}"
    _assert_ok(_modulith(project, "outbox", "status", **outbox, MODULITH_OUTBOX_URL=raw_whole))
    _assert_refused(
        _modulith(
            project,
            "outbox",
            "status",
            **outbox,
            MODULITH_OUTBOX_URL=raw_whole.replace("?c", "?c="),
        ),
        "outbox_url (env MODULITH_OUTBOX_URL)",
    )


@pytest.fixture
def mysql_account(mysql_url: str) -> Iterator[tuple[str, str, str]]:
    """An account with a raw "@" in its password: (user, ``host:port``, database)."""
    from sqlalchemy import create_engine, text
    from sqlalchemy.engine import make_url

    server = make_url(mysql_url)
    admin = create_engine(
        server.set(drivername=f"{server.get_backend_name()}+pymysql"), isolation_level="AUTOCOMMIT"
    )
    user = f"modupy_cred_{uuid4().hex[:12]}"
    try:
        with admin.connect() as conn:
            conn.execute(text(f"CREATE USER '{user}'@'%' IDENTIFIED BY 'SECa@SECb/c?d#e'"))
            conn.execute(text(f"GRANT ALL PRIVILEGES ON `{server.database}`.* TO '{user}'@'%'"))
        yield user, f"{server.host}:{server.port}", str(server.database)
    finally:
        with admin.connect() as conn:
            conn.execute(text(f"DROP USER IF EXISTS '{user}'@'%'"))
        admin.dispose()


def test_mysql_refuses_a_raw_at_sign_in_the_password_and_logs_in_once_encoded(
    project: Path, mysql_account: tuple[str, str, str]
) -> None:
    user, server, database = mysql_account
    raw = f"{user}:SECa@SECb/c?d#e@{server}/{database}"
    encoded = f"{user}:{quote('SECa@SECb/c?d#e', safe='')}@{server}/{database}"
    broker = {"MODULITH_TOPOLOGY": "processes", "MODULITH_BROKER": "database"}

    _assert_refused(_modulith(project, "migrate", "--url", f"mysql+pymysql://{raw}"), "--url")
    _assert_refused(
        _modulith(
            project,
            "broker",
            "dead-letter",
            **broker,
            MODULITH_BROKER_URL=f"mysql+aiomysql://{raw}",
        ),
        "MODULITH_BROKER_URL",
    )

    migrated = _assert_ok(_modulith(project, "migrate", "--url", f"mysql+pymysql://{encoded}"))
    assert f"migrated mysql+pymysql://***@{server}/{database} to head" in migrated
    listed = _assert_ok(
        _modulith(
            project,
            "broker",
            "dead-letter",
            **broker,
            MODULITH_BROKER_URL=f"mysql+aiomysql://{encoded}",
        )
    )
    assert "no dead-lettered messages" in listed


@pytest.fixture
def redis_account(redis_url: str) -> Iterator[tuple[str, str]]:
    """An ACL user on the shared server, whose default user stays as it was:
    (user, ``host:port``)."""
    import redis

    client = redis.Redis.from_url(redis_url)
    user = f"modupy_cred_{uuid4().hex[:12]}"
    try:
        yield user, redis_url.partition("://")[2].partition("/")[0]
    finally:
        client.execute_command("ACL", "DELUSER", user)
        client.close()


def _set_redis_password(redis_url: str, user: str, password: str) -> None:
    import redis

    client = redis.Redis.from_url(redis_url)
    try:
        client.execute_command(
            "ACL", "SETUSER", user, "on", "resetpass", f">{password}", "~*", "&*", "+@all"
        )
    finally:
        client.close()


def test_redis_refuses_a_raw_slash_in_the_password_and_logs_in_once_encoded(
    project: Path, redis_url: str, redis_account: tuple[str, str], redis_key_prefix: str
) -> None:
    user, server = redis_account
    broker = {
        "MODULITH_TOPOLOGY": "processes",
        "MODULITH_BROKER": "redis-streams",
        "MODULITH_BROKER_STREAM_PREFIX": redis_key_prefix,
    }

    _set_redis_password(redis_url, user, "54321/SECb")
    _assert_refused(
        _modulith(
            project,
            "broker",
            "dead-letter",
            **broker,
            REDIS_URL=f"redis://{user}:54321/SECb@{server}/0",
        ),
        "REDIS_URL",
    )
    encoded = f"redis://{user}:{quote('54321/SECb', safe='')}@{server}/0"
    listed = _assert_ok(_modulith(project, "broker", "dead-letter", **broker, REDIS_URL=encoded))
    assert "no dead-lettered messages" in listed

    # urllib ends a password at the last "@" before the host, so a raw "@" logs in.
    _set_redis_password(redis_url, user, "SECa@SECb")
    raw_whole = f"redis://{user}:SECa@SECb@{server}/0"
    _assert_ok(_modulith(project, "broker", "dead-letter", **broker, REDIS_URL=raw_whole))
