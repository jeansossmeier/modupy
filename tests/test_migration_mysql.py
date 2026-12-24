"""Run the production alembic migration against a real MySQL.

``test_migrations.py`` runs the migration on SQLite and ``test_migration_
postgres.py`` on Postgres. Neither dialect has MySQL's strict ``VARCHAR``
length requirement, so a regression there (an unbounded ``String`` column
sneaking back into ``0001_initial.py`` or ``0003_outbox_claim_leases.py``)
would ship green on both while failing to even ``CREATE TABLE`` on MySQL.
This file runs the exact production command — ``alembic upgrade head`` —
against a live MySQL 8 so that class of bug can never ship green again.

Also covers the specific contract ``0003_outbox_claim_leases.py`` exists to
guarantee: a deployment that already ran ``0001``/``0002`` (an "existing
deployment") converges onto the *identical* schema that a fresh
``base -> head`` install produces, once ``0003``'s ``ALTER COLUMN`` runs.
Both paths are compared column-by-column (type/nullable/default) rather than
just by name, per the drift-guard pattern used throughout this suite.

Provisioned by the shared ``mysql_url`` fixture (testcontainers MySQL or
``MODULITH_TEST_MYSQL_URL``); skipped without Docker.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from alembic import command
from alembic.autogenerate import compare_metadata
from alembic.config import Config
from alembic.migration import MigrationContext
from sqlalchemy import create_engine, inspect, text
from sqlalchemy.engine import make_url

import modulith.adapters as adapters_pkg

pytestmark = [pytest.mark.integration]

MIGRATIONS = Path(adapters_pkg.__file__).parent / "migrations"
_TABLES = ("event_publications", "event_publications_archive")
# Database-broker tables — listed here so the fixture drops them too, same
# reasoning as test_migration_postgres.py's _BROKER_TABLES.
_BROKER_TABLES = (
    "broker_retained_delivery",
    "broker_retained_message",
    "broker_message",
    "broker_subscription",
)


def _sync_url(async_url: str) -> str:
    """Alembic's command API is synchronous — swap the aiomysql driver for
    the sync pymysql driver against the same database."""
    return async_url.replace("+aiomysql", "+pymysql")


def _cfg(url: str) -> Config:
    cfg = Config()
    cfg.set_main_option("script_location", str(MIGRATIONS))
    cfg.set_main_option("sqlalchemy.url", url)
    return cfg


def _drop(engine) -> None:
    with engine.begin() as conn:
        # MySQL enforces FK/other constraints across drops within a session;
        # disabling checks for the cleanup avoids ordering the drops by hand.
        conn.execute(text("SET FOREIGN_KEY_CHECKS=0"))
        for tbl in (*_TABLES, *_BROKER_TABLES, "modulith_alembic_version", "alembic_version"):
            conn.execute(text(f"DROP TABLE IF EXISTS {tbl}"))
        conn.execute(text("SET FOREIGN_KEY_CHECKS=1"))


@pytest.fixture
def clean_mysql(mysql_url: str):
    """Yield a sync pymysql engine on a disposable database with no managed tables."""
    url = _sync_url(mysql_url)
    engine = create_engine(url)
    _drop(engine)
    try:
        yield url, engine
    finally:
        _drop(engine)
        engine.dispose()


def _snapshot(engine, tables: list[str]) -> dict[str, dict[str, tuple[str, bool, object]]]:
    insp = inspect(engine)
    return {
        table: {
            c["name"]: (str(c["type"]), c["nullable"], c["default"])
            for c in insp.get_columns(table)
        }
        for table in tables
    }


def test_mysql_migrations_use_disposable_database(clean_mysql) -> None:
    url, engine = clean_mysql
    database = make_url(url).database

    assert database is not None
    assert database.startswith("modupy_test_")
    with engine.connect() as conn:
        assert conn.execute(text("SELECT DATABASE()")).scalar_one().startswith("modupy_test_")


def test_alembic_upgrade_head_on_real_mysql(clean_mysql) -> None:
    """The real migration applies cleanly to MySQL and creates both outbox
    tables plus the pending-rows indexes — the exact command production runs."""
    url, engine = clean_mysql
    command.upgrade(_cfg(url), "head")

    insp = inspect(engine)
    tables = set(insp.get_table_names())
    assert _TABLES[0] in tables
    assert _TABLES[1] in tables
    indexes = {ix["name"] for ix in insp.get_indexes("event_publications")}
    assert "idx_pending" in indexes
    # 0005's MySQL half: MySQL cannot express the Postgres functional+partial
    # claim index, so the sweep gets a plain composite index on the pending
    # predicate instead. The Postgres-only name must not appear.
    assert "ix_event_publications_pending_scan" in indexes
    assert "ix_event_publications_claim_order" not in indexes
    assert "ix_event_publications_sqlite_pending" not in indexes
    archive_indexes = {ix["name"] for ix in insp.get_indexes("event_publications_archive")}
    assert "ix_event_publications_archive_completed_at" in archive_indexes


def test_autogenerate_proposes_no_sqlite_index_on_mysql(clean_mysql) -> None:
    """An application whose Alembic ``target_metadata`` includes the store's
    got both SQLite-only indexes proposed for MySQL: autogenerate ignores
    ``ddl_if``."""
    from modulith.adapters.postgres_outbox import Base

    _, engine = clean_mysql
    Base.metadata.create_all(engine)
    with engine.connect() as conn:
        assert compare_metadata(MigrationContext.configure(conn), Base.metadata) == []


def test_alembic_upgrade_head_creates_broker_schema_on_real_mysql(clean_mysql) -> None:
    """The full chain creates queue and retained-replay tables plus indexes
    on real MySQL."""
    url, engine = clean_mysql
    command.upgrade(_cfg(url), "head")

    insp = inspect(engine)
    tables = set(insp.get_table_names())
    assert "broker_subscription" in tables
    assert "broker_message" in tables
    assert "broker_retained_message" in tables
    assert "broker_retained_delivery" in tables


def test_dispatch_started_matches_broker_bootstrap_and_defaults_false_on_real_mysql(
    clean_mysql,
) -> None:
    """The migrated ``dispatch_started`` column has the type, nullability and
    server default the broker's own bootstrap creates, and a row inserted
    without it reads back as not started."""
    from modulith.adapters.db_broker import broker_schema

    url, engine = clean_mysql
    command.upgrade(_cfg(url), "head")
    migrated = _snapshot(engine, ["broker_message"])["broker_message"]
    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO broker_message (id, target, consumer_group, payload, "
                "available_at, created_at) VALUES ('m1', 't', 'g', x'00', NOW(6), NOW(6))"
            )
        )
        started = conn.execute(
            text("SELECT dispatch_started FROM broker_message WHERE id='m1'")
        ).scalar_one()
    _drop(engine)
    metadata, _, _ = broker_schema()
    metadata.create_all(engine)
    bootstrapped = _snapshot(engine, ["broker_message"])["broker_message"]

    assert migrated["dispatch_started"] == bootstrapped["dispatch_started"]
    assert migrated["dispatch_started"][1] is False
    assert not started


def test_alembic_downgrade_base_on_real_mysql(clean_mysql) -> None:
    """``downgrade base`` removes every table (both revisions) on real MySQL."""
    url, engine = clean_mysql
    cfg = _cfg(url)
    command.upgrade(cfg, "head")
    command.downgrade(cfg, "base")

    tables = set(inspect(engine).get_table_names())
    assert _TABLES[0] not in tables
    assert _TABLES[1] not in tables
    assert "broker_subscription" not in tables
    assert "broker_message" not in tables
    assert "broker_retained_message" not in tables
    assert "broker_retained_delivery" not in tables


def test_migration_columns_match_orm_on_real_mysql(clean_mysql) -> None:
    """The MySQL columns the migration creates match the ORM model exactly —
    guards against ORM/migration drift on this dialect specifically (the
    dialect where an unbounded ``String`` column fails outright)."""
    from modulith.adapters.postgres_outbox import (
        EventPublicationArchiveRow,
        EventPublicationRow,
    )

    url, engine = clean_mysql
    command.upgrade(_cfg(url), "head")

    insp = inspect(engine)
    for model in (EventPublicationRow, EventPublicationArchiveRow):
        migrated = {c["name"] for c in insp.get_columns(model.__tablename__)}
        orm = {c.name for c in model.__table__.columns}
        assert migrated == orm, f"{model.__tablename__}: migration {migrated} != ORM {orm}"


def test_upgrade_head_adopts_outbox_tables_made_by_create_all_on_real_mysql(clean_mysql) -> None:
    """0001 aborted the chain on tables ``Base.metadata.create_all`` made, and
    0003 and 0005 would re-add their lease columns and archive index. The
    adopted tables keep their rows and end with a fresh install's schema."""
    from modulith.adapters.postgres_outbox import Base

    url, engine = clean_mysql

    def schema() -> tuple[object, ...]:
        insp = inspect(engine)
        indexes = {table: {ix["name"] for ix in insp.get_indexes(table)} for table in _TABLES}
        return _snapshot(engine, list(_TABLES)), indexes

    Base.metadata.create_all(engine)
    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO event_publications (id, event_type, payload, listener, "
                "published_at, claim_owner, dispatch_started, trace_context) "
                "VALUES ('0123456789abcdef0123456789abcdef', 'a.B', x'00', 'l', NOW(6), "
                "'w1', true, 't')"
            )
        )

    command.upgrade(_cfg(url), "head")

    with engine.connect() as conn:
        version = conn.execute(text("SELECT version_num FROM modulith_alembic_version"))
        assert version.scalar_one() == "0010_outbox_sqlite_pending"
        kept = conn.execute(
            text("SELECT claim_owner, dispatch_started, trace_context FROM event_publications")
        ).one()
    assert tuple(kept) == ("w1", 1, "t")
    adopted = schema()
    _drop(engine)
    command.upgrade(_cfg(url), "head")
    assert adopted == schema()


def _legacy_alembic_version(engine, revision: str) -> None:
    """Record ``revision`` where releases before ``modulith_alembic_version`` did."""
    with engine.begin() as conn:
        conn.execute(text("DROP TABLE IF EXISTS modulith_alembic_version"))
        conn.execute(text("CREATE TABLE alembic_version (version_num VARCHAR(32) PRIMARY KEY)"))
        conn.execute(text("INSERT INTO alembic_version VALUES (:rev)"), {"rev": revision})


def _versions(engine, table: str) -> set[str]:
    with engine.connect() as conn:
        return set(conn.execute(text(f"SELECT version_num FROM {table}")).scalars())


def test_upgrade_leaves_a_business_0001_initial_beside_create_all_tables_on_real_mysql(
    clean_mysql,
) -> None:
    """Tables ``create_all`` made carry ``claim_owner``, which a modulith install
    before 0003 never has, so the ``0001_initial`` beside them is the application's."""
    from modulith.adapters.postgres_outbox import Base

    url, engine = clean_mysql
    Base.metadata.create_all(engine)
    _legacy_alembic_version(engine, "0001_initial")

    command.upgrade(_cfg(url), "head")

    assert _versions(engine, "alembic_version") == {"0001_initial"}
    assert _versions(engine, "modulith_alembic_version") == {"0010_outbox_sqlite_pending"}


@pytest.mark.parametrize(
    "revision", ["0001_initial", "0002_broker_message", "0003_outbox_claim_leases"]
)
def test_upgrade_moves_a_legacy_revision_on_real_mysql(clean_mysql, revision: str) -> None:
    url, engine = clean_mysql
    command.upgrade(_cfg(url), revision)
    _legacy_alembic_version(engine, revision)

    command.upgrade(_cfg(url), "head")

    assert "alembic_version" not in inspect(engine).get_table_names()
    assert _versions(engine, "modulith_alembic_version") == {"0010_outbox_sqlite_pending"}


def test_upgrade_moves_a_legacy_0002_whose_0003_stopped_halfway_on_real_mysql(
    clean_mysql,
) -> None:
    """MySQL commits each ALTER, so an interrupted 0003 can leave claim_owner
    beside 0002_broker_message, which then stayed in alembic_version for good."""
    url, engine = clean_mysql
    command.upgrade(_cfg(url), "0002_broker_message")
    _legacy_alembic_version(engine, "0002_broker_message")
    with engine.begin() as conn:
        conn.execute(text("ALTER TABLE event_publications ADD COLUMN claim_owner VARCHAR(255)"))

    command.upgrade(_cfg(url), "head")

    assert "alembic_version" not in inspect(engine).get_table_names()
    assert _versions(engine, "modulith_alembic_version") == {"0010_outbox_sqlite_pending"}


def test_upgrade_from_0002_matches_upgrade_from_base_on_real_mysql(clean_mysql) -> None:
    """0003_outbox_claim_leases.py exists to converge an "existing deployment"
    (one that already ran 0001/0002) onto the identical schema a fresh
    install gets. Stopping at 0002 and then upgrading to head must produce
    column-for-column (type/nullable/default) the same outbox tables as
    upgrading straight from base to head — the exact contract this
    migration's docstring and ``_TEXT_COLUMNS`` comment describe."""
    url, engine = clean_mysql
    cfg = _cfg(url)

    command.upgrade(cfg, "0002_broker_message")
    command.upgrade(cfg, "head")
    from_0002 = _snapshot(engine, list(_TABLES))
    _drop(engine)

    command.upgrade(cfg, "head")
    from_base = _snapshot(engine, list(_TABLES))

    assert from_0002 == from_base, (
        "upgrading from 0002 must land on the identical schema as upgrading "
        f"from base: {from_0002} != {from_base}"
    )


_MICROSECOND_STAMP = "2026-01-01 12:00:00.600000"
_TIMESTAMP_COLUMNS = {
    "event_publications": ("published_at", "completed_at", "last_attempt_at", "claim_until"),
    "event_publications_archive": ("published_at", "completed_at", "last_attempt_at"),
}


def _fsp(engine, table: str, column: str) -> int | None:
    reflected = {c["name"]: c["type"] for c in inspect(engine).get_columns(table)}
    return getattr(reflected[column], "fsp", None)


def _round_trip_microseconds(engine) -> dict[str, int]:
    """Write ``_MICROSECOND_STAMP`` into every outbox timestamp column and read it back."""
    read_back = {}
    with engine.begin() as conn:
        for table, columns in _TIMESTAMP_COLUMNS.items():
            conn.execute(text(f"DELETE FROM {table}"))
            assignments = ", ".join(f"{column} = :ts" for column in columns[1:])
            conn.execute(
                text(
                    f"INSERT INTO {table} (id, event_type, payload, listener, published_at) "
                    "VALUES ('00000000000000000000000000000001', 'e', x'00', 'l', :ts)"
                ),
                {"ts": _MICROSECOND_STAMP},
            )
            conn.execute(text(f"UPDATE {table} SET {assignments}"), {"ts": _MICROSECOND_STAMP})
            row = conn.execute(text(f"SELECT {', '.join(columns)} FROM {table}")).one()
            read_back.update({f"{table}.{c}": row[i].microsecond for i, c in enumerate(columns)})
    return read_back


def test_outbox_timestamps_keep_microseconds_after_migrate_on_real_mysql(clean_mysql) -> None:
    """A stamp written with microseconds reads back with them: a bare DATETIME
    would round 12:00:00.600000 up to 12:00:01."""
    url, engine = clean_mysql
    command.upgrade(_cfg(url), "head")

    assert set(_round_trip_microseconds(engine).values()) == {600000}


def test_upgrade_from_0008_widens_existing_outbox_timestamps_on_real_mysql(clean_mysql) -> None:
    """An install migrated before the widening gets it from ``modulith migrate``."""
    url, engine = clean_mysql
    cfg = _cfg(url)
    command.upgrade(cfg, "0008_outbox_trace_context")
    assert {
        _fsp(engine, table, column)
        for table, columns in _TIMESTAMP_COLUMNS.items()
        for column in columns
    } <= {None, 0}

    command.upgrade(cfg, "head")

    assert {
        _fsp(engine, table, column)
        for table, columns in _TIMESTAMP_COLUMNS.items()
        for column in columns
    } == {6}


def test_downgrade_restores_whole_second_outbox_timestamps_on_real_mysql(clean_mysql) -> None:
    url, engine = clean_mysql
    cfg = _cfg(url)
    command.upgrade(cfg, "head")

    command.downgrade(cfg, "0008_outbox_trace_context")

    with engine.connect() as conn:
        assert conn.execute(
            text("SELECT version_num FROM modulith_alembic_version")
        ).scalar_one() == ("0008_outbox_trace_context")
    assert {
        _fsp(engine, table, column)
        for table, columns in _TIMESTAMP_COLUMNS.items()
        for column in columns
    } <= {None, 0}
