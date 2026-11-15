"""index the pending outbox rows on SQLite

Revision ID: 0010_outbox_sqlite_pending
Revises: 0009_outbox_ts_microseconds
Create Date: 2026-11-15
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0010_outbox_sqlite_pending"
down_revision: str | None = "0009_outbox_ts_microseconds"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_SQLITE_PENDING_INDEX = "ix_event_publications_sqlite_pending"
_SQLITE_UNSET_INDEX = "ix_event_publications_sqlite_unset"

# The rows whose publish time the store reads as unset (``_readable`` in
# postgres_outbox.py), with the values inline as the store's query spells them.
_DIGITS = "[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9] [0-9][0-9]:[0-9][0-9]:[0-9][0-9]"
_UNSET_PUBLISHED = (
    "CASE WHEN (typeof(published_at) = 'text'"
    f" AND ((published_at GLOB '{_DIGITS}')"
    f" OR (published_at GLOB '{_DIGITS}.[0-9]*')"
    " AND length(published_at) <= 26"
    " AND NOT (substr(published_at, 21) GLOB '*[^0-9]*'))"
    " AND substr(published_at, 1, 4) != '0000'"
    " AND datetime(substr(published_at, 1, 19), '+0 days') = substr(published_at, 1, 19))"
    " THEN published_at END IS NULL"
)


def _is_sqlite() -> bool:
    """Whether this run targets SQLite (also true offline, in ``--sql`` mode)."""
    return op.get_context().dialect.name == "sqlite"


def upgrade() -> None:
    # SQLite's idx_pending holds every row, completed ones too (its partial
    # predicate applies on Postgres only), so the queries of the `outbox
    # failing` and `outbox dead-letter` listings read the whole table. The
    # first partial index holds only incomplete rows, by dead-letter flag and
    # publish time, which every listing and sweep query on incomplete rows can
    # range over. The second holds the few whose publish time the store cannot
    # read, which the query that ends each listing reads by id. Postgres and
    # MySQL/MariaDB have 0005's pending indexes instead. The store's metadata
    # declares both, so a table create_all made has them.
    if _is_sqlite():
        op.create_index(
            _SQLITE_PENDING_INDEX,
            "event_publications",
            ["is_dead_lettered", "published_at"],
            sqlite_where=sa.text("completed_at IS NULL"),
            if_not_exists=True,
        )
        op.create_index(
            _SQLITE_UNSET_INDEX,
            "event_publications",
            ["is_dead_lettered", "id"],
            sqlite_where=sa.text(f"completed_at IS NULL AND {_UNSET_PUBLISHED}"),
            if_not_exists=True,
        )


def downgrade() -> None:
    if _is_sqlite():
        op.drop_index(_SQLITE_UNSET_INDEX, table_name="event_publications")
        op.drop_index(_SQLITE_PENDING_INDEX, table_name="event_publications")
