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


def _is_sqlite() -> bool:
    """Whether this run targets SQLite (also true offline, in ``--sql`` mode)."""
    return op.get_context().dialect.name == "sqlite"


def upgrade() -> None:
    # SQLite's idx_pending holds every row, completed ones too (its partial
    # predicate applies on Postgres only), so the query that ends the
    # `outbox failing` and `outbox dead-letter` listings, for the rows whose
    # publish time the store cannot read, read the whole table. This partial
    # index holds only incomplete rows, by dead-letter flag and publish time,
    # which every listing and sweep query on incomplete rows can range over.
    # Postgres and MySQL/MariaDB have 0005's pending indexes instead. The
    # store's metadata declares it too, so a table create_all made has it.
    if _is_sqlite():
        op.create_index(
            _SQLITE_PENDING_INDEX,
            "event_publications",
            ["is_dead_lettered", "published_at"],
            sqlite_where=sa.text("completed_at IS NULL"),
            if_not_exists=True,
        )


def downgrade() -> None:
    if _is_sqlite():
        op.drop_index(_SQLITE_PENDING_INDEX, table_name="event_publications")
