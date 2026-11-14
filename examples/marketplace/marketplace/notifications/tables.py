from sqlalchemy import Column, String, Table

from marketplace.db import metadata

notification = Table(
    "notifications_notification",
    metadata,
    Column("order_id", String, primary_key=True),
    Column("kind", String, primary_key=True),
    Column("message", String, nullable=False),
)
