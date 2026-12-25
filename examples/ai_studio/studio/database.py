import os

from modulith.builtin import outbox
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

URL = os.environ.get("MODULITH_OUTBOX_URL", "sqlite+aiosqlite:///studio.db")

engine = create_async_engine(URL, poolclass=NullPool if URL.startswith("sqlite") else None)
sessionmaker = async_sessionmaker(engine, expire_on_commit=False)


def transaction() -> outbox.transaction[AsyncSession]:
    """A session whose published events go to the outbox and commit with its writes."""
    return outbox.transaction(sessionmaker)
