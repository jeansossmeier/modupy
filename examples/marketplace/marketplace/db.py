import os
from functools import cache

from modulith.builtin import outbox
from sqlalchemy import MetaData
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

metadata = MetaData()


@cache
def engine() -> AsyncEngine:
    return create_async_engine(os.environ["MODULITH_OUTBOX_URL"])


def transaction() -> outbox.transaction[AsyncSession]:
    return outbox.transaction(async_sessionmaker(engine(), expire_on_commit=False))
