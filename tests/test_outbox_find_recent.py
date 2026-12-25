"""``PostgresPublicationStore.find_recent``, the query behind ``modulith outbox log``.

The tests run on SQLite and, as integration tests, on Postgres and MySQL,
which each search a binary payload in their own way.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from modulith.adapters.postgres_outbox import Base, PostgresPublicationStore
from modulith.types import EventPublication

NOW = datetime.now(UTC).replace(microsecond=0)


@pytest.fixture(
    params=[
        "sqlite",
        pytest.param("postgres", marks=pytest.mark.integration),
        pytest.param("mysql", marks=pytest.mark.integration),
    ]
)
async def store(
    request: pytest.FixtureRequest, tmp_path: Path
) -> AsyncIterator[PostgresPublicationStore]:
    if request.param == "sqlite":
        url = f"sqlite+aiosqlite:///{tmp_path / 'log.db'}"
    else:
        url = str(request.getfixturevalue(f"{request.param}_url"))
    engine = create_async_engine(url, poolclass=NullPool)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
        await conn.run_sync(Base.metadata.create_all)
    bound = PostgresPublicationStore(engine)
    yield bound
    await bound.dispose()
    await engine.dispose()


async def _save(
    store: PostgresPublicationStore,
    order_id: str,
    *,
    ago: timedelta = timedelta(),
    event: str = "OrderPlaced",
    listener: str = "shop.payments.charge",
    payload: bytes | None = None,
    **fields: Any,
) -> EventPublication:
    publication = EventPublication(
        id=uuid4(),
        payload=payload or json.dumps({"order_id": order_id}).encode(),
        event_type=f"shop.contracts.events.{event}",
        listener=listener,
        published_at=NOW - ago,
        **fields,
    )
    await store.save(publication)
    return publication


async def _found(store: PostgresPublicationStore, text: str | None, **options: Any) -> list[str]:
    """The order ids of the publications found, in the order they come."""
    found = await store.find_recent(NOW - timedelta(hours=1), text=text, **options)
    return [json.loads(publication.payload)["order_id"] for publication in found]


async def test_it_returns_the_newest_ones_oldest_first(store: PostgresPublicationStore) -> None:
    for minutes in (3, 90, 1, 2):
        await _save(store, f"o-{minutes}", ago=timedelta(minutes=minutes))

    assert await _found(store, None) == ["o-3", "o-2", "o-1"]
    assert await _found(store, None, limit=2) == ["o-2", "o-1"]


async def test_it_searches_payload_event_listener_and_id(store: PostgresPublicationStore) -> None:
    placed = await _save(store, "o-1", ago=timedelta(minutes=2))
    await _save(store, "o-2", ago=timedelta(minutes=1), event="OrderCancelled")
    await _save(store, "o-3", listener="shop.email.confirm")

    assert await _found(store, "o-1") == ["o-1"]
    assert await _found(store, "OrderCancelled") == ["o-2"]
    assert await _found(store, "email") == ["o-3"]
    assert await _found(store, str(placed.id)) == ["o-1"]
    assert await _found(store, "o-4") == []


async def test_a_wildcard_in_the_text_stands_for_itself(store: PostgresPublicationStore) -> None:
    await _save(store, "o-1")
    await _save(store, "100%")

    assert await _found(store, "%") == ["100%"]
    assert await _found(store, "o_1") == []


@pytest.mark.parametrize("ensure_ascii", [True, False])
@pytest.mark.parametrize("order_id", ["Zoë", 'say "hi"', "a\\b"])
async def test_it_finds_text_that_json_stores_escaped(
    store: PostgresPublicationStore, order_id: str, ensure_ascii: bool
) -> None:
    payload = json.dumps({"order_id": order_id}, ensure_ascii=ensure_ascii).encode()
    await _save(store, order_id, payload=payload)

    assert await _found(store, order_id) == [order_id]


async def test_it_covers_the_archive_and_payloads_that_are_not_text(
    store: PostgresPublicationStore,
) -> None:
    archived = await _save(store, "o-1", ago=timedelta(minutes=1), payload=b"\x00\xffo-1\x00")
    await store.archive(archived.id)
    dead = await _save(store, "o-1", attempt_count=10, last_error="KeyError: 'zone'")

    first, second = await store.find_recent(NOW - timedelta(hours=1), text="o-1")

    assert (first.id, first.payload) == (archived.id, archived.payload)
    assert first.completed_at is not None
    assert not first.is_dead_lettered
    assert (second.id, second.is_dead_lettered) == (dead.id, True)
