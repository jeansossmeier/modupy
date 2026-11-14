"""Regression tests for database broker and polling consumer defects."""

from __future__ import annotations

import asyncio

from sqlalchemy import select

from modulith.adapters.db_broker import DatabaseBroker, broker_schema


async def test_in_memory_broker_keeps_every_acknowledged_publish_beside_claims() -> None:
    broker = DatabaseBroker("sqlite+aiosqlite://")
    await broker.subscribe(["orders.placed"], "modulith-billing")
    acknowledged: set[str] = set()
    received: set[str] = set()
    claim_errors: list[Exception] = []
    publishing = True

    async def publisher(n: int) -> None:
        for i in range(50):
            body = f"{n}-{i}"
            await broker.publish("orders.placed", body.encode(), {"event_type": "x.Y"})
            acknowledged.add(body)
            await asyncio.sleep(0)

    async def consumer() -> None:
        while publishing:
            try:
                rows = await broker.claim_batch(
                    "modulith-billing",
                    batch_size=20,
                    consumer_name="c1",
                    targets=["orders.placed"],
                    reclaim_stale_seconds=60,
                )
            except Exception as exc:
                claim_errors.append(exc)
                rows = []
            for row in rows:
                received.add(bytes(row["payload"]).decode())
                await broker.ack(row["id"], consumer_name="c1")
            await asyncio.sleep(0)

    consume = asyncio.create_task(consumer())
    try:
        await asyncio.gather(*(publisher(n) for n in range(4)))
    finally:
        publishing = False
        await consume
    _, _, message = broker_schema()
    async with broker.engine.connect() as conn:
        left = {bytes(p).decode() for (p,) in await conn.execute(select(message.c.payload))}
    await broker.close()

    assert len(acknowledged) == 200
    assert acknowledged - received - left == set()
    assert claim_errors == []
