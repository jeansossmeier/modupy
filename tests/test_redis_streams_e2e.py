"""End-to-end Redis Streams broker + consumer behaviour against real Redis.

The unit suite drives the broker and consumer against hand-rolled fakes
(``FakeRedis``/``StatefulFakeRedis``/``FakeConsumerBroker``). Those pin the
exact commands issued, but only a real Redis exercises the semantics the design
leans on: consumer-group ``XREADGROUP >`` delivery, ``XAUTOCLAIM`` reclaim of a
crashed consumer's pending entries, dead-letter routing of poison messages,
backlog delivery for a group created at id ``0``, exactly-once-per-group load
balancing, per-module group fan-out, and ``MAXLEN`` trimming.

Provisioned by the shared ``redis_url``/``redis_client`` fixtures (testcontainers
Redis or ``MODULITH_TEST_REDIS_URL``); skipped without Docker.
"""

from __future__ import annotations

import asyncio
import contextlib
import gc
import logging
import os
import signal
import sys
import tempfile
import threading
import time
import types
import warnings
from collections.abc import Coroutine, Iterator
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlsplit

import pytest

from modulith import event
from modulith._consumer import _MAX_DELIVERY_ATTEMPTS, BrokerConsumer
from modulith.adapters import redis_broker
from modulith.adapters._dead_letter import DeadLetterRetryRefused
from modulith.adapters.redis_broker import RedisStreamsBroker
from modulith.event_bus import InMemoryEventBus
from modulith.serializers import JsonEventSerializer

pytestmark = [pytest.mark.integration]


@event
@dataclass(frozen=True)
class StreamEvent:
    value: int


_TARGET = f"{StreamEvent.__module__}.{StreamEvent.__qualname__}"


def _stream(redis_key_prefix: str) -> str:
    return f"{redis_key_prefix}.{_TARGET}"


def _dlq(redis_key_prefix: str) -> str:
    return f"{_stream(redis_key_prefix)}.dead"


async def _until(predicate, *, timeout: float = 8.0, interval: float = 0.02) -> None:
    """Poll a sync predicate (reads a local list) until true or timeout."""
    loop = asyncio.get_event_loop()
    end = loop.time() + timeout
    while loop.time() < end:
        if predicate():
            return
        await asyncio.sleep(interval)
    if not predicate():
        raise AssertionError("condition not met within timeout")


async def _until_async(coro_predicate, *, timeout: float = 10.0, interval: float = 0.05) -> None:
    """Poll an async predicate (queries Redis) until true or timeout."""
    loop = asyncio.get_event_loop()
    end = loop.time() + timeout
    while loop.time() < end:
        if await coro_predicate():
            return
        await asyncio.sleep(interval)
    if not await coro_predicate():
        raise AssertionError("condition not met within timeout")


def _broker(redis_url: str, redis_key_prefix: str, **kwargs) -> RedisStreamsBroker:
    return RedisStreamsBroker(
        url=redis_url, stream_prefix=redis_key_prefix, consumer_group="default", **kwargs
    )


def _consumer(
    broker, group: str, name: str, sink: list[int], *, reclaim_min_idle_ms: int = 0
) -> BrokerConsumer:
    bus = InMemoryEventBus()

    async def handler(evt: StreamEvent) -> None:
        sink.append(evt.value)

    bus.register(StreamEvent, handler)
    return BrokerConsumer(
        broker=broker,
        bus=bus,
        serializer=JsonEventSerializer(),
        consumer_name=name,
        group=group,
        targets=[_TARGET],
        poll_block_ms=50,
        reclaim_min_idle_ms=reclaim_min_idle_ms,
    )


async def _publish(broker, value: int) -> None:
    payload = JsonEventSerializer().serialize(StreamEvent(value=value))
    await broker.publish(_TARGET, payload, {"event_type": _TARGET})


# ---------------------------------------------------------------------------
# Event loops and processes: a connection works only on the loop that opened it
# ---------------------------------------------------------------------------


@pytest.fixture
def redis_sync_client(redis_url: str, redis_key_prefix: str):
    """A blocking client for tests that start event loops of their own."""
    import redis

    client = redis.Redis.from_url(redis_url)
    try:
        yield client
    finally:
        keys = list(client.scan_iter(match=f"{redis_key_prefix}*"))
        if keys:
            client.delete(*keys)
        client.close()


@contextlib.contextmanager
def _loop_in_a_thread() -> Iterator[asyncio.AbstractEventLoop]:
    """A second running loop, such as the one ``publish_sync()`` uses."""
    loop = asyncio.new_event_loop()
    thread = threading.Thread(target=loop.run_forever, daemon=True)
    thread.start()
    try:
        yield loop
    finally:
        loop.call_soon_threadsafe(loop.stop)
        thread.join(10)
        loop.close()


@contextlib.contextmanager
def _no_resource_warning() -> Iterator[None]:
    gc.collect()  # flush cyclic garbage from earlier tests before recording
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", ResourceWarning)
        yield
        gc.collect()
    assert [str(w.message) for w in caught if w.category is ResourceWarning] == []


def _named(redis_url: str, name: str) -> str:
    """The URL of connections that ``_connections`` tells from every other one."""
    return f"{redis_url}?client_name={name}"


def _connections(client: Any, name: str) -> list[str]:
    """The ids of the connections Redis holds open under ``name``."""
    return [row["id"] for row in client.client_list() if row["name"] == name]


def _until_connections(client: Any, name: str, count: int) -> None:
    """Redis sees a closed connection a moment after the client closed it."""
    deadline = time.monotonic() + 10.0
    while len(_connections(client, name)) != count and time.monotonic() < deadline:
        time.sleep(0.02)
    assert len(_connections(client, name)) == count


async def test_two_event_loops_publish_and_consume_through_one_broker(
    redis_url, redis_client, redis_key_prefix
) -> None:
    """A worker consumes on the app's loop while ``publish_sync()`` in a plain
    ``def`` route publishes on another. Idle connections were handed to
    whichever loop asked first."""
    broker = _broker(redis_url, redis_key_prefix)
    received: list[int] = []
    consumer = _consumer(broker, "modulith-mod", "c:1", received, reclaim_min_idle_ms=60_000)
    try:
        await consumer.start()
        with _loop_in_a_thread() as other:
            for start in range(0, 100, 10):
                there = [
                    asyncio.wrap_future(
                        asyncio.run_coroutine_threadsafe(_publish(broker, n), other)
                    )
                    for n in range(start, start + 5)
                ]
                here = [_publish(broker, n) for n in range(start + 5, start + 10)]
                await asyncio.gather(*there, *here)
            await _until(lambda: len(received) >= 100, timeout=30.0)
            await consumer.stop()
            await broker.close()
        assert sorted(received) == list(range(100))
        pending = await redis_client.xpending(_stream(redis_key_prefix), "modulith-mod")
        assert pending["pending"] == 0
    finally:
        await consumer.stop()
        await broker.close()


def test_a_loop_that_ended_leaves_no_connection_behind(
    redis_url, redis_sync_client, redis_key_prefix
) -> None:
    """Each ``asyncio.run()`` of a script is a new loop."""
    with _no_resource_warning():
        broker = _broker(_named(redis_url, redis_key_prefix), redis_key_prefix)
        for number in range(10):
            asyncio.run(_publish(broker, number))
        _until_connections(redis_sync_client, redis_key_prefix, 1)
        asyncio.run(broker.close())
        _until_connections(redis_sync_client, redis_key_prefix, 0)
    assert redis_sync_client.xlen(_stream(redis_key_prefix)) == 10


@pytest.mark.parametrize("state", ["running", "stopped", "closed"])
def test_close_ends_the_connections_of_every_loop(
    redis_url, redis_sync_client, redis_key_prefix, state: str
) -> None:
    broker = _broker(_named(redis_url, redis_key_prefix), redis_key_prefix)
    with _no_resource_warning(), _loop_in_a_thread() as running:
        other = running if state == "running" else asyncio.new_event_loop()
        if state == "running":
            asyncio.run_coroutine_threadsafe(_publish(broker, 1), other).result(30)
        else:
            other.run_until_complete(_publish(broker, 1))
        if state == "closed":
            other.close()

        async def publish_and_close() -> None:
            await _publish(broker, 2)
            await broker.close()

        asyncio.run(publish_and_close())
        _until_connections(redis_sync_client, redis_key_prefix, 0)
        if state == "stopped":
            other.close()
    assert redis_sync_client.xlen(_stream(redis_key_prefix)) == 2


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs os.fork")
@pytest.mark.parametrize("running", [False, True], ids=["stopped", "running"])
def test_a_forked_child_leaves_its_parents_connection_alone(
    redis_url, redis_sync_client, redis_key_prefix, running: bool
) -> None:
    broker = _broker(_named(redis_url, redis_key_prefix), redis_key_prefix)

    async def in_the_child() -> None:
        await _publish(broker, 2)
        await broker.close()

    with contextlib.ExitStack() as stack:
        if running:
            loop = stack.enter_context(_loop_in_a_thread())
        else:
            loop = asyncio.new_event_loop()
            stack.callback(loop.close)

        def on_loop(coro: Coroutine[Any, Any, None]) -> None:
            if running:
                asyncio.run_coroutine_threadsafe(coro, loop).result(30)
            else:
                loop.run_until_complete(asyncio.wait_for(coro, 30))

        on_loop(_publish(broker, 1))
        before = _connections(redis_sync_client, redis_key_prefix)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)  # fork with threads
            pid = os.fork()
        if pid == 0:
            code = 1
            try:
                signal.signal(signal.SIGALRM, signal.SIG_DFL)
                signal.alarm(60)
                asyncio.run(in_the_child())
                gc.collect()  # what the child dropped of the parent's is freed now
                code = 0
            finally:
                os._exit(code)
        _, status = os.waitpid(pid, 0)
        assert os.waitstatus_to_exitcode(status) == 0
        _until_connections(redis_sync_client, redis_key_prefix, 1)
        on_loop(_publish(broker, 3))
        assert _connections(redis_sync_client, redis_key_prefix) == before
        on_loop(broker.close())
    assert redis_sync_client.xlen(_stream(redis_key_prefix)) == 3


@pytest.mark.skipif(sys.platform == "win32", reason="needs Unix sockets")
async def test_a_unix_socket_url_reaches_redis(redis_url, redis_client, redis_key_prefix) -> None:
    address = urlsplit(redis_url)

    async def pipe(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        with contextlib.suppress(ConnectionError):
            while data := await reader.read(65536):
                writer.write(data)
        writer.close()

    async def forward(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        upstream = await asyncio.open_connection(address.hostname, address.port or 6379)
        await asyncio.gather(pipe(reader, upstream[1]), pipe(upstream[0], writer))

    # A socket path may have about 100 characters, fewer than pytest's tmp_path.
    with tempfile.TemporaryDirectory() as directory:
        path = f"{directory}/redis.sock"
        async with await asyncio.start_unix_server(forward, path):
            broker = _broker(f"unix://{path}", redis_key_prefix)
            await _publish(broker, 1)
            await broker.close()
    assert await redis_client.xlen(_stream(redis_key_prefix)) == 1


# ---------------------------------------------------------------------------
# Consumer-first delivery: the running loop picks up a later publish
# ---------------------------------------------------------------------------


async def test_running_consumer_receives_event_published_after_start(
    redis_url, redis_client, redis_key_prefix
) -> None:
    """The canonical cross-process path: the consumer loop is already running
    (group created, blocking read active) when the producer publishes."""
    broker = _broker(redis_url, redis_key_prefix)
    received: list[int] = []
    consumer = _consumer(broker, group="modulith-mod", name="c:1", sink=received)
    try:
        await consumer.start()
        await _publish(broker, 42)
        await _until(lambda: received == [42])
    finally:
        await consumer.stop()
        await broker.close()


async def test_an_idle_stream_does_not_throttle_a_busy_one_on_real_redis(
    redis_url, redis_client, redis_key_prefix
) -> None:
    """A round waits for every stream's read, so an idle stream's 1 s block
    held a busy stream to ten entries a second: 200 took 20 s."""
    broker = _broker(redis_url, redis_key_prefix)
    received: list[int] = []
    bus = InMemoryEventBus()

    async def handler(evt: StreamEvent) -> None:
        received.append(evt.value)

    bus.register(StreamEvent, handler)
    consumer = BrokerConsumer(
        broker=broker,
        bus=bus,
        serializer=JsonEventSerializer(),
        consumer_name="c:1",
        group="modulith-mod",
        targets=[_TARGET, "idle.Event"],
        poll_block_ms=1000,
    )
    try:
        await consumer.start()
        for value in range(200):
            await _publish(broker, value)
        await _until(lambda: len(received) == 200, timeout=8.0)
    finally:
        await consumer.stop()
        await broker.close()
    # Several listeners run at once, so the events arrive in no fixed order.
    assert sorted(received) == list(range(200))


async def test_an_event_beside_an_idle_stream_does_not_wait_out_its_block(
    redis_url, redis_client, redis_key_prefix
) -> None:
    """Each stream had its own blocking read and a round dispatched once all of
    them returned, so an event published mid-block waited for the idle
    stream's block to run out: here about 1.5 s of the 2 s block."""
    broker = _broker(redis_url, redis_key_prefix)
    loop = asyncio.get_running_loop()
    received_at: list[float] = []
    bus = InMemoryEventBus()

    async def handler(evt: StreamEvent) -> None:
        received_at.append(loop.time())

    bus.register(StreamEvent, handler)
    consumer = BrokerConsumer(
        broker=broker,
        bus=bus,
        serializer=JsonEventSerializer(),
        consumer_name="c:1",
        group="modulith-mod",
        targets=[_TARGET, "idle.Event"],
        poll_block_ms=2000,
    )
    try:
        await consumer.start()
        await asyncio.sleep(0.5)
        published_at = loop.time()
        await _publish(broker, 1)
        await _until(lambda: received_at, timeout=4.0)
    finally:
        await consumer.stop()
        await broker.close()
    assert received_at[0] - published_at < 0.5


async def test_a_stream_that_lost_its_group_does_not_stall_the_others_for_good(
    redis_url, redis_client, redis_key_prefix
) -> None:
    """One stream's reads answer NOGROUP until the consumer re-creates its
    group, while the other stream delivers."""
    broker = _broker(redis_url, redis_key_prefix)
    received: list[int] = []
    consumer = BrokerConsumer(
        broker=broker,
        bus=InMemoryEventBus(),
        serializer=JsonEventSerializer(),
        consumer_name="c:1",
        group="modulith-mod",
        targets=[_TARGET, "other.Event"],
        poll_block_ms=50,
    )

    async def handler(evt: StreamEvent) -> None:
        received.append(evt.value)

    consumer._bus.register(StreamEvent, handler)
    try:
        await consumer.start()
        await redis_client.delete(f"{redis_key_prefix}.other.Event")
        await asyncio.sleep(0.2)
        await _publish(broker, 3)
        await _until(lambda: received == [3])
        groups = await redis_client.xinfo_groups(f"{redis_key_prefix}.other.Event")
    finally:
        await consumer.stop()
        await broker.close()
    assert [group["name"] for group in groups] == [b"modulith-mod"]


async def test_a_subscribed_key_that_is_no_stream_stops_only_its_own_delivery(
    redis_url, redis_client, redis_key_prefix
) -> None:
    """A subscribed key replaced by a string fails every read of it with
    WRONGTYPE; the other stream delivers."""
    broker = _broker(redis_url, redis_key_prefix)
    received: list[int] = []
    consumer = BrokerConsumer(
        broker=broker,
        bus=InMemoryEventBus(),
        serializer=JsonEventSerializer(),
        consumer_name="c:1",
        group="modulith-mod",
        targets=[_TARGET, "other.Event"],
        poll_block_ms=50,
    )

    async def handler(evt: StreamEvent) -> None:
        received.append(evt.value)

    consumer._bus.register(StreamEvent, handler)
    try:
        await consumer.start()
        await redis_client.delete(f"{redis_key_prefix}.other.Event")
        await redis_client.set(f"{redis_key_prefix}.other.Event", "not a stream")
        for value in range(3):
            await _publish(broker, value)
        await _until(lambda: sorted(received) == [0, 1, 2])
        # A read between the delete and the set reports the lost group first.
        await _until(lambda: "WRONGTYPE" in (consumer.health().detail or ""))
        health = consumer.health()
    finally:
        await consumer.stop()
        await broker.close()
    assert health.status == "degraded"
    assert _TARGET not in (health.detail or "")


async def test_a_claim_a_read_only_redis_refuses_backs_off_and_logs_one_traceback(
    redis_url, redis_client, redis_key_prefix, caplog, monkeypatch
) -> None:
    """After a failover left the worker on the demoted master, now a read-only
    replica, XPENDING still listed an entry a dead worker left idle and its
    claim failed. The listing reset the failure count, so every 0.05 s the
    claim was retried and logged a traceback: 112 in 6 s."""
    if os.environ.get("MODULITH_TEST_REDIS_URL"):
        pytest.skip("makes the whole server a replica: runs on a throwaway container only")
    broker = _broker(redis_url, redis_key_prefix)
    received: list[int] = []
    # Idle for 2 s, the entry cannot be claimed before Redis turns read-only
    # unless the test stalls that long.
    consumer = _consumer(
        broker, group="modulith-mod", name="c:1", sink=received, reclaim_min_idle_ms=2000
    )
    claimed_at: list[float] = []
    claim_pending = broker.claim_pending

    async def timed_claim(*args, **kwargs):
        claimed_at.append(time.monotonic())
        return await claim_pending(*args, **kwargs)

    monkeypatch.setattr(broker, "claim_pending", timed_claim)
    caplog.set_level(logging.INFO, logger="modulith")

    def recovered() -> list[tuple[int, str]]:
        return [
            (r.levelno, r.getMessage())
            for r in caplog.records
            if r.getMessage().startswith("the broker answers again after")
        ]

    try:
        await broker.ensure_group(_TARGET, "modulith-mod")
        await _publish(broker, 1)
        await broker.read(_TARGET, consumer="dead:1", group="modulith-mod", block_ms=1)
        await consumer.start()
        await redis_client.execute_command("REPLICAOF", "127.0.0.1", "9")
        try:
            # The read's backoff and reconnects set when claims start: wait for
            # the fourth, once three have failed.
            await _until(lambda: len(claimed_at) >= 4, timeout=30.0)
            errors = [
                (r.name, r.getMessage(), r.exc_info is not None)
                for r in caplog.records
                if r.levelno >= logging.ERROR and r.name.startswith("modulith")
            ]
        finally:
            await redis_client.execute_command("REPLICAOF", "NO", "ONE")
        # Logged once the claimed entry's listener ran and the reclaim finished.
        with contextlib.suppress(AssertionError):
            await _until(lambda: recovered() != [], timeout=15.0)
    finally:
        await consumer.stop()
        await broker.close()

    # Reads fail too: one outage, whichever call met it first, is one traceback.
    assert [traceback for _logger, _message, traceback in errors] == [True], errors
    # The third failure in a row backs off 0.2 s; at a steady 0.05 s the backoff never grew.
    assert claimed_at[3] - claimed_at[2] >= 0.15, claimed_at
    assert received == [1]
    assert [level for level, _message in recovered()] == [logging.WARNING]


async def test_running_consumer_receives_events_over_resp3(
    redis_url, redis_client, redis_key_prefix
) -> None:
    """``protocol=3`` in the URL makes redis-py answer XREADGROUP with a map.
    The read must still deliver: the reclaim (60 s idle here) is not a path."""
    separator = "&" if "?" in redis_url else "?"
    broker = _broker(f"{redis_url}{separator}protocol=3", redis_key_prefix)
    received: list[int] = []
    consumer = _consumer(
        broker, group="modulith-mod", name="c:1", sink=received, reclaim_min_idle_ms=60_000
    )
    try:
        await consumer.start()
        await _publish(broker, 42)
        await _publish(broker, 43)
        await _until(lambda: received == [42, 43])
        assert consumer.health().status == "ready"
    finally:
        await consumer.stop()
        await broker.close()


async def test_subscriber_groups_names_every_group_of_each_target(
    redis_url, redis_client, redis_key_prefix
) -> None:
    broker = _broker(redis_url, redis_key_prefix)
    try:
        await broker.ensure_group("t.Shared", "modulith-orders")
        await broker.ensure_group("t.Shared", "warehouse")
        await broker.ensure_group("t.Unasked", "warehouse")
        await broker.publish("t.Sent", b"{}")  # a stream no group reads

        assert await broker.subscriber_groups(["t.Shared", "t.Sent", "t.Nobody"]) == {
            "t.Shared": {"modulith-orders", "warehouse"}
        }
    finally:
        await broker.close()


# ---------------------------------------------------------------------------
# Backlog: a message published before the group exists is still delivered
# ---------------------------------------------------------------------------


async def test_message_published_before_group_is_delivered(
    redis_url, redis_client, redis_key_prefix
) -> None:
    """XGROUP CREATE at id ``0`` delivers the pre-existing backlog. A regression
    to ``$`` would silently drop these on real Redis while passing the fake."""
    broker = _broker(redis_url, redis_key_prefix)
    received: list[int] = []
    consumer = _consumer(broker, group="modulith-mod", name="c:1", sink=received)
    try:
        await _publish(broker, 7)  # published BEFORE any group/consumer exists
        await consumer.start()
        await _until(lambda: received == [7])
    finally:
        await consumer.stop()
        await broker.close()


# ---------------------------------------------------------------------------
# XAUTOCLAIM: a crashed consumer's unacked message is reclaimed by a peer
# ---------------------------------------------------------------------------


async def test_unacked_message_reclaimed_by_peer_consumer(
    redis_url, redis_client, redis_key_prefix
) -> None:
    """Consumer A reads a message and crashes before ACK; consumer B (same
    group) reclaims the pending entry via XAUTOCLAIM and delivers it."""
    broker = _broker(redis_url, redis_key_prefix)
    group = "modulith-mod"
    await broker.ensure_group(_TARGET, group)
    await _publish(broker, 5)

    # Consumer A reads it under the group, then "crashes" without acking.
    read = await broker.read(_TARGET, consumer="A", group=group, count=10, block_ms=500)
    assert read and read[0][1], "A should have read the message"

    received: list[int] = []
    consumer_b = _consumer(broker, group=group, name="B", sink=received)
    try:
        await consumer_b.start()  # reclaims A's idle pending entry (min_idle=0)
        await _until(lambda: received == [5])
    finally:
        await consumer_b.stop()
        await broker.close()


# ---------------------------------------------------------------------------
# Stopping removes a consumer's identity, unless it still owns pending entries
# ---------------------------------------------------------------------------


async def _consumer_entries(redis_client, redis_key_prefix: str, group: str) -> dict[str, int]:
    """XINFO CONSUMERS as ``{name: pending}``."""
    rows = await redis_client.xinfo_consumers(_stream(redis_key_prefix), group)
    return {
        (row["name"].decode() if isinstance(row["name"], bytes) else row["name"]): row["pending"]
        for row in rows
    }


async def test_restarting_a_worker_consumer_does_not_accumulate_identities(
    redis_url, redis_client, redis_key_prefix
) -> None:
    """Each worker start names its consumer afresh; stopping must not leave the
    old names listed in the group."""
    broker = _broker(redis_url, redis_key_prefix)
    group = "modulith-mod"
    received: list[int] = []

    async def acknowledged() -> bool:
        pending = await redis_client.xpending(_stream(redis_key_prefix), group)
        return pending["pending"] == 0

    try:
        for run in range(3):
            consumer = _consumer(broker, group=group, name=f"mod:{run}", sink=received)
            await consumer.start()
            await _publish(broker, run)
            await _until(lambda run=run: run in received)
            # A stop waits one second for an ack under way, then leaves the entry to the next run.
            await _until_async(acknowledged)
            await consumer.stop()

        assert received == [0, 1, 2]
        assert await _consumer_entries(redis_client, redis_key_prefix, group) == {}
    finally:
        await broker.close()


async def test_stopped_consumer_with_a_pending_entry_keeps_its_identity(
    redis_url, redis_client, redis_key_prefix
) -> None:
    """XGROUP DELCONSUMER discards the consumer's pending entries on real Redis,
    so a consumer stopped while its listener is stuck (it ran past ten times
    ``reclaim_min_idle_ms``, 0 here) stays listed and a peer still reclaims."""
    broker = _broker(redis_url, redis_key_prefix)
    group = "modulith-mod"
    entered = asyncio.Event()

    async def stuck(evt: StreamEvent) -> None:
        entered.set()
        await asyncio.Event().wait()

    stuck_bus = InMemoryEventBus()
    stuck_bus.register(StreamEvent, stuck)
    holder = BrokerConsumer(
        broker=broker,
        bus=stuck_bus,
        serializer=JsonEventSerializer(),
        consumer_name="mod:holder",
        group=group,
        targets=[_TARGET],
        poll_block_ms=50,
        reclaim_min_idle_ms=0,
    )
    received: list[int] = []
    peer = _consumer(broker, group=group, name="mod:peer", sink=received)
    try:
        await holder.start()
        await _publish(broker, 9)
        await asyncio.wait_for(entered.wait(), timeout=8)
        await holder.stop()

        assert await _consumer_entries(redis_client, redis_key_prefix, group) == {"mod:holder": 1}

        await peer.start()  # reclaims the holder's idle pending entry
        await _until(lambda: received == [9])
    finally:
        await peer.stop()
        await broker.close()


# ---------------------------------------------------------------------------
# Dead-letter routing on real Redis
# ---------------------------------------------------------------------------


async def test_poison_message_missing_header_is_dead_lettered(
    redis_url, redis_client, redis_key_prefix
) -> None:
    """A message lacking the ``event_type`` header is routed to ``<stream>.dead``
    and acked on the source stream — it cannot block the consumer forever."""
    broker = _broker(redis_url, redis_key_prefix)
    dlq = _dlq(redis_key_prefix)
    received: list[int] = []
    consumer = _consumer(broker, group="modulith-mod", name="c:1", sink=received)

    async def dlq_ready() -> bool:
        return await redis_client.xlen(dlq) == 1

    try:
        await broker.ensure_group(_TARGET, "modulith-mod")
        await broker.publish(_TARGET, b"not-a-real-event")  # no event_type header
        await consumer.start()
        await _until_async(dlq_ready)
        assert received == []  # never dispatched to a listener
        assert await redis_client.xlen(dlq) == 1
    finally:
        await consumer.stop()
        await broker.close()


async def test_dead_letter_retry_after_interruption_is_idempotent(
    redis_url, redis_client, redis_key_prefix
) -> None:
    """Replaying a completed transfer cannot append a second original message."""
    broker = _broker(redis_url, redis_key_prefix)
    dlq = _dlq(redis_key_prefix)
    group = "modulith-mod"
    try:
        await broker.ensure_group(_TARGET, group)
        await broker.publish(_TARGET, b"poison")
        [(_stream, [(message_id, fields)])] = await broker.read(
            _TARGET, consumer="c:1", group=group, block_ms=50
        )
        message_id = message_id.decode() if isinstance(message_id, bytes) else message_id

        # This represents a client retry after Redis completed the first Lua
        # transfer but the client lost its response before observing success.
        await broker.dead_letter(_TARGET, message_id, fields, group)
        await broker.dead_letter(_TARGET, message_id, fields, group)

        assert await redis_client.xlen(dlq) == 1
        [(_dead_id, dead_fields)] = await redis_client.xrange(dlq)
        assert dead_fields[b"h:source_message_id"] == message_id.encode()
        assert dead_fields[b"h:source_group"] == group.encode()
    finally:
        await broker.close()


async def test_repeated_dispatch_failures_dead_letter_on_real_redis(
    redis_url, redis_client, redis_key_prefix
) -> None:
    """A listener that always raises exhausts the delivery budget; the message is
    routed to the DLQ rather than redelivered forever."""
    broker = _broker(redis_url, redis_key_prefix)
    dlq = _dlq(redis_key_prefix)
    bus = InMemoryEventBus()

    async def boom(evt: StreamEvent) -> None:
        raise RuntimeError("listener always fails")

    bus.register(StreamEvent, boom)
    consumer = BrokerConsumer(
        broker=broker,
        bus=bus,
        serializer=JsonEventSerializer(),
        consumer_name="c:1",
        group="modulith-mod",
        targets=[_TARGET],
        poll_block_ms=50,
        reclaim_min_idle_ms=0,
    )

    async def dlq_ready() -> bool:
        return await redis_client.xlen(dlq) == 1

    try:
        await broker.ensure_group(_TARGET, "modulith-mod")
        await _publish(broker, 1)
        await consumer.start()
        await _until_async(dlq_ready)
        assert await redis_client.xlen(dlq) == 1
        [dead] = await broker.list_dead_letters()
        assert dead.attempts == _MAX_DELIVERY_ATTEMPTS
    finally:
        await consumer.stop()
        await broker.close()


async def test_reclaim_dead_letter_and_retry_work_over_resp3(
    redis_url, redis_client, redis_key_prefix
) -> None:
    """Every reply the consumer and the dead-letter commands parse, over RESP3."""
    separator = "&" if "?" in redis_url else "?"
    broker = _broker(f"{redis_url}{separator}protocol=3", redis_key_prefix)
    dlq = _dlq(redis_key_prefix)
    bus = InMemoryEventBus()
    attempts: list[int] = []

    async def boom(evt: StreamEvent) -> None:
        attempts.append(evt.value)
        raise RuntimeError("listener always fails")

    bus.register(StreamEvent, boom)
    consumer = BrokerConsumer(
        broker=broker,
        bus=bus,
        serializer=JsonEventSerializer(),
        consumer_name="c:1",
        group="modulith-mod",
        targets=[_TARGET],
        poll_block_ms=50,
        reclaim_min_idle_ms=0,
        max_delivery_attempts=2,
    )

    async def dlq_ready() -> bool:
        return await redis_client.xlen(dlq) == 1

    try:
        await consumer.start()
        await _publish(broker, 1)
        await _until_async(dlq_ready)
        await consumer.stop()
        [dead] = await broker.list_dead_letters()
        assert (dead.consumer_group, dead.attempts) == ("modulith-mod", 2)
        assert await broker.retry_dead_letters() == 1
        assert await redis_client.xlen(dlq) == 0
        consumers = await redis_client.xinfo_consumers(_stream(redis_key_prefix), "modulith-mod")
    finally:
        await consumer.stop()
        await broker.close()
    assert attempts == [1, 1]
    names = [consumer["name"] for consumer in consumers]
    assert names == [b"modulith:released"], "stop() removed the consumer identity"


# ---------------------------------------------------------------------------
# Consumer-group semantics: load balancing and per-module fan-out
# ---------------------------------------------------------------------------


async def test_same_group_delivers_each_message_exactly_once(
    redis_url, redis_client, redis_key_prefix
) -> None:
    """Two consumers in ONE group share the stream — each message is delivered to
    exactly one of them (no duplication).

    A production reclaim idle (60s) is used so healthy peers don't XAUTOCLAIM each
    other's in-flight messages — reclaim is for crash recovery, not steady state.
    """
    broker_a = _broker(redis_url, redis_key_prefix)
    broker_b = _broker(redis_url, redis_key_prefix)
    got_a: list[int] = []
    got_b: list[int] = []
    c_a = _consumer(
        broker_a, group="modulith-shared", name="a", sink=got_a, reclaim_min_idle_ms=60_000
    )
    c_b = _consumer(
        broker_b, group="modulith-shared", name="b", sink=got_b, reclaim_min_idle_ms=60_000
    )
    try:
        await c_a.start()
        await c_b.start()
        for v in range(10):
            await _publish(broker_a, v)
        await _until(lambda: len(got_a) + len(got_b) == 10)
        assert sorted(got_a + got_b) == list(range(10))  # all delivered, none twice
        assert set(got_a).isdisjoint(got_b)
    finally:
        await c_a.stop()
        await c_b.stop()
        await broker_a.close()
        await broker_b.close()


async def test_distinct_groups_each_receive_every_message(
    redis_url, redis_client, redis_key_prefix
) -> None:
    """Two consumers in DIFFERENT groups (the per-consuming-module pattern) each
    receive every published event — the fan-out the design depends on."""
    broker_inv = _broker(redis_url, redis_key_prefix)
    broker_notif = _broker(redis_url, redis_key_prefix)
    got_inv: list[int] = []
    got_notif: list[int] = []
    c_inv = _consumer(broker_inv, group="modulith-inventory", name="i:1", sink=got_inv)
    c_notif = _consumer(broker_notif, group="modulith-notifications", name="n:1", sink=got_notif)
    try:
        await c_inv.start()
        await c_notif.start()
        await _publish(broker_inv, 99)
        await _until(lambda: got_inv == [99] and got_notif == [99])
    finally:
        await c_inv.stop()
        await c_notif.stop()
        await broker_inv.close()
        await broker_notif.close()


# ---------------------------------------------------------------------------
# MAXLEN trimming keeps the stream bounded on real Redis
# ---------------------------------------------------------------------------


async def test_stream_is_trimmed_to_maxlen(redis_url, redis_client, redis_key_prefix) -> None:
    """A bounded stream does not grow without limit: publishing far more than
    ``max_stream_len`` messages leaves the stream trimmed well below the total."""
    broker = _broker(redis_url, redis_key_prefix, max_stream_len=10)
    try:
        total = 500
        for v in range(total):
            await _publish(broker, v)
        length = await redis_client.xlen(_stream(redis_key_prefix))
        assert 0 < length < total  # MAXLEN ~ enforced (approximate trimming)
    finally:
        await broker.close()


# ---------------------------------------------------------------------------
# Dead-letter inspection and retry (``modulith broker dead-letter``)
# ---------------------------------------------------------------------------


async def _dead_letter_one(
    broker: RedisStreamsBroker,
    target: str,
    group: str,
    payload: bytes,
    headers: dict[str, str] | None = None,
) -> str:
    """Publish one message, deliver it to ``group`` and dead-letter it; return its id."""
    await broker.ensure_group(target, group)
    await broker.publish(target, payload, headers)
    [(_stream_key, [(message_id, fields)])] = await broker.read(
        target, consumer="c:1", group=group, block_ms=50
    )
    message_id = message_id.decode() if isinstance(message_id, bytes) else message_id
    # As the consumer does: the renewal marks it started, its first delivery.
    assert await broker.renew_claim(target, message_id, consumer="c:1", group=group)
    await broker.dead_letter(target, message_id, fields, group)
    return str(message_id)


async def test_list_dead_letters_reports_target_group_event_type_and_creation_time(
    redis_url, redis_client, redis_key_prefix
) -> None:
    broker = _broker(redis_url, redis_key_prefix)
    try:
        await _dead_letter_one(
            broker, _TARGET, "modulith-mod", b"not json", {"event_type": _TARGET}
        )
        await _dead_letter_one(broker, "other.Event", "modulith-other", b"x")
        [(dead_id, _fields)] = await redis_client.xrange(_dlq(redis_key_prefix))

        listed = await broker.list_dead_letters()
    finally:
        await broker.close()

    by_target = {entry.target: entry for entry in listed}
    assert set(by_target) == {_TARGET, "other.Event"}
    entry = by_target[_TARGET]
    assert entry.consumer_group == "modulith-mod"
    assert entry.event_type == _TARGET
    assert entry.attempts == 1
    assert entry.last_error is None
    ms = int(dead_id.decode().split("-")[0])
    assert round(entry.created_at.timestamp() * 1000) == ms
    assert by_target["other.Event"].event_type is None
    assert listed == sorted(listed, key=lambda e: e.cursor)


async def test_dead_letter_for_a_group_that_was_never_created_is_still_written(
    redis_url, redis_client, redis_key_prefix
) -> None:
    """XPENDING raises NOGROUP for a missing group; that must not stop the transfer."""
    broker = _broker(redis_url, redis_key_prefix)
    try:
        await broker.publish(_TARGET, b"poison")
        [(message_id, fields)] = await redis_client.xrange(_stream(redis_key_prefix))

        await broker.dead_letter(_TARGET, message_id.decode(), fields, "never-created")

        [dead] = await broker.list_dead_letters()
    finally:
        await broker.close()
    assert dead.target == _TARGET
    assert dead.consumer_group == "never-created"
    assert dead.attempts == 1


async def test_list_dead_letters_ignores_streams_of_another_prefix(
    redis_url, redis_client, redis_key_prefix
) -> None:
    ours = _broker(redis_url, redis_key_prefix)
    theirs = _broker(redis_url, f"{redis_key_prefix}x")
    try:
        await _dead_letter_one(theirs, _TARGET, "g", b"x")
        assert await ours.list_dead_letters() == []
    finally:
        await ours.close()
        await theirs.close()


async def test_dead_letters_of_a_prefix_extending_ours_with_a_dot_are_not_ours(
    redis_url, redis_client, redis_key_prefix
) -> None:
    """``<prefix>.*.dead`` also matches the dead streams of ``<prefix>.staging``,
    so a deployment listed another's dead letters under a wrong target and
    re-added them to that deployment's live stream."""
    ours = _broker(redis_url, redis_key_prefix)
    theirs = _broker(redis_url, f"{redis_key_prefix}.staging")
    try:
        await _dead_letter_one(theirs, _TARGET, "g", b"x")

        assert await ours.list_dead_letters() == []
        assert await ours.retry_dead_letters() == 0
        [dead] = await theirs.list_dead_letters()
        assert dead.target == _TARGET
        assert await redis_client.xlen(f"{redis_key_prefix}.staging.{_TARGET}.dead") == 1
    finally:
        await ours.close()
        await theirs.close()


async def test_a_dead_letter_of_another_prefix_is_skipped_beside_an_old_format_one(
    redis_url, redis_client, redis_key_prefix
) -> None:
    """Only the newest dead letter of a stream was checked, so when it predated
    the prefix record (an older release still running), the entries beside it
    that record the other prefix were listed and resubmitted too."""
    ours = _broker(redis_url, redis_key_prefix)
    theirs = _broker(redis_url, f"{redis_key_prefix}.staging")
    dead = f"{redis_key_prefix}.staging.{_TARGET}.dead"
    try:
        await _dead_letter_one(theirs, _TARGET, "g", b"theirs")
        await redis_client.xadd(dead, {b"data": b"old format", b"h:source_group": b"g"})

        listed = await ours.list_dead_letters()
        retried = await ours.retry_dead_letters()

        left = [fields[b"data"] for _id, fields in await redis_client.xrange(dead)]
        theirs_listed = await theirs.list_dead_letters()
    finally:
        await ours.close()
        await theirs.close()
    assert [entry.target for entry in listed] == [f"staging.{_TARGET}"]
    assert retried == 1
    assert left == [b"theirs"]
    assert [entry.target for entry in theirs_listed] == [_TARGET]


async def test_list_dead_letters_pages_by_cursor_without_gaps_or_repeats(
    redis_url, redis_client, redis_key_prefix
) -> None:
    broker = _broker(redis_url, redis_key_prefix)
    try:
        for index in range(7):
            await _dead_letter_one(broker, f"t{index % 3}.Event", "g", f"{index}".encode())
        everything = await broker.list_dead_letters(limit=100)

        paged = []
        after = None
        while page := await broker.list_dead_letters(after=after, limit=2):
            assert len(page) <= 2
            paged.extend(page)
            after = page[-1].cursor
    finally:
        await broker.close()

    assert len(everything) == 7
    assert paged == everything
    assert len({entry.id for entry in paged}) == 7


async def test_a_retried_dead_letter_under_an_old_path_of_its_class_is_delivered(
    redis_url, redis_client, redis_key_prefix, monkeypatch
) -> None:
    """An older producer writes the path a class was moved from, which the old
    module still re-exports. The worker's serializer allows each class by its
    own name only, so the message was dead-lettered, and every retry re-added
    it under the same name to be dead-lettered again."""
    legacy = types.ModuleType("legacy_streams")
    monkeypatch.setattr(legacy, "StreamEvent", StreamEvent, raising=False)
    monkeypatch.setitem(sys.modules, "legacy_streams", legacy)
    broker = _broker(redis_url, redis_key_prefix)
    received: list[int] = []

    async def handler(evt: StreamEvent) -> None:
        received.append(evt.value)

    bus = InMemoryEventBus()
    bus.register(StreamEvent, handler)
    consumer = BrokerConsumer(
        broker=broker,
        bus=bus,
        serializer=JsonEventSerializer(allowed_event_types=[StreamEvent]),
        consumer_name="c:1",
        group="modulith-mod",
        targets=[_TARGET],
        poll_block_ms=50,
    )
    payload = JsonEventSerializer().serialize(StreamEvent(value=5))
    try:
        await _dead_letter_one(
            broker, _TARGET, "modulith-mod", payload, {"event_type": "legacy_streams.StreamEvent"}
        )
        assert await broker.retry_dead_letters() == 1

        await consumer.start()
        await _until(lambda: received == [5])
        await consumer.stop()

        assert await broker.list_dead_letters() == []
        pending = await redis_client.xpending(_stream(redis_key_prefix), "modulith-mod")
        assert pending["pending"] == 0
    finally:
        await consumer.stop()
        await broker.close()


async def test_retry_with_one_group_redelivers_to_the_consumer_and_empties_the_dead_stream(
    redis_url, redis_client, redis_key_prefix
) -> None:
    broker = _broker(redis_url, redis_key_prefix)
    received: list[int] = []
    consumer = _consumer(broker, group="modulith-mod", name="c:2", sink=received)
    payload = JsonEventSerializer().serialize(StreamEvent(value=41))
    try:
        await _dead_letter_one(
            broker, _TARGET, "modulith-mod", payload, {"event_type": _TARGET, "trace": "abc"}
        )

        assert await broker.retry_dead_letters() == 1

        assert await redis_client.xlen(_dlq(redis_key_prefix)) == 0
        assert await broker.list_dead_letters() == []
        entries = await redis_client.xrange(_stream(redis_key_prefix))
        assert entries[-1][1] == {
            b"data": payload,
            b"h:event_type": _TARGET.encode(),
            b"h:trace": b"abc",
        }
        await consumer.start()
        await _until(lambda: received == [41])
    finally:
        await consumer.stop()
        await broker.close()


async def test_retry_does_not_let_the_dedup_key_swallow_a_second_dead_letter(
    redis_url, redis_client, redis_key_prefix
) -> None:
    broker = _broker(redis_url, redis_key_prefix)
    try:
        await _dead_letter_one(broker, _TARGET, "modulith-mod", b"poison")
        assert await broker.retry_dead_letters() == 1

        [(_stream_key, [(message_id, fields)])] = await broker.read(
            _TARGET, consumer="c:1", group="modulith-mod", block_ms=50
        )
        await broker.dead_letter(_TARGET, message_id.decode(), fields, "modulith-mod")

        [dead] = await broker.list_dead_letters()
    finally:
        await broker.close()
    assert dead.target == _TARGET


async def test_retry_with_two_groups_refuses_naming_target_and_groups_and_changes_nothing(
    redis_url, redis_client, redis_key_prefix
) -> None:
    broker = _broker(redis_url, redis_key_prefix)
    try:
        await broker.ensure_group(_TARGET, "modulith-billing")
        await _dead_letter_one(broker, _TARGET, "modulith-orders", b"poison")
        dead_before = await redis_client.xrange(_dlq(redis_key_prefix))
        main_before = await redis_client.xlen(_stream(redis_key_prefix))

        with pytest.raises(DeadLetterRetryRefused) as refused:
            await broker.retry_dead_letters()

        assert await redis_client.xrange(_dlq(redis_key_prefix)) == dead_before
        assert await redis_client.xlen(_stream(redis_key_prefix)) == main_before
    finally:
        await broker.close()
    message = str(refused.value)
    assert _TARGET in message
    assert "modulith-orders" in message
    assert "modulith-billing" in message


async def test_retry_resubmits_resolvable_targets_before_refusing_the_ambiguous_one(
    redis_url, redis_client, redis_key_prefix
) -> None:
    broker = _broker(redis_url, redis_key_prefix)
    try:
        await _dead_letter_one(broker, "solo.Event", "g1", b"a")
        await _dead_letter_one(broker, "shared.Event", "g1", b"b")
        await broker.ensure_group("shared.Event", "g2")

        with pytest.raises(DeadLetterRetryRefused) as refused:
            await broker.retry_dead_letters()

        remaining = await broker.list_dead_letters()
    finally:
        await broker.close()
    assert [entry.target for entry in remaining] == ["shared.Event"]
    assert "shared.Event" in str(refused.value)
    assert "solo.Event" not in str(refused.value)
    assert "1 dead-lettered message(s) were resubmitted" in str(refused.value)


async def test_retry_re_adds_at_most_half_max_stream_len_and_leaves_the_rest_dead(
    redis_url, redis_client, redis_key_prefix
) -> None:
    """The dead stream's cap defaults to ten times the stream's, and each
    re-add trimmed the stream with ``MAXLEN ~ max_stream_len``. Re-adding more
    entries than that trimmed the first ones out again, gone from both streams
    while the count claimed them resubmitted. The run stops at half, so the
    events published after it have the other half."""
    broker = _broker(redis_url, redis_key_prefix, max_stream_len=100)
    values = [str(value).encode() for value in range(350)]
    try:
        await broker.ensure_group(_TARGET, "modulith-mod")
        async with redis_client.pipeline(transaction=False) as pipe:
            for value in values:
                pipe.xadd(
                    _dlq(redis_key_prefix),
                    {b"data": value, b"h:event_type": _TARGET.encode()},
                )
            await pipe.execute()

        with pytest.raises(DeadLetterRetryRefused) as refused:
            await broker.retry_dead_letters()

        live = [
            fields[b"data"] for _id, fields in await redis_client.xrange(_stream(redis_key_prefix))
        ]
        dead = [
            fields[b"data"] for _id, fields in await redis_client.xrange(_dlq(redis_key_prefix))
        ]
    finally:
        await broker.close()
    assert live == values[:50]
    assert dead == values[50:]
    assert "50 dead-lettered message(s) were resubmitted" in str(refused.value)
    assert _TARGET in str(refused.value)


_LIVE = [f"live-{value}".encode() for value in range(100)]
_DEAD = [f"dead-{value}".encode() for value in range(100)]


async def _retry_beside_a_backlog(
    redis_url: str, redis_client, redis_key_prefix: str, *, read: int, acked: range
) -> tuple[list[bytes], list[bytes], str]:
    """Publish ``_LIVE`` to a stream capped at 100, let its one group read the
    first ``read`` entries and acknowledge those in ``acked``, dead-letter
    ``_DEAD``, then retry. Return the live and dead payloads and the refusal."""
    broker = _broker(redis_url, redis_key_prefix, max_stream_len=100)
    stream, dlq = _stream(redis_key_prefix), _dlq(redis_key_prefix)
    try:
        await broker.ensure_group(_TARGET, "modulith-mod")
        for value in _LIVE:
            await broker.publish(_TARGET, value, {"event_type": _TARGET})
        if read:
            [(_key, entries)] = await redis_client.xreadgroup(
                "modulith-mod", "c:1", {stream: ">"}, count=read
            )
            ids = [entry_id for entry_id, _fields in entries]
            await redis_client.xack(stream, "modulith-mod", *(ids[i] for i in acked))
        async with redis_client.pipeline(transaction=False) as pipe:
            for value in _DEAD:
                pipe.xadd(dlq, {b"data": value, b"h:event_type": _TARGET.encode()})
            await pipe.execute()

        with pytest.raises(DeadLetterRetryRefused) as refused:
            await broker.retry_dead_letters()

        live = [fields[b"data"] for _id, fields in await redis_client.xrange(stream)]
        dead = [fields[b"data"] for _id, fields in await redis_client.xrange(dlq)]
    finally:
        await broker.close()
    return live, dead, str(refused.value)


async def test_retry_never_trims_entries_the_group_has_not_read(
    redis_url, redis_client, redis_key_prefix
) -> None:
    """Workers stopped for a deploy leave the events published meanwhile
    unread. A retry of ``max_stream_len`` dead letters then trimmed every one
    of them (``MAXLEN ~``), logged nothing and exited 0."""
    live, dead, refused = await _retry_beside_a_backlog(
        redis_url, redis_client, redis_key_prefix, read=0, acked=range(0)
    )

    assert live == _LIVE
    assert dead == _DEAD
    assert "0 dead-lettered message(s) were resubmitted" in refused
    assert _TARGET in refused
    assert "run it again once the consumers have caught up" in refused


async def test_retry_fills_half_the_stream_with_the_unread_entries_and_its_re_adds(
    redis_url, redis_client, redis_key_prefix
) -> None:
    """40 unread entries of a stream capped at 100: the run re-adds 10."""
    live, dead, refused = await _retry_beside_a_backlog(
        redis_url, redis_client, redis_key_prefix, read=60, acked=range(60)
    )

    assert set(_LIVE[60:]) <= set(live)
    assert [value for value in live if value.startswith(b"dead-")] == _DEAD[:10]
    assert dead == _DEAD[10:]
    assert "10 dead-lettered message(s) were resubmitted" in refused


async def test_retry_leaves_half_the_stream_for_the_events_published_after_it(
    redis_url, redis_client, redis_key_prefix
) -> None:
    """Workers stopped for a deploy: 50 events wait unread in a stream capped at
    200 while the web tier keeps publishing. A run that filled the stream up to
    the cap left nothing else for those publishes to trim, so the next 100
    trimmed the 50 events and 50 re-added dead letters, and logged nothing."""
    broker = _broker(redis_url, redis_key_prefix, max_stream_len=200)
    stream, dlq = _stream(redis_key_prefix), _dlq(redis_key_prefix)
    unread = [f"live-{value}".encode() for value in range(50)]
    dead_letters = [f"dead-{value}".encode() for value in range(150)]
    later = [f"new-{value}".encode() for value in range(100)]
    try:
        await broker.ensure_group(_TARGET, "modulith-mod")
        for value in unread:
            await broker.publish(_TARGET, value, {"event_type": _TARGET})
        async with redis_client.pipeline(transaction=False) as pipe:
            for value in dead_letters:
                pipe.xadd(dlq, {b"data": value, b"h:event_type": _TARGET.encode()})
            await pipe.execute()

        with pytest.raises(DeadLetterRetryRefused) as refused:
            await broker.retry_dead_letters()
        for value in later:
            await broker.publish(_TARGET, value, {"event_type": _TARGET})

        live = [fields[b"data"] for _id, fields in await redis_client.xrange(stream)]
        dead = [fields[b"data"] for _id, fields in await redis_client.xrange(dlq)]
    finally:
        await broker.close()
    re_added = [value for value in live if value.startswith(b"dead-")]
    assert live == unread + re_added + later
    assert re_added + dead == dead_letters
    assert "50 dead-lettered message(s) were resubmitted" in str(refused.value)
    assert "run it again once the consumers have caught up" in str(refused.value)


async def test_retry_leaves_at_most_1000_backlog_entries_however_large_the_cap(
    redis_url, redis_client, redis_key_prefix
) -> None:
    """The script copies the backlog into Lua to count it, so with half of a
    large cap as its limit one run blocked Redis for about a second per 300k
    unread entries."""
    broker = _broker(redis_url, redis_key_prefix, max_stream_len=1_000_000)
    stream, dlq = _stream(redis_key_prefix), _dlq(redis_key_prefix)
    try:
        await broker.ensure_group(_TARGET, "modulith-mod")
        async with redis_client.pipeline(transaction=False) as pipe:
            for value in range(1000):
                pipe.xadd(stream, {b"data": str(value).encode()})
            pipe.xadd(dlq, {b"data": b"dead", b"h:event_type": _TARGET.encode()})
            await pipe.execute()

        with pytest.raises(DeadLetterRetryRefused) as refused:
            await broker.retry_dead_letters()

        assert await redis_client.xlen(stream) == 1000
        assert await redis_client.xlen(dlq) == 1
    finally:
        await broker.close()
    assert "0 dead-lettered message(s) were resubmitted" in str(refused.value)
    assert "at most 1000" in str(refused.value)


async def test_retry_never_trims_an_entry_still_pending_behind_acknowledged_ones(
    redis_url, redis_client, redis_key_prefix
) -> None:
    """The oldest entry is pending (its consumer crashed) and the 99 after it
    are acknowledged: the group's lag plus pending count is 1, but trimming
    reaches that entry only after none of them is left."""
    live, dead, refused = await _retry_beside_a_backlog(
        redis_url, redis_client, redis_key_prefix, read=100, acked=range(1, 100)
    )

    assert live == _LIVE
    assert dead == _DEAD
    assert "0 dead-lettered message(s) were resubmitted" in refused


_100_KB = b"x" * 100_000


async def _large_backlog(redis_client, redis_key_prefix: str, *, pending: bool) -> None:
    """50 entries of 100 KB in the stream of the one group, all read but
    unacknowledged when ``pending``, else unread; then one dead letter."""
    stream = _stream(redis_key_prefix)
    await redis_client.xgroup_create(stream, "modulith-mod", id="0", mkstream=True)
    async with redis_client.pipeline(transaction=False) as pipe:
        for _ in range(50):
            pipe.xadd(stream, {b"data": _100_KB})
        pipe.xadd(_dlq(redis_key_prefix), {b"data": b"dead", b"h:event_type": _TARGET.encode()})
        await pipe.execute()
    if pending:
        await redis_client.xreadgroup("modulith-mod", "c:1", {stream: ">"}, count=50)


async def test_retry_stops_once_counting_the_backlog_would_copy_more_than_4_mib(
    redis_url, redis_client, redis_key_prefix
) -> None:
    """Counting a backlog copies each of its entries inside Redis. 50 pending
    entries of 100 KB are under the limit of 500, so the script copied all 5 MB
    to count them, and with 1000 such entries it blocked every other client of
    Redis for over a second."""
    broker = _broker(redis_url, redis_key_prefix, max_stream_len=1000)
    try:
        await _large_backlog(redis_client, redis_key_prefix, pending=True)

        with pytest.raises(DeadLetterRetryRefused) as refused:
            await broker.retry_dead_letters()

        assert await redis_client.xlen(_stream(redis_key_prefix)) == 50
        assert await redis_client.xlen(_dlq(redis_key_prefix)) == 1
    finally:
        await broker.close()
    assert "0 dead-lettered message(s) were resubmitted" in str(refused.value)
    assert "4 MiB" in str(refused.value)


async def test_retry_counts_unread_entries_without_copying_them_on_redis_7(
    redis_url, redis_client, redis_key_prefix
) -> None:
    """Redis 7 reports a group's unread entries as its lag, so 5 MB of them
    leave room for the dead letter; Redis 6.2 copies them to count them."""
    broker = _broker(redis_url, redis_key_prefix, max_stream_len=1000)
    try:
        await _large_backlog(redis_client, redis_key_prefix, pending=False)
        version = (await redis_client.info("server"))["redis_version"]

        if int(str(version).split(".")[0]) >= 7:
            assert await broker.retry_dead_letters() == 1
        else:
            with pytest.raises(DeadLetterRetryRefused, match="4 MiB"):
                await broker.retry_dead_letters()
            assert await redis_client.xlen(_dlq(redis_key_prefix)) == 1
    finally:
        await broker.close()


async def test_retry_re_adds_large_dead_letters_a_few_per_script_and_every_one(
    redis_url, redis_client, redis_key_prefix, monkeypatch
) -> None:
    """A script copies the dead letters it re-adds too: past the byte budget
    it ends its batch, and the next script carries on after it."""
    monkeypatch.setattr(redis_broker, "_RETRY_SCRIPT_BYTES", 10_000)
    broker = _broker(redis_url, redis_key_prefix, max_stream_len=1000)
    values = [str(value).encode() * (4000 // len(str(value))) for value in range(1, 31)]
    try:
        async with redis_client.pipeline(transaction=False) as pipe:
            for value in values:
                pipe.xadd(
                    _dlq(redis_key_prefix), {b"data": value, b"h:event_type": _TARGET.encode()}
                )
            await pipe.execute()
        evals_before = (await redis_client.info("commandstats"))["cmdstat_eval"]["calls"]

        assert await broker.retry_dead_letters() == 30

        evals = (await redis_client.info("commandstats"))["cmdstat_eval"]["calls"] - evals_before
        live = [
            fields[b"data"] for _id, fields in await redis_client.xrange(_stream(redis_key_prefix))
        ]
        assert await redis_client.xlen(_dlq(redis_key_prefix)) == 0
    finally:
        await broker.close()
    assert live == values
    # About 4 KB each: three fill a 10 KB batch.
    assert evals >= 10


async def test_retry_with_a_max_stream_len_of_1_refuses_and_keeps_the_dead_letter(
    redis_url, redis_client, redis_key_prefix
) -> None:
    """Half of a cap of 1 is no room at all: the script asked Redis for the
    first 0 entries, got nil back and failed, and the command printed a traceback."""
    broker = _broker(redis_url, redis_key_prefix, max_stream_len=1)
    try:
        await _dead_letter_one(broker, _TARGET, "modulith-mod", b"poison")

        with pytest.raises(DeadLetterRetryRefused) as refused:
            await broker.retry_dead_letters()

        assert await redis_client.xlen(_dlq(redis_key_prefix)) == 1
    finally:
        await broker.close()
    assert "0 dead-lettered message(s) were resubmitted" in str(refused.value)
    assert "max_stream_len=1 leaves no room" in str(refused.value)
    assert "run it again" not in str(refused.value)


async def test_retry_with_a_smaller_max_stream_len_than_the_workers_trims_nothing(
    redis_url, redis_client, redis_key_prefix
) -> None:
    """Each re-add trimmed the stream to the command's own cap: run with 100
    beside workers that keep 10000, it removed 4900 of their 5000 read
    entries, the history a group created later would read, and exited 0."""
    broker = _broker(redis_url, redis_key_prefix, max_stream_len=100)
    stream = _stream(redis_key_prefix)
    history = [f"live-{value}".encode() for value in range(300)]
    dead_letters = [f"dead-{value}".encode() for value in range(10)]
    try:
        await redis_client.xgroup_create(stream, "modulith-mod", id="0", mkstream=True)
        async with redis_client.pipeline(transaction=False) as pipe:
            for value in history:
                pipe.xadd(stream, {b"data": value})
            for value in dead_letters:
                pipe.xadd(
                    _dlq(redis_key_prefix), {b"data": value, b"h:event_type": _TARGET.encode()}
                )
            await pipe.execute()
        [(_key, entries)] = await redis_client.xreadgroup(
            "modulith-mod", "c:1", {stream: ">"}, count=300
        )
        await redis_client.xack(stream, "modulith-mod", *(entry_id for entry_id, _f in entries))

        assert await broker.retry_dead_letters() == 10

        live = [fields[b"data"] for _id, fields in await redis_client.xrange(stream)]
    finally:
        await broker.close()
    assert live == history + dead_letters


async def test_retry_with_nothing_dead_returns_zero(
    redis_url, redis_client, redis_key_prefix
) -> None:
    broker = _broker(redis_url, redis_key_prefix)
    try:
        assert await broker.retry_dead_letters() == 0
    finally:
        await broker.close()
