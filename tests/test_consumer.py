"""Cross-process broker CONSUMER loop — the half that was entirely missing.

The producer (``runtime._maybe_route_to_broker``) serializes a cross-module
event and XADDs it to the broker; before this, NOTHING consumed those streams,
so every cross-process event in ``topology='processes'`` was silently dropped
(the CRITICAL audit finding).

These tests drive the consumer half end-to-end:
  * a full producer→consumer round-trip WITHOUT Redis — the exact payload +
    event_type header the runtime producer emits is fed straight into the
    consumer, which must deserialize and dispatch it to a local listener;
  * dispatch semantics: ack on success, dead-letter poison/undeliverable;
  * a real-Redis integration test (via the redis_url/redis_client fixtures).
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import sys
import time
import types
from dataclasses import FrozenInstanceError, dataclass
from typing import Any

import pytest

import modulith.manifest as manifest_module
from modulith import Configuration, ConfigurationError, Manifest, configure, event, hookimpl
from modulith._consumer import BrokerConsumer, consumer_targets
from modulith.event_bus import InMemoryEventBus
from modulith.protocols import Consumer, ConsumerHealth, HealthAwareConsumer
from modulith.runtime import _runtime
from modulith.serializers import JsonEventSerializer
from tests.test_redis_broker import StatefulFakeRedis, handle, reclaim

# Module scope so the serializer resolves the fully-qualified class name on the
# round trip (consumer deserializes by the event_type header).


@event
@dataclass(frozen=True)
class CrossEvent:
    value: int


@event
@dataclass(frozen=True)
class SiblingCrossEvent:
    """Shares a broker target with CrossEvent; the consuming module has no listener for it."""

    value: int


# ---------------------------------------------------------------------------
# Test doubles
# ---------------------------------------------------------------------------


class RecordingBroker:
    """Records publish() calls — the producer-side fake (cf. test_cross_process)."""

    def __init__(self) -> None:
        self.published: list[tuple[str, bytes, dict[str, str] | None]] = []

    async def publish(
        self, target: str, payload: bytes, headers: dict[str, str] | None = None
    ) -> None:
        self.published.append((target, payload, headers))

    async def close(self) -> None:  # pragma: no cover - registry contract
        pass


class FakeConsumerBroker:
    """In-memory stand-in for the broker's consumer surface (no Redis).

    Holds queued messages per stream; ``read`` hands out (and clears) up to
    ``count`` new messages per call — real XREADGROUP caps delivery at COUNT —
    and rejects ``block_ms <= 0`` loudly (real Redis BLOCK 0 blocks forever;
    BrokerConsumer clamps to >=1ms); ``ack``/``dead_letter`` are recorded;
    ``reclaim`` serves entries staged in ``pending``, honoring ``min_idle_ms``
    like real XAUTOCLAIM and — mirroring ``RedisStreamsBroker.reclaim`` —
    draining the FULL idle backlog per call (the real adapter follows the
    XAUTOCLAIM cursor until ``0-0``; ``count`` is its internal page size, not
    a result cap). A staged pending entry defaults to idle-forever (a crashed
    peer's message); set ``pending_idle_ms`` per (target, mid) to model a
    freshly-delivered in-flight message. A staged ``None`` entry models
    Redis < 7.0 XAUTOCLAIM returning nil for a pending entry deleted from the
    stream. Ids staged in ``lost`` are returned once via
    XAUTOCLAIM's third (deleted) element — the trimmed-while-pending loss
    channel.
    """

    def __init__(self) -> None:
        self.streams: dict[str, list[tuple[str, dict[bytes, bytes]]]] = {}
        self.pending: dict[str, list[tuple[str, dict[bytes, bytes]] | None]] = {}
        # (target, mid) -> idle ms; absent = idle forever (crashed peer).
        self.pending_idle_ms: dict[tuple[str, str], float] = {}
        # target -> ids to report via reclaim's deleted element (once).
        self.lost: dict[str, list[str]] = {}
        # target -> ids a nil claimed row stood for (Redis < 7.0 hides the id);
        # ``purge_trimmed_pending`` acks and returns them once.
        self.trimmed: dict[str, list[str]] = {}
        self.groups: list[tuple[str, str]] = []
        self.acked: list[tuple[str, str]] = []
        self.dead: list[tuple[str, str, dict[bytes, bytes]]] = []
        self._counter = 0

    def deliver(self, target: str, data: bytes, headers: dict[str, str]) -> str:
        """Stage a message exactly as the producer would have XADD'd it."""
        self._counter += 1
        mid = f"{self._counter}-0"
        fields: dict[bytes, bytes] = {b"data": data}
        for key, value in headers.items():
            fields[f"h:{key}".encode()] = value.encode()
        self.streams.setdefault(target, []).append((mid, fields))
        return mid

    async def ensure_group(self, target: str, group: str | None = None) -> None:
        self.groups.append((target, group or ""))

    async def read(
        self,
        target: str,
        *,
        consumer: str,
        group: str | None = None,
        count: int = 10,
        block_ms: int = 1000,
    ) -> Any:
        if block_ms <= 0:
            raise NotImplementedError(
                "XREADGROUP BLOCK 0 blocks forever on real Redis, so "
                "BrokerConsumer clamps poll_block_ms to >=1; the fake "
                "rejects a non-positive block loudly instead of modeling it."
            )
        queued = self.streams.get(target, [])
        if not queued:
            await asyncio.sleep(block_ms / 1000)  # mimic XREADGROUP BLOCK so the loop yields
            return []
        # Real XREADGROUP delivers at most COUNT entries per call — the
        # remainder stays queued for the next read.
        delivered, self.streams[target] = queued[:count], queued[count:]
        return [(target, delivered)]

    async def ack(self, target: str, message_id: str, group: str | None = None) -> None:
        self.acked.append((target, message_id))

    async def reclaim(
        self,
        target: str,
        *,
        consumer: str,
        group: str | None = None,
        min_idle_ms: int,
        count: int = 100,
    ) -> Any:
        # Real XAUTOCLAIM only claims entries idle >= min_idle_time. The real
        # adapter pages at COUNT but follows the cursor until 0-0 — one
        # reclaim() call drains the FULL idle backlog, so the fake ignores
        # ``count`` as a result cap. Staged ``None`` entries (Redis < 7.0 nil
        # rows) are handed back once, like real nil claim results.
        claimed: list[tuple[str, dict[bytes, bytes]] | None] = []
        kept: list[tuple[str, dict[bytes, bytes]] | None] = []
        for entry in self.pending.get(target, []):
            if entry is None:
                claimed.append(None)
                continue
            mid, fields = entry
            idle = self.pending_idle_ms.get((target, mid), float("inf"))
            if idle >= min_idle_ms:
                claimed.append((mid, fields))
            else:
                kept.append((mid, fields))
        if kept:
            self.pending[target] = kept
        else:
            self.pending.pop(target, None)
        return (b"0-0", claimed, self.lost.pop(target, []))

    async def purge_trimmed_pending(
        self, target: str, *, consumer: str, group: str | None = None
    ) -> list[str]:
        purged = self.trimmed.pop(target, [])
        self.acked.extend((target, mid) for mid in purged)
        return purged

    async def dead_letter(
        self, target: str, message_id: str, fields: dict[bytes, bytes], group: str | None = None
    ) -> None:
        self.dead.append((target, message_id, fields))


async def _until(predicate, *, timeout: float = 60.0, interval: float = 0.01) -> None:
    """Poll until predicate() is truthy or timeout — keeps loop tests bounded."""
    waited = 0.0
    while waited < timeout:
        if predicate():
            return
        await asyncio.sleep(interval)
        waited += interval


def _make_consumer(
    broker: Any,
    bus: InMemoryEventBus,
    *,
    targets: list[str],
    reclaim_min_idle_ms: int = 0,
    serializer: JsonEventSerializer | None = None,
) -> BrokerConsumer:
    return BrokerConsumer(
        broker=broker,
        bus=bus,
        serializer=serializer if serializer is not None else JsonEventSerializer(),
        consumer_name="orders:1",
        group="modulith-orders",
        targets=targets,
        poll_block_ms=10,
        reclaim_min_idle_ms=reclaim_min_idle_ms,
    )


# ---------------------------------------------------------------------------
# Consumer health
# ---------------------------------------------------------------------------


def test_consumer_health_is_immutable() -> None:
    health = ConsumerHealth(ready=False, status="stopped")

    with pytest.raises(FrozenInstanceError):
        setattr(health, "status", "ready")  # noqa: B010


def test_health_is_optional_for_consumer_protocol() -> None:
    class LegacyConsumer:
        async def start(self) -> None:
            pass

        async def stop(self) -> None:
            pass

    consumer = LegacyConsumer()

    assert isinstance(consumer, Consumer)
    assert not isinstance(consumer, HealthAwareConsumer)


@pytest.mark.asyncio
async def test_broker_consumer_health_tracks_start_ready_and_stop() -> None:
    class BlockingGroupBroker(FakeConsumerBroker):
        def __init__(self) -> None:
            super().__init__()
            self.starting = asyncio.Event()
            self.release = asyncio.Event()

        async def ensure_group(self, target: str, group: str | None = None) -> None:
            self.starting.set()
            await self.release.wait()
            await super().ensure_group(target, group)

    broker = BlockingGroupBroker()
    consumer = _make_consumer(broker, InMemoryEventBus(), targets=["t"])
    assert consumer.health() == ConsumerHealth(ready=False, status="stopped")

    start_task = asyncio.create_task(consumer.start())
    await broker.starting.wait()
    assert consumer.health() == ConsumerHealth(ready=False, status="starting")

    broker.release.set()
    await start_task
    assert consumer.health() == ConsumerHealth(ready=True, status="ready")

    await consumer.stop()
    assert consumer.health() == ConsumerHealth(ready=False, status="stopped")


@pytest.mark.asyncio
async def test_broker_consumer_health_reports_startup_failure() -> None:
    class FailingGroupBroker(FakeConsumerBroker):
        async def ensure_group(self, target: str, group: str | None = None) -> None:
            raise RuntimeError("group setup failed")

    consumer = _make_consumer(FailingGroupBroker(), InMemoryEventBus(), targets=["t"])

    with pytest.raises(RuntimeError, match="group setup failed"):
        await consumer.start()

    health = consumer.health()
    assert health.ready is False
    assert health.status == "failed"
    assert health.detail == "group setup failed"


@pytest.mark.parametrize(
    ("error", "detail"),
    [
        pytest.param(RuntimeError("broker unavailable"), "broker unavailable", id="with-text"),
        pytest.param(TimeoutError(), "TimeoutError", id="without-text"),
    ],
)
@pytest.mark.asyncio
async def test_broker_consumer_health_degrades_and_recovers_with_broker(
    error: Exception, detail: str
) -> None:
    class FlakyReadBroker(FakeConsumerBroker):
        def __init__(self) -> None:
            super().__init__()
            self.read_calls = 0

        async def read(self, *args: Any, **kwargs: Any) -> Any:
            self.read_calls += 1
            if self.read_calls == 1:
                raise error
            return await super().read(*args, **kwargs)

    broker = FlakyReadBroker()
    consumer = _make_consumer(broker, InMemoryEventBus(), targets=["t"])
    await consumer.start()
    try:
        await _until(lambda: consumer.health().status == "degraded")
        degraded = consumer.health()
        assert degraded.ready is False
        assert degraded.detail == detail

        await _until(lambda: broker.read_calls >= 2 and consumer.health().ready)
        assert consumer.health() == ConsumerHealth(ready=True, status="ready")
    finally:
        await consumer.stop()


@pytest.mark.asyncio
async def test_broker_consumer_health_reports_unexpected_task_exit() -> None:
    consumer = _make_consumer(FakeConsumerBroker(), InMemoryEventBus(), targets=["t"])

    async def crash() -> None:
        raise RuntimeError("poll loop crashed")

    consumer._run = crash  # type: ignore[method-assign]
    await consumer.start()
    await _until(lambda: consumer.health().status == "failed")

    health = consumer.health()
    assert health.ready is False
    assert health.detail == "poll loop crashed"
    await consumer.stop()


class _UnprintableError(Exception):
    """An exception whose ``__str__`` raises, as a third-party one that skips
    ``super().__init__`` and formats a missing attribute does."""

    def __str__(self) -> str:
        return str(self.message)  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_broker_consumer_health_reports_a_startup_failure_whose_text_cannot_be_produced() -> (
    None
):
    """Formatting the health detail raised instead, replacing the broker's
    error and leaving the health at "starting"."""

    class FailingGroupBroker(FakeConsumerBroker):
        async def ensure_group(self, target: str, group: str | None = None) -> None:
            raise _UnprintableError(7)

    consumer = _make_consumer(FailingGroupBroker(), InMemoryEventBus(), targets=["t"])

    with pytest.raises(_UnprintableError):
        await consumer.start()

    assert consumer.health() == ConsumerHealth(
        ready=False, status="failed", detail="_UnprintableError(7)"
    )


@pytest.mark.asyncio
async def test_broker_consumer_health_reports_a_task_exit_whose_text_cannot_be_produced() -> None:
    """Formatting the health detail raised inside the task's done callback,
    so the health stayed "ready" after the poll loop died."""
    consumer = _make_consumer(FakeConsumerBroker(), InMemoryEventBus(), targets=["t"])

    async def crash() -> None:
        raise _UnprintableError(7)

    consumer._run = crash  # type: ignore[method-assign]
    await consumer.start()
    await _until(lambda: consumer.health().status == "failed")

    assert consumer.health().detail == "_UnprintableError(7)"
    await consumer.stop()


@pytest.mark.asyncio
async def test_broker_consumer_completion_failures_recover_independently() -> None:
    class CompletionFlakyBroker(FakeConsumerBroker):
        def __init__(self) -> None:
            super().__init__()
            self.failures = {"ack", "dead_letter"}

        async def ack(
            self,
            target: str,
            message_id: str,
            group: str | None = None,
        ) -> None:
            if "ack" in self.failures:
                raise RuntimeError("ack unavailable")
            await super().ack(target, message_id, group)

        async def dead_letter(
            self,
            target: str,
            message_id: str,
            fields: dict[bytes, bytes],
            group: str | None = None,
        ) -> None:
            if "dead_letter" in self.failures:
                raise RuntimeError("dead-letter unavailable")
            await super().dead_letter(target, message_id, fields, group)

    async def handler(_event: CrossEvent) -> None:
        pass

    broker = CompletionFlakyBroker()
    bus = InMemoryEventBus()
    bus.register(CrossEvent, handler)
    consumer = _make_consumer(broker, bus, targets=["t"], reclaim_min_idle_ms=60_000)
    run_blocker = asyncio.Event()

    async def blocked_run() -> None:
        await run_blocker.wait()

    consumer._run = blocked_run  # type: ignore[method-assign]
    event_type = f"{CrossEvent.__module__}.{CrossEvent.__qualname__}"
    valid_fields = {
        b"data": JsonEventSerializer().serialize(CrossEvent(value=1)),
        b"h:event_type": event_type.encode(),
    }
    poison_fields = {b"data": b"{}"}

    await consumer.start()
    try:
        await consumer._dispatch_one("t", b"1-0", valid_fields)
        await consumer._dispatch_one("t", b"2-0", poison_fields)
        assert consumer.health().status == "degraded"

        # A healthy reclaim is unrelated to the failed completion writes.
        await reclaim(consumer, "t")
        assert consumer.health().status == "degraded"

        broker.failures.remove("ack")
        await consumer._dispatch_one("t", b"3-0", valid_fields)
        assert consumer.health().status == "degraded"

        broker.failures.remove("dead_letter")
        await consumer._dispatch_one("t", b"4-0", poison_fields)
        assert consumer.health() == ConsumerHealth(ready=True, status="ready")
    finally:
        await consumer.stop()


@pytest.mark.asyncio
async def test_broker_consumer_health_recovery_is_scoped_to_target() -> None:
    class TargetFlakyBroker(FakeConsumerBroker):
        def __init__(self) -> None:
            super().__init__()
            self.failing_targets = {"target-a"}

        async def ack(
            self,
            target: str,
            message_id: str,
            group: str | None = None,
        ) -> None:
            if target in self.failing_targets:
                raise RuntimeError(f"ack unavailable for {target}")
            await super().ack(target, message_id, group)

    async def handler(_event: CrossEvent) -> None:
        pass

    broker = TargetFlakyBroker()
    bus = InMemoryEventBus()
    bus.register(CrossEvent, handler)
    consumer = _make_consumer(
        broker, bus, targets=["target-a", "target-b"], reclaim_min_idle_ms=60_000
    )
    run_blocker = asyncio.Event()

    async def blocked_run() -> None:
        await run_blocker.wait()

    consumer._run = blocked_run  # type: ignore[method-assign]
    event_type = f"{CrossEvent.__module__}.{CrossEvent.__qualname__}"
    fields = {
        b"data": JsonEventSerializer().serialize(CrossEvent(value=1)),
        b"h:event_type": event_type.encode(),
    }

    await consumer.start()
    try:
        await consumer._dispatch_one("target-a", b"1-0", fields)
        assert consumer.health().status == "degraded"

        # A successful ACK for target B must not hide target A's failure.
        await consumer._dispatch_one("target-b", b"2-0", fields)
        assert consumer.health().status == "degraded"

        broker.failing_targets.remove("target-a")
        await consumer._dispatch_one("target-a", b"3-0", fields)
        assert consumer.health() == ConsumerHealth(ready=True, status="ready")
    finally:
        await consumer.stop()


class _SlowFirstCompletionBroker(FakeConsumerBroker):
    """The first ack and the first dead-letter block, then raise; later ones follow ``later_fail``."""

    def __init__(self) -> None:
        super().__init__()
        self.first_started = {"ack": asyncio.Event(), "dead_letter": asyncio.Event()}
        self.release = asyncio.Event()
        self.calls = {"ack": 0, "dead_letter": 0}
        self.later_fail = False

    async def _complete(self, operation: str) -> None:
        self.calls[operation] += 1
        if self.calls[operation] == 1:
            self.first_started[operation].set()
            await self.release.wait()
            raise RuntimeError(f"slow {operation} failed")
        if self.later_fail:
            raise RuntimeError(f"later {operation} failed")

    async def ack(self, target: str, message_id: str, group: str | None = None) -> None:
        await self._complete("ack")

    async def dead_letter(
        self, target: str, message_id: str, fields: dict[bytes, bytes], group: str | None = None
    ) -> None:
        await self._complete("dead_letter")


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", ["ack", "dead_letter"])
@pytest.mark.parametrize("later_write_fails", [False, True])
async def test_completion_failure_that_started_before_a_recovery_is_ignored(
    operation: str, later_write_fails: bool
) -> None:
    async def handler(_event: CrossEvent) -> None:
        pass

    broker = _SlowFirstCompletionBroker()
    bus = InMemoryEventBus()
    bus.register(CrossEvent, handler)
    consumer = _make_consumer(broker, bus, targets=["t"], reclaim_min_idle_ms=60_000)
    run_blocker = asyncio.Event()

    async def blocked_run() -> None:
        await run_blocker.wait()

    consumer._run = blocked_run  # type: ignore[method-assign]
    event_type = f"{CrossEvent.__module__}.{CrossEvent.__qualname__}"
    fields = (
        {
            b"data": JsonEventSerializer().serialize(CrossEvent(value=1)),
            b"h:event_type": event_type.encode(),
        }
        if operation == "ack"
        else {b"data": b"{}"}
    )

    await consumer.start()
    try:
        slow = asyncio.create_task(consumer._dispatch_one("t", b"1-0", fields))
        await asyncio.wait_for(broker.first_started[operation].wait(), timeout=60)

        # A later write of the same kind succeeds while the first is still in flight.
        await consumer._dispatch_one("t", b"2-0", fields)
        assert consumer.health() == ConsumerHealth(ready=True, status="ready")

        broker.release.set()
        await slow
        assert consumer.health() == ConsumerHealth(ready=True, status="ready")

        if later_write_fails:
            # A write that starts after the recovery and fails is a fresh signal.
            broker.later_fail = True
            await consumer._dispatch_one("t", b"3-0", fields)
            health = consumer.health()
            assert health.status == "degraded"
            assert health.detail == f"later {operation} failed"
    finally:
        await consumer.stop()


# ---------------------------------------------------------------------------
# Headline: full producer → consumer round-trip, no Redis
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class _AckDownBroker(FakeConsumerBroker):
    """Every XACK fails; ``pending`` models the group's PEL when set."""

    def __init__(self) -> None:
        super().__init__()
        self.pending_ids: set[str] = set()

    async def ack(self, target: str, message_id: str, group: str | None = None) -> None:
        raise RuntimeError("simulated Redis blip during XACK")


def _cross_fields() -> dict[bytes, bytes]:
    event_type = f"{CrossEvent.__module__}.{CrossEvent.__qualname__}"
    return {
        b"data": JsonEventSerializer().serialize(CrossEvent(value=1)),
        b"h:event_type": event_type.encode(),
    }


@pytest.mark.asyncio
async def test_broker_consumer_completion_failure_clears_once_message_is_not_pending() -> None:
    class PelBroker(_AckDownBroker):
        async def delivery_attempts(
            self, target: str, message_id: str, group: str | None = None
        ) -> int | None:
            return 1 if message_id in self.pending_ids else None

    async def handler(_event: CrossEvent) -> None:
        pass

    broker = PelBroker()
    bus = InMemoryEventBus()
    bus.register(CrossEvent, handler)
    consumer = _make_consumer(broker, bus, targets=["t"], reclaim_min_idle_ms=60_000)
    broker.pending_ids.add("1-0")
    await consumer.start()
    try:
        await consumer._dispatch_one("t", b"1-0", _cross_fields())
        await asyncio.sleep(0.1)
        # Still pending in the group: the failure stays visible across polls.
        assert consumer.health() == ConsumerHealth(
            ready=False, status="degraded", detail="simulated Redis blip during XACK"
        )

        # A peer reclaimed and ACKed it; XACK here is still failing.
        broker.pending_ids.discard("1-0")
        await _until(lambda: consumer.health().ready)
        assert consumer.health() == ConsumerHealth(ready=True, status="ready")
    finally:
        await consumer.stop()


@pytest.mark.asyncio
async def test_broker_consumer_completion_failure_expires_after_reclaim_window() -> None:
    async def handler(_event: CrossEvent) -> None:
        pass

    broker = _AckDownBroker()
    bus = InMemoryEventBus()
    bus.register(CrossEvent, handler)
    consumer = _make_consumer(broker, bus, targets=["t"], reclaim_min_idle_ms=300)

    async def blocked_run() -> None:
        await asyncio.Event().wait()

    consumer._run = blocked_run  # type: ignore[method-assign]
    await consumer.start()
    try:
        await consumer._dispatch_one("t", b"1-0", _cross_fields())
        assert consumer.health().status == "degraded"

        await asyncio.sleep(0.35)
        assert consumer.health() == ConsumerHealth(ready=True, status="ready")

        await consumer._dispatch_one("t", b"1-0", _cross_fields())
        assert consumer.health().status == "degraded"
    finally:
        await consumer.stop()


async def test_producer_to_consumer_roundtrip_without_redis(make_fake_app) -> None:
    """An event published in 'process A' reaches a listener in 'process B'.

    The producer (runtime) serializes + routes; we capture that exact message
    and feed it into the consumer, which deserializes via the event_type header
    and dispatches it. Previously only the producer half was asserted (#1/#2/#62).
    """
    make_fake_app(
        {
            "orders": """
                from dataclasses import dataclass
                from modulith import event, externalized, publish

                @externalized
                @event
                @dataclass(frozen=True)
                class OrderPlaced:
                    order_id: str

                async def place(order_id: str) -> None:
                    await publish(OrderPlaced(order_id=order_id))
            """
        }
    )
    # --- Producer side: capture the serialized cross-process message ---
    configure(package="fakeapp", topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    assert _runtime.broker_registry is not None
    rec = RecordingBroker()
    _runtime.broker_registry.register("testbroker", rec)

    import fakeapp.orders as orders  # type: ignore[import-not-found]

    await orders.place("o-42")
    assert len(rec.published) == 1
    target, payload, headers = rec.published[0]
    assert headers is not None

    # --- Consumer side: a fresh worker bus with a listener for the SAME event ---
    from fakeapp.orders import OrderPlaced  # type: ignore[import-not-found]

    received: list[Any] = []

    async def on_placed(evt: Any) -> None:
        received.append(evt)

    bus = InMemoryEventBus()
    bus.register(OrderPlaced, on_placed)

    feed = FakeConsumerBroker()
    mid = feed.deliver(target, payload, dict(headers))
    consumer = _make_consumer(feed, bus, targets=[target])

    await consumer.start()
    try:
        await _until(lambda: received)
    finally:
        await consumer.stop()

    # The listener in the consumer process received the reconstructed event...
    assert received == [OrderPlaced(order_id="o-42")]
    # ...and the message was ACK'd so it won't be redelivered.
    assert (target, mid) in feed.acked
    assert feed.dead == []


# ---------------------------------------------------------------------------
# Dispatch semantics (direct, deterministic)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_dispatch_acks_on_success() -> None:
    received: list[int] = []

    async def handler(evt: CrossEvent) -> None:
        received.append(evt.value)

    bus = InMemoryEventBus()
    bus.register(CrossEvent, handler)
    broker = FakeConsumerBroker()
    consumer = _make_consumer(broker, bus, targets=["t"])

    fqn = f"{CrossEvent.__module__}.{CrossEvent.__qualname__}"
    payload = JsonEventSerializer().serialize(CrossEvent(value=5))
    fields = {b"data": payload, b"h:event_type": fqn.encode()}

    await consumer._dispatch_one("t", b"1-0", fields)

    assert received == [5]
    assert broker.acked == [("t", "1-0")]
    assert broker.dead == []


@pytest.mark.asyncio
async def test_undeserializable_message_is_dead_lettered() -> None:
    bus = InMemoryEventBus()  # no listener needed; deserialize fails first
    broker = FakeConsumerBroker()
    consumer = _make_consumer(broker, bus, targets=["t"])

    # event_type names a class that cannot be resolved → deserialize raises.
    fields = {b"data": b"{}", b"h:event_type": b"nonexistent.module.Ghost"}
    await consumer._dispatch_one("t", b"9-0", fields)

    assert broker.dead == [("t", "9-0", fields)]
    assert broker.acked == []  # poison is NOT acked on the source via ack()


@pytest.mark.asyncio
async def test_oversized_payload_is_dead_lettered_without_deserializing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A broker/outbox row larger than the configured cap must never reach
    json.loads: it is poison, dead-lettered the same as an unresolvable
    event_type, and the poll loop keeps running afterward."""

    def _boom(*args: object, **kwargs: object) -> None:
        raise AssertionError("json.loads must not run on an oversized payload")

    monkeypatch.setattr("modulith.serializers.json.loads", _boom)

    received: list[int] = []

    async def handler(evt: CrossEvent) -> None:
        received.append(evt.value)

    bus = InMemoryEventBus()
    bus.register(CrossEvent, handler)
    broker = FakeConsumerBroker()
    consumer = BrokerConsumer(
        broker=broker,
        bus=bus,
        serializer=JsonEventSerializer(max_payload_bytes=20),
        consumer_name="orders:1",
        group="modulith-orders",
        targets=["t"],
        poll_block_ms=10,
        reclaim_min_idle_ms=0,
    )
    fqn = f"{CrossEvent.__module__}.{CrossEvent.__qualname__}"
    fields = {b"data": b"x" * 21, b"h:event_type": fqn.encode()}

    await consumer._dispatch_one("t", b"9-0", fields)

    assert broker.dead == [("t", "9-0", fields)]
    assert broker.acked == []

    # The poll loop's dispatch path survives the poison message and can still
    # process a subsequent well-formed one — under the same cap, so restore
    # json.loads and use a payload that fits within max_payload_bytes=10.
    monkeypatch.undo()
    ok_fields = {b"data": b'{"value":1}', b"h:event_type": fqn.encode()}
    await consumer._dispatch_one("t", b"10-0", ok_fields)

    assert received == [1]
    assert ("t", "10-0") in broker.acked


@pytest.mark.asyncio
async def test_missing_event_type_header_is_dead_lettered() -> None:
    bus = InMemoryEventBus()
    broker = FakeConsumerBroker()
    consumer = _make_consumer(broker, bus, targets=["t"])

    fields = {b"data": b"{}"}  # no h:event_type
    await consumer._dispatch_one("t", b"3-0", fields)

    assert broker.dead == [("t", "3-0", fields)]


class _SpySerializer(JsonEventSerializer):
    def __init__(self) -> None:
        super().__init__(allowed_event_types=[CrossEvent])
        self.deserialized: list[str] = []

    def deserialize(self, data: bytes, event_type: str) -> Any:
        self.deserialized.append(event_type)
        return super().deserialize(data, event_type)


@pytest.mark.asyncio
async def test_event_types_the_module_does_not_listen_to_are_acked_not_dead_lettered(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Several event types can share one target: the module that listens to one of them
    acks the others at DEBUG, without deserializing them or dead-lettering anything."""
    received: list[int] = []

    async def handler(evt: CrossEvent) -> None:
        received.append(evt.value)

    bus = InMemoryEventBus()
    bus.register(CrossEvent, handler)
    broker = FakeConsumerBroker()
    serializer = _SpySerializer()
    consumer = BrokerConsumer(
        broker=broker,
        bus=bus,
        serializer=serializer,
        consumer_name="orders:1",
        group="modulith-orders",
        targets=["shared"],
        poll_block_ms=10,
        reclaim_min_idle_ms=0,
    )
    cross = f"{CrossEvent.__module__}.{CrossEvent.__qualname__}"
    sibling = f"{SiblingCrossEvent.__module__}.{SiblingCrossEvent.__qualname__}"
    mine = broker.deliver(
        "shared", JsonEventSerializer().serialize(CrossEvent(value=1)), {"event_type": cross}
    )
    # An undecodable payload proves the foreign message is never deserialized.
    foreign = [
        broker.deliver("shared", b"not json", {"event_type": sibling}),
        broker.deliver(
            "shared",
            JsonEventSerializer().serialize(SiblingCrossEvent(value=2)),
            {"event_type": sibling},
        ),
    ]

    caplog.set_level(logging.DEBUG, logger="modulith.consumer")
    await consumer.start()
    try:
        await _until(lambda: len(broker.acked) == 3)
    finally:
        await consumer.stop()

    assert received == [1]
    assert broker.dead == []
    assert sorted(mid for _, mid in broker.acked) == sorted([mine, *foreign])
    assert serializer.deserialized == [cross]
    assert [r.levelno for r in caplog.records if sibling in r.getMessage()] == [
        logging.DEBUG,
        logging.DEBUG,
    ]
    assert not [r for r in caplog.records if r.levelno >= logging.WARNING]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "header",
    [b"", b"\xff\xfe", b"nonexistent.module.Ghost"],
    ids=["empty", "undecodable", "unknown-class"],
)
async def test_event_type_header_that_names_no_loaded_class_is_dead_lettered(
    header: bytes,
) -> None:
    broker = FakeConsumerBroker()
    consumer = _make_consumer(broker, InMemoryEventBus(), targets=["t"])

    fields = {b"data": b"{}", b"h:event_type": header}
    await consumer._dispatch_one("t", b"4-0", fields)

    assert broker.dead == [("t", "4-0", fields)]
    assert broker.acked == []


@pytest.mark.asyncio
async def test_alias_name_of_a_listened_class_is_not_acked_unread(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A class moved and re-exported from its old module still answers to the
    old name, which an older producer keeps writing. The name differs from the
    class's own, but it is the class this module listens to, so the message
    must not be acked unread as another module's event. The worker's
    serializer allows each class by its own name only, so the message was
    dead-lettered instead, and a retry re-added it under the same name."""
    legacy = types.ModuleType("legacy_contracts")
    monkeypatch.setattr(legacy, "CrossEvent", CrossEvent, raising=False)
    monkeypatch.setitem(sys.modules, "legacy_contracts", legacy)
    received: list[int] = []

    async def handler(evt: CrossEvent) -> None:
        received.append(evt.value)

    bus = InMemoryEventBus()
    bus.register(CrossEvent, handler)
    broker = FakeConsumerBroker()
    consumer = BrokerConsumer(
        broker=broker,
        bus=bus,
        # As the worker builds it.
        serializer=JsonEventSerializer(allowed_event_types=_runtime.local_event_types(bus)),
        consumer_name="orders:1",
        group="modulith-orders",
        targets=["t"],
    )

    fields = {
        b"data": JsonEventSerializer().serialize(CrossEvent(value=7)),
        b"h:event_type": b"legacy_contracts.CrossEvent",
    }
    await consumer._dispatch_one("t", b"5-0", fields)

    assert received == [7]
    assert broker.acked == [("t", "5-0")]


@pytest.mark.asyncio
async def test_repeated_dispatch_failure_eventually_dead_letters() -> None:
    async def boom(evt: CrossEvent) -> None:
        raise ValueError("listener down")

    bus = InMemoryEventBus()
    bus.register(CrossEvent, boom)
    broker = FakeConsumerBroker()
    consumer = _make_consumer(broker, bus, targets=["t"])

    fqn = f"{CrossEvent.__module__}.{CrossEvent.__qualname__}"
    fields = {
        b"data": JsonEventSerializer().serialize(CrossEvent(value=1)),
        b"h:event_type": fqn.encode(),
    }

    # First failures are NOT acked and NOT dead-lettered (stay pending for retry).
    for _ in range(4):
        await consumer._dispatch_one("t", b"7-0", fields)
    assert broker.dead == []
    assert broker.acked == []
    # The 5th attempt exceeds the cap → dead-lettered.
    await consumer._dispatch_one("t", b"7-0", fields)
    assert broker.dead == [("t", "7-0", fields)]


@pytest.mark.asyncio
async def test_a_failed_attempt_is_one_line_naming_the_listener_and_the_next_try(caplog) -> None:
    async def boom(evt: CrossEvent) -> None:
        raise ValueError("listener down")

    configure(package="hooktest", auto_discover=False)
    _runtime.ensure_bootstrapped()
    bus = InMemoryEventBus()
    bus.register(CrossEvent, boom)
    consumer = _make_consumer(FakeConsumerBroker(), bus, targets=["t"], reclaim_min_idle_ms=30_000)
    fqn = f"{CrossEvent.__module__}.{CrossEvent.__qualname__}"
    fields = {
        b"data": JsonEventSerializer().serialize(CrossEvent(value=1)),
        b"h:event_type": fqn.encode(),
    }

    with caplog.at_level(logging.WARNING, logger="modulith.consumer"):
        for _ in range(5):
            await consumer._dispatch_one("t", b"7-0", fields)

    name = "test_a_failed_attempt_is_one_line_naming_the_listener_and_the_next_try.<locals>.boom"
    notes = [f"attempt {n} of 5, next try in 30 s" for n in range(1, 5)]
    records = [r for r in caplog.records if r.name == "modulith.consumer"]
    assert [(r.getMessage(), bool(r.exc_info)) for r in records[:5]] == [
        (f"listener {__name__}.{name} failed for CrossEvent ({note}): ValueError: listener down", i)
        for note, i in zip(
            [*notes, "attempt 5 of 5, the last one"], [True] + [False] * 4, strict=True
        )
    ]
    [dead_letter] = records[5:]
    assert dead_letter.levelno == logging.ERROR
    assert "delivery 7-0 of " in dead_letter.getMessage()
    assert "dead-lettered after 5 attempt(s): ValueError: listener down" in dead_letter.getMessage()


@pytest.mark.asyncio
async def test_durable_delivery_attempts_survive_consumer_handoff() -> None:
    """Redis delivery metadata, not a worker-local counter, owns the retry budget."""

    class DurableAttemptsBroker(FakeConsumerBroker):
        async def delivery_attempts(
            self, target: str, message_id: str, group: str | None = None
        ) -> int | None:
            assert (target, message_id, group) == ("t", "7-0", "modulith-orders")
            return 5

    async def boom(evt: CrossEvent) -> None:
        raise ValueError("listener down")

    bus = InMemoryEventBus()
    bus.register(CrossEvent, boom)
    broker = DurableAttemptsBroker()
    # This simulates the replacement worker after the original worker has
    # already exhausted Redis's durable delivery count.
    replacement = _make_consumer(broker, bus, targets=["t"])
    fields = {
        b"data": JsonEventSerializer().serialize(CrossEvent(value=1)),
        b"h:event_type": f"{CrossEvent.__module__}.{CrossEvent.__qualname__}".encode(),
    }

    await replacement._dispatch_one("t", b"7-0", fields)

    assert broker.dead == [("t", "7-0", fields)]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "lookup_raises",
    [pytest.param(True, id="raises"), pytest.param(False, id="returns-none")],
)
async def test_failed_dispatch_without_durable_attempts_stays_pending(
    lookup_raises: bool,
) -> None:
    """No durable retry budget to judge: the entry stays pending, neither acked nor dead-lettered.

    ``delivery_attempts`` raises on a broker blip and returns ``None`` once the entry left
    the group's pending list. Reading either as "attempts exhausted" would drop a message
    that a later redelivery could still complete.
    """

    class UnreadableAttemptsBroker(FakeConsumerBroker):
        def __init__(self) -> None:
            super().__init__()
            self.lookups: list[tuple[str, str, str | None]] = []

        async def delivery_attempts(
            self, target: str, message_id: str, group: str | None = None
        ) -> int | None:
            self.lookups.append((target, message_id, group))
            if lookup_raises:
                raise RuntimeError("simulated Redis blip during XPENDING")
            return None

    async def boom(evt: CrossEvent) -> None:
        raise ValueError("listener down")

    bus = InMemoryEventBus()
    bus.register(CrossEvent, boom)
    broker = UnreadableAttemptsBroker()
    consumer = _make_consumer(broker, bus, targets=["t"])
    fields = {
        b"data": JsonEventSerializer().serialize(CrossEvent(value=1)),
        b"h:event_type": f"{CrossEvent.__module__}.{CrossEvent.__qualname__}".encode(),
    }

    await consumer._dispatch_one("t", b"7-0", fields)

    # Without the recorded lookup the local-counter fallback would satisfy the two
    # assertions below as well: it also leaves a first failure pending.
    assert broker.lookups == [("t", "7-0", "modulith-orders")]
    assert broker.dead == []
    assert broker.acked == []


@pytest.mark.asyncio
async def test_start_is_noop_without_targets() -> None:
    broker = FakeConsumerBroker()
    consumer = _make_consumer(broker, InMemoryEventBus(), targets=[])
    await consumer.start()
    assert consumer.health() == ConsumerHealth(ready=True, status="ready")
    await consumer.stop()
    # No groups created, no background task.
    assert broker.groups == []


def test_consumer_targets_are_fully_qualified_event_names() -> None:
    bus = InMemoryEventBus()

    async def handler(evt: CrossEvent) -> None: ...

    bus.register(CrossEvent, handler)
    cfg = Configuration(package="fakeapp", broker="redis-streams")
    targets = consumer_targets(bus, cfg, "orders")
    assert targets == [f"{CrossEvent.__module__}.{CrossEvent.__qualname__}"]


@pytest.mark.parametrize(
    ("subscription_source", "declared_target"),
    [
        ("manifest", "from.manifest"),
        ("config", "from.config"),
        ("listener", "from.listener"),
    ],
)
def test_consumer_targets_use_only_configured_declaration_source(
    subscription_source: str,
    declared_target: str,
) -> None:
    class TargetedEvent:
        __modulith_broker_target__ = "redis-streams:events.custom"

    async def handler(evt: TargetedEvent) -> None: ...

    handler.__modulith_broker_targets__ = ("redis-streams:from.listener",)  # type: ignore[attr-defined]
    bus = InMemoryEventBus()
    bus.register(TargetedEvent, handler)
    manifest_module._manifests["fakeapp.orders"] = Manifest(  # type: ignore[attr-defined]
        package="fakeapp.orders",
        broker_targets=("redis-streams:from.manifest",),
    )
    cfg = Configuration(
        package="fakeapp",
        broker="redis-streams",
        subscription_source=subscription_source,
        subscriptions={"orders": ["redis-streams:from.config"]},
    )

    assert consumer_targets(bus, cfg, "orders") == [
        "events.custom",
        declared_target,
    ]


def test_consumer_targets_deduplicate_without_changing_order() -> None:
    class FirstEvent:
        __modulith_broker_target__ = "redis-streams:events.shared"

    class SecondEvent:
        pass

    async def first_handler(evt: FirstEvent) -> None: ...

    async def second_handler(evt: SecondEvent) -> None: ...

    bus = InMemoryEventBus()
    bus.register(FirstEvent, first_handler)
    bus.register(SecondEvent, second_handler)
    second_fqn = f"{SecondEvent.__module__}.{SecondEvent.__qualname__}"
    cfg = Configuration(
        package="fakeapp",
        broker="redis-streams",
        subscription_source="config",
        subscriptions={
            "orders": [
                f"redis-streams:{second_fqn}",
                "redis-streams:declared",
                "redis-streams:events.shared",
                "redis-streams:declared",
            ]
        },
    )

    assert consumer_targets(bus, cfg, "orders") == [
        "events.shared",
        second_fqn,
        "declared",
    ]


def test_consumer_targets_strip_scheme_and_destination_whitespace() -> None:
    manifest = Manifest(
        package="fakeapp.orders",
        broker_targets=(" redis-streams : events.orders ",),
    )
    manifest_module._manifests["fakeapp.orders"] = manifest  # type: ignore[attr-defined]
    cfg = Configuration(
        package="fakeapp",
        broker="redis-streams",
        subscription_source="manifest",
    )

    assert manifest.broker_targets == ("redis-streams:events.orders",)
    assert consumer_targets(InMemoryEventBus(), cfg, "orders") == ["events.orders"]


@pytest.mark.parametrize(
    "target",
    [
        "kafka:orders",
        "redis-streams:",
        ":orders",
        "orders",
    ],
)
def test_consumer_targets_reject_wrong_or_malformed_static_target(target: str) -> None:
    class TargetedEvent:
        pass

    TargetedEvent.__modulith_broker_target__ = target  # type: ignore[attr-defined]

    async def handler(evt: TargetedEvent) -> None: ...

    bus = InMemoryEventBus()
    bus.register(TargetedEvent, handler)
    cfg = Configuration(package="fakeapp", broker="redis-streams")

    with pytest.raises(ConfigurationError, match="broker target"):
        consumer_targets(bus, cfg, "orders")


@pytest.mark.parametrize(
    "target",
    [
        "kafka:orders",
        "redis-streams:",
        ":orders",
        "orders",
    ],
)
def test_consumer_targets_reject_wrong_or_malformed_declaration(target: str) -> None:
    cfg = Configuration(
        package="fakeapp",
        broker="redis-streams",
        subscription_source="config",
        subscriptions={"orders": [target]},
    )

    with pytest.raises(ConfigurationError, match="broker target"):
        consumer_targets(InMemoryEventBus(), cfg, "orders")


@pytest.mark.asyncio
async def test_reclaim_recovers_pending_on_start() -> None:
    """Crash recovery: messages a crashed peer left pending are reclaimed and
    dispatched on startup (the at-least-once recovery path)."""
    received: list[int] = []

    async def handler(evt: CrossEvent) -> None:
        received.append(evt.value)

    bus = InMemoryEventBus()
    bus.register(CrossEvent, handler)
    broker = FakeConsumerBroker()

    fqn = f"{CrossEvent.__module__}.{CrossEvent.__qualname__}"
    fields = {
        b"data": JsonEventSerializer().serialize(CrossEvent(value=99)),
        b"h:event_type": fqn.encode(),
    }
    broker.pending["t"] = [("5-0", fields)]

    consumer = _make_consumer(broker, bus, targets=["t"])
    await consumer.start()
    try:
        await _until(lambda: received)
    finally:
        await consumer.stop()

    assert received == [99]
    assert ("t", "5-0") in broker.acked


@pytest.mark.asyncio
async def test_reclaim_retries_pending_while_worker_stays_alive() -> None:
    """Live workers must reclaim failed/pending messages after startup too."""
    received: list[int] = []

    async def handler(evt: CrossEvent) -> None:
        received.append(evt.value)

    bus = InMemoryEventBus()
    bus.register(CrossEvent, handler)
    broker = FakeConsumerBroker()

    fqn = f"{CrossEvent.__module__}.{CrossEvent.__qualname__}"
    fields = {
        b"data": JsonEventSerializer().serialize(CrossEvent(value=123)),
        b"h:event_type": fqn.encode(),
    }

    consumer = _make_consumer(broker, bus, targets=["t"])
    await consumer.start()
    try:
        broker.pending["t"] = [("6-0", fields)]
        await _until(lambda: received)
    finally:
        await consumer.stop()

    assert received == [123]
    assert ("t", "6-0") in broker.acked


@pytest.mark.asyncio
async def test_fake_read_caps_delivery_at_count() -> None:
    """Real XREADGROUP delivers at most COUNT entries per call — the old fake
    drained the whole backlog in one read."""
    broker = FakeConsumerBroker()
    for i in range(3):
        broker.deliver("t", f'{{"n": {i}}}'.encode(), {"event_type": "X"})

    [(_t, first)] = await broker.read("t", consumer="c", count=2, block_ms=10)
    assert len(first) == 2  # capped, NOT all 3
    [(_t, second)] = await broker.read("t", consumer="c", count=2, block_ms=10)
    assert len(second) == 1  # the remainder was left queued, not dropped
    assert await broker.read("t", consumer="c", count=2, block_ms=1) == []


@pytest.mark.asyncio
async def test_reclaim_does_not_steal_fresh_in_flight_messages() -> None:
    """The consumer's reclaim must honor min_idle_ms: a
    freshly-delivered message a live peer is still processing is NOT
    redispatched; once idle past the threshold, it is."""
    received: list[int] = []

    async def handler(evt: CrossEvent) -> None:
        received.append(evt.value)

    bus = InMemoryEventBus()
    bus.register(CrossEvent, handler)
    broker = FakeConsumerBroker()

    fqn = f"{CrossEvent.__module__}.{CrossEvent.__qualname__}"
    fields = {
        b"data": JsonEventSerializer().serialize(CrossEvent(value=42)),
        b"h:event_type": fqn.encode(),
    }
    consumer = BrokerConsumer(
        broker=broker,
        bus=bus,
        serializer=JsonEventSerializer(),
        consumer_name="orders:1",
        group="modulith-orders",
        targets=["t"],
        poll_block_ms=10,
        reclaim_min_idle_ms=60_000,  # the production default
    )

    broker.pending["t"] = [("8-0", fields)]
    broker.pending_idle_ms[("t", "8-0")] = 0  # freshly delivered to a live peer
    await reclaim(consumer, "t")
    assert received == []  # NOT stolen from the in-flight peer
    assert broker.acked == []
    assert broker.pending["t"] == [("8-0", fields)]  # still pending

    broker.pending_idle_ms[("t", "8-0")] = 120_000  # now idle past threshold
    await reclaim(consumer, "t")
    assert received == [42]
    assert ("t", "8-0") in broker.acked


@pytest.mark.asyncio
async def test_fake_reclaim_drains_full_idle_backlog_per_call() -> None:
    """The real adapter follows XAUTOCLAIM's cursor until ``0-0`` —
    one ``reclaim()`` call recovers the FULL idle-pending backlog (``count``
    is the adapter-internal page size, not a result cap). The fake mirrors
    that multi-page-drain contract; only entries still fresh (idle below
    ``min_idle_ms``) stay pending."""
    broker = FakeConsumerBroker()
    broker.pending["t"] = [(f"{i}-0", {b"data": b"{}"}) for i in range(1, 4)]
    broker.pending_idle_ms[("t", "3-0")] = 0  # fresh in-flight — NOT claimable

    _cursor, claimed, _deleted = await broker.reclaim("t", consumer="c", min_idle_ms=1_000, count=2)
    # The whole idle backlog comes back in one call, beyond count=2 pages.
    assert [m for m, _ in claimed] == ["1-0", "2-0"]
    # min_idle_ms is still honored: the fresh entry stays pending.
    assert broker.pending["t"] == [("3-0", {b"data": b"{}"})]

    broker.pending["u"] = [(f"{i}-0", {b"data": b"{}"}) for i in range(1, 5)]
    _cursor, claimed, _deleted = await broker.reclaim("u", consumer="c", min_idle_ms=0, count=2)
    assert len(claimed) == 4  # full drain, not a count-capped single page
    assert "u" not in broker.pending


@pytest.mark.asyncio
async def test_reclaim_surfaces_trimmed_pending_ids_as_lost(caplog) -> None:
    """XAUTOCLAIM's third element reports pending ids trimmed out of the
    stream — permanently lost messages. The consumer must
    surface the loss loudly and drop its retry bookkeeping, not dispatch or
    dead-letter them."""
    bus = InMemoryEventBus()
    broker = FakeConsumerBroker()
    consumer = _make_consumer(broker, bus, targets=["t"])
    consumer._attempts[("t", "4-0")] = 3  # stale retry state for the lost id

    broker.lost["t"] = ["4-0"]
    with caplog.at_level("ERROR", logger="modulith.consumer"):
        await reclaim(consumer, "t")

    assert "permanently lost" in caplog.text
    assert "4-0" in caplog.text
    assert ("t", "4-0") not in consumer._attempts  # bookkeeping cleared
    assert broker.acked == []  # a lost message is neither acked...
    assert broker.dead == []  # ...nor dead-lettered — it no longer exists


@pytest.mark.asyncio
async def test_reclaim_survives_nil_claimed_entries() -> None:
    """XAUTOCLAIM on Redis < 7.0 returns nil for pending entries
    deleted from the stream. A nil row must be skipped defensively — the
    entries after it are still reclaimed and dispatched, and the consumer
    does not crash."""
    received: list[int] = []

    async def handler(evt: CrossEvent) -> None:
        received.append(evt.value)

    bus = InMemoryEventBus()
    bus.register(CrossEvent, handler)
    broker = FakeConsumerBroker()

    fqn = f"{CrossEvent.__module__}.{CrossEvent.__qualname__}"
    fields = {
        b"data": JsonEventSerializer().serialize(CrossEvent(value=17)),
        b"h:event_type": fqn.encode(),
    }
    broker.pending["t"] = [None, ("5-0", fields)]  # nil row FIRST, then real work

    consumer = _make_consumer(broker, bus, targets=["t"])
    await reclaim(consumer, "t")  # must not raise

    assert received == [17]  # the entry after the nil row was still dispatched
    assert ("t", "5-0") in broker.acked


@pytest.mark.asyncio
async def test_nil_claimed_entry_is_acked_and_reported_lost_like_redis_7(caplog) -> None:
    """Redis 6.2 reports a pending entry trimmed from the stream as a nil row with
    no id, and leaves it in the pending list for good. The consumer must confirm
    the entry is gone, acknowledge it and log it at ERROR with the text Redis 7's
    deleted-ids element gets."""
    broker = FakeConsumerBroker()
    broker.pending["t"] = [None]
    broker.trimmed["t"] = ["4-0"]
    consumer = _make_consumer(broker, InMemoryEventBus(), targets=["t"])
    consumer._attempts[("t", "4-0")] = 3

    with caplog.at_level("INFO", logger="modulith.consumer"):
        await reclaim(consumer, "t")

    errors = [r for r in caplog.records if r.levelname == "ERROR"]
    assert len(errors) == 1
    assert "permanently lost" in errors[0].getMessage()
    assert "4-0" in errors[0].getMessage()
    assert broker.acked == [("t", "4-0")]
    assert broker.dead == []
    assert ("t", "4-0") not in consumer._attempts


@pytest.mark.asyncio
async def test_entry_that_left_the_pending_list_is_not_described_as_vanished_metadata(
    caplog,
) -> None:
    """``delivery_attempts`` returns None only once the entry left the group's
    pending list: it was acknowledged or dead-lettered, never "left pending"."""

    class GoneFromPendingBroker(FakeConsumerBroker):
        async def delivery_attempts(
            self, target: str, message_id: str, group: str | None = None
        ) -> int | None:
            return None

    async def boom(evt: CrossEvent) -> None:
        raise ValueError("listener down")

    bus = InMemoryEventBus()
    bus.register(CrossEvent, boom)
    consumer = _make_consumer(GoneFromPendingBroker(), bus, targets=["t"])
    fields = {
        b"data": JsonEventSerializer().serialize(CrossEvent(value=1)),
        b"h:event_type": f"{CrossEvent.__module__}.{CrossEvent.__qualname__}".encode(),
    }

    with caplog.at_level("WARNING", logger="modulith.consumer"):
        await consumer._dispatch_one("t", b"7-0", fields)

    assert "no longer in the group's pending list" in caplog.text
    assert "leaving pending" not in caplog.text


@pytest.mark.asyncio
async def test_consumer_loop_stays_alive_across_nil_claimed_entries() -> None:
    """A nil claimed entry during the periodic reclaim must not kill
    the consumer task — later messages are still consumed."""
    received: list[int] = []

    async def handler(evt: CrossEvent) -> None:
        received.append(evt.value)

    bus = InMemoryEventBus()
    bus.register(CrossEvent, handler)
    broker = FakeConsumerBroker()
    broker.pending["t"] = [None]  # startup reclaim hits the nil row

    fqn = f"{CrossEvent.__module__}.{CrossEvent.__qualname__}"
    payload = JsonEventSerializer().serialize(CrossEvent(value=23))

    consumer = _make_consumer(broker, bus, targets=["t"])
    await consumer.start()
    try:
        broker.deliver("t", payload, {"event_type": fqn})
        await _until(lambda: received)
        task = consumer._task
        assert task is not None and not task.done()
    finally:
        await consumer.stop()

    assert received == [23]


@pytest.mark.asyncio
async def test_every_subscribed_stream_is_polled_concurrently() -> None:
    """Idle delivery latency must not scale with the subscribed stream count.

    Each read blocks server-side for up to ``poll_block_ms``, so awaiting the
    targets one after another made an event landing just after its own stream
    was polled wait ``(N-1) * poll_block_ms`` for the cycle to come back
    around. The reads therefore overlap: every stream is in flight at once.
    """

    class ConcurrencyTrackingBroker(FakeConsumerBroker):
        def __init__(self) -> None:
            super().__init__()
            self.inflight = 0
            self.max_inflight = 0

        async def read(self, target: str, **kwargs: Any) -> Any:
            self.inflight += 1
            self.max_inflight = max(self.max_inflight, self.inflight)
            try:
                return await super().read(target, **kwargs)
            finally:
                self.inflight -= 1

    broker = ConcurrencyTrackingBroker()
    consumer = _make_consumer(broker, InMemoryEventBus(), targets=["a", "b", "c"])

    await consumer.start()
    try:
        await _until(lambda: broker.max_inflight == 3)
    finally:
        await consumer.stop()

    assert broker.max_inflight == 3


@pytest.mark.asyncio
async def test_an_idle_stream_does_not_throttle_a_busy_one() -> None:
    """A round dispatches only once every stream's read has returned, so an idle
    stream blocking the full ``poll_block_ms`` capped a busy stream at one
    COUNT-sized batch per block: 10 messages a second on the defaults. A round
    after one that returned entries must not block."""
    received: list[int] = []

    async def handler(evt: CrossEvent) -> None:
        received.append(evt.value)

    bus = InMemoryEventBus()
    bus.register(CrossEvent, handler)
    broker = FakeConsumerBroker()
    fqn = f"{CrossEvent.__module__}.{CrossEvent.__qualname__}"
    serializer = JsonEventSerializer(allowed_event_types=[CrossEvent])
    for value in range(100):
        broker.deliver("busy", serializer.serialize(CrossEvent(value)), {"event_type": fqn})
    consumer = BrokerConsumer(
        broker=broker,
        bus=bus,
        serializer=serializer,
        consumer_name="orders:1",
        group="modulith-orders",
        targets=["busy", "idle"],
        poll_block_ms=500,
    )

    await consumer.start()
    try:
        # Ten COUNT=10 batches: 5 s when every round blocks 0.5 s on "idle".
        await _until(lambda: len(received) == 100, timeout=3.0)
    finally:
        await consumer.stop()

    assert received == list(range(100))


@pytest.mark.asyncio
async def test_consumer_dispatch_fires_the_per_listener_lifecycle_hooks() -> None:
    """A worker process must not be a telemetry blind spot.

    The hookspec scopes ``modulith_on_listener_dispatch`` / ``_error`` /
    ``_complete`` to every ``(event, listener)`` pair unconditionally, but
    dispatching a consumed message straight through ``bus.publish`` bypassed the
    runtime — so every listener invocation in a worker was untraced and a plugin
    using ``modulith_on_listener_error`` for alerting never saw a cross-process
    listener failure. The *publish* hooks stay out: this process did not publish
    the event.
    """

    class _Capture:
        def __init__(self) -> None:
            self.dispatched: list[str] = []
            self.completed: list[str] = []
            self.published: list[Any] = []

        @hookimpl
        def modulith_on_listener_dispatch(
            self, event: Any, listener_name: str, publication: Any
        ) -> None:
            self.dispatched.append(listener_name)

        @hookimpl
        def modulith_on_listener_complete(
            self, event: Any, listener_name: str, publication: Any, exception: Any
        ) -> None:
            self.completed.append(listener_name)

        @hookimpl
        def modulith_after_event_published(self, event: Any, publication: Any) -> None:
            self.published.append(event)

    received: list[int] = []

    async def handler(evt: CrossEvent) -> None:
        received.append(evt.value)

    capture = _Capture()
    broker = FakeConsumerBroker()
    _runtime._reset_for_testing()
    try:
        configure(package="hooktest", auto_discover=False)
        _runtime._extra_plugins.append(capture)
        _runtime.ensure_bootstrapped()

        bus = InMemoryEventBus()
        bus.register(CrossEvent, handler)
        consumer = _make_consumer(broker, bus, targets=["t"])

        fqn = f"{CrossEvent.__module__}.{CrossEvent.__qualname__}"
        fields = {
            b"data": JsonEventSerializer().serialize(CrossEvent(value=5)),
            b"h:event_type": fqn.encode(),
        }
        await consumer._dispatch_one("t", b"1-0", fields)
    finally:
        _runtime._reset_for_testing()

    assert received == [5]
    assert [name.split(".")[-1] for name in capture.dispatched] == ["handler"]
    assert [name.split(".")[-1] for name in capture.completed] == ["handler"]
    assert capture.published == []
    assert broker.acked == [("t", "1-0")]


async def test_read_that_never_completes_degrades_health() -> None:
    class _HungReadBroker(FakeConsumerBroker):
        async def read(self, *args: Any, **kwargs: Any) -> Any:
            await asyncio.Event().wait()

    consumer = _make_consumer(_HungReadBroker(), InMemoryEventBus(), targets=["orders"])
    await consumer.start()
    try:
        assert consumer.health().status == "ready"
        for _ in range(300):
            if consumer.health().status == "degraded":
                break
            await asyncio.sleep(0.01)
        health = consumer.health()
        assert health.status == "degraded"
        assert health.ready is False
        assert "read" in (health.detail or "")
    finally:
        await consumer.stop()


async def test_read_stall_logs_one_warning_per_stall(caplog: pytest.LogCaptureFixture) -> None:
    class _HungReadBroker(FakeConsumerBroker):
        async def read(self, *args: Any, **kwargs: Any) -> Any:
            await asyncio.Event().wait()

    caplog.set_level(logging.WARNING, logger="modulith.consumer")
    consumer = _make_consumer(_HungReadBroker(), InMemoryEventBus(), targets=["orders"])
    await consumer.start()
    try:
        for _ in range(300):
            if consumer.health().status == "degraded":
                break
            await asyncio.sleep(0.01)
        for _ in range(5):
            assert consumer.health().status == "degraded"
        stall_warnings = [
            record
            for record in caplog.records
            if record.levelno == logging.WARNING
            and "no broker read completed" in record.getMessage()
        ]
        assert len(stall_warnings) == 1
    finally:
        await consumer.stop()


async def test_consumer_with_no_targets_is_never_degraded_by_read_progress() -> None:
    consumer = _make_consumer(FakeConsumerBroker(), InMemoryEventBus(), targets=[])
    await consumer.start()
    await asyncio.sleep(1.2)
    assert consumer.health() == ConsumerHealth(ready=True, status="ready")


# ---------------------------------------------------------------------------
# Integration (real Redis) — see the redis_url/redis_client fixtures (conftest)
# ---------------------------------------------------------------------------


@pytest.mark.integration
async def test_integration_publish_then_consume_roundtrip(
    redis_url, redis_client, redis_key_prefix
) -> None:
    """Real Redis: publish to a stream, then the consumer reads, deserializes,
    and dispatches it to a local listener (the genuine cross-process path).
    """
    from modulith.adapters.redis_broker import RedisStreamsBroker

    target = f"{CrossEvent.__module__}.{CrossEvent.__qualname__}"
    broker = RedisStreamsBroker(url=redis_url, stream_prefix=redis_key_prefix, consumer_group="g")

    received: list[int] = []

    async def handler(evt: CrossEvent) -> None:
        received.append(evt.value)

    bus = InMemoryEventBus()
    bus.register(CrossEvent, handler)

    consumer = BrokerConsumer(
        broker=broker,
        bus=bus,
        serializer=JsonEventSerializer(),
        consumer_name="itest:1",
        group="modulith-itest",
        targets=[target],
        poll_block_ms=50,
        reclaim_min_idle_ms=0,
    )
    try:
        await broker.ensure_group(target, "modulith-itest")
        payload = JsonEventSerializer().serialize(CrossEvent(value=7))
        await broker.publish(target, payload, {"event_type": target})

        await consumer.start()
        await _until(lambda: received, timeout=60.0)
    finally:
        await consumer.stop()
        await broker.close()

    assert received == [7]


# ---------------------------------------------------------------------------
# Ownership check before each dispatch of a batch (peer reclaim mid-batch)
# ---------------------------------------------------------------------------


class RenewingConsumerBroker(FakeConsumerBroker):
    """FakeConsumerBroker plus the optional ``renew_claim`` hook.

    ``renew_claim`` answers False for ids in ``taken`` (a peer claimed them)
    and records every call so tests can assert what the consumer handed over.
    """

    def __init__(self) -> None:
        super().__init__()
        self.taken: set[str] = set()
        self.renewed: list[tuple[str, str, str, str]] = []

    async def renew_claim(
        self, target: str, message_id: str, *, consumer: str, group: str | None = None
    ) -> bool:
        self.renewed.append((target, message_id, consumer, group or ""))
        return message_id not in self.taken


def _cross_message(value: int) -> dict[bytes, bytes]:
    fqn = f"{CrossEvent.__module__}.{CrossEvent.__qualname__}"
    return {
        b"data": JsonEventSerializer().serialize(CrossEvent(value=value)),
        b"h:event_type": fqn.encode(),
    }


async def _run_batch(how: str, broker: FakeConsumerBroker, consumer: BrokerConsumer) -> None:
    if how == "read":
        await handle(consumer, "t", await broker.read("t", consumer="orders:1", block_ms=1))
    else:
        await reclaim(consumer, "t")


def _stage_batch(how: str, broker: FakeConsumerBroker, count: int) -> list[str]:
    messages = [_cross_message(n) for n in range(1, count + 1)]
    if how == "read":
        return [
            broker.deliver("t", m[b"data"], {"event_type": m[b"h:event_type"].decode()})
            for m in messages
        ]
    ids = [f"{n}-0" for n in range(1, count + 1)]
    broker.pending["t"] = list(zip(ids, messages, strict=True))
    return ids


@pytest.mark.asyncio
@pytest.mark.parametrize("how", ["read", "reclaim"])
async def test_consumer_renews_each_entry_not_just_claimed_before_dispatching(how: str) -> None:
    """A read renews every entry, the first included, since that renewal is
    what marks an entry started; a reclaim's first entry was just claimed."""
    received: list[int] = []

    async def handler(evt: CrossEvent) -> None:
        received.append(evt.value)

    bus = InMemoryEventBus()
    bus.register(CrossEvent, handler)
    broker = RenewingConsumerBroker()
    ids = _stage_batch(how, broker, 3)
    consumer = _make_consumer(broker, bus, targets=["t"])

    await _run_batch(how, broker, consumer)

    renewed = ids if how == "read" else ids[1:]
    assert received == [1, 2, 3]
    assert broker.renewed == [("t", mid, "orders:1", "modulith-orders") for mid in renewed]


@pytest.mark.asyncio
@pytest.mark.parametrize("how", ["read", "reclaim"])
async def test_consumer_skips_an_entry_a_peer_took_without_acking_it(how: str) -> None:
    received: list[int] = []

    async def handler(evt: CrossEvent) -> None:
        received.append(evt.value)

    bus = InMemoryEventBus()
    bus.register(CrossEvent, handler)
    broker = RenewingConsumerBroker()
    ids = _stage_batch(how, broker, 3)
    broker.taken.add(ids[1])
    consumer = _make_consumer(broker, bus, targets=["t"])

    await _run_batch(how, broker, consumer)

    assert received == [1, 3]
    assert broker.acked == [("t", ids[0]), ("t", ids[2])]
    assert broker.dead == []


@pytest.mark.asyncio
@pytest.mark.parametrize("how", ["read", "reclaim"])
async def test_broker_without_renew_claim_dispatches_every_entry(how: str) -> None:
    received: list[int] = []

    async def handler(evt: CrossEvent) -> None:
        received.append(evt.value)

    bus = InMemoryEventBus()
    bus.register(CrossEvent, handler)
    broker = FakeConsumerBroker()
    ids = _stage_batch(how, broker, 3)
    consumer = _make_consumer(broker, bus, targets=["t"])

    await _run_batch(how, broker, consumer)

    assert received == [1, 2, 3]
    assert broker.acked == [("t", mid) for mid in ids]


@pytest.mark.asyncio
async def test_consumer_leaves_an_entry_pending_when_the_ownership_check_fails() -> None:
    received: list[int] = []

    async def handler(evt: CrossEvent) -> None:
        received.append(evt.value)

    class FailingRenewBroker(RenewingConsumerBroker):
        async def renew_claim(self, *args: Any, **kwargs: Any) -> bool:
            raise ConnectionError("redis down")

    bus = InMemoryEventBus()
    bus.register(CrossEvent, handler)
    broker = FailingRenewBroker()
    _stage_batch("read", broker, 2)
    consumer = _make_consumer(broker, bus, targets=["t"])

    await _run_batch("read", broker, consumer)

    assert received == []
    assert broker.acked == []


# ---------------------------------------------------------------------------
# A reclaimed entry at the delivery cap is dead-lettered before its listener runs
# ---------------------------------------------------------------------------

_CAP = 3
_POISON_TARGET = f"{CrossEvent.__module__}.{CrossEvent.__qualname__}"


class _WorkerKilled(BaseException):
    """Stands in for a listener that takes the whole worker down (``os._exit``).

    A BaseException skips ``dispatch_local``'s ``except Exception`` handling, so
    the entry stays pending exactly as it does when the process dies.
    """


def _as_bytes(value: Any) -> bytes:
    return value if isinstance(value, bytes) else str(value).encode()


class _DeadLetteringFakeRedis(StatefulFakeRedis):
    """StatefulFakeRedis that also runs the dead-letter script.

    It moves the entry to ``<stream>.dead`` and acknowledges the source, which
    is all ``RedisStreamsBroker.dead_letter`` needs from Redis here.
    """

    async def eval(self, script: str, numkeys: int, *keys_and_args: Any) -> int:
        if "XADD" not in script:
            return await super().eval(script, numkeys, *keys_and_args)
        stream, dead_stream, _dedup, group, mid, _maxlen, *rest = keys_and_args
        fields = {_as_bytes(k): _as_bytes(v) for k, v in zip(rest[::2], rest[1::2], strict=True)}
        await self.xadd(dead_stream, fields)
        return await self.xack(stream, group, mid)


async def _publish_then_deliver_once(
    broker: Any, starts: list[int], *, kills_worker: bool, **options: Any
) -> BrokerConsumer:
    """Publish one entry whose listener fails every time; run delivery 1 (XREADGROUP).

    The listener either kills the worker or raises. Deliveries 2.. are the
    caller's reclaims, so ``starts`` logs every listener start across all of them.
    ``options`` are further ``BrokerConsumer`` arguments.
    """

    async def failing(evt: CrossEvent) -> None:
        starts.append(evt.value)
        if kills_worker:
            raise _WorkerKilled
        raise ValueError("listener down")

    bus = InMemoryEventBus()
    bus.register(CrossEvent, failing)
    consumer = BrokerConsumer(
        broker=broker,
        bus=bus,
        serializer=JsonEventSerializer(),
        consumer_name="orders:1",
        group="modulith-orders",
        targets=[_POISON_TARGET],
        poll_block_ms=10,
        max_delivery_attempts=_CAP,
        **{"reclaim_min_idle_ms": 0, **options},
    )
    await broker.ensure_group(_POISON_TARGET, "modulith-orders")
    payload = JsonEventSerializer().serialize(CrossEvent(value=1))
    await broker.publish(_POISON_TARGET, payload, {"event_type": _POISON_TARGET})
    delivered = await broker.read(
        _POISON_TARGET, consumer="orders:1", group="modulith-orders", block_ms=1
    )
    if kills_worker:
        with pytest.raises(_WorkerKilled):
            await handle(consumer, _POISON_TARGET, delivered)
    else:
        await handle(consumer, _POISON_TARGET, delivered)
    return consumer


async def _reclaim_until_it_stops(
    consumer: BrokerConsumer, reclaims: int, *, after_ms: int = 10_000
) -> None:
    """Run ``reclaims`` reclaim cycles, letting a killed worker's death pass.

    Each runs ``after_ms`` after the previous one, by default past the 5 s cap
    on the failure backoff a reclaim waits out.
    """
    client = consumer._broker._client
    for _ in range(reclaims):
        if isinstance(client, StatefulFakeRedis):
            client.advance(after_ms)
        else:
            await asyncio.sleep(after_ms / 1000)
        with contextlib.suppress(_WorkerKilled):
            await reclaim(consumer, _POISON_TARGET)


def _fake_broker() -> tuple[_DeadLetteringFakeRedis, Any]:
    from modulith.adapters.redis_broker import RedisStreamsBroker

    fake = _DeadLetteringFakeRedis()
    return fake, RedisStreamsBroker(client=fake, stream_prefix="p", consumer_group="g")


def _dead_source_ids(fake: _DeadLetteringFakeRedis) -> list[bytes]:
    dead = fake.streams.get(f"p.{_POISON_TARGET}.dead", [])
    return [fields[b"h:source_message_id"] for _mid, fields in dead]


async def test_message_that_kills_the_worker_runs_cap_times_then_is_dead_lettered_unrun() -> None:
    fake, broker = _fake_broker()
    starts: list[int] = []
    consumer = await _publish_then_deliver_once(broker, starts, kills_worker=True)

    await _reclaim_until_it_stops(consumer, 2)  # deliveries 2 and 3: at most the cap, dispatched
    assert starts == [1, 1, 1]
    assert _dead_source_ids(fake) == []

    await reclaim(consumer, _POISON_TARGET)  # delivery 4: past the cap, dead-lettered unrun

    assert starts == [1, 1, 1]
    assert _dead_source_ids(fake) == [b"1-0"]
    assert fake.groups[(f"p.{_POISON_TARGET}", "modulith-orders")]["pel"] == {}
    await reclaim(consumer, _POISON_TARGET)
    assert starts == [1, 1, 1]


async def test_listener_that_raises_runs_cap_times_then_is_dead_lettered() -> None:
    fake, broker = _fake_broker()
    starts: list[int] = []
    consumer = await _publish_then_deliver_once(broker, starts, kills_worker=False)

    await _reclaim_until_it_stops(consumer, 2)  # deliveries 2 and 3

    assert starts == [1, 1, 1]
    assert _dead_source_ids(fake) == [b"1-0"]
    assert fake.groups[(f"p.{_POISON_TARGET}", "modulith-orders")]["pel"] == {}


async def test_message_that_kills_the_worker_does_not_dead_letter_the_entries_read_with_it(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One read hands out three entries to a worker that runs one at a time, and
    the first kills the worker each time it runs. A reclaim claims only the entry
    it is about to run, so the crashes charge that entry alone: it is
    dead-lettered after ``_CAP`` runs. The other two never started before the
    crash, so their reclaim is their first delivery, uncharged and unlogged."""
    # A stalled machine must not make a listener look stuck.
    monkeypatch.setattr("modulith.adapters._stream_dispatch._MIN_LEASE_S", 60.0)
    fake, broker = _fake_broker()
    starts: list[int] = []

    async def listener(evt: CrossEvent) -> None:
        starts.append(evt.value)
        if evt.value == 1:
            raise _WorkerKilled

    bus = InMemoryEventBus()
    bus.register(CrossEvent, listener)
    consumer = BrokerConsumer(
        broker=broker,
        bus=bus,
        serializer=JsonEventSerializer(),
        consumer_name="orders:1",
        group="modulith-orders",
        targets=[_POISON_TARGET],
        poll_block_ms=10,
        reclaim_min_idle_ms=0,
        max_delivery_attempts=_CAP,
        dispatch_concurrency=1,
    )
    await broker.ensure_group(_POISON_TARGET, "modulith-orders")
    for value in (1, 2, 3):
        payload = JsonEventSerializer().serialize(CrossEvent(value=value))
        await broker.publish(_POISON_TARGET, payload, {"event_type": _POISON_TARGET})
    read = await broker.read(_POISON_TARGET, consumer="orders:1", group="modulith-orders")
    with pytest.raises(_WorkerKilled):
        await handle(consumer, _POISON_TARGET, read)

    with caplog.at_level(logging.WARNING, logger="modulith.consumer"):
        await _reclaim_until_it_stops(consumer, _CAP)

    stream = f"p.{_POISON_TARGET}"
    assert starts == [1, 1, 1, 2, 3]
    assert _dead_source_ids(fake) == [b"1-0"]
    assert fake.groups[(stream, "modulith-orders")]["pel"] == {}
    assert [fake.times_delivered[(stream, "modulith-orders", mid)] for mid in (b"2-0", b"3-0")] == [
        1,
        1,
    ]
    ours = [r for r in caplog.records if r.name == "modulith.consumer"]
    charged = [r.getMessage() for r in ours if r.levelno == logging.WARNING]
    assert [message.split()[1] for message in charged] == ["1-0", "1-0"]
    assert charged[0] == (
        f"delivery 1-0 of {_POISON_TARGET} on {_POISON_TARGET} for group modulith-orders "
        "reclaimed without completing (its listener failed, or its consumer crashed or "
        "wedged mid-dispatch); redelivered alone as delivery 2 of 3"
    )
    assert [r.getMessage() for r in ours if r.levelno == logging.ERROR] == [
        f"delivery 1-0 of {_POISON_TARGET} on {_POISON_TARGET} for group modulith-orders "
        "dead-lettered after 3 attempt(s): reclaimed without completing (its listener "
        "failed, or its consumer crashed or wedged mid-dispatch). Fix the cause, then run "
        "`modulith broker dead-letter --retry-all`."
    ]


@pytest.mark.parametrize(
    ("options", "waits_ms"),
    [
        # reclaim_min_idle_ms plus the default 0.05 s x 2^(n-1)
        pytest.param({"reclaim_min_idle_ms": 1000}, (1050, 1100), id="default-backoff"),
        # 1 s, then 2 s capped at 1.5 s
        pytest.param(
            {"retry_backoff_base_seconds": 1.0, "retry_backoff_cap_seconds": 1.5},
            (1000, 1500),
            id="capped",
        ),
    ],
)
async def test_reclaim_waits_out_the_failure_backoff_before_redelivering(
    options: dict[str, Any], waits_ms: tuple[int, ...]
) -> None:
    _fake, broker = _fake_broker()
    starts: list[int] = []
    consumer = await _publish_then_deliver_once(broker, starts, kills_worker=True, **options)

    for runs, wait_ms in enumerate(waits_ms, start=1):
        await _reclaim_until_it_stops(consumer, 1, after_ms=wait_ms - 1)
        assert len(starts) == runs
        await _reclaim_until_it_stops(consumer, 1, after_ms=1)
        assert len(starts) == runs + 1


@pytest.mark.integration
async def test_integration_message_that_kills_the_worker_is_dead_lettered_past_the_cap(
    redis_url, redis_client, redis_key_prefix
) -> None:
    """Real Redis: XAUTOCLAIM's delivery count passes the cap and stops the crash loop."""
    from modulith.adapters.redis_broker import RedisStreamsBroker

    broker = RedisStreamsBroker(url=redis_url, stream_prefix=redis_key_prefix, consumer_group="g")
    starts: list[int] = []
    try:
        consumer = await _publish_then_deliver_once(
            broker,
            starts,
            kills_worker=True,
            retry_backoff_base_seconds=0.01,
            retry_backoff_cap_seconds=0.01,
        )
        await _reclaim_until_it_stops(consumer, 2, after_ms=50)
        assert starts == [1, 1, 1]
        assert await broker.list_dead_letters() == []

        await reclaim(consumer, _POISON_TARGET)

        assert starts == [1, 1, 1]
        [dead] = await broker.list_dead_letters()
        assert dead.attempts == _CAP + 1
        pending = await redis_client.xpending(
            f"{redis_key_prefix}.{_POISON_TARGET}", "modulith-orders"
        )
        assert pending["pending"] == 0
    finally:
        await broker.close()


class _CountedBroker(RenewingConsumerBroker):
    """A consumer broker whose ``delivery_attempts`` answers from ``attempts``."""

    def __init__(self) -> None:
        super().__init__()
        self.attempts: dict[str, int | Exception | None] = {}

    async def delivery_attempts(
        self, target: str, message_id: str, group: str | None = None
    ) -> int | None:
        answer = self.attempts[message_id]
        if isinstance(answer, Exception):
            raise answer
        return answer


async def _reclaim_one_entry(attempts: int | Exception | None) -> tuple[_CountedBroker, list[int]]:
    received: list[int] = []

    async def handler(evt: CrossEvent) -> None:
        received.append(evt.value)

    bus = InMemoryEventBus()
    bus.register(CrossEvent, handler)
    broker = _CountedBroker()
    broker.attempts["1-0"] = attempts
    broker.pending["t"] = [("1-0", _cross_message(1))]
    consumer = _make_consumer(broker, bus, targets=["t"])
    await reclaim(consumer, "t")
    return broker, received


@pytest.mark.parametrize(
    ("attempts", "runs"),
    [
        pytest.param(4, True, id="below-the-cap"),
        pytest.param(5, True, id="at-the-cap"),
        pytest.param(6, False, id="past-the-cap"),
    ],
)
async def test_reclaimed_entry_is_dispatched_until_its_count_passes_the_delivery_cap(
    attempts: int, runs: bool
) -> None:
    broker, received = await _reclaim_one_entry(attempts)

    assert received == ([1] if runs else [])
    assert broker.acked == ([("t", "1-0")] if runs else [])
    assert [mid for _t, mid, _f in broker.dead] == ([] if runs else ["1-0"])


@pytest.mark.parametrize(
    "answer",
    [pytest.param(None, id="no-longer-pending"), pytest.param(OSError("down"), id="lookup-fails")],
)
async def test_reclaimed_entry_with_unreadable_delivery_count_is_left_alone(
    answer: int | Exception | None,
) -> None:
    broker, received = await _reclaim_one_entry(answer)

    assert received == []
    assert broker.acked == []
    assert broker.dead == []


async def test_entry_a_peer_took_is_not_dead_lettered_for_its_delivery_count() -> None:
    received: list[int] = []

    async def handler(evt: CrossEvent) -> None:
        received.append(evt.value)

    bus = InMemoryEventBus()
    bus.register(CrossEvent, handler)
    broker = _CountedBroker()
    broker.taken.add("2-0")
    broker.attempts.update({"1-0": 1, "2-0": 99})
    broker.pending["t"] = [("1-0", _cross_message(1)), ("2-0", _cross_message(2))]
    consumer = _make_consumer(broker, bus, targets=["t"])

    await reclaim(consumer, "t")

    assert received == [1]
    assert broker.dead == []


# ---------------------------------------------------------------------------
# A reclaim whose listing works and whose claim fails backs off
# ---------------------------------------------------------------------------


class _ReadOnlyFakeRedis(_DeadLetteringFakeRedis):
    """While ``read_only``, refuses writes as a demoted Redis master does:
    XPENDING still answers, the claim script and XREADGROUP raise READONLY."""

    def __init__(self) -> None:
        super().__init__()
        self.read_only = False
        self.claimed_at: list[float] = []

    def _refuse(self) -> None:
        from redis.exceptions import ReadOnlyError

        if self.read_only:
            raise ReadOnlyError("You can't write against a read only replica.")

    async def eval(self, script: str, numkeys: int, *keys_and_args: Any) -> Any:
        if "XAUTOCLAIM" in script:
            self.claimed_at.append(time.monotonic())
        self._refuse()
        return await super().eval(script, numkeys, *keys_and_args)

    async def xreadgroup(self, *args: Any, **kwargs: Any) -> list[Any]:
        self._refuse()
        return await super().xreadgroup(*args, **kwargs)


async def test_a_reclaim_whose_claim_keeps_failing_backs_off_and_logs_one_traceback(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """After a failover left the worker on a read-only Redis, an entry a dead
    worker left idle was listed, then its claim failed. The listing reset the
    failure count, so every 0.05 s the claim was retried and logged a traceback."""
    from modulith.adapters.redis_broker import RedisStreamsBroker

    fake = _ReadOnlyFakeRedis()
    broker = RedisStreamsBroker(client=fake, stream_prefix="p", consumer_group="g")
    received: list[int] = []

    async def handler(evt: CrossEvent) -> None:
        received.append(evt.value)

    bus = InMemoryEventBus()
    bus.register(CrossEvent, handler)
    consumer = _make_consumer(broker, bus, targets=[_POISON_TARGET])
    await broker.ensure_group(_POISON_TARGET, "modulith-orders")
    payload = JsonEventSerializer().serialize(CrossEvent(value=1))
    await broker.publish(_POISON_TARGET, payload, {"event_type": _POISON_TARGET})
    await broker.read(_POISON_TARGET, consumer="dead:1", group="modulith-orders", block_ms=1)
    fake.advance(60_000)
    fake.read_only = True
    caplog.set_level(logging.INFO, logger="modulith")

    def recovered() -> list[logging.LogRecord]:
        return [
            r for r in caplog.records if r.getMessage().startswith("the broker answers again after")
        ]

    await consumer.start()
    try:
        await _until(lambda: len(fake.claimed_at) >= 4, timeout=10.0)
        errors = [r for r in caplog.records if r.levelno >= logging.ERROR]
        fake.read_only = False
        # Logged once the claimed entry's listener ran and the reclaim finished.
        await _until(lambda: recovered() != [], timeout=10.0)
    finally:
        await consumer.stop()

    assert [(r.getMessage(), r.exc_info is not None) for r in errors] == [
        (f"could not confirm ownership of 1-0 on {_POISON_TARGET} — leaving it pending", True)
    ]
    # The third failure in a row backs off 0.2 s; at a steady 0.05 s the backoff never grew.
    assert fake.claimed_at[3] - fake.claimed_at[2] >= 0.15
    assert received == [1]
    assert [r.levelno for r in recovered()] == [logging.WARNING]


# ---------------------------------------------------------------------------
# Stopping removes the consumer's own identity from the group
# ---------------------------------------------------------------------------


class _IdentityRecordingBroker(FakeConsumerBroker):
    """Records ``remove_consumer`` calls; a target can fail or hang."""

    def __init__(self, *, failing: frozenset[str] = frozenset(), hang: bool = False) -> None:
        super().__init__()
        self.removed: list[tuple[str, str, str | None]] = []
        self._failing = failing
        self._hang = hang

    async def remove_consumer(
        self, target: str, *, consumer: str, group: str | None = None
    ) -> bool:
        if self._hang:
            await asyncio.Event().wait()
        if target in self._failing:
            raise OSError(f"cannot delete on {target}")
        self.removed.append((target, consumer, group))
        return True


def _redis_consumer(fake: StatefulFakeRedis, name: str, bus: InMemoryEventBus) -> BrokerConsumer:
    from modulith.adapters.redis_broker import RedisStreamsBroker

    return BrokerConsumer(
        broker=RedisStreamsBroker(client=fake, stream_prefix="p", consumer_group="g"),
        bus=bus,
        serializer=JsonEventSerializer(),
        consumer_name=name,
        group="modulith-orders",
        targets=[_POISON_TARGET],
        poll_block_ms=10,
        reclaim_min_idle_ms=0,
    )


def _listed(fake: StatefulFakeRedis) -> set[str]:
    return fake.consumers.get((f"p.{_POISON_TARGET}", "modulith-orders"), set())


async def test_stop_removes_the_idle_consumer_identity_from_the_group() -> None:
    fake = StatefulFakeRedis()
    consumer = _redis_consumer(fake, "orders:1", InMemoryEventBus())
    await consumer.start()
    await _until(lambda: bool(_listed(fake)))  # listed from its first read
    assert _listed(fake) == {"orders:1"}

    await consumer.stop()

    assert _listed(fake) == set()


@pytest.mark.timeout(10)
async def test_the_poll_loop_yields_when_every_read_returns_at_once() -> None:
    """The fake's XREADGROUP answers without waiting, as a read that finds no
    entries or a broker that ignores the block can. The poll loop must still
    give the event loop a turn every round, or nothing else ever runs."""
    fake = StatefulFakeRedis()
    consumer = _redis_consumer(fake, "orders:1", InMemoryEventBus())
    await consumer.start()
    task = consumer._task
    assert task is not None

    await asyncio.sleep(0.2)

    assert not task.done()
    await consumer.stop()


async def test_restarting_under_a_new_name_each_time_leaves_no_identities_behind() -> None:
    fake = StatefulFakeRedis()
    for run in range(3):
        consumer = _redis_consumer(fake, f"orders:{run}", InMemoryEventBus())
        await consumer.start()
        await consumer.stop()

    assert _listed(fake) == set()


async def test_stop_keeps_the_identity_of_a_consumer_that_still_owns_a_pending_entry() -> None:
    """With ``reclaim_min_idle_ms=0`` the listener counts as stuck by the time it
    is cancelled, so its entry is not handed back."""
    fake = StatefulFakeRedis()
    entered = asyncio.Event()

    async def never_finishes(evt: CrossEvent) -> None:
        entered.set()
        await asyncio.Event().wait()

    bus = InMemoryEventBus()
    bus.register(CrossEvent, never_finishes)
    consumer = _redis_consumer(fake, "orders:1", bus)
    await consumer.start()
    payload = JsonEventSerializer().serialize(CrossEvent(value=1))
    await consumer._broker.publish(_POISON_TARGET, payload, {"event_type": _POISON_TARGET})
    await asyncio.wait_for(entered.wait(), timeout=60)

    await consumer.stop()

    assert _listed(fake) == {"orders:1"}
    survivor = _redis_consumer(fake, "orders:2", InMemoryEventBus())
    _cursor, claimed, _deleted = await survivor._broker.reclaim(
        _POISON_TARGET, consumer="orders:2", min_idle_ms=0, group="modulith-orders"
    )
    assert [mid for mid, _fields in claimed] == [b"1-0"]


async def test_a_failure_to_remove_the_identity_is_logged_and_does_not_fail_stop(
    caplog: pytest.LogCaptureFixture,
) -> None:
    class RefusingFakeRedis(StatefulFakeRedis):
        async def xgroup_delconsumer(self, *args: Any) -> int:
            raise ConnectionError("redis went away")

    fake = RefusingFakeRedis()
    consumer = _redis_consumer(fake, "orders:1", InMemoryEventBus())
    await consumer.start()

    with caplog.at_level(logging.WARNING, logger="modulith.consumer"):
        await consumer.stop()

    assert consumer.health() == ConsumerHealth(ready=False, status="stopped")
    [record] = [r for r in caplog.records if "orders:1" in r.getMessage()]
    assert record.levelno == logging.WARNING
    assert _POISON_TARGET in record.getMessage()
    assert "redis went away" in record.getMessage()


async def test_stop_removes_the_identity_on_every_target_even_when_one_fails() -> None:
    broker = _IdentityRecordingBroker(failing=frozenset({"a"}))
    consumer = _make_consumer(broker, InMemoryEventBus(), targets=["a", "b"])
    await consumer.start()

    await consumer.stop()

    assert broker.removed == [("b", "orders:1", "modulith-orders")]


async def test_a_removal_failure_whose_text_cannot_be_produced_is_still_logged(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Logging formatted the error lazily, so the warning line was dropped."""

    class UnprintableRemovalBroker(FakeConsumerBroker):
        async def remove_consumer(
            self, target: str, *, consumer: str, group: str | None = None
        ) -> bool:
            raise _UnprintableError(7)

    consumer = _make_consumer(UnprintableRemovalBroker(), InMemoryEventBus(), targets=["t"])
    await consumer.start()

    with caplog.at_level(logging.WARNING, logger="modulith.consumer"):
        await consumer.stop()

    assert [r.getMessage() for r in caplog.records if "could not remove" in r.msg] == [
        "could not remove consumer 'orders:1' from group 'modulith-orders' on t: "
        "_UnprintableError: _UnprintableError(7)"
    ]


async def test_stop_gives_up_on_a_hung_removal_within_its_shutdown_budget(
    caplog: pytest.LogCaptureFixture,
) -> None:
    broker = _IdentityRecordingBroker(hang=True)
    consumer = _make_consumer(broker, InMemoryEventBus(), targets=["t"])
    consumer._stop_timeout_s = 0.05
    await consumer.start()

    with caplog.at_level(logging.WARNING, logger="modulith.consumer"):
        await asyncio.wait_for(consumer.stop(), timeout=2)

    assert consumer.health() == ConsumerHealth(ready=False, status="stopped")
    assert any("did not finish" in r.getMessage() for r in caplog.records)


async def test_stop_leaves_the_identity_alone_when_the_poll_task_ignored_cancellation() -> None:
    broker = _IdentityRecordingBroker()
    consumer = _make_consumer(broker, InMemoryEventBus(), targets=["t"])
    consumer._stop_timeout_s = 0.02
    release = asyncio.Event()

    async def stubborn() -> None:
        while not release.is_set():
            try:
                await asyncio.sleep(0.01)
            except asyncio.CancelledError:
                continue

    consumer._run = stubborn  # type: ignore[method-assign]
    await consumer.start()
    task = consumer._task
    assert task is not None
    await asyncio.sleep(0.02)

    await consumer.stop()
    release.set()
    await task

    assert broker.removed == []


async def test_stop_without_a_running_loop_removes_nothing() -> None:
    broker = _IdentityRecordingBroker()
    consumer = _make_consumer(broker, InMemoryEventBus(), targets=["t"])

    await consumer.stop()
    await consumer.start()
    await consumer.stop()
    await consumer.stop()

    assert broker.removed == [("t", "orders:1", "modulith-orders")]


def test_is_foreign_event_type_rejects_non_event_stdlib_classes() -> None:
    import subprocess

    from modulith._consumer import is_foreign_event_type

    assert subprocess.Popen is not None
    bus = InMemoryEventBus()
    assert is_foreign_event_type("subprocess.Popen", bus) is False
    assert (
        is_foreign_event_type(
            f"{SiblingCrossEvent.__module__}.{SiblingCrossEvent.__qualname__}", bus
        )
        is True
    )
