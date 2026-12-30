"""BrokerConsumer resilience and Redis broker documentation contracts.

Each test names the failure mode it reproduces. All tests are deterministic:
no wall-clock sleeps as synchronization — loops are driven by injected fakes and
bounded polling helpers (the one timed window, in the backoff test, asserts an
upper bound that timing jitter can only make easier to satisfy).
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from redis.exceptions import ResponseError

from modulith import event, externalized
from modulith._consumer import BrokerConsumer, consumer_targets
from modulith.adapters._polling_consumer import PollingConsumer
from modulith.adapters.shm_broker import ShmBroker, ShmConsumer
from modulith.brokers import BrokerRegistry
from modulith.event_bus import InMemoryEventBus
from modulith.serializers import JsonEventSerializer
from tests.test_redis_broker import reclaim


@event
@dataclass(frozen=True)
class ConsumerEvent:
    value: int


_FQN = f"{ConsumerEvent.__module__}.{ConsumerEvent.__qualname__}"


def _fields_for(value: int) -> dict[bytes, bytes]:
    return {
        b"data": JsonEventSerializer().serialize(ConsumerEvent(value=value)),
        b"h:event_type": _FQN.encode(),
    }


class InjectableBroker:
    """Consumer-surface fake with per-method failure injection.

    ``read`` hands out (and clears) queued messages; ``reclaim`` serves the
    ``pending`` dict and returns the full XAUTOCLAIM 3-tuple including the
    ``deleted`` ids element; ``fail_*`` lists are exceptions raised (popped
    front-first) on the next call of the matching method.
    """

    def __init__(self) -> None:
        self.streams: dict[str, list[tuple[str, dict[bytes, bytes]]]] = {}
        self.pending: dict[str, list[tuple[str, dict[bytes, bytes]]]] = {}
        self.deleted: dict[str, list[bytes]] = {}
        self.groups: list[tuple[str, str]] = []
        self.acked: list[tuple[str, str]] = []
        self.dead: list[tuple[str, str]] = []
        self.read_calls: list[dict[str, Any]] = []
        self.reclaim_calls: int = 0
        self.fail_read: list[Exception] = []
        self.fail_reclaim: list[Exception] = []
        self.fail_ack: list[Exception] = []
        self.fail_dead_letter: list[Exception] = []
        # When True, read/reclaim raise NOGROUP (Redis lost stream/group state)
        # until ensure_group() is called again — mimics a fresh-restarted Redis.
        self.nogroup = False

    def deliver(self, target: str, value: int) -> str:
        mid = f"{len(self.streams.get(target, [])) + 1}-0"
        self.streams.setdefault(target, []).append((mid, _fields_for(value)))
        return mid

    async def ensure_group(self, target: str, group: str | None = None) -> None:
        self.groups.append((target, group or ""))
        self.nogroup = False

    async def read(
        self,
        target: str,
        *,
        consumer: str,
        group: str | None = None,
        count: int = 10,
        block_ms: int = 1000,
    ) -> Any:
        self.read_calls.append({"target": target, "block_ms": block_ms})
        if self.nogroup:
            raise RuntimeError(f"NOGROUP No such key '{target}' or consumer group 'g'")
        if self.fail_read:
            raise self.fail_read.pop(0)
        queued = self.streams.get(target, [])
        if not queued:
            await asyncio.sleep(block_ms / 1000)
            return []
        self.streams[target] = []
        return [(target, queued)]

    async def ack(self, target: str, message_id: str, group: str | None = None) -> None:
        if self.fail_ack:
            raise self.fail_ack.pop(0)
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
        self.reclaim_calls += 1
        if self.nogroup:
            raise RuntimeError(f"NOGROUP No such key '{target}' or consumer group 'g'")
        if self.fail_reclaim:
            raise self.fail_reclaim.pop(0)
        return (b"0-0", self.pending.pop(target, []), self.deleted.pop(target, []))

    async def dead_letter(
        self, target: str, message_id: str, fields: dict[bytes, bytes], group: str | None = None
    ) -> None:
        if self.fail_dead_letter:
            raise self.fail_dead_letter.pop(0)
        self.dead.append((target, message_id))


async def _until(predicate: Any, *, timeout: float = 60.0, interval: float = 0.01) -> None:
    """Poll until ``predicate()`` is truthy; raise TimeoutError past ``timeout``.

    Raising (rather than returning silently) makes the poll itself the failure
    point instead of deferring to a later assert; the deadline is loop-clock
    based so delayed wakeups still terminate the wait.
    """
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not predicate():
        if loop.time() >= deadline:
            raise TimeoutError(f"condition not met within {timeout}s: {predicate}")
        await asyncio.sleep(interval)


def _make_consumer(
    broker: Any,
    bus: InMemoryEventBus | None = None,
    *,
    targets: list[str],
    poll_block_ms: int = 10,
) -> BrokerConsumer:
    return BrokerConsumer(
        broker=broker,
        bus=bus or InMemoryEventBus(),
        serializer=JsonEventSerializer(),
        consumer_name="g05:1",
        group="modulith-g05",
        targets=targets,
        poll_block_ms=poll_block_ms,
        reclaim_min_idle_ms=0,
    )


# ---------------------------------------------------------------------------
# XAUTOCLAIM's deleted-ids element must be surfaced, not discarded
# ---------------------------------------------------------------------------


async def test_reclaim_surfaces_deleted_pending_messages(caplog) -> None:
    """A still-pending message trimmed out of the stream (MAXLEN)
    is reported by XAUTOCLAIM's 3rd tuple element ('deleted'). The consumer
    must log the permanent loss at ERROR with target + ids — previously
    result[2] was silently discarded and the data loss was invisible."""
    broker = InjectableBroker()
    broker.deleted["t"] = [b"1783798103847-0"]
    consumer = _make_consumer(broker, targets=["t"])

    with caplog.at_level(logging.ERROR, logger="modulith.consumer"):
        await reclaim(consumer, "t")

    loss_records = [
        r
        for r in caplog.records
        if r.levelno >= logging.ERROR and "1783798103847-0" in r.getMessage()
    ]
    assert loss_records, "trimmed-while-pending message loss must be logged at ERROR"
    assert any("t" in r.getMessage() for r in loss_records)


# ---------------------------------------------------------------------------
# Attempt counters must be keyed by (target, id), not id alone
# ---------------------------------------------------------------------------


async def test_attempt_counters_do_not_leak_across_targets() -> None:
    """Redis stream ids are stream-local, so two different targets
    can carry the identical message id. A message failing on target t1 must
    not inherit/contaminate the retry counter of an id-colliding message on
    target t2 — previously the shared mid-only key dead-lettered t2's message
    on its FIRST failure."""

    async def boom(evt: ConsumerEvent) -> None:
        raise ValueError("listener down")

    bus = InMemoryEventBus()
    bus.register(ConsumerEvent, boom)
    broker = InjectableBroker()
    consumer = _make_consumer(broker, bus, targets=["t1", "t2"])

    fields = _fields_for(1)
    # 4 failures on t1 under id 1-0 — one short of the dead-letter cap.
    for _ in range(4):
        await consumer._dispatch_one("t1", b"1-0", fields)
    assert broker.dead == []

    # First failure of a DIFFERENT stream's message with the SAME id: must
    # NOT be dead-lettered (its own attempt count is 1, not 5).
    await consumer._dispatch_one("t2", b"1-0", _fields_for(2))
    assert broker.dead == [], "t2's first failure must not inherit t1's attempt count"

    # And t1's own 5th failure still dead-letters t1 (cap preserved per target).
    await consumer._dispatch_one("t1", b"1-0", fields)
    assert broker.dead == [("t1", "1-0")]


# ---------------------------------------------------------------------------
# A broker-side ack()/dead_letter() blip must not kill the loop
# ---------------------------------------------------------------------------


async def test_ack_failure_does_not_kill_consumer_loop() -> None:
    """An exception from broker.ack() propagated out of the task and
    permanently, silently killed the whole consumer loop. It must instead be
    logged and degrade to 'message stays pending, retried later'."""
    received: list[int] = []

    async def handler(evt: ConsumerEvent) -> None:
        received.append(evt.value)

    bus = InMemoryEventBus()
    bus.register(ConsumerEvent, handler)
    broker = InjectableBroker()
    broker.fail_ack.append(ConnectionError("redis briefly down at ack time"))
    consumer = _make_consumer(broker, bus, targets=["t"])

    broker.deliver("t", 1)
    await consumer.start()
    try:
        await _until(lambda: received == [1])
        assert consumer._task is not None and not consumer._task.done(), (
            "consumer task must survive an ack() failure"
        )
        # A brand-new healthy message on the same stream is still consumed.
        broker.deliver("t", 2)
        await _until(lambda: received == [1, 2])
    finally:
        await consumer.stop()

    assert received == [1, 2]


async def test_dead_letter_failure_does_not_kill_consumer_loop() -> None:
    """An exception from broker.dead_letter() (poison-message path)
    killed the loop the same way. It must be logged and the loop must keep
    consuming subsequent messages."""
    received: list[int] = []

    async def handler(evt: ConsumerEvent) -> None:
        received.append(evt.value)

    bus = InMemoryEventBus()
    bus.register(ConsumerEvent, handler)
    broker = InjectableBroker()
    broker.fail_dead_letter.append(ConnectionError("redis briefly down at DLQ-write time"))
    consumer = _make_consumer(broker, bus, targets=["t"])

    # Poison: missing h:event_type header → dead_letter() is invoked and raises.
    broker.streams.setdefault("t", []).append(("1-0", {b"data": b"{}"}))
    await consumer.start()
    try:
        await _until(lambda: broker.read_calls)
        broker.deliver("t", 2)
        await _until(lambda: received == [2])
        assert consumer._task is not None and not consumer._task.done(), (
            "consumer task must survive a dead_letter() failure"
        )
    finally:
        await consumer.stop()

    assert received == [2]


async def test_stop_does_not_reraise_non_cancelled_task_death() -> None:
    """Companion to the ack/dead_letter cases: stop() only swallowed
    CancelledError, so calling stop() on a consumer whose task had already died
    with a real exception re-raised that exception at shutdown time. stop() must
    never raise."""
    broker = InjectableBroker()
    consumer = _make_consumer(broker, targets=["t"])

    async def _dies() -> None:
        raise ConnectionError("task already dead")

    consumer._task = asyncio.create_task(_dies())
    await asyncio.sleep(0)  # let the task run to its exception
    await consumer.stop()  # must not raise
    assert consumer._task is None


# ---------------------------------------------------------------------------
# A listener raising CancelledError must not end the poll loop
# ---------------------------------------------------------------------------


async def test_listener_raising_cancelled_error_does_not_end_the_poll_loop() -> None:
    """A listener can raise CancelledError itself, by awaiting a future that
    something else cancelled. That escaped ``except Exception`` and ended the
    poll loop for good, silently, though nobody stopped the consumer. It must
    count as a failed delivery, left pending, while the loop keeps consuming."""
    received: list[int] = []

    async def handler(evt: ConsumerEvent) -> None:
        received.append(evt.value)
        if evt.value == 1:
            helper = asyncio.get_running_loop().create_future()
            helper.cancel()
            await helper

    bus = InMemoryEventBus()
    bus.register(ConsumerEvent, handler)
    broker = InjectableBroker()
    consumer = _make_consumer(broker, bus, targets=["t"])
    broker.deliver("t", 1)
    broker.deliver("t", 2)

    await consumer.start()
    try:
        await _until(lambda: ("t", "2-0") in broker.acked)
        assert consumer.health().status == "ready"
    finally:
        await consumer.stop()

    assert received == [1, 2]
    assert ("t", "1-0") not in broker.acked, "a failed delivery stays pending for reclaim"
    assert broker.dead == []


async def test_stop_still_cancels_a_running_listener() -> None:
    """The listener-raised cancel is told apart from stop(): cancelling the
    loop while a listener runs still ends it, without acking the message."""
    started = asyncio.Event()

    async def handler(evt: ConsumerEvent) -> None:
        started.set()
        await asyncio.Event().wait()

    bus = InMemoryEventBus()
    bus.register(ConsumerEvent, handler)
    broker = InjectableBroker()
    consumer = _make_consumer(broker, bus, targets=["t"])
    broker.deliver("t", 1)

    await consumer.start()
    task = consumer._task
    assert task is not None
    await asyncio.wait_for(started.wait(), timeout=2.0)
    await consumer.stop()

    assert task.cancelled()
    assert broker.acked == []
    assert broker.dead == []


async def test_second_start_does_not_launch_a_second_poll_loop() -> None:
    """start() had no already-started guard: a second call launched another
    poll loop beside the first, reading and dispatching the same streams."""

    class InflightBroker(InjectableBroker):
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

    broker = InflightBroker()
    consumer = _make_consumer(broker, targets=["t"])

    await consumer.start()
    first = consumer._task
    try:
        await consumer.start()
        await _until(lambda: len(broker.read_calls) >= 5)
        assert consumer._task is first
    finally:
        await consumer.stop()

    assert broker.max_inflight == 1


async def test_overlapping_starts_launch_one_poll_loop_that_stop_ends() -> None:
    """The guard reads ``_task``, which start() sets only after awaiting the
    consumer groups, so two overlapping calls each launched a poll loop, and
    stop() neither cancelled nor awaited the first one."""

    class SlowGroupBroker(InjectableBroker):
        def __init__(self) -> None:
            super().__init__()
            self.inflight = 0
            self.max_inflight = 0

        async def ensure_group(self, target: str, group: str | None = None) -> None:
            await asyncio.sleep(0.01)
            await super().ensure_group(target, group)

        async def read(self, target: str, **kwargs: Any) -> Any:
            self.inflight += 1
            self.max_inflight = max(self.max_inflight, self.inflight)
            try:
                return await super().read(target, **kwargs)
            finally:
                self.inflight -= 1

    broker = SlowGroupBroker()
    consumer = _make_consumer(broker, targets=["t"])

    await asyncio.gather(consumer.start(), consumer.start())
    await _until(lambda: len(broker.read_calls) >= 5)
    await consumer.stop()

    assert broker.max_inflight == 1
    assert broker.inflight == 0


class _SlowGroupBroker(InjectableBroker):
    async def ensure_group(self, target: str, group: str | None = None) -> None:
        await asyncio.sleep(0.02)
        await super().ensure_group(target, group)


async def test_a_stop_during_overlapping_starts_leaves_no_poll_loop() -> None:
    """start(), start(), then stop() while the first awaits the consumer group:
    the second start, held behind the first, launched a loop after stop()
    returned, and health said "failed"."""
    consumer = _make_consumer(_SlowGroupBroker(), targets=["t"])

    starts = [asyncio.create_task(consumer.start()) for _ in range(2)]
    await asyncio.sleep(0.005)
    await consumer.stop()
    await asyncio.gather(*starts)
    await asyncio.sleep(0.05)

    assert consumer._task is None
    assert consumer.health().status == "stopped"


def test_overlapping_starts_work_again_under_a_new_event_loop() -> None:
    """The start lock bound itself to the first loop it waited on, so
    overlapping starts under a second ``asyncio.run`` raised RuntimeError."""
    consumer = _make_consumer(_SlowGroupBroker(), targets=["t"])

    async def overlapping_starts_then_stop() -> None:
        await asyncio.gather(consumer.start(), consumer.start())
        await consumer.stop()

    asyncio.run(overlapping_starts_then_stop())
    asyncio.run(overlapping_starts_then_stop())

    assert consumer.health().status == "stopped"


# ---------------------------------------------------------------------------
# NOGROUP must trigger group re-creation, not a permanent stall
# ---------------------------------------------------------------------------


async def test_nogroup_triggers_group_recreation_and_recovery() -> None:
    """ensure_group() was invoked exactly once at start(); when Redis
    lost stream/group state and came back fresh (e.g. crash without a snapshot),
    every subsequent read()/reclaim() failed forever with NOGROUP and the
    consumer silently never delivered another message. On NOGROUP the consumer
    must re-issue ensure_group and resume consuming."""
    received: list[int] = []

    async def handler(evt: ConsumerEvent) -> None:
        received.append(evt.value)

    bus = InMemoryEventBus()
    bus.register(ConsumerEvent, handler)
    broker = InjectableBroker()
    consumer = _make_consumer(broker, bus, targets=["t"])

    await consumer.start()
    try:
        # Redis loses all state and recovers empty; a producer publishes again.
        broker.nogroup = True
        broker.deliver("t", 42)
        await _until(lambda: received == [42])
    finally:
        await consumer.stop()

    assert received == [42], "consumer must recover from NOGROUP and keep delivering"
    # start() created the group once; NOGROUP recovery must re-create it.
    assert len(broker.groups) >= 2


async def test_nogroup_on_every_stream_recreates_every_group() -> None:
    class FlushedBroker(InjectableBroker):
        async def read(self, target: str, **kwargs: Any) -> Any:
            # As in Redis, a stream's read fails until its group is created again.
            if not any(stream == target for stream, _group in self.groups):
                raise RuntimeError(f"NOGROUP No such key '{target}' or consumer group")
            return await super().read(target, **kwargs)

    received: list[int] = []

    async def handler(evt: ConsumerEvent) -> None:
        received.append(evt.value)

    bus = InMemoryEventBus()
    bus.register(ConsumerEvent, handler)
    broker = FlushedBroker()
    consumer = _make_consumer(broker, bus, targets=["a", "b"])

    await consumer.start()
    try:
        broker.groups.clear()
        await _until(lambda: len(broker.groups) == 2)
        broker.deliver("b", 7)
        await _until(lambda: received == [7])
    finally:
        await consumer.stop()

    assert sorted(broker.groups) == [("a", "modulith-g05"), ("b", "modulith-g05")]


# ---------------------------------------------------------------------------
# Broker outage must back off, not busy-spin (~281 failures/sec)
# ---------------------------------------------------------------------------


async def test_broker_outage_backs_off_instead_of_busy_spinning() -> None:
    """With the broker down, read()/reclaim() failures retried with
    zero backoff (~281 failures/sec measured against a killed Redis). Worse,
    when the broker raised synchronously the loop never yielded to the event
    loop at all, starving every other coroutine. With capped exponential
    backoff, a 0.4s outage window must see only a handful of broker calls —
    and the sibling coroutine (this test) must keep getting scheduled."""
    broker = InjectableBroker()
    broker.fail_read = [ConnectionError("connection refused")] * 1000
    broker.fail_reclaim = [ConnectionError("connection refused")] * 1000
    consumer = _make_consumer(broker, targets=["t"])

    await consumer.start()
    try:
        # This sleep only completes if the consumer loop yields (no starvation).
        await asyncio.sleep(0.4)
        attempts = len(broker.read_calls) + broker.reclaim_calls
        # Unbounded spin produced thousands of calls in a comparable window;
        # exponential backoff (base 0.05s) allows ~5-6. Generous 2x headroom —
        # scheduling jitter can only lengthen sleeps, i.e. REDUCE the count.
        assert attempts <= 12, f"busy-retry spin: {attempts} broker calls in 0.4s"
        # The loop must keep retrying during the outage.
        await _until(lambda: len(broker.read_calls) + broker.reclaim_calls >= 2)
        assert consumer._task is not None and not consumer._task.done(), (
            "consumer task must survive a sustained broker outage"
        )
    finally:
        await consumer.stop()


_WRONGTYPE = "WRONGTYPE Operation against a key holding the wrong kind of value"


class _BrokenStreamBroker(InjectableBroker):
    """Every read and reclaim of a stream in ``broken`` fails, as for a Redis
    key that holds no stream."""

    def __init__(
        self, *broken: str, error: Callable[[], Exception] = lambda: RuntimeError(_WRONGTYPE)
    ) -> None:
        super().__init__()
        self.broken = set(broken)
        self.broken_calls = 0
        self.error = error

    def _check(self, target: str) -> None:
        if target in self.broken:
            self.broken_calls += 1
            raise self.error()

    async def read(self, target: str, **kwargs: Any) -> Any:
        self._check(target)
        return await super().read(target, **kwargs)

    async def reclaim(self, target: str, **kwargs: Any) -> Any:
        self._check(target)
        return await super().reclaim(target, **kwargs)


async def test_a_broken_stream_backs_off_on_its_own_while_its_neighbour_keeps_reading() -> None:
    """Every round, the broken stream's reclaim and read each failed and slept
    the backoff inside the round, and the healthy stream's successes reset the
    shared failure count, so the backoff never grew: on real Redis a busy
    neighbour drained at 55/s instead of 373-821/s."""
    broker = _BrokenStreamBroker("b")
    consumer = _make_consumer(broker, targets=["a", "b"])

    await consumer.start()
    try:
        await _until(
            lambda: sum(call["target"] == "a" for call in broker.read_calls) >= 20, timeout=10.0
        )
        broken_calls = broker.broken_calls
    finally:
        await consumer.stop()

    # A read of the idle stream a waits its 10 ms block; b, backing off from
    # 0.05 s doubling, is tried a handful of times meanwhile, not twice a round.
    assert broken_calls <= 10


@pytest.mark.parametrize(
    ("error", "said"),
    [
        (lambda: ResponseError(_WRONGTYPE), f"failed for b: ResponseError: {_WRONGTYPE} ("),
        # An error with no message is named once, not "TimeoutError: TimeoutError".
        (TimeoutError, "failed for b: TimeoutError ("),
    ],
)
async def test_a_broken_stream_logs_one_traceback_then_a_summary_per_interval(
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
    error: Callable[[], Exception],
    said: str,
) -> None:
    """The broken stream logged an ERROR with a traceback about 11 times a second."""
    import modulith.adapters._consumer_protocol as consumer_protocol

    received: list[int] = []

    async def handler(evt: ConsumerEvent) -> None:
        received.append(evt.value)

    bus = InMemoryEventBus()
    bus.register(ConsumerEvent, handler)
    broker = _BrokenStreamBroker("b", error=error)
    consumer = _make_consumer(broker, bus, targets=["a", "b"])
    caplog.set_level(logging.INFO, logger="modulith")

    def about_b(level: int) -> list[logging.LogRecord]:
        return [r for r in caplog.records if r.levelno == level and "for b" in r.getMessage()]

    def recovery_messages() -> list[logging.LogRecord]:
        return [r for r in caplog.records if "answers again" in r.getMessage()]

    await consumer.start()
    try:
        await _until(lambda: broker.broken_calls >= 4, timeout=10.0)
        [first] = about_b(logging.ERROR)
        assert first.exc_info is not None

        assert about_b(logging.WARNING) == []
        monkeypatch.setattr(consumer_protocol, "_OUTAGE_REPEAT_S", 0.0)
        await _until(lambda: about_b(logging.WARNING) != [], timeout=10.0)
        summary = about_b(logging.WARNING)[0]
        assert summary.exc_info is None
        assert said in summary.getMessage()
        assert "calls failed in the last" in summary.getMessage()
        assert about_b(logging.ERROR) == [first]

        broker.broken.clear()
        broker.deliver("b", 7)
        # A successful read can deliver the message before the next reclaim.
        # Both operations must recover before the consumer logs the all-clear.
        await _until(lambda: received == [7] and bool(recovery_messages()), timeout=10.0)
    finally:
        await consumer.stop()

    [recovered] = recovery_messages()
    assert recovered.levelno == logging.WARNING


# ---------------------------------------------------------------------------
# BLOCK 0 must never reach a real broker (blocks forever)
# ---------------------------------------------------------------------------


async def test_nonpositive_poll_block_ms_is_clamped() -> None:
    """Real Redis treats XREADGROUP BLOCK 0 as 'block forever
    awaiting new entries' (the test fakes modeled the opposite: an immediate
    empty return). A non-positive poll_block_ms must be clamped before it
    reaches the broker so a real worker can never hang indefinitely."""
    received: list[int] = []

    async def handler(evt: ConsumerEvent) -> None:
        received.append(evt.value)

    bus = InMemoryEventBus()
    bus.register(ConsumerEvent, handler)
    broker = InjectableBroker()
    consumer = _make_consumer(broker, bus, targets=["t"], poll_block_ms=0)

    broker.deliver("t", 1)
    await consumer.start()
    try:
        await _until(lambda: received == [1])
    finally:
        await consumer.stop()

    assert broker.read_calls, "consumer must have polled the broker"
    assert all(call["block_ms"] >= 1 for call in broker.read_calls), (
        "BLOCK 0 must never reach the broker"
    )


# ---------------------------------------------------------------------------
# PollingConsumer: idle backoff must never narrow below the configured poll
# interval, and its configured max_attempts must reach claim_batch()
# ---------------------------------------------------------------------------


class FakePollingBroker:
    """PollingBroker-conforming fake recording every claim_batch() call."""

    def __init__(self) -> None:
        self.claim_batch_calls: list[dict[str, Any]] = []

    async def subscribe(self, targets: list[str], group: str) -> None:
        return None

    async def stale_targets(
        self, group: str, targets: list[str] | tuple[str, ...]
    ) -> dict[str, int]:
        return {}

    async def claim_batch(
        self,
        group: str,
        *,
        batch_size: int,
        consumer_name: str,
        reclaim_stale_seconds: float,
        max_attempts: int | None = None,
        targets: list[str] | tuple[str, ...] | None = None,
        exclude_ids: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        self.claim_batch_calls.append(
            {
                "group": group,
                "batch_size": batch_size,
                "consumer_name": consumer_name,
                "reclaim_stale_seconds": reclaim_stale_seconds,
                "max_attempts": max_attempts,
            }
        )
        return []

    async def renew_claims(
        self, row_ids: list[str], *, consumer_name: str, start_dispatch: bool = False
    ) -> int:
        return 0

    async def ack(self, row_id: str, *, consumer_name: str) -> None:
        return None

    async def fail(self, row_id: str, error: str, *, consumer_name: str, max_attempts: int) -> bool:
        return True

    async def dead_letter(self, row_id: str, error: str, *, consumer_name: str) -> None:
        return None

    async def prune(
        self, *, retention_age_seconds: float | None, retention_count: int | None
    ) -> int:
        return 0


def _make_polling_consumer(
    broker: FakePollingBroker,
    *,
    poll_interval_s: float,
    max_attempts: int,
    idle_wait: Any,
    bus: InMemoryEventBus | None = None,
    serializer: JsonEventSerializer | None = None,
) -> PollingConsumer:
    return PollingConsumer(
        broker=broker,
        bus=bus or InMemoryEventBus(),
        serializer=serializer if serializer is not None else JsonEventSerializer(),
        consumer_name="worker-1",
        group="workers",
        targets=["t"],
        poll_interval_s=poll_interval_s,
        batch_size=10,
        dispatch_concurrency=1,
        max_attempts=max_attempts,
        reclaim_stale_seconds=30.0,
        prune_interval_s=None,
        retention_age_seconds=None,
        retention_count=None,
        logger=logging.getLogger("test.polling_consumer"),
        scheme="fake",
        idle_backoff=True,
        idle_wait=idle_wait,
    )


async def test_idle_backoff_never_narrows_below_configured_poll_interval() -> None:
    """The clamp applied ``_IDLE_BACKOFF_CAP_S=0.5`` to the BASE interval too,
    so a configured poll_interval_ms >= 500 was silently narrowed to 0.5s on
    the very first idle poll instead of only capping backoff GROWTH above the
    configured cadence."""
    delays: list[float] = []

    async def fake_idle_wait(delay: float) -> None:
        delays.append(delay)
        await asyncio.sleep(0)

    broker = FakePollingBroker()
    consumer = _make_polling_consumer(
        broker, poll_interval_s=5.0, max_attempts=3, idle_wait=fake_idle_wait
    )

    await consumer.start()
    try:
        await _until(lambda: len(delays) >= 1)
    finally:
        await consumer.stop()

    assert delays[0] >= 5.0, (
        f"first idle wait must honor the configured 5s poll interval, got {delays[0]}"
    )


async def test_polling_consumer_passes_max_attempts_to_claim_batch() -> None:
    """PollingConsumer already tracks ``max_attempts`` for dispatch-failure
    dead-lettering (_delivery_dispatch.py's fail() call), but nothing wired
    it into claim_batch() -- so a broker's reclaim-time cap (db_broker's
    claim_batch ``max_attempts`` kwarg) never saw the consumer's configured
    value and stayed permanently inert."""
    broker = FakePollingBroker()

    async def fake_idle_wait(delay: float) -> None:
        await asyncio.sleep(0)

    consumer = _make_polling_consumer(
        broker, poll_interval_s=0.01, max_attempts=7, idle_wait=fake_idle_wait
    )

    await consumer.start()
    try:
        await _until(lambda: broker.claim_batch_calls)
    finally:
        await consumer.stop()

    assert broker.claim_batch_calls[0]["max_attempts"] == 7


async def test_overlapping_polling_starts_launch_one_poll_loop_that_stop_ends() -> None:
    """As for BrokerConsumer: start() sets ``_task`` only after awaiting the
    subscription, so two overlapping calls each launched a poll loop, and
    stop() neither cancelled nor awaited the first one."""

    class SlowSubscribeBroker(FakePollingBroker):
        def __init__(self) -> None:
            super().__init__()
            self.inflight = 0
            self.max_inflight = 0

        async def subscribe(self, targets: list[str], group: str) -> None:
            await asyncio.sleep(0.01)

        async def claim_batch(self, group: str, **kwargs: Any) -> list[dict[str, Any]]:
            self.inflight += 1
            self.max_inflight = max(self.max_inflight, self.inflight)
            try:
                await asyncio.sleep(0.005)
                return await super().claim_batch(group, **kwargs)
            finally:
                self.inflight -= 1

    async def idle_wait(delay: float) -> None:
        await asyncio.sleep(0.001)

    broker = SlowSubscribeBroker()
    consumer = _make_polling_consumer(
        broker, poll_interval_s=0.01, max_attempts=3, idle_wait=idle_wait
    )

    await asyncio.gather(consumer.start(), consumer.start())
    await _until(lambda: len(broker.claim_batch_calls) >= 5)
    await consumer.stop()

    assert broker.max_inflight == 1
    assert broker.inflight == 0


class _SlowSubscribeBroker(FakePollingBroker):
    async def subscribe(self, targets: list[str], group: str) -> None:
        await asyncio.sleep(0.02)


async def _short_idle_wait(delay: float) -> None:
    await asyncio.sleep(0.001)


async def test_a_stop_during_overlapping_polling_starts_leaves_no_poll_loop() -> None:
    """As for BrokerConsumer: a stop() while the first of two starts awaited
    the subscription left the second one's loop running."""
    consumer = _make_polling_consumer(
        _SlowSubscribeBroker(), poll_interval_s=0.01, max_attempts=3, idle_wait=_short_idle_wait
    )

    starts = [asyncio.create_task(consumer.start()) for _ in range(2)]
    await asyncio.sleep(0.005)
    await consumer.stop()
    await asyncio.gather(*starts)
    await asyncio.sleep(0.05)

    assert consumer._task is None
    assert consumer.health().status == "stopped"


def test_overlapping_polling_starts_work_again_under_a_new_event_loop() -> None:
    consumer = _make_polling_consumer(
        _SlowSubscribeBroker(), poll_interval_s=0.01, max_attempts=3, idle_wait=_short_idle_wait
    )

    async def overlapping_starts_then_stop() -> None:
        await asyncio.gather(consumer.start(), consumer.start())
        await consumer.stop()

    asyncio.run(overlapping_starts_then_stop())
    asyncio.run(overlapping_starts_then_stop())

    assert consumer.health().status == "stopped"


@pytest.mark.parametrize("kind", ["broker", "polling"])
async def test_a_start_right_after_stop_waits_for_it_and_starts_a_fresh_loop(kind: str) -> None:
    """A start() called while stop() still waited for the old poll loop to
    unwind found that loop, returned as if it were running, and stop() then
    cleared it: no loop ran, though the last call was start()."""
    if kind == "broker":
        broker: Any = InjectableBroker()
        consumer: Any = _make_consumer(broker, targets=["t"])
        polled = lambda: broker.read_calls  # noqa: E731
    else:
        broker = FakePollingBroker()
        consumer = _make_polling_consumer(
            broker, poll_interval_s=0.01, max_attempts=3, idle_wait=_short_idle_wait
        )
        polled = lambda: broker.claim_batch_calls  # noqa: E731
    await consumer.start()
    await _until(lambda: len(polled()) >= 1)
    old_loop = consumer._task

    await asyncio.gather(consumer.stop(), consumer.start())

    try:
        assert old_loop.done()
        assert consumer._task is not None and not consumer._task.done()
        assert consumer.health().status == "ready"
        polls = len(polled())
        await _until(lambda: len(polled()) > polls)
    finally:
        await consumer.stop()


# ---------------------------------------------------------------------------
# stop() must return even when the poll task cannot be cancelled promptly
# ---------------------------------------------------------------------------


class _WedgedClaimBroker(FakePollingBroker):
    """``claim_batch`` never returns and swallows the first ``absorb`` cancels —
    the shape SQLAlchemy produces when a cancelled connection's graceful close
    is shielded and the driver never finishes it."""

    def __init__(self, *, absorb: int) -> None:
        super().__init__()
        self.absorb = absorb
        self.cancels = 0
        self.entered = asyncio.Event()

    async def claim_batch(self, group: str, **kwargs: Any) -> list[dict[str, Any]]:
        self.entered.set()
        while True:
            try:
                await asyncio.sleep(3600)
            except asyncio.CancelledError:
                self.cancels += 1
                if self.cancels > self.absorb:
                    raise


class _SlowClaimBroker(FakePollingBroker):
    """``claim_batch`` takes ``seconds`` and records whether it was cancelled."""

    def __init__(self, seconds: float) -> None:
        super().__init__()
        self.seconds = seconds
        self.entered = asyncio.Event()
        self.finished = 0
        self.cancelled = 0

    async def claim_batch(self, group: str, **kwargs: Any) -> list[dict[str, Any]]:
        self.entered.set()
        try:
            await asyncio.sleep(self.seconds)
        except asyncio.CancelledError:
            self.cancelled += 1
            raise
        self.finished += 1
        return []


async def test_stop_lets_an_in_flight_claim_finish_instead_of_cancelling_it() -> None:
    """A cancel landing in SQLAlchemy's on-connect setup abandons the driver
    connection it just opened, so stop() lets a claim already under way end."""
    broker = _SlowClaimBroker(seconds=0.1)
    consumer = _make_polling_consumer(broker, poll_interval_s=30.0, max_attempts=3, idle_wait=None)
    await consumer.start()
    await asyncio.wait_for(broker.entered.wait(), timeout=60.0)
    poll_task = consumer._task
    assert poll_task is not None
    loop = asyncio.get_running_loop()

    started = loop.time()
    await asyncio.wait_for(consumer.stop(), timeout=5.0)

    assert (broker.finished, broker.cancelled) == (1, 0)
    assert not poll_task.cancelled()
    assert loop.time() - started < consumer._stop_drain_grace_s
    assert consumer.health().status == "stopped"


async def test_stop_cancelled_while_draining_still_cancels_the_poll() -> None:
    broker = _SlowClaimBroker(seconds=3600.0)
    consumer = _make_polling_consumer(broker, poll_interval_s=30.0, max_attempts=3, idle_wait=None)
    await consumer.start()
    await asyncio.wait_for(broker.entered.wait(), timeout=60.0)
    poll_task = consumer._task
    assert poll_task is not None

    stop_task = asyncio.create_task(consumer.stop())
    await _until(lambda: consumer._stopping)
    stop_task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await stop_task
    assert (poll_task.done(), broker.cancelled, consumer._task) == (True, 1, None)
    assert consumer.health().status == "stopped"


async def test_stop_cancelled_while_draining_re_cancels_a_claim_that_absorbed_the_first_cancel() -> (
    None
):
    """SQLAlchemy shields the close of a connection whose operation was
    cancelled, so only a second cancel ends such a claim promptly."""
    broker = _WedgedClaimBroker(absorb=1)
    consumer = _make_polling_consumer(broker, poll_interval_s=30.0, max_attempts=3, idle_wait=None)
    consumer._stop_timeout_s = 30.0
    await consumer.start()
    await asyncio.wait_for(broker.entered.wait(), timeout=60.0)
    poll_task = consumer._task
    assert poll_task is not None

    stop_task = asyncio.create_task(consumer.stop())
    await _until(lambda: consumer._stopping)
    stop_task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(stop_task, timeout=5.0)
    assert (poll_task.done(), broker.cancels) == (True, 2)


async def test_stop_cancels_a_poll_sleeping_between_claims_at_once() -> None:
    broker = _SlowClaimBroker(seconds=0.0)
    consumer = _make_polling_consumer(broker, poll_interval_s=30.0, max_attempts=3, idle_wait=None)
    await consumer.start()
    await _until(lambda: consumer._sleeping)
    loop = asyncio.get_running_loop()

    started = loop.time()
    await asyncio.wait_for(consumer.stop(), timeout=5.0)

    assert loop.time() - started < consumer._stop_drain_grace_s / 2
    assert consumer.health().status == "stopped"


async def test_stop_cancels_a_poll_waiting_for_a_latency_hint_at_once() -> None:
    waiting = asyncio.Event()

    async def idle_wait(delay: float) -> None:
        waiting.set()
        await asyncio.sleep(3600)

    consumer = _make_polling_consumer(
        FakePollingBroker(), poll_interval_s=30.0, max_attempts=3, idle_wait=idle_wait
    )
    await consumer.start()
    await asyncio.wait_for(waiting.wait(), timeout=60.0)
    loop = asyncio.get_running_loop()

    started = loop.time()
    await asyncio.wait_for(consumer.stop(), timeout=5.0)

    assert loop.time() - started < consumer._stop_drain_grace_s / 2


class _FailingClaimBroker(FakePollingBroker):
    """``claim_batch`` waits until ``release`` is set, then fails."""

    def __init__(self) -> None:
        super().__init__()
        self.entered = asyncio.Event()
        self.release = asyncio.Event()

    async def claim_batch(self, group: str, **kwargs: Any) -> list[dict[str, Any]]:
        self.entered.set()
        await self.release.wait()
        raise ConnectionError("database went away")


async def test_stop_cancels_a_poll_backing_off_after_a_failed_claim_at_once() -> None:
    broker = _FailingClaimBroker()
    broker.release.set()
    consumer = _make_polling_consumer(broker, poll_interval_s=30.0, max_attempts=3, idle_wait=None)
    consumer._consecutive_failures = 10
    await consumer.start()
    await _until(lambda: consumer._sleeping)
    loop = asyncio.get_running_loop()

    started = loop.time()
    await asyncio.wait_for(consumer.stop(), timeout=5.0)

    assert loop.time() - started < consumer._stop_drain_grace_s / 2


async def test_stop_does_not_back_off_after_a_claim_that_failed_while_stopping() -> None:
    broker = _FailingClaimBroker()
    consumer = _make_polling_consumer(broker, poll_interval_s=30.0, max_attempts=3, idle_wait=None)
    consumer._consecutive_failures = 10
    await consumer.start()
    await asyncio.wait_for(broker.entered.wait(), timeout=60.0)
    loop = asyncio.get_running_loop()

    started = loop.time()
    stop_task = asyncio.create_task(consumer.stop())
    await _until(lambda: consumer._stopping)
    broker.release.set()
    await asyncio.wait_for(stop_task, timeout=5.0)

    assert loop.time() - started < consumer._stop_drain_grace_s / 2


class _SlowTouchBroker(FakePollingBroker):
    """``touch_subscriptions`` waits until ``release`` is set."""

    def __init__(self) -> None:
        super().__init__()
        self.touching = asyncio.Event()
        self.release = asyncio.Event()

    async def touch_subscriptions(self, targets: list[str], group: str) -> None:
        self.touching.set()
        await self.release.wait()


async def test_stop_during_a_subscription_refresh_claims_nothing() -> None:
    broker = _SlowTouchBroker()
    consumer = _make_polling_consumer(broker, poll_interval_s=30.0, max_attempts=3, idle_wait=None)
    await consumer.start()
    await asyncio.wait_for(broker.touching.wait(), timeout=60.0)

    stop_task = asyncio.create_task(consumer.stop())
    await _until(lambda: consumer._stopping)
    broker.release.set()
    await asyncio.wait_for(stop_task, timeout=5.0)

    assert broker.claim_batch_calls == []


class _ReleasingBroker(FakePollingBroker):
    """Hands out three ``ConsumerEvent`` rows once ``claim_gate`` is set, then none,
    and records which rows were started, acked and released."""

    def __init__(self) -> None:
        super().__init__()
        self.claiming = asyncio.Event()
        self.claim_gate = asyncio.Event()
        self.rows: list[dict[str, Any]] = [
            {
                "id": f"row-{n}",
                "target": "t",
                "event_type": _FQN,
                "payload": JsonEventSerializer().serialize(ConsumerEvent(value=n)),
                "attempts": 0,
            }
            for n in range(3)
        ]
        self.started: list[str] = []
        self.acked: list[str] = []
        self.released: list[str] = []

    async def claim_batch(self, group: str, **kwargs: Any) -> list[dict[str, Any]]:
        self.claiming.set()
        await self.claim_gate.wait()
        rows, self.rows = self.rows, []
        return rows

    async def renew_claims(
        self, row_ids: list[str], *, consumer_name: str, start_dispatch: bool = False
    ) -> int:
        if start_dispatch:
            self.started.extend(row_ids)
        return len(row_ids)

    async def ack(self, row_id: str, *, consumer_name: str) -> None:
        self.acked.append(row_id)

    async def release_claims(self, row_ids: list[str], *, consumer_name: str) -> int:
        self.released.extend(row_ids)
        return len(row_ids)


async def test_stop_lets_a_running_listener_finish_and_releases_the_rows_queued_behind_it() -> None:
    running, finish = asyncio.Event(), asyncio.Event()

    async def listener(evt: ConsumerEvent) -> None:
        running.set()
        await finish.wait()

    bus = InMemoryEventBus()
    bus.register(ConsumerEvent, listener)
    broker = _ReleasingBroker()
    broker.claim_gate.set()
    consumer = _make_polling_consumer(
        broker, poll_interval_s=30.0, max_attempts=3, idle_wait=None, bus=bus
    )
    await consumer.start()
    await asyncio.wait_for(running.wait(), timeout=60.0)
    poll_task = consumer._task
    assert poll_task is not None

    stop_task = asyncio.create_task(consumer.stop())
    await _until(lambda: consumer._stopping)
    finish.set()
    await asyncio.wait_for(stop_task, timeout=5.0)

    assert (broker.started, broker.acked) == (["row-0"], ["row-0"])
    assert sorted(broker.released) == ["row-1", "row-2"]
    assert not poll_task.cancelled()


async def test_stop_releases_every_row_a_claim_returned_while_stopping() -> None:
    broker = _ReleasingBroker()
    consumer = _make_polling_consumer(broker, poll_interval_s=30.0, max_attempts=3, idle_wait=None)
    await consumer.start()
    await asyncio.wait_for(broker.claiming.wait(), timeout=60.0)

    stop_task = asyncio.create_task(consumer.stop())
    await _until(lambda: consumer._stopping)
    broker.claim_gate.set()
    await asyncio.wait_for(stop_task, timeout=5.0)

    assert broker.started == []
    assert sorted(broker.released) == ["row-0", "row-1", "row-2"]


async def test_stop_releases_queued_rows_after_a_listener_raises_cancelled_error() -> None:
    """While stopping, a listener's own CancelledError ends its dispatch as
    cancelled; the rows queued behind it are still handed back."""
    running, finish = asyncio.Event(), asyncio.Event()

    async def listener(evt: ConsumerEvent) -> None:
        running.set()
        await finish.wait()
        raise asyncio.CancelledError

    bus = InMemoryEventBus()
    bus.register(ConsumerEvent, listener)
    broker = _ReleasingBroker()
    broker.claim_gate.set()
    consumer = _make_polling_consumer(
        broker, poll_interval_s=30.0, max_attempts=3, idle_wait=None, bus=bus
    )
    await consumer.start()
    await asyncio.wait_for(running.wait(), timeout=60.0)
    poll_task = consumer._task
    assert poll_task is not None

    stop_task = asyncio.create_task(consumer.stop())
    await _until(lambda: consumer._stopping)
    finish.set()
    await asyncio.wait_for(stop_task, timeout=5.0)

    assert sorted(broker.released) == ["row-1", "row-2"]
    assert not poll_task.cancelled()


class _ReleaseFailingBroker(_ReleasingBroker):
    async def release_claims(self, row_ids: list[str], *, consumer_name: str) -> int:
        raise ConnectionError("database went away")


async def test_stop_completes_when_releasing_unstarted_rows_fails(
    caplog: pytest.LogCaptureFixture,
) -> None:
    broker = _ReleaseFailingBroker()
    consumer = _make_polling_consumer(broker, poll_interval_s=30.0, max_attempts=3, idle_wait=None)
    await consumer.start()
    await asyncio.wait_for(broker.claiming.wait(), timeout=60.0)

    stop_task = asyncio.create_task(consumer.stop())
    await _until(lambda: consumer._stopping)
    broker.claim_gate.set()
    await asyncio.wait_for(stop_task, timeout=5.0)

    assert consumer.health().status == "stopped"
    assert "could not release 3 claimed rows" in caplog.text


async def test_stop_re_cancels_a_poll_task_that_absorbed_the_first_cancel() -> None:
    broker = _WedgedClaimBroker(absorb=1)
    consumer = _make_polling_consumer(broker, poll_interval_s=0.01, max_attempts=3, idle_wait=None)
    consumer._stop_timeout_s = 0.2
    await consumer.start()
    await asyncio.wait_for(broker.entered.wait(), timeout=60.0)

    await asyncio.wait_for(consumer.stop(), timeout=5.0)

    assert broker.cancels == 2
    assert consumer.health().status == "stopped"


async def test_stop_abandons_a_poll_task_that_never_stops(caplog) -> None:
    broker = _WedgedClaimBroker(absorb=10**9)
    consumer = _make_polling_consumer(broker, poll_interval_s=0.01, max_attempts=3, idle_wait=None)
    consumer._stop_timeout_s = 0.1
    await consumer.start()
    await asyncio.wait_for(broker.entered.wait(), timeout=60.0)
    task = consumer._task
    assert task is not None

    try:
        with caplog.at_level(logging.ERROR, logger="test.polling_consumer"):
            await asyncio.wait_for(consumer.stop(), timeout=5.0)

        assert not task.done()
        assert consumer._task is None
        assert consumer.health().status == "stopped"
        assert any("abandon" in record.getMessage() for record in caplog.records)
    finally:
        # Release the wedged task even on failure: a task that swallows every
        # cancel would otherwise wedge the loop's own shutdown and hang pytest.
        broker.absorb = 0
        task.cancel()
        await asyncio.wait({task}, timeout=2.0)
    assert task.done()


async def test_broker_consumer_stop_abandons_a_task_that_never_stops(caplog) -> None:
    """Same guarantee for the Redis consumer's own stop(): it must return."""
    consumer = _make_consumer(InjectableBroker(), targets=["t"])
    consumer._stop_timeout_s = 0.1
    entered = asyncio.Event()
    absorb = {"cancels": True}

    async def _wedged() -> None:
        entered.set()
        while True:
            try:
                await asyncio.sleep(3600)
            except asyncio.CancelledError:
                if not absorb["cancels"]:
                    raise

    task = asyncio.create_task(_wedged())
    consumer._task = task
    await asyncio.wait_for(entered.wait(), timeout=60.0)

    try:
        with caplog.at_level(logging.ERROR, logger="modulith.consumer"):
            await asyncio.wait_for(consumer.stop(), timeout=5.0)

        assert not task.done()
        assert consumer._task is None
        assert any("abandon" in record.getMessage() for record in caplog.records)
    finally:
        absorb["cancels"] = False
        task.cancel()
        await asyncio.wait({task}, timeout=2.0)
    assert task.done()


@event
@externalized(target="shm: orders.placed")
@dataclass(frozen=True)
class PaddedTargetEvent:
    order_id: str


async def test_whitespace_padded_target_reaches_the_shm_consumer(tmp_path: Path) -> None:
    """Producer and consumer resolve a padded target to the same destination.

    The producer publishes the raw padded string, as a hook-resolved target or
    an outbox row persisted with that target would hand it to the registry.
    """
    broker = ShmBroker(shm_name="padded-target-hints", db_path=str(tmp_path / "padded.db"))
    registry = BrokerRegistry()
    registry.register("shm", broker)
    delivered: list[PaddedTargetEvent] = []

    async def on_order(item: PaddedTargetEvent) -> None:
        delivered.append(item)

    bus = InMemoryEventBus()
    bus.register(PaddedTargetEvent, on_order)
    cfg = SimpleNamespace(
        broker="shm", subscription_source="listener", package=None, subscriptions={}
    )
    serializer = JsonEventSerializer(allowed_event_types=[PaddedTargetEvent])
    consumer = ShmConsumer(
        broker=broker,
        bus=bus,
        serializer=serializer,
        consumer_name="inventory:1",
        group="modulith-inventory",
        targets=consumer_targets(bus, cfg, "inventory"),
        poll_interval_s=0.01,
    )
    await consumer.start()
    try:
        await registry.publish(
            "shm: orders.placed",
            serializer.serialize(PaddedTargetEvent("o-1")),
            {"event_type": f"{__name__}.PaddedTargetEvent"},
        )
        deadline = asyncio.get_running_loop().time() + 60.0
        while not delivered and asyncio.get_running_loop().time() < deadline:
            await asyncio.sleep(0.01)
        assert delivered == [PaddedTargetEvent("o-1")]
    finally:
        await consumer.stop()
        await broker.close()
        broker._ring.unlink()


# ---------------------------------------------------------------------------
# PollingConsumer: an unusable store is reported once in full, then shortly
# ---------------------------------------------------------------------------


async def _no_idle_wait(_delay: float) -> None:
    await asyncio.sleep(0)


async def test_an_outage_logs_one_traceback_then_short_lines_then_the_recovery(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    import modulith.adapters._consumer_protocol as protocol
    import modulith.adapters._polling_consumer as polling

    monkeypatch.setattr(polling, "_BACKOFF_CAP_S", 0.0)
    monkeypatch.setattr(protocol, "_OUTAGE_REPEAT_S", 0.0)

    class DownBroker(FakePollingBroker):
        down = True

        async def claim_batch(self, *args: Any, **kwargs: Any) -> list[dict[str, Any]]:
            rows = await super().claim_batch(*args, **kwargs)
            if self.down:
                raise ConnectionRefusedError("connect call failed")
            return rows

    broker = DownBroker()
    consumer = _make_polling_consumer(
        broker, poll_interval_s=0.01, max_attempts=3, idle_wait=_no_idle_wait
    )
    caplog.set_level(logging.INFO, logger="test.polling_consumer")

    await consumer.start()
    try:
        await _until(lambda: len(broker.claim_batch_calls) >= 5)
        assert consumer.health().status == "degraded"
        broker.down = False
        await _until(lambda: consumer.health().status == "ready")
    finally:
        await consumer.stop()

    lines = [r for r in caplog.records if r.levelno >= logging.WARNING]
    assert [r.exc_info is not None for r in lines] == [True] + [False] * (len(lines) - 1)
    assert lines[0].getMessage() == "claim failed for group workers"
    assert "ConnectionRefusedError: connect call failed (2 calls failed" in lines[1].getMessage()
    assert lines[-1].getMessage().startswith("the broker answers again after ")


def test_calls_that_fail_in_one_outage_share_its_traceback(
    caplog: pytest.LogCaptureFixture,
) -> None:
    from modulith.adapters._consumer_protocol import OutageLog

    log = OutageLog(logging.getLogger("test.outages"))
    log.failed("claim", "g", "claim failed", ConnectionResetError("gone"))
    log.failed("claim", "g", "claim failed", ConnectionRefusedError("refused"))
    log.failed("renew", "g", "renewal failed", ConnectionRefusedError("refused"))
    log.failed("ack", "orders", "ack failed", TimeoutError("no answer\nin detail"))
    log.failed("dispatch", "orders", "dispatch crashed", KeyError("sku"))

    logged = [(r.getMessage(), bool(r.exc_info)) for r in caplog.records]
    assert logged == [
        ("claim failed", True),
        ("ack failed: TimeoutError: no answer", False),
        ("dispatch crashed", True),
    ]

    caplog.clear()
    log.recovered("claim", "g")
    log.failed("claim", "g", "claim failed", ConnectionResetError("gone"))

    assert [(r.getMessage(), bool(r.exc_info)) for r in caplog.records] == [
        ("the broker answers again after 0s (5 calls failed)", False),
        ("claim failed", True),
    ]


def test_a_write_that_failed_once_long_ago_is_no_outage(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    import modulith.adapters._consumer_protocol as protocol

    log = protocol.OutageLog(logging.getLogger("test.outages"))
    log.failed("ack", "orders", "ack failed", ConnectionResetError("gone"))
    monkeypatch.setattr(protocol, "_OUTAGE_REPEAT_S", 0.0)
    log.recovered("ack", "orders")
    log.failed("ack", "orders", "ack failed", ConnectionResetError("gone"))

    assert [(r.getMessage(), bool(r.exc_info)) for r in caplog.records] == [
        ("ack failed", True)
    ] * 2


async def test_a_failing_claim_is_repeated_in_the_log_at_a_bounded_rate(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    import modulith.adapters._polling_consumer as polling

    monkeypatch.setattr(polling, "_BACKOFF_CAP_S", 0.0)

    class DownBroker(FakePollingBroker):
        async def claim_batch(self, *args: Any, **kwargs: Any) -> list[dict[str, Any]]:
            await super().claim_batch(*args, **kwargs)
            raise ConnectionRefusedError("connect call failed")

    broker = DownBroker()
    consumer = _make_polling_consumer(
        broker, poll_interval_s=0.01, max_attempts=3, idle_wait=_no_idle_wait
    )

    await consumer.start()
    try:
        await _until(lambda: len(broker.claim_batch_calls) >= 50)
    finally:
        await consumer.stop()

    assert len([r for r in caplog.records if "claim failed" in r.getMessage()]) == 1


async def test_a_claim_the_store_never_answers_degrades_health(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The claim neither returns nor fails, so only the wait itself can say so."""
    import modulith.adapters._polling_consumer as polling

    monkeypatch.setattr(polling, "_CLAIM_STALL_S", 0.05)

    class FrozenBroker(FakePollingBroker):
        def __init__(self) -> None:
            super().__init__()
            self.answers = asyncio.Event()

        async def claim_batch(self, *args: Any, **kwargs: Any) -> list[dict[str, Any]]:
            rows = await super().claim_batch(*args, **kwargs)
            await self.answers.wait()
            return rows

    broker = FrozenBroker()
    consumer = _make_polling_consumer(
        broker, poll_interval_s=0.01, max_attempts=3, idle_wait=_no_idle_wait
    )

    await consumer.start()
    try:
        await _until(lambda: consumer.health().status == "degraded")
        assert "no fake broker claim completed in 0.05s" in str(consumer.health().detail)
        assert "is still waiting for the store" in caplog.text
        broker.answers.set()
        await _until(lambda: consumer.health().status == "ready")
    finally:
        await consumer.stop()
