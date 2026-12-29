"""One Redis Streams worker running several deliveries at once.

What a slow, stuck, failing or fatal listener does to the entries beside it, to
health, to the delivery counts and to a stop. The integration tests at the end
run the same rules against real Redis.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

import pytest

from modulith import _consumer as consumer_module
from modulith import event
from modulith._consumer import BrokerConsumer
from modulith.adapters import _consumer_protocol
from modulith.adapters.redis_broker import RedisStreamsBroker
from modulith.event_bus import InMemoryEventBus
from modulith.serializers import JsonEventSerializer
from tests.test_consumer import _DeadLetteringFakeRedis, _until, _WorkerKilled
from tests.test_redis_broker import StatefulFakeRedis, reclaim, worked_off


@event
@dataclass(frozen=True)
class Job:
    n: int


@event
@dataclass(frozen=True)
class OtherJob:
    n: int


_JOB = f"{__name__}.Job"
_OTHER = f"{__name__}.OtherJob"
_GROUP = "modulith-jobs"
_RELEASED = "modulith:released"
Listener = Callable[[Any], Awaitable[None]]


def _consumer(
    broker: Any, listener: Listener, *, name: str = "jobs:1", **options: Any
) -> BrokerConsumer:
    bus = InMemoryEventBus()
    bus.register(Job, listener)
    bus.register(OtherJob, listener)
    return BrokerConsumer(
        broker=broker,
        bus=bus,
        serializer=JsonEventSerializer(allowed_event_types=[Job, OtherJob]),
        consumer_name=name,
        targets=[_JOB, _OTHER],
        **{"group": _GROUP, "poll_block_ms": 10, "reclaim_min_idle_ms": 60_000, **options},
    )


async def _publish(broker: Any, *events: Job | OtherJob) -> None:
    for item in events:
        target = f"{__name__}.{type(item).__name__}"
        payload = JsonEventSerializer().serialize(item)
        await broker.publish(target, payload, {"event_type": target})


def _broker(fake: StatefulFakeRedis) -> RedisStreamsBroker:
    return RedisStreamsBroker(client=fake, stream_prefix="p")


def _pending(fake: StatefulFakeRedis, target: str = _JOB) -> dict[str, tuple[str, int]]:
    """``{id: (owner, delivery count)}`` of the group's pending entries."""
    stream = f"p.{target}"
    return {
        mid.decode(): (entry["consumer"], fake.times_delivered[(stream, _GROUP, mid)])
        for mid, entry in fake.groups[(stream, _GROUP)]["pel"].items()
    }


async def _never_returns() -> None:
    await asyncio.Event().wait()


# ---------------------------------------------------------------------------
# A listener that does not return
# ---------------------------------------------------------------------------


async def test_worker_starts_while_a_recovered_entrys_listener_hangs() -> None:
    """``start()`` runs before the worker opens its port, so it must not wait
    for the listeners of the backlog it recovers."""
    fake = StatefulFakeRedis()
    broker = _broker(fake)
    entered = asyncio.Event()

    async def hangs(evt: Job) -> None:
        entered.set()
        await _never_returns()

    consumer = _consumer(broker, hangs, reclaim_min_idle_ms=1000)
    await broker.ensure_group(_JOB, _GROUP)
    await _publish(broker, Job(1))
    await broker.read(_JOB, consumer="crashed", group=_GROUP, block_ms=1)
    fake.advance(10_000)
    try:
        await asyncio.wait_for(consumer.start(), timeout=2)
        assert consumer.health().ready
        await asyncio.wait_for(entered.wait(), timeout=60)
    finally:
        consumer._stop_drain_grace_s = 0.0
        await consumer.stop()


async def test_a_stuck_listener_holds_one_slot_and_degrades_health(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Later entries of the same stream and of the other one still run, health
    names the stuck listener, and the entry is not started a second time."""
    broker = _broker(StatefulFakeRedis())
    done: list[int] = []
    hung = 0

    def reports() -> int:
        return sum("listener is still running" in r.getMessage() for r in caplog.records)

    async def listener(evt: Job | OtherJob) -> None:
        nonlocal hung
        if evt.n == 0:
            hung += 1
            await _never_returns()
        done.append(evt.n)

    # A lease of 0.05 s, so the listener counts as stuck after 0.5 s.
    consumer = _consumer(broker, listener, reclaim_min_idle_ms=50)
    with caplog.at_level(logging.ERROR, logger="modulith.consumer"):
        await consumer.start()
        try:
            await _publish(broker, Job(0), Job(1), OtherJob(2), Job(3), OtherJob(4))
            await _until(lambda: sorted(done) == [1, 2, 3, 4], timeout=60)
            await _until(lambda: not consumer.health().ready, timeout=60)
            health = consumer.health()
            assert health.status == "degraded"
            assert f"listener has not returned after 0.5s for {_JOB} on {_JOB}" in (
                health.detail or ""
            )
            await _publish(broker, Job(5))
            await _until(lambda: 5 in done and reports() > 0, timeout=60)
            assert hung == 1
        finally:
            consumer._stop_drain_grace_s = 0.0
            await consumer.stop()
    assert reports() == 1


async def test_no_more_listeners_run_at_once_than_dispatch_concurrency() -> None:
    fake = StatefulFakeRedis()
    broker = _broker(fake)
    running: set[int] = set()
    most = 0
    done: list[int] = []

    async def listener(evt: Job) -> None:
        nonlocal most
        running.add(evt.n)
        most = max(most, len(running))
        await asyncio.sleep(0.01)
        running.discard(evt.n)
        done.append(evt.n)

    consumer = _consumer(broker, listener, dispatch_concurrency=3)
    await consumer.start()
    try:
        await _publish(broker, *(Job(n) for n in range(12)))
        await _until(lambda: len(done) == 12, timeout=60)
    finally:
        await consumer.stop()

    assert most == 3
    assert _pending(fake) == {}


async def test_one_slot_runs_one_stream_in_order() -> None:
    broker = _broker(StatefulFakeRedis())
    log: list[str] = []

    async def listener(evt: Job) -> None:
        log.append(f"start {evt.n}")
        await asyncio.sleep(0.02 if evt.n == 0 else 0)
        log.append(f"end {evt.n}")

    consumer = _consumer(broker, listener, dispatch_concurrency=1)
    await consumer.start()
    try:
        await _publish(broker, Job(0), Job(1), Job(2))
        await _until(lambda: len(log) == 6, timeout=60)
    finally:
        await consumer.stop()

    assert log == [f"{step} {n}" for n in range(3) for step in ("start", "end")]


async def test_a_group_created_again_does_not_rerun_an_entry_still_running() -> None:
    """After NOGROUP the new group hands out the whole stream once more."""
    fake = StatefulFakeRedis()
    broker = _broker(fake)
    starts: list[int] = []
    finish = asyncio.Event()

    async def listener(evt: Job) -> None:
        starts.append(evt.n)
        await finish.wait()

    consumer = _consumer(broker, listener)
    await broker.ensure_group(_JOB, _GROUP)
    await _publish(broker, Job(1))
    consumer._handle(_JOB, await consumer._read(_JOB))
    await _until(lambda: starts == [1])
    del fake.groups[(f"p.{_JOB}", _GROUP)]
    await broker.ensure_group(_JOB, _GROUP)
    consumer._handle(_JOB, await consumer._read(_JOB))
    finish.set()
    await worked_off(consumer)

    assert starts == [1]
    assert _pending(fake) == {}


# ---------------------------------------------------------------------------
# Failures and crashes
# ---------------------------------------------------------------------------


async def test_a_failed_delivery_is_retried_beside_other_listeners(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A listener that raised is no reason to run its entry alone or to log that
    a consumer may have crashed."""
    fake = StatefulFakeRedis()
    broker = _broker(fake)
    slow_running = asyncio.Event()
    attempts: list[bool] = []

    async def listener(evt: Job) -> None:
        if evt.n == 0:
            slow_running.set()
            await _never_returns()
        attempts.append(slow_running.is_set())
        if len(attempts) == 1:
            raise ValueError("first try fails")

    consumer = _consumer(broker, listener, reclaim_min_idle_ms=1000)
    await broker.ensure_group(_JOB, _GROUP)
    await _publish(broker, Job(1))
    consumer._handle(_JOB, await consumer._read(_JOB))
    await worked_off(consumer)
    assert _pending(fake) == {"1-0": (_RELEASED, 1)}

    await _publish(broker, Job(0))
    consumer._handle(_JOB, await consumer._read(_JOB))
    await slow_running.wait()
    fake.advance(1050)
    with caplog.at_level(logging.WARNING, logger="modulith.consumer"):
        await consumer._reclaim(_JOB)
        await _until(lambda: len(attempts) == 2)
        await _until(lambda: "1-0" not in _pending(fake))
    assert attempts == [False, True]
    assert [r.getMessage() for r in caplog.records if "reclaimed" in r.getMessage()] == []
    await consumer._dispatch.finish(0)


async def test_entries_that_ran_beside_a_fatal_one_survive_its_crash_loop() -> None:
    """All of them are charged by the first crash. From then on each runs
    alone, so the later crashes charge the fatal one only."""
    fake = _DeadLetteringFakeRedis()
    broker = _broker(fake)
    running = 0
    together = asyncio.Event()
    done: list[int] = []
    alone: list[bool] = []
    first_crash = True

    async def listener(evt: Job) -> None:
        nonlocal running, first_crash
        running += 1
        try:
            if first_crash:
                if running == 4:
                    together.set()
                await together.wait()
                if evt.n != 0:
                    await _never_returns()
                first_crash = False
                raise _WorkerKilled
            alone.append(running == 1)
            await asyncio.sleep(0.01)
            if evt.n == 0:
                raise _WorkerKilled
            done.append(evt.n)
        finally:
            running -= 1

    await broker.ensure_group(_JOB, _GROUP)
    await _publish(broker, *(Job(n) for n in range(4)))
    worker = _consumer(broker, listener, name="jobs:0", max_delivery_attempts=3)
    worker._handle(_JOB, await worker._read(_JOB))
    with pytest.raises(_WorkerKilled):
        await worked_off(worker)
    assert _pending(fake) == {f"{n + 1}-0": ("jobs:0", 1) for n in range(4)}

    for restart in range(1, 4):
        fake.advance(70_000)
        worker = _consumer(broker, listener, name=f"jobs:{restart}", max_delivery_attempts=3)
        try:
            await reclaim(worker, _JOB)
        except _WorkerKilled:
            continue

    assert sorted(done) == [1, 2, 3]
    assert alone == [True] * 5
    [(_id, dead)] = fake.streams[f"p.{_JOB}.dead"]
    assert dead[b"h:source_message_id"] == b"1-0"
    assert _pending(fake) == {}


async def test_an_entry_charged_twice_runs_alone_in_the_whole_worker() -> None:
    """A crash charges the entries of every module the worker hosts. From the second
    charge on no listener of another module runs beside the entry."""
    fake = StatefulFakeRedis()
    broker = _broker(fake)
    log: list[str] = []
    crashes = 2
    finish = asyncio.Event()

    async def suspect(evt: Job) -> None:
        nonlocal crashes
        if crashes:
            crashes -= 1
            raise _WorkerKilled
        log.append("suspect starts")
        await asyncio.sleep(0.02)
        log.append("suspect ends")

    async def other_module(evt: Job) -> None:
        log.append(f"other {evt.n} starts")
        await finish.wait()
        log.append(f"other {evt.n} ends")

    other = _consumer(broker, other_module, group="modulith-billing", dispatch_concurrency=2)
    for group in (_GROUP, "modulith-billing"):
        await broker.ensure_group(_JOB, group)
    await _publish(broker, Job(1))
    worker = _consumer(broker, suspect, name="jobs:0")
    worker._handle(_JOB, await worker._read(_JOB))
    with pytest.raises(_WorkerKilled):
        await worked_off(worker)
    fake.advance(70_000)
    with pytest.raises(_WorkerKilled):
        await reclaim(_consumer(broker, suspect, name="jobs:1"), _JOB)
    fake.advance(70_000)

    other._handle(_JOB, await other._read(_JOB))
    await _until(lambda: log == ["other 1 starts"])
    worker = _consumer(broker, suspect, name="jobs:2")
    await worker._reclaim(_JOB)
    await asyncio.sleep(0.05)
    await _publish(broker, Job(2))
    other._handle(_JOB, await other._read(_JOB))
    await asyncio.sleep(0.05)
    assert log == ["other 1 starts"]
    finish.set()
    await worked_off(worker)
    await worked_off(other)

    assert log == [
        "other 1 starts",
        "other 1 ends",
        "suspect starts",
        "suspect ends",
        "other 2 starts",
        "other 2 ends",
    ]


async def test_a_listener_that_cancels_itself_counts_as_a_failed_delivery() -> None:
    fake = StatefulFakeRedis()
    broker = _broker(fake)

    async def listener(evt: Job) -> None:
        raise asyncio.CancelledError

    consumer = _consumer(broker, listener)
    await broker.ensure_group(_JOB, _GROUP)
    await _publish(broker, Job(1))
    consumer._handle(_JOB, await consumer._read(_JOB))
    await worked_off(consumer)

    assert _pending(fake) == {"1-0": (_RELEASED, 1)}


# ---------------------------------------------------------------------------
# Stopping
# ---------------------------------------------------------------------------


async def test_stop_lets_a_running_listener_finish() -> None:
    fake = StatefulFakeRedis()
    broker = _broker(fake)
    done: list[int] = []
    entered = asyncio.Event()

    async def listener(evt: Job) -> None:
        entered.set()
        await asyncio.sleep(0.2)
        done.append(evt.n)

    consumer = _consumer(broker, listener)
    await consumer.start()
    await _publish(broker, Job(1))
    await asyncio.wait_for(entered.wait(), timeout=60)
    await consumer.stop()

    assert done == [1]
    assert _pending(fake) == {}


async def test_stop_hands_unfinished_entries_back_uncharged_and_due_at_once() -> None:
    """One entry's listener is interrupted and the other still waits for the
    only slot. The next worker runs both without waiting out the idle time."""
    fake = StatefulFakeRedis()
    broker = _broker(fake)
    entered = asyncio.Event()
    calls: list[tuple[str, int]] = []

    async def interrupted(evt: Job) -> None:
        calls.append(("old", evt.n))
        entered.set()
        await _never_returns()

    old = _consumer(broker, interrupted, name="jobs:old", dispatch_concurrency=1)
    old._stop_drain_grace_s = 0.05
    await broker.ensure_group(_JOB, _GROUP)
    await _publish(broker, Job(1), Job(2))
    await old.start()
    await asyncio.wait_for(entered.wait(), timeout=60)
    await old.stop()

    assert _pending(fake) == {"1-0": (_RELEASED, 0), "2-0": (_RELEASED, 0)}
    assert "jobs:old" not in fake.consumers[(f"p.{_JOB}", _GROUP)]

    async def works(evt: Job) -> None:
        calls.append(("new", evt.n))

    new = _consumer(broker, works, name="jobs:new")
    await new.start()
    try:
        await _until(lambda: len(calls) == 3, timeout=60)
    finally:
        await new.stop()
    assert calls == [("old", 1), ("new", 1), ("new", 2)]
    assert _pending(fake) == {}


async def test_stop_takes_back_only_the_delivery_it_interrupted() -> None:
    fake = StatefulFakeRedis()
    broker = _broker(fake)
    entered = asyncio.Event()
    calls = 0

    async def listener(evt: Job) -> None:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise ValueError("fails once")
        entered.set()
        await _never_returns()

    consumer = _consumer(broker, listener)
    consumer._stop_drain_grace_s = 0.05
    await broker.ensure_group(_JOB, _GROUP)
    await _publish(broker, Job(1))
    await consumer.start()
    await _until(lambda: _pending(fake) == {"1-0": (_RELEASED, 1)})
    fake.advance(70_000)
    await asyncio.wait_for(entered.wait(), timeout=60)
    assert _pending(fake) == {"1-0": ("jobs:1", 2)}
    await consumer.stop()

    assert _pending(fake) == {"1-0": (_RELEASED, 1)}


async def test_stop_keeps_the_charge_of_a_listener_that_was_already_stuck(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Otherwise a listener that hangs on every delivery would never reach the
    delivery cap in a service that is redeployed often. Stuck is what health says
    it is, also when the broker was slow to confirm the start."""
    fake = StatefulFakeRedis()
    broker = _broker(fake)

    async def listener(evt: Job) -> None:
        await _never_returns()

    consumer = _consumer(broker, listener, reclaim_min_idle_ms=50)
    consumer._stop_drain_grace_s = 0.0
    start_entry = consumer._start_entry

    async def slow_start(entry: Any) -> bool:
        started = await start_entry(entry)
        await asyncio.sleep(0.2)
        return started

    monkeypatch.setattr(consumer, "_start_entry", slow_start)
    await consumer.start()
    await _publish(broker, Job(1))
    await _until(lambda: not consumer.health().ready, timeout=60)
    await consumer.stop()

    assert _pending(fake) == {"1-0": ("jobs:1", 1)}


# ---------------------------------------------------------------------------
# A broker that is down
# ---------------------------------------------------------------------------


class _Unreliable(StatefulFakeRedis):
    """Refuses every call while ``down`` and every XACK while ``acks_down``."""

    def __init__(self) -> None:
        super().__init__()
        self.down = self.acks_down = False
        self.refused = 0

    def _answer(self, down: bool) -> None:
        if down:
            self.refused += 1
            raise ConnectionError("connection refused")

    async def xreadgroup(self, *args: Any, **kwargs: Any) -> Any:
        self._answer(self.down)
        return await super().xreadgroup(*args, **kwargs)

    async def xpending_range(self, *args: Any, **kwargs: Any) -> Any:
        self._answer(self.down)
        return await super().xpending_range(*args, **kwargs)

    async def xack(self, *args: Any, **kwargs: Any) -> Any:
        self._answer(self.down or self.acks_down)
        return await super().xack(*args, **kwargs)


async def test_an_outage_logs_one_traceback_then_short_lines_and_its_end(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(consumer_module, "_BACKOFF_CAP_S", 0.05)
    monkeypatch.setattr(_consumer_protocol, "_OUTAGE_REPEAT_S", 0.5)
    fake = _Unreliable()
    broker = _broker(fake)
    done: list[int] = []

    async def listener(evt: Job) -> None:
        done.append(evt.n)

    consumer = _consumer(broker, listener)
    with caplog.at_level(logging.INFO, logger="modulith.consumer"):
        await consumer.start()
        try:
            await _until(lambda: consumer.health().ready)
            caplog.clear()
            fake.down, down_at = True, time.monotonic()
            await _until(lambda: fake.refused >= 20 and len(caplog.records) >= 2, timeout=60)
            assert not consumer.health().ready
            fake.down, down_for = False, time.monotonic() - down_at
            await _publish(broker, Job(1))
            await _until(lambda: done == [1] and consumer.health().ready, timeout=60)
        finally:
            await consumer.stop()

    first, *repeats, last = [r for r in caplog.records if r.levelno >= logging.WARNING]
    assert (first.levelname, first.exc_info is not None) == ("ERROR", True)
    assert 1 <= len(repeats) <= 1 + down_for / 0.5
    assert all(r.levelname == "WARNING" and r.exc_info is None for r in repeats)
    assert all("ConnectionError: connection refused (" in r.getMessage() for r in repeats)
    assert last.getMessage().startswith("the broker answers again after ")


async def test_acknowledgements_that_keep_failing_log_one_traceback(
    caplog: pytest.LogCaptureFixture,
) -> None:
    fake = _Unreliable()
    broker = _broker(fake)
    done: list[int] = []

    async def listener(evt: Job) -> None:
        done.append(evt.n)

    consumer = _consumer(broker, listener)
    fake.acks_down = True
    with caplog.at_level(logging.INFO, logger="modulith.consumer"):
        await consumer.start()
        try:
            await _publish(broker, *(Job(n) for n in range(5)))
            await _until(lambda: fake.refused == 5, timeout=60)
            fake.acks_down = False
            await _publish(broker, Job(5))
            await _until(lambda: 5 in done and "6-0" not in _pending(fake), timeout=60)
        finally:
            await consumer.stop()

    lines = [r for r in caplog.records if r.levelno >= logging.WARNING]
    assert [r.exc_info is not None for r in lines] == [True, False]
    assert lines[0].getMessage().startswith("ack failed for ")
    assert lines[1].getMessage().startswith("the broker answers again after ")


# ---------------------------------------------------------------------------
# Real Redis
# ---------------------------------------------------------------------------


@pytest.fixture
async def real(redis_url, redis_client, redis_key_prefix):
    broker = RedisStreamsBroker(url=redis_url, stream_prefix=redis_key_prefix)
    try:
        yield broker
    finally:
        await broker.close()


async def _real_pending(redis_client: Any, prefix: str) -> list[tuple[str, int]]:
    rows = await redis_client.xpending_range(
        f"{prefix}.{_JOB}", _GROUP, min="-", max="+", count=100
    )
    return [(row["consumer"].decode(), row["times_delivered"]) for row in rows]


@pytest.mark.integration
async def test_integration_a_running_listeners_claim_is_renewed_so_no_peer_takes_it(
    real, redis_client, redis_key_prefix
) -> None:
    """The listener runs twice ``reclaim_min_idle_ms`` beside an idle peer."""
    starts: list[str] = []
    finish = asyncio.Event()

    def listener(name: str) -> Listener:
        async def run(evt: Job) -> None:
            starts.append(name)
            await finish.wait()

        return run

    workers = [
        _consumer(real, listener(name), name=name, reclaim_min_idle_ms=2000) for name in ("a", "b")
    ]
    for worker in workers:
        await worker.start()
    try:
        await _publish(real, Job(1))
        await _until(lambda: bool(starts), timeout=60)
        await asyncio.sleep(4)
        assert await _real_pending(redis_client, redis_key_prefix) == [(starts[0], 1)]
        assert len(starts) == 1
    finally:
        finish.set()
        for worker in workers:
            await worker.stop()
    assert await _real_pending(redis_client, redis_key_prefix) == []


@pytest.mark.integration
async def test_integration_rolling_restarts_never_charge_a_delivery(
    real, redis_client, redis_key_prefix
) -> None:
    """More restarts than ``max_delivery_attempts``, each during the listener;
    the last worker finishes the event."""
    starts = 0
    entered = asyncio.Event()
    finishes = False
    done: list[int] = []

    async def listener(evt: Job) -> None:
        nonlocal starts
        starts += 1
        entered.set()
        if not finishes:
            await _never_returns()
        done.append(evt.n)

    await real.ensure_group(_JOB, _GROUP)
    await _publish(real, Job(1))
    for restart in range(4):
        entered.clear()
        worker = _consumer(real, listener, name=f"jobs:{restart}", max_delivery_attempts=2)
        worker._stop_drain_grace_s = 0.05
        await worker.start()
        await asyncio.wait_for(entered.wait(), timeout=60)
        await worker.stop()
        assert await _real_pending(redis_client, redis_key_prefix) == [(_RELEASED, 0)]

    finishes = True
    worker = _consumer(real, listener, name="jobs:last", max_delivery_attempts=2)
    await worker.start()
    try:
        await _until(lambda: done == [1], timeout=60)
    finally:
        await worker.stop()
    assert starts == 5
    assert await real.list_dead_letters() == []


@pytest.mark.integration
async def test_integration_a_crash_still_charges_the_delivery(
    real, redis_client, redis_key_prefix
) -> None:
    async def listener(evt: Job) -> None:
        raise _WorkerKilled

    await real.ensure_group(_JOB, _GROUP)
    await _publish(real, Job(1))
    worker = _consumer(real, listener)
    worker._handle(_JOB, await worker._read(_JOB))
    with pytest.raises(_WorkerKilled):
        await worked_off(worker)

    assert await _real_pending(redis_client, redis_key_prefix) == [("jobs:1", 1)]


async def test_exclusive_hold_in_shared_worker_logs_without_crashing(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Two modules sharing a worker on Redis Streams: a suspect charged twice
    must hold the sibling module and log its listener name via StreamDispatch._bus
    instead of crashing with AttributeError."""
    from modulith._consumer import StreamEntry

    fake = StatefulFakeRedis()
    broker = _broker(fake)
    delivered: list[int] = []
    started_a = asyncio.Event()
    release_a = asyncio.Event()

    async def slow_a(evt: Job) -> None:
        started_a.set()
        await release_a.wait()

    async def handler_b(evt: Job) -> None:
        delivered.append(evt.n)

    worker_a = _consumer(broker, slow_a, name="mod_a:1", group="modulith-mod_a")
    worker_b = _consumer(broker, handler_b, name="mod_b:1", group="modulith-mod_b")
    await broker.ensure_group(_JOB, "modulith-mod_a")
    await broker.ensure_group(_JOB, "modulith-mod_b")
    await _publish(broker, Job(1))

    caplog.set_level(logging.WARNING, logger="modulith.consumer")
    worker_a._handle(_JOB, await worker_a._read(_JOB))
    await asyncio.wait_for(started_a.wait(), timeout=5)

    [(_stream_key, [(msg_id, fields)])] = await worker_b._read(_JOB)
    worker_b._dispatch.start(
        [
            StreamEntry(
                target=_JOB,
                message_id=msg_id.decode() if isinstance(msg_id, bytes) else msg_id,
                fields=fields,
                deliveries=2,
                suspect=True,
            )
        ]
    )

    await asyncio.sleep(0.05)
    release_a.set()
    await worked_off(worker_a)
    await worked_off(worker_b)

    assert delivered == [1]
    assert any("start no listener for up to" in r.getMessage() for r in caplog.records), caplog.text
    assert not any("dispatch crashed" in r.getMessage() for r in caplog.records), caplog.text
