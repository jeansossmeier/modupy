"""Behavioral tests for the durable SHM polling consumer."""

from __future__ import annotations

import asyncio
import logging
import sqlite3
import struct
import time
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

import pytest

from modulith import ConfigurationError, ConsumerSpec, configure, event
from modulith.adapters._delivery_dispatch import _Admission
from modulith.adapters._shm_ring import _HEADER_SIZE, _SLOT_SIZE
from modulith.adapters.shm_broker import ShmBroker, ShmConsumer
from modulith.event_bus import InMemoryEventBus
from modulith.protocols import ConsumerHealth
from modulith.runtime import _runtime
from modulith.serializers import JsonEventSerializer


@event
@dataclass(frozen=True)
class ConsumerEvent:
    name: str


@event
@dataclass(frozen=True)
class SiblingEvent:
    text: str


EVENT_TYPE = f"{ConsumerEvent.__module__}.{ConsumerEvent.__qualname__}"
SIBLING_EVENT_TYPE = f"{SiblingEvent.__module__}.{SiblingEvent.__qualname__}"
TARGET = "orders-stream"
GROUP = "inventory"


@pytest.fixture()
async def broker(tmp_path: Path) -> AsyncIterator[ShmBroker]:
    instance = ShmBroker(
        shm_name="consumer-hints",
        capacity=16,
        db_path=str(tmp_path / "consumer.db"),
    )
    try:
        yield instance
    finally:
        await instance.close()
        instance._ring.unlink()


def _consumer(
    broker: ShmBroker,
    bus: InMemoryEventBus,
    serializer: JsonEventSerializer,
    **options: Any,
) -> ShmConsumer:
    poll_interval_s = options.pop("poll_interval_s", 0.01)
    consumer_name = options.pop("consumer_name", "worker-1")
    return ShmConsumer(
        broker=broker,
        bus=bus,
        serializer=serializer,
        consumer_name=consumer_name,
        group=GROUP,
        targets=[TARGET],
        poll_interval_s=poll_interval_s,
        **options,
    )


async def _until(predicate: Callable[[], bool], *, timeout: float = 60.0) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while not predicate():
        if asyncio.get_running_loop().time() >= deadline:
            raise AssertionError("condition was not met before timeout")
        await asyncio.sleep(0.01)


def _delivery_state(broker: ShmBroker) -> list[tuple[str, int]]:
    connection = sqlite3.connect(broker._ring.path.with_name("consumer.db"))
    try:
        return [
            (str(status), int(attempts))
            for status, attempts in connection.execute(
                "SELECT status, attempts FROM shm_delivery ORDER BY id"
            )
        ]
    finally:
        connection.close()


class _RenewFlakyBroker(ShmBroker):
    fail_renewals = False

    async def renew_claims(
        self, row_ids: list[str], *, consumer_name: str, start_dispatch: bool = False
    ) -> int:
        if self.fail_renewals:
            raise RuntimeError("renew unavailable")
        return await super().renew_claims(
            row_ids, consumer_name=consumer_name, start_dispatch=start_dispatch
        )


class _CompletionFlakyBroker(ShmBroker):
    """Inject completion-write failures while retaining the real cold store."""

    def __init__(self, **options: Any) -> None:
        super().__init__(**options)
        self.failures = {"ack", "fail", "dead_letter"}

    async def ack(self, row_id: str, *, consumer_name: str) -> None:
        if "ack" in self.failures:
            raise RuntimeError("ack unavailable")
        await super().ack(row_id, consumer_name=consumer_name)

    async def fail(
        self,
        row_id: str,
        error: str,
        *,
        consumer_name: str,
        max_attempts: int,
    ) -> bool:
        if "fail" in self.failures:
            raise RuntimeError("fail unavailable")
        return await super().fail(
            row_id,
            error,
            consumer_name=consumer_name,
            max_attempts=max_attempts,
        )

    async def dead_letter(
        self,
        row_id: str,
        error: str,
        *,
        consumer_name: str,
    ) -> None:
        if "dead_letter" in self.failures:
            raise RuntimeError("dead-letter unavailable")
        await super().dead_letter(row_id, error, consumer_name=consumer_name)


class _AckOnceBroker(ShmBroker):
    """Fail the first real ACK, then let stale-claim recovery complete it."""

    def __init__(self, **options: Any) -> None:
        super().__init__(**options)
        self.ack_failed = asyncio.Event()
        self._remaining_ack_failures = 1

    async def ack(self, row_id: str, *, consumer_name: str) -> None:
        if self._remaining_ack_failures:
            self._remaining_ack_failures -= 1
            self.ack_failed.set()
            raise RuntimeError("ack temporarily unavailable")
        await super().ack(row_id, consumer_name=consumer_name)


def _in_flight(*row_ids: str, started: bool = False) -> dict[str, _Admission]:
    now = time.monotonic()
    return {
        row_id: _Admission({"id": row_id, "target": TARGET}, now, now if started else None)
        for row_id in row_ids
    }


# Windows' default timer ticks every ~15.6 ms, so a 1-2 ms heartbeat sleep can
# overshoot a 30-60 ms lease budget in one tick and the loop exits with zero
# renewals; 30 ms keeps every tick and the 10x budget above that granularity.
_RENEW_WINDOW_S = 0.03


class _RenewLoopBroker(ShmBroker):
    """Control renewal outcomes without replacing the real broker interface."""

    def __init__(
        self,
        *,
        fail_once: bool = False,
        renewed_count: int | None = None,
        block: bool = False,
        **options: Any,
    ) -> None:
        super().__init__(**options)
        self.fail_once = fail_once
        self.renewed_count = renewed_count
        self.block = block
        self.renew_calls = 0
        self.renew_started = asyncio.Event()

    async def renew_claims(
        self, row_ids: list[str], *, consumer_name: str, start_dispatch: bool = False
    ) -> int:
        self.renew_calls += 1
        self.renew_started.set()
        if self.block:
            await asyncio.Event().wait()
        if self.fail_once:
            self.fail_once = False
            raise RuntimeError("renew temporarily unavailable")
        if self.renewed_count is not None:
            return self.renewed_count
        return len(row_ids)


class _PublishAfterEmptyClaimBroker(ShmBroker):
    """Inject durable publishes into the empty-claim race window."""

    def __init__(
        self,
        *,
        publications: list[tuple[str, bytes, dict[str, str]]],
        corrupt_hint: bool = False,
        **options: Any,
    ) -> None:
        super().__init__(**options)
        self._publications = publications
        self._corrupt_hint = corrupt_hint
        self.corruption_applied = False
        self.published_at: float | None = None

    async def claim_batch(
        self,
        group: str,
        *,
        batch_size: int,
        consumer_name: str,
        reclaim_stale_seconds: float = 60.0,
        max_attempts: int | None = None,
        targets: list[str] | tuple[str, ...] | None = None,
        exclude_ids: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        rows = await super().claim_batch(
            group,
            batch_size=batch_size,
            consumer_name=consumer_name,
            reclaim_stale_seconds=reclaim_stale_seconds,
            max_attempts=max_attempts,
            targets=targets,
            exclude_ids=exclude_ids,
        )
        if rows or not self._publications:
            return rows

        publications, self._publications = self._publications, []
        for target, payload, headers in publications:
            await self.publish(target, payload, headers)
        self.published_at = asyncio.get_running_loop().time()
        if self._corrupt_hint:
            sequence = self._ring.read_hints()[-1]
            offset = _HEADER_SIZE + (sequence % self._ring.capacity) * _SLOT_SIZE
            with self._ring.path.open("r+b") as file_handle:
                file_handle.seek(offset + 8)
                file_handle.write(struct.pack("<Q", 0))
            self.corruption_applied = True
        return rows


async def _close_test_broker(instance: ShmBroker) -> None:
    await instance.close()
    instance._ring.unlink()


def _publication(serializer: JsonEventSerializer, name: str) -> tuple[str, bytes, dict[str, str]]:
    return (
        TARGET,
        serializer.serialize(ConsumerEvent(name)),
        {"event_type": EVENT_TYPE},
    )


async def test_consumer_starts_with_a_replay_into_a_store_its_own_backlog_filled(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    serializer = JsonEventSerializer(allowed_event_types=[ConsumerEvent])
    instance = ShmBroker(
        shm_name="full-store-replay",
        db_path=str(tmp_path / "full.db"),
        max_store_bytes=512 * 1024,
    )
    late_target = "late-stream"
    try:
        await instance.subscribe([TARGET], GROUP)
        for index in range(30):
            await instance.publish(
                late_target,
                serializer.serialize(ConsumerEvent(f"late-{index}")),
                {"event_type": EVENT_TYPE},
            )
        backlog = 0
        with pytest.raises(ConfigurationError, match="max_store_bytes"):
            while True:
                await instance.publish(*_publication(serializer, f"busy-{backlog}"))
                backlog += 1
        assert backlog >= 100

        delivered: list[str] = []

        async def handle(item: ConsumerEvent) -> None:
            delivered.append(item.name)

        bus = InMemoryEventBus()
        bus.register(ConsumerEvent, handle)
        consumer = ShmConsumer(
            broker=instance,
            bus=bus,
            serializer=serializer,
            consumer_name="worker-1",
            group=GROUP,
            targets=[TARGET, late_target],
            poll_interval_s=0.01,
        )
        with caplog.at_level(logging.WARNING, logger="modulith.adapters.shm"):
            await consumer.start()
        try:
            await _until(lambda: len(delivered) == backlog, timeout=60.0)
        finally:
            await consumer.stop()
        assert sorted(delivered) == sorted(f"busy-{index}" for index in range(backlog))
        replay_warnings = [
            record.getMessage()
            for record in caplog.records
            if record.levelno == logging.WARNING and "publish budget" in record.getMessage()
        ]
        assert len(replay_warnings) == 1
        assert repr(GROUP) in replay_warnings[0]
        assert repr(late_target) in replay_warnings[0]
        assert "replayed 0 and skipped 30" in replay_warnings[0]
    finally:
        await _close_test_broker(instance)


async def test_hint_wakes_consumer_before_safety_poll_timeout(tmp_path: Path) -> None:
    serializer = JsonEventSerializer(allowed_event_types=[ConsumerEvent])
    instance = _PublishAfterEmptyClaimBroker(
        publications=[_publication(serializer, "hinted")],
        shm_name="early-hint",
        db_path=str(tmp_path / "early-hint.db"),
    )
    delivered: list[str] = []

    async def handle(item: ConsumerEvent) -> None:
        delivered.append(item.name)

    bus = InMemoryEventBus()
    bus.register(ConsumerEvent, handle)
    poll_interval_s = 600.0
    consumer = _consumer(instance, bus, serializer, poll_interval_s=poll_interval_s)
    try:
        await consumer.start()
        await _until(lambda: delivered == ["hinted"])
        assert instance.published_at is not None
        assert asyncio.get_running_loop().time() - instance.published_at < poll_interval_s
    finally:
        await consumer.stop()
        await _close_test_broker(instance)


@pytest.mark.parametrize("hint_state", ["missing", "corrupt"])
async def test_unusable_hint_falls_back_to_safety_poll(
    tmp_path: Path,
    hint_state: str,
) -> None:
    serializer = JsonEventSerializer(allowed_event_types=[ConsumerEvent])
    instance = _PublishAfterEmptyClaimBroker(
        publications=[_publication(serializer, hint_state)],
        corrupt_hint=hint_state == "corrupt",
        shm_name=f"{hint_state}-hint",
        db_path=str(tmp_path / f"{hint_state}-hint.db"),
        create=hint_state != "missing",
    )
    delivered: list[str] = []

    async def handle(item: ConsumerEvent) -> None:
        delivered.append(item.name)

    bus = InMemoryEventBus()
    bus.register(ConsumerEvent, handle)
    consumer = _consumer(instance, bus, serializer, poll_interval_s=0.05)
    try:
        await consumer.start()
        await _until(lambda: delivered == [hint_state])
        assert instance.published_at is not None
        assert asyncio.get_running_loop().time() - instance.published_at >= 0.04
        assert instance.corruption_applied is (hint_state == "corrupt")
        if hint_state == "corrupt":
            assert instance._ring.read_hints() == []
    finally:
        await consumer.stop()
        await _close_test_broker(instance)


async def test_shm_idle_backoff_grows_and_caps(
    broker: ShmBroker,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class ObservedIdleConsumer(ShmConsumer):
        def __init__(self, **options: Any) -> None:
            super().__init__(**options)
            self.delays: list[float] = []

        async def _wait_when_idle(self, safety_timeout: float) -> None:
            self.delays.append(safety_timeout)
            if len(self.delays) == 8:
                self._stopping = True

    monkeypatch.setattr(
        "modulith.adapters._polling_consumer.random.uniform",
        lambda _start, _end: 0.0,
    )
    consumer = ObservedIdleConsumer(
        broker=broker,
        bus=InMemoryEventBus(),
        serializer=JsonEventSerializer(),
        consumer_name="worker-1",
        group=GROUP,
        targets=[TARGET],
        poll_interval_s=0.02,
    )

    await consumer._run()

    assert consumer.delays == pytest.approx([0.02, 0.04, 0.08, 0.16, 0.32, 0.5, 0.5, 0.5])


async def test_shm_idle_backoff_resets_after_delivery(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class ObservedIdleConsumer(ShmConsumer):
        def __init__(self, **options: Any) -> None:
            super().__init__(**options)
            self.delays: list[float] = []

        async def _wait_when_idle(self, safety_timeout: float) -> None:
            self.delays.append(safety_timeout)
            if len(self.delays) == 2:
                self._stopping = True

    serializer = JsonEventSerializer(allowed_event_types=[ConsumerEvent])
    instance = _PublishAfterEmptyClaimBroker(
        publications=[_publication(serializer, "reset")],
        shm_name="reset-backoff-hints",
        db_path=str(tmp_path / "reset-backoff.db"),
    )
    delivered: list[str] = []

    async def handle(item: ConsumerEvent) -> None:
        delivered.append(item.name)

    bus = InMemoryEventBus()
    bus.register(ConsumerEvent, handle)
    monkeypatch.setattr(
        "modulith.adapters._polling_consumer.random.uniform",
        lambda _start, _end: 0.0,
    )
    consumer = ObservedIdleConsumer(
        broker=instance,
        bus=bus,
        serializer=serializer,
        consumer_name="worker-1",
        group=GROUP,
        targets=[TARGET],
        poll_interval_s=0.02,
    )
    try:
        await instance.subscribe([TARGET], GROUP)
        await asyncio.wait_for(consumer._run(), timeout=30.0)

        assert delivered == ["reset"]
        assert consumer.delays == [0.02, 0.02]
    finally:
        await _close_test_broker(instance)


async def test_wrapped_hints_do_not_lose_durable_deliveries(tmp_path: Path) -> None:
    serializer = JsonEventSerializer(allowed_event_types=[ConsumerEvent])
    names = ["one", "two", "three"]
    instance = _PublishAfterEmptyClaimBroker(
        publications=[_publication(serializer, name) for name in names],
        shm_name="wrapped-hints",
        capacity=2,
        db_path=str(tmp_path / "wrapped-hints.db"),
    )
    delivered: list[str] = []

    async def handle(item: ConsumerEvent) -> None:
        delivered.append(item.name)

    bus = InMemoryEventBus()
    bus.register(ConsumerEvent, handle)
    consumer = _consumer(instance, bus, serializer, poll_interval_s=600.0)
    try:
        await consumer.start()
        await _until(lambda: sorted(delivered) == sorted(names))
        assert len(instance._ring.read_hints()) == 2
    finally:
        await consumer.stop()
        await _close_test_broker(instance)


async def test_delivers_real_event_when_target_differs_from_event_type(
    broker: ShmBroker,
) -> None:
    delivered: list[ConsumerEvent] = []

    async def handle(item: ConsumerEvent) -> None:
        delivered.append(item)

    bus = InMemoryEventBus()
    bus.register(ConsumerEvent, handle)
    serializer = JsonEventSerializer(allowed_event_types=[ConsumerEvent])
    consumer = _consumer(broker, bus, serializer)

    await consumer.start()
    try:
        await broker.publish(
            TARGET,
            serializer.serialize(ConsumerEvent("one")),
            {"event_type": EVENT_TYPE},
        )
        await _until(lambda: delivered == [ConsumerEvent("one")])
        await _until(lambda: _delivery_state(broker) == [])
    finally:
        await consumer.stop()


async def test_consumer_completes_a_foreign_type_on_a_target_it_consumes_without_dead_lettering(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    delivered: list[str] = []

    async def handle(item: ConsumerEvent) -> None:
        delivered.append(item.name)

    bus = InMemoryEventBus()
    bus.register(ConsumerEvent, handle)
    serializer = JsonEventSerializer(allowed_event_types=[ConsumerEvent])
    instance = ShmBroker(
        shm_name="foreign-type-hints",
        db_path=str(tmp_path / "consumer.db"),
        completion_mode="mark",
    )
    consumer = _consumer(instance, bus, serializer)
    caplog.set_level(logging.DEBUG, logger="modulith")
    try:
        await consumer.start()
        try:
            # An undecodable payload proves the foreign row is never deserialized.
            await instance.publish(TARGET, b"not json", {"event_type": SIBLING_EVENT_TYPE})
            await instance.publish(*_publication(serializer, "w1"))
            await _until(lambda: _delivery_state(instance) == [("done", 0), ("done", 0)])
        finally:
            await consumer.stop()
    finally:
        await _close_test_broker(instance)

    assert delivered == ["w1"]
    assert [r.levelno for r in caplog.records if SIBLING_EVENT_TYPE in r.getMessage()] == [
        logging.DEBUG
    ]
    assert not [r for r in caplog.records if r.levelno >= logging.WARNING]


async def test_dispatch_batch_bounds_malformed_id_logs_and_delivers_valid_row(
    broker: ShmBroker,
    caplog: pytest.LogCaptureFixture,
) -> None:
    delivered: list[ConsumerEvent] = []

    async def handle(item: ConsumerEvent) -> None:
        delivered.append(item)

    bus = InMemoryEventBus()
    bus.register(ConsumerEvent, handle)
    serializer = JsonEventSerializer(allowed_event_types=[ConsumerEvent])
    consumer = _consumer(broker, bus, serializer)
    await broker.subscribe([TARGET], GROUP)
    await broker.publish(
        TARGET,
        serializer.serialize(ConsumerEvent("valid")),
        {"event_type": EVENT_TYPE},
    )
    valid_row = (await broker.claim_batch(GROUP, batch_size=1, consumer_name="worker-1"))[0]
    malformed_rows: list[dict[str, Any]] = [{}, {"id": None}, {"id": 7}, {"id": ""}] * 8

    with caplog.at_level(logging.WARNING, logger="modulith.adapters.shm"):
        await consumer._dispatch_batch([*malformed_rows, valid_row])

    malformed_logs = [
        record
        for record in caplog.records
        if "claimed row has no valid string id" in record.getMessage()
    ]
    assert delivered == [ConsumerEvent("valid")]
    assert _delivery_state(broker) == []
    assert 1 <= len(malformed_logs) < len(malformed_rows)


async def test_listener_failure_retries_then_dead_letters(
    broker: ShmBroker, caplog: pytest.LogCaptureFixture
) -> None:
    calls = 0

    async def fail(_item: ConsumerEvent) -> None:
        nonlocal calls
        calls += 1
        raise RuntimeError("listener failed")

    bus = InMemoryEventBus()
    bus.register(ConsumerEvent, fail)
    serializer = JsonEventSerializer(allowed_event_types=[ConsumerEvent])
    consumer = _consumer(broker, bus, serializer, max_attempts=2)

    await consumer.start()
    try:
        await broker.publish(
            TARGET,
            serializer.serialize(ConsumerEvent("retry")),
            {"event_type": EVENT_TYPE},
        )
        await _until(lambda: _delivery_state(broker) == [("dead", 2)])
        assert calls == 2
    finally:
        await consumer.stop()

    errors = [
        r.getMessage()
        for r in caplog.records
        if r.levelno >= logging.ERROR and "dead-lettered" in r.getMessage()
    ]
    assert len(errors) == 1
    assert errors[0].endswith(
        f"of {EVENT_TYPE} on {TARGET} for group {GROUP} dead-lettered after 2 attempt(s): "
        "RuntimeError: listener failed. Fix the cause, then run "
        "`modulith broker dead-letter --retry-all`."
    )


async def test_a_cancelled_last_attempt_is_logged_as_a_dead_letter(
    broker: ShmBroker, caplog: pytest.LogCaptureFixture
) -> None:
    async def cancel(_item: ConsumerEvent) -> None:
        raise asyncio.CancelledError

    bus = InMemoryEventBus()
    bus.register(ConsumerEvent, cancel)
    serializer = JsonEventSerializer(allowed_event_types=[ConsumerEvent])
    consumer = _consumer(broker, bus, serializer, max_attempts=1)
    await broker.subscribe([TARGET], GROUP)
    await broker.publish(
        TARGET, serializer.serialize(ConsumerEvent("cancel")), {"event_type": EVENT_TYPE}
    )
    row = (await broker.claim_batch(GROUP, batch_size=1, consumer_name="worker-1"))[0]

    await consumer._dispatch_one(row)

    errors = [
        r.getMessage()
        for r in caplog.records
        if r.levelno >= logging.ERROR and "dead-lettered" in r.getMessage()
    ]
    assert _delivery_state(broker) == [("dead", 1)]
    assert len(errors) == 1
    assert "dead-lettered after 1 attempt(s): listener cancelled. Fix the cause" in errors[0]


async def test_a_last_attempt_failure_cancelled_during_its_write_still_logs_its_dead_letter(
    broker: ShmBroker, caplog: pytest.LogCaptureFixture
) -> None:
    async def boom(_item: ConsumerEvent) -> None:
        raise RuntimeError("listener failed")

    bus = InMemoryEventBus()
    bus.register(ConsumerEvent, boom)
    serializer = JsonEventSerializer(allowed_event_types=[ConsumerEvent])
    consumer = _consumer(broker, bus, serializer, max_attempts=1)
    await broker.subscribe([TARGET], GROUP)
    await broker.publish(
        TARGET, serializer.serialize(ConsumerEvent("boom")), {"event_type": EVENT_TYPE}
    )
    row = (await broker.claim_batch(GROUP, batch_size=1, consumer_name="worker-1"))[0]
    loop = asyncio.get_running_loop()
    dispatch: asyncio.Future[None] | None = None

    def cancel_at_commit(statement: str) -> None:
        # Runs on the store's thread; the failure's write is the only one left.
        if statement == "COMMIT" and dispatch is not None:
            loop.call_soon_threadsafe(dispatch.cancel)

    cold = cast(Any, broker)._cold

    def trace(callback: Callable[[str], None] | None) -> None:
        cold._store._conn.set_trace_callback(callback)

    await loop.run_in_executor(cold._executor, trace, cancel_at_commit)
    try:
        dispatch = asyncio.ensure_future(consumer._dispatch_one(row))
        with pytest.raises(asyncio.CancelledError):
            await dispatch
    finally:
        await loop.run_in_executor(cold._executor, trace, None)

    errors = [
        r.getMessage()
        for r in caplog.records
        if r.levelno >= logging.ERROR and "dead-lettered" in r.getMessage()
    ]
    assert _delivery_state(broker) == [("dead", 1)]
    assert errors == [
        f"delivery {row['id']} of {EVENT_TYPE} on {TARGET} for group {GROUP} "
        "dead-lettered after 1 attempt(s): RuntimeError: listener failed. Fix the cause, "
        "then run `modulith broker dead-letter --retry-all`."
    ]


async def test_a_last_attempt_failing_after_a_peer_reclaimed_it_logs_no_dead_letter(
    broker: ShmBroker, caplog: pytest.LogCaptureFixture
) -> None:
    async def boom(_item: ConsumerEvent) -> None:
        raise RuntimeError("listener failed")

    bus = InMemoryEventBus()
    bus.register(ConsumerEvent, boom)
    serializer = JsonEventSerializer(allowed_event_types=[ConsumerEvent])
    consumer = _consumer(broker, bus, serializer, max_attempts=1)
    await broker.subscribe([TARGET], GROUP)
    await broker.publish(
        TARGET, serializer.serialize(ConsumerEvent("late")), {"event_type": EVENT_TYPE}
    )
    row = (await broker.claim_batch(GROUP, batch_size=1, consumer_name="worker-1"))[0]
    assert await broker.claim_batch(
        GROUP, batch_size=1, consumer_name="worker-2", reclaim_stale_seconds=0.0
    )

    await consumer._dispatch_one(row)

    assert _delivery_state(broker) == [("claimed", 0)]
    assert not [r for r in caplog.records if "dead-lettered" in r.getMessage()]


async def test_listener_cancelled_error_is_a_delivery_failure(broker: ShmBroker) -> None:
    async def cancel(_item: ConsumerEvent) -> None:
        raise asyncio.CancelledError

    bus = InMemoryEventBus()
    bus.register(ConsumerEvent, cancel)
    serializer = JsonEventSerializer(allowed_event_types=[ConsumerEvent])
    consumer = _consumer(broker, bus, serializer, max_attempts=1)
    await broker.subscribe([TARGET], GROUP)
    await broker.publish(
        TARGET,
        serializer.serialize(ConsumerEvent("cancel")),
        {"event_type": EVENT_TYPE},
    )
    row = (await broker.claim_batch(GROUP, batch_size=1, consumer_name="worker-1"))[0]

    await consumer._dispatch_one(row)

    assert _delivery_state(broker) == [("dead", 1)]


async def test_stopping_consumer_skips_claim_without_completing_it(broker: ShmBroker) -> None:
    consumer = _consumer(broker, InMemoryEventBus(), JsonEventSerializer())
    await broker.subscribe([TARGET], GROUP)
    await broker.publish(TARGET, b"payload", {"event_type": EVENT_TYPE})
    row = (await broker.claim_batch(GROUP, batch_size=1, consumer_name="worker-1"))[0]
    admission = _Admission(row, time.monotonic())
    in_flight = {row["id"]: admission}
    consumer._stopping = True

    await consumer._dispatch_guarded(admission, in_flight)

    assert not admission.dispatch_started
    assert in_flight == {}
    assert await broker.renew_claims([row["id"]], consumer_name="worker-1") == 1


@pytest.mark.parametrize("cancel_poll", [False, True], ids=["drain", "cancel"])
async def test_stop_releases_a_claim_that_commits_during_shutdown(
    broker: ShmBroker, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, cancel_poll: bool
) -> None:
    consumer = _consumer(broker, InMemoryEventBus(), JsonEventSerializer())
    consumer._stop_drain_grace_s = 0.01 if cancel_poll else 5
    await broker.subscribe([TARGET], GROUP)
    await broker.publish(TARGET, b"payload", {"event_type": EVENT_TYPE})
    writer = sqlite3.connect(tmp_path / "consumer.db")
    claiming = asyncio.Event()
    claim = broker.claim_batch

    async def blocked_claim(*args: Any, **kwargs: Any) -> list[dict[str, Any]]:
        writer.execute("BEGIN IMMEDIATE")
        claiming.set()
        return await claim(*args, **kwargs)

    monkeypatch.setattr(broker, "claim_batch", blocked_claim)
    try:
        await consumer.start()
        await asyncio.wait_for(claiming.wait(), 5)
        poll = consumer._task
        assert poll is not None
        stop = asyncio.create_task(consumer.stop())
        await _until(lambda: consumer._stopping, timeout=5)
        if cancel_poll:
            await _until(lambda: poll.cancelling() > 0, timeout=5)
        writer.rollback()
        await asyncio.wait_for(stop, 5)
    finally:
        writer.close()
        await consumer.stop()

    assert _delivery_state(broker) == [("pending", 0)]
    [row] = await claim(GROUP, batch_size=1, consumer_name="peer", reclaim_stale_seconds=3600)
    assert row["claim_generation"] == 2


async def test_stop_mid_batch_hands_the_deliveries_it_never_started_to_a_peer_at_once(
    broker: ShmBroker,
) -> None:
    running, finish = asyncio.Event(), asyncio.Event()
    delivered: list[str] = []

    async def handler(item: ConsumerEvent) -> None:
        running.set()
        await finish.wait()
        delivered.append(item.name)

    bus = InMemoryEventBus()
    bus.register(ConsumerEvent, handler)
    serializer = JsonEventSerializer(allowed_event_types=[ConsumerEvent])
    consumer = _consumer(broker, bus, serializer, dispatch_concurrency=1)
    await broker.subscribe([TARGET], GROUP)
    for name in ("a", "b", "c"):
        await broker.publish(
            TARGET, serializer.serialize(ConsumerEvent(name)), {"event_type": EVENT_TYPE}
        )

    await consumer.start()
    try:
        await asyncio.wait_for(running.wait(), timeout=60.0)
        stop_task = asyncio.create_task(consumer.stop())
        await _until(lambda: consumer._stopping)
        finish.set()
        await asyncio.wait_for(stop_task, timeout=5.0)
    finally:
        finish.set()
        await consumer.stop()

    peer = await broker.claim_batch(
        GROUP, batch_size=10, consumer_name="worker-2", reclaim_stale_seconds=3600.0
    )
    released = [serializer.deserialize(row["payload"], row["event_type"]).name for row in peer]
    assert len(delivered) == 1
    assert sorted(delivered + released) == ["a", "b", "c"]
    assert [row["attempts"] for row in peer] == [0, 0]


async def test_a_listener_past_the_renew_deadline_is_not_reclaimed_by_its_own_consumer(
    broker: ShmBroker,
) -> None:
    runs: list[str] = []

    async def slow(item: ConsumerEvent) -> None:
        runs.append(item.name)
        await asyncio.sleep(1.5)

    bus = InMemoryEventBus()
    bus.register(ConsumerEvent, slow)
    serializer = JsonEventSerializer(allowed_event_types=[ConsumerEvent])
    # The renew deadline is 10 x 0.05 s, so the claim lapses while the listener
    # runs; the free slot keeps the consumer claiming.
    consumer = _consumer(
        broker, bus, serializer, dispatch_concurrency=2, reclaim_stale_seconds=0.05
    )
    await broker.subscribe([TARGET], GROUP)
    await broker.publish(
        TARGET, serializer.serialize(ConsumerEvent("slow")), {"event_type": EVENT_TYPE}
    )

    await consumer.start()
    try:
        await _until(lambda: _delivery_state(broker) == [] or len(runs) > 1)
    finally:
        await consumer.stop()

    assert runs == ["slow"]
    assert _delivery_state(broker) == []


async def test_stop_that_cancels_a_listener_hands_the_deliveries_queued_behind_it_to_a_peer(
    broker: ShmBroker,
) -> None:
    running = asyncio.Event()
    started: list[str] = []

    async def handler(item: ConsumerEvent) -> None:
        started.append(item.name)
        running.set()
        await asyncio.sleep(3600)

    bus = InMemoryEventBus()
    bus.register(ConsumerEvent, handler)
    serializer = JsonEventSerializer(allowed_event_types=[ConsumerEvent])
    consumer = _consumer(broker, bus, serializer, dispatch_concurrency=1)
    consumer._stop_drain_grace_s = 0.05
    await broker.subscribe([TARGET], GROUP)
    for name in ("a", "b", "c"):
        await broker.publish(
            TARGET, serializer.serialize(ConsumerEvent(name)), {"event_type": EVENT_TYPE}
        )

    await consumer.start()
    try:
        await asyncio.wait_for(running.wait(), timeout=60.0)
    finally:
        await consumer.stop()

    peer = await broker.claim_batch(
        GROUP, batch_size=10, consumer_name="worker-2", reclaim_stale_seconds=3600.0
    )
    released = [serializer.deserialize(row["payload"], row["event_type"]).name for row in peer]
    assert len(started) == 1
    assert sorted(released) == ["a", "b", "c"]
    assert [row["attempts"] for row in peer] == [0, 0, 0]


async def _stop_consumer_mid_listener(
    broker: ShmBroker, *, consumer_name: str, reclaim_stale_seconds: float, run_s: float
) -> None:
    """Start a consumer whose listener never returns, let it run ``run_s``, then stop it."""
    running = asyncio.Event()

    async def handler(_item: ConsumerEvent) -> None:
        running.set()
        await asyncio.sleep(3600)

    bus = InMemoryEventBus()
    bus.register(ConsumerEvent, handler)
    consumer = _consumer(
        broker,
        bus,
        JsonEventSerializer(allowed_event_types=[ConsumerEvent]),
        consumer_name=consumer_name,
        batch_size=1,
        # One slot, held by the hung listener, so the consumer claims nothing
        # until the stop and never reclaims the row itself.
        dispatch_concurrency=1,
        max_attempts=3,
        reclaim_stale_seconds=reclaim_stale_seconds,
    )
    await consumer.start()
    try:
        await asyncio.wait_for(running.wait(), timeout=60.0)
        await asyncio.sleep(run_s)
    finally:
        await consumer.stop()


async def _publish_one_event(broker: ShmBroker) -> None:
    await broker.subscribe([TARGET], GROUP)
    await broker.publish(*_publication(JsonEventSerializer(), "w1"))


async def test_graceful_stops_of_a_running_listener_never_charge_its_row_an_attempt(
    broker: ShmBroker,
) -> None:
    """A stop cancels a healthy listener; that is no listener failure. Three
    restarts must not spend the row's three attempts, and a peer claims the row
    at once instead of after ``reclaim_stale_seconds``."""
    await _publish_one_event(broker)

    for stop in range(1, 4):
        await _stop_consumer_mid_listener(
            broker, consumer_name=f"worker-{stop}", reclaim_stale_seconds=0.6, run_s=0.0
        )
        attempts = [attempts for _status, attempts in _delivery_state(broker)]
        assert attempts == [0], f"stop {stop} charged an attempt"

    peer = await broker.claim_batch(
        GROUP, batch_size=10, consumer_name="peer", reclaim_stale_seconds=3600.0
    )
    assert [row["attempts"] for row in peer] == [0]


async def test_graceful_stop_after_the_stuck_dispatch_threshold_still_charges_the_row(
    broker: ShmBroker,
) -> None:
    """A listener that ran past ``reclaim_stale_seconds * 10`` is hung, not
    healthy: its row stays claimed so the reclaim charges it, and a listener
    that hangs on every delivery still ends dead-lettered."""
    await _publish_one_event(broker)

    await _stop_consumer_mid_listener(
        broker, consumer_name="worker-1", reclaim_stale_seconds=0.05, run_s=0.6
    )

    assert _delivery_state(broker) == [("claimed", 0)]
    peer = await broker.claim_batch(
        GROUP, batch_size=10, consumer_name="peer", reclaim_stale_seconds=0.0
    )
    assert peer == []
    assert _delivery_state(broker) == [("pending", 1)]


async def test_cancelling_guarded_renewal_propagates_and_releases_in_flight(
    tmp_path: Path,
) -> None:
    instance = _RenewLoopBroker(
        block=True,
        shm_name="cancel-renew-hints",
        db_path=str(tmp_path / "cancel-renew.db"),
    )
    consumer = _consumer(
        instance,
        InMemoryEventBus(),
        JsonEventSerializer(),
        reclaim_stale_seconds=_RENEW_WINDOW_S,
    )
    in_flight = _in_flight("row-1")
    task = asyncio.create_task(consumer._dispatch_guarded(in_flight["row-1"], in_flight))
    renew_loop: asyncio.Task[None] | None = None
    try:
        await asyncio.wait_for(instance.renew_started.wait(), timeout=60.0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert in_flight == {}
        assert consumer._gate.running == set()

        renew_loop = asyncio.create_task(consumer._renew_loop(_in_flight("row-2")))
        await _until(lambda: instance.renew_calls >= 2, timeout=60.0)
        renew_loop.cancel()
        with pytest.raises(asyncio.CancelledError):
            await renew_loop
    finally:
        for pending in (task, renew_loop):
            if pending is not None and not pending.done():
                pending.cancel()
                await asyncio.gather(pending, return_exceptions=True)
        await _close_test_broker(instance)


async def test_renew_loop_retries_exception_warns_on_partial_and_stops_when_empty(
    tmp_path: Path,
) -> None:
    instance = _RenewLoopBroker(
        fail_once=True,
        renewed_count=0,
        shm_name="retry-renew-hints",
        db_path=str(tmp_path / "retry-renew.db"),
    )
    consumer = _consumer(
        instance,
        InMemoryEventBus(),
        JsonEventSerializer(),
        reclaim_stale_seconds=_RENEW_WINDOW_S,
    )
    in_flight = _in_flight("row-1")
    task = asyncio.create_task(consumer._renew_loop(in_flight))
    try:
        await _until(lambda: instance.renew_calls >= 2, timeout=60.0)
        in_flight.clear()
        await asyncio.wait_for(task, timeout=1.0)
        assert instance.renew_calls >= 2
    finally:
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        await _close_test_broker(instance)


async def test_renew_loop_stops_extending_a_claim_at_heartbeat_deadline(
    tmp_path: Path,
) -> None:
    instance = _RenewLoopBroker(
        shm_name="deadline-renew-hints",
        db_path=str(tmp_path / "deadline-renew.db"),
    )
    consumer = _consumer(
        instance,
        InMemoryEventBus(),
        JsonEventSerializer(),
        reclaim_stale_seconds=_RENEW_WINDOW_S,
    )
    in_flight = _in_flight("row-1", started=True)
    task = asyncio.create_task(consumer._renew_loop(in_flight))
    try:
        # Past the 10 x _RENEW_WINDOW_S deadline, measured from the row's start.
        await asyncio.sleep(_RENEW_WINDOW_S * 10 + 0.2)
        calls = instance.renew_calls
        assert calls > 0
        await asyncio.sleep(_RENEW_WINDOW_S * 5)
        assert instance.renew_calls == calls
        assert not task.done(), "the loop runs until its rows leave in_flight"
        in_flight.clear()
        await asyncio.wait_for(task, timeout=1.0)
    finally:
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        await _close_test_broker(instance)


async def test_row_reclaimed_while_waiting_on_semaphore_is_not_dispatched(
    broker: ShmBroker,
) -> None:
    delivered: list[str] = []
    first_started = asyncio.Event()
    release_first = asyncio.Event()

    async def handle(item: ConsumerEvent) -> None:
        delivered.append(item.name)
        if item.name == "first":
            first_started.set()
            await release_first.wait()

    bus = InMemoryEventBus()
    bus.register(ConsumerEvent, handle)
    serializer = JsonEventSerializer(allowed_event_types=[ConsumerEvent])
    consumer = _consumer(broker, bus, serializer, dispatch_concurrency=1)
    await broker.subscribe([TARGET], GROUP)
    for name in ("first", "second"):
        await broker.publish(
            TARGET,
            serializer.serialize(ConsumerEvent(name)),
            {"event_type": EVENT_TYPE},
        )
    rows = await broker.claim_batch(GROUP, batch_size=2, consumer_name="worker-1")

    dispatch = asyncio.create_task(consumer._dispatch_batch(rows))
    try:
        await asyncio.wait_for(first_started.wait(), timeout=60.0)
        reclaimed = await broker.claim_batch(
            GROUP,
            batch_size=2,
            consumer_name="worker-2",
            reclaim_stale_seconds=0,
        )
        # The started first row is charged and waits out its failure backoff.
        assert [row["message_id"] for row in reclaimed] == [rows[1]["message_id"]]
        release_first.set()
        await asyncio.wait_for(dispatch, timeout=1.0)
    finally:
        release_first.set()
        if not dispatch.done():
            dispatch.cancel()
            await asyncio.gather(dispatch, return_exceptions=True)

    assert delivered == ["first"]


async def test_heartbeat_prevents_stale_reclaim_during_dispatch(broker: ShmBroker) -> None:
    started = asyncio.Event()
    release = asyncio.Event()

    async def slow(_item: ConsumerEvent) -> None:
        started.set()
        await release.wait()

    bus = InMemoryEventBus()
    bus.register(ConsumerEvent, slow)
    serializer = JsonEventSerializer(allowed_event_types=[ConsumerEvent])
    consumer = _consumer(broker, bus, serializer, reclaim_stale_seconds=0.15)

    await consumer.start()
    try:
        await broker.publish(
            TARGET,
            serializer.serialize(ConsumerEvent("slow")),
            {"event_type": EVENT_TYPE},
        )
        await asyncio.wait_for(started.wait(), timeout=60.0)
        await asyncio.sleep(0.3)
        assert (
            await broker.claim_batch(
                GROUP,
                batch_size=1,
                consumer_name="worker-2",
                reclaim_stale_seconds=0.15,
            )
            == []
        )
    finally:
        release.set()
        await consumer.stop()


async def test_wedging_row_does_not_dead_letter_the_rows_claimed_behind_it(
    broker: ShmBroker,
) -> None:
    """A consumer restarted repeatedly while one listener wedges must spend
    attempts only on that row. The rows queued behind it in the same batch
    never reached their listener, so they must be delivered, not
    dead-lettered alongside it."""
    max_attempts = 3
    wedged = asyncio.Event()
    delivered: list[str] = []

    async def handle(item: ConsumerEvent) -> None:
        if item.name == "poison":
            wedged.set()
            await asyncio.Event().wait()
        delivered.append(item.name)

    bus = InMemoryEventBus()
    bus.register(ConsumerEvent, handle)
    serializer = JsonEventSerializer(allowed_event_types=[ConsumerEvent])
    await broker.subscribe([TARGET], GROUP)
    benign = [f"b{index}" for index in range(4)]
    for name in ["poison", *benign]:
        await broker.publish(
            TARGET, serializer.serialize(ConsumerEvent(name)), {"event_type": EVENT_TYPE}
        )

    def incarnation() -> ShmConsumer:
        return _consumer(
            broker,
            bus,
            serializer,
            batch_size=10,
            dispatch_concurrency=1,
            max_attempts=max_attempts,
            # The 10 x 0.05s renew deadline must stay well under
            # PollingConsumer._stop_drain_grace_s, so every stop charges the
            # wedged row; asyncio may end that grace one clock tick early.
            reclaim_stale_seconds=0.05,
        )

    for _ in range(max_attempts):
        wedged.clear()
        consumer = incarnation()
        await consumer.start()
        try:
            await asyncio.wait_for(wedged.wait(), timeout=60.0)
        finally:
            await consumer.stop()
        await asyncio.sleep(0.15)

    consumer = incarnation()
    await consumer.start()
    try:
        await _until(lambda: _delivery_state(broker) == [("dead", max_attempts)])
    except AssertionError:
        pass
    finally:
        await consumer.stop()

    assert sorted(delivered) == benign
    assert _delivery_state(broker) == [("dead", max_attempts)]


async def test_renew_failure_degrades_health_until_renewal_recovers(tmp_path: Path) -> None:
    instance = _RenewFlakyBroker(
        shm_name="renew-health-hints",
        db_path=str(tmp_path / "renew-health.db"),
    )
    delivered: list[ConsumerEvent] = []

    async def handle(item: ConsumerEvent) -> None:
        delivered.append(item)

    async def block_poll_loop() -> None:
        await asyncio.Event().wait()

    bus = InMemoryEventBus()
    bus.register(ConsumerEvent, handle)
    serializer = JsonEventSerializer(allowed_event_types=[ConsumerEvent])
    consumer = _consumer(instance, bus, serializer)
    consumer._run = block_poll_loop  # type: ignore[method-assign]
    try:
        await consumer.start()
        await instance.publish(
            TARGET,
            serializer.serialize(ConsumerEvent("renew")),
            {"event_type": EVENT_TYPE},
        )
        row = (await instance.claim_batch(GROUP, batch_size=1, consumer_name="worker-1"))[0]

        instance.fail_renewals = True
        await consumer._dispatch_batch([row])
        assert consumer.health().status == "degraded"
        assert consumer.health().detail == "renew unavailable"
        assert delivered == []

        instance.fail_renewals = False
        # The failed start handed the row back. Only a fresh claim can deliver it.
        [retry] = await instance.claim_batch(GROUP, batch_size=1, consumer_name="worker-1")
        assert retry["id"] != row["id"]
        assert retry["attempts"] == 0
        assert await instance.renew_claims([row["id"]], consumer_name="worker-1") == 0
        await consumer._dispatch_batch([retry])
        assert delivered == [ConsumerEvent("renew")]
        assert consumer.health() == ConsumerHealth(ready=True, status="ready")
    finally:
        await consumer.stop()
        await instance.close()
        instance._ring.unlink()


async def test_background_renewal_failure_degrades_health_until_recovery(
    tmp_path: Path,
) -> None:
    instance = _RenewFlakyBroker(
        shm_name="background-renew-health-hints",
        db_path=str(tmp_path / "background-renew-health.db"),
    )

    async def block_poll_loop() -> None:
        await asyncio.Event().wait()

    consumer = _consumer(
        instance,
        InMemoryEventBus(),
        JsonEventSerializer(),
        reclaim_stale_seconds=0.03,
    )
    consumer._run = block_poll_loop  # type: ignore[method-assign]
    renew_task: asyncio.Task[None] | None = None
    try:
        await consumer.start()
        await instance.publish(TARGET, b"{}", {"event_type": EVENT_TYPE})
        row = (await instance.claim_batch(GROUP, batch_size=1, consumer_name="worker-1"))[0]
        in_flight = {row["id"]: _Admission(row, time.monotonic())}

        instance.fail_renewals = True
        renew_task = asyncio.create_task(consumer._renew_loop(in_flight))
        await _until(lambda: consumer.health().status == "degraded", timeout=60.0)
        assert consumer.health().detail == "renew unavailable"

        instance.fail_renewals = False
        await _until(lambda: consumer.health().status == "ready", timeout=60.0)
        in_flight.clear()
        await asyncio.wait_for(renew_task, timeout=1.0)
    finally:
        if renew_task is not None and not renew_task.done():
            renew_task.cancel()
            await asyncio.gather(renew_task, return_exceptions=True)
        await consumer.stop()
        await instance.close()
        instance._ring.unlink()


async def test_completion_failures_and_poison_rows_recover_health(
    tmp_path: Path,
) -> None:
    instance = _CompletionFlakyBroker(
        shm_name="completion-health-hints",
        db_path=str(tmp_path / "consumer.db"),
    )
    listener_fails = False

    async def handle(_item: ConsumerEvent) -> None:
        if listener_fails:
            raise RuntimeError("listener unavailable")

    async def block_poll_loop() -> None:
        await asyncio.Event().wait()

    bus = InMemoryEventBus()
    bus.register(ConsumerEvent, handle)
    serializer = JsonEventSerializer(allowed_event_types=[ConsumerEvent])
    consumer = _consumer(instance, bus, serializer, max_attempts=1)
    consumer._run = block_poll_loop  # type: ignore[method-assign]
    try:
        await consumer.start()
        for name in ("ack", "fail", "poison", "malformed"):
            payload = (
                b"not-json" if name == "malformed" else serializer.serialize(ConsumerEvent(name))
            )
            await instance.publish(TARGET, payload, {"event_type": EVENT_TYPE})
        rows = await instance.claim_batch(GROUP, batch_size=4, consumer_name="worker-1")
        ack_row, fail_row, poison_row, malformed_row = rows
        poison_row = {**poison_row, "event_type": None}

        await consumer._dispatch_one(ack_row)
        listener_fails = True
        with pytest.raises(RuntimeError, match="fail unavailable"):
            await consumer._dispatch_one(fail_row)
        with pytest.raises(RuntimeError, match="dead-letter unavailable"):
            await consumer._dispatch_one(poison_row)
        assert consumer.health().status == "degraded"

        instance.failures.remove("ack")
        listener_fails = False
        await consumer._dispatch_one(ack_row)
        assert consumer.health().status == "degraded"

        instance.failures.remove("fail")
        listener_fails = True
        await consumer._dispatch_one(fail_row)
        assert consumer.health().status == "degraded"

        instance.failures.remove("dead_letter")
        await consumer._dispatch_one(poison_row)
        await consumer._dispatch_one(malformed_row)
        assert consumer.health() == ConsumerHealth(ready=True, status="ready")
        assert sorted(_delivery_state(instance)) == [
            ("dead", 0),
            ("dead", 0),
            ("dead", 1),
        ]
    finally:
        await consumer.stop()
        await instance.close()
        instance._ring.unlink()


async def test_completion_failure_clears_after_reclaim_window(tmp_path: Path) -> None:
    """A failed fail() write stops degrading health once its row is reclaimable.

    A write that still fails on the retry records a fresh failure.
    """
    instance = _CompletionFlakyBroker(
        shm_name="completion-expiry-hints",
        db_path=str(tmp_path / "consumer.db"),
    )
    instance.failures = {"fail"}

    async def handle(_item: ConsumerEvent) -> None:
        raise RuntimeError("listener unavailable")

    async def block_poll_loop() -> None:
        await asyncio.Event().wait()

    bus = InMemoryEventBus()
    bus.register(ConsumerEvent, handle)
    serializer = JsonEventSerializer(allowed_event_types=[ConsumerEvent])
    consumer = _consumer(instance, bus, serializer, reclaim_stale_seconds=0.3)
    consumer._run = block_poll_loop  # type: ignore[method-assign]
    try:
        await consumer.start()
        await instance.publish(
            TARGET, serializer.serialize(ConsumerEvent("x")), {"event_type": EVENT_TYPE}
        )
        (row,) = await instance.claim_batch(GROUP, batch_size=1, consumer_name="worker-1")

        with pytest.raises(RuntimeError, match="fail unavailable"):
            await consumer._dispatch_one(row)
        assert consumer.health() == ConsumerHealth(
            ready=False, status="degraded", detail="fail unavailable"
        )

        await asyncio.sleep(0.35)
        assert consumer.health() == ConsumerHealth(ready=True, status="ready")

        with pytest.raises(RuntimeError, match="fail unavailable"):
            await consumer._dispatch_one(row)
        assert consumer.health().status == "degraded"
    finally:
        await consumer.stop()
        await instance.close()
        instance._ring.unlink()


async def test_real_poll_loop_reclaims_after_one_shot_ack_failure(
    tmp_path: Path,
) -> None:
    instance = _AckOnceBroker(
        shm_name=str(tmp_path / "ack-recovery.hints"),
        db_path=str(tmp_path / "consumer.db"),
        completion_mode="mark",
    )
    delivered: list[ConsumerEvent] = []

    async def handle(item: ConsumerEvent) -> None:
        delivered.append(item)

    bus = InMemoryEventBus()
    bus.register(ConsumerEvent, handle)
    serializer = JsonEventSerializer(allowed_event_types=[ConsumerEvent])
    consumer = _consumer(
        instance,
        bus,
        serializer,
        poll_interval_s=0.01,
        reclaim_stale_seconds=0.2,
    )
    event_value = ConsumerEvent("ack-recovery")
    try:
        await consumer.start()
        await instance.publish(
            TARGET,
            serializer.serialize(event_value),
            {"event_type": EVENT_TYPE},
        )

        await asyncio.wait_for(instance.ack_failed.wait(), timeout=60.0)
        await _until(lambda: consumer.health().status == "degraded", timeout=60.0)
        assert _delivery_state(instance) == [("claimed", 0)]
        assert delivered == [event_value]

        # The running poll loop, not a direct dispatch call, reclaims the stale row.
        # The poll loop always passes its configured max_attempts to claim_batch,
        # and that cap now reaches the SQLite claim layer (previously discarded),
        # so this reclaim is accounted as a real attempt: attempts goes to 1.
        await _until(lambda: delivered == [event_value, event_value], timeout=60.0)
        await _until(lambda: _delivery_state(instance) == [("done", 1)], timeout=60.0)
        await _until(lambda: consumer.health() == ConsumerHealth(True, "ready"), timeout=60.0)
    finally:
        await consumer.stop()
        await _close_test_broker(instance)


async def test_one_prune_run_empties_a_backlog_larger_than_one_batch(broker: ShmBroker) -> None:
    await broker.subscribe([TARGET], GROUP)
    connection = sqlite3.connect(broker.store_location)
    try:
        connection.executemany(
            "INSERT INTO shm_publication "
            "(id, target, event_type, payload, created_at, retained_until) "
            "VALUES (?, ?, ?, ?, 0, 0)",
            [(f"p-{index}", TARGET, EVENT_TYPE, b"{}") for index in range(2500)],
        )
        connection.execute(
            "INSERT INTO shm_delivery "
            "(publication_id, consumer_group, status, attempts, available_at, "
            "claim_generation, completed_at, created_at) "
            "SELECT id, ?, 'dead', 1, 0, 1, 0, 0 FROM shm_publication",
            (GROUP,),
        )
        connection.commit()
        consumer = _consumer(
            broker,
            InMemoryEventBus(),
            JsonEventSerializer(),
            prune_interval_s=0.01,
            retention_age_seconds=1,
        )
        stop_after_one_run = iter([False, True])
        consumer._should_stop = lambda: next(stop_after_one_run)  # type: ignore[method-assign]

        await consumer._prune_loop()

        left = connection.execute("SELECT COUNT(*) FROM shm_publication").fetchone()[0]
    finally:
        connection.close()
    assert left == 0


async def test_prune_enablement_respects_interval_and_retention(broker: ShmBroker) -> None:
    disabled = _consumer(
        broker,
        InMemoryEventBus(),
        JsonEventSerializer(),
        prune_interval_s=0,
        retention_age_seconds=60,
    )
    enabled = _consumer(
        broker,
        InMemoryEventBus(),
        JsonEventSerializer(),
        prune_interval_s=30,
        retention_age_seconds=60,
    )

    assert not disabled._prune_enabled()
    assert enabled._prune_enabled()


async def test_empty_shm_consumer_reconciles_without_background_tasks(
    broker: ShmBroker,
) -> None:
    await broker.subscribe([TARGET], GROUP)
    consumer = ShmConsumer(
        broker=broker,
        bus=InMemoryEventBus(),
        serializer=JsonEventSerializer(),
        consumer_name="worker-without-listeners",
        group=GROUP,
        targets=[],
        prune_interval_s=30,
        retention_age_seconds=60,
    )

    await consumer.start()
    try:
        assert await broker._cold.get_subscriptions() == {}
        assert consumer._task is None
        assert consumer._prune_task is None
        assert consumer.health() == ConsumerHealth(ready=True, status="ready")
    finally:
        await consumer.stop()


async def test_stop_before_start_and_repeated_stop_are_safe(broker: ShmBroker) -> None:
    consumer = _consumer(broker, InMemoryEventBus(), JsonEventSerializer())

    await consumer.stop()
    await consumer.start()
    await consumer.stop()
    await consumer.stop()

    assert consumer._task is None
    assert consumer._prune_task is None
    assert consumer.health() == ConsumerHealth(ready=False, status="stopped")


async def test_health_reports_unexpected_poll_loop_death(broker: ShmBroker) -> None:
    consumer = _consumer(
        broker,
        InMemoryEventBus(),
        JsonEventSerializer(),
        prune_interval_s=60,
        retention_age_seconds=3600,
    )

    async def crash() -> None:
        raise RuntimeError("shm poll loop crashed")

    consumer._run = crash  # type: ignore[method-assign]
    try:
        await consumer.start()
        await _until(lambda: consumer.health().status == "failed")

        health = consumer.health()
        assert health.ready is False
        assert health.detail == "shm poll loop crashed"
        failed_task = consumer._task
        stale_prune_task = consumer._prune_task
        assert failed_task is not None and failed_task.done()
        assert stale_prune_task is not None and not stale_prune_task.done()

        async def run_after_restart() -> None:
            await asyncio.Event().wait()

        consumer._run = run_after_restart  # type: ignore[method-assign]
        await consumer.start()
        await asyncio.sleep(0)

        assert consumer._task is not failed_task
        assert consumer._task is not None and not consumer._task.done()
        assert stale_prune_task.done()
        assert consumer._prune_task is not stale_prune_task
        assert consumer.health() == ConsumerHealth(ready=True, status="ready")
    finally:
        await consumer.stop()


async def test_runtime_registry_builds_working_shm_consumer(
    make_fake_app: Callable[..., str],
    tmp_path: Path,
) -> None:
    make_fake_app({"orders": ""})
    configure(
        package="fakeapp",
        topology="processes",
        broker="shm",
        broker_options={
            "url": str(tmp_path / "runtime-consumer.db"),
            "shm_name": str(tmp_path / "runtime-consumer.hints"),
            "poll_interval_ms": "25",
            "batch_size": "7",
            "dispatch_concurrency": "2",
            "reclaim_stale_seconds": "3",
            "max_delivery_attempts": "4",
            "retention_age_seconds": "120",
            "prune_interval_seconds": "0",
        },
    )
    _runtime.ensure_bootstrapped()
    assert _runtime.broker_registry is not None
    assert _runtime.consumer_registry is not None

    runtime_broker = cast(ShmBroker, _runtime.broker_registry.get("shm"))
    delivered: list[ConsumerEvent] = []

    async def handle(item: ConsumerEvent) -> None:
        delivered.append(item)

    bus = InMemoryEventBus()
    bus.register(ConsumerEvent, handle)
    serializer = JsonEventSerializer(allowed_event_types=[ConsumerEvent])
    consumer = _runtime.consumer_registry.build(
        "shm",
        ConsumerSpec(
            scheme="shm",
            module_name="inventory",
            group=GROUP,
            consumer_name="worker-1",
            targets=(TARGET,),
            bus=bus,
            serializer=serializer,
            broker_registry=_runtime.broker_registry,
        ),
    )
    assert isinstance(consumer, ShmConsumer)
    assert consumer._broker is runtime_broker
    assert consumer._poll_interval_s == 0.025
    assert consumer._batch_size == 7
    assert consumer._dispatch_concurrency == 2
    assert consumer._reclaim_stale_seconds == 3
    assert consumer._max_attempts == 4
    assert consumer._retention_age_seconds == 120
    assert consumer._prune_interval_s == 0

    await consumer.start()
    try:
        await runtime_broker.publish(
            TARGET,
            serializer.serialize(ConsumerEvent("runtime")),
            {"event_type": EVENT_TYPE},
        )
        await _until(lambda: delivered == [ConsumerEvent("runtime")])
    finally:
        await consumer.stop()
        await runtime_broker.close()
        runtime_broker._ring.unlink()


async def test_listener_that_never_returns_degrades_health_and_logs_its_event(
    broker: ShmBroker, caplog: pytest.LogCaptureFixture
) -> None:
    serializer = JsonEventSerializer(allowed_event_types=[ConsumerEvent])
    bus = InMemoryEventBus()

    async def hang(evt: ConsumerEvent) -> None:
        await asyncio.Event().wait()

    bus.register(ConsumerEvent, hang)
    consumer = _consumer(broker, bus, serializer, reclaim_stale_seconds=0.05)
    await broker.publish(
        TARGET, serializer.serialize(ConsumerEvent("stuck")), {"event_type": EVENT_TYPE}
    )
    caplog.set_level(logging.ERROR, logger="modulith")
    await consumer.start()
    try:
        await _until(lambda: consumer.health().status == "degraded", timeout=60.0)
        health = consumer.health()
        assert health.ready is False
        assert EVENT_TYPE in (health.detail or "")
        await _until(
            lambda: any(
                record.levelno == logging.ERROR and EVENT_TYPE in record.getMessage()
                for record in caplog.records
            ),
            timeout=60.0,
        )
    finally:
        await consumer.stop()


def _stale_warnings(caplog: pytest.LogCaptureFixture, target: str) -> list[str]:
    return [
        r.getMessage()
        for r in caplog.records
        if r.levelno == logging.WARNING
        and "drop-group" in r.getMessage()
        and target in r.getMessage()
    ]


async def test_shm_consumer_warns_once_about_deliveries_for_a_target_it_no_longer_consumes(
    broker: ShmBroker, caplog: pytest.LogCaptureFixture
) -> None:
    await broker.subscribe([TARGET, "stale-stream"], GROUP)
    for _ in range(2):
        await broker.publish("stale-stream", b"{}", {"event_type": "t.Stale"})
    delivered: list[ConsumerEvent] = []

    async def handler(evt: ConsumerEvent) -> None:
        delivered.append(evt)

    bus = InMemoryEventBus()
    bus.register(ConsumerEvent, handler)
    serializer = JsonEventSerializer(allowed_event_types=[ConsumerEvent])
    consumer = _consumer(broker, bus, serializer)
    caplog.set_level(logging.WARNING)
    await consumer.start()
    try:
        for name in ("a", "b", "c"):
            await broker.publish(
                TARGET, serializer.serialize(ConsumerEvent(name)), {"event_type": EVENT_TYPE}
            )
        await _until(lambda: len(delivered) == 3)
    finally:
        await consumer.stop()

    warnings = _stale_warnings(caplog, "stale-stream")
    assert len(warnings) == 1
    assert "2 undelivered" in warnings[0]
    assert f"modulith broker drop-group {GROUP} --target stale-stream" in warnings[0]
    assert _stale_warnings(caplog, TARGET) == []


async def test_empty_shm_consumer_warns_about_deliveries_its_group_still_holds(
    broker: ShmBroker, caplog: pytest.LogCaptureFixture
) -> None:
    await broker.subscribe(["stale-stream"], GROUP)
    await broker.publish("stale-stream", b"{}", {"event_type": "t.Stale"})
    consumer = ShmConsumer(
        broker=broker,
        bus=InMemoryEventBus(),
        serializer=JsonEventSerializer(),
        consumer_name="worker-1",
        group=GROUP,
        targets=[],
        poll_interval_s=0.01,
    )
    caplog.set_level(logging.WARNING)
    await consumer.start()
    await consumer.stop()

    warnings = _stale_warnings(caplog, "stale-stream")
    assert len(warnings) == 1
    assert "1 undelivered" in warnings[0]


async def test_shm_stale_warning_does_not_say_publishes_keep_adding_to_a_dropped_subscription(
    broker: ShmBroker, caplog: pytest.LogCaptureFixture
) -> None:
    await broker.subscribe([TARGET, "stale-stream"], GROUP)
    await broker.publish("stale-stream", b"{}", {"event_type": "t.Stale"})
    consumer = _consumer(broker, InMemoryEventBus(), JsonEventSerializer())
    caplog.set_level(logging.WARNING)
    await consumer.start()
    try:
        subscriptions = await broker._cold.get_subscriptions()
    finally:
        await consumer.stop()

    assert "stale-stream" not in subscriptions
    (warning,) = _stale_warnings(caplog, "stale-stream")
    assert "1 undelivered message(s) stay queued." in warning
    assert "keep adding" not in warning
    assert f"modulith broker drop-group {GROUP} --target stale-stream" in warning


async def test_database_stale_warning_keeps_saying_publishes_keep_adding_to_the_subscription(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    pytest.importorskip("aiosqlite")
    from sqlalchemy.ext.asyncio import create_async_engine
    from sqlalchemy.pool import NullPool

    from modulith.adapters.db_broker import DatabaseBroker, DatabaseConsumer

    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'db.db'}", poolclass=NullPool)
    try:
        db_broker = DatabaseBroker(engine=engine)
        await db_broker.subscribe([TARGET, "stale-stream"], GROUP)
        await db_broker.publish("stale-stream", b"{}", {"event_type": "t.Stale"})
        consumer = DatabaseConsumer(
            broker=db_broker,
            bus=InMemoryEventBus(),
            serializer=JsonEventSerializer(),
            consumer_name="worker-1",
            group=GROUP,
            targets=[TARGET],
            poll_interval_s=0.01,
        )
        caplog.set_level(logging.WARNING)
        await consumer.start()
        await consumer.stop()
    finally:
        await engine.dispose()

    (warning,) = _stale_warnings(caplog, "stale-stream")
    assert "1 undelivered message(s) stay queued and new publishes keep adding to them." in warning
