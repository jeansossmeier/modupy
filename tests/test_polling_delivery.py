"""Delivery scheduling of the polling consumer behind the SHM and database brokers.

Each test runs against both brokers: they share ``PollingConsumer``, and each
implements the claim-time charge for a delivery its consumer died or wedged in.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import sqlite3
import sys
import threading
import time
import traceback
import types
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from sqlalchemy import event as sa_event
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import AsyncAdaptedQueuePool, NullPool, StaticPool

from modulith import configure, event
from modulith.adapters import _delivery_dispatch, db_broker
from modulith.adapters._consumer_protocol import RECLAIMED_MID_DISPATCH
from modulith.adapters._polling_consumer import PollingConsumer
from modulith.adapters.db_broker import DatabaseBroker, DatabaseConsumer
from modulith.adapters.shm_broker import ShmBroker, ShmConsumer
from modulith.event_bus import InMemoryEventBus
from modulith.runtime import _runtime
from modulith.serializers import JsonEventSerializer


@event
@dataclass(frozen=True)
class Ticket:
    name: str


@event
@dataclass(frozen=True)
class Memo:
    """A loaded event type no listener of the consumer under test handles."""

    name: str


EVENT_TYPE = f"{Ticket.__module__}.{Ticket.__qualname__}"
MEMO_TYPE = f"{Memo.__module__}.{Memo.__qualname__}"
TARGET = "tickets"
GROUP = "modulith-agent"
SERIALIZER = JsonEventSerializer(allowed_event_types=[Ticket])


class _Crashable:
    """Drops every write once ``crashed`` is set, as a killed process makes none."""

    crashed = False
    acked = 0
    renewed = 0
    # The next claim of these groups finds the claims of a dead consumer lapsed, however
    # long they last.
    lapsed: frozenset[str] = frozenset()

    async def claim_batch(self, group: str, **options: Any) -> list[dict[str, Any]]:
        if group in self.lapsed:
            self.lapsed -= {group}
            options["reclaim_stale_seconds"] = 0.0
        return await super().claim_batch(group, **options)  # type: ignore[misc, no-any-return]

    async def renew_claims(
        self, row_ids: list[str], *, consumer_name: str, start_dispatch: bool = False
    ) -> int:
        if self.crashed:
            return 0
        renewed: int = await super().renew_claims(  # type: ignore[misc]
            row_ids, consumer_name=consumer_name, start_dispatch=start_dispatch
        )
        self.renewed += renewed
        return renewed

    async def ack(self, row_id: str, *, consumer_name: str) -> None:
        if not self.crashed:
            await super().ack(row_id, consumer_name=consumer_name)  # type: ignore[misc]
            self.acked += 1

    async def fail(self, row_id: str, error: str, *, consumer_name: str, max_attempts: int) -> bool:
        if self.crashed:
            return False
        return await super().fail(  # type: ignore[misc, no-any-return]
            row_id, error, consumer_name=consumer_name, max_attempts=max_attempts
        )

    async def release_claims(self, row_ids: list[str], *, consumer_name: str) -> int:
        if self.crashed:
            return 0
        return await super().release_claims(  # type: ignore[misc, no-any-return]
            row_ids, consumer_name=consumer_name
        )

    async def release_interrupted_claims(self, row_ids: list[str], *, consumer_name: str) -> int:
        if self.crashed:
            return 0
        return await super().release_interrupted_claims(  # type: ignore[misc, no-any-return]
            row_ids, consumer_name=consumer_name
        )


class _CrashableShm(_Crashable, ShmBroker):
    pass


class _CrashableDatabase(_Crashable, DatabaseBroker):
    pass


@pytest.fixture(params=["shm", "database"])
async def broker(
    request: pytest.FixtureRequest, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[Any]:
    # A busy machine takes seconds for a write, and no test here is about giving one up.
    monkeypatch.setattr(db_broker, "_SQLITE_BUSY_TOTAL_BUDGET_S", 60.0)
    if request.param == "shm":
        shm = _CrashableShm(shm_name="delivery-hints", db_path=str(tmp_path / "shm.db"))
        try:
            yield shm
        finally:
            await shm.close()
            shm._ring.unlink()
        return
    url = f"sqlite+aiosqlite:///{tmp_path / 'broker.db'}"
    if request.param == "single_connection":
        engine = create_async_engine(
            url, poolclass=AsyncAdaptedQueuePool, pool_size=1, max_overflow=0
        )
    else:
        engine = create_async_engine(url, poolclass=NullPool)
    # WAL and a busy timeout, as on every SQLite broker built from a URL: without
    # them readers and writers block each other, and a loaded run's writes time out.
    db_broker._install_sqlite_pragmas(engine, db_broker._DEFAULT_SQLITE_BUSY_TIMEOUT_MS, "NORMAL")
    database = _CrashableDatabase(engine=engine)
    try:
        yield database
    finally:
        await engine.dispose()


def _consumer(
    broker: Any, bus: InMemoryEventBus, name: str, *, group: str = GROUP, **options: Any
) -> PollingConsumer:
    factory = ShmConsumer if isinstance(broker, ShmBroker) else DatabaseConsumer
    consumer: PollingConsumer = factory(
        broker=broker,
        bus=bus,
        serializer=SERIALIZER,
        consumer_name=name,
        group=group,
        targets=[TARGET],
        poll_interval_s=0.01,
        **options,
    )
    return consumer


async def _publish(broker: Any, *names: str) -> None:
    for name in names:
        await broker.publish(TARGET, SERIALIZER.serialize(Ticket(name)), {"event_type": EVENT_TYPE})


async def _until(predicate: Callable[[], bool], *, timeout: float = 60.0) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while not predicate():
        if asyncio.get_running_loop().time() >= deadline:
            raise AssertionError("condition was not met before timeout")
        await asyncio.sleep(0.01)


async def test_a_poison_row_that_kills_its_process_dead_letters_alone(
    broker: Any, caplog: pytest.LogCaptureFixture
) -> None:
    """Healthy rows running beside a row that kills the process are charged by
    the first reclaim with it. Each charged row then runs alone, so the crashes
    that follow charge only the killer: it is dead-lettered, with an ERROR,
    and every healthy row is delivered at least once."""
    max_attempts = 3
    healthy = {"h1", "h2", "h3", "h4"}
    delivered: list[str] = []
    crashed = asyncio.Event()

    async def triage(ticket: Ticket) -> None:
        if ticket.name == "poison":
            # Let the rows claimed with it start, so the crash catches them running.
            await asyncio.sleep(0.15)
            # A row whose listener ended and whose ack is still to come would run again.
            await _until(lambda: broker.acked == len(delivered))
            broker.crashed = True
            crashed.set()
            await asyncio.Event().wait()
        if incarnation == 1:
            # Every row starts beside the poison here. A killed process finishes
            # none of them, so neither may this one, however late its stop comes.
            await asyncio.Event().wait()
        await asyncio.sleep(0.3)
        if broker.crashed:
            await asyncio.Event().wait()  # it died with its process
        delivered.append(ticket.name)

    bus = InMemoryEventBus()
    bus.register(Ticket, triage)
    await broker.subscribe([TARGET], GROUP)
    await _publish(broker, "h1", "h2", "poison", "h3", "h4")
    caplog.set_level(logging.WARNING, logger="modulith.adapters")

    async def dead_letters() -> list[Any]:
        return list(await broker.list_dead_letters())

    def errors() -> list[str]:
        return [r.getMessage() for r in caplog.records if r.levelno == logging.ERROR]

    for incarnation in range(1, 2 * max_attempts + 2):
        crashed.clear()
        broker.crashed = False
        broker.lapsed = {GROUP}
        consumer = _consumer(
            broker,
            bus,
            f"agent-{incarnation}",
            max_attempts=max_attempts,
            reclaim_stale_seconds=60.0,
        )
        await consumer.start()
        try:
            deadline = asyncio.get_running_loop().time() + 60.0
            while not crashed.is_set() and not await dead_letters():
                assert asyncio.get_running_loop().time() < deadline, "no crash and no dead letter"
                await asyncio.sleep(0.02)
            if not crashed.is_set():
                # The healthy rows still queued are delivered next, and the ERROR
                # follows the commit; the assertions below say what is missing.
                with contextlib.suppress(AssertionError):
                    await _until(lambda: set(delivered) == healthy and bool(errors()))
        finally:
            # With its default drain grace: a stop cutting a claim mid-transaction
            # can drop the claim's dead-letter ERROR or leave the next start locked out.
            await consumer.stop()
        if not crashed.is_set():
            break

    dead = await dead_letters()
    assert set(delivered) == healthy
    assert [(row.event_type, row.attempts) for row in dead] == [(EVENT_TYPE, max_attempts)]
    (error,) = errors()
    assert "dead-lettered" in error
    assert EVENT_TYPE in error


async def test_a_row_that_kills_its_process_spares_the_other_module_of_the_worker(
    broker: Any,
) -> None:
    """A worker runs one consumer per hosted module, and a crash charges the rows
    of all of them. Charged twice, the healthy row runs beside no other, so the
    row that kills the process cannot use up its last attempt."""
    max_attempts = 3
    crashed = asyncio.Event()
    billing = asyncio.Event()
    billed: list[str] = []

    async def kill(ticket: Ticket) -> None:
        # The crash catches the other module's row running whenever both may run.
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(billing.wait(), 0.5)
        broker.crashed = True
        crashed.set()
        await asyncio.Event().wait()

    async def bill(ticket: Ticket) -> None:
        billing.set()
        await asyncio.sleep(0.3)
        if broker.crashed:
            await asyncio.Event().wait()  # it died with its process
        billed.append(ticket.name)

    listeners = {GROUP: kill, "modulith-billing": bill}
    for group in listeners:
        await broker.subscribe([TARGET], group)
    await _publish(broker, "a")

    async def dead_groups() -> list[str]:
        return sorted([row.consumer_group for row in await broker.list_dead_letters()])

    for incarnation in range(1, 3 * max_attempts):
        crashed.clear()
        billing.clear()
        broker.crashed = False
        broker.lapsed = set(listeners)
        consumers = []
        for group, listener in listeners.items():
            bus = InMemoryEventBus()
            bus.register(Ticket, listener)
            options = {"max_attempts": max_attempts, "reclaim_stale_seconds": 60.0}
            consumers.append(_consumer(broker, bus, f"{incarnation}", group=group, **options))
        await asyncio.gather(*(consumer.start() for consumer in consumers))
        try:
            deadline = asyncio.get_running_loop().time() + 60.0
            while not crashed.is_set() and len(await dead_groups()) + len(billed) < 2:
                assert asyncio.get_running_loop().time() < deadline, "no crash and no end"
                await asyncio.sleep(0.02)
        finally:
            await asyncio.gather(*(consumer.stop() for consumer in consumers))
        if not crashed.is_set():
            break

    assert (billed, await dead_groups()) == (["a"], [GROUP])


async def _charge_twice(broker: Any, name: str) -> None:
    """Leave the row ``name`` as two crashes leave it, and claims of the group lapsed."""
    while True:
        rows = await broker.claim_batch(
            GROUP, batch_size=10, consumer_name="dead", reclaim_stale_seconds=0.0
        )
        for row in rows:
            if name.encode() in bytes(row["payload"]):
                if row["attempts"] == 2:
                    broker.lapsed = {GROUP}
                    return
                await broker.renew_claims([row["id"]], consumer_name="dead", start_dispatch=True)
        await asyncio.sleep(0.02)


async def test_a_row_charged_twice_behind_a_hung_listener_stops_no_other_module(
    broker: Any,
) -> None:
    """It cannot start before that listener returns, which may be never."""
    release = asyncio.Event()
    hung = asyncio.Event()
    mailed: list[str] = []
    billed: list[str] = []

    async def mail(ticket: Ticket) -> None:
        if ticket.name == "hang":
            hung.set()
            await release.wait()
        mailed.append(ticket.name)

    async def bill(ticket: Ticket) -> None:
        billed.append(ticket.name)

    await broker.subscribe([TARGET], GROUP)
    await _publish(broker, "hang", "killer")
    await _charge_twice(broker, "killer")
    await broker.subscribe([TARGET], "modulith-billing")
    consumers = []
    for group, listener in {GROUP: mail, "modulith-billing": bill}.items():
        bus = InMemoryEventBus()
        bus.register(Ticket, listener)
        options = {"dispatch_concurrency": 1, "reclaim_stale_seconds": 60.0}
        consumers.append(_consumer(broker, bus, "agent-1", group=group, **options))
    await consumers[0].start()
    try:
        await asyncio.wait_for(hung.wait(), 60.0)
        await consumers[1].start()
        await _publish(broker, "paid")
        # Shared memory also replays the two earlier messages to the new group.
        await _until(lambda: "paid" in billed)
        assert mailed == []
        release.set()
        await _until(lambda: len(mailed) == 3)
    finally:
        release.set()
        await asyncio.gather(*(consumer.stop() for consumer in consumers))


async def test_a_row_charged_twice_holds_the_other_modules_for_a_lease_at_most(
    broker: Any, caplog: pytest.LogCaptureFixture
) -> None:
    """A listener of a third module outlasts the hold, so the row starts beside it."""
    release = asyncio.Event()
    started: set[str] = set()

    async def report(ticket: Ticket) -> None:
        started.add(f"report {ticket.name}")
        await release.wait()

    async def mail(ticket: Ticket) -> None:
        started.add(f"mail {ticket.name}")

    async def bill(ticket: Ticket) -> None:
        started.add(f"bill {ticket.name}")

    await broker.subscribe([TARGET], GROUP)
    await _publish(broker, "killer")
    await _charge_twice(broker, "killer")
    listeners = {"modulith-reports": report, "modulith-billing": bill, GROUP: mail}
    consumers = []
    for group, listener in listeners.items():
        await broker.subscribe([TARGET], group)
        bus = InMemoryEventBus()
        bus.register(Ticket, listener)
        consumers.append(_consumer(broker, bus, "agent-1", group=group, reclaim_stale_seconds=1.0))
    caplog.set_level(logging.WARNING, logger="modulith.adapters")

    def holds() -> list[str]:
        return [r.getMessage() for r in caplog.records if "beside nothing else" in r.getMessage()]

    try:
        await consumers[0].start()
        await _publish(broker, "slow")
        await _until(lambda: "report slow" in started)
        await consumers[1].start()
        await consumers[2].start()
        await _until(lambda: bool(holds()))
        await _publish(broker, "paid")
        await _until(lambda: {"mail killer", "bill paid"} <= started)
    finally:
        release.set()
        await asyncio.gather(*(consumer.stop() for consumer in consumers))

    (line,) = holds()
    assert EVENT_TYPE in line
    assert f"{mail.__module__}.{mail.__qualname__}" in line
    assert f"for group {GROUP}" in line
    assert "for up to 1s" in line


@pytest.mark.parametrize(("retries", "concurrency"), [(1, 2), (2, 1), (9, 1)])
async def test_fresh_work_passes_a_queue_of_retries_waiting_for_another_module(
    broker: Any, monkeypatch: pytest.MonkeyPatch, retries: int, concurrency: int
) -> None:
    # Keep the running retry live for the whole test, but end its hold promptly.
    monkeypatch.setattr(_delivery_dispatch, "_MAX_HOLD_S", 0.05)
    retry_running = asyncio.Event()
    delivered: list[str] = []
    held_at_dispatch: list[int] = []

    async def block(ticket: Ticket) -> None:
        retry_running.set()
        await asyncio.Event().wait()

    async def deliver(ticket: Ticket) -> None:
        delivered.append(ticket.name)
        held_at_dispatch.append(len(consumer._gate.row_ids()))

    names = [f"retry-{i}" for i in range(retries)]
    for group in (GROUP, "billing"):
        await broker.subscribe([TARGET], group)
    await _publish(broker, *names)
    for group in (GROUP, "billing"):
        rows = await broker.claim_batch(group, batch_size=retries, consumer_name="lost")
        ids = [row["id"] for row in rows]
        await broker.renew_claims(ids, consumer_name="lost", start_dispatch=True)
        assert (
            await broker.claim_batch(
                group, batch_size=retries, consumer_name="peer", reclaim_stale_seconds=0
            )
            == []
        )

    first, second = InMemoryEventBus(), InMemoryEventBus()
    first.register(Ticket, block)
    second.register(Ticket, deliver)
    blocker = _consumer(broker, first, "a", batch_size=1, max_attempts=2, dispatch_concurrency=1)
    blocker._stop_drain_grace_s = 0
    consumer = _consumer(
        broker,
        second,
        "b",
        group="billing",
        batch_size=2,
        max_attempts=2,
        dispatch_concurrency=concurrency,
    )
    await blocker.start()
    try:
        await asyncio.wait_for(retry_running.wait(), 5)
        await consumer.start()
        await _until(lambda: len(consumer._gate.row_ids()) >= min(retries, 2), timeout=5)
        await _publish(broker, "fresh")
        await _until(lambda: bool(delivered), timeout=3)
        assert delivered == ["fresh"]
        assert held_at_dispatch[0] <= 2 + concurrency
        await blocker.stop()
        await _until(lambda: len(delivered) == retries + 1, timeout=5)
        assert sorted(delivered[1:]) == names
    finally:
        await blocker.stop()
        await consumer.stop()


async def test_filtered_poll_charges_stale_dispatches_without_idle_backoff(
    broker: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    await broker.subscribe([TARGET], GROUP)
    await _publish(broker, "waiting")
    [retry] = await broker.claim_batch(GROUP, batch_size=1, consumer_name="worker")
    retry["last_error"] = RECLAIMED_MID_DISPATCH
    await _publish(broker, *(f"stale-{i}" for i in range(13)))
    stale = await broker.claim_batch(GROUP, batch_size=13, consumer_name="lost")
    ids = [row["id"] for row in stale]
    assert await broker.renew_claims(ids, consumer_name="lost", start_dispatch=True) == 13
    await _publish(broker, "fresh", "next")

    # Expire only the lost worker's claims. Record actual idle waits instead
    # of racing a wall clock on a loaded test machine.
    claim = broker._claim_filtered
    batches: list[tuple[int, int]] = []
    idle_after: list[list[str]] = []

    async def claim_lapsed(*args: Any, **kwargs: Any) -> Any:
        kwargs["reclaim_stale_seconds"] = 0.0
        rows = await claim(*args, **kwargs)
        batches.append((len(rows), rows.charged))
        return rows

    async def idle(delay: float) -> None:
        idle_after.append(delivered.copy())
        await asyncio.Event().wait()

    monkeypatch.setattr(broker, "_claim_filtered", claim_lapsed)
    monkeypatch.setattr(_delivery_dispatch, "_MAX_HOLD_S", 0.2)
    delivered: list[str] = []

    async def deliver(ticket: Ticket) -> None:
        delivered.append(ticket.name)

    bus = InMemoryEventBus()
    bus.register(Ticket, deliver)
    consumer = _consumer(broker, bus, "worker", batch_size=8, dispatch_concurrency=1)
    monkeypatch.setattr(consumer, "_wait_when_idle", idle)
    other = _delivery_dispatch._DispatchGate(1, stuck_after_s=60)
    running = _delivery_dispatch._Admission(
        {"id": "other", "last_error": RECLAIMED_MID_DISPATCH}, time.monotonic(), exclusive=True
    )
    await other.enter(running)
    consumer._start_batch([retry])
    consumer._stop_drain_grace_s = 0
    try:
        await consumer.start()
        await _until(lambda: bool(idle_after), timeout=5)
        assert idle_after == [["fresh", "next"]]
        # Two pages reach fresh work, and only one row at a time is held
        # beside the blocked retry. The last, genuinely idle poll sleeps.
        assert batches == [(0, 8), (1, 5), (1, 0), (0, 0)]
    finally:
        await consumer.stop()
        other.leave(running)


async def test_an_ordinary_retry_can_pass_an_exclusive_one_waiting_for_another_module(
    broker: Any,
) -> None:
    await broker.subscribe([TARGET], GROUP)
    await _publish(broker, "exclusive")
    await _charge_twice(broker, "exclusive")
    # Keep the twice-charged row claimed until the consumer's first poll.
    broker.lapsed = set()
    await _publish(broker, "ordinary")
    [row] = await broker.claim_batch(GROUP, batch_size=1, consumer_name="lost")
    await broker.fail(row["id"], RECLAIMED_MID_DISPATCH, consumer_name="lost", max_attempts=3)
    broker.lapsed = {GROUP}
    delivered: list[str] = []

    async def deliver(ticket: Ticket) -> None:
        delivered.append(ticket.name)

    bus = InMemoryEventBus()
    bus.register(Ticket, deliver)
    consumer = _consumer(broker, bus, "b", batch_size=1, dispatch_concurrency=1, max_attempts=3)
    other = _delivery_dispatch._DispatchGate(1, stuck_after_s=60)
    running = _delivery_dispatch._Admission(
        {"id": "a", "last_error": RECLAIMED_MID_DISPATCH}, time.monotonic()
    )
    await other.enter(running)
    try:
        await consumer.start()
        await _until(lambda: bool(delivered), timeout=5)
        assert delivered == ["ordinary"]
        other.leave(running)
        await _until(lambda: delivered == ["ordinary", "exclusive"], timeout=5)
    finally:
        other.leave(running)
        await consumer.stop()


@pytest.mark.parametrize("max_attempts", [1, 2])
async def test_a_dead_letter_is_reported_when_the_consumer_stops_before_the_store_answers(
    broker: Any,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    max_attempts: int,
) -> None:
    """The store makes the row a dead letter although the stop cancels the call."""
    written = asyncio.Event()
    fail = broker.fail

    async def fail_and_never_answer(*args: Any, **options: Any) -> None:
        await fail(*args, **options)
        written.set()
        await asyncio.Event().wait()

    async def triage(ticket: Ticket) -> None:
        raise ValueError("no such customer")

    monkeypatch.setattr(broker, "fail", fail_and_never_answer)
    bus = InMemoryEventBus()
    bus.register(Ticket, triage)
    await broker.subscribe([TARGET], GROUP)
    await _publish(broker, "a")
    consumer = _consumer(broker, bus, "agent-1", max_attempts=max_attempts)
    consumer._stop_drain_grace_s = 0.0
    caplog.set_level(logging.ERROR, logger="modulith.adapters")
    await consumer.start()
    try:
        await asyncio.wait_for(written.wait(), 60.0)
    finally:
        await consumer.stop()

    reported = [r.getMessage() for r in caplog.records if "dead-lettered" in r.getMessage()]
    assert len(reported) == len(await broker.list_dead_letters()) == (max_attempts == 1)


async def test_the_renew_deadline_counts_from_each_rows_own_start(
    broker: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A row that waited for a dispatch slot keeps its claim and leaves health
    ready while its listener runs within the deadline, though the batch it was
    claimed in started longer ago than that."""
    reclaim_stale_seconds = 6.0  # renewed every 2 s, for 60 s
    skipped = 0.0
    monkeypatch.setattr(
        _delivery_dispatch,
        "time",
        SimpleNamespace(monotonic=lambda: time.monotonic() + skipped),
    )
    started: list[str] = []
    first_two_end = asyncio.Event()

    async def triage(ticket: Ticket) -> None:
        started.append(ticket.name)
        await (first_two_end if len(started) < 3 else asyncio.Event()).wait()

    bus = InMemoryEventBus()
    bus.register(Ticket, triage)
    await broker.subscribe([TARGET], GROUP)
    await _publish(broker, "a", "b", "c")
    consumer = _consumer(
        broker,
        bus,
        "agent-1",
        dispatch_concurrency=2,
        reclaim_stale_seconds=reclaim_stale_seconds,
    )
    consumer._stop_drain_grace_s = 0.0
    await consumer.start()
    try:
        await _until(lambda: len(started) == 2)
        skipped += 40.0
        first_two_end.set()
        await _until(lambda: len(started) == 3)
        await _until(lambda: broker.acked == 2)
        skipped += 40.0
        broker.renewed = 0
        await _until(lambda: broker.renewed >= 2)
        assert consumer.health().status == "ready"
        peer = await broker.claim_batch(
            GROUP,
            batch_size=10,
            consumer_name="agent-2",
            reclaim_stale_seconds=reclaim_stale_seconds,
        )
        assert peer == []
    finally:
        await consumer.stop()


async def test_a_hung_listener_does_not_stop_the_consumer_claiming_new_rows(broker: Any) -> None:
    """Rows published while one listener hangs are claimed and delivered as
    dispatch slots free up, and no more listeners than dispatch_concurrency
    ever run at once."""
    release = asyncio.Event()
    delivered: list[str] = []
    running = 0
    most_running = 0

    async def triage(ticket: Ticket) -> None:
        nonlocal running, most_running
        running += 1
        most_running = max(most_running, running)
        try:
            if ticket.name == "hang":
                await release.wait()
            else:
                await asyncio.sleep(0.05)
            delivered.append(ticket.name)
        finally:
            running -= 1

    bus = InMemoryEventBus()
    bus.register(Ticket, triage)
    await broker.subscribe([TARGET], GROUP)
    await _publish(broker, "hang")
    consumer = _consumer(broker, bus, "agent-1", dispatch_concurrency=2, reclaim_stale_seconds=5.0)
    await consumer.start()
    try:
        await _until(lambda: running == 1)
        later = [f"t{index}" for index in range(6)]
        await _publish(broker, *later)
        await _until(lambda: sorted(delivered) == later, timeout=60.0)
        assert most_running == 2
    finally:
        release.set()
        await consumer.stop()


async def test_a_consumer_never_runs_a_row_beside_itself_after_a_peer_charge(broker: Any) -> None:
    """A listener running past the renew deadline loses its claim, and a peer's
    claim charges the row back to pending. The consumer still running that
    listener does not claim the row again until the listener returns."""
    stale_s = 0.1  # the renew deadline is ten times this
    calls = 0
    running = 0
    most_running = 0
    first_may_end = asyncio.Event()

    async def triage(ticket: Ticket) -> None:
        nonlocal calls, running, most_running
        calls += 1
        running += 1
        most_running = max(most_running, running)
        try:
            if calls == 1:
                await first_may_end.wait()
        finally:
            running -= 1

    claim = broker.claim_batch
    claims = 0

    async def counted_claim(*args: Any, **kwargs: Any) -> list[dict[str, Any]]:
        nonlocal claims
        rows = await claim(*args, **kwargs)
        claims += 1
        return list(rows)

    broker.claim_batch = counted_claim
    bus = InMemoryEventBus()
    bus.register(Ticket, triage)
    await broker.subscribe([TARGET], GROUP)
    await _publish(broker, "slow")
    consumer = _consumer(broker, bus, "agent-1", max_attempts=5, reclaim_stale_seconds=stale_s)
    await consumer.start()
    try:
        await _until(lambda: calls == 1)
        await asyncio.sleep(12 * stale_s)
        peer = await claim(
            GROUP,
            batch_size=10,
            consumer_name="agent-2",
            reclaim_stale_seconds=stale_s,
            max_attempts=5,
            targets=[TARGET],
        )
        assert peer == []  # charged back to pending for the failure backoff

        await asyncio.sleep(0.2)  # past the backoff: the row is due again
        polled = claims
        await _until(lambda: claims >= polled + 3)
        assert calls == 1

        first_may_end.set()
        await _until(lambda: calls == 2)
    finally:
        first_may_end.set()
        await consumer.stop()
    assert most_running == 1


async def _trace_sqlite(broker: Any, trace: Callable[[str], None]) -> None:
    if isinstance(broker, ShmBroker):
        cold = broker._cold
        assert cold._store is not None
        await asyncio.get_running_loop().run_in_executor(
            cold._executor, cold._store._conn.set_trace_callback, trace
        )
    else:
        async with broker.engine.connect() as conn:
            raw = await conn.get_raw_connection()
            await raw.driver_connection.set_trace_callback(trace)


@contextlib.asynccontextmanager
async def _pause_sqlite(
    broker: Any, statement: str, *, at_commit: bool = True
) -> AsyncIterator[asyncio.Event]:
    """Hold the driver thread inside one statement or its transaction's COMMIT."""
    loop = asyncio.get_running_loop()
    reached = asyncio.Event()
    resume = threading.Event()
    matched = False

    def trace(sql: str) -> None:
        nonlocal matched
        if resume.is_set():
            return
        if statement in sql:
            matched = True
        if matched and (not at_commit or sql == "COMMIT"):
            loop.call_soon_threadsafe(reached.set)
            resume.wait(10)

    await _trace_sqlite(broker, trace)
    try:
        yield reached
    finally:
        resume.set()


@pytest.mark.parametrize("committed", [False, True], ids=["before-write", "lost-response"])
async def test_failed_dispatch_start_preserves_the_only_attempt(
    broker: Any, monkeypatch: pytest.MonkeyPatch, committed: bool
) -> None:
    delivered: list[str] = []

    async def deliver(ticket: Ticket) -> None:
        delivered.append(ticket.name)

    bus = InMemoryEventBus()
    bus.register(Ticket, deliver)
    consumer = _consumer(broker, bus, "worker", max_attempts=1)
    peer = _consumer(broker, bus, "peer", max_attempts=1)
    await broker.subscribe([TARGET], GROUP)
    await _publish(broker, "one")
    rows = await broker.claim_batch(GROUP, batch_size=1, consumer_name="worker", max_attempts=1)
    renew = broker.renew_claims
    writes: list[int] = []

    async def missing_response(*args: Any, **kwargs: Any) -> int:
        if not kwargs.get("start_dispatch"):
            return int(await renew(*args, **kwargs))
        if committed:
            writes.append(await renew(*args, **kwargs))
        raise TimeoutError("no response to dispatch start")

    with monkeypatch.context() as patch:
        patch.setattr(broker, "renew_claims", missing_response)
        await consumer._dispatch_batch(rows)
    assert writes == ([1] if committed else [])
    assert delivered == []
    [row] = await broker.claim_batch(
        GROUP, batch_size=1, consumer_name="peer", reclaim_stale_seconds=3600, max_attempts=1
    )
    assert (row["attempts"], row["last_error"]) == (0, None)
    await peer._dispatch_batch([row])
    assert delivered == ["one"]
    assert await broker.list_dead_letters() == []


@pytest.mark.parametrize(
    ("memory", "at_commit"),
    [(False, True), (True, True), (True, False)],
    ids=["file-commit", "static-pool-commit", "static-pool-select"],
)
async def test_stop_during_sqlite_claim_returns_the_row_and_allows_restart(
    tmp_path: Path, memory: bool, at_commit: bool
) -> None:
    engine = (
        create_async_engine("sqlite+aiosqlite://", poolclass=StaticPool)
        if memory
        else create_async_engine(
            f"sqlite+aiosqlite:///{tmp_path / 'claim.db'}",
            poolclass=AsyncAdaptedQueuePool,
            pool_size=1,
            max_overflow=0,
        )
    )
    broker = _CrashableDatabase(engine=engine)
    delivered: list[str] = []

    async def deliver(ticket: Ticket) -> None:
        delivered.append(ticket.name)

    bus = InMemoryEventBus()
    bus.register(Ticket, deliver)
    consumer = _consumer(broker, bus, "worker")
    try:
        await broker.subscribe([TARGET], GROUP)
        await _publish(broker, "queued")
        consumer._stop_drain_grace_s = 0
        async with _pause_sqlite(
            broker, "ORDER BY broker_message.available_at", at_commit=at_commit
        ) as reached:
            await consumer.start()
            await asyncio.wait_for(reached.wait(), 5)
            poll = consumer._task
            assert poll is not None
            stop = asyncio.create_task(consumer.stop())
            await _until(lambda: poll.cancelling() > 0, timeout=5)
            poll.cancel()
            await asyncio.sleep(0)
            assert not stop.done()
        await asyncio.wait_for(stop, 5)
        assert poll.cancelled()
        assert delivered == []
        [row] = await broker.claim_batch(
            GROUP, batch_size=1, consumer_name="peer", reclaim_stale_seconds=3600
        )
        assert row["attempts"] == 0
        assert await broker.release_claims([row["id"]], consumer_name="peer") == 1
        consumer._stop_drain_grace_s = 1
        await consumer.start()
        await _until(lambda: broker.acked == 1, timeout=5)
        assert delivered == ["queued"]
    finally:
        await consumer.stop()
        await engine.dispose()


@pytest.mark.parametrize("at_commit", [False, True], ids=["update", "commit"])
async def test_cancelling_dispatch_start_preserves_the_injected_memory_database(
    at_commit: bool,
) -> None:
    engine = create_async_engine("sqlite+aiosqlite://", poolclass=StaticPool)
    broker = _CrashableDatabase(engine=engine)
    delivered: list[str] = []

    async def deliver(ticket: Ticket) -> None:
        delivered.append(ticket.name)

    bus = InMemoryEventBus()
    bus.register(Ticket, deliver)
    consumer = _consumer(broker, bus, "worker", max_attempts=1, dispatch_concurrency=1)
    consumer._stop_drain_grace_s = 0
    try:
        await broker.subscribe([TARGET], GROUP)
        await _publish(broker, "queued")
        async with _pause_sqlite(broker, "SET claimed_at=", at_commit=at_commit) as reached:
            await consumer.start()
            await asyncio.wait_for(reached.wait(), 5)
            [batch] = consumer._batches
            stop = asyncio.create_task(consumer.stop())
            await _until(lambda: batch.cancelling() > 0, timeout=5)
            assert not stop.done()
        await asyncio.wait_for(stop, 5)
        assert delivered == []
        [row] = await broker.claim_batch(
            GROUP, batch_size=1, consumer_name="peer", reclaim_stale_seconds=3600, max_attempts=1
        )
        assert (row["attempts"], row["last_error"]) == (0, None)
    finally:
        await consumer.stop()
        await engine.dispose()


@pytest.mark.parametrize("broker", ["single_connection"], indirect=True)
async def test_claim_can_be_cancelled_while_waiting_for_the_only_connection(broker: Any) -> None:
    await broker.subscribe([TARGET], GROUP)
    await _publish(broker, "queued")
    async with broker.engine.connect():
        claim = asyncio.create_task(broker.claim_batch(GROUP, batch_size=1, consumer_name="a"))
        done, _ = await asyncio.wait({claim}, timeout=0.05)
        assert not done
        claim.cancel()
        done, _ = await asyncio.wait({claim}, timeout=1)
        assert done and claim.cancelled()
    [row] = await broker.claim_batch(GROUP, batch_size=1, consumer_name="peer")
    assert row["attempts"] == 0


@pytest.mark.parametrize("late_result", ["cancel", "rows"])
async def test_abandoned_poll_cannot_dispatch_or_cancel_work_after_restart(
    broker: Any, monkeypatch: pytest.MonkeyPatch, late_result: str
) -> None:
    entered, resume = asyncio.Event(), asyncio.Event()
    running, finish = asyncio.Event(), asyncio.Event()
    delivered: list[str] = []
    claim = broker.claim_batch

    async def delayed_claim(*args: Any, **kwargs: Any) -> Any:
        rows = await claim(*args, **kwargs)
        entered.set()
        while not resume.is_set():
            with contextlib.suppress(asyncio.CancelledError):
                await resume.wait()
        if late_result == "cancel":
            raise asyncio.CancelledError
        return rows

    async def deliver(ticket: Ticket) -> None:
        delivered.append(ticket.name)
        running.set()
        await finish.wait()

    bus = InMemoryEventBus()
    bus.register(Ticket, deliver)
    consumer = _consumer(broker, bus, "worker", dispatch_concurrency=1)
    consumer._stop_drain_grace_s = 0
    consumer._stop_timeout_s = 0.05
    await broker.subscribe([TARGET], GROUP)
    if late_result == "rows":
        await _publish(broker, "old")
    try:
        with monkeypatch.context() as patch:
            patch.setattr(broker, "claim_batch", delayed_claim)
            await consumer.start()
            await asyncio.wait_for(entered.wait(), 5)
            old = consumer._task
            assert old is not None
            await asyncio.wait_for(consumer.stop(), 2)
            assert not old.done()
        await _publish(broker, "new")
        await consumer.start()
        await asyncio.wait_for(running.wait(), 5)
        [current] = consumer._batches
        resume.set()
        await _until(old.done, timeout=2)
        assert not current.done() and not current.cancelling()
        assert consumer.health().ready
        assert delivered == ["new"]
        finish.set()
        await _until(lambda: broker.acked >= 1, timeout=5)
        if late_result == "rows":
            await _until(lambda: broker.acked == 2, timeout=5)
            assert delivered == ["new", "old"]
    finally:
        resume.set()
        finish.set()
        await consumer.stop()


@pytest.mark.parametrize("broker", ["shm", "single_connection"], indirect=True)
async def test_stop_during_heartbeat_cleanup_returns_the_waiting_retry(
    broker: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Another module's exclusive retry blocks admission, even on a different store.
    monkeypatch.setattr(_delivery_dispatch, "_MAX_HOLD_S", 0.01)
    other = DatabaseBroker("sqlite+aiosqlite://")
    running, finish = asyncio.Event(), asyncio.Event()
    delivered: list[str] = []

    async def block(ticket: Ticket) -> None:
        running.set()
        await finish.wait()

    async def deliver(ticket: Ticket) -> None:
        delivered.append(ticket.name)

    first, second = InMemoryEventBus(), InMemoryEventBus()
    first.register(Ticket, block)
    second.register(Ticket, deliver)
    blocker = _consumer(other, first, "other", max_attempts=2)
    consumer = _consumer(broker, second, "worker", max_attempts=2, reclaim_stale_seconds=0.6)
    consumer._poll_interval_s = 10
    try:
        for store in (broker, other):
            await store.subscribe([TARGET], GROUP)
            await _publish(store, "retry")
            [row] = await store.claim_batch(GROUP, batch_size=1, consumer_name="lost")
            await store.renew_claims([row["id"]], consumer_name="lost", start_dispatch=True)
            await store.claim_batch(
                GROUP, batch_size=1, consumer_name="peer", reclaim_stale_seconds=0
            )
        await blocker.start()
        await asyncio.wait_for(running.wait(), 5)
        async with _pause_sqlite(broker, "SET claimed_at=") as renewing:
            await consumer.start()
            await asyncio.wait_for(renewing.wait(), 5)
            [batch] = consumer._batches
            stop = asyncio.create_task(consumer.stop())
            await _until(lambda: consumer._stopping, timeout=5)
            finish.set()
            await _until(lambda: not consumer._gate.row_ids(), timeout=5)
            assert not batch.cancelling()
            await _until(lambda: batch.cancelling() > 0, timeout=5)
        await asyncio.wait_for(stop, 5)
        assert batch.cancelled()
        assert delivered == []
        [retry] = await broker.claim_batch(
            GROUP, batch_size=1, consumer_name="peer", reclaim_stale_seconds=3600
        )
        assert (retry["attempts"], retry["last_error"]) == (1, RECLAIMED_MID_DISPATCH)
    finally:
        finish.set()
        await consumer.stop()
        await blocker.stop()
        await other.close()


@pytest.mark.parametrize("broker", ["shm", "single_connection"], indirect=True)
async def test_stop_waits_for_unstarted_claim_release_after_drain_grace(
    broker: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    await broker.subscribe([TARGET], GROUP)
    await _publish(broker, "queued")
    consumer = _consumer(broker, InMemoryEventBus(), "worker")
    consumer._stop_drain_grace_s = 0.1
    claimed = asyncio.Event()
    releasing = asyncio.Event()
    claim = broker.claim_batch
    release = broker.release_claims

    async def delayed_claim(*args: Any, **kwargs: Any) -> Any:
        rows = await claim(*args, **kwargs)
        claimed.set()
        await _until(lambda: consumer._stopping, timeout=5)
        return rows

    async def observed_release(*args: Any, **kwargs: Any) -> Any:
        releasing.set()
        return await release(*args, **kwargs)

    monkeypatch.setattr(broker, "claim_batch", delayed_claim)
    monkeypatch.setattr(broker, "release_claims", observed_release)
    await consumer.start()
    try:
        await asyncio.wait_for(claimed.wait(), 5)
        poll = consumer._task
        assert poll is not None
        # Another operation takes the only checkout between claim and release.
        resource = (
            broker._cold._lock_for_running_loop()
            if isinstance(broker, ShmBroker)
            else broker.engine.connect()
        )
        async with resource:
            stop = asyncio.create_task(consumer.stop())
            await asyncio.wait_for(releasing.wait(), 5)
            await _until(lambda: poll.cancelling() > 0, timeout=5)
            # stop() itself can be cancelled and cancel the poll again.
            poll.cancel()
            await asyncio.sleep(0)
            assert not poll.done()
            assert not stop.done()
        await asyncio.wait_for(stop, 5)
        assert poll.cancelled()
        [row] = await claim(GROUP, batch_size=1, consumer_name="peer", reclaim_stale_seconds=3600)
        assert row["attempts"] == 0
    finally:
        await consumer.stop()


def _ticket(name: str) -> tuple[bytes, dict[str, str]]:
    return SERIALIZER.serialize(Ticket(name)), {"event_type": EVENT_TYPE}


@pytest.mark.parametrize(
    ("blocked", "published", "delivered_before_stop"),
    [
        (None, [_ticket("hang"), _ticket("queued")], []),
        ("renew_claims", [_ticket("t1")], []),
        ("ack", [(b"{}", {"event_type": MEMO_TYPE})], []),
        ("dead_letter", [(b"{}", {})], []),
        ("dead_letter", [(b"not json", {"event_type": EVENT_TYPE})], []),
        ("ack", [_ticket("t1")], ["t1"]),
    ],
    ids=[
        "waiting-for-a-slot",
        "start-of-dispatch-renewal",
        "ack-of-a-foreign-event-type",
        "dead-letter-of-a-row-without-event-type",
        "dead-letter-of-an-undeserializable-row",
        "ack-after-the-listener-returned",
    ],
)
async def test_a_stop_hands_back_uncharged_every_row_no_listener_failed(
    broker: Any,
    blocked: str | None,
    published: list[tuple[bytes, dict[str, str]]],
    delivered_before_stop: list[str],
) -> None:
    """A stop cancelling a row at any wait before its listener could fail hands
    the row back uncharged. Left claimed and marked started, the next reclaim
    would charge it and run it alone as a crash suspect."""
    reached = asyncio.Event()
    delivered: list[str] = []

    async def triage(ticket: Ticket) -> None:
        if ticket.name == "hang":
            reached.set()
            await asyncio.Event().wait()
        delivered.append(ticket.name)

    if blocked is not None:
        write = getattr(broker, blocked)

        async def blocked_write(*args: Any, **kwargs: Any) -> Any:
            if blocked != "renew_claims" or kwargs.get("start_dispatch"):
                reached.set()
                await asyncio.Event().wait()
            return await write(*args, **kwargs)

        setattr(broker, blocked, blocked_write)
    bus = InMemoryEventBus()
    bus.register(Ticket, triage)
    await broker.subscribe([TARGET], GROUP)
    for payload, headers in published:
        await broker.publish(TARGET, payload, headers)
    consumer = _consumer(broker, bus, "agent-1", dispatch_concurrency=1, reclaim_stale_seconds=30.0)
    consumer._stop_drain_grace_s = 0.0
    await consumer.start()
    try:
        await asyncio.wait_for(reached.wait(), 5.0)
    finally:
        await consumer.stop()

    rows = await broker.claim_batch(
        GROUP, batch_size=10, consumer_name="agent-2", reclaim_stale_seconds=30.0
    )
    assert [(row["attempts"], row["last_error"]) for row in rows] == [(0, None)] * len(published)
    assert delivered == delivered_before_stop


@pytest.mark.parametrize("broker", ["shm", "single_connection"], indirect=True)
@pytest.mark.parametrize("start_dispatch", [True, False], ids=["start", "heartbeat"])
async def test_consumer_refreshes_a_lease_that_expired_during_commit(
    broker: Any, monkeypatch: pytest.MonkeyPatch, start_dispatch: bool
) -> None:
    lease_s = 0.3
    ready, finish = asyncio.Event(), asyncio.Event()

    async def deliver(ticket: Ticket) -> None:
        ready.set()
        await finish.wait()

    bus = InMemoryEventBus()
    bus.register(Ticket, deliver)
    consumer = _consumer(broker, bus, "worker", reclaim_stale_seconds=lease_s, max_attempts=1)
    await broker.subscribe([TARGET], GROUP)
    await _publish(broker, "work")
    [row] = await broker.claim_batch(GROUP, batch_size=1, consumer_name="worker")
    admission = _delivery_dispatch._Admission(row, time.monotonic())
    in_flight = {row["id"]: admission}
    if not start_dispatch:
        await broker.renew_claims([row["id"]], consumer_name="worker", start_dispatch=True)
        monkeypatch.setattr(consumer, "_store_call_worked", lambda *args: ready.set())

    # Run the start and heartbeat independently so one cannot refresh the other's stamp.
    async with asyncio.TaskGroup() as tasks:
        async with _pause_sqlite(broker, "SET claimed_at=") as committing:
            task = tasks.create_task(
                consumer._dispatch_guarded(admission, in_flight)
                if start_dispatch
                else consumer._renew_loop(in_flight)
            )
            await asyncio.wait_for(committing.wait(), 5)
            await asyncio.sleep(lease_s + 0.05)
            assert not ready.is_set()
        await asyncio.wait_for(ready.wait(), 5)
        assert not await broker.claim_batch(
            GROUP, batch_size=1, consumer_name="peer", reclaim_stale_seconds=lease_s, max_attempts=1
        )
        assert await broker.list_dead_letters() == []
        finish.set()
        if not start_dispatch:
            task.cancel()


@pytest.mark.parametrize("broker", ["shm", "single_connection"], indirect=True)
@pytest.mark.parametrize("start_dispatch", [True, False], ids=["start", "heartbeat"])
async def test_renewal_waits_for_rollback_journal_readers_before_stamping_the_lease(
    broker: Any, tmp_path: Path, start_dispatch: bool
) -> None:
    await broker.subscribe([TARGET], GROUP)
    await _publish(broker, "work")
    [row] = await broker.claim_batch(GROUP, batch_size=1, consumer_name="a")
    if not start_dispatch:
        await broker.renew_claims([row["id"]], consumer_name="a", start_dispatch=True)

    loop = asyncio.get_running_loop()
    if isinstance(broker, ShmBroker):
        path = tmp_path / "shm.db"
        cold = broker._cold
        assert cold._store is not None
        conn = cold._store._conn
        mode = await loop.run_in_executor(
            cold._executor, lambda: conn.execute("PRAGMA journal_mode=DELETE").fetchone()[0]
        )
    else:
        path = tmp_path / "broker.db"
        async with broker.engine.connect() as connection:
            await connection.exec_driver_sql("PRAGMA busy_timeout=5000")
            mode = (await connection.exec_driver_sql("PRAGMA journal_mode=DELETE")).scalar()
    assert mode == "delete"
    waiting = asyncio.Event()

    def trace(sql: str) -> None:
        if sql.startswith("BEGIN"):
            loop.call_soon_threadsafe(waiting.set)

    await _trace_sqlite(broker, trace)
    with contextlib.closing(sqlite3.connect(path)) as reader:
        reader.execute("BEGIN")
        reader.execute("SELECT count(*) FROM sqlite_master").fetchone()
        await _check_renewal_after_lock(broker, row["id"], start_dispatch, reader, waiting)


@pytest.mark.parametrize("start_dispatch", [True, False], ids=["start", "heartbeat"])
async def test_renewal_lease_begins_after_the_sqlite_writer_releases_its_lock(
    broker: Any, tmp_path: Path, start_dispatch: bool
) -> None:
    await broker.subscribe([TARGET], GROUP)
    await _publish(broker, "work")
    [row] = await broker.claim_batch(GROUP, batch_size=1, consumer_name="a")
    if not start_dispatch:
        await broker.renew_claims([row["id"]], consumer_name="a", start_dispatch=True)

    loop = asyncio.get_running_loop()
    waiting = asyncio.Event()
    if isinstance(broker, ShmBroker):
        path = tmp_path / "shm.db"

        def trace(sql: str) -> None:
            if sql.startswith("BEGIN"):
                loop.call_soon_threadsafe(waiting.set)

        await _trace_sqlite(broker, trace)
    else:
        path = tmp_path / "broker.db"
        # Force the heartbeat through the busy retry path before the longer wait.
        retry = not start_dispatch

        @sa_event.listens_for(broker.engine.sync_engine, "connect")
        def set_timeout(conn: Any, record: Any) -> None:
            cursor = conn.cursor()
            try:
                cursor.execute(f"PRAGMA busy_timeout={10 if retry else 5000}")
            finally:
                cursor.close()

        @sa_event.listens_for(broker.engine.sync_engine, "before_cursor_execute")
        def observe(conn: Any, cursor: Any, sql: str, *args: Any) -> None:
            nonlocal retry
            if sql.startswith(("BEGIN", "UPDATE")):
                if retry:
                    retry = False
                else:
                    waiting.set()

    with contextlib.closing(sqlite3.connect(path)) as writer:
        writer.execute("BEGIN IMMEDIATE")
        await _check_renewal_after_lock(broker, row["id"], start_dispatch, writer, waiting)


async def _check_renewal_after_lock(
    broker: Any,
    row_id: str,
    start_dispatch: bool,
    blocker: sqlite3.Connection,
    waiting: asyncio.Event,
) -> None:
    lease_s = 1.0
    renewal = asyncio.create_task(
        broker.renew_claims([row_id], consumer_name="a", start_dispatch=start_dispatch)
    )
    try:
        await asyncio.wait_for(waiting.wait(), 5)
        await asyncio.sleep(lease_s + 0.2)
        assert not renewal.done()
    finally:
        unlocked_at = time.time()
        blocker.rollback()
        count = await asyncio.wait_for(renewal, 5)
    assert count == 1

    # Check the committed stamp from another connection before the peer polls.
    table = "shm_delivery" if isinstance(broker, ShmBroker) else "broker_message"
    stamp, started = blocker.execute(f"SELECT claimed_at, dispatch_started FROM {table}").fetchone()
    assert started
    if isinstance(stamp, str):
        stamp = datetime.fromisoformat(stamp).replace(tzinfo=UTC).timestamp()
    assert stamp >= unlocked_at - 0.001  # SQLite's server clock has millisecond precision.

    assert (
        await broker.claim_batch(
            GROUP, batch_size=1, consumer_name="peer", reclaim_stale_seconds=lease_s, max_attempts=1
        )
        == []
    )
    assert await broker.list_dead_letters() == []
    assert await broker.renew_claims([row_id], consumer_name="a") == 1


async def test_a_charged_reclaim_waits_out_the_failure_backoff(tmp_path: Path) -> None:
    """A reclaim that charges a delivery its consumer died in puts it back to
    pending for the failure backoff instead of handing it out at once; once
    the backoff ends it is claimed, marked as reclaimed mid-dispatch."""
    shm = ShmBroker(
        shm_name="backoff-hints",
        db_path=str(tmp_path / "backoff.db"),
        retry_backoff_base_seconds=0.4,
        retry_backoff_cap_seconds=0.4,
    )
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'b.db'}", poolclass=NullPool)
    database = DatabaseBroker(
        engine=engine, retry_backoff_base_seconds=0.4, retry_backoff_cap_seconds=0.4
    )
    try:
        for instance in (shm, database):
            await instance.subscribe([TARGET], GROUP)
            await _publish(instance, "a")
            (row,) = await instance.claim_batch(GROUP, batch_size=10, consumer_name="c1")
            await instance.renew_claims([row["id"]], consumer_name="c1", start_dispatch=True)

            reclaimed = await instance.claim_batch(
                GROUP, batch_size=10, consumer_name="c2", reclaim_stale_seconds=0.0
            )
            assert reclaimed == [], type(instance).__name__
            await asyncio.sleep(0.5)
            (later,) = await instance.claim_batch(GROUP, batch_size=10, consumer_name="c2")
            assert (later["attempts"], later["last_error"]) == (1, RECLAIMED_MID_DISPATCH)
    finally:
        await shm.close()
        shm._ring.unlink()
        await engine.dispose()


async def test_a_failed_delivery_waits_out_the_configured_backoff(tmp_path: Path) -> None:
    shm = ShmBroker(
        shm_name="fail-backoff-hints",
        db_path=str(tmp_path / "fail-backoff.db"),
        retry_backoff_base_seconds=0.4,
        retry_backoff_cap_seconds=0.4,
    )
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'f.db'}", poolclass=NullPool)
    database = DatabaseBroker(
        engine=engine, retry_backoff_base_seconds=0.4, retry_backoff_cap_seconds=0.4
    )
    try:
        for instance in (shm, database):
            await instance.subscribe([TARGET], GROUP)
            await _publish(instance, "a")
            (row,) = await instance.claim_batch(GROUP, batch_size=10, consumer_name="c1")
            failed_at = time.time()
            await instance.fail(row["id"], "boom", consumer_name="c1", max_attempts=5)

            claimed: list[dict[str, Any]] = []
            while not claimed:
                assert time.time() - failed_at < 60.0, "never due again"
                await asyncio.sleep(0.02)
                claimed = await instance.claim_batch(GROUP, batch_size=10, consumer_name="c1")
            # The store's clock counts in milliseconds.
            assert time.time() - failed_at > 0.39
            assert (claimed[0]["attempts"], claimed[0]["last_error"]) == (1, "boom")
    finally:
        await shm.close()
        shm._ring.unlink()
        await engine.dispose()


async def test_a_row_under_an_old_path_of_a_listened_class_is_delivered(
    broker: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A class moved and re-exported from its old module still answers to the
    old name an older producer keeps writing. The worker's serializer allows
    each class by its own name only, so the row is deserialized under that name
    instead of dead-lettered."""
    legacy = types.ModuleType("legacy_tickets")
    monkeypatch.setattr(legacy, "Ticket", Ticket, raising=False)
    monkeypatch.setitem(sys.modules, "legacy_tickets", legacy)
    delivered: list[str] = []

    async def triage(ticket: Ticket) -> None:
        delivered.append(ticket.name)

    bus = InMemoryEventBus()
    bus.register(Ticket, triage)
    await broker.subscribe([TARGET], GROUP)
    payload = SERIALIZER.serialize(Ticket("old"))
    await broker.publish(TARGET, payload, {"event_type": "legacy_tickets.Ticket"})
    consumer = _consumer(broker, bus, "agent-1")
    await consumer.start()
    try:
        await _until(lambda: delivered == ["old"])
    finally:
        await consumer.stop()


class _UnprintableError(Exception):
    """An exception whose text cannot be produced, like a third-party one whose
    ``__str__`` formats a missing attribute."""

    def __str__(self) -> str:
        raise AttributeError("detail")


async def test_a_listener_error_whose_text_cannot_be_produced_is_charged(
    broker: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Formatting the failure must not abort its charge and leave the row claimed
    until a reclaim treats it as a crash; the error stored is the repr."""
    charged: list[str] = []
    fail = broker.fail

    async def recording_fail(row_id: str, error: str, **kwargs: Any) -> bool:
        charged.append(error)
        return await fail(row_id, error, **kwargs)  # type: ignore[no-any-return]

    async def triage(ticket: Ticket) -> None:
        raise _UnprintableError

    monkeypatch.setattr(broker, "fail", recording_fail)
    bus = InMemoryEventBus()
    bus.register(Ticket, triage)
    await broker.subscribe([TARGET], GROUP)
    await _publish(broker, "t1")
    consumer = _consumer(broker, bus, "agent-1", reclaim_stale_seconds=30.0)
    await consumer.start()
    try:
        await _until(lambda: bool(charged))
    finally:
        await consumer.stop()
    assert charged == ["_UnprintableError: _UnprintableError()"]


class _UnprintableSerializer(JsonEventSerializer):
    def deserialize(self, data: bytes, event_type: str) -> Any:
        raise _UnprintableError


async def test_a_decode_error_whose_text_cannot_be_produced_is_dead_lettered(
    broker: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An event class whose constructor raises such an exception while decoding
    still dead-letters its row, with the repr as the error."""
    dead: list[str] = []
    dead_letter = broker.dead_letter

    async def recording_dead_letter(row_id: str, error: str, **kwargs: Any) -> None:
        dead.append(error)
        await dead_letter(row_id, error, **kwargs)

    async def triage(ticket: Ticket) -> None: ...

    monkeypatch.setattr(broker, "dead_letter", recording_dead_letter)
    bus = InMemoryEventBus()
    bus.register(Ticket, triage)
    await broker.subscribe([TARGET], GROUP)
    await _publish(broker, "t1")
    factory = ShmConsumer if isinstance(broker, ShmBroker) else DatabaseConsumer
    consumer = factory(
        broker=broker,
        bus=bus,
        serializer=_UnprintableSerializer(allowed_event_types=[Ticket]),
        consumer_name="agent-1",
        group=GROUP,
        targets=[TARGET],
        poll_interval_s=0.01,
    )
    await consumer.start()
    try:
        await _until(lambda: bool(dead))
    finally:
        await consumer.stop()
    assert dead == ["deserialize failed: _UnprintableError: _UnprintableError()"]


async def _dead_letter_of(broker: Any, error: Exception, *, max_attempts: int = 3) -> Any:
    """Deliver one event to a listener that always raises ``error``; its dead letter."""

    async def triage(ticket: Ticket) -> None:
        raise error

    bus = InMemoryEventBus()
    bus.register(Ticket, triage)
    await broker.subscribe([TARGET], GROUP)
    await _publish(broker, "t1")
    # A reclaim could not record an attempt within the wait below.
    consumer = _consumer(
        broker, bus, "agent-1", max_attempts=max_attempts, reclaim_stale_seconds=60.0
    )
    await consumer.start()
    try:
        deadline = asyncio.get_running_loop().time() + 60.0
        while not (dead := list(await broker.list_dead_letters())):
            assert asyncio.get_running_loop().time() < deadline, "never dead-lettered"
            await asyncio.sleep(0.02)
    finally:
        await consumer.stop()
    return dead[0]


@pytest.mark.parametrize(
    ("error", "recorded"),
    [(KeyError("sku"), "KeyError: 'sku'"), (AssertionError(), "AssertionError")],
)
async def test_a_listener_failure_is_recorded_with_its_type_and_one_traceback(
    broker: Any, caplog: pytest.LogCaptureFixture, error: Exception, recorded: str
) -> None:
    caplog.set_level(logging.WARNING, logger="modulith.adapters")

    dead = await _dead_letter_of(broker, error)

    assert (dead.attempts, dead.last_error) == (3, recorded)
    failures = [r for r in caplog.records if "dispatch failed for" in r.getMessage()]
    assert len(failures) == 3
    assert all(r.getMessage().endswith(recorded) for r in failures)
    assert [r.exc_info is not None for r in failures] == [True, False, False]
    assert "in triage" in caplog.text


async def test_a_failed_attempt_is_one_line_naming_the_listener_and_the_next_try(
    broker: Any, caplog: pytest.LogCaptureFixture
) -> None:
    configure(package="tickettest", auto_discover=False)
    _runtime.ensure_bootstrapped()
    caplog.set_level(logging.WARNING, logger="modulith")

    await _dead_letter_of(broker, KeyError("sku"))

    failed = f"listener {__name__}._dead_letter_of.<locals>.triage failed for Ticket"
    # A slow disk adds lines of its own.
    *attempts, dead_letter = (
        r for r in caplog.records if not r.getMessage().startswith("SQLite busy on write")
    )
    assert [(r.levelno, r.getMessage()) for r in attempts] == [
        (logging.ERROR, f"{failed} (attempt 1 of 3, next try in 50 ms): KeyError: 'sku'"),
        (logging.ERROR, f"{failed} (attempt 2 of 3, next try in 100 ms): KeyError: 'sku'"),
        (logging.ERROR, f"{failed} (attempt 3 of 3, the last one): KeyError: 'sku'"),
    ]
    assert "dead-lettered after 3 attempt(s): KeyError: 'sku'" in dead_letter.getMessage()
    # The traceback once, from the listener on: how modulith called it explains nothing.
    assert [bool(r.exc_info) for r in caplog.records] == [True, False, False, False]
    assert attempts[0].exc_info
    frames = traceback.extract_tb(attempts[0].exc_info[2])
    assert [frame.name for frame in frames] == ["triage"]


@pytest.mark.parametrize("sku", ["a\x00b", "a\ud800b"], ids=["nul", "lone-surrogate"])
async def test_an_error_text_the_store_cannot_hold_is_escaped_not_lost(
    broker: Any, sku: str
) -> None:
    """The store refusing the text would leave the row claimed until a reclaim,
    which records a crash that never happened instead of the real error."""
    dead = await _dead_letter_of(broker, ValueError(f"bad sku {sku}"))

    assert dead.attempts == 3
    assert dead.last_error.startswith("ValueError: bad sku a\\")
