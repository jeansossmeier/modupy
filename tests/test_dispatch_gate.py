"""When the dispatch gates of one worker let a claimed row reach its listener.

Every module of a worker has a gate. A row that was running when the process
died is a suspect, and one charged twice is exclusive. The rules under test: a
module never waits longer than a hold for another module, and a row that keeps
killing the process never runs beside a suspect of another module.
"""

from __future__ import annotations

import asyncio
import random
import selectors
from collections.abc import Callable, Coroutine
from types import SimpleNamespace
from typing import Any

import pytest

from modulith.adapters import _delivery_dispatch
from modulith.adapters._consumer_protocol import RECLAIMED_MID_DISPATCH
from modulith.adapters._delivery_dispatch import _Admission, _DispatchGate

LEASE_S = 2.0
HOLD_S = LEASE_S  # the smaller of a lease and 10 s
LIVE_S = 10 * LEASE_S

Run = Callable[[Coroutine[Any, Any, None]], None]


class _SkipWaits(selectors.DefaultSelector):
    """Moves the clock on instead of waiting, so no result depends on the machine."""

    now = 0.0

    def select(self, timeout: float | None = None) -> list[Any]:
        ready = super().select(0)
        if not ready:
            assert timeout is not None, "every task waits for something that never comes"
            # Never quite still, or a wait too short to move the clock would repeat for good.
            self.now += max(timeout, 1e-9)
        return ready


class _Loop(asyncio.SelectorEventLoop):
    def __init__(self) -> None:
        self.clock = _SkipWaits()
        super().__init__(self.clock)

    def time(self) -> float:
        return self.clock.now


@pytest.fixture
def run(monkeypatch: pytest.MonkeyPatch) -> Run:
    def run(main: Coroutine[Any, Any, None]) -> None:
        with asyncio.Runner(loop_factory=_Loop) as runner:
            monotonic = runner.get_loop().time
            monkeypatch.setattr(_delivery_dispatch, "time", SimpleNamespace(monotonic=monotonic))
            runner.run(main)

    return run


def _row(name: str, charges: int = 0) -> _Admission:
    error = RECLAIMED_MID_DISPATCH if charges else None
    row = {"id": name, "target": "t", "last_error": error, "attempts": charges}
    return _Admission(row, 0.0, exclusive=charges >= 2)


def _gate(limit: int = 10, lease_s: float = LEASE_S) -> _DispatchGate:
    return _DispatchGate(limit, 10 * lease_s)


async def _listener(gate: _DispatchGate, row: _Admission, runs_s: float) -> None:
    await gate.enter(row)
    try:
        await asyncio.sleep(runs_s)
    finally:
        gate.leave(row)


async def _start_s(gate: _DispatchGate, row: _Admission) -> float:
    """How long ``row`` waits for its listener, which returns at once."""
    loop = asyncio.get_running_loop()
    asked = loop.time()
    await gate.enter(row)
    gate.leave(row)
    return loop.time() - asked


async def _running(gate: _DispatchGate, row: _Admission, runs_s: float) -> asyncio.Task[None]:
    """Put ``row`` in ``gate`` and give it the turns it needs to start or to wait."""
    task = asyncio.create_task(_listener(gate, row, runs_s))
    for _ in range(5):
        await asyncio.sleep(0)
    return task


def test_an_exclusive_row_without_a_slot_in_its_module_holds_no_other_module(run: Run) -> None:
    async def main() -> None:
        mail, billing = _gate(limit=1), _gate()
        await _running(mail, _row("hung"), 10_000.0)
        await _running(mail, _row("killer", 2), 1.0)
        for _ in range(50):
            assert billing.has_room()
            await asyncio.sleep(1.0)

    run(main())


def test_an_exclusive_row_holds_no_other_module_while_its_own_is_busy(run: Run) -> None:
    async def main() -> None:
        mail, billing = _gate(), _gate()
        busy = await _running(mail, _row("slow"), 15.0)
        killer = await _running(mail, _row("killer", 2), 1.0)
        await asyncio.sleep(14.0)
        assert billing.has_room()
        await busy
        await asyncio.sleep(0.5)
        assert not billing.has_room()
        await killer
        assert billing.has_room()

    run(main())


def test_an_exclusive_row_starts_beside_a_slow_listener_after_a_hold(run: Run) -> None:
    async def main() -> None:
        reports, mail, billing = _gate(), _gate(), _gate()
        await _running(reports, _row("slow"), 15.0)
        killer = asyncio.create_task(_start_s(mail, _row("killer", 2)))
        await asyncio.sleep(0)
        assert not billing.has_room()
        assert billing.room_wait_s() == pytest.approx(HOLD_S)
        assert await _start_s(billing, _row("paid")) == pytest.approx(HOLD_S)
        assert await killer == pytest.approx(HOLD_S)

    run(main())


def test_an_exclusive_row_waits_for_a_fast_listener_and_runs_alone(run: Run) -> None:
    async def main() -> None:
        reports, mail, billing = _gate(), _gate(), _gate()
        await _running(reports, _row("fast"), 0.5)
        await _running(mail, _row("killer", 2), 1.0)
        assert await _start_s(billing, _row("paid")) == pytest.approx(1.5)

    run(main())


@pytest.mark.parametrize(("lease_s", "hold_s"), [(2.0, 2.0), (60.0, 10.0)])
def test_a_long_exclusive_listener_holds_the_others_for_a_hold(
    run: Run, lease_s: float, hold_s: float
) -> None:
    async def main() -> None:
        mail, billing = _gate(lease_s=lease_s), _gate(lease_s=lease_s)
        await _running(mail, _row("killer", 2), 100.0)
        assert await _start_s(billing, _row("paid")) == pytest.approx(hold_s)

    run(main())


def test_a_run_of_exclusive_rows_holds_the_others_at_most_half_the_time(run: Run) -> None:
    """After a crash loop one module can have many of them, one after another."""

    async def main() -> None:
        loop = asyncio.get_running_loop()
        mail, billing = _gate(), _gate()
        killers = [asyncio.create_task(_listener(mail, _row(f"k{i}", 2), 0.7)) for i in range(40)]
        await asyncio.sleep(0)
        waits = []
        while loop.time() < 24.0:
            waits.append(await _start_s(billing, _row("paid")))
            await asyncio.sleep(0.1)
        assert max(waits) <= HOLD_S + 1e-6
        assert sum(waits) <= 24.0 / 2
        await asyncio.gather(*killers)
        assert loop.time() == pytest.approx(28.0)

    run(main())


@pytest.mark.parametrize("charges", [1, 2])
def test_a_suspect_that_waits_for_another_module_lets_its_own_module_go_on(
    run: Run, charges: int
) -> None:
    async def main() -> None:
        mail, billing = _gate(), _gate()
        await _running(mail, _row("killer", 2), 15.0)
        suspect = asyncio.create_task(_start_s(billing, _row("suspect", charges)))
        await asyncio.sleep(HOLD_S)
        assert billing.has_room()
        assert await _start_s(billing, _row("paid")) == pytest.approx(0.0, abs=1e-6)
        assert await suspect == pytest.approx(15.0)

    run(main())


def test_an_exclusive_row_starts_beside_no_suspect_of_another_module(run: Run) -> None:
    async def main() -> None:
        mail, billing, reports = _gate(), _gate(), _gate()
        await _running(billing, _row("suspect", 1), 15.0)
        killer = asyncio.create_task(_start_s(mail, _row("killer", 2)))
        await asyncio.sleep(0)
        # It holds back neither its own module nor another while it waits.
        assert mail.has_room()
        assert reports.has_room()
        assert await killer == pytest.approx(15.0)

    run(main())


def test_a_suspect_that_never_returns_keeps_no_other_waiting_for_good(run: Run) -> None:
    async def main() -> None:
        mail, billing = _gate(), _gate()
        await _running(mail, _row("hung", 2), 10_000.0)
        assert await _start_s(billing, _row("suspect", 2)) == pytest.approx(LIVE_S)

    run(main())


def test_a_row_cancelled_during_its_hold_gives_the_others_their_room_back(run: Run) -> None:
    async def main() -> None:
        reports, mail, billing = _gate(), _gate(), _gate()
        await _running(reports, _row("slow"), 15.0)
        killer = await _running(mail, _row("killer", 2), 1.0)
        paid = asyncio.create_task(_start_s(billing, _row("paid")))
        await asyncio.sleep(0.5)
        killer.cancel()
        assert await paid == pytest.approx(0.5)

    run(main())


def test_a_hold_ends_with_the_loop_it_began_on(run: Run) -> None:
    mail, billing = _gate(), _gate()

    async def first() -> None:
        await _running(mail, _row("killer", 2), 15.0)
        await _running(billing, _row("paid"), 1.0)
        assert not billing.has_room()

    async def second() -> None:
        assert mail.has_room()
        assert billing.has_room()

    run(first())
    run(second())


@pytest.mark.parametrize("seed", range(12))
def test_no_module_waits_longer_than_a_hold_for_another(run: Run, seed: int) -> None:
    """Random modules, rows, listeners that outlast the live limit, and cancellations."""
    rng = random.Random(seed)
    tick_s = 0.25

    async def main() -> None:
        loop = asyncio.get_running_loop()
        gates = [_gate(rng.choice([1, 2, 10])) for _ in range(rng.randint(2, 4))]
        queued: dict[_DispatchGate, list[_Admission]] = {gate: [] for gate in gates}
        running: dict[_DispatchGate, dict[_Admission, float]] = {gate: {} for gate in gates}
        waiting_since: dict[_DispatchGate, float] = {}

        def live(gate: _DispatchGate) -> list[_Admission]:
            return [row for row, at in running[gate].items() if loop.time() < at + LIVE_S]

        def started(gate: _DispatchGate, row: _Admission) -> None:
            assert len(running[gate]) < gate._limit
            assert not any(row.suspect or other.suspect for other in live(gate))
            for other in (other for g in gates if g is not gate for other in live(g)):
                assert not (row.exclusive and other.suspect)
                assert not (row.suspect and other.exclusive)
            running[gate][row] = loop.time()
            waiting_since.pop(gate, None)

        async def deliver(gate: _DispatchGate, row: _Admission, runs_s: float) -> None:
            try:
                await gate.enter(row)
            finally:
                queued[gate].remove(row)
            started(gate, row)
            try:
                await asyncio.sleep(runs_s)
            finally:
                del running[gate][row]
                gate.leave(row)

        def waits_for_another(gate: _DispatchGate) -> bool:
            """Whether the module, alone in the process, would start a row now."""
            if len(running[gate]) >= gate._limit or any(row.suspect for row in live(gate)):
                return False
            if all(row.suspect for row in queued[gate]):
                return False
            return not queued[gate][0].suspect or not live(gate)

        async def watch() -> None:
            while True:
                for gate in gates:
                    if waits_for_another(gate):
                        since = waiting_since.setdefault(gate, loop.time())
                        assert loop.time() - since <= HOLD_S + 2 * tick_s
                    else:
                        waiting_since.pop(gate, None)
                await asyncio.sleep(tick_s)

        async def deliver_all() -> None:
            deliveries = []
            for number in range(rng.randint(10, 60)):
                gate = rng.choice(gates)
                row = _row(f"r{number}", rng.choice([0, 0, 0, 1, 2]))
                queued[gate].append(row)
                gate.admit(row)
                runs_s = rng.choice([0.0, 0.3, 1.0, 3.0, 15.0, 100.0])
                deliveries.append(asyncio.create_task(deliver(gate, row, runs_s)))
                await asyncio.sleep(rng.choice([0.0, 0.0, 0.2, 2.0]))
                if rng.random() < 0.1:
                    rng.choice(deliveries).cancel()
            for outcome in await asyncio.gather(*deliveries, return_exceptions=True):
                if isinstance(outcome, Exception):
                    raise outcome

        watcher, all_delivered = asyncio.create_task(watch()), asyncio.create_task(deliver_all())
        await asyncio.wait({watcher, all_delivered}, return_when=asyncio.FIRST_COMPLETED)
        if watcher.done():
            watcher.result()
        await all_delivered
        assert all(gate.has_room() for gate in gates)

    run(main())


def test_aside_suspects_bound_room_wait_while_peer_runs_exclusive(run: Any) -> None:
    """When module A runs a slow exclusive past hold_s, module B's queued
    suspects go aside, but B stops reporting room once queued suspects exceed
    its concurrency limit."""

    import math

    async def main() -> None:
        gate_a = _DispatchGate(1, HOLD_S * 10)
        gate_b = _DispatchGate(2, HOLD_S * 10)
        excl_a = _row("a-excl", 2)
        gate_a.admit(excl_a)
        await gate_a.enter(excl_a)

        # Admitting up to limit suspects leaves room for a non-suspect row;
        # once more than limit suspects are queued, room_wait_s() blocks.
        for i in range(3):
            row = _row(f"b-sus-{i}", 2)
            gate_b.admit(row)
        assert not gate_b.has_room()
        assert gate_b.room_wait_s() > 0.0

        gate_a.leave(excl_a)
        assert gate_b.room_wait_s() == math.inf or gate_b.has_room()

    run(main())
