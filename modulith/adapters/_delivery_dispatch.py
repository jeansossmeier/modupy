"""Concurrent delivery and fenced completion for polling consumers."""

from __future__ import annotations

import asyncio
import json
import logging
import math
import time
import weakref
from collections import deque
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from typing import Any, Protocol, cast, runtime_checkable

from .._consumer import is_foreign_event_type, listened_event_type_name, listener_names
from .._error_text import error_text, storable_text
from ..runtime import _PUBLISHER_MODULE_HEADER, _runtime
from ._consumer_protocol import (
    RECLAIMED_MID_DISPATCH,
    OutageLog,
    PollingBroker,
    RenewalCount,
    log_failed_attempt,
)

_MAX_LEASE_EXTENSION_FACTOR = 10.0
_MAX_MALFORMED_ROW_LOGS = 10
_MAX_STUCK_ROWS_NAMED = 5
_EXCLUSIVE_AFTER_ATTEMPTS = 2
_MAX_HOLD_S = 10.0


def _exclusive_after(max_attempts: int) -> int:
    return min(_EXCLUSIVE_AFTER_ATTEMPTS, max_attempts - 1)


def _describe_rows(rows: list[dict[str, Any]]) -> str:
    named = ", ".join(
        f"{row.get('event_type') or '<unknown event>'} on {row.get('target') or '<unknown>'}"
        f" (row {row['id']})"
        for row in rows[:_MAX_STUCK_ROWS_NAMED]
    )
    extra = len(rows) - _MAX_STUCK_ROWS_NAMED
    return f"{named} and {extra} more" if extra > 0 else named


@dataclass(eq=False)
class _Admission:
    """One claimed row's way through the ``_DispatchGate``."""

    row: dict[str, Any]
    claimed_at: float
    started_at: float | None = None
    dispatch_started: bool = False
    # A suspect that runs beside no suspect of another consumer in the process.
    exclusive: bool = False
    live_until: float = -math.inf

    @property
    def suspect(self) -> bool:
        return self.row.get("last_error") == RECLAIMED_MID_DISPATCH


class _Process:
    """What the gates on one event loop share: a listener that kills the process
    ends the listeners of all its consumers."""

    def __init__(self) -> None:
        self.gates: weakref.WeakSet[_DispatchGate] = weakref.WeakSet()
        self.running: set[_Admission] = set()
        # The exclusive row that starts as soon as no other listener is live.
        self.next: _Admission | None = None
        # Until when an exclusive row, waiting or running, holds the other modules back.
        self.held_until = -math.inf
        self.waiters: set[asyncio.Future[None]] = set()


_processes: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, _Process] = (
    weakref.WeakKeyDictionary()
)


def _live_s(admissions: Iterable[_Admission]) -> float:
    """How long until the first of these running listeners that is live turns
    stuck; 0.0 when none is live."""
    now = time.monotonic()
    live = [admission.live_until for admission in admissions if admission.live_until > now]
    return min(live) - now if live else 0.0


class _DispatchGate:
    """Hands claimed rows to their listeners in claim order.

    At most ``limit`` listeners run at once. A suspect row, one a claim charged
    because the consumer that last ran it died or wedged mid-dispatch, starts
    only once no other listener is live, and nothing starts while a suspect is
    live: if it kills the process again, the next claim charges it alone, not
    the healthy rows that would have run beside it. A listener is live for
    ``stuck_after_s`` after it starts. Past that its claim is no longer
    renewed, so a claim charges it whatever runs beside it, and it no longer
    holds a suspect back; it keeps its slot until it returns.

    A worker that hosts several modules has a gate for each, and one crash
    charges the rows of all of them. After it, each module runs its suspects
    alone while the others go on, so one slow suspect does not hold up the
    whole worker. A suspect charged twice, or on its last attempt, is
    ``exclusive``: it runs beside no suspect of any module, so the row that
    keeps killing the process cannot use up its attempts. Once its own module
    has room for it, it also holds the other modules back, to run beside
    nothing at all, but only for ``hold_s``: then they start rows again, and it
    starts beside those. The next hold begins ``hold_s`` after that at the
    earliest. A suspect that waits for one of another module lets the rows
    behind it pass, so no module waits longer than a hold for another.
    """

    def __init__(
        self,
        limit: int,
        stuck_after_s: float,
        on_hold: Callable[[_Admission, float], None] | None = None,
        *,
        can_filter_claims: bool = False,
    ) -> None:
        self._limit = limit
        self._stuck_after_s = stuck_after_s
        self._hold_s = min(stuck_after_s / _MAX_LEASE_EXTENSION_FACTOR, _MAX_HOLD_S)
        self._on_hold = on_hold
        self._can_filter_claims = can_filter_claims
        self._queue: deque[_Admission] = deque()
        self.running: set[_Admission] = set()
        self.last_start = -math.inf
        self._waiters: set[asyncio.Future[None]] = set()

    def admit(self, admission: _Admission) -> None:
        self._queue.append(admission)

    @property
    def _process(self) -> _Process:
        loop = asyncio.get_running_loop()
        process = _processes.get(loop)
        if process is None:
            process = _processes[loop] = _Process()
        process.gates.add(self)
        return process

    def row_ids(self) -> list[str]:
        """The rows waiting here or running."""
        return [admission.row["id"] for admission in (*self._queue, *self.running)]

    def has_room(self) -> bool:
        """Whether a row claimed now would start at once."""
        return self.room_wait_s() == 0.0

    def room_wait_s(self) -> float:
        """How long until time alone makes room: a live suspect turning stuck or a hold ending."""
        if self._first() is not None:
            return math.inf
        if not self._can_filter_claims and len(self._queue) > self._limit:
            return min(self._aside_s(q) for q in self._queue)
        return self._wait_s(None)

    def blocked_retry_threshold(self, max_attempts: int) -> int | None:
        """After has_room(), every queued row waits for a different module.

        Claim past those rows without accumulating more of them. An exclusive
        retry blocks all interrupted rows, an ordinary retry only exclusive ones.
        Once the other module releases them, _first() gives queued rows priority.
        """
        if not self._queue or not self._can_filter_claims:
            return None
        process = self._process
        if process.next is not None or _live_s(
            other for other in process.running - self.running if other.exclusive
        ):
            return 0
        return _exclusive_after(max_attempts)

    async def enter(self, admission: _Admission) -> None:
        """Wait for ``admission``'s turn, then count its listener as running."""
        process = self._process
        if admission not in self._queue:
            self._queue.append(admission)
        try:
            while (wait_s := self._turn_wait_s(admission)) > 0.0:
                await self.changed(wait_s)
        except BaseException:
            self.leave(admission)
            raise
        self._queue.remove(admission)
        admission.started_at = self.last_start = time.monotonic()
        admission.live_until = admission.started_at + self._stuck_after_s
        self.running.add(admission)
        process.running.add(admission)
        self._notify(admission)
        if process.next is admission:
            process.next = None

    def leave(self, admission: _Admission) -> None:
        """Forget ``admission``, started or not."""
        process = self._process
        self.running.discard(admission)
        process.running.discard(admission)
        if admission in self._queue:
            self._queue.remove(admission)
        self._notify(admission)
        if process.next is admission:
            process.next = None

    async def changed(self, timeout_s: float) -> None:
        """Return once a row starts or leaves, or after ``timeout_s``."""
        process = self._process
        waiter: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._waiters.add(waiter)
        process.waiters.add(waiter)
        try:
            await asyncio.wait({waiter}, timeout=None if math.isinf(timeout_s) else timeout_s)
        finally:
            self._waiters.discard(waiter)
            process.waiters.discard(waiter)

    def _first(self) -> _Admission | None:
        """The queued row whose turn it is."""
        return next((queued for queued in self._queue if self._aside_s(queued) == 0.0), None)

    def _aside_s(self, admission: _Admission) -> float:
        """0.0 unless ``admission`` waits for a suspect of another module, else how
        long until time alone can change that."""
        if not admission.suspect:
            return 0.0
        process = self._process
        if process.next is admission:
            return 0.0
        if process.next is not None:
            return math.inf
        return _live_s(
            other
            for other in process.running - self.running
            if other.suspect and (other.exclusive or admission.exclusive)
        )

    def _turn_wait_s(self, admission: _Admission) -> float:
        """0.0 when the queued ``admission`` may start now, else how long until time
        alone can change that. Its turn makes an exclusive row the process's next."""
        aside_s = self._aside_s(admission)
        if aside_s > 0.0:
            return aside_s
        if self._first() is not admission:
            return math.inf
        wait_s = self._wait_s(admission)
        if wait_s > 0.0 or not admission.exclusive:
            return wait_s
        process = self._process
        now = time.monotonic()
        if process.next is None:
            process.next = admission
            if now >= process.held_until + self._hold_s:
                process.held_until = now + self._hold_s
            if self._on_hold is not None and process.held_until > now and len(process.gates) > 1:
                self._on_hold(admission, process.held_until - now)
            self._notify(admission)
        return max(0.0, min(_live_s(process.running), process.held_until - now))

    def _wait_s(self, admission: _Admission | None) -> float:
        """0.0 when this module has room for ``admission``, or for a fresh row (None)
        which no other module holds back, else how long until time alone can change that."""
        if len(self.running) >= self._limit:
            return math.inf
        suspect = admission is not None and admission.suspect
        wait_s = _live_s(other for other in self.running if suspect or other.suspect)
        process = self._process
        if wait_s > 0.0 or suspect:
            return wait_s
        if process.next is None and not any(other.exclusive for other in process.running):
            return 0.0
        return max(0.0, process.held_until - time.monotonic())

    def _notify(self, admission: _Admission) -> None:
        """Wake the rows that ``admission``'s start or end can let start."""
        process = self._process
        everyone = admission.suspect or process.next is not None
        for waiter in process.waiters if everyone else self._waiters:
            if not waiter.done():
                waiter.set_result(None)


@runtime_checkable
class _ClaimReleaser(Protocol):
    async def release_claims(self, row_ids: list[str], *, consumer_name: str) -> int: ...


@runtime_checkable
class _InterruptedClaimReleaser(Protocol):
    async def release_interrupted_claims(
        self, row_ids: list[str], *, consumer_name: str
    ) -> int: ...


async def _wait_for_store_task(
    task: asyncio.Task[Any], *, can_cancel: Callable[[], bool] | None = None
) -> asyncio.CancelledError | None:
    """Defer caller cancellation until the write settles and its result can be reconciled."""
    cancelled = None
    while not task.done():
        try:
            await asyncio.wait({task})
        except asyncio.CancelledError as exc:
            cancelled = exc
            if can_cancel is not None and can_cancel():
                task.cancel()
    return cancelled


def _row_headers(row: dict[str, Any]) -> dict[str, str]:
    """The claimed row's string headers; the database broker stores them as a JSON text blob."""
    headers = row.get("headers")
    if isinstance(headers, str):
        try:
            headers = json.loads(headers)
        except ValueError:
            return {}
    if not isinstance(headers, dict):
        return {}
    return {k: v for k, v in headers.items() if isinstance(k, str) and isinstance(v, str)}


class DeliveryDispatch:
    """Mixin implementing delivery for claimed broker batches."""

    _broker: PollingBroker
    _bus: Any
    _serializer: Any
    _consumer_name: str
    _group: str
    _dispatch_concurrency: int
    _max_attempts: int
    _reclaim_stale_seconds: float
    _logger: logging.Logger
    _gate: _DispatchGate
    _batches: set[asyncio.Task[None]]
    _outages: OutageLog

    def _renew_deadline_s(self) -> float:
        return self._reclaim_stale_seconds * _MAX_LEASE_EXTENSION_FACTOR

    def _stuck_dispatch_detail(self) -> str | None:
        """Describe rows whose listener outlived the renew deadline, or None."""
        cutoff = time.monotonic() - self._renew_deadline_s()
        stuck = sorted(
            (a for a in self._gate.running if cast(float, a.started_at) <= cutoff),
            key=lambda a: cast(float, a.started_at),
        )
        if not stuck:
            return None
        return (
            f"listener has not returned after {self._renew_deadline_s():g}s for "
            f"{_describe_rows([a.row for a in stuck])}; its claim is no longer renewed "
            "and it holds a dispatch slot until it returns"
        )

    def _log_hold(self, admission: _Admission, hold_s: float) -> None:
        row = admission.row
        target = str(row.get("target") or "<unknown>")
        event_type = row.get("event_type")
        self._logger.warning(
            "message %s of %s for group %s was running when its worker died, %s time(s) so far: "
            "to run %s beside nothing else, the other modules of this worker start no listener "
            "for up to %.3gs",
            row["id"],
            event_type or target,
            self._group,
            row.get("attempts"),
            listener_names(self._bus, event_type, target) or "its listener",
            hold_s,
        )

    def _should_stop(self) -> bool:
        raise NotImplementedError

    async def _cancel(self, task: asyncio.Task[None] | None, label: str) -> None:
        raise NotImplementedError

    def _mark_broker_failure(
        self, operation: str, target: str, exc: Exception, started_at: float | None = None
    ) -> None:
        raise NotImplementedError

    def _mark_broker_recovered(self, operation: str, target: str) -> None:
        raise NotImplementedError

    def _store_call_failed(
        self,
        operation: str,
        target: str,
        exc: Exception,
        message: str,
        started_at: float | None = None,
    ) -> None:
        self._mark_broker_failure(operation, target, exc, started_at)
        self._outages.failed(operation, target, message, exc)

    def _store_call_worked(self, operation: str, target: str) -> None:
        self._mark_broker_recovered(operation, target)
        self._outages.recovered(operation, target)

    async def _dispatch_batch(self, rows: list[dict[str, Any]]) -> None:
        """Dispatch a claimed batch and wait until every row of it is done."""
        batch = self._start_batch(rows)
        if batch is not None:
            await batch

    def _start_batch(self, rows: list[dict[str, Any]]) -> asyncio.Task[None] | None:
        """Queue a claimed batch on the dispatch gate and start delivering it.

        The rows are queued before this returns, so ``_gate.has_room()`` counts
        them before the poll loop claims again.
        """
        valid_rows: list[dict[str, Any]] = []
        malformed_count = 0
        for row in rows:
            row_id = row.get("id")
            if not isinstance(row_id, str) or not row_id.strip():
                malformed_count += 1
                if malformed_count <= _MAX_MALFORMED_ROW_LOGS:
                    self._logger.warning("claimed row has no valid string id -- skipping")
                continue
            valid_rows.append(row)

        if malformed_count > _MAX_MALFORMED_ROW_LOGS:
            self._logger.warning(
                "skipped %d additional claimed rows with no valid string id",
                malformed_count - _MAX_MALFORMED_ROW_LOGS,
            )
        if not valid_rows:
            return None
        claimed_at = time.monotonic()
        admissions = [
            _Admission(row, claimed_at, exclusive=self._runs_exclusively(row)) for row in valid_rows
        ]
        for admission in admissions:
            self._gate.admit(admission)
        batch = asyncio.create_task(self._dispatch_admitted(admissions))
        self._batches.add(batch)
        batch.add_done_callback(self._batches.discard)
        return batch

    def _runs_exclusively(self, row: dict[str, Any]) -> bool:
        attempts = cast(int, row.get("attempts") or 0)
        return row.get("last_error") == RECLAIMED_MID_DISPATCH and attempts >= _exclusive_after(
            self._max_attempts
        )

    async def _dispatch_admitted(self, admissions: list[_Admission]) -> None:
        """Dispatch queued rows as the gate admits them while renewing their claims.

        Rows a stop kept from their listeners, by skipping them or by cancelling
        the batch while they still waited for a slot, are handed back on the way out.
        """
        in_flight = {cast(str, admission.row["id"]): admission for admission in admissions}
        renewer = asyncio.create_task(self._renew_loop(in_flight))
        try:
            async with asyncio.TaskGroup() as tasks:
                for admission in admissions:
                    tasks.create_task(self._dispatch_guarded(admission, in_flight))
        finally:
            # A dispatch cancelled before its first step never reached its own cleanup.
            for admission in admissions:
                self._gate.leave(admission)
            unstarted = [
                cast(str, admission.row["id"])
                for admission in admissions
                if not admission.dispatch_started
            ]
            try:
                await self._cancel(renewer, "claim-renewal")
            finally:
                # Drain grace can expire while the heartbeat finishes a write.
                if unstarted:
                    await self._release_unstarted(unstarted)

    async def _release_unstarted(self, row_ids: list[str]) -> None:
        """Hand rows a stop kept from their listeners back to the group at once,
        instead of leaving them to a stale reclaim ``_reclaim_stale_seconds`` later."""
        if not isinstance(self._broker, _ClaimReleaser):
            return
        # Grace can expire even before the release acquires the store lock
        # or a connection. Keep the entire operation alive and join it before
        # stop() returns and the broker can close.
        release = asyncio.create_task(
            self._broker.release_claims(row_ids, consumer_name=self._consumer_name)
        )
        cancelled = await _wait_for_store_task(release)
        try:
            release.result()
        except Exception:
            self._logger.warning(
                "could not release %d claimed rows the stop kept from their listeners; "
                "another consumer claims them after %gs",
                len(row_ids),
                self._reclaim_stale_seconds,
                exc_info=True,
            )
        if cancelled is not None:
            raise cancelled

    async def _release_interrupted(self, row_id: str, ran_s: float) -> None:
        """Hand back a row whose dispatch was interrupted or never confirmed.

        A listener that ran past the renew deadline counts as hung: its row
        stays claimed, so the next reclaim charges the attempt and a listener
        that hangs on every delivery still ends dead-lettered. A broker
        without ``release_interrupted_claims`` keeps that charge for every
        cancelled row.
        """
        if ran_s >= self._renew_deadline_s():
            return
        if not isinstance(self._broker, _InterruptedClaimReleaser):
            return
        release = asyncio.create_task(
            self._broker.release_interrupted_claims([row_id], consumer_name=self._consumer_name)
        )
        cancelled = await _wait_for_store_task(release)
        try:
            release.result()
        except Exception:
            self._logger.warning(
                "could not release interrupted dispatch of row %s; "
                "another consumer claims it after %gs and charges an attempt",
                row_id,
                self._reclaim_stale_seconds,
                exc_info=True,
            )
        if cancelled is not None:
            raise cancelled

    async def _dispatch_guarded(
        self,
        admission: _Admission,
        in_flight: dict[str, _Admission],
    ) -> None:
        """Dispatch one row in its turn, only while its opaque fencing ID remains owned."""
        row = admission.row
        row_id = cast(str, row["id"])
        target = str(row.get("target") or "<unknown>")
        try:
            await self._gate.enter(admission)
            if self._should_stop():
                return
            # From here the mark may have committed even if the reply is lost.
            # Only the interrupted release can clear it, and only while we own it.
            admission.dispatch_started = True
            started_at = time.monotonic()
            try:
                renewed = await self._renew_claims([row_id], start_dispatch=True)
            except asyncio.CancelledError:
                # The listener never ran, whether or not the mark was written.
                await self._release_interrupted(row_id, 0.0)
                raise
            except Exception as exc:
                self._mark_broker_failure("renew", target, exc, started_at)
                await self._release_interrupted(row_id, 0.0)
                raise
            self._mark_broker_recovered("renew", target)
            if renewed == 0:
                self._logger.debug(
                    "row %s no longer owned by %s -- skipping dispatch",
                    row_id,
                    self._consumer_name,
                )
                return
            if self._should_stop():
                await self._release_interrupted(row_id, 0.0)
                return
            await self._dispatch_one(row)
            self._outages.recovered("dispatch", target)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            # One malformed row or transient completion write must not kill the
            # long-running poll loop.
            self._outages.failed(
                "dispatch", target, f"dispatch crashed for row {row_id} -- loop continues", exc
            )
        finally:
            self._gate.leave(admission)
            in_flight.pop(row_id, None)

    async def _renew_claims(self, row_ids: list[str], *, start_dispatch: bool = False) -> int:
        """Confirm the lease still covers the wait until the next heartbeat.

        The store stamps before commit. A slow commit or reply can consume the
        lease, so check ownership and refresh once before trusting a late reply.
        A second late reply fails the start instead of dispatching on a stale
        claim or retrying indefinitely.
        """
        budget = self._reclaim_stale_seconds * (2.0 / 3.0)
        for mark in (start_dispatch, False):
            before = time.monotonic()
            renewed = await self._broker.renew_claims(
                row_ids, consumer_name=self._consumer_name, start_dispatch=mark
            )
            age = renewed.age_s if isinstance(renewed, RenewalCount) else time.monotonic() - before
            if not renewed or age < budget:
                return renewed
        raise TimeoutError(f"claim renewal twice took at least {budget:g}s")

    async def _renew_loop(self, in_flight: dict[str, _Admission]) -> None:
        """Renew claims for a bounded time per row so a wedged listener's row can be reclaimed.

        A row is renewed until ``_renew_deadline_s()`` after its listener
        started. A row still waiting for a dispatch slot is renewed while the
        consumer keeps starting rows, until that long after the last start.
        """
        interval = self._reclaim_stale_seconds / 3.0
        deadline_s = self._renew_deadline_s()
        reported: set[str] = set()
        while True:
            await asyncio.sleep(interval)
            if not in_flight:
                return
            now = time.monotonic()
            row_ids: list[str] = []
            stuck: list[dict[str, Any]] = []
            for row_id, admission in list(in_flight.items()):
                started_at = admission.started_at
                anchor = (
                    max(admission.claimed_at, self._gate.last_start)
                    if started_at is None
                    else started_at
                )
                if now - anchor < deadline_s:
                    row_ids.append(row_id)
                elif started_at is not None and row_id not in reported:
                    reported.add(row_id)
                    stuck.append(admission.row)
            if stuck:
                self._logger.error(
                    "claim renewal for group %s stopped after %gs for %d row(s) whose "
                    "listener is still running: %s -- health is degraded, a reclaim "
                    "may deliver them again, and each holds a dispatch slot until its "
                    "listener returns",
                    self._group,
                    deadline_s,
                    len(stuck),
                    _describe_rows(stuck),
                )
            if not row_ids:
                continue
            try:
                renewed = await self._renew_claims(row_ids)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._store_call_failed(
                    "renew",
                    self._group,
                    exc,
                    f"claim renewal failed for group {self._group} -- retrying next tick",
                )
                continue
            self._store_call_worked("renew", self._group)
            still_ours = sum(row_id in in_flight for row_id in row_ids)
            if renewed < still_ours:
                self._logger.warning(
                    "renewed %d/%d claims for group %s",
                    renewed,
                    still_ours,
                    self._group,
                )

    async def _dispatch_one(self, row: dict[str, Any]) -> None:
        """Deserialize, deliver, then complete one claimed row."""
        row_id = cast(str, row["id"])
        target = str(row.get("target") or "<unknown>")
        event_type = row.get("event_type")
        payload = cast(bytes, row["payload"])
        if not event_type:
            self._logger.warning("message %s missing event_type -- dead-lettering", row_id)
            await self._settle(row_id, self._dead_letter(row_id, "missing event_type", target))
            return
        own_name = (
            listened_event_type_name(event_type, self._bus) if isinstance(event_type, str) else None
        )
        if own_name is None and is_foreign_event_type(event_type, self._bus):
            self._logger.debug(
                "message %s has event type %s, which this module has no listener for -- completing",
                row_id,
                event_type,
            )
            await self._settle(row_id, self._ack(row_id, target))
            return
        try:
            # The worker's serializer allows each class by its own name only;
            # a row under an old path that re-exports it is decoded under that.
            event = self._serializer.deserialize(payload, own_name or event_type)
        except Exception as exc:
            self._logger.exception("undeserializable message %s -- dead-lettering", row_id)
            error = f"deserialize failed: {error_text(exc)}"
            await self._settle(row_id, self._dead_letter(row_id, error, target))
            return
        dispatched_at = time.monotonic()
        attempt = cast(int, row.get("attempts", 0)) + 1
        failures: list[tuple[Callable[..., Any], BaseException]] = []

        def log_attempt(error: BaseException) -> None:
            log_failed_attempt(
                self._logger,
                event=event,
                failures=failures,
                error=error,
                row_id=row_id,
                attempt=attempt,
                max_attempts=self._max_attempts,
                retry_in_s=self._retry_delay_s(attempt),
            )

        try:
            # Runtime.dispatch_local, not bus.publish: a message consumed from
            # another process must fire the same per-listener lifecycle hooks
            # (modulith_on_listener_dispatch / _error / _complete) an in-memory
            # publish does, or every listener invocation in a worker process is
            # a telemetry blind spot and a plugin alerting on
            # modulith_on_listener_error never sees a cross-process failure. It
            # deliberately skips the *publish* hooks and broker routing: this
            # process did not publish the event, and re-routing it to the
            # target it was just consumed from is an infinite redelivery loop.
            headers = _row_headers(row)
            await _runtime.dispatch_local(
                event,
                self._bus,
                traceparent=headers.get("traceparent"),
                tracestate=headers.get("tracestate"),
                publisher_module=headers.get(_PUBLISHER_MODULE_HEADER),
                failures=failures,
            )
        except asyncio.CancelledError as exc:
            task = asyncio.current_task()
            if self._should_stop() or (task is not None and task.cancelling() > 0):
                await self._release_interrupted(row_id, time.monotonic() - dispatched_at)
                raise
            log_attempt(exc)
            await self._fail(row_id, "listener cancelled", target)
            return
        except Exception as exc:
            log_attempt(exc)
            await self._fail(row_id, error_text(exc), target)
            return
        await self._settle(row_id, self._ack(row_id, target))

    def _retry_delay_s(self, attempt: int) -> float | None:
        """How long the broker holds a delivery back after ``attempt`` failed, when known."""
        return None

    async def _settle(self, row_id: str, completion: Awaitable[None]) -> None:
        """Await the ack or dead-letter of a row whose listener did not fail.

        A stop that cancels it hands the row back uncharged, as it does a
        cancelled listener: left claimed and marked started, the row would
        be charged by the next reclaim and run alone as a crash suspect.
        """
        try:
            await completion
        except asyncio.CancelledError:
            await self._release_interrupted(row_id, 0.0)
            raise

    async def _ack(self, row_id: str, target: str) -> None:
        started_at = time.monotonic()
        try:
            await self._broker.ack(row_id, consumer_name=self._consumer_name)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._store_call_failed(
                "ack",
                target,
                exc,
                f"ack failed for {row_id} -- message stays claimed",
                started_at,
            )
        else:
            self._store_call_worked("ack", target)

    async def _fail(self, row_id: str, error: str, target: str) -> None:
        """Record a failed delivery; the broker logs a dead letter it writes."""
        started_at = time.monotonic()
        try:
            await self._broker.fail(
                row_id,
                storable_text(error),
                consumer_name=self._consumer_name,
                max_attempts=self._max_attempts,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._mark_broker_failure("fail", target, exc, started_at)
            raise
        self._mark_broker_recovered("fail", target)

    async def _dead_letter(self, row_id: str, reason: str, target: str) -> None:
        started_at = time.monotonic()
        try:
            await self._broker.dead_letter(
                row_id,
                storable_text(reason),
                consumer_name=self._consumer_name,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._mark_broker_failure("dead_letter", target, exc, started_at)
            raise
        self._mark_broker_recovered("dead_letter", target)
