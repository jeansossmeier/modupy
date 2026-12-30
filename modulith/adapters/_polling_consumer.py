"""Shared lifecycle for durable polling consumers."""

from __future__ import annotations

import asyncio
import logging
import math
import random
from collections.abc import Awaitable, Callable
from functools import partial
from typing import Any, Protocol, runtime_checkable

from .._consumer import StartLock
from .._error_text import error_text, exception_text, is_store_error
from .._health_failures import HealthFailures
from .._shutdown import DEFAULT_STOP_TIMEOUT_S, cancel_and_wait
from ..protocols import ConsumerHealth
from ._consumer_protocol import ClaimBatch, OutageLog, PollingBroker
from ._delivery_dispatch import DeliveryDispatch, _DispatchGate

_BACKOFF_BASE_S = 0.05
_BACKOFF_CAP_S = 5.0
_BACKOFF_MAX_EXPONENT = 7
_IDLE_BACKOFF_CAP_S = 0.5
_DEFAULT_PRUNE_INTERVAL_S = 300.0
# Between two full prune batches, so publishes and claims get the write lock.
_PRUNE_BATCH_PAUSE_S = 0.05
# A claim still unanswered after this long counts against health while it waits.
_CLAIM_STALL_S = 30.0
# Must stay well under cli._LIVE_GROUP_WINDOW_S, the age after which the
# retired-group check stops counting a subscription as served.
SUBSCRIPTION_REFRESH_S = 3600.0
IdleWait = Callable[[float], Awaitable[None]]


@runtime_checkable
class _SubscriptionToucher(Protocol):
    async def touch_subscriptions(self, targets: list[str], group: str) -> None: ...


class PollingConsumer(DeliveryDispatch):
    """Store-neutral poll, health, backoff, pruning, and shutdown lifecycle."""

    _stop_timeout_s: float = DEFAULT_STOP_TIMEOUT_S
    _stop_drain_grace_s: float = 1.0
    _subscription_refresh_s: float = SUBSCRIPTION_REFRESH_S
    # Rows one ``broker.prune`` call removes at most; ``None`` when unbounded.
    _prune_batch_limit: int | None = None

    def __init__(
        self,
        *,
        broker: PollingBroker,
        bus: Any,
        serializer: Any,
        consumer_name: str,
        group: str,
        targets: list[str] | tuple[str, ...],
        poll_interval_s: float,
        batch_size: int,
        dispatch_concurrency: int,
        max_attempts: int,
        reclaim_stale_seconds: float,
        prune_interval_s: float | None,
        retention_age_seconds: float | None,
        retention_count: int | None,
        logger: logging.Logger,
        scheme: str,
        idle_backoff: bool,
        idle_wait: IdleWait | None = None,
        subscribe_when_empty: bool = False,
    ) -> None:
        self._broker = broker
        self._bus = bus
        self._serializer = serializer
        self._consumer_name = consumer_name
        self._group = group
        self._targets = list(targets)
        self._poll_interval_s = poll_interval_s
        self._batch_size = batch_size
        self._dispatch_concurrency = dispatch_concurrency
        self._max_attempts = max_attempts
        self._reclaim_stale_seconds = reclaim_stale_seconds
        self._prune_interval_s = prune_interval_s
        self._retention_age_seconds = retention_age_seconds
        self._retention_count = retention_count
        self._logger = logger
        self._scheme = scheme
        self._idle_backoff = idle_backoff
        self._idle_wait = idle_wait
        self._subscribe_when_empty = subscribe_when_empty
        self._task: asyncio.Task[None] | None = None
        self._prune_task: asyncio.Task[None] | None = None
        self._start_lock = StartLock()
        self._stopping = False
        self._run_stopped: Callable[[], bool] = lambda: self._should_stop()
        self._sleeping = False
        self._health = ConsumerHealth(ready=False, status="stopped")
        self._health_failures = HealthFailures(completion_expiry_s=reclaim_stale_seconds)
        self._consecutive_failures = 0
        # Older polling brokers have no store-side retry filter. Keep the
        # original prefetch bound and claim_batch signature for those brokers.
        self._claim_filtered = getattr(broker, "_claim_filtered", None)
        self._gate = _DispatchGate(
            dispatch_concurrency,
            self._renew_deadline_s(),
            self._log_hold,
            can_filter_claims=self._claim_filtered is not None,
        )
        self._batches = set()
        self._outages = OutageLog(logger)

    async def start(self) -> None:
        """Subscribe once and launch the poll and optional prune loops.

        Overlapping calls run one after another, so the later one finds the
        loop the first started, and one that a stop() came after starts nothing.
        """
        async with self._start_lock.held() as stopped_since:
            if not stopped_since():
                await self._start(stopped_since)

    async def _start(self, stopped_since: Callable[[], bool]) -> None:
        if self._task is not None and not self._task.done():
            self._logger.debug(
                "%s consumer %r already started -- ignoring re-start",
                self._scheme,
                self._consumer_name,
            )
            return
        if self._task is not None:
            stale_task = self._task
            stale_prune_task = self._prune_task
            self._task = None
            self._prune_task = None
            # Consume a finished task's result before replacing it. Its done
            # callback already recorded and logged any poll-loop failure.
            if not stale_task.cancelled():
                stale_task.exception()
            await self._cancel(stale_prune_task, "prune")
        await self._warn_stale_targets()
        if stopped_since():
            return
        if not self._targets and not self._subscribe_when_empty:
            self._stopping = False
            self._health_failures.clear()
            self._health = ConsumerHealth(ready=True, status="ready")
            return
        self._stopping = False
        self._health_failures.clear()
        self._outages.clear()
        self._health = ConsumerHealth(ready=False, status="starting")
        try:
            await self._broker.subscribe(self._targets, self._group)
            if stopped_since():
                return
            if self._targets:
                # Each loop captures its own check. A restart resets _stopping
                # but cannot undo a stop observed by an older loop.
                self._run_stopped = lambda: stopped_since() or self._should_stop()
                self._task = asyncio.create_task(self._run())
                self._task.add_done_callback(self._on_task_done)
                if self._prune_enabled():
                    self._prune_task = asyncio.create_task(self._prune_loop())
        except Exception as exc:
            if not stopped_since():
                self._health = ConsumerHealth(
                    ready=False, status="failed", detail=exception_text(exc)
                )
            raise
        if self._health.status == "starting":
            self._health = ConsumerHealth(ready=True, status="ready")
        self._logger.info(
            "%s consumer %r (group %r) subscribed to %d target(s)",
            self._scheme,
            self._consumer_name,
            self._group,
            len(self._targets),
        )

    async def _warn_stale_targets(self) -> None:
        """Report targets this group still holds but this module no longer consumes.

        Undelivered rows are never removed here, so a rollback still finds
        them; the operator removes them explicitly. A broker whose subscribe
        drops stale subscriptions (``drops_stale_subscriptions``) adds nothing
        further to them; any other broker keeps the subscription, so new
        publishes keep adding to the backlog.
        """
        stale = await self._broker.stale_targets(self._group, self._targets)
        adds_more = (
            ""
            if getattr(self._broker, "drops_stale_subscriptions", False)
            else " and new publishes keep adding to them"
        )
        for target, backlog in stale.items():
            self._logger.warning(
                "consumer group %r still subscribes to or holds deliveries for target "
                "%r, which this module no longer consumes; %d undelivered message(s) "
                "stay queued%s. If no release that consumes it will run again, "
                "remove them with: modulith broker drop-group %s --target %s",
                self._group,
                target,
                backlog,
                adds_more,
                self._group,
                target,
            )

    def _prune_enabled(self) -> bool:
        if self._prune_interval_s is not None and self._prune_interval_s <= 0:
            return False
        return self._retention_age_seconds is not None or self._retention_count is not None

    def _should_stop(self) -> bool:
        return self._stopping

    async def stop(self) -> None:
        """Cancel all background work; safe before start and on repeated calls.

        A start() called meanwhile waits for the stop() to return, then starts
        a fresh loop.
        """
        with self._start_lock.stopping():
            self._stopping = True
            try:
                try:
                    await self._let_in_flight_work_finish(self._task)
                finally:
                    await self._cancel(self._task, "poll")
            finally:
                self._task = None
                self._sleeping = False
                # A poll that outlived both cancellation waits can still unwind
                # after restart. Its cleanup must see only its own batches.
                for batch in self._batches:
                    if not batch.cancelling():
                        batch.cancel()
                self._batches = set()
                try:
                    await self._cancel(self._prune_task, "prune")
                finally:
                    self._prune_task = None
                    self._health = ConsumerHealth(ready=False, status="stopped")

    def health(self) -> ConsumerHealth:
        """Return readiness plus independently tracked broker write failures."""
        if self._health.status != "ready":
            return self._health
        if self._targets and (self._task is None or self._task.done()):
            return ConsumerHealth(
                ready=False,
                status="failed",
                detail="poll loop is not running",
            )
        stuck = self._stuck_dispatch_detail()
        if stuck is not None:
            return ConsumerHealth(ready=False, status="degraded", detail=stuck)
        return self._health_failures.degraded() or self._health

    def _on_task_done(self, task: asyncio.Task[None]) -> None:
        if task.cancelled():
            return
        error = task.exception()
        if self._stopping or task is not self._task:
            return
        detail = exception_text(error) if error is not None else "poll loop exited unexpectedly"
        self._health = ConsumerHealth(ready=False, status="failed", detail=detail)
        if error is None:
            self._logger.error("%s consumer poll task exited unexpectedly", self._scheme)
        else:
            self._logger.error(
                "%s consumer poll task exited with an unexpected error",
                self._scheme,
                exc_info=(type(error), error, error.__traceback__),
            )

    def _mark_broker_failure(
        self, operation: str, target: str, exc: Exception, started_at: float | None = None
    ) -> None:
        self._health_failures.record(operation, target, exc, started_at=started_at)

    def _mark_broker_recovered(self, operation: str, target: str) -> None:
        self._health_failures.recover(operation, target)

    async def _let_in_flight_work_finish(self, task: asyncio.Task[None] | None) -> None:
        """Give a poll that is mid-claim or mid-dispatch ``_stop_drain_grace_s`` to
        see ``_stopping`` and return before it is cancelled.

        A cancel that lands while SQLAlchemy runs a new connection's on-connect
        setup (``sqlalchemy.pool.base._ConnectionRecord.__connect``, outside its
        own cancellation guard) abandons the driver connection it just opened.
        A poll sleeping between claims holds no connection and is cancelled at
        once, unless batches it started are still dispatching.
        """
        if task is None or task.done() or (self._sleeping and not self._batches):
            return
        try:
            await asyncio.wait({task}, timeout=self._stop_drain_grace_s)
        except asyncio.CancelledError:
            # stop() itself is being cancelled. Cancel the poll now and give it a
            # loop turn to take that cancel, so the cancel from cancel_and_wait
            # (modulith/_shutdown.py) that follows is a second one, which breaks
            # SQLAlchemy's shield around closing a cancelled connection.
            task.cancel()
            await asyncio.sleep(0)
            raise

    async def _sleep_between_claims(self, wait: Awaitable[None]) -> None:
        self._sleeping = True
        try:
            await wait
        finally:
            if asyncio.current_task() is self._task:
                self._sleeping = False

    async def _cancel(self, task: asyncio.Task[None] | None, label: str) -> None:
        if task is None:
            return
        await cancel_and_wait(
            task,
            timeout_s=self._stop_timeout_s,
            logger=self._logger,
            what=f"consumer {self._consumer_name!r} {label} task",
        )

    async def _touch_subscriptions_if_due(self, now: float, last: float) -> float:
        """Re-stamp this group's subscriptions so an idle consumer still reads as live."""
        if now - last < self._subscription_refresh_s:
            return last
        if not isinstance(self._broker, _SubscriptionToucher):
            return now
        try:
            await self._broker.touch_subscriptions(self._targets, self._group)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._logger.warning(
                "could not refresh the subscriptions of group %s: %s",
                self._group,
                error_text(exc),
            )
        return now

    async def _run(self) -> None:
        batches = self._batches
        try:
            await self._poll()
            # A stop lets the batches' listeners run on through its drain grace;
            # their rows still queued see the stop and are handed back.
            if batches:
                await asyncio.wait(set(batches))
        finally:
            await self._cancel_batches(batches)

    async def _poll(self) -> None:
        """Claim whenever a claimed row would start at once, without waiting for
        the batches already dispatching, so one slow listener holds only its own
        dispatch slot."""
        stopped_since = self._run_stopped
        idle_empty_streak = 0
        loop = asyncio.get_running_loop()
        touched_at = -math.inf
        while not stopped_since():
            touched_at = await self._touch_subscriptions_if_due(loop.time(), touched_at)
            if stopped_since():
                return
            if not self._gate.has_room():
                await self._sleep_between_claims(
                    self._gate.changed(min(self._gate.room_wait_s(), self._subscription_refresh_s))
                )
                continue
            try:
                rows = await self._claim()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if stopped_since():
                    return
                self._store_call_failed(
                    "claim", self._group, exc, f"claim failed for group {self._group}"
                )
                await self._backoff_after_failure()
                continue
            if stopped_since():
                if rows:
                    # The claim completed during drain. Hand it back here so
                    # cancellation cannot catch a batch before its first step.
                    await self._release_unstarted(
                        [
                            key
                            for row in rows
                            if isinstance(key := row.get("id"), str) and key.strip()
                        ]
                    )
                return
            self._consecutive_failures = 0
            self._store_call_worked("claim", self._group)
            if rows:
                idle_empty_streak = 0
                self._start_batch(rows)
                continue
            if isinstance(rows, ClaimBatch) and rows.charged:
                # A whole page of stale dispatches can be charged without
                # delivering a row. Yield and recheck stop and the gate
                # before looking for fresh work on the next page.
                idle_empty_streak = 0
                await asyncio.sleep(0)
                continue
            idle_empty_streak += 1
            delay = self._poll_interval_s
            if self._idle_backoff:
                delay = min(
                    delay * (2.0 ** min(idle_empty_streak - 1, 5)),
                    max(self._poll_interval_s, _IDLE_BACKOFF_CAP_S),
                )
                delay += random.uniform(0.0, min(0.05, delay * 0.25))
            await self._wait_when_idle(delay)

    async def _claim(self) -> list[dict[str, Any]]:
        stalled = asyncio.get_running_loop().call_later(
            _CLAIM_STALL_S, self._report_stalled_claim, asyncio.current_task()
        )
        try:
            threshold = self._gate.blocked_retry_threshold(self._max_attempts)
            claim = self._broker.claim_batch
            if threshold is not None and self._claim_filtered is not None:
                # Inspect a full batch for abandoned work. Only rows we
                # actually take ownership of need a free dispatch slot.
                claim = partial(
                    self._claim_filtered,
                    skip_interrupted_at=threshold,
                    dispatch_slots=self._dispatch_concurrency - len(self._gate.running),
                )
            return await claim(
                self._group,
                batch_size=self._batch_size,
                consumer_name=self._consumer_name,
                reclaim_stale_seconds=self._reclaim_stale_seconds,
                max_attempts=self._max_attempts,
                targets=self._targets,
                # A listener past its renew deadline holds a lapsed claim, or
                # a peer charged it back to pending; claiming it here would
                # run it a second time beside itself. A row that waited past
                # that deadline would be queued a second time.
                exclude_ids=self._gate.row_ids(),
            )
        finally:
            stalled.cancel()

    def _report_stalled_claim(self, poll: asyncio.Task[Any] | None) -> None:
        """Degrade health while a claim waits for a store that has stopped answering."""
        if poll is not self._task:
            return
        self._store_call_failed(
            "claim",
            self._group,
            TimeoutError(f"no {self._scheme} broker claim completed in {_CLAIM_STALL_S:g}s"),
            f"claim for group {self._group} is still waiting for the store",
        )

    async def _cancel_batches(self, running: set[asyncio.Task[None]]) -> None:
        """Cancel the batches still dispatching and wait for them to unwind."""
        batches = set(running)
        for batch in batches:
            batch.cancel()
        await asyncio.gather(*batches, return_exceptions=True)

    async def _wait_when_idle(self, safety_timeout: float) -> None:
        """Wait for an optional latency hint without extending the safety poll."""
        if self._idle_wait is None:
            await self._sleep_between_claims(asyncio.sleep(safety_timeout))
            return
        await self._sleep_between_claims(self._idle_wait(safety_timeout))

    async def _backoff_after_failure(self) -> None:
        self._consecutive_failures += 1
        exponent = min(self._consecutive_failures - 1, _BACKOFF_MAX_EXPONENT)
        delay = min(_BACKOFF_BASE_S * (2.0**exponent), _BACKOFF_CAP_S)
        await self._sleep_between_claims(asyncio.sleep(delay))

    async def _prune(self) -> None:
        """Prune until nothing expired is left, one batch at a time."""
        while True:
            pruned = await self._broker.prune(
                retention_age_seconds=self._retention_age_seconds,
                retention_count=self._retention_count,
            )
            if self._prune_batch_limit is None or pruned < self._prune_batch_limit:
                return
            await asyncio.sleep(_PRUNE_BATCH_PAUSE_S)

    async def _prune_loop(self) -> None:
        stopped_since = self._run_stopped
        interval = self._prune_interval_s or _DEFAULT_PRUNE_INTERVAL_S
        while True:
            await asyncio.sleep(interval * (0.75 + random.uniform(0.0, 0.5)))
            if stopped_since():
                return
            try:
                await self._prune()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._logger.warning(
                    "prune failed for group %s, tried again in about %gs: %s",
                    self._group,
                    interval,
                    error_text(exc).splitlines()[0],
                    exc_info=None if is_store_error(exc) else exc,
                )
