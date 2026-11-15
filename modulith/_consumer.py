"""Cross-process broker consumer loop (process-per-module topology).

The *producer* half lives in ``runtime._maybe_route_to_broker``: a cross-module
event is serialized and XADD'd to the broker under its fully-qualified name.
This module is the *consumer* half — without it, events durably written to
the broker would **never be delivered**, silently dropping every cross-process
event (the headline feature of ``topology='processes'``).

Each worker hosts one module. ``BrokerConsumer`` subscribes to the broker
streams for exactly the event types that module's local listeners consume
(``InMemoryEventBus.registered_event_types``), then for each stream:

  * ``ensure_group`` — create the per-module consumer group (idempotent) at
    startup; re-issued from the poll loop whenever the broker reports the
    group is gone (NOGROUP — e.g. Redis restarted without a snapshot),
  * ``reclaim`` — runs at startup AND periodically on every poll cycle:
    XAUTOCLAIM redelivers messages left pending (claimed but never ACK'd)
    longer than ``reclaim_min_idle_ms``, whether the claiming peer crashed or
    is merely slow. A broker offering ``pending_entries`` and
    ``claim_pending`` (Redis Streams) has each entry claimed just before it
    is dispatched, once it has also sat out the failure backoff for its
    delivery count (see ``_reclaim``). Reclaim is purely idle-time based — it has NO
    crash/liveness detection — so a healthy peer whose single listener call
    takes longer than ``reclaim_min_idle_ms`` has its in-flight message claimed
    away and double-dispatched. Keep ``reclaim_min_idle_ms`` (default 60s)
    above the worst-case latency of ONE listener call; listeners must be
    idempotent regardless (at-least-once delivery). A batch's total time does
    not matter: a broker with ``renew_claim`` (Redis Streams) is asked to
    confirm ownership, restarting the idle clock, just before each entry it
    read and each reclaimed entry after the first, and an entry a peer took in
    the meantime is skipped. The remaining windows are the first entry of a
    reclaim (as fresh as the claim that returned it) and the gap between that
    check and the dispatch's first await.
  * a background loop ``read`` → deserialize (via the ``event_type`` header) →
    dispatch to local listeners → ``ack`` on success, ``dead_letter`` on poison
    or repeated failure. Broker failures retry with capped exponential backoff
    rather than busy-spinning.

Consumer groups are **per consuming module** (``modulith-<module>``) so that an
event consumed by several modules reaches all of them — a single shared group
would hand each message to only one module.

Dispatch goes through ``Runtime.dispatch_local`` (not ``runtime.publish``) so a
consumed event reaches local listeners — firing the same per-listener
lifecycle hooks an in-memory publish does, so worker processes are not a
telemetry blind spot — WITHOUT being re-routed back to the broker, which would
be an infinite loop.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import logging
import math
import sys
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from typing import Any

from ._errors import exception_text
from ._health_failures import HealthFailures
from ._shutdown import DEFAULT_STOP_TIMEOUT_S, cancel_and_wait
from .adapters._consumer_protocol import log_dead_letter
from .brokers import _split_broker_target
from .config import (
    DEFAULT_RETRY_BACKOFF_BASE_SECONDS,
    DEFAULT_RETRY_BACKOFF_CAP_SECONDS,
    ConfigurationError,
    retry_backoff_s,
)
from .manifest import get_manifest
from .protocols import ConsumerHealth
from .runtime import _PUBLISHER_MODULE_HEADER, _runtime

logger = logging.getLogger("modulith.consumer")

# A message that fails to dispatch this many times is dead-lettered rather than
# redelivered forever. Deserialize failures / malformed messages are poison and
# dead-lettered immediately (retrying can never succeed).
_MAX_DELIVERY_ATTEMPTS = 5

# Capped exponential backoff for consecutive broker read()/reclaim() failures.
# Without it, a downed Redis would trigger an unbounded busy-retry loop that —
# when the broker raised synchronously — never even yields to the event loop,
# starving every other coroutine in the process. 0.05s, 0.1s, 0.2s, … capped
# at 5s.
_BACKOFF_BASE_S = 0.05
_BACKOFF_CAP_S = 5.0
# 0.05 * 2**7 = 6.4s already exceeds the cap — bound the exponent so the
# power stays a small number no matter how long the outage lasts.
_BACKOFF_MAX_EXPONENT = 7
# A broker call that keeps failing logs its traceback once, then one summary
# line at most this often.
_FAILURE_LOG_INTERVAL_S = 60.0
# Health turns degraded when a read round stays pending this many block
# intervals (plus one second of slack for round-trip time).
_READ_STALL_POLL_INTERVALS = 5
# 2.0**1024 overflows a float.
# Redis cannot tell whether a pending entry's listener raised, crashed the
# worker or never started, so the reclaim logs name every possibility.
_RECLAIMED = (
    "reclaimed without completing "
    "(its listener failed, or its consumer crashed or wedged mid-dispatch)"
)


def _as_str(value: Any) -> str:
    """Redis returns bytes; tests may pass str. Normalize either way."""
    return value.decode() if isinstance(value, bytes) else str(value)


def _optional_str(value: Any) -> str | None:
    return None if value is None else _as_str(value)


def _event_type_label(fields: dict[bytes, bytes]) -> str:
    raw = fields.get(b"h:event_type")
    if raw is None:
        return "<unknown event>"
    return raw.decode(errors="replace") if isinstance(raw, bytes) else str(raw)


def _loaded_class(name: str) -> type | None:
    """The class a fully-qualified name points at, looked up only in modules this
    process has already imported — never imported on a wire-supplied name."""
    parts = name.split(".")
    for split in range(len(parts) - 1, 0, -1):
        obj: Any = sys.modules.get(".".join(parts[:split]))
        if obj is None:
            continue
        try:
            for attr in parts[split:]:
                obj = getattr(obj, attr)
        except Exception:
            continue
        return obj if isinstance(obj, type) else None
    return None


def is_foreign_event_type(event_type: object, bus: Any) -> bool:
    """Whether a message's ``event_type`` header names a loaded class that the
    module has no listener for (several event types can share one target).

    Decided before deserializing, from the name and the class it points at in
    already-imported modules: the serializer's allowlist must never be asked to
    import it. Another name for a listened class (an old module path that
    re-exports it) is not foreign. A missing, empty, undecodable or
    unresolvable name is not foreign either, so it still reaches the
    dead-letter path.
    """
    if not isinstance(event_type, str) or not event_type:
        return False
    return (
        listened_event_type_name(event_type, bus) is None and _loaded_class(event_type) is not None
    )


def listened_event_type_name(event_type: str, bus: Any) -> str | None:
    """The own name of the listened class that ``event_type`` names, by that
    name or by another path to it (an old module that re-exports it), resolved
    in already-imported modules only; None when it names no listened class.

    The worker's serializer allows each class by its own name only, so a
    message under another path is deserialized under this one.
    """
    local = _runtime.local_event_types(bus)
    if any(f"{t.__module__}.{t.__qualname__}" == event_type for t in local):
        return event_type
    resolved = _loaded_class(event_type)
    if resolved is None or resolved not in local:
        return None
    return f"{resolved.__module__}.{resolved.__qualname__}"


class StartLock:
    """Runs a consumer's overlapping start() calls one after another, and tells
    each whether a stop() came after it was called. A start() waits for every
    stop() still running to return, so it never mistakes the loop a stop() is
    unwinding for a running one.

    An asyncio.Lock binds to the first event loop it waits on, so each running
    loop gets its own: a consumer can be started again under a new loop.
    """

    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._stops = 0
        self._stopping: set[asyncio.Future[None]] = set()

    @contextlib.contextmanager
    def stopping(self) -> Iterator[None]:
        """Wrap a stop(): no start() called before it may launch anything, and
        one called while it runs waits until it returns."""
        self._stops += 1
        done = asyncio.get_running_loop().create_future()
        self._stopping.add(done)
        try:
            yield
        finally:
            self._stopping.discard(done)
            done.set_result(None)

    @contextlib.asynccontextmanager
    async def held(self) -> AsyncIterator[Callable[[], bool]]:
        """Hold the lock once no stop() is running; yield a check of whether a
        stop() came after this call."""
        stops = self._stops
        loop = asyncio.get_running_loop()
        if self._loop is not loop:
            self._lock, self._loop = asyncio.Lock(), loop
        async with self._lock:
            running = [done for done in self._stopping if done.get_loop() is loop]
            if running:
                await asyncio.wait(running)
            yield lambda: self._stops != stops


class BrokerConsumer:
    """Drives one worker's subscribed broker streams into its local bus."""

    def __init__(
        self,
        *,
        broker: Any,
        bus: Any,
        serializer: Any,
        consumer_name: str,
        group: str,
        targets: list[str],
        poll_block_ms: int = 1000,
        reclaim_min_idle_ms: int = 60_000,
        max_delivery_attempts: int = _MAX_DELIVERY_ATTEMPTS,
        retry_backoff_base_seconds: float = DEFAULT_RETRY_BACKOFF_BASE_SECONDS,
        retry_backoff_cap_seconds: float = DEFAULT_RETRY_BACKOFF_CAP_SECONDS,
    ) -> None:
        self._broker = broker
        self._bus = bus
        self._serializer = serializer
        self._consumer_name = consumer_name
        self._group = group
        self._targets = list(targets)
        # Real Redis treats XREADGROUP BLOCK 0 as "block forever awaiting new
        # entries" — a non-positive value would hang a worker indefinitely, so
        # it never reaches the broker.
        if poll_block_ms <= 0:
            logger.warning(
                "poll_block_ms=%d is unsafe (Redis BLOCK 0 blocks forever) — clamped to 1ms",
                poll_block_ms,
            )
            poll_block_ms = 1
        self._poll_block_ms = poll_block_ms
        self._reclaim_min_idle_ms = reclaim_min_idle_ms
        self._max_delivery_attempts = max_delivery_attempts
        self._retry_backoff_base_s = retry_backoff_base_seconds
        self._retry_backoff_cap_s = retry_backoff_cap_seconds
        self._task: asyncio.Task[None] | None = None
        self._start_lock = StartLock()
        self._stopping = False
        self._health = ConsumerHealth(ready=False, status="stopped")
        self._read_started_at: float | None = None
        self._read_stall_logged_for: float | None = None
        self._read_stall_s = _READ_STALL_POLL_INTERVALS * poll_block_ms / 1000 + 1.0
        # The redelivery window: past it, reclaim retries the message.
        self._health_failures = HealthFailures(completion_expiry_s=reclaim_min_idle_ms / 1000)
        # Consecutive failures of each broker read()/reclaim() of each stream,
        # and when they were last logged: drives that stream's capped
        # exponential backoff. Reset when that call succeeds again.
        self._failing: dict[tuple[str, str], tuple[int, float]] = {}
        # When each stream that failed may be reclaimed and read again.
        self._retry_at: dict[str, float] = {}
        # Fallback for third-party brokers without durable delivery metadata.
        # Redis Streams provides the authoritative count in its PEL, which
        # survives restarts and XAUTOCLAIM ownership handoffs.
        self._attempts: dict[tuple[str, str], int] = {}

    async def start(self) -> None:
        """Create consumer groups, recover pending messages, start the loop.

        No-op (no background task) when the worker consumes nothing — a leaf
        module with no @listener has no streams to read — and while the loop
        is already running. Overlapping calls run one after another, so the
        later one finds the loop the first started, and one that a stop() came
        after starts nothing.
        """
        async with self._start_lock.held() as stopped_since:
            if not stopped_since():
                await self._start(stopped_since)

    async def _start(self, stopped_since: Callable[[], bool]) -> None:
        if self._task is not None and not self._task.done():
            logger.debug("consumer %r already started — ignoring re-start", self._consumer_name)
            return
        if not self._targets:
            self._stopping = False
            self._health_failures.clear()
            self._health = ConsumerHealth(ready=True, status="ready")
            logger.debug(
                "consumer %r has no subscribed streams — not starting", self._consumer_name
            )
            return
        self._stopping = False
        self._health_failures.clear()
        self._failing.clear()
        self._retry_at.clear()
        self._health = ConsumerHealth(ready=False, status="starting")
        try:
            for target in self._targets:
                await self._broker.ensure_group(target, self._group)
                await self._reclaim(target)
            if stopped_since():
                return
            self._task = asyncio.create_task(self._run())
            self._task.add_done_callback(self._on_task_done)
        except Exception as exc:
            if not stopped_since():
                self._health = ConsumerHealth(
                    ready=False, status="failed", detail=exception_text(exc)
                )
            raise
        if self._health.status == "starting":
            self._health = ConsumerHealth(ready=True, status="ready")
        logger.info(
            "consumer %r (group %r) subscribed to %d stream(s)",
            self._consumer_name,
            self._group,
            len(self._targets),
        )

    _stop_timeout_s: float = DEFAULT_STOP_TIMEOUT_S

    async def stop(self) -> None:
        """Cancel the loop and wait for it to unwind, never longer than twice
        ``_stop_timeout_s``.

        Never raises for the task's own outcome: a task that already died with
        a real exception is logged, and one that ignores cancellation is
        abandoned rather than wedging shutdown.

        A broker offering ``remove_consumer`` (Redis Streams) is then asked to
        drop this consumer's identity from the group, so the worker names that
        every restart mints do not pile up. It runs within the same
        ``2 * _stop_timeout_s`` budget, only once the task has ended (a
        running one could read again and recreate the identity), and a failure
        is logged without failing the stop. A start() called meanwhile waits
        for the stop() to return, then starts a fresh loop.
        """
        with self._start_lock.stopping():
            self._stopping = True
            if self._task is not None:
                task = self._task
                deadline = asyncio.get_running_loop().time() + 2 * self._stop_timeout_s
                await cancel_and_wait(
                    task,
                    timeout_s=self._stop_timeout_s,
                    logger=logger,
                    what=f"consumer {self._consumer_name!r} task",
                )
                self._task = None
                if task.done():
                    await self._remove_identity(deadline - asyncio.get_running_loop().time())
            self._health = ConsumerHealth(ready=False, status="stopped")

    async def _remove_identity(self, budget_s: float) -> None:
        remove_consumer = getattr(self._broker, "remove_consumer", None)
        if not callable(remove_consumer) or budget_s <= 0:
            return
        try:
            async with asyncio.timeout(budget_s):
                for target in self._targets:
                    try:
                        await remove_consumer(
                            target, consumer=self._consumer_name, group=self._group
                        )
                    except Exception as exc:
                        logger.warning(
                            "could not remove consumer %r from group %r on %s: %s",
                            self._consumer_name,
                            self._group,
                            target,
                            exception_text(exc),
                        )
        except TimeoutError:
            logger.warning(
                "removing consumer %r from group %r did not finish within %.1fs",
                self._consumer_name,
                self._group,
                budget_s,
            )

    def health(self) -> ConsumerHealth:
        """Return an immutable snapshot of the consumer's readiness."""
        if self._health.status != "ready":
            return self._health
        if self._targets and (self._task is None or self._task.done()):
            return ConsumerHealth(
                ready=False,
                status="failed",
                detail="poll loop is not running",
            )
        started = self._read_started_at
        if started is not None and time.monotonic() - started >= self._read_stall_s:
            detail = f"no broker read completed in {self._read_stall_s:g}s"
            if self._read_stall_logged_for != started:
                self._read_stall_logged_for = started
                logger.warning(
                    "consumer %r: %s on %s -- the broker is not answering; "
                    "health is degraded until a read completes",
                    self._consumer_name,
                    detail,
                    self._targets,
                )
            return ConsumerHealth(ready=False, status="degraded", detail=detail)
        return self._health_failures.degraded() or self._health

    def _on_task_done(self, task: asyncio.Task[None]) -> None:
        """Record an unexpected poll-loop exit without changing shutdown."""
        if self._stopping or task.cancelled():
            return
        error = task.exception()
        detail = exception_text(error) if error is not None else "poll loop exited unexpectedly"
        self._health = ConsumerHealth(ready=False, status="failed", detail=detail)
        if error is None:
            logger.error("consumer %r task exited unexpectedly", self._consumer_name)
        else:
            logger.error(
                "consumer %r task exited with an unexpected error",
                self._consumer_name,
                exc_info=(type(error), error, error.__traceback__),
            )

    def _mark_broker_failure(
        self,
        operation: str,
        target: str,
        exc: Exception,
        message_id: str | None = None,
        *,
        started_at: float | None = None,
    ) -> None:
        self._health_failures.record(operation, target, exc, message_id, started_at=started_at)

    def _mark_broker_recovered(self, operation: str, target: str) -> None:
        self._health_failures.recover(operation, target)

    async def _drop_resolved_completion_failures(self) -> None:
        """Clear completion failures whose message left the group's pending list."""
        delivery_attempts = getattr(self._broker, "delivery_attempts", None)
        if not callable(delivery_attempts):
            return
        for operation, target, message_id in self._health_failures.pending_messages():
            try:
                attempts = await delivery_attempts(target, message_id, self._group)
            except asyncio.CancelledError:
                raise
            except Exception:
                continue
            if attempts is None:
                self._health_failures.resolve_message(operation, target, message_id)

    async def _run(self) -> None:
        """Read → dispatch each subscribed stream until stopped.

        ``while True`` rather than ``while not self._stopping`` because the flag
        is flipped concurrently by ``stop()`` from another task — the explicit
        in-loop checks below are the real exit (plus task cancellation at the
        next ``await``); a ``while not self._stopping`` condition would let a
        type-checker wrongly prove those checks unreachable.
        """
        block_ms = self._poll_block_ms
        while True:
            if self._stopping:
                return
            # No per-target _stopping check: stop() also cancels this task, so
            # the in-flight reads below raise CancelledError and unwind
            # immediately — the top-of-loop check handles the rest.
            # A read that answers without waiting (no entries, or a broker that
            # ignores the block) never suspends, so give the loop a turn here.
            await asyncio.sleep(0)
            await self._drop_resolved_completion_failures()
            due = self._due(self._targets)
            if not due:
                # Every stream is backing off after a failure: one wait, for the first due.
                await asyncio.sleep(min(self._retry_at.values()) - time.monotonic())
                continue
            for target in due:
                await self._reclaim(target)
            # A stream whose reclaim failed is backing off: it is not read this
            # round, and the read blocks only until the first such stream is due.
            due = self._due(due)
            wake = min((self._retry_at[t] for t in self._targets if t not in due), default=None)
            read_ms = block_ms
            if wake is not None:
                read_ms = max(1, min(block_ms, math.ceil((wake - time.monotonic()) * 1000)))
            self._read_started_at = time.monotonic()
            try:
                batches = await self._read_all(due, read_ms)
            finally:
                self._read_started_at = None
            # Without read_streams a round waits for its slowest read, so after
            # one that returned entries the next must not block: an idle
            # stream's full block would cap a busy stream at one COUNT-sized
            # batch per block.
            block_ms = 1 if any(batches) else self._poll_block_ms
            # Dispatch stays sequential: only the *waiting* is parallel, so a
            # slow listener on one stream still cannot interleave with another.
            for target, messages in zip(due, batches, strict=True):
                if messages is None:
                    continue
                try:
                    await self._handle(target, messages)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    # Safety net: _dispatch_one guards its own
                    # broker calls, but ANY escaped per-batch exception would
                    # otherwise kill this task permanently and silently. The
                    # unacked remainder stays pending and is retried via reclaim.
                    logger.exception("message handling failed for %s — loop continues", target)

    def _due(self, targets: list[str]) -> list[str]:
        """The ``targets`` not backing off after a failed broker call."""
        now = time.monotonic()
        return [target for target in targets if self._retry_at.get(target, now) <= now]

    async def _read_all(self, targets: list[str], block_ms: int) -> list[Any]:
        """One blocking read of ``targets``: a reply per target, in order, None
        for a target whose read failed (already handled, as in ``_read``).

        A broker offering ``read_streams`` (Redis Streams) reads them all in one
        call, which returns as soon as any stream has entries, so an event never
        waits for another stream's block to run out. One broken stream (a key
        that is no longer a stream, a lost consumer group) fails that whole
        call, so then, as for any other broker, every stream gets its own read,
        all CONCURRENTLY, and only the broken one fails. Each read blocks server-side for up to
        poll_block_ms, so awaiting them one after another would make an idle
        worker's delivery latency scale with its stream count — an event landing
        just after its own stream was polled would wait (N-1) * poll_block_ms for
        the cycle to come back around (~9s for a module listening to 10 event
        types on the 1s default). Concurrently, latency is at most one
        poll_block_ms no matter how many streams there are, at the cost of
        holding one broker connection per stream for the duration of the block.
        """
        if not targets:
            return []
        read_streams = getattr(self._broker, "read_streams", None)
        if callable(read_streams):
            try:
                batches = list(
                    await read_streams(
                        targets,
                        consumer=self._consumer_name,
                        group=self._group,
                        block_ms=block_ms,
                    )
                )
            except asyncio.CancelledError:
                raise
            except Exception:
                # The per-stream reads below record and log the failure that matters.
                logger.debug(
                    "one read of %s failed; reading each stream on its own",
                    ", ".join(targets),
                    exc_info=True,
                )
            else:
                for target in targets:
                    self._broker_call_succeeded("read", target)
                return batches
        return list(await asyncio.gather(*(self._read(target, block_ms) for target in targets)))

    async def _read(self, target: str, block_ms: int) -> Any:
        """One blocking read, or None when the broker failed (already handled).

        A transient read error must not kill the poll loop, so it is logged,
        recorded against health, and followed by the capped backoff — the same
        recovery ``_reclaim`` uses.
        """
        try:
            messages = await self._broker.read(
                target,
                consumer=self._consumer_name,
                group=self._group,
                block_ms=block_ms,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._mark_broker_failure("read", target, exc)
            await self._recover_after_broker_failure("read", target, exc)
            return None
        self._broker_call_succeeded("read", target)
        return messages

    async def _reclaim(self, target: str) -> None:
        """Recover and re-dispatch pending messages idle past the threshold.

        A broker offering ``pending_entries`` (Redis Streams) lists the idle
        entries without claiming them. Each is claimed with ``claim_pending``
        just before its dispatch, and only once it has been idle for
        ``reclaim_min_idle_ms`` plus the failure backoff for its delivery
        count. A claim raises that count, so when an entry's listener kills
        the worker, the entries listed after it keep theirs, and each later
        crash charges only the entry that causes it. A broker with only
        ``reclaim`` hands over its whole idle backlog, and charges it, at once.
        """
        claims: list[Callable[[], Awaitable[Any]]] = []
        pending_entries = getattr(self._broker, "pending_entries", None)
        if not callable(pending_entries):
            claims.append(
                functools.partial(
                    self._broker.reclaim,
                    target,
                    consumer=self._consumer_name,
                    group=self._group,
                    min_idle_ms=self._reclaim_min_idle_ms,
                )
            )
        else:
            listed = await self._reclaim_call(
                target,
                functools.partial(
                    pending_entries,
                    target,
                    group=self._group,
                    min_idle_ms=self._reclaim_min_idle_ms,
                ),
            )
            if listed is None:
                return
            for message_id, idle_ms, deliveries in listed:
                min_idle_ms = self._reclaim_min_idle_ms + self._retry_backoff_ms(deliveries)
                if idle_ms >= min_idle_ms:
                    claims.append(
                        functools.partial(
                            self._broker.claim_pending,
                            target,
                            message_id,
                            consumer=self._consumer_name,
                            group=self._group,
                            min_idle_ms=min_idle_ms,
                        )
                    )
        lost: list[str] = []
        nil_entries = 0
        try:
            for claim in claims:
                if self._stopping:
                    break
                result = await self._reclaim_call(target, claim)
                if result is None:
                    break
                # XAUTOCLAIM returns (cursor, [(id, fields), ...], deleted_ids).
                # ``deleted_ids`` are messages that were still pending (delivered
                # but never ACK'd) yet no longer exist in the stream — MAXLEN
                # trimmed them out from under the PEL. They are PERMANENTLY LOST
                # (at-least-once is violated for them), so surface the loss loudly
                # instead of silently discarding the tuple element.
                claimed = result[1] if len(result) > 1 else []
                lost.extend(_as_str(d) for d in (result[2] if len(result) > 2 else []))
                nil_entries += await self._dispatch_claimed(target, claimed)
            else:
                # Once, after every call: a listing that works must not reset
                # the failure count of a claim that keeps failing.
                self._broker_call_succeeded("reclaim", target)
        finally:
            # Redis 7 has already dropped a deleted id from the pending list, so
            # it is reported even when a dispatch takes the worker down.
            if lost:
                self._report_lost(target, lost)
        if nil_entries:
            await self._purge_trimmed_pending(target, nil_entries)

    async def _reclaim_call(self, target: str, call: Callable[[], Awaitable[Any]]) -> Any:
        """One broker call of a reclaim, or None when it failed (already handled)."""
        try:
            result = await call()
        except Exception as exc:
            self._mark_broker_failure("reclaim", target, exc)
            await self._recover_after_broker_failure("reclaim", target, exc)
            return None
        return result

    def _retry_backoff_ms(self, deliveries: int) -> int:
        """The failure backoff an entry delivered ``deliveries`` times sits out
        past ``reclaim_min_idle_ms``: ``retry_backoff_base_seconds`` x
        2^(deliveries-1), capped by ``retry_backoff_cap_seconds``, as the polling
        brokers wait before redelivering a failed delivery.

        Zero for an entry its consumer read but never started (``read`` leaves
        it at 0 deliveries), and once the entry has had
        ``max_delivery_attempts`` deliveries: its reclaim dead-letters it
        without running it.
        """
        if deliveries < 1 or deliveries >= self._max_delivery_attempts:
            return 0
        backoff_s = retry_backoff_s(
            deliveries, self._retry_backoff_base_s, self._retry_backoff_cap_s
        )
        return math.ceil(backoff_s * 1000)

    def _report_lost(self, target: str, lost_ids: list[str]) -> None:
        logger.error(
            "%d pending message(s) on %s were trimmed from the stream before "
            "reclaim and are permanently lost (MAXLEN trim of unacked entries; "
            "increase max_stream_len or reduce processing latency): %s",
            len(lost_ids),
            target,
            lost_ids,
        )
        for lost in lost_ids:
            self._attempts.pop((target, lost), None)

    async def _dispatch_claimed(self, target: str, claimed: Any) -> int:
        """Dispatch reclaimed entries, skipping nil rows; return how many were nil.

        XAUTOCLAIM on Redis < 7.0 returns nil, without the id, for a pending
        entry that was deleted from the stream and leaves it pending (7.0+
        moves these to the ``deleted`` reply element and drops them). There is
        nothing to dispatch for a nil row, and it must not kill the consumer
        task, so it is skipped; once the reclaim is done, the broker is asked
        to acknowledge whatever pending entry it can confirm is gone, which is
        then reported like a Redis 7 deleted id.
        """
        nil_entries = 0
        first = True
        for entry in claimed:
            if entry is None:
                nil_entries += 1
                continue
            message_id, fields = entry
            if fields is None:
                nil_entries += 1
                continue
            await self._dispatch_if_owned(
                target, message_id, fields, renew=not first, reclaimed=True
            )
            first = False
        return nil_entries

    async def _purge_trimmed_pending(self, target: str, nil_entries: int) -> None:
        purge = getattr(self._broker, "purge_trimmed_pending", None)
        lost_ids: list[str] = []
        if callable(purge):
            try:
                lost_ids = [
                    _as_str(mid)
                    for mid in await purge(target, consumer=self._consumer_name, group=self._group)
                ]
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._mark_broker_failure("reclaim", target, exc)
                logger.exception("could not acknowledge trimmed pending entries on %s", target)
        if lost_ids:
            self._report_lost(target, lost_ids)
        else:
            logger.warning(
                "reclaim on %s returned %d nil entr(y/ies) for pending messages "
                "deleted from the stream, but none could be confirmed and acknowledged",
                target,
                nil_entries,
            )

    def _broker_call_succeeded(self, operation: str, target: str) -> None:
        """Record a broker ``read``/``reclaim`` of ``target`` that succeeded."""
        self._mark_broker_recovered(operation, target)
        failures = self._failing.pop((operation, target), (0, 0.0))[0]
        if failures > 1:
            logger.info(
                "%s for %s succeeded after %d failures in a row", operation, target, failures
            )

    async def _recover_after_broker_failure(
        self, operation: str, target: str, exc: Exception
    ) -> None:
        """Log, NOGROUP recovery + backoff after a failed broker ``read``/``reclaim`` of ``target``.

        * Each call on each stream counts its own consecutive failures, so the
          successes of a healthy stream do not reset a broken one's backoff.
          The first failure is logged with its traceback; while the call keeps
          failing, one summary line at most every ``_FAILURE_LOG_INTERVAL_S``.
        * NOGROUP means the broker lost the stream/consumer-group state (e.g.
          Redis restarted without a snapshot). ``ensure_group`` at ``start()``
          alone would leave a recovered-but-empty Redis stalling consumption
          permanently and silently — re-issue it here (it is idempotent), so
          the next read()/reclaim() can succeed. A failure to re-create (broker
          still down) is logged and retried next cycle.
        * The stream then backs off with capped exponential backoff: ``_run``
          leaves it out of its rounds until the backoff has passed, so a broken
          stream never slows the others, and sleeps once when every stream is
          backing off, so an outage degrades to periodic retries instead of a
          CPU-bound spin. That sleep also guarantees the loop yields control
          even when the broker raises synchronously, so this task can never
          starve the event loop.
        """
        failures, logged_at = self._failing.get((operation, target), (0, 0.0))
        failures += 1
        now = time.monotonic()
        call = "broker read" if operation == "read" else "reclaim"
        if failures == 1:
            logger.error("%s failed for %s", call, target, exc_info=exc)
            logged_at = now
        elif now - logged_at >= _FAILURE_LOG_INTERVAL_S:
            name, text = type(exc).__name__, exception_text(exc)
            logger.error(
                "%s failed for %s %d times in a row, the last time with %s",
                call,
                target,
                failures,
                name if text == name else f"{name}: {text}",
            )
            logged_at = now
        self._failing[(operation, target)] = (failures, logged_at)
        exponent = min(failures - 1, _BACKOFF_MAX_EXPONENT)
        delay = min(_BACKOFF_BASE_S * (2**exponent), _BACKOFF_CAP_S)
        if "NOGROUP" in exception_text(exc):
            try:
                await self._broker.ensure_group(target, self._group)
                logger.warning(
                    "re-created consumer group %r on %s after NOGROUP "
                    "(broker lost stream/group state)",
                    self._group,
                    target,
                )
                # The group is back, so the next call should succeed: no long wait for it.
                delay = _BACKOFF_BASE_S
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("re-creating consumer group for %s failed — will retry", target)
        self._retry_at[target] = time.monotonic() + delay

    async def _handle(self, target: str, messages: Any) -> None:
        """Process an XREADGROUP result: [(stream, [(id, fields), ...]), ...].

        Every entry is renewed, the first included: ``_run`` reads all streams
        at once, so a stream's first entry can wait behind another stream's
        batch, and the renewal is what marks it started.
        """
        if not messages:
            return
        for _stream, entries in messages:
            for message_id, fields in entries:
                if self._stopping:
                    return
                await self._dispatch_if_owned(target, message_id, fields, renew=True)

    async def _dispatch_if_owned(
        self,
        target: str,
        message_id: Any,
        fields: dict[bytes, bytes],
        *,
        renew: bool,
        reclaimed: bool = False,
    ) -> None:
        """Dispatch one entry of a batch unless a peer has taken it meanwhile.

        Entries are dispatched one after another, so one that waits behind
        slower siblings can idle past ``reclaim_min_idle_ms`` and be claimed by
        a peer replica, which then dispatches it as well. Before every entry
        it read, and every reclaimed entry after the first, a broker offering ``renew_claim`` confirms this
        consumer still owns it and restarts its idle clock; an entry it no
        longer owns is skipped, not acknowledged, since the peer now
        owns its outcome. A broker without ``renew_claim`` is trusted unchecked.
        If the check itself fails the entry stays pending for a later reclaim.

        A reclaimed entry that has already had ``max_delivery_attempts``
        deliveries (its durable count, which includes this reclaim, is above
        the cap) is dead-lettered without running its listener: a listener that
        kills the worker never reports a failure, so the count of deliveries is
        the only record that it keeps doing so.
        """
        renew_claim = getattr(self._broker, "renew_claim", None)
        if renew and callable(renew_claim):
            mid = _as_str(message_id)
            try:
                owned = await renew_claim(
                    target, mid, consumer=self._consumer_name, group=self._group
                )
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception(
                    "could not confirm ownership of %s on %s — leaving it pending", mid, target
                )
                return
            if not owned:
                logger.info(
                    "message %s on %s was claimed by another consumer while waiting — skipping",
                    mid,
                    target,
                )
                return
        if reclaimed and await self._settled_at_delivery_cap(target, message_id, fields):
            return
        await self._dispatch_one(target, message_id, fields)

    async def _settled_at_delivery_cap(
        self, target: str, message_id: Any, fields: dict[bytes, bytes]
    ) -> bool:
        """Dead-letter a reclaimed entry past the delivery cap; True when it needs no dispatch.

        The durable count already includes the reclaim handing the entry over
        now, so a count above the cap means the listener has had
        ``max_delivery_attempts`` deliveries and this one would be an extra.
        A count of 1 is an entry its consumer read but never started, now on
        its first delivery, which logs nothing. Any other redelivery logs a
        WARNING and a dead letter an ERROR, worded like the polling brokers'
        charged reclaims (``log_charged_reclaim`` in
        ``adapters/_consumer_protocol.py``).

        Also True when the durable count cannot be read or the entry has left
        the pending list: it then stays as it is, since dispatching an entry
        whose budget is unknown risks one more crash.
        """
        if not callable(getattr(self._broker, "delivery_attempts", None)):
            return False
        mid = _as_str(message_id)
        attempts = await self._failed_delivery_attempts(target, mid, (target, mid))
        if attempts is None:
            return True
        if attempts == 1:
            return False
        if attempts <= self._max_delivery_attempts:
            logger.warning(
                "delivery %s of %s on %s for group %s %s; redelivered alone as delivery %d of %d",
                mid,
                _event_type_label(fields),
                target,
                self._group,
                _RECLAIMED,
                attempts,
                self._max_delivery_attempts,
            )
            return False
        log_dead_letter(
            logger,
            row_id=mid,
            event_type=_event_type_label(fields),
            target=target,
            group=self._group,
            attempts=attempts - 1,
            reason=_RECLAIMED,
        )
        await self._dead_letter(target, mid, fields)
        return True

    async def _dispatch_one(self, target: str, message_id: Any, fields: dict[bytes, bytes]) -> None:
        """Deserialize one message and dispatch it to local listeners.

        ACKs on success. A message whose event type the module has no listener
        for (``is_foreign_event_type``) is ACK'd unread, and one that names a
        listened class by another path is read as that class
        (``listened_event_type_name``). Malformed/undeserializable
        messages are poison → dead-lettered immediately. Dispatch failures are NOT
        ACK'd (so they stay pending for reclaim/redelivery) until they exceed the
        attempt cap, then dead-lettered.
        """
        mid = _as_str(message_id)
        key = (target, mid)
        data = fields.get(b"data")
        event_type = fields.get(b"h:event_type")
        if data is None or event_type is None:
            logger.warning(
                "message %s on %s missing data/event_type header — dead-lettering", mid, target
            )
            await self._dead_letter(target, mid, fields)
            return

        try:
            type_name = _as_str(event_type)
        except UnicodeDecodeError:
            logger.exception(
                "undecodable event_type header on %s on %s — dead-lettering", mid, target
            )
            await self._dead_letter(target, mid, fields)
            return

        own_name = listened_event_type_name(type_name, self._bus)
        if own_name is None and is_foreign_event_type(type_name, self._bus):
            logger.debug(
                "message %s on %s has event type %s, which this module has no listener for — acking",
                mid,
                target,
                type_name,
            )
            await self._ack(target, mid, key)
            return

        try:
            event = self._serializer.deserialize(data, own_name or type_name)
        except Exception:
            logger.exception("undeserializable message %s on %s — dead-lettering", mid, target)
            await self._dead_letter(target, mid, fields)
            return

        try:
            await _runtime.dispatch_local(
                event,
                self._bus,
                traceparent=_optional_str(fields.get(b"h:traceparent")),
                tracestate=_optional_str(fields.get(b"h:tracestate")),
                publisher_module=_optional_str(
                    fields.get(b"h:" + _PUBLISHER_MODULE_HEADER.encode())
                ),
            )
        except (Exception, asyncio.CancelledError) as exc:
            # A listener can raise CancelledError itself (it awaited a future
            # something else cancelled); only stop() or a cancel of this task
            # ends the loop, any other cancel is a failed delivery.
            task = asyncio.current_task()
            if isinstance(exc, asyncio.CancelledError) and (
                self._stopping or (task is not None and task.cancelling() > 0)
            ):
                raise
            attempts = await self._failed_delivery_attempts(target, mid, key)
            if attempts is None:
                return
            if attempts >= self._max_delivery_attempts:
                logger.exception(
                    "message %s on %s failed %d dispatch attempts — dead-lettering",
                    mid,
                    target,
                    attempts,
                )
                await self._dead_letter(target, mid, fields)
            else:
                # Leave unacked: it stays pending and is retried via reclaim.
                logger.warning(
                    "dispatch failed for %s on %s (attempt %d/%d) — will retry on redelivery",
                    mid,
                    target,
                    attempts,
                    self._max_delivery_attempts,
                )
            return

        await self._ack(target, mid, key)

    async def _ack(self, target: str, mid: str, key: tuple[str, str]) -> None:
        started_at = time.monotonic()
        try:
            await self._broker.ack(target, mid, self._group)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            # Broker-side blip must not kill the loop. The
            # un-ACK'd message stays pending → redelivered via reclaim; the
            # listener side must be idempotent anyway (at-least-once contract).
            self._mark_broker_failure("ack", target, exc, mid, started_at=started_at)
            logger.exception(
                "ack failed for %s on %s — message stays pending and will be redelivered",
                mid,
                target,
            )
        else:
            self._mark_broker_recovered("ack", target)
        self._attempts.pop(key, None)

    async def _failed_delivery_attempts(
        self, target: str, message_id: str, key: tuple[str, str]
    ) -> int | None:
        """Get the retry budget from durable metadata, or a local fallback."""
        delivery_attempts = getattr(self._broker, "delivery_attempts", None)
        if not callable(delivery_attempts):
            attempts = self._attempts.get(key, 0) + 1
            self._attempts[key] = attempts
            return attempts
        try:
            attempts = await delivery_attempts(target, message_id, self._group)
        except Exception:
            logger.exception(
                "could not read durable delivery attempts for %s on %s — leaving pending",
                message_id,
                target,
            )
            return None
        if attempts is None:
            logger.warning(
                "message %s on %s is no longer in the group's pending list "
                "(acknowledged or dead-lettered) — nothing left to retry",
                message_id,
                target,
            )
            return None
        return int(attempts)

    async def _dead_letter(self, target: str, mid: str, fields: dict[bytes, bytes]) -> None:
        """dead_letter via the broker, never letting a broker blip escape.

        A raise from broker.dead_letter() would propagate out of the
        consumer task and kill the whole loop permanently.
        On failure the message stays pending (dead_letter ACKs only on
        success), so reclaim redelivers it and dead-lettering is retried; the
        attempt counter is only cleared on success so the retry dead-letters
        immediately rather than restarting the attempt cap.
        """
        started_at = time.monotonic()
        try:
            await self._broker.dead_letter(target, mid, fields, self._group)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._mark_broker_failure("dead_letter", target, exc, mid, started_at=started_at)
            logger.exception(
                "dead-letter failed for %s on %s — message stays pending for retry",
                mid,
                target,
            )
            return
        self._mark_broker_recovered("dead_letter", target)
        self._attempts.pop((target, mid), None)


def _broker_destination(target: object, broker_scheme: str) -> str:
    """Validate a full broker target and return its backend destination."""
    if type(target) is not str:
        raise ConfigurationError(
            f"invalid broker target {target!r}; expected non-empty 'scheme:destination'"
        )
    scheme, destination = _split_broker_target(target)
    if not scheme or not destination:
        raise ConfigurationError(
            f"invalid broker target {target!r}; expected non-empty 'scheme:destination'"
        )
    if scheme != broker_scheme:
        raise ConfigurationError(
            f"broker target {target!r} uses scheme {scheme!r}, "
            f"but the configured broker is {broker_scheme!r}"
        )
    return destination


def consumer_targets(bus: Any, cfg: Any, module_name: str) -> list[str]:
    """Resolve one worker's ordered backend subscription destinations."""
    event_types = _runtime.local_event_types(bus)
    full_targets = [
        getattr(
            event_type,
            "__modulith_broker_target__",
            f"{cfg.broker}:{event_type.__module__}.{event_type.__qualname__}",
        )
        for event_type in event_types
    ]

    if cfg.subscription_source == "manifest":
        package = f"{cfg.package}.{module_name}" if cfg.package else module_name
        manifest = get_manifest(package)
        declarations = manifest.broker_targets if manifest is not None else ()
    elif cfg.subscription_source == "config":
        declarations = cfg.subscriptions.get(module_name, ())
    elif cfg.subscription_source == "listener":
        declarations = tuple(
            target
            for event_type in event_types
            for handler in _runtime.local_listeners(bus.listeners_for(event_type))
            for target in getattr(handler, "__modulith_broker_targets__", ())
        )
    else:
        raise ConfigurationError(
            f"invalid subscription_source {cfg.subscription_source!r}; "
            "expected one of: manifest, config, listener"
        )

    destinations: list[str] = []
    seen: set[str] = set()
    for target in (*full_targets, *declarations):
        destination = _broker_destination(target, cfg.broker)
        if destination not in seen:
            seen.add(destination)
            destinations.append(destination)
    return destinations
