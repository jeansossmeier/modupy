"""Cross-process broker consumer loop (process-per-module topology).

The *producer* half lives in ``runtime._maybe_route_to_broker``: a cross-module
event is serialized and XADD'd to the broker under its fully-qualified name.
This module is the *consumer* half — without it, events durably written to
the broker would **never be delivered**, silently dropping every cross-process
event (the headline feature of ``topology='processes'``).

Each worker hosts one module. ``BrokerConsumer`` subscribes to the broker
streams for exactly the event types that module's local listeners consume
(``InMemoryEventBus.registered_event_types``). ``ensure_group`` creates the
per-module consumer group (idempotent) at startup and again whenever the broker
reports the group is gone (NOGROUP, e.g. Redis restarted without a snapshot).
Then every stream has its own poll loop, which starts the pending entries that
are due (``pending_entries`` / ``claim_pending``), reads new ones (``read``)
and hands both to the shared dispatch (``adapters/_stream_dispatch.py``).

Up to ``dispatch_concurrency`` listeners run at once in one worker, so a slow
or stuck one holds only its own slot. What follows from that:

  * **Order.** Listeners overlap, so a later entry can finish, and with several
    streams or replicas start, before an earlier one.
  * **Acknowledgement.** Each entry is acknowledged on its own as its listener
    returns, in any order; Redis's pending list needs no order.
  * **Claims.** Reclaim is purely idle-time based and has no liveness
    detection. While an entry waits for a slot or its listener runs,
    ``keep_claims`` restarts its idle time every third of
    ``reclaim_min_idle_ms``, so a peer takes it only once this consumer has
    died or its event loop is blocked. The renewal ends ten times
    ``reclaim_min_idle_ms`` after the listener started: the listener then
    counts as stuck, health is degraded, a peer may run the entry again, and
    this consumer does not reclaim it from itself. Just before an entry that
    was read starts, ``renew_claim`` confirms that it is still owned, and one a
    peer took is skipped. Listeners must be idempotent regardless
    (at-least-once delivery).
  * **Delivery counts.** An entry is charged when its listener starts, not when
    it is read or waits. A failed listener's entry is handed back (``release``)
    with its charge and becomes due after ``reclaim_min_idle_ms`` plus the
    failure backoff for its count.
  * **Poison.** An entry that kills the worker stays owned by the dead
    consumer, along with up to ``dispatch_concurrency`` - 1 entries that ran
    beside it, and all of them are charged. Whoever reclaims an entry that was
    not handed back runs it alone, and from its second charge alone among all
    modules the worker hosts: a repeat crash then charges only the entry
    that causes it, and that one is dead-lettered after
    ``max_delivery_attempts`` deliveries.
  * **Stop.** Reading ends at once and running listeners get
    ``_stop_drain_grace_s`` to finish. What is still pending is handed back
    uncharged and due at once, except an entry whose listener was already
    stuck, which stays charged so that one hanging every time is still
    dead-lettered. A crash hands nothing back.

Broker failures retry with capped exponential backoff rather than
busy-spinning, and ``OutageLog`` keeps an outage from flooding the log.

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
from collections import Counter, defaultdict, deque
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from dataclasses import dataclass
from typing import Any

from ._error_text import error_text, exception_text
from ._health_failures import HealthFailures
from ._shutdown import DEFAULT_STOP_TIMEOUT_S, cancel_and_wait
from .adapters._consumer_protocol import OutageLog, log_dead_letter, log_failed_attempt
from .brokers import _split_broker_target
from .config import (
    DEFAULT_RETRY_BACKOFF_BASE_SECONDS,
    DEFAULT_RETRY_BACKOFF_CAP_SECONDS,
    ConfigurationError,
    retry_backoff_s,
)
from .event_bus import _listener_name
from .manifest import get_manifest
from .protocols import ConsumerHealth
from .runtime import _PUBLISHER_MODULE_HEADER, _runtime

logger = logging.getLogger("modulith.consumer")

# A message that fails to dispatch this many times is dead-lettered rather than
# redelivered forever. Deserialize failures / malformed messages are poison and
# dead-lettered immediately (retrying can never succeed).
_MAX_DELIVERY_ATTEMPTS = 5
_DISPATCH_CONCURRENCY = 10
# Most due pending entries queued per poll of a stream, as many as one read returns.
_MAX_DUE_STARTED = 10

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
# Health turns degraded when a read round stays pending this many block
# intervals (plus one second of slack for round-trip time).
_READ_STALL_POLL_INTERVALS = 5
# A failed listener's entry stays with its consumer when it could not be handed
# back, so the reclaim logs name both possibilities.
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
    if listened_event_type_name(event_type, bus) is not None:
        return False
    cls = _loaded_class(event_type)
    if cls is None:
        return False
    from .serializers import _builds_as_event

    return _builds_as_event(cls)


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


def listener_names(bus: Any, event_type: object, target: str) -> str:
    """This module's listeners for messages of ``event_type``, or, when that is
    not known yet, for every event it receives from ``target``."""
    name = listened_event_type_name(event_type, bus) if isinstance(event_type, str) else None
    return ", ".join(
        _listener_name(handler)
        for cls in _runtime.local_event_types(bus)
        if (fqn := f"{cls.__module__}.{cls.__qualname__}") == name
        or (
            name is None
            and getattr(cls, "__modulith_broker_target__", f":{fqn}").partition(":")[2] == target
        )
        for handler in _runtime.local_listeners(bus.listeners_for(cls))
    )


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


@dataclass(eq=False)
class StreamEntry:
    """One stream entry on its way to its listener.

    ``fields`` is None while the entry is only listed as pending: it is claimed
    when its turn comes, and only if it has then been idle ``claim_idle_ms``.
    ``confirm`` asks for an ownership check first, for an entry that may have
    waited since it was read. ``released`` marks one its last consumer handed
    back, ``suspect`` one whose last consumer died or wedged while running it.
    """

    target: str
    message_id: str
    fields: dict[bytes, bytes] | None = None
    claim_idle_ms: int = 0
    confirm: bool = False
    reclaimed: bool = False
    released: bool = False
    suspect: bool = False
    deliveries: int = 0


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
        dispatch_concurrency: int = _DISPATCH_CONCURRENCY,
    ) -> None:
        # Imported here because it imports this module.
        from .adapters._stream_dispatch import StreamDispatch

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
        self._read_started_at: dict[str, float] = {}
        self._read_stall_logged_for: float | None = None
        self._read_stall_s = _READ_STALL_POLL_INTERVALS * poll_block_ms / 1000 + 1.0
        # The redelivery window: past it, reclaim retries the message.
        self._health_failures = HealthFailures(completion_expiry_s=reclaim_min_idle_ms / 1000)
        self._outages = OutageLog(logger)
        # Consecutive failures of each broker call of each stream — drives its
        # capped exponential backoff. Reset when that call works again: on a
        # read-only replica, say, listing works while claiming keeps failing.
        self._consecutive_failures: Counter[tuple[str, str]] = Counter()
        # When a stream whose claims failed may be reclaimed again.
        self._claim_again_at: dict[str, float] = {}
        # Fallback for third-party brokers without durable delivery metadata.
        # Redis Streams provides the authoritative count in its PEL, which
        # survives restarts and XAUTOCLAIM ownership handoffs.
        self._attempts: dict[tuple[str, str], int] = {}
        # Trimmed from the stream while pending, not yet reported, per target.
        self._lost: defaultdict[str, list[str]] = defaultdict(list)
        # Listed as due and not yet queued, per target.
        self._due: defaultdict[str, deque[StreamEntry]] = defaultdict(deque)
        self._dispatch = StreamDispatch(
            self,
            consumer_name=consumer_name,
            group=group,
            concurrency=dispatch_concurrency,
            max_attempts=max_delivery_attempts,
            reclaim_min_idle_ms=reclaim_min_idle_ms,
            logger=logger,
        )

    async def start(self) -> None:
        """Create consumer groups and start the loop, which also recovers
        pending messages: the worker serves requests while it works them off.

        No-op (no background task) when the worker consumes nothing — a leaf
        module with no @listener has no streams to read — and while the loop
        is already running. Overlapping calls run one after another, so the
        later one finds the loop the first started, and one that a stop() came
        after starts nothing.
        """
        async with self._start_lock.held() as stopped_since:
            if not stopped_since():
                await self._start_loop(stopped_since)

    async def _start_loop(self, stopped_since: Callable[[], bool]) -> None:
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
        self._dispatch.hung.clear()
        self._health_failures.clear()
        self._outages.clear()
        self._consecutive_failures.clear()
        self._claim_again_at.clear()
        self._health = ConsumerHealth(ready=False, status="starting")
        try:
            for target in self._targets:
                await self._broker.ensure_group(target, self._group)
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
    _stop_drain_grace_s: float = 1.0

    async def stop(self) -> None:
        """Cancel the loop and wait for it to unwind, never longer than twice
        ``_stop_timeout_s``. Running listeners get ``_stop_drain_grace_s`` of
        that to finish before they are cancelled.

        Never raises for the task's own outcome: a task that already died with
        a real exception is logged, and one that ignores cancellation is
        abandoned rather than wedging shutdown.

        A broker offering ``release`` and ``remove_consumer`` (Redis Streams)
        is then asked to take back what this consumer still owns, uncharged and
        due at once for a peer or the next worker, and to drop its identity
        from the group, so the worker names that every restart mints do not
        pile up. Both run within the same ``2 * _stop_timeout_s`` budget, only
        once the task has ended (a running one could read again and recreate
        the identity), and a failure is logged without failing the stop. A
        start() called meanwhile waits for the stop() to return, then starts a
        fresh loop.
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
                    await self._leave_groups(deadline - asyncio.get_running_loop().time())
            self._health = ConsumerHealth(ready=False, status="stopped")

    async def _leave_groups(self, budget_s: float) -> None:
        if budget_s <= 0:
            return
        try:
            async with asyncio.timeout(budget_s):
                for target in self._targets:
                    try:
                        await self._leave_group(target)
                    except Exception as exc:
                        logger.warning(
                            "could not remove consumer %r from group %r on %s: %s",
                            self._consumer_name,
                            self._group,
                            target,
                            error_text(exc),
                        )
        except TimeoutError:
            logger.warning(
                "removing consumer %r from group %r did not finish within %.1fs",
                self._consumer_name,
                self._group,
                budget_s,
            )

    async def _leave_group(self, target: str) -> None:
        release = getattr(self._broker, "release", None)
        if callable(release):
            lost = await release(
                target,
                consumer=self._consumer_name,
                group=self._group,
                # Past any backoff, so the next poll of whoever consumes it finds it due.
                idle_ms=self._reclaim_min_idle_ms + math.ceil(self._retry_backoff_cap_s * 1000),
                uncharge=True,
                keep=[mid for hung_on, mid in self._dispatch.hung if hung_on == target],
            )
            if lost:
                self._report_lost(target, lost)
        remove_consumer = getattr(self._broker, "remove_consumer", None)
        if callable(remove_consumer):
            await remove_consumer(target, consumer=self._consumer_name, group=self._group)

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
        started = min(self._read_started_at.values(), default=None)
        if started is not None and time.monotonic() - started >= self._read_stall_s:
            detail = f"no broker read completed in {self._read_stall_s:g}s"
            if self._read_stall_logged_for != started:
                self._read_stall_logged_for = started
                logger.warning(
                    "consumer %r: %s on %s -- the broker is not answering; "
                    "health is degraded until a read completes",
                    self._consumer_name,
                    detail,
                    [target for target, at in self._read_started_at.items() if at == started],
                )
            return ConsumerHealth(ready=False, status="degraded", detail=detail)
        stuck = self._dispatch.stuck_detail()
        if stuck is not None:
            return ConsumerHealth(ready=False, status="degraded", detail=stuck)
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

    def _broker_call_failed(
        self,
        operation: str,
        target: str,
        message: str,
        exc: Exception,
        message_id: str | None = None,
        *,
        started_at: float | None = None,
    ) -> None:
        self._mark_broker_failure(operation, target, exc, message_id, started_at=started_at)
        self._outages.failed(operation, target, message, exc)

    def _broker_call_worked(self, operation: str, target: str) -> None:
        self._consecutive_failures.pop((operation, target), None)
        self._mark_broker_recovered(operation, target)
        self._outages.recovered(operation, target)

    async def _drop_resolved_completion_failures(self, polled: str) -> None:
        """Clear ``polled``'s completion failures whose message left the group's pending list."""
        delivery_attempts = getattr(self._broker, "delivery_attempts", None)
        if not callable(delivery_attempts):
            return
        for operation, target, message_id in self._health_failures.pending_messages():
            if target != polled:
                continue
            try:
                attempts = await delivery_attempts(target, message_id, self._group)
            except asyncio.CancelledError:
                raise
            except Exception:
                continue
            if attempts is None:
                self._health_failures.resolve_message(operation, target, message_id)

    async def _run(self) -> None:
        """Poll every subscribed stream until stopped, then end the listeners.

        Each stream has its own loop, so a blocking read of an idle stream
        delays no other, at the cost of one broker connection per stream.
        """
        polls = [asyncio.create_task(self._poll(target)) for target in self._targets]
        try:
            await asyncio.gather(*polls)
        finally:
            for poll in polls:
                poll.cancel()
            await self._dispatch.finish(self._stop_drain_grace_s if self._stopping else 0.0)

    async def _poll(self, target: str) -> None:
        """Start what is due on one stream, then read new entries, until stopped.

        Entries are claimed or read only while a dispatch slot is free, so what
        this worker has no room for stays available to its peers.
        """
        while not self._stopping:
            try:
                self._flush_lost(target)
                await self._drop_resolved_completion_failures(target)
                await self._dispatch.wait_for_room()
                await self._reclaim(target)
                await self._dispatch.wait_for_room()
                self._handle(target, await self._read(target))
                self._consecutive_failures.pop(("poll", target), None)
                # A broker that answers without suspending must not starve the event loop.
                await asyncio.sleep(0)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                # Safety net: the broker calls above are guarded, but ANY
                # escaped exception would otherwise end this task and with it
                # the consumer.
                logger.exception("polling %s failed — loop continues", target)
                await self._recover_after_broker_failure("poll", target, exc)

    async def _read(self, target: str) -> Any:
        """One blocking read, or None when the broker failed (already handled).

        A transient read error must not kill the poll loop, so it is logged,
        recorded against health, and followed by the capped backoff — the same
        recovery ``_reclaim`` uses.
        """
        self._read_started_at[target] = time.monotonic()
        try:
            try:
                messages = await self._broker.read(
                    target,
                    consumer=self._consumer_name,
                    group=self._group,
                    block_ms=1 if self._due[target] else self._poll_block_ms,
                )
            finally:
                del self._read_started_at[target]
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._broker_call_failed("read", target, f"broker read failed for {target}", exc)
            await self._recover_after_broker_failure("read", target, exc)
            return None
        self._broker_call_worked("read", target)
        return messages

    async def _reclaim(self, target: str) -> None:
        """Queue pending entries that are due for redelivery.

        A broker offering ``pending_entries`` (Redis Streams) lists the idle
        entries without claiming them. Each is claimed with ``claim_pending``
        when its turn to run comes, and only once it has been idle for
        ``reclaim_min_idle_ms`` plus the failure backoff for its delivery
        count. A claim raises that count, so when an entry's listener kills
        the worker, the entries still waiting keep theirs. Longer backlogs are
        queued ``_MAX_DUE_STARTED`` a call. A broker with only ``reclaim`` hands
        over its whole idle backlog, and charges it, at once.
        """
        pending_entries = getattr(self._broker, "pending_entries", None)
        if not callable(pending_entries):
            await self._reclaim_all(target)
            return
        due = self._due[target]
        if time.monotonic() < self._claim_again_at.get(target, -math.inf):
            return
        if not due:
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
            for message_id, idle_ms, deliveries, released in listed:
                min_idle_ms = self._reclaim_min_idle_ms + self._retry_backoff_ms(deliveries)
                # A listener past its renew deadline holds a lapsed claim;
                # claiming it here would run it a second time beside itself.
                if idle_ms < min_idle_ms or self._dispatch.is_running(target, message_id):
                    continue
                due.append(
                    StreamEntry(
                        target,
                        message_id,
                        claim_idle_ms=min_idle_ms,
                        reclaimed=True,
                        released=released,
                        suspect=not released and 1 <= deliveries < self._max_delivery_attempts,
                        deliveries=deliveries,
                    )
                )
            if not due:
                # No entry is left that a claim could still fail for.
                self._broker_call_worked("claim", target)
        batch = [due.popleft() for _ in range(min(len(due), _MAX_DUE_STARTED))]
        if batch:
            self._start(target, batch)

    async def _reclaim_all(self, target: str) -> None:
        """Claim a broker's whole idle backlog with ``reclaim`` and queue it."""
        result = await self._reclaim_call(
            target,
            functools.partial(
                self._broker.reclaim,
                target,
                consumer=self._consumer_name,
                group=self._group,
                min_idle_ms=self._reclaim_min_idle_ms,
            ),
        )
        if result is None:
            return
        # XAUTOCLAIM returns (cursor, [(id, fields), ...], deleted_ids).
        # ``deleted_ids`` are messages that were still pending (delivered
        # but never ACK'd) yet no longer exist in the stream — MAXLEN
        # trimmed them out from under the PEL. They are PERMANENTLY LOST
        # (at-least-once is violated for them), so surface the loss loudly
        # instead of silently discarding the tuple element.
        claimed = result[1] if len(result) > 1 else []
        if len(result) > 2 and result[2]:
            self._report_lost(target, [_as_str(mid) for mid in result[2]])
        # XAUTOCLAIM on Redis < 7.0 returns nil, without the id, for a pending
        # entry that was deleted from the stream and leaves it pending (7.0+
        # moves these to the ``deleted`` reply element and drops them). There
        # is nothing to dispatch for a nil row, so the broker is asked to
        # acknowledge whatever pending entry it can confirm is gone, which is
        # then reported like a Redis 7 deleted id.
        rows = [row for row in claimed if row is not None and row[1] is not None]
        if len(rows) < len(claimed):
            await self._purge_trimmed_pending(target, len(claimed) - len(rows))
        if rows:
            self._start(
                target,
                [
                    # The first is as fresh as the claim that returned it.
                    StreamEntry(target, _as_str(mid), fields, confirm=i > 0, reclaimed=True)
                    for i, (mid, fields) in enumerate(rows)
                ],
            )

    def _start(self, target: str, entries: list[StreamEntry]) -> None:
        batch = self._dispatch.start(entries)
        if batch is not None:
            batch.add_done_callback(lambda _: self._flush_lost(target))

    async def _reclaim_call(self, target: str, call: Callable[[], Awaitable[Any]]) -> Any:
        """One broker call of a reclaim, or None when it failed (already handled)."""
        try:
            result = await call()
        except Exception as exc:
            self._broker_call_failed("reclaim", target, f"reclaim failed for {target}", exc)
            await self._recover_after_broker_failure("reclaim", target, exc)
            return None
        self._broker_call_worked("reclaim", target)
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

    def _flush_lost(self, target: str) -> None:
        """Report the entries found trimmed since the last report, all in one line."""
        lost = self._lost.pop(target, None)
        if lost:
            self._report_lost(target, lost)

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
                self._broker_call_failed(
                    "reclaim",
                    target,
                    f"could not acknowledge trimmed pending entries on {target}",
                    exc,
                )
        if lost_ids:
            self._report_lost(target, lost_ids)
        else:
            logger.warning(
                "reclaim on %s returned %d nil entr(y/ies) for pending messages "
                "deleted from the stream, but none could be confirmed and acknowledged",
                target,
                nil_entries,
            )

    def _backoff_s(self, operation: str, target: str) -> float:
        """How long to leave a failing broker call of one stream alone, after
        counting the failure."""
        self._consecutive_failures[(operation, target)] += 1
        exponent = min(self._consecutive_failures[(operation, target)] - 1, _BACKOFF_MAX_EXPONENT)
        return min(_BACKOFF_BASE_S * (2**exponent), _BACKOFF_CAP_S)

    async def _recover_after_broker_failure(
        self, operation: str, target: str, exc: Exception
    ) -> None:
        """Backoff + NOGROUP recovery after a failed broker ``read``/``reclaim``.

        * NOGROUP means the broker lost the stream/consumer-group state (e.g.
          Redis restarted without a snapshot). ``ensure_group`` at ``start()``
          alone would leave a recovered-but-empty Redis stalling consumption
          permanently and silently — re-issue it here (it is idempotent), so
          the next read()/reclaim() can succeed. A failure to re-create (broker
          still down) is logged and retried next cycle.
        * Sleep with capped exponential backoff so an outage degrades to
          periodic retries instead of a CPU-bound spin. The
          sleep also guarantees the loop yields control even when the broker
          raises synchronously, so this task can never starve the event loop.
        """
        delay = self._backoff_s(operation, target)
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
            except Exception as failure:
                self._outages.failed(
                    "read",
                    target,
                    f"re-creating consumer group for {target} failed — will retry",
                    failure,
                )
        await asyncio.sleep(delay)

    def _handle(self, target: str, messages: Any) -> None:
        """Queue an XREADGROUP result: [(stream, [(id, fields), ...]), ...].

        A group re-created after NOGROUP hands out the whole stream again,
        including entries whose listener is still running: those are left to it.
        """
        entries = [
            StreamEntry(target, mid, fields, confirm=True)
            for _stream, read in messages or ()
            for mid, fields in ((_as_str(raw_id), fields) for raw_id, fields in read)
            if not self._dispatch.is_running(target, mid)
        ]
        if entries:
            self._start(target, entries)

    async def _start_entry(self, entry: StreamEntry) -> bool:
        """Claim or confirm one entry as its turn comes; False when it must not run.

        An entry listed as pending is claimed now. One that was read may have
        waited while this consumer could not renew it, so a broker offering
        ``renew_claim`` confirms that this consumer still owns it, restarts its
        idle clock and marks it started; an entry it no longer owns is skipped,
        not acknowledged, since the peer now owns its outcome. A broker without
        ``renew_claim`` is trusted unchecked. If the call fails the entry stays
        pending for a later reclaim.

        A reclaimed entry that has already had ``max_delivery_attempts``
        deliveries (its durable count, which includes this reclaim, is above
        the cap) is dead-lettered without running its listener: a listener that
        kills the worker never reports a failure, so the count of deliveries is
        the only record that it keeps doing so.
        """
        target, mid = entry.target, entry.message_id
        try:
            if entry.fields is None:
                entry.fields = await self._claim(entry)
                if entry.fields is None:
                    return False
            elif entry.confirm and callable(getattr(self._broker, "renew_claim", None)):
                if not await self._broker.renew_claim(
                    target, mid, consumer=self._consumer_name, group=self._group
                ):
                    logger.info(
                        "message %s on %s was claimed by another consumer while waiting — skipping",
                        mid,
                        target,
                    )
                    return False
                self._broker_call_worked("claim", target)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._broker_call_failed(
                "claim",
                target,
                f"could not confirm ownership of {mid} on {target} — leaving it pending",
                exc,
            )
            self._claim_again_at[target] = time.monotonic() + self._backoff_s("claim", target)
            self._due[target].clear()
            return False
        return not (entry.reclaimed and await self._settled_at_delivery_cap(entry, entry.fields))

    async def _claim(self, entry: StreamEntry) -> dict[bytes, bytes] | None:
        """Claim a listed entry; None when a peer has it or it is gone from the stream."""
        target, mid = entry.target, entry.message_id
        _cursor, claimed, deleted = await self._broker.claim_pending(
            target,
            mid,
            consumer=self._consumer_name,
            group=self._group,
            min_idle_ms=entry.claim_idle_ms,
        )
        self._broker_call_worked("claim", target)
        if claimed and claimed[0] is not None:
            fields: dict[bytes, bytes] = claimed[0][1]
            return fields
        if claimed:
            # Redis < 7.0 keeps a trimmed entry in the pending list for good.
            await self._broker.ack(target, mid, self._group)
        if claimed or deleted:
            self._lost[target].append(mid)
        return None

    async def _keep_claims(self, entries: list[StreamEntry]) -> int:
        """Restart the idle time of one target's queued and running entries;
        return how many are still this consumer's or were not claimed yet."""
        keep_claims = getattr(self._broker, "keep_claims", None)
        claimed = [entry.message_id for entry in entries if entry.fields is not None]
        if not claimed or not callable(keep_claims):
            return len(entries)
        target = entries[0].target
        try:
            kept = await keep_claims(
                target, claimed, consumer=self._consumer_name, group=self._group
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._broker_call_failed(
                "renew", target, f"claim renewal failed for {target} — retrying", exc
            )
            return len(entries)
        self._broker_call_worked("renew", target)
        return int(kept) + len(entries) - len(claimed)

    async def _settled_at_delivery_cap(
        self, entry: StreamEntry, fields: dict[bytes, bytes]
    ) -> bool:
        """Dead-letter a reclaimed entry past the delivery cap; True when it needs no dispatch.

        The durable count already includes the reclaim handing the entry over
        now, so a count above the cap means the listener has had
        ``max_delivery_attempts`` deliveries and this one would be an extra.
        A count of 1 is an entry its consumer read but never started, now on
        its first delivery, which logs nothing, and nor does one handed back
        after its listener failed, which was logged then. Any other redelivery
        logs a WARNING and a dead letter an ERROR, worded like the polling
        brokers' charged reclaims (``log_charged_reclaim`` in
        ``adapters/_consumer_protocol.py``).

        Also True when the durable count cannot be read or the entry has left
        the pending list: it then stays as it is, since dispatching an entry
        whose budget is unknown risks one more crash.
        """
        if not callable(getattr(self._broker, "delivery_attempts", None)):
            return False
        target, mid = entry.target, entry.message_id
        attempts = await self._failed_delivery_attempts(target, mid, (target, mid))
        if attempts is None:
            return True
        if attempts <= self._max_delivery_attempts:
            if attempts > 1 and not entry.released:
                logger.warning(
                    "delivery %s of %s on %s for group %s %s; redelivered%s as delivery %d of %d",
                    mid,
                    _event_type_label(fields),
                    target,
                    self._group,
                    _RECLAIMED,
                    " alone" if entry.suspect else "",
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
        ACK'd: they are handed back and stay pending for reclaim/redelivery until
        they reach the attempt cap, then dead-lettered.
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

        failures: list[tuple[Callable[..., Any], BaseException]] = []
        try:
            await _runtime.dispatch_local(
                event,
                self._bus,
                traceparent=_optional_str(fields.get(b"h:traceparent")),
                tracestate=_optional_str(fields.get(b"h:tracestate")),
                publisher_module=_optional_str(
                    fields.get(b"h:" + _PUBLISHER_MODULE_HEADER.encode())
                ),
                failures=failures,
            )
        except (Exception, asyncio.CancelledError) as exc:
            # A listener can raise CancelledError itself (it awaited a future
            # something else cancelled); only stop() or a cancel of this task
            # ends the delivery, any other cancel is a failed one.
            task = asyncio.current_task()
            if isinstance(exc, asyncio.CancelledError) and (
                self._stopping or (task is not None and task.cancelling() > 0)
            ):
                raise
            attempts = await self._failed_delivery_attempts(target, mid, key)
            log_failed_attempt(
                logger,
                event=event,
                failures=failures,
                error=exc,
                row_id=f"{mid} on {target}",
                attempt=attempts,
                max_attempts=self._max_delivery_attempts,
                retry_in_s=(self._reclaim_min_idle_ms + self._retry_backoff_ms(attempts or 0))
                / 1000,
            )
            if attempts is None:
                return
            if attempts >= self._max_delivery_attempts:
                log_dead_letter(
                    logger,
                    row_id=mid,
                    event_type=type_name,
                    target=target,
                    group=self._group,
                    attempts=attempts,
                    reason=error_text(exc),
                )
                await self._dead_letter(target, mid, fields)
            else:
                # Leave unacked: it stays pending and is retried via reclaim.
                await self._hand_back(target, mid)
            return

        await self._ack(target, mid, key)

    async def _hand_back(self, target: str, mid: str) -> None:
        """Give up the claim on a failed delivery, so that whoever reclaims it can
        tell it from one whose consumer died."""
        release = getattr(self._broker, "release", None)
        if not callable(release):
            return
        started_at = time.monotonic()
        try:
            lost = await release(target, mid, consumer=self._consumer_name, group=self._group)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._broker_call_failed(
                "fail",
                target,
                f"could not hand back {mid} on {target} — it is redelivered all the same",
                exc,
                mid,
                started_at=started_at,
            )
            return
        self._broker_call_worked("fail", target)
        if lost:
            self._report_lost(target, lost)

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
            self._broker_call_failed(
                "ack",
                target,
                f"ack failed for {mid} on {target} — message stays pending and will be redelivered",
                exc,
                mid,
                started_at=started_at,
            )
        else:
            self._broker_call_worked("ack", target)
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
        except Exception as exc:
            self._broker_call_failed(
                "fail",
                target,
                f"could not read durable delivery attempts for {message_id} on {target} "
                "— leaving pending",
                exc,
                message_id,
            )
            return None
        if attempts is None:
            logger.warning(
                "message %s on %s is no longer in the group's pending list "
                "(acknowledged or dead-lettered by a peer, or trimmed from the stream) "
                "— nothing left to retry",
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
            self._broker_call_failed(
                "dead_letter",
                target,
                f"dead-letter failed for {mid} on {target} — message stays pending for retry",
                exc,
                mid,
                started_at=started_at,
            )
            return
        self._broker_call_worked("dead_letter", target)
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
