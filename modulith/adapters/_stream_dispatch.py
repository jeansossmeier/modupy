"""The polling brokers' concurrent dispatch, driven by the Redis Streams consumer."""

from __future__ import annotations

import asyncio
import logging
import time
from typing import TYPE_CHECKING, Any, cast

from .._consumer import StreamEntry, _event_type_label
from .._shutdown import cancel_and_wait
from ._consumer_protocol import RECLAIMED_MID_DISPATCH
from ._delivery_dispatch import DeliveryDispatch, _Admission, _DispatchGate

if TYPE_CHECKING:
    from .._consumer import BrokerConsumer

# Claims are renewed every third of this, so it must not reach zero.
_MIN_LEASE_S = 0.05


class StreamDispatch(DeliveryDispatch):
    """Runs a ``BrokerConsumer``'s stream entries as the polling consumers run rows.

    ``DeliveryDispatch`` bounds the listeners, runs a suspect alone, renews
    claims for a bounded time and says which listeners are stuck. A row stands
    for one ``StreamEntry``. The consumer claims and completes entries and
    reports its own broker failures, so this class is also the ``_broker`` that
    the shared code asks to renew claims.
    """

    def __init__(
        self,
        consumer: BrokerConsumer,
        *,
        consumer_name: str,
        group: str,
        concurrency: int,
        max_attempts: int,
        reclaim_min_idle_ms: int,
        logger: logging.Logger,
    ) -> None:
        self._consumer = consumer
        self._bus = consumer._bus
        self._broker = cast(Any, self)
        self._consumer_name = consumer_name
        self._group = group
        self._dispatch_concurrency = concurrency
        self._max_attempts = max_attempts
        self._reclaim_stale_seconds = max(reclaim_min_idle_ms / 1000, _MIN_LEASE_S)
        self._logger = logger
        self._outages = consumer._outages
        self._gate = _DispatchGate(concurrency, self._renew_deadline_s(), self._log_hold)
        self._batches = set()
        self._rows: dict[str, dict[str, Any]] = {}
        # Entries whose listener was cancelled past the renew deadline.
        self.hung: set[tuple[str, str]] = set()

    def start(self, entries: list[StreamEntry]) -> asyncio.Task[None] | None:
        """Queue ``entries`` for their listeners, in order, without waiting for them."""
        rows = [
            {
                "id": f"{entry.message_id}@{entry.target}",
                "target": entry.target,
                "last_error": RECLAIMED_MID_DISPATCH if entry.suspect else None,
                "attempts": entry.deliveries,
                "entry": entry,
            }
            for entry in entries
        ]
        self._rows.update((cast(str, row["id"]), row) for row in rows)
        batch = self._start_batch(rows)
        if batch is not None:
            batch.add_done_callback(lambda _: self._forget(rows))
        return batch

    def _forget(self, rows: list[dict[str, Any]]) -> None:
        for row in rows:
            if self._rows.get(row["id"]) is row:
                del self._rows[row["id"]]

    def is_running(self, target: str, message_id: str) -> bool:
        """Whether this consumer has the entry queued or its listener still running."""
        return f"{message_id}@{target}" in self._rows

    async def wait_for_room(self) -> None:
        """Return once an entry started now would reach its listener at once."""
        while not self._gate.has_room():
            await self._gate.changed(self._gate.room_wait_s())

    def stuck_detail(self) -> str | None:
        return self._stuck_dispatch_detail()

    async def finish(self, grace_s: float) -> None:
        """Let running listeners end for ``grace_s``, then cancel those that did not."""
        try:
            if self._batches and grace_s > 0:
                await asyncio.wait(set(self._batches), timeout=grace_s)
        finally:
            batches = set(self._batches)
            for batch in batches:
                batch.cancel()
            await asyncio.gather(*batches, return_exceptions=True)

    async def renew_claims(
        self, row_ids: list[str], *, consumer_name: str, start_dispatch: bool = False
    ) -> int:
        rows = [self._rows[row_id] for row_id in row_ids]
        if not start_dispatch:
            return await self._consumer._keep_claims([row["entry"] for row in rows])
        entry = cast(StreamEntry, rows[0]["entry"])
        started = await self._consumer._start_entry(entry)
        if entry.fields is not None:
            rows[0]["event_type"] = _event_type_label(entry.fields)
        return int(started)

    async def _dispatch_guarded(
        self, admission: _Admission, in_flight: dict[str, _Admission]
    ) -> None:
        try:
            await super()._dispatch_guarded(admission, in_flight)
        except asyncio.CancelledError:
            started_at = admission.started_at
            if started_at is not None and (
                time.monotonic() - started_at >= self._renew_deadline_s()
            ):
                entry = cast(StreamEntry, admission.row["entry"])
                self.hung.add((entry.target, entry.message_id))
            raise
        finally:
            self._forget([admission.row])

    async def _dispatch_one(self, row: dict[str, Any]) -> None:
        entry = cast(StreamEntry, row["entry"])
        await self._consumer._dispatch_one(entry.target, entry.message_id, entry.fields or {})

    def _should_stop(self) -> bool:
        return self._consumer._stopping

    async def _cancel(self, task: asyncio.Task[None] | None, label: str) -> None:
        if task is not None:
            await cancel_and_wait(
                task,
                timeout_s=self._consumer._stop_timeout_s,
                logger=self._logger,
                what=f"consumer {self._consumer_name!r} {label} task",
            )

    def _mark_broker_failure(
        self, operation: str, target: str, exc: Exception, started_at: float | None = None
    ) -> None:
        self._consumer._mark_broker_failure(operation, target, exc, started_at=started_at)

    def _mark_broker_recovered(self, operation: str, target: str) -> None:
        self._consumer._mark_broker_recovered(operation, target)
