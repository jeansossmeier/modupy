"""Internal contract shared by durable polling consumers."""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass
from typing import Any, Protocol

from .._error_text import error_text, is_store_error

# The last_error a claim records on a delivery it charged because the claim
# that last ran it lapsed mid-dispatch: the consumer died or wedged in the
# listener. The consumer runs a delivery claimed with it alone (see
# _delivery_dispatch._DispatchGate), so a repeat crash charges only that one.
RECLAIMED_MID_DISPATCH = "reclaimed without completing (consumer crashed or wedged mid-dispatch)"


def log_dead_letter(
    logger: logging.Logger,
    *,
    row_id: str,
    event_type: str,
    target: str,
    group: str,
    attempts: int,
    reason: str,
) -> None:
    """Report a dead-lettered delivery in the one wording every broker logs."""
    logger.error(
        "delivery %s of %s on %s for group %s dead-lettered after %d attempt(s): %s",
        row_id,
        event_type,
        target,
        group,
        attempts,
        reason,
    )


def log_charged_reclaim(
    logger: logging.Logger,
    *,
    group: str,
    row_id: str,
    event_type: str,
    target: str,
    attempts: int,
    retry_in_s: float | None,
) -> None:
    """Report a claim's charge for a delivery whose listener had started.

    ``retry_in_s`` is None when the charge dead-lettered the delivery.
    """
    if retry_in_s is None:
        log_dead_letter(
            logger,
            row_id=row_id,
            event_type=event_type,
            target=target,
            group=group,
            attempts=attempts,
            reason=RECLAIMED_MID_DISPATCH,
        )
        return
    logger.warning(
        "delivery %s of %s on %s for group %s %s; recorded as attempt %d and "
        "redelivered alone in %.3gs",
        row_id,
        event_type,
        target,
        group,
        RECLAIMED_MID_DISPATCH,
        attempts,
        retry_in_s,
    )


# How often an operation that keeps failing is logged again.
_OUTAGE_REPEAT_S = 60.0


@dataclass
class _Outage:
    started_at: float
    logged_at: float
    failures: int


class OutageLog:
    """Logs an outage of the broker store once in full, then as short lines.

    The first failure is an ERROR with its traceback. Every call fails alike
    while the store is down, so each other ``(operation, target)`` that starts to
    fail gets one line. While one keeps failing, a line every
    ``_OUTAGE_REPEAT_S`` counts its failures, and one line says when it works
    again. An exception that no store raised is a bug: the first of each type and
    operation keeps its own traceback.
    """

    def __init__(self, logger: logging.Logger) -> None:
        self._logger = logger
        self._outages: dict[tuple[str, str], _Outage] = {}
        self._traced: set[object] = set()

    def failed(self, operation: str, target: str, message: str, exc: BaseException) -> None:
        now = time.monotonic()
        outage = self._outages.setdefault((operation, target), _Outage(now, now, 0))
        outage.failures += 1
        cause = "store" if is_store_error(exc) else (operation, type(exc))
        if cause not in self._traced:
            self._traced.add(cause)
            outage.logged_at = now
            self._logger.error("%s", message, exc_info=exc)
        elif outage.failures == 1 or now - outage.logged_at >= _OUTAGE_REPEAT_S:
            outage.logged_at = now
            self._logger.warning(
                "%s: %s (failed %dx in %.0fs)",
                message,
                error_text(exc).splitlines()[0],
                outage.failures,
                now - outage.started_at,
            )

    def recovered(self, operation: str, target: str) -> None:
        outage = self._outages.pop((operation, target), None)
        if outage is not None:
            self._traced.clear()
            self._logger.warning(
                "%s for %s works again after %.0fs (failed %dx)",
                operation,
                target,
                time.monotonic() - outage.started_at,
                outage.failures,
            )

    def clear(self) -> None:
        self._outages.clear()
        self._traced.clear()


class PollingBroker(Protocol):
    """Store operations required by the common polling lifecycle.

    Row IDs are opaque strings. An adapter may encode ownership generations in
    them, so consumers must pass IDs through unchanged.
    """

    async def subscribe(self, targets: list[str], group: str) -> None: ...

    async def stale_targets(
        self, group: str, targets: list[str] | tuple[str, ...]
    ) -> dict[str, int]: ...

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
        """Claim due rows and stale claims, except the stale claims in ``exclude_ids``:
        rows whose listener the caller is still running past their renew deadline.
        """
        ...

    async def renew_claims(
        self,
        row_ids: list[str],
        *,
        consumer_name: str,
        start_dispatch: bool = False,
    ) -> int:
        """Extend owned claims; ``start_dispatch`` also marks dispatch started.

        A stale reclaim charges an attempt only to rows marked started, so
        rows claimed but never handed to a listener keep their retry budget.
        """
        ...

    async def ack(self, row_id: str, *, consumer_name: str) -> None: ...

    async def fail(
        self,
        row_id: str,
        error: str,
        *,
        consumer_name: str,
        max_attempts: int,
    ) -> bool:
        """Retry or dead-letter a row this consumer still owns; False when it no longer does."""
        ...

    async def dead_letter(
        self,
        row_id: str,
        error: str,
        *,
        consumer_name: str,
    ) -> None: ...

    async def prune(
        self,
        *,
        retention_age_seconds: float | None,
        retention_count: int | None,
    ) -> int: ...
