"""Internal contract shared by durable polling consumers."""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from typing import Any, Protocol

from .._error_text import error_text, is_store_error
from ..event_bus import attempt_note, listener_exc_info, log_listener_failure, wait_text

# The last_error a claim records on a delivery it charged because the claim
# that last ran it lapsed mid-dispatch: the consumer died or wedged in the
# listener. The consumer runs a delivery claimed with it alone (see
# _delivery_dispatch._DispatchGate), so a repeat crash charges only that one.
RECLAIMED_MID_DISPATCH = "reclaimed without completing (consumer crashed or wedged mid-dispatch)"


class ClaimBatch(list[dict[str, Any]]):
    """Claimed rows, with progress on stale dispatches withheld from the list."""

    charged: int = 0


class RenewalCount(int):
    """Owned rows renewed, with a local clock reading just before the store stamp.

    The consumer can bound the age of the lease without counting time waiting
    for a connection or a write lock, or comparing clocks across hosts.
    """

    stamped_at: float

    def __new__(cls, count: int, stamped_at: float) -> RenewalCount:
        result = super().__new__(cls, count)
        result.stamped_at = stamped_at
        return result

    @property
    def age_s(self) -> float:
        return time.monotonic() - self.stamped_at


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
        "delivery %s of %s on %s for group %s dead-lettered after %d attempt(s): %s. "
        "Fix the cause, then run `modulith broker dead-letter --retry-all`.",
        row_id,
        event_type,
        target,
        group,
        attempts,
        reason,
    )


def log_failed_attempt(
    logger: logging.Logger,
    *,
    event: Any,
    failures: list[tuple[Callable[..., Any], BaseException]],
    error: BaseException,
    row_id: str,
    attempt: int | None,
    max_attempts: int,
    retry_in_s: float | None,
) -> None:
    """Report a failed delivery attempt in the one wording every broker logs: a line
    for each failed listener, with the traceback on the first attempt only, since a
    retry fails at the same place.

    ``failures`` is empty when no listener was at fault, such as a failing hook.
    ``attempt`` is None when the broker could not say which one it was.
    """
    next_try = None if retry_in_s is None else f"next try in {wait_text(retry_in_s)}"
    note = attempt_note(attempt, max_attempts, next_try) if attempt else "attempt unknown"
    first = attempt is None or attempt == 1
    for handler, exc in failures:
        log_listener_failure(logger, handler, event, exc, attempt=note, traceback=first)
    if not failures:
        logger.warning(
            "dispatch failed for %s (%s) -- %s",
            row_id,
            note,
            error_text(error),
            exc_info=listener_exc_info(error) if first else None,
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


# How often an outage that goes on is logged again.
_OUTAGE_REPEAT_S = 60.0
# The operations a consumer repeats until they work, so that they show when the broker is back.
_POLL_OPERATIONS = frozenset({"read", "reclaim", "claim"})


class OutageLog:
    """Logs a broker outage once in full, then as short lines.

    Every call fails alike while the broker is down, so the first failure is an
    ERROR with its traceback. Until the broker works again, a call that starts
    to fail for another reason gets one line, and a line every
    ``_OUTAGE_REPEAT_S`` counts the failures. One line says that it is over. An
    exception that no store raised is a bug: the first of each type and
    operation keeps its own traceback.
    """

    def __init__(self, logger: logging.Logger) -> None:
        self._logger = logger
        # (operation, target) -> its error and when it last failed.
        self._failing: dict[tuple[str, str], tuple[str, float]] = {}
        self._traced: set[object] = set()
        self._started_at = self._logged_at = 0.0
        self._failures = 0

    def failed(self, operation: str, target: str, message: str, exc: BaseException) -> None:
        now = time.monotonic()
        self._drop_quiet(now)
        if not self._failing:
            self._started_at, self._failures = now, 0
            self._traced.clear()
        error = error_text(exc).splitlines()[0]
        key = (operation, target)
        new = key not in self._failing and all(
            error != known for known, _ in self._failing.values()
        )
        self._failing[key] = (error, now)
        self._failures += 1
        cause = "store" if is_store_error(exc) else (operation, type(exc))
        if cause not in self._traced:
            self._traced.add(cause)
            self._logger.error("%s", message, exc_info=exc)
        elif new:
            self._logger.warning("%s: %s", message, error)
        elif now - self._logged_at >= _OUTAGE_REPEAT_S:
            self._logger.warning(
                "%s: %s (%d calls failed in the last %.0fs)",
                message,
                error,
                self._failures,
                now - self._started_at,
            )
        else:
            return
        self._logged_at = now

    def recovered(self, operation: str, target: str) -> None:
        now = time.monotonic()
        self._drop_quiet(now)
        if self._failing.pop((operation, target), None) is None:
            return
        if operation in _POLL_OPERATIONS and not any(
            failing in _POLL_OPERATIONS for failing, _ in self._failing
        ):
            # A completion that failed is not tried again under its key: its
            # message is redelivered, so its key would never recover.
            self._failing.clear()
        if not self._failing:
            self._logger.warning(
                "the broker answers again after %.0fs (%d calls failed)",
                now - self._started_at,
                self._failures,
            )

    def _drop_quiet(self, now: float) -> None:
        """Forget completions that have not failed again for a while."""
        for key, (_, failed_at) in list(self._failing.items()):
            if key[0] not in _POLL_OPERATIONS and now - failed_at > 2 * _OUTAGE_REPEAT_S:
                del self._failing[key]

    def clear(self) -> None:
        self._failing.clear()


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
        """Claim due rows and stale claims, never a row in ``exclude_ids``.

        Those are rows whose listener the caller is still running: past its
        renew deadline the claim lapses, and a peer's charged reclaim may then
        put the row back to pending. Either way it is not claimed.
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
        """Retry or dead-letter a row this consumer still owns; False when it no longer does.

        A dead letter it writes is logged at ERROR once committed."""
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
