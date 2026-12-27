"""What the ``modulith outbox`` commands do and print; ``cli.py`` holds their options.

A list shows each publication as one line, or with ``--json`` as one object.
"""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

import typer

from ._claims import BROKER_ROUTE_LISTENER_PREFIX
from ._error_text import error_text, is_store_error
from .builtin import outbox
from .types import EventPublication

# How many kinds of dead letters a filter that matches none names.
_MAX_NAMED = 10
_CONTROL_CHARACTERS = re.compile("[\x00-\x1f\x7f-\x9f\u2028\u2029]")


def one_line(text: object) -> str:
    """``text`` on one line: a line break, or another control character, as its escape."""
    return _CONTROL_CHARACTERS.sub(
        lambda match: match[0].encode("unicode_escape").decode("ascii"), str(text)
    )


def outbox_failure(store: object, exc: BaseException) -> str | None:
    """What stops a command from using the outbox database, in one line; None when
    ``exc`` is about something else and its traceback is the useful part."""
    advise = getattr(store, "missing_schema_advice", None)
    advice: str | None = advise(exc) if advise is not None else None
    if advice is not None:
        return advice
    if not is_store_error(exc):
        return None
    return f"cannot use the outbox database {store_location(store)}: {one_line_error(exc)}"


def one_line_error(exc: BaseException) -> str:
    """The first line of ``error_text``, without the driver class SQLAlchemy puts before
    the driver's own message."""
    return one_line(re.sub(r"(?<=: )\([\w.]+\) ", "", error_text(exc).splitlines()[0], count=1))


def store_location(store: object) -> str:
    """The database behind the outbox store, or the class of a store that names none."""
    return str(getattr(store, "store_location", None) or f"behind {type(store).__name__}")


def publication_line(publication: EventPublication) -> str:
    """The fields every list shows, on one line."""
    return one_line(
        f"  {publication.id}  {publication.event_type}  listener={publication.listener}  "
        f"attempts={publication.attempt_count}  last_error={publication.last_error}"
    )


def failing_line(publication: EventPublication) -> str:
    """``publication_line``, and when the retry loop next considers the row due."""
    due = outbox.next_retry_at(publication)
    when = due.isoformat(timespec="seconds") if due else "now"
    return f"{publication_line(publication)}  next_retry_at={when}"


STATES = ("delivered", "pending", "failing", "dead-lettered")


def publication_state(publication: EventPublication) -> str:
    """One of ``STATES``; a pending publication has not been tried yet."""
    if publication.completed_at is not None:
        return "delivered"
    if outbox._is_dead_lettered(publication):
        return "dead-lettered"
    return "failing" if publication.attempt_count else "pending"


def log_lines(publications: list[EventPublication], *, payload: bool) -> list[str]:
    """What happened to each publication, one line each in aligned columns, and
    after them how many there are of each state."""
    rows = [
        (*_when(pub), str(pub.event_type).rpartition(".")[2], _receiver(pub), _history(pub))
        for pub in publications
    ]
    widths = [max(map(len, column)) for column in zip(*rows, strict=True)]
    # The last column is as wide as its longest error; nothing is aligned after it.
    lines = ["  ".join([*map(str.ljust, row[:-1], widths), row[-1]]) for row in rows]
    if payload:
        lines = [
            f"{line}  payload={_payload_text(pub)}"
            for line, pub in zip(lines, publications, strict=True)
        ]
    states = Counter(map(publication_state, publications))
    counts = ", ".join(f"{states[state]} {state}" for state in STATES if states[state])
    lines.append(f"{len(publications)} publication(s): {counts}")
    if set(states) != {"delivered"}:
        lines.append("`modulith outbox retry <id>` delivers one again")
    return [one_line(line) for line in lines]


def _when(publication: EventPublication) -> tuple[str, str]:
    """When it was published, and how long ago that is."""
    published = publication.published_at
    if published is None:
        return "", ""
    seconds = max(0, int((datetime.now(UTC) - published).total_seconds()))
    age = f"{seconds}s"
    for unit, length in (("m", 60), ("h", 3600), ("d", 86400)):
        if seconds >= length:
            age = f"{seconds // length}{unit}"
    return published.isoformat(timespec="seconds"), f"{age} ago"


def _receiver(publication: EventPublication) -> str:
    """The listener, or the broker target of a row that is only sent on."""
    listener = str(publication.listener)
    if not listener.startswith(BROKER_ROUTE_LISTENER_PREFIX):
        return listener
    return f"broker {listener.removeprefix(BROKER_ROUTE_LISTENER_PREFIX)}"


def _history(publication: EventPublication) -> str:
    state, attempts = publication_state(publication), publication.attempt_count
    if state == "pending":
        return f"pending  id={publication.id}"
    if state != "delivered":
        error = publication.last_error
        return f"{state}  attempts={attempts}  id={publication.id}  last_error={error}"
    sent = str(publication.listener).startswith(BROKER_ROUTE_LISTENER_PREFIX)
    text = "sent" if sent else "delivered"
    if publication.completed_at and publication.published_at:
        took = (publication.completed_at - publication.published_at).total_seconds()
        text += f" in {max(0.0, took):.3f}s"
    return f"{text} after {attempts} failed attempt(s)" if attempts else text


def _payload_text(publication: EventPublication) -> str:
    return publication.payload.decode("utf-8", "replace")


def log_record(publication: EventPublication, *, payload: bool) -> dict[str, Any]:
    """``publication_record``, and with ``payload`` the stored event as text."""
    record = publication_record(publication)
    return {**record, "payload": _payload_text(publication)} if payload else record


def publication_record(publication: EventPublication) -> dict[str, Any]:
    """The JSON object ``--json`` prints for a publication; timestamps are ISO 8601."""
    state = publication_state(publication)
    due = outbox.next_retry_at(publication) if state == "failing" else None
    return {
        "id": str(publication.id),
        "event_type": publication.event_type,
        "listener": publication.listener,
        "state": state,
        "attempt_count": publication.attempt_count,
        "last_error": publication.last_error,
        "published_at": _iso(publication.published_at),
        "last_attempt_at": _iso(publication.last_attempt_at),
        "next_retry_at": _iso(due),
        "completed_at": _iso(publication.completed_at),
    }


def _iso(moment: datetime | None) -> str | None:
    return moment.isoformat() if moment is not None else None


def named(
    publications: list[EventPublication], *, event: str | None, listener: str | None
) -> list[EventPublication]:
    """The dead letters of ``event`` and for ``listener``, each a full dotted name or
    whole parts of one: ``OrderPlaced``, ``payments``, ``payments.charge``.

    When there are none, one line on stderr names those there are, so that a
    misspelled name does not read as "nothing left to do".
    """
    kept = [
        publication
        for publication in publications
        if _has_parts(publication.event_type, event) and _has_parts(publication.listener, listener)
    ]
    filters = [("--event", event), ("--listener", listener)]
    asked = " ".join(f"{option} {value}" for option, value in filters if value is not None)
    if asked and not kept:
        found = Counter(f"{p.event_type} for {p.listener}" for p in publications).most_common()
        there = ", ".join(f"{name} ({count})" for name, count in found[:_MAX_NAMED])
        if len(found) > _MAX_NAMED:
            there += f" and {len(found) - _MAX_NAMED} more"
        typer.echo(
            one_line(
                f"nothing matches {asked}. "
                + (f"Dead-lettered: {there}" if there else "No publication is dead-lettered")
            ),
            err=True,
        )
    return kept


def _has_parts(name: str | None, parts: str | None) -> bool:
    return parts is None or f".{parts}.".replace(":", ".") in f".{name}.".replace(":", ".")


OUTCOMES: dict[outbox.ForceRetryOutcome, str] = {
    "retried": "delivered",
    "failed": "failed",
    "held": "not_attempted",
    "not_found": "not_attempted",
}


async def retry_dead_letters(
    *, event: str | None, listener: str | None, echo: Callable[[str], None]
) -> list[tuple[EventPublication, str]]:
    """Resubmit the dead letters ``named`` keeps, passing ``echo`` one line per
    row as its delivery ends, and return each with its outcome (``OUTCOMES``)."""
    dead = named(await outbox.list_dead_lettered(), event=event, listener=listener)
    results = []
    async for publication, outcome in outbox._retry_dead_lettered(dead):
        results.append((publication, OUTCOMES[outcome]))
        echo(
            one_line(
                f"  {publication.id}  {publication.event_type}  "
                f"listener={publication.listener}  {outcome_text(publication, outcome)}"
            )
        )
    await _finish_dispatches()
    return results


async def retry_one(
    publication_id: UUID,
) -> tuple[EventPublication | None, outbox.ForceRetryOutcome]:
    """Retry one publication; the first item is None when there is none to retry."""
    result = await outbox._force_retry(publication_id)
    await _finish_dispatches()
    return result


async def _finish_dispatches() -> None:
    """Wait for the after-commit dispatches the retried listeners scheduled:
    they run on this loop, which ends with the command."""
    waiter = getattr(outbox._store, "wait_for_dispatch", None)
    if waiter is not None:
        await waiter()


def outcome_text(publication: EventPublication, outcome: outbox.ForceRetryOutcome) -> str:
    """What a retry did to the publication, for a person."""
    if outcome == "retried":
        return "delivered"
    if outcome == "held":
        return "not attempted: another process holds it and delivers it"
    if outcome == "not_found":
        return "not attempted: another process has already retried it"
    return f"failed again: {publication.last_error or 'the log above says why'}"
