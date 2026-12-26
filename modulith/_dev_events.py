"""The event log of ``modulith dev``: one line per published event.

::

    event:    OrderCreated from orders → payments.charge 14 ms, inventory.reserve 2 ms
    event:      PaymentReceived from payments → orders.on_payment 1 ms
    event:    OrderCancelled from orders → nobody listens

A line is printed when the last listener is done, with the events published
meanwhile indented below it. A delivery from the outbox or a broker that fails
has none of its own: whoever delivers it logs the failure, with the attempt and
the next one. It names events, listeners and exception types,
never the content of an event or the text of an exception, which may hold
personal data or a password.

The runtime loads this plugin when ``modulith dev`` set ``MODULITH_DEV_EVENTS``
(to ``color`` when the log is read in a terminal), so nothing here runs otherwise.
"""

from __future__ import annotations

import asyncio
import os
import sys
import threading
import time
import traceback
from contextlib import suppress
from contextvars import ContextVar
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import typer

from ._claims import BROKER_ROUTE_LISTENER_PREFIX
from ._terminal import make_printable
from .builtin.observability import _detect_calling_module
from .markers import hookimpl
from .types import EventPublication, EventPublishReceipt

_SLOW_SECONDS = 0.5


@dataclass(eq=False)
class _Entry:
    """An event being published, or being delivered from the outbox or a broker."""

    event: Any
    origin: str
    parent: _Entry | None
    outcomes: list[str] = field(default_factory=list)
    below: list[str] = field(default_factory=list)  # lines of the events published meanwhile
    done: bool = False


@dataclass
class _Run:
    """One listener at work."""

    entry: _Entry
    is_delivery: bool  # the entry is this run's own, not a publish it belongs to
    attempt: int
    started: float


_current: ContextVar[_Entry | None] = ContextVar("_modulith_dev_event", default=None)
_run: ContextVar[_Run | None] = ContextVar("_modulith_dev_listener", default=None)
_lock = threading.Lock()


# The before hook runs last and the closing hooks first: a plugin that raises
# in one of them would otherwise leave an entry open, and every later event of
# that request waiting below it.
@hookimpl(trylast=True)
def modulith_before_event_published(event: Any) -> None:
    module = _detect_calling_module(event)
    _open(event, "" if module == "unknown" else f" from {_short(module)}")


@hookimpl(tryfirst=True)
def modulith_after_event_published(
    event: Any, publication: EventPublication | EventPublishReceipt
) -> None:
    entry = _publishing(event)
    if entry is None:
        return
    if isinstance(publication, EventPublishReceipt) and publication.records:
        names = ", ".join(_recipient(record) for record in publication.records)
        entry.outcomes.append(f"saved in the outbox for {names}")
    _close(entry)


@hookimpl(tryfirst=True)
def modulith_on_publish_error(event: Any, exception: BaseException) -> None:
    entry = _publishing(event)
    if entry is not None:
        entry.outcomes.append(_style(f"publish FAILED: {_describe(exception)}", "red"))
        _close(entry)


def sent(event: Any, target: str) -> None:
    """The runtime sent *event* to the broker *target*."""
    from .runtime import _runtime

    entry = _publishing(event)
    if entry is None:
        return
    scheme, _, destination = target.partition(":")
    name = f"{type(event).__module__}.{type(event).__qualname__}"
    text = f"sent to the {scheme} broker" if destination == name else f"sent to {target}"
    remote = _runtime._remote_event_types
    externalized = getattr(type(event), "__modulith_externalized__", False)
    if not (entry.outcomes or externalized or remote is None or name in remote):
        text = _style(f"{text}, but no module listens", "yellow")
    entry.outcomes.append(text)


@hookimpl(trylast=True)
def modulith_on_listener_dispatch(event: Any, publication: EventPublication) -> None:
    from .builtin import outbox

    entry = _publishing(event)
    is_delivery = entry is None
    if entry is None:
        saved = publication.id in outbox._inflight_ids
        entry = _open(event, " from the outbox" if saved else " from the broker")
    _run.set(_Run(entry, is_delivery, publication.attempt_count + 1, time.perf_counter()))


@hookimpl(tryfirst=True)
def modulith_on_listener_complete(listener_name: str, exception: BaseException | None) -> None:
    run = _run.get()
    if run is None:
        return
    took = time.perf_counter() - run.started
    text = f"{_short(listener_name)} {_duration(took)}"
    if exception is not None:
        if run.is_delivery and not run.entry.below:
            run.entry.done = True
            _current.set(run.entry.parent)
            return
        name, duration = _short(listener_name), _duration(took)
        text = _style(f"{name} FAILED after {duration}: {_describe(exception)}", "red")
    elif took >= _SLOW_SECONDS:
        text = _style(text, "yellow")
    if run.attempt > 1:
        text += f" (attempt {run.attempt})"
    run.entry.outcomes.append(text)
    if run.is_delivery:
        _close(run.entry)


def _open(event: Any, origin: str) -> _Entry:
    parent = _current.get()
    if parent is not None and parent.done:
        parent = None
    entry = _Entry(event, origin, parent)
    _current.set(entry)
    return entry


def _publishing(event: Any) -> _Entry | None:
    """The entry of *event*, or None for one that came from the outbox or a broker:
    that is a copy, whatever event its delivery was started from."""
    entry = _current.get()
    return entry if entry is not None and entry.event is event and not entry.done else None


def _close(entry: _Entry) -> None:
    outcomes = ", ".join(entry.outcomes) or _style("nobody listens", "yellow")
    name = _style(type(entry.event).__name__, bold=True)
    lines = [f"{name}{entry.origin} → {outcomes}", *(f"  {line}" for line in entry.below)]
    parent = entry.parent
    # A chain of events that never ends must not keep every one of them alive.
    entry.parent = None
    _current.set(parent)
    with _lock:
        entry.done = True
        if parent is not None and not parent.done:
            parent.below += lines
            return
    prefix = _style("event:", "cyan") + "    "
    with suppress(Exception):  # a log that cannot be written must not fail the publish
        make_printable(sys.stdout)
        typer.echo("\n".join(prefix + line for line in lines), color=_colored())


def _short(name: str) -> str:
    """*name* without the application package in front."""
    from .runtime import _runtime

    package = _runtime.config.package if _runtime.config is not None else None
    return name.removeprefix(f"{package}.")


def _recipient(record: EventPublication) -> str:
    listener = record.listener or ""
    target = listener.removeprefix(BROKER_ROUTE_LISTENER_PREFIX)
    if target != listener:
        return f"the {target.partition(':')[0]} broker"
    return _short(listener)


def _duration(seconds: float) -> str:
    if seconds >= 1:
        return f"{seconds:.1f} s"
    return f"{seconds * 1000:.0f} ms" if seconds >= 0.001 else "<1 ms"


def _describe(exception: BaseException) -> str:
    """The type of *exception* and the line of the application it came through last."""
    from .runtime import _runtime

    if isinstance(exception, asyncio.CancelledError):
        return "cancelled"
    package = _runtime.config.package if _runtime.config is not None else None
    where = ""
    for frame, line in traceback.walk_tb(exception.__traceback__):
        name = str(frame.f_globals.get("__name__", ""))
        if name == package or name.startswith(f"{package}."):
            where = f" at {_relative(frame.f_code.co_filename)}:{line}"
    return type(exception).__name__ + where


def _relative(filename: str) -> str:
    path = Path(filename)
    with suppress(ValueError, OSError):
        path = path.relative_to(Path.cwd())
    return path.as_posix()


def _colored() -> bool:
    return os.environ.get("MODULITH_DEV_EVENTS") == "color"


def _style(text: str, color: str | None = None, *, bold: bool | None = None) -> str:
    return typer.style(text, fg=color, bold=bold) if _colored() else text
