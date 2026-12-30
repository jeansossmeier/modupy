"""Built-in OpenTelemetry auto-instrumentation.

When OTel is installed and a tracer provider is configured, this plugin
automatically creates spans for:
  - Every cross-module event publication (parent span)
  - Every listener dispatch (child span linked to the publication)

When OTel is NOT installed, the plugin loads but does nothing. No
errors, no warnings — true silent no-op. This matters because most
apps ship with OTel as a soft dependency (configured per environment).
Even when OTel *is* installed but no provider is configured, the proxy
tracer hands back non-recording spans, so the cost is negligible.

Distributed via the `modupy[otel]` extra. The plugin auto-detects
OTel availability at import time via a try/except block.

Spans emitted:

  modulith.event.publish
    attributes:
      event.type           — fully-qualified class name
      event.module         — source module (where publish was called from)
      modulith.duration_ms — wall-clock from before → after publish
    duration: from before_event_published hook to after_event_published

  modulith.event.dispatch
    attributes:
      event.type
      listener.name        — the outbox's stored listener id (module.qualname,
                             ``owner:`` prefix for bound methods/instances)
      publication.id
    parent: the modulith.event.publish span (for outbox deliveries, the one
            named by the row's stored trace context)
    duration: just the listener invocation (dispatch → complete)
    status: ERROR (with recorded exception) when the listener raises

The publish hooks normally bracket the publish span. ``Runtime.publish``
also scopes it to one call so a pluggy wrapper that vetoes a publish or skips
its closing hook cannot leave a span behind. ``modulith_on_listener_dispatch``
and ``modulith_on_listener_complete`` bracket each dispatch span.

Durable (outbox) path: when an outbox store is configured *and* a transaction
session is bound, ``Runtime.publish`` persists the event and returns before any
in-memory dispatch. ``modulith_after_event_published`` fires on this path too —
right after the event is persisted, which is the hookspec's documented trigger
— so the publish span is started unconditionally and, on the durable path,
brackets the persistence step. Listener dispatch happens after the business
transaction commits, in a different context, and a retry runs in the outbox's
own task. Each outbox row therefore stores the W3C trace context of the publish
span that created it (``EventPublication.trace_context``), and the dispatch span
of every delivery, after commit or on retry, is parented to that span.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections.abc import Iterator
from contextvars import ContextVar, Token
from dataclasses import dataclass
from types import FrameType
from typing import Any

from modulith import EventPublication, __version__, hookimpl
from modulith._error_text import exception_text
from modulith.types import EventPublishReceipt

logger = logging.getLogger("modulith.observability")


# ---------------------------------------------------------------------------
# Soft OTel import
# ---------------------------------------------------------------------------

try:
    from opentelemetry import context as otel_context
    from opentelemetry import trace
    from opentelemetry.trace import Status, StatusCode
    from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

    _OTEL_AVAILABLE = True
    _propagator: Any = TraceContextTextMapPropagator()
    # The instrumenting-library version is the package's own version — read it
    # from ``modulith.__version__`` rather than restating the literal here, so
    # a release bump cannot leave the tracer metadata behind. Passed
    # positionally: OTel >= 1.43 removed the ``version=`` keyword.
    _tracer: Any = trace.get_tracer("modulith", __version__)
except ImportError:
    _OTEL_AVAILABLE = False
    _tracer = None
    _propagator = None


# ---------------------------------------------------------------------------
# Per-publication / per-dispatch span context
# ---------------------------------------------------------------------------

# A nested publish inherits the outer listener's context. A forced outbox
# retry can even run in the same task. Each dispatch owns only its own span.
_publish_span: ContextVar[Any] = ContextVar("_modulith_publish_span", default=None)
_publish_start: ContextVar[float] = ContextVar("_modulith_publish_start", default=0.0)
_dispatch_span: ContextVar[Any] = ContextVar("_modulith_dispatch_span", default=None)
_from_publish: ContextVar[bool] = ContextVar("_modulith_dispatch_from_publish", default=True)
# Token of the OTel context that makes the dispatch span current while the
# listener runs, so a span the listener starts is a child of it.
_dispatch_token: ContextVar[Token[Any] | None] = ContextVar(
    "_modulith_dispatch_token", default=None
)
# The event a publish_sync() is publishing, and the module that called it: the
# hooks then run on another thread, where the caller is not on the stack.
_sync_caller: ContextVar[tuple[Any, str] | None] = ContextVar("_modulith_sync_caller", default=None)


@contextlib.contextmanager
def _publish_scope() -> Iterator[None]:
    """Isolate a nested publish even when its opening or closing hook is skipped."""
    span = _publish_span.set(None)
    start = _publish_start.set(0.0)
    try:
        yield
    finally:
        # A listener error is re-raised *after* the successful publish hook.
        # Vetoes and publish errors already ended their spans with the error.
        try:
            _end_publish_span()
        finally:
            _publish_start.reset(start)
            _publish_span.reset(span)


@dataclass
class _ListenerOutcome:
    exception: BaseException | None = None


@contextlib.contextmanager
def _dispatch_scope(*, from_publish: bool) -> Iterator[_ListenerOutcome]:
    """Keep skipped dispatch or completion hooks from touching the caller's span."""
    outcome = _ListenerOutcome()
    span = _dispatch_span.set(None)
    token = _dispatch_token.set(None)
    source = _from_publish.set(from_publish)
    try:
        yield outcome
    finally:
        try:
            _end_dispatch_span(outcome.exception)
        except (Exception, asyncio.CancelledError):
            logger.warning("could not end the dispatch span", exc_info=True)
        finally:
            # The exception's traceback reaches the dispatch frame, which
            # holds this outcome and the event until we break the cycle.
            outcome.exception = None
            _from_publish.reset(source)
            _dispatch_token.reset(token)
            _dispatch_span.reset(span)


# ---------------------------------------------------------------------------
# Hook implementations
# ---------------------------------------------------------------------------


@hookimpl
def modulith_before_event_published(event: Any) -> None:
    """Start the publication span (both in-memory and durable paths).

    The after hook normally ends the span in this context after in-memory
    dispatch or, on the durable path, once the outbox has saved the event.
    """
    if not _OTEL_AVAILABLE:
        return
    try:
        span = _tracer.start_span(
            "modulith.event.publish",
            attributes={
                "event.type": _event_type(event),
                "event.module": _detect_calling_module(event),
            },
        )
    except (Exception, asyncio.CancelledError):
        logger.warning("could not start the publish span", exc_info=True)
        return
    _publish_span.set(span)
    _publish_start.set(time.monotonic())


@hookimpl
def modulith_after_event_published(
    event: Any, publication: EventPublication | EventPublishReceipt
) -> None:
    """End the publication span, recording its wall-clock duration.

    ``publication`` may be an ``EventPublication`` (in-memory path) or an
    ``EventPublishReceipt`` (durable path) — this hookimpl never reads
    either's fields; it only ends the span held in the ContextVar.

    A failing span processor must not fail a publish whose delivery already
    happened, so an exception from the OTel calls is logged and dropped.
    """
    _end_publish_span()


@hookimpl
def modulith_on_publish_error(event: Any, exception: BaseException) -> None:
    """End the publish span for a publish that FAILED between the hooks.

    ``modulith_after_event_published`` is contractually scoped to successful
    persistence/dispatch, so when ``Runtime.publish`` fails between the
    paired hooks (outbox persist/serialize/broker-route raised) no hook
    fires and the span started in
    ``modulith_before_event_published`` would leak: never ended (so never
    exported — tracing would go blind exactly during the outages the outbox
    exists for) and left stale in the ContextVar, mis-parenting the next
    dispatch span in the same context. This observe-only hook is the runtime's
    paired signal for that failure; records the exception, sets ERROR status,
    ends the span, and resets the ContextVar. No-op when OTel is absent or no
    span is active (e.g. this plugin is disabled).
    """
    _end_publish_span(exception)


def _end_publish_span(exception: BaseException | None = None) -> None:
    """Claim the span before calling the SDK so cleanup can safely run twice."""
    span = _publish_span.get()
    if span is None:
        return
    _publish_span.set(None)
    try:
        try:
            duration_ms = (time.monotonic() - _publish_start.get()) * 1000
            span.set_attribute("modulith.duration_ms", duration_ms)
            if exception is not None:
                _mark_error(span, exception)
        finally:
            span.end()
    except (Exception, asyncio.CancelledError):
        logger.warning("could not end the publish span", exc_info=True)


@hookimpl
def modulith_on_listener_dispatch(
    event: Any,
    listener_name: str,
    publication: EventPublication,
) -> None:
    """Start a span for one listener invocation, parented to the publish span.

    Only a direct publish can use the live publish span. A broker or outbox
    delivery without a usable carrier starts a new trace, even when a listener
    triggered the delivery in its own context. The span is made current
    until ``modulith_on_listener_complete``, so a span the listener starts is
    its child.
    """
    if not _OTEL_AVAILABLE:
        return
    if not _from_publish.get() or publication.trace_context is not None:
        context = _extract_context(publication.trace_context)
    else:
        parent = _publish_span.get()
        context = trace.set_span_in_context(parent) if parent is not None else None
    span = _tracer.start_span(
        "modulith.event.dispatch",
        context=context,
        attributes={
            "event.type": _event_type(event),
            "listener.name": listener_name,
            "publication.id": str(publication.id),
        },
    )
    _dispatch_span.set(span)
    _dispatch_token.set(otel_context.attach(trace.set_span_in_context(span)))


@hookimpl
def modulith_on_listener_complete(
    event: Any,
    listener_name: str,
    publication: EventPublication,
    exception: BaseException | None,
) -> None:
    """End the listener-dispatch span; mark it errored if the listener raised.

    Detaches the context ``modulith_on_listener_dispatch`` attached, whether
    the listener returned or raised.
    """
    _end_dispatch_span(exception)


def _end_dispatch_span(exception: BaseException | None) -> None:
    """Claim the span once, whether the completion hook or its fallback runs first."""
    span = _dispatch_span.get()
    if span is None:
        return
    _dispatch_span.set(None)
    token = _dispatch_token.get()
    _dispatch_token.set(None)
    try:
        if token is not None:
            otel_context.detach(token)
        if exception is not None:
            _mark_error(span, exception)
    finally:
        span.end()


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _mark_error(span: Any, exception: BaseException) -> None:
    """Record *exception* on *span* and set its ERROR status.

    OTel's ``record_exception`` formats the exception's text; one whose
    ``__str__`` raises must still leave a span the caller can end, and must not
    replace the error the listener or publish raised.
    """
    with contextlib.suppress(Exception):  # the status below still names it
        span.record_exception(exception)
    span.set_status(Status(StatusCode.ERROR, exception_text(exception)))


def _publish_trace_context() -> dict[str, str] | None:
    """W3C trace context of the active publish span, for an outbox row to store.

    None when OTel is missing, no publish span is active (the observability
    plugin disabled never starts one) or the span has no valid span context,
    as when no SDK tracer provider is installed. A sampled-out span still
    yields a carrier, so its sampling decision travels with the row.
    """
    span = _publish_span.get()
    if not _OTEL_AVAILABLE or span is None:
        return None
    carrier: dict[str, str] = {}
    _propagator.inject(carrier, trace.set_span_in_context(span))
    return carrier or None


def trace_headers(carrier: Any) -> dict[str, str]:
    """Broker message headers that carry a W3C trace context; empty without one.

    ``tracestate`` is sent only when non-empty. Anything but a mapping of
    strings (a forged outbox row's stored carrier) yields no headers rather
    than failing the send.
    """
    if not isinstance(carrier, dict):
        return {}
    return {
        name: value
        for name in ("traceparent", "tracestate")
        if isinstance(value := carrier.get(name), str) and value
    }


def _extract_context(carrier: Any) -> Any:
    """A remote parent or an explicit root. None would inherit the current span."""
    root = otel_context.Context()
    if carrier is None:
        return root
    try:
        return _propagator.extract(carrier, context=root)
    except Exception:
        logger.debug("unusable stored trace context", exc_info=True)
        return root


def _event_type(event: Any) -> str:
    return f"{type(event).__module__}.{type(event).__qualname__}"


def _detect_calling_module(event: Any) -> str:
    """Best-effort: which application module called ``publish()`` with ``event``.

    Walks the call stack for the first frame whose module is under the
    configured application package and isn't modulith itself. Returns
    ``"unknown"`` if detection fails — observability must never block or
    perturb business logic over best-effort metadata.
    """
    caller = _sync_caller.get()
    if caller is not None and caller[0] is event:
        return caller[1]
    try:
        from ..runtime import _runtime

        cfg = _runtime.config
        app_package = cfg.package if cfg is not None else None
        if not app_package:
            return "unknown"

        import sys

        frame: FrameType | None = sys._getframe(1)
        while frame is not None:
            name = str(frame.f_globals.get("__name__", ""))
            in_app = name == app_package or name.startswith(app_package + ".")
            if in_app and name != "modulith" and not name.startswith("modulith."):
                return name
            frame = frame.f_back
    except Exception:  # pragma: no cover - detection is best-effort only
        logger.debug("calling-module detection failed", exc_info=True)
    return "unknown"


__all__ = [
    "modulith_after_event_published",
    "modulith_before_event_published",
    "modulith_on_listener_complete",
    "modulith_on_listener_dispatch",
    "modulith_on_publish_error",
]
