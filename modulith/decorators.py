"""User-facing API: @event, @listener, publish, configure — plus the
topology-specific @externalized.

These are thin wrappers over the runtime singleton. Users need four
names to be productive in single-process mode:

    @event       — mark a class as a domain event
    @listener    — register an async function to receive an event type
    publish      — emit an event to all registered listeners
    configure    — override defaults (only when needed)

Applications adopting the process-per-module topology use a fifth:

    @externalized — mark an event as routed to the configured broker so
                    workers in other processes can consume it

Everything else (plugins, hooks, protocols) is for adapter authors.
"""

from __future__ import annotations

import asyncio
import functools
import inspect
import logging
import math
import sys
import types
from collections.abc import Callable
from typing import (
    Any,
    ForwardRef,
    TypedDict,
    TypeVar,
    Union,
    Unpack,
    cast,
    get_origin,
    overload,
)

from .brokers import _split_broker_target
from .config import ConfigurationError
from .runtime import _runtime

if sys.version_info >= (3, 14):
    import annotationlib

T = TypeVar("T")
F = TypeVar("F", bound=Callable[..., Any])

logger = logging.getLogger(__name__)


class ListenerTimeoutError(TimeoutError):
    """A listener ran past its ``@listener(timeout=...)`` budget.

    Only an ``async def`` listener takes a timeout, and past it the listener's
    task is cancelled, which stops work that is awaiting a cancellable call.
    Cancellation is cooperative, though. A listener that awaits in a
    ``finally`` block raises this only once that await finishes. One that
    catches ``CancelledError`` and returns completes normally, and the timeout
    only logs a warning. Work running in a thread is not stopped at all:
    ``run_in_executor``, ``asyncio.to_thread``, or a library's sync fallback
    (a LangChain chat model without native async support runs its sync call
    that way) fails the listener on time while the thread runs on, so the
    retried delivery can run alongside it. Work that can hang outside a
    cancellable await is contained by running its module in a process of its
    own (``own_process``), which can be killed and restarted.

    Every dispatch path treats it as a listener failure: an in-memory publish
    raises it, the outbox records a failed attempt (retried with backoff,
    dead-lettered at the threshold) and a cross-process consumer fails the
    delivery so the broker redelivers it. A ``TimeoutError`` the listener
    raises itself propagates unchanged.
    """


@overload
def event(cls: type[T]) -> type[T]: ...


@overload
def event() -> Callable[[type[T]], type[T]]: ...


def event(cls: type[T] | None = None) -> Any:
    """Mark a class as a domain event.

    Sets a marker attribute used by verifier plugins, serializers, and
    observability tooling to identify event types. Beyond the marker,
    an event is a regular Python class — typically a frozen dataclass.

    Example::

        @event
        @dataclass(frozen=True)
        class OrderCreated:
            order_id: str
    """
    if cls is None:
        return event
    cls.__modulith_event__ = True  # type: ignore[attr-defined]
    return cls


# Overloaded because pyright takes a decorated class's type from the decorator's
# return type: with ``-> Any`` every externalized event would lose its fields.
@overload
def externalized(cls: type[T]) -> type[T]: ...


@overload
def externalized(*, target: str | None = None) -> Callable[[type[T]], type[T]]: ...


def externalized(cls: type[T] | None = None, *, target: str | None = None) -> Any:
    """Mark an event as *externalized* — routed to the configured broker so
    workers in other processes can consume it (process-per-module topology).

    Two forms::

        @externalized
        class OrderPlaced: ...        # default target: "{broker}:{module.qualname}"

        @externalized(target="redis-streams:orders.placed")
        class OrderPlaced: ...        # explicit "scheme:destination"

    An externalized event is published to the broker *whether or not it also
    has a local listener* (fan-out across processes). The publishing module's
    own listeners run once, in the publishing process; consumers of the broker
    copy skip them. In single-process topology this is an inert marker — there
    is no broker.

    The runtime resolves an event's broker target in priority order:
      1. the ``modulith_resolve_event_target`` hook (dynamic / tenant-aware),
      2. this annotation's explicit ``target`` (static per-event override),
      3. the default scheme ``{broker}:{fully-qualified-event-name}``.

    An explicit ``target`` is stored with the whitespace around its scheme and
    destination stripped. One that is not a ``str``, or whose scheme or
    destination is empty, raises ``ConfigurationError`` here, at decoration time.
    A subclass inherits its parent's explicit ``target``, bare ``@externalized``
    or none; give it a ``target`` of its own to send it elsewhere.
    """
    if isinstance(cls, str):
        raise ConfigurationError(
            f"@externalized takes its target by keyword: write @externalized(target={cls!r})"
        )
    if target is not None:
        if not isinstance(target, str):
            raise ConfigurationError(
                f"invalid @externalized target {target!r}; expected a 'scheme:destination' string"
            )
        scheme, destination = _split_broker_target(target)
        if not scheme or not destination:
            raise ConfigurationError(
                f"invalid @externalized target {target!r}; expected non-empty 'scheme:destination'"
            )
        target = f"{scheme}:{destination}"

    def wrap(klass: type[T]) -> type[T]:
        klass.__modulith_externalized__ = True  # type: ignore[attr-defined]
        if target is not None:
            klass.__modulith_broker_target__ = target  # type: ignore[attr-defined]
        return klass

    # Bare ``@externalized`` passes the class as the first positional arg;
    # ``@externalized(target=...)`` passes cls=None and returns the wrapper.
    if cls is None:
        return wrap
    return wrap(cls)


def _annotation_globals(target: Callable[..., Any]) -> dict[str, Any]:
    """Return the module globals that stringized annotations of ``target`` resolve in.

    A ``functools.partial`` has no ``__globals__``; its wrapped function (possibly
    behind further partials) does. A callable instance has none either, so its
    class's ``__call__`` supplies them.
    """
    while isinstance(target, functools.partial):
        target = target.func
    # A wrapper's ``__globals__`` belong to the decorator's module, not to the
    # module whose annotations are being resolved.
    target = inspect.unwrap(target)
    found = getattr(target, "__globals__", None)
    if found is None:
        found = getattr(type(target).__call__, "__globals__", {})
    return cast("dict[str, Any]", found)


def _signature(target: Callable[..., Any], *, follow_wrapped: bool = True) -> inspect.Signature:
    if sys.version_info >= (3, 14):
        # Annotations are deferred (PEP 649) and evaluated all at once; FORWARDREF
        # keeps an unresolvable name on another parameter from raising NameError.
        return inspect.signature(
            target,
            follow_wrapped=follow_wrapped,
            annotation_format=annotationlib.Format.FORWARDREF,
        )
    return inspect.signature(target, follow_wrapped=follow_wrapped)


def _resolve_event_type(func: Callable[..., Any], target: Callable[..., Any]) -> type:
    """Resolve the event type from a listener's first parameter annotation.

    Two annotation forms must both work:

      * Eager (no ``from __future__ import annotations``): the annotation is
        already the class object — returned as-is.
      * Stringized (PEP 563, the modern default used across this project and
        the SPEC/README examples): the annotation is a *string* like
        ``'OrderCreated'``. It is evaluated against the function's own module
        globals, twice when the source also quotes it (``'"OrderCreated"'``).

    ``func`` is used only for error messages; ``target`` is the object whose
    signature and ``__globals__`` we read (the unwrapped function for sync
    handlers, so functools.wraps chains don't hide the parameter list).
    """
    name = getattr(func, "__qualname__", repr(func))
    params = list(_signature(target).parameters.values())
    if not params:
        raise TypeError(f"@listener {name!r} must accept an event argument")

    first = params[0]
    annotation = first.annotation
    if annotation is inspect.Parameter.empty:
        owner, _, method = name.rpartition(".")
        if owner and not owner.endswith("<locals>") and first.name in ("self", "cls"):
            owner = owner.rpartition(".")[2]
            raise TypeError(
                f"@listener {name!r} decorates a method, whose first parameter is "
                f"{first.name!r} and not the event: the class has no instance yet. Remove "
                f"the decorator and, once an instance exists, register its method with "
                f"'listener({owner}().{method})', or make the listener a module-level function."
            )
        raise TypeError(
            f"@listener {name!r} must annotate its event "
            f"parameter so modulith knows which event type to route. "
            f"Example: 'async def handler(event: OrderCreated)'"
        )

    # PEP 563 stored the annotation as a string. Un-stringize it against the
    # function's module globals. Names defined only in local scope (e.g. an
    # event class nested in a function) are invisible here — that is an inherent
    # PEP 563 limitation, surfaced as a clear TypeError rather than a downstream
    # ``str has no attribute __name__`` crash.
    #
    # Evaluate ONLY this annotation. inspect.get_annotations(eval_str=True)
    # evaluates the whole dict — return type and every other parameter — so
    # a TYPE_CHECKING-only import on a second parameter (the sanctioned way
    # to break a runtime import cycle; see builtin.verifier) would raise
    # NameError and be reported as an unresolvable *event* annotation,
    # blaming the wrong parameter and rejecting a listener the bus can call
    # (it invokes handlers with the event alone).
    unresolved: Exception | None = None
    try:
        for _ in range(2):
            if isinstance(annotation, str):
                annotation = eval(annotation, _annotation_globals(target))
    except (NameError, AttributeError, SyntaxError) as exc:
        unresolved = exc
    if unresolved is not None or isinstance(annotation, ForwardRef):
        written = getattr(first.annotation, "__forward_arg__", first.annotation)
        raise TypeError(
            f"@listener {name!r} annotates its event parameter as {written!r}, but "
            f"modulith could not resolve that name to a class. Check its spelling, and that "
            f"the event type is imported at runtime, not under 'if TYPE_CHECKING:' (a linter "
            f"may have moved the import there), and defined at module level: under 'from "
            f"__future__ import annotations' a class local to a function is invisible."
        ) from unresolved

    # The bus keys on ``type(event)``, so anything but an event's own class can
    # never be a routing key — fail fast with a clear message instead of a dead
    # listener that silently never fires.
    if annotation is Any or annotation is object:
        raise TypeError(
            f"@listener {name!r} annotates its event parameter as "
            f"{getattr(annotation, '__name__', annotation)}, so it would never run: a listener "
            f"receives the events of exactly the class it names. Annotate that class. To "
            f"see every event, implement the modulith_after_event_published hook in a plugin."
        )
    if get_origin(annotation) in (Union, types.UnionType):
        raise TypeError(
            f"@listener {name!r} annotates its event parameter as {annotation}, but a "
            f"listener receives the events of exactly the class it names. Write one listener "
            f"per event type; they can call the same function."
        )
    if not isinstance(annotation, type):
        raise TypeError(
            f"@listener {name!r} could not resolve its event "
            f"annotation to a class (got {annotation!r})."
        )
    return annotation


def _check_handler_class(handler: type) -> None:
    """Raise TypeError unless the class runs by being constructed from the event."""
    try:
        takes_event = not hasattr(handler, "__modulith_event__") and hasattr(
            _resolve_event_type(handler, handler), "__modulith_event__"
        )
    except (TypeError, ValueError):
        takes_event = False
    if not takes_event:
        raise TypeError(
            f"@listener got the class {handler.__qualname__!r}, not a function. To listen for "
            f"its events, write '@listener' alone and annotate the parameter: "
            f"'async def handler(event: {handler.__name__})'. To register a callable class, "
            f"pass an instance: 'listener({handler.__name__}())'."
        )


def _called(handler: Callable[..., Any]) -> Callable[..., Any]:
    """What calling ``handler`` runs: an object's own ``__call__``, and a function
    without a ``__signature__`` that shows other parameters than it takes."""
    # A proxy object can pass for the function it wraps in every isinstance
    # check, so only the exact types say what the call itself accepts.
    if type(handler) is functools.partial:
        return functools.partial(_called(handler.func), *handler.args, **handler.keywords)
    if type(handler) is types.MethodType:
        return types.MethodType(_called(handler.__func__), handler.__self__)
    if type(handler) is types.FunctionType:
        if not hasattr(handler, "__signature__"):
            return handler
        code, defaults, closure = handler.__code__, handler.__defaults__, handler.__closure__
        called = types.FunctionType(code, {}, None, defaults, closure)
        called.__kwdefaults__ = handler.__kwdefaults__
        return called
    if type(handler) is type:
        return handler
    call = cast("Callable[..., Any]", getattr(handler, "__call__", handler))  # noqa: B004
    if type(call) in (types.FunctionType, types.MethodType, functools.partial):
        return _called(call)
    return call


def _check_handler_call(handler: Callable[..., Any]) -> None:
    """Raise TypeError when calling ``handler`` with the event cannot run its body."""
    name = getattr(handler, "__qualname__", repr(handler))
    handler = _called(handler)
    body = handler
    while isinstance(body, functools.partial):
        body = body.func
    if inspect.isgeneratorfunction(body) or inspect.isasyncgenfunction(body):
        raise TypeError(
            f"@listener {name!r} uses 'yield', so calling it runs none of its body and the "
            f"event would be lost. Remove the yield; to emit another event, call "
            f"'await publish()', or publish_sync() in a plain def."
        )
    try:
        signature = _signature(handler, follow_wrapped=False)
    except (TypeError, ValueError):  # no introspectable signature
        return
    try:
        signature.bind(object())
    except TypeError as exc:
        raise TypeError(
            f"@listener {name!r} cannot be called with the event and nothing else, which is "
            f"how modulith calls it: {exc}. Make the event the first parameter and give every "
            f"other one a default, or obtain it inside the function."
        ) from exc


def _normalize_listener_targets(targets: object) -> tuple[str, ...]:
    """Validate static broker targets attached to a listener."""
    if isinstance(targets, str) or not isinstance(targets, list | tuple):
        raise TypeError("broker_targets must be a list or tuple of 'scheme:destination' strings")

    normalized: list[str] = []
    for target in targets:
        if type(target) is not str:
            raise TypeError(
                f"broker_targets must contain only 'scheme:destination' strings; got {target!r}"
            )
        scheme, destination = _split_broker_target(target)
        if not scheme or not destination:
            raise TypeError(
                "broker_targets must contain non-empty 'scheme:destination' "
                f"strings; got {target!r}"
            )
        normalized.append(f"{scheme}:{destination}")
    return tuple(normalized)


def _validate_listener_timeout(timeout: object) -> float | None:
    """Return ``timeout`` as seconds, or None when the listener is unbounded."""
    if timeout is None:
        return None
    if isinstance(timeout, bool) or not isinstance(timeout, int | float):
        raise TypeError(f"listener timeout must be a number of seconds, got {timeout!r}")
    try:
        seconds = float(timeout)
    except OverflowError:  # an int too large for a float
        seconds = math.inf
    if not math.isfinite(seconds) or seconds <= 0:
        raise ValueError(f"listener timeout must be a finite number above 0, got {timeout!r}")
    return seconds


def _bounded(registered: Callable[..., Any], seconds: float) -> Callable[..., Any]:
    """Wrap a registered async listener so one invocation fails after ``seconds``."""

    @functools.wraps(registered)
    async def bounded(event: Any) -> None:
        budget = asyncio.timeout(seconds)
        try:
            async with budget:
                await registered(event)
        # A TaskGroup inside the listener reports its cancelled children as a
        # group, which asyncio.timeout does not turn into TimeoutError.
        except (TimeoutError, BaseExceptionGroup) as exc:
            if not budget.expired():
                raise
            raise ListenerTimeoutError(
                f"listener {bounded.__qualname__} did not finish within {seconds}s"
            ) from exc
        if budget.expired():
            logger.warning(
                "listener %s returned after its %ss timeout: it caught the "
                "cancellation instead of stopping, so its work ran past the budget",
                bounded.__qualname__,
                seconds,
            )

    return bounded


# Both call forms are overloaded so a decorated function keeps its own
# signature downstream. With only the ``-> Any`` implementation signature,
# type checkers erase every ``@listener`` function to ``Any`` — silently
# disabling all checking on calls to it despite the shipped ``py.typed`` — and
# the parameterized form trips ``untyped-decorator`` under ``mypy --strict``.
# ``register`` returns the original undecorated ``handler``, so ``F -> F`` is
# exact rather than a convenient lie.
@overload
def listener(func: F) -> F: ...


@overload
def listener(
    *, broker_targets: list[str] | tuple[str, ...] = (), timeout: float | None = None
) -> Callable[[F], F]: ...


def listener(
    func: F | None = None,
    *,
    broker_targets: list[str] | tuple[str, ...] = (),
    timeout: float | None = None,
) -> Any:
    """Register a listener for a specific event type.

    The event type is inferred from the function's first argument
    annotation. Listeners may be ``async def`` (preferred) or ``def``.
    Sync listeners run in the event loop's default executor or in a dedicated
    listener pool on the persistent sync loop. Multiple sync listeners for the same
    event run concurrently on separate executor threads — see
    ``modulith.sync.wrap_sync_listener`` for the sharp edges around shared
    sessions/resources.

    Example::

        @listener
        async def reserve_stock(event: OrderCreated) -> None:
            await stock_service.reserve(event.order_id)

        @listener
        def send_email(event: OrderCreated) -> None:
            mailer.send(event.order_id)   # sync, runs in threadpool

        @listener(timeout=30)
        async def summarize(event: OrderCreated) -> None:
            await llm.summarize(event.order_id)   # fails after 30 s

    ``timeout`` bounds each invocation of an ``async def`` listener, in
    seconds; None (the default) leaves it unbounded. Past it the listener is
    cancelled and fails with ``ListenerTimeoutError`` on every dispatch path;
    see that class for what cancellation can and cannot stop. A plain ``def``
    listener rejects a timeout: its thread cannot be stopped, so the retried
    delivery would run alongside the call still running.

    A handler that no publish could run (no event annotation, one naming ``Any``
    or a union, a required second parameter, a ``yield``, an undecorated class)
    and a timeout on a sync listener raise TypeError with a message explaining
    what to fix; an out-of-range timeout raises ValueError.
    """
    normalized_targets = _normalize_listener_targets(broker_targets)
    seconds = _validate_listener_timeout(timeout)

    def register(handler: F) -> F:
        if isinstance(handler, type):
            _check_handler_class(handler)
        elif not callable(handler):
            raise TypeError(
                f"@listener got {handler!r}, not a function. Write '@listener' alone and "
                "annotate the parameter: 'async def handler(event: OrderCreated)'."
            )
        # functools.wraps chains can hide an async target behind a sync wrapper.
        # The reverse holds too: an async wrapper over a sync function returns a
        # coroutine that the sync path would discard unawaited.
        unwrapped = inspect.unwrap(handler)
        target_is_async = inspect.iscoroutinefunction(unwrapped) or inspect.iscoroutinefunction(
            handler
        )
        # A bound method keeps its binding: inspect.signature drops ``self`` and
        # follows ``functools.wraps`` through ``__func__``, which unwrap() cannot.
        resolve_target = handler if inspect.ismethod(handler) else unwrapped
        if not target_is_async:
            call = getattr(unwrapped, "__call__", None)  # noqa: B004
            if call is not None and inspect.iscoroutinefunction(call):
                target_is_async = True
                resolve_target = call
        event_type = _resolve_event_type(handler, resolve_target)
        _check_handler_call(handler)
        if seconds is not None and not target_is_async:
            raise TypeError(
                f"listener {getattr(handler, '__qualname__', repr(handler))} is a plain "
                "def, which cannot take a timeout: its call runs on a thread that "
                "cannot be stopped, so the retried delivery would run alongside the "
                "call still running. Make it async def, or leave it unbounded and run "
                "its module in a process of its own (own_process)."
            )
        registered: Callable[..., Any]

        # The subscription belongs to this registration. An imported helper
        # or partial can be reused elsewhere with a different set of targets.
        caller = sys._getframe(2 if func is not None else 1)
        site = f"{caller.f_code.co_filename}:{caller.f_lineno}"
        local = getattr(handler, "__module__", None) == caller.f_globals.get("__name__")
        # Keep the identity of a first bare async partial. Subsequent uses
        # carry their own registration metadata, just like imported functions.
        bare_partial = (
            isinstance(handler, functools.partial) and not normalized_targets and seconds is None
        )
        if (
            target_is_async
            and inspect.iscoroutinefunction(handler)
            and ((isinstance(handler, types.FunctionType) and local) or bare_partial)
            and not hasattr(handler, "__modulith_broker_targets__")
        ):
            registered = handler
        elif target_is_async:

            @functools.wraps(handler)
            async def async_adapter(*args: Any, **kwargs: Any) -> Any:
                result = handler(*args, **kwargs)
                if inspect.isawaitable(result):
                    return await result
                return result

            async_adapter.__modulith_sync_wrapped__ = handler  # type: ignore[attr-defined]
            registered = async_adapter
        else:
            from .sync import wrap_sync_listener

            registered = wrap_sync_listener(handler)

        if seconds is not None:
            registered = _bounded(registered, seconds)
            registered.__modulith_sync_wrapped__ = handler  # type: ignore[attr-defined]
            registered.__modulith_listener_timeout__ = seconds  # type: ignore[attr-defined]

        if inspect.ismethod(handler):
            # outbox._listener_id adds the owning module package to a bound
            # method's id only when it sees a method or this marker, and the
            # registered adapter or wrapper is not a method.
            registered.__modulith_instance_listener__ = True  # type: ignore[union-attr]
        if registered is not handler and not hasattr(handler, "__qualname__"):
            named: Callable[..., Any] = handler
            while isinstance(named, functools.partial):
                named = named.func
            if hasattr(named, "__qualname__"):
                # A partial carries no name of its own. outbox._listener_id
                # names a bare one by the function it wraps, so a wrapper over
                # it takes that function's name and keeps the same id.
                registered.__qualname__ = named.__qualname__
                registered.__module__ = named.__module__
            else:
                # A callable instance has no __qualname__, so functools.wraps
                # leaves the adapter's own and every instance in a module would
                # share one outbox listener id. Its class name is distinct and
                # restart-stable.
                registered.__qualname__ = type(named).__qualname__
                registered.__modulith_instance_listener__ = True  # type: ignore[union-attr]

        registered.__modulith_broker_targets__ = normalized_targets  # type: ignore[union-attr]
        registered.__modulith_registration_location__ = site  # type: ignore[union-attr]
        _runtime.register_listener(event_type, registered)
        return handler

    if func is None:
        return register
    return register(func)


def bootstrap() -> None:
    """Eagerly run the runtime's one-time bootstrap. Idempotent.

    Normally bootstrap is *lazy* — the first ``publish()`` call triggers it,
    and ``@listener`` registrations made before then are queued until it
    runs. Most applications never need to call
    this directly. Call it explicitly at startup when something depends on
    bootstrap having already happened before the first publish — most
    notably the outbox's crash-recovery sweep, which skips every pending
    row for the cycle while ``event_bus`` is still ``None`` (an
    un-bootstrapped runtime has no bus to resolve listeners against). An
    embedding app that configures a durable outbox and wants the startup
    sweep to retry the publications a previous process left incomplete,
    rather than waiting for the first publish(), should call
    ``bootstrap()`` right after ``configure()`` and then
    ``modulith.builtin.outbox.start()`` from its running event loop (an ASGI
    lifespan's startup half). A row the dead process still holds, under a
    lease or an advisory lock, waits: the first sweep that runs after that
    lease expires or that lock's session ends retries it.
    ``bootstrap()`` starts the retry loop itself
    only when it binds the store from ``outbox_url`` inside a running event
    loop; ``start()`` is idempotent, so calling both is safe.

    Safe to call any number of times — after the first call, subsequent
    calls are a no-op fast path (same guarantee as ``publish()``'s implicit
    bootstrap).

    Example::

        from contextlib import asynccontextmanager

        from modulith import bootstrap
        from modulith.builtin import outbox

        @asynccontextmanager
        async def lifespan(app):
            bootstrap()  # the sweep dispatches nothing until the runtime is bootstrapped
            outbox.start()  # crash-recovery sweep + retry loop on the server's loop
            yield
            await outbox.shutdown()
    """
    _runtime.ensure_bootstrapped()


async def publish(event: Any) -> None:
    """Publish an event to all registered listeners.

    The call is the same on every path. What differs is whether a durable
    store is configured and a session is bound.

    With a configured outbox store (bound from ``outbox_url``, or passed to
    ``modulith.builtin.outbox.configure()``) and a bound session, publish()
    writes one publication row per listener in this process into that session.
    ``modulith.builtin.outbox.transaction()`` opens, binds and commits one. The
    business transaction commits the rows, and the listeners run
    asynchronously after the commit.

    With no store, or no bound session, publish() dispatches in-memory via
    the event bus and saves nothing, even when ``outbox`` is set in
    configuration.

    An event that routes to a cross-process broker (the process-per-module
    topology) follows the same rule. With a store and a bound session its
    route is saved as a row and sent after the commit. Otherwise it is sent
    inline, and a broker failure propagates to the caller.

    A class, ``None``, or a value of a builtin type that no listener takes, such
    as a dict, raises ``TypeError`` in place of an event instance. An event that
    is saved or sent to a broker is read back from JSON by importing its class,
    so a field without a JSON form and a class defined inside a function raise
    ``TypeError`` too.

    Example::

        await publish(OrderCreated(order_id="o-1"))
    """
    await _runtime.publish(event)


class _ConfigOverrides(TypedDict, total=False):
    """The keywords of ``configure()``, so an editor completes them and a type
    checker flags a misspelled one. ``Configuration`` documents each field."""

    package: str | None
    contracts_module: str
    outbox: str
    outbox_url: str | None
    topology: str
    broker: str
    subscription_source: str
    actuator_mode: str
    worker_port_base: int
    own_process: list[str] | tuple[str, ...]
    worker_liveness_timeout_seconds: float | None
    auto_discover: bool
    production: bool
    outbox_options: dict[str, Any]
    broker_options: dict[str, Any]
    workers: dict[str, int]
    subscriptions: dict[str, list[str]]
    observability: bool | None
    verify_manifests: bool
    strict_boundaries: bool
    verify_disabled_rules: list[str] | tuple[str, ...]
    disable_plugins: list[str] | tuple[str, ...]


def configure(**overrides: Unpack[_ConfigOverrides]) -> None:
    """Override default configuration before modulith bootstraps.

    Call this once at application startup, before any @listener
    decoration or publish() call. After bootstrap, configuration is
    locked and configure() raises ConfigurationError. It raises the same
    for a key it does not know.

    Most projects don't need this — pyproject.toml and env vars cover
    the typical cases. Use configure() for runtime-computed values
    (e.g. flags derived from your deploy environment at startup).

    Example::

        from modulith import configure

        configure(
            package="myapp",
            outbox="postgres",
            production=os.environ.get("ENV") == "prod",
        )

    Dict-valued fields like ``outbox_options`` are accepted. Its claim,
    retry, dead-letter and completion keys (``claim_strategy``,
    ``claim_lease_seconds``, ``claim_batch_size``,
    ``dead_letter_after_attempts``, ``retry_interval_seconds``,
    ``retry_stale_seconds``, ``max_retry_backoff_seconds`` and
    ``completion_mode``), ``renamed_listeners`` and the engine's ``pool_size``,
    ``max_overflow``, ``pool_pre_ping`` and ``sqlite_wal`` are validated, and
    the runtime applies them only when it binds the outbox store from
    ``outbox_url``. Any other key in ``outbox_options`` is rejected with a
    ``ConfigurationError`` that lists the valid keys and suggests the closest
    one. An
    application that binds its own store passes the outbox settings to
    ``modulith.builtin.outbox.configure()`` as keyword arguments, and sets
    the journal mode, the pool and its connection test on its own engine.
    """
    _runtime.configure(**overrides)
