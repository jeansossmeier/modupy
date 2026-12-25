"""Decorator behavior tests.

Covers @event and @listener edge cases that aren't exercised by the
zero-config integration tests:
  - acceptance paths (async, sync, functools.wraps chains)
  - rejection paths (missing arg, missing annotation)
  - decorator-composition paths (functools.wraps, lru_cache, custom wrappers)

The runtime singleton is reset before each test so listener registrations
don't leak between cases.
"""

from __future__ import annotations

import asyncio
import functools
import inspect
import subprocess
import sys
import textwrap
<<<<<<< HEAD
from collections.abc import AsyncIterator, Callable, Iterator
from dataclasses import dataclass
||||||| 4145127
from dataclasses import dataclass
=======
from collections.abc import AsyncIterator, Callable, Iterator
from dataclasses import dataclass, fields
>>>>>>> 26ac8f8
from pathlib import Path
from typing import Any

import pytest

from modulith import (
    ConfigurationError,
    bootstrap,
    configure,
    declare_module,
    event,
    externalized,
    listener,
    publish,
    publish_sync,
)
from modulith.builtin import outbox
from modulith.config import Configuration
from modulith.manifest import Manifest, verify_manifest
from modulith.runtime import _runtime


# Event types are defined at MODULE scope on purpose. This file uses
# ``from __future__ import annotations`` (PEP 563), so a listener's event
# annotation reaches @listener as the *string* "E" — @listener resolves it
# against the function's module globals. A class defined in local (function)
# scope would be invisible to that resolution; module scope is the supported
# pattern for PEP 563 (see tests/test_sync.py for the no-future-import
# alternative used with local-scope events).
@event
@dataclass(frozen=True)
class E:
    pass


@pytest.fixture(autouse=True)
def _reset_runtime() -> None:
    """Each test gets a clean runtime so listener registrations don't leak."""
    _runtime._reset_for_testing()
    yield
    _runtime._reset_for_testing()


# ---------------------------------------------------------------------------
# @event
# ---------------------------------------------------------------------------


def test_event_marks_class() -> None:
    @event
    @dataclass(frozen=True)
    class OrderCreated:
        order_id: str

    assert OrderCreated.__modulith_event__ is True


def test_event_accepts_empty_parentheses() -> None:
    @event()
    @dataclass(frozen=True)
    class OrderCreated:
        order_id: str

    assert OrderCreated.__modulith_event__ is True  # type: ignore[attr-defined]
    assert OrderCreated("o-1").order_id == "o-1"


# ---------------------------------------------------------------------------
# @listener — happy paths
# ---------------------------------------------------------------------------


def test_listener_accepts_async_function() -> None:
    @listener
    async def handler(evt: E) -> None:
        pass

    assert _runtime._pending_listeners or _runtime._event_bus is not None
    registered = _runtime._pending_listeners[0][1]
    assert registered.__modulith_broker_targets__ == ()


def test_listener_accepts_parameterized_broker_targets() -> None:
    @listener(
        broker_targets=[
            "redis-streams:orders",
            "amqp:events:orders",
        ]
    )
    async def handler(evt: E) -> None:
        pass

    registered = _runtime._pending_listeners[0][1]
    assert registered is handler
    assert registered.__modulith_broker_targets__ == (
        "redis-streams:orders",
        "amqp:events:orders",
    )


def test_listener_accepts_wrapped_async_function() -> None:
    """Regression test for B1: @functools.wraps-decorated async listeners
    must register correctly even though the wrapper hides the coroutine
    nature from naive isinstance/iscoroutinefunction checks."""

    def timing(f):
        @functools.wraps(f)
        async def wrapped(*args, **kwargs):
            return await f(*args, **kwargs)

        return wrapped

    @listener
    @timing
    async def handler(evt: E) -> None:
        pass

    # If the bug is present, the line above raises TypeError before reaching
    # this assertion. Reaching here means @listener accepted the wrapped form.
    assert callable(handler)


def test_listener_accepts_double_wrapped_async_function() -> None:
    """Multiple decorator layers (each preserving __wrapped__) must work."""

    def deco_one(f):
        @functools.wraps(f)
        async def wrapped(*args, **kwargs):
            return await f(*args, **kwargs)

        return wrapped

    def deco_two(f):
        @functools.wraps(f)
        async def wrapped(*args, **kwargs):
            return await f(*args, **kwargs)

        return wrapped

    @listener
    @deco_one
    @deco_two
    async def handler(evt: E) -> None:
        pass

    assert callable(handler)


def test_listener_accepts_sync_function() -> None:
    """T1.2.4: sync functions with a valid event annotation are now accepted."""

    @listener
    def handler(evt: E) -> None:
        pass

    # Returns the original sync function (not the async wrapper).
    assert callable(handler)
    assert not inspect.iscoroutinefunction(handler)


def test_listener_accepts_wrapped_sync_function() -> None:
    """A sync wrapper around a sync target is accepted (executor dispatch)."""

    def naive_wrap(f):
        @functools.wraps(f)
        def wrapped(*args, **kwargs):
            return f(*args, **kwargs)

        return wrapped

    def sync_target(evt: E) -> None:
        pass

    # Must not raise — sync listeners are now accepted.
    result = listener(naive_wrap(sync_target))
    assert callable(result)


@pytest.mark.asyncio
async def test_sync_wrapper_around_async_listener_registers_async_adapter() -> None:
    received: list[E] = []

    def sync_wrap(f):
        @functools.wraps(f)
        def wrapped(*args, **kwargs):
            return f(*args, **kwargs)

        return wrapped

    @listener(broker_targets=("redis-streams:orders",))
    @sync_wrap
    async def handler(evt: E) -> None:
        received.append(evt)

    registered = _runtime._pending_listeners[0][1]
    assert not inspect.iscoroutinefunction(handler)
    assert inspect.iscoroutinefunction(registered)
    assert registered.__modulith_broker_targets__ == ("redis-streams:orders",)

    event_instance = E()
    await registered(event_instance)
    assert received == [event_instance]


def test_sync_wrapper_around_async_listener_preserves_manifest_identity() -> None:
    def sync_wrap(f):
        @functools.wraps(f)
        def wrapped(*args, **kwargs):
            return f(*args, **kwargs)

        return wrapped

    @listener
    @sync_wrap
    async def handler(evt: E) -> None:
        pass

    registered = _runtime._pending_listeners[0][1]
    manifest = Manifest(package="not.importable", listeners=(handler,))

    assert verify_manifest(manifest, {registered}) == []


@pytest.mark.asyncio
async def test_listener_accepts_async_callable_class_instance() -> None:
    received: list[E] = []

    class AsyncCallableListener:
        async def __call__(self, evt: E) -> None:
            received.append(evt)

    obj = AsyncCallableListener()
    listener(obj)

    event_instance = E()
    registered = _runtime._pending_listeners[0][1]
    await registered(event_instance)

    assert received == [event_instance]


@pytest.mark.asyncio
async def test_listener_accepts_async_bound_method() -> None:
    calls: list[tuple[object, E]] = []

    class Service:
        async def on_order(self, evt: E) -> None:
            calls.append((self, evt))

    service = Service()
    bound = service.on_order

    returned = listener(broker_targets=("redis-streams:orders",))(bound)

    assert returned == bound
    registered = _runtime._pending_listeners[0][1]
    assert inspect.iscoroutinefunction(registered)
    assert registered.__modulith_broker_targets__ == ("redis-streams:orders",)
    event_instance = E()
    await registered(event_instance)
    assert calls == [(service, event_instance)]
    manifest = Manifest(package="not.importable", listeners=(bound,))
    assert verify_manifest(manifest, {registered}) == []


def test_async_bound_method_listener_id_is_prefixed_with_its_module_package(
    make_fake_app,
) -> None:
    """A bound method is named ``owner:module.Class.method``, however it registers."""
    make_fake_app(
        {
            "orders": """
                from dataclasses import dataclass

                from modulith import event, listener

                @event
                @dataclass(frozen=True)
                class Placed:
                    order_id: str

                class Notifier:
                    async def on_placed(self, evt: Placed) -> None: ...

                listener(Notifier().on_placed)
            """
        }
    )
    _runtime.configure(package="fakeapp")
    import fakeapp.orders as orders

    _runtime.ensure_bootstrapped()

    assert _runtime.event_bus is not None
    handlers = _runtime.event_bus.listeners_for(orders.Placed)
    assert [outbox._listener_id(h) for h in handlers] == [
        "fakeapp.orders:fakeapp.orders.Notifier.on_placed"
    ]


def test_sync_bound_method_listener_id_is_prefixed_with_its_module_package(
    make_fake_app,
) -> None:
    """A sync bound method gets the owner prefix its async twin gets; plain
    functions and partials of them keep their module-qualified ids."""
    make_fake_app(
        {
            "orders": """
                import functools
                from dataclasses import dataclass

                from modulith import event, listener

                @event
                @dataclass(frozen=True)
                class Placed:
                    order_id: str

                class SyncNotifier:
                    def on_placed(self, evt: Placed) -> None: ...

                class AsyncNotifier:
                    async def on_placed(self, evt: Placed) -> None: ...

                def plain(evt: Placed) -> None: ...

                listener(SyncNotifier().on_placed)
                listener(AsyncNotifier().on_placed)
                listener(plain)
                partial_of_plain = functools.partial(plain)
            """
        }
    )
    _runtime.configure(package="fakeapp")
    import fakeapp.orders as orders

    _runtime.ensure_bootstrapped()

    assert _runtime.event_bus is not None
    handlers = _runtime.event_bus.listeners_for(orders.Placed)
    assert sorted(outbox._listener_id(h) for h in handlers) == [
        "fakeapp.orders.plain",
        "fakeapp.orders:fakeapp.orders.AsyncNotifier.on_placed",
        "fakeapp.orders:fakeapp.orders.SyncNotifier.on_placed",
    ]
    assert outbox._listener_id(orders.partial_of_plain) == "fakeapp.orders.plain"


def _wrapping_decorator(is_async: bool):
    """A ``functools.wraps`` decorator defined in a module of its own, so the
    wrapper's ``__globals__`` do not contain this file's event types."""
    namespace: dict[str, object] = {}
    source = textwrap.dedent(
        """
        import functools

        def timing(f):
            @functools.wraps(f)
            {kw}def wrapped(*args, **kwargs):
                return {aw}f(*args, **kwargs)

            return wrapped
        """
    ).format(kw="async " if is_async else "", aw="await " if is_async else "")
    exec(source, namespace)
    return namespace["timing"]


@pytest.mark.asyncio
@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
async def test_listener_accepts_a_bound_method_with_a_wrapping_decorator(is_async: bool) -> None:
    """The event type comes from the method's own annotation, ``self`` excluded."""
    calls: list[tuple[object, E]] = []
    timing = _wrapping_decorator(is_async)

    class Service:
        if is_async:

            @timing
            async def on_order(self, evt: E) -> None:
                calls.append((self, evt))

        else:

            @timing
            def on_order(self, evt: E) -> None:
                calls.append((self, evt))

    service = Service()

    listener(service.on_order)

    event_type, registered = _runtime._pending_listeners[0]
    assert event_type is E
    event_instance = E()
    await registered(event_instance)
    assert calls == [(service, event_instance)]


def _async_over_sync_decorator():
    """An ``async`` ``functools.wraps`` wrapper around a sync function."""
    namespace: dict[str, object] = {}
    source = textwrap.dedent(
        """
        import functools

        def offload(f):
            @functools.wraps(f)
            async def wrapped(*args, **kwargs):
                return f(*args, **kwargs)

            return wrapped
        """
    )
    exec(source, namespace)
    return namespace["offload"]


@pytest.mark.asyncio
@pytest.mark.parametrize("bound", [True, False], ids=["method", "function"])
async def test_an_async_wrapper_over_a_sync_listener_runs_the_listener(bound: bool) -> None:
    """``inspect.unwrap`` reaches the sync function, but the registered callable
    is the async wrapper, so its coroutine must be awaited, not discarded."""
    calls: list[E] = []
    offload = _async_over_sync_decorator()

    class Service:
        @offload
        def on_order(self, evt: E) -> None:
            calls.append(evt)

    @offload
    def on_order(evt: E) -> None:
        calls.append(evt)

    listener(Service().on_order if bound else on_order)

    event_type, registered = _runtime._pending_listeners[0]
    assert event_type is E
    event_instance = E()
    await registered(event_instance)
    assert calls == [event_instance]


class AsyncEmailSender:
    async def __call__(self, evt: E) -> None:
        pass


class AsyncSmsSender:
    async def __call__(self, evt: E) -> None:
        pass


async def async_on_e(evt: E) -> None:
    pass


def sync_on_e(evt: E) -> None:
    pass


def test_listener_ids_name_the_class_of_a_callable_instance() -> None:
    listener(AsyncEmailSender())
    listener(AsyncSmsSender())

    ids = [outbox._listener_id(handler) for _, handler in _runtime._pending_listeners]

    assert ids == [f"{__name__}.AsyncEmailSender", f"{__name__}.AsyncSmsSender"]


def test_listener_ids_of_plain_functions_are_module_qualified_names() -> None:
    listener(async_on_e)
    listener(sync_on_e)

    ids = [outbox._listener_id(handler) for _, handler in _runtime._pending_listeners]

    assert ids == [f"{__name__}.async_on_e", f"{__name__}.sync_on_e"]


@pytest.mark.asyncio
async def test_in_memory_publish_reaches_two_instances_of_one_class() -> None:
    received: list[str] = []

    class Named:
        def __init__(self, name: str) -> None:
            self.name = name

        async def __call__(self, evt: E) -> None:
            received.append(self.name)

    _runtime.configure(package="decoratortest", auto_discover=False)
    _runtime.ensure_bootstrapped()
    listener(Named("first"))
    listener(Named("second"))

    await publish(E())

    assert sorted(received) == ["first", "second"]


@pytest.mark.parametrize(
    "broker_targets",
    [
        "redis-streams:orders",
        ("",),
        ("redis-streams",),
        (":orders",),
        ("redis-streams:",),
        (1,),
    ],
)
def test_listener_rejects_invalid_broker_targets(broker_targets: object) -> None:
    with pytest.raises(TypeError, match="broker_targets"):

        @listener(broker_targets=broker_targets)  # type: ignore[call-overload]
        async def handler(evt: E) -> None:
            pass


# ---------------------------------------------------------------------------
# @listener — rejection paths
# ---------------------------------------------------------------------------


def test_listener_rejects_missing_event_arg() -> None:
    with pytest.raises(TypeError, match="must accept an event argument"):

        @listener
        async def handler() -> None:
            pass


def test_listener_rejects_unannotated_event_arg() -> None:
    with pytest.raises(TypeError, match="annotate"):

        @listener
        async def handler(evt) -> None:  # type: ignore[no-untyped-def]
            pass


<<<<<<< HEAD
@pytest.mark.parametrize(
    ("argument", "example"),
    [(E, "async def handler(event: E)"), ("orders", "async def handler(event: OrderCreated)")],
    ids=["event-class", "text"],
)
def test_listener_given_the_event_type_says_where_it_goes(argument: Any, example: str) -> None:
    """``@listener(E)`` registered the event class itself as a handler for its
    first field's type, so the function below it never ran."""
    with pytest.raises(TypeError, match="not a function") as error:

        @listener(argument)
        async def handler(evt: E) -> None:
            pass

    assert str(error.value).startswith(f"@listener got {argument!r}, not a function.")
    assert example in str(error.value)
    assert _runtime._pending_listeners == []


async def _needs_db(evt: E, db: str) -> None:
    pass


async def _needs_keyword_db(evt: E, *, db: str) -> None:
    pass


def _event_comes_second(db: E, evt: E) -> None:
    pass


class _Handlers:
    async def needs_db(self, evt: E, db: str) -> None:
        pass

    async def on_event(self, evt: E) -> None:
        pass


class _CallableNeedsDb:
    async def __call__(self, evt: E, db: str) -> None:
        pass


@pytest.mark.parametrize(
    ("handler", "missing"),
    [
        (_needs_db, "db"),
        (_needs_keyword_db, "db"),
        (_event_comes_second, "evt"),
        (_Handlers().needs_db, "db"),
        (_CallableNeedsDb(), "db"),
        (functools.partial(_needs_db), "db"),
    ],
    ids=["positional", "keyword-only", "event-second", "bound-method", "callable", "partial"],
)
def test_listener_rejects_a_required_parameter_besides_the_event(
    handler: Callable[..., Any], missing: str
) -> None:
    """A listener is called with the event alone, so this one passed ``verify``
    and then failed on every delivery."""
    with pytest.raises(TypeError, match=f"requires {missing} besides its first parameter"):
        listener(handler)
    assert _runtime._pending_listeners == []


def _with_a_session(func: Callable[..., Any]) -> Callable[..., Any]:
    @functools.wraps(func)
    async def wrapper(evt: E) -> Any:
        return await func(evt, db="session")

    return wrapper


async def test_listener_accepts_every_form_callable_with_the_event_alone() -> None:
    got: list[Any] = []

    async def defaults(evt: E, db: str = "x", *, tag: str = "y") -> None:
        got.append("defaults")

    async def open_ended(evt: E, *args: Any, **kwargs: Any) -> None:
        got.append("open-ended")

    async def wants_db(evt: E, db: str) -> None:
        got.append(db)

    class Handlers:
        @_with_a_session
        async def wrapped(self, evt: E, db: str) -> None: ...

        async def bound(self, evt: E) -> None:
            got.append("bound")

    listener(defaults)
    listener(open_ended)
    listener(functools.partial(wants_db, db="partial"))
    listener(_with_a_session(wants_db))
    listener(Handlers().bound)
    await publish(E())

    assert sorted(got) == ["bound", "defaults", "open-ended", "partial", "session"]


class _YieldingHandler:
    async def __call__(self, evt: E) -> AsyncIterator[None]:
        yield

    def on_event(self, evt: E) -> Iterator[None]:
        yield


async def _yielding_async(evt: E) -> AsyncIterator[None]:
    yield


def _yielding_sync(evt: E) -> Iterator[None]:
    yield


@pytest.mark.parametrize(
    "handler",
    [
        _yielding_async,
        _yielding_sync,
        functools.partial(_yielding_async),
        _YieldingHandler(),
        _YieldingHandler().on_event,
    ],
    ids=["async", "sync", "partial", "callable-instance", "bound-method"],
)
def test_listener_rejects_a_generator_function(handler: Callable[..., Any]) -> None:
    """Calling one only builds a generator: its body never ran, publish()
    returned and the outbox marked the row delivered."""
    with pytest.raises(TypeError, match=r"_[Yy]ielding.* contains a 'yield'"):
        listener(handler)
    assert _runtime._pending_listeners == []


def test_listener_accepts_a_wrapper_that_drains_a_generator() -> None:
    @functools.wraps(_yielding_sync)
    def drain(evt: E) -> None:
        for _ in _yielding_sync(evt):
            pass

    listener(drain)
    assert [event_type for event_type, _ in _runtime._pending_listeners] == [E]


||||||| 4145127
=======
class Repo:
    pass


@event
@dataclass(frozen=True)
class Shipment:
    item: E


def test_listener_given_the_event_type_says_how_to_write_it() -> None:
    with pytest.raises(TypeError) as excinfo:

        @listener(E)  # type: ignore[call-arg]
        async def handler(evt: E) -> None:
            pass

    message = str(excinfo.value)
    assert "'E'" in message
    assert "'async def handler(event: E)'" in message


def test_listener_given_an_event_whose_first_field_is_an_event_is_rejected() -> None:
    with pytest.raises(TypeError, match="Shipment"):
        listener(Shipment)


def test_listener_on_a_callable_class_asks_for_an_instance() -> None:
    with pytest.raises(TypeError, match=r"pass an instance: 'listener\(Handler\(\)\)'"):

        @listener
        class Handler:
            async def __call__(self, evt: E) -> None:
                pass


def _yielding() -> Callable[..., Any]:
    async def handler(evt: E) -> AsyncIterator[E]:
        yield evt

    return handler


def _yielding_sync() -> Callable[..., Any]:
    def handler(evt: E) -> Iterator[E]:
        yield evt

    return handler


def _yielding_instance() -> Callable[..., Any]:
    class Handler:
        async def __call__(self, evt: E) -> AsyncIterator[E]:
            yield evt

    return Handler()


@pytest.mark.parametrize("build", [_yielding, _yielding_sync, _yielding_instance])
def test_listener_rejects_a_generator(build: Callable[[], Callable[..., Any]]) -> None:
    """Calling a generator function runs none of its body, so the event would be lost."""
    with pytest.raises(TypeError, match="yield") as excinfo:
        listener(build())

    assert "publish()" in str(excinfo.value)


def _any() -> Callable[..., Any]:
    async def handler(evt: Any) -> None: ...

    return handler


def _object() -> Callable[..., Any]:
    async def handler(evt: object) -> None: ...

    return handler


@pytest.mark.parametrize("build", [_any, _object])
def test_listener_rejects_an_annotation_no_event_has(
    build: Callable[[], Callable[..., Any]],
) -> None:
    with pytest.raises(TypeError, match="modulith_after_event_published"):
        listener(build())


def _dependency_after_the_event() -> Callable[..., Any]:
    async def handler(evt: E, repo: Repo) -> None: ...

    return handler


def _dependency_before_the_event() -> Callable[..., Any]:
    async def handler(repo: Repo, evt: E) -> None: ...

    return handler


def _dependency_bound_by_keyword_before_the_event() -> Callable[..., Any]:
    return functools.partial(_dependency_before_the_event(), repo=Repo())


def _keyword_only_event() -> Callable[..., Any]:
    async def handler(*, evt: E) -> None: ...

    return handler


def _sync_dependency_method() -> Callable[..., Any]:
    class Handlers:
        def handler(self, evt: E, repo: Repo) -> None: ...

    return Handlers().handler


@pytest.mark.parametrize(
    "build",
    [
        _dependency_after_the_event,
        _dependency_before_the_event,
        _dependency_bound_by_keyword_before_the_event,
        _keyword_only_event,
        _sync_dependency_method,
    ],
)
def test_listener_rejects_a_signature_the_event_alone_cannot_call(
    build: Callable[[], Callable[..., Any]],
) -> None:
    with pytest.raises(TypeError, match="with the event and nothing else") as excinfo:
        listener(build())

    assert "handler" in str(excinfo.value)


@pytest.mark.asyncio
async def test_a_wrapper_that_supplies_the_other_arguments_is_a_listener() -> None:
    """What counts is the function that is called, not the one it wraps."""
    seen: list[tuple[E, str]] = []

    def inject(func: Callable[..., Any]) -> Callable[..., Any]:
        @functools.wraps(func)
        async def wrapper(*args: Any, **kwargs: Any) -> Any:
            return await func(*args, repo="repo", **kwargs)

        return wrapper

    @listener
    @inject
    async def handler(evt: E, repo: str) -> None:
        seen.append((evt, repo))

    await publish(E())

    assert seen == [(E(), "repo")]


def test_listener_on_a_method_in_a_class_body_asks_for_an_instance() -> None:
    with pytest.raises(TypeError) as excinfo:

        class Handlers:
            @listener
            async def on_e(self, evt: E) -> None: ...

    message = str(excinfo.value)
    assert "'listener(Handlers().on_e)'" in message
    assert "'self'" in message


def test_listener_on_a_union_asks_for_one_listener_per_event() -> None:
    with pytest.raises(TypeError, match="one listener per event type"):

        @listener
        async def handler(evt: E | Shipment) -> None: ...


@pytest.mark.asyncio
async def test_listener_resolves_a_quoted_annotation_under_the_future_import() -> None:
    seen: list[E] = []

    @listener
    async def handler(evt: "E") -> None:  # noqa: UP037
        seen.append(evt)

    await publish(E())

    assert seen == [E()]


@pytest.mark.asyncio
async def test_a_plain_def_listener_that_returns_a_coroutine_fails() -> None:
    """Nothing awaits the coroutine, so the work it stands for would be lost in silence."""
    ran: list[E] = []

    async def work(evt: E) -> None:
        ran.append(evt)

    @listener
    def handler(evt: E) -> Any:
        return work(evt)

    with pytest.raises(TypeError, match="async def") as excinfo:
        await publish(E())

    assert "handler" in str(excinfo.value)
    assert ran == []


# ---------------------------------------------------------------------------
# publish — what is not an event
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("sync", [False, True], ids=["publish", "publish_sync"])
def test_publishing_the_event_class_says_what_to_write(sync: bool) -> None:
    @listener
    async def handler(evt: E) -> None: ...

    name = "publish_sync" if sync else "publish"
    with pytest.raises(TypeError) as excinfo:
        publish_sync(E) if sync else asyncio.run(publish(E))

    message = str(excinfo.value)
    assert message.startswith(f"{name}() needs an event instance, got the class 'E'")
    assert f"{name}(E(...))" in message


@pytest.mark.parametrize("sync", [False, True], ids=["publish", "publish_sync"])
def test_publishing_none_is_an_error(sync: bool) -> None:
    with pytest.raises(TypeError, match="needs an event instance, got None"):
        publish_sync(None) if sync else asyncio.run(publish(None))


@pytest.mark.parametrize("sync", [False, True], ids=["publish", "publish_sync"])
@pytest.mark.parametrize("value", [{"order_id": 1}, "order-1", [1], 1, object()])
def test_publishing_a_plain_value_that_no_listener_takes_is_an_error(
    value: Any, sync: bool
) -> None:
    @listener
    async def handler(evt: E) -> None: ...

    name = "publish_sync" if sync else "publish"
    with pytest.raises(TypeError) as excinfo:
        publish_sync(value) if sync else asyncio.run(publish(value))

    message = str(excinfo.value)
    assert message.startswith(f"{name}() needs an event instance, got a value of type ")
    assert type(value).__name__ in message
    assert "@event" in message


def test_a_listener_for_a_plain_type_keeps_receiving_it() -> None:
    seen: list[dict[str, int]] = []

    @listener
    async def handler(evt: dict) -> None:  # type: ignore[type-arg]
        seen.append(evt)

    asyncio.run(publish({"order_id": 1}))

    assert seen == [{"order_id": 1}]


class OrderRow:
    """What an application holds beside its events: an ORM row, a request body."""


def _warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]


def test_publishing_an_object_of_a_class_that_is_no_event_warns_once(
    caplog: pytest.LogCaptureFixture,
) -> None:
    @listener
    async def handler(evt: E) -> None: ...

    async def publish_twice() -> None:
        await publish(OrderRow())
        await publish(OrderRow())

    asyncio.run(publish_twice())

    (warning,) = _warnings(caplog)
    assert f"{__name__}.OrderRow" in warning
    assert "no listener" in warning and "@event" in warning


@pytest.mark.parametrize("marked", [event, externalized, dataclass])
def test_an_event_that_nothing_listens_to_yet_is_published_in_silence(
    marked: Callable[[type], type], caplog: pytest.LogCaptureFixture
) -> None:
    @listener
    async def handler(evt: E) -> None: ...

    @marked
    class OrderArchived: ...

    asyncio.run(publish(OrderArchived()))

    assert _warnings(caplog) == []


def test_a_plain_class_with_a_listener_is_published_in_silence(
    caplog: pytest.LogCaptureFixture,
) -> None:
    seen: list[OrderRow] = []

    @listener
    async def handler(evt: OrderRow) -> None:
        seen.append(evt)

    asyncio.run(publish(OrderRow()))

    assert len(seen) == 1
    assert _warnings(caplog) == []


# ---------------------------------------------------------------------------
# Editor hovers
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "function",
    [event, externalized, listener, publish, publish_sync, configure, bootstrap, declare_module],
    ids=lambda function: function.__name__,
)
def test_the_example_in_a_docstring_renders_as_code(function: Callable[..., Any]) -> None:
    """Editors join the lines of a block no ``::`` introduces into one paragraph."""
    assert "::\n\n    " in (inspect.getdoc(function) or "")


# ---------------------------------------------------------------------------
# configure — static typing contract
# ---------------------------------------------------------------------------


def test_configure_declares_exactly_the_keys_it_accepts() -> None:
    from modulith.decorators import _ConfigOverrides

    accepted = {field.name for field in fields(Configuration)} - {"explicit_keys"}

    assert set(_ConfigOverrides.__annotations__) == accepted | {"disable_plugins"}


>>>>>>> 26ac8f8
# ---------------------------------------------------------------------------
# @listener — static typing contract
# ---------------------------------------------------------------------------


def _run_mypy(source: str, tmp_path: Path) -> str:
    """Return what ``mypy --strict`` prints for a user module holding ``source``.

    ``--follow-imports=silent`` keeps the assertions about the *probe*: errors
    inside ``modulith`` itself (which runs under the project's own, looser
    settings) must not leak into this file's output.
    """
<<<<<<< HEAD
    output = _mypy(
        tmp_path,
        """
            from dataclasses import dataclass

            from modulith import event, listener


            @event
            @dataclass(frozen=True)
            class Placed:
                n: int


            @listener
            async def on_placed(evt: Placed) -> None: ...


            @listener(broker_targets=["redis-streams:orders"])
            async def on_placed2(evt: Placed) -> None: ...


            async def main() -> None:
                await on_placed("nope")
                await on_placed2()
        """,
    )

    # The bare form keeps the parameter type: a str where the event goes is an error.
    assert "[arg-type]" in output, output
    # The parameterized form keeps the arity AND is itself typed.
    assert "[call-arg]" in output, output
    assert "untyped-decorator" not in output, output


def test_externalized_preserves_the_event_class_for_type_checkers(tmp_path: Path) -> None:
    """Pyright applies a class decorator's return type, so ``-> Any`` turned every
    ``@externalized`` class into ``Any``: no completion, no argument checks."""
    output = _mypy(
        tmp_path,
        """
            from modulith import externalized


            class Placed: ...


            reveal_type(externalized(Placed))
            reveal_type(externalized(target="shm:placed")(Placed))
        """,
    )

    assert output.count('Revealed type is "type[probe.Placed]"') == 2, output


def _mypy(tmp_path: Path, source: str) -> str:
    """What ``mypy --strict`` prints for ``source``."""
    pytest.importorskip("mypy")
    probe = tmp_path / "probe.py"
    probe.write_text(textwrap.dedent(source))
    result = subprocess.run(
||||||| 4145127
    pytest.importorskip("mypy")

    probe = tmp_path / "probe.py"
    probe.write_text(
        textwrap.dedent(
            """
            from dataclasses import dataclass

            from modulith import event, listener


            @event
            @dataclass(frozen=True)
            class Placed:
                n: int


            @listener
            async def on_placed(evt: Placed) -> None: ...


            @listener(broker_targets=["redis-streams:orders"])
            async def on_placed2(evt: Placed) -> None: ...


            async def main() -> None:
                await on_placed("nope")
                await on_placed2()
            """
        )
    )

    result = subprocess.run(
=======
    pytest.importorskip("mypy")
    probe = tmp_path / "probe.py"
    probe.write_text(textwrap.dedent(source))
    return subprocess.run(
>>>>>>> 26ac8f8
        [
            sys.executable,
            "-m",
            "mypy",
            "--strict",
            "--disallow-untyped-decorators",
            "--follow-imports=silent",
            "--cache-dir",
            str(tmp_path / "mypy_cache"),
            str(probe),
        ],
        cwd=Path(__file__).resolve().parent.parent,
        capture_output=True,
        text=True,
    ).stdout


def test_listener_preserves_the_handler_signature_for_type_checkers(tmp_path: Path) -> None:
    """A decorated handler must keep its own signature, not collapse to Any.

    This package ships ``py.typed``, so a decorator declared only as
    ``-> Any`` silently switches OFF type checking for every call to every
    ``@listener`` function in a user's app, and the parameterized form trips
    ``untyped-decorator`` under ``--strict``. Only a real type checker can
    observe that, so this drives mypy over a probe module.
    """
    output = _run_mypy(
        """
        from dataclasses import dataclass

        from modulith import event, listener


        @event
        @dataclass(frozen=True)
        class Placed:
            n: int


        @listener
        async def on_placed(evt: Placed) -> None: ...


        @listener(broker_targets=["redis-streams:orders"])
        async def on_placed2(evt: Placed) -> None: ...


        async def main() -> None:
            await on_placed("nope")
            await on_placed2()
        """,
        tmp_path,
    )
<<<<<<< HEAD
    return result.stdout
||||||| 4145127

    # The bare form keeps the parameter type: a str where the event goes is an error.
    assert "[arg-type]" in result.stdout, result.stdout
    # The parameterized form keeps the arity AND is itself typed.
    assert "[call-arg]" in result.stdout, result.stdout
    assert "untyped-decorator" not in result.stdout, result.stdout
=======

    # The bare form keeps the parameter type: a str where the event goes is an error.
    assert "[arg-type]" in output, output
    # The parameterized form keeps the arity AND is itself typed.
    assert "[call-arg]" in output, output
    assert "untyped-decorator" not in output, output


def test_type_checkers_see_event_classes_and_configure_keys(tmp_path: Path) -> None:
    output = _run_mypy(
        """
        import os
        from typing import Any, assert_type

        from modulith import configure, event, externalized


        class Placed: ...


        assert_type(event(Placed), type[Placed])
        assert_type(event()(Placed), type[Placed])
        assert_type(externalized(Placed), type[Placed])
        assert_type(externalized(target="amqp:orders")(Placed), type[Placed])

        settings: dict[str, Any] = {"package": "shop"}
        configure(**settings)
        configure(
            package="shop",
            outbox="postgres",
            topology=os.environ["TOPOLOGY"],
            own_process=["billing"],
            workers={"orders": 2},
            outbox_options={"claim_batch_size": 10},
            observability=None,
            disable_plugins=["modulith.observe-shield"],
        )
        configure(outbx="postgres")  # line 28
        configure(package=3)  # line 29
        """,
        tmp_path,
    )

    errors = [line for line in output.splitlines() if ": error:" in line]
    assert len(errors) == 2, output
    assert "probe.py:28: " in errors[0] and "outbx" in errors[0], output
    assert "probe.py:29: " in errors[1] and "package" in errors[1], output


def test_type_checkers_see_events_through_the_test_fixtures(tmp_path: Path) -> None:
    output = _run_mypy(
        """
        from typing import assert_type

        from modulith.testing import ModulithTestApp, Scenario


        class Paid:
            order_id: str


        async def pay(order_id: str) -> None: ...


        def test_ok(scenario: Scenario, modulith_app: ModulithTestApp) -> None:
            paid = scenario.call(pay, "1").expect_event(Paid).within(seconds=2)
            assert_type(paid, Paid)
            step = scenario.expect_event(Paid).publish(Paid()).matching(lambda e: e.order_id == "1")
            assert_type(step.within(2), Paid)
            assert_type(modulith_app.published_events_of_type(Paid), list[Paid])
            scenario.within(2)


        def test_wrong(scenario: Scenario) -> None:
            scenario.call(pay, 1)  # line 24
            scenario.expect_event(Paid).matching(lambda e: e.order_idd == "1")  # line 25
            scenario.expect_event(Paid())  # line 26
        """,
        tmp_path,
    )

    errors = [line for line in output.splitlines() if ": error:" in line]
    assert [line.split(":")[1] for line in errors] == ["24", "25", "26"], output
>>>>>>> 26ac8f8


# ---------------------------------------------------------------------------
# @externalized — target validation
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("target", "stored"),
    [
        (" redis-streams : orders.placed ", "redis-streams:orders.placed"),
        ("redis-streams: orders.placed", "redis-streams:orders.placed"),
        ("amqp: orders:placed.eu ", "amqp:orders:placed.eu"),
    ],
)
def test_externalized_stores_whitespace_normalized_target(target: str, stored: str) -> None:
    @externalized(target=target)
    @dataclass(frozen=True)
    class Placed:
        order_id: str

    assert Placed.__modulith_broker_target__ == stored  # type: ignore[attr-defined]


@pytest.mark.parametrize(
    "target", ["", "   ", "orders", "redis-streams:", "redis-streams:  ", " :orders"]
)
def test_externalized_rejects_target_without_scheme_or_destination(target: str) -> None:
    with pytest.raises(ConfigurationError, match="scheme:destination"):

        @externalized(target=target)
        @dataclass(frozen=True)
        class Placed:
            order_id: str


@pytest.mark.parametrize(
    "target",
    [123, ["redis-streams:orders"], b"redis-streams:orders", object()],
    ids=["int", "list", "bytes", "object"],
)
def test_externalized_rejects_non_string_target(target: object) -> None:
    with pytest.raises(ConfigurationError) as excinfo:
        externalized(target=target)  # type: ignore[call-overload]

    message = str(excinfo.value)
    assert repr(target) in message
    assert "scheme:destination" in message


def test_externalized_given_a_positional_target_names_the_keyword() -> None:
    with pytest.raises(ConfigurationError) as excinfo:

        @externalized("redis-streams:orders")  # type: ignore[call-overload]
        class Placed: ...

    assert "@externalized(target='redis-streams:orders')" in str(excinfo.value)


def test_a_subclass_of_an_externalized_event_inherits_its_target() -> None:
    @externalized(target="redis-streams:orders")
    @dataclass(frozen=True)
    class Placed:
        order_id: str

    @externalized
    @dataclass(frozen=True)
    class PlacedInStore(Placed):
        store: str

    assert PlacedInStore.__modulith_broker_target__ == "redis-streams:orders"  # type: ignore[attr-defined]
