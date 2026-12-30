"""The transactional outbox plugin.

This is the technically hardest piece in modulith and the feature that
justifies the project's existence over "FastAPI plus folders." When
enabled (via outbox != "memory"), publish() calls inside a transaction
are durably stored and delivered at-least-once after commit.

Critical correctness properties:
  1. Atomic — the publication record commits with the business transaction.
     ``_store.save`` adds the row to the *bound* session, so a rollback of
     the business transaction also discards the publication.
  2. Crash-safe — process death before delivery leaves the record
     incomplete, and the retry loop picks it up once nothing holds it (the
     crash sweep on restart, then the periodic sweeps). A row
     the dead process was delivering under a lease (``claim_strategy=
     "lease"``) stays claimed until that lease expires, so it is recovered by
     the first sweep after expiry, normally within ``claim_lease_seconds``
     plus ``retry_interval_seconds`` of the crash; a ``retry_stale_seconds``
     above the lease, a slow sweep still running, or a runtime not yet
     bootstrapped make it longer. Under a lease, a fork-started descendant
     (``multiprocessing`` or ``ProcessPoolExecutor`` child) can also keep the
     dead process's row locks: a claim or completion transaction holds them
     until it commits, so if the process dies inside one while the descendant
     holds a copy of that connection's socket, the session sits idle in its
     open transaction and every sweep skips those rows until the descendant
     exits or Postgres ends the session. ``idle_in_transaction_session_timeout``
     on the outbox's role makes Postgres end it. An advisory lock ends with
     the dead process's Postgres session. On a live host that is at once, so
     the crash sweep recovers those rows immediately. The exception is a
     descendant forked from the process, such as a fork-started
     ``multiprocessing`` or ``ProcessPoolExecutor`` child: it keeps a copy
     of the lock connection's socket, so the session and its locks outlive
     the process for as long as that descendant lives, and every sweep skips
     the row meanwhile. An orphaned ``ProcessPoolExecutor`` worker does not
     exit on its own, so it must be killed to free the locks. Start such
     children with the ``spawn`` or ``forkserver`` method, which does not
     inherit the connection. After a
     host loss or a network partition the lock ends only when Postgres
     drops the dead session through TCP keepalive (``tcp_keepalives_*``,
     about 2 h with stock Linux defaults).
  3. At-least-once — a listener may be called more than once if delivery
     completes but completion-marking fails. Listeners must be idempotent.
  4. Non-reentrant *within a process* — the after-commit dispatch task and the
     crash-recovery sweep never run two concurrent attempts for the same row
     in one process (the ``_inflight_ids`` guard below). Across processes
     (the process-per-module topology), delivery is at-least-once and two
     workers' retry loops CAN dispatch the same row concurrently. With
     ``claim_strategy="lease"`` (default) or ``"advisory_lock"``, the store's
     claim/lock fencing closes that cross-process window for the retry sweep.
     ``claim_strategy="none"`` opts out of that fencing (SKIP LOCKED
     narrows but does not close it) — which is why property #3 still holds
     and listeners must be idempotent under that mode.

Reference implementation: Spring Modulith's Event Publication Registry. We
mirror its semantics, including completion modes (update / delete / archive).

Two deliberate design decisions keep this plugin storage-agnostic, so that it
only ever calls the ``PublicationStore``:

  * **Persistence runs in async code, driven by the runtime** — not inside
    the synchronous ``modulith_before_event_published`` pluggy hook. pluggy
    hooks cannot ``await``, but ``PublicationStore.save`` is async, so the
    runtime calls ``await outbox.persist(event)`` when the outbox owns
    dispatch (see ``Runtime.publish``). ``modulith_before_event_published``
    stays the validation/enrichment slot the SPEC describes.
  * **session.info bookkeeping lives in the adapter's ``save``**, not here —
    ``session.info`` is SQLAlchemy-specific, so a storage-agnostic plugin
    must not touch it. The plugin just builds records and calls ``save``.

The dead-letter decision is plugin-side: ``PublicationStore`` exposes only
five methods (no ``mark_failed``), so ``save`` is an upsert-by-id used to
persist a failed attempt's ``attempt_count``/``last_error``, and a record
is "dead-lettered" once ``attempt_count`` reaches the threshold. The retry
loop skips such records; ``status`` counts them separately.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import inspect
import logging
import math
import sys
import threading
import time
import weakref
from collections.abc import AsyncIterator, Callable, Iterator, Mapping
from contextvars import Context, ContextVar, Token, copy_context
from datetime import UTC, datetime, timedelta
from typing import Any, Generic, Literal, NamedTuple, TypeVar, overload
from uuid import UUID, uuid4

from modulith import EventPublication, PublicationStore, hookimpl
from modulith._claims import (
    BROKER_ROUTE_LISTENER_PREFIX,
    DEFAULT_CLAIM_BATCH_SIZE,
    DEFAULT_CLAIM_LEASE_SECONDS,
    DEFAULT_CLAIM_STRATEGY,
    VALID_CLAIM_STRATEGIES,
    LockConnectionTimeout,
)
from modulith._error_text import error_text, storable_text
from modulith.adapters._shm_types import ShmStoreFullError
from modulith.brokers import _split_broker_target
from modulith.config import (
    MAX_CLAIM_LEASE_SECONDS,
    ConfigurationError,
    validate_renamed_listeners,
)
from modulith.event_bus import attempt_note, invoke_listener, listener_exc_info, wait_text
from modulith.serializers import JsonEventSerializer, _event_type_name

logger = logging.getLogger("modulith.outbox")

# The broker WIRE serializer. The wire format is fixed JSON: the worker
# consumer and the direct (non-durable) publish path both speak
# JsonEventSerializer, so the durable path must put the same bytes on the
# wire. The *configured* outbox serializer (``configure(serializer=...)``)
# governs STORAGE of local-listener publication rows only — a binary storage
# serializer (Avro, Protobuf, pickle) must not leak onto the wire, where the
# consumer would dead-letter every event as poison.
_WIRE_SERIALIZER = JsonEventSerializer()

# The current transaction's session. Private, and deliberately absent from
# ``__all__``: the supported way to bind and release one is
# ``modulith.builtin.outbox.bind_session`` / ``unbind_session``,
# which restore the previous value on exit so nested binds don't clobber the
# outer session. The plugin only reads this to decide whether a publish is
# transactional; the adapter's ``save`` uses it to enlist the record. Read it
# through ``_bound_session()``: ``bind_session`` stores a ``_SessionBinding``
# holder rather than the session itself.
_current_session: ContextVar[Any | None] = ContextVar("_modulith_current_session", default=None)


class _SessionBinding:
    """Mutable holder ``bind_session`` puts in ``_current_session``.

    A task created inside the bound scope copies the context and so shares
    this very object. ``unbind_session`` calls ``end``, which ends the
    binding for those tasks too: their later publishes take the unbound path
    instead of enlisting in a session nobody will commit again.

    The session is held weakly for the same reason: once its owner has dropped
    it nobody can commit it, so a binding that ``unbind_session`` never ended
    must not keep it alive to swallow the context's later publishes. A wrapper
    of the application's around a session is held until the binding ends: the
    code that commits may hold the session inside it, and not the wrapper.
    """

    __slots__ = ("_session", "ended", "previous")

    def __init__(self, session: Any, previous: Any | None) -> None:
        self._session: Callable[[], Any | None]
        if any(cls.__module__.partition(".")[0] == "sqlalchemy" for cls in type(session).__mro__):
            self._session = weakref.ref(session)
        else:
            self._session = lambda: session
        self.ended = session is None  # bind_session(None): nothing is bound
        # The value ``_current_session`` held before this bind: ``unbind_session``
        # follows these links to find the holder a token's bind created.
        self.previous = previous

    @property
    def session(self) -> Any | None:
        return None if self.ended else self._session()

    def end(self) -> None:
        self.ended = True
        self._session = lambda: None


def _bound_session() -> Any | None:
    """The session bound to the current context, or None if unbound or the
    binding has ended."""
    value = _current_session.get()
    if isinstance(value, _SessionBinding):
        return value.session
    return value


def _has_open_bind() -> bool:
    """True after a ``bind_session`` that ``unbind_session`` has not ended,
    also once the session it bound is gone."""
    value = _current_session.get()
    return not value.ended if isinstance(value, _SessionBinding) else value is not None


def _refuse_a_bind_the_route_cannot_see() -> None:
    """Raise when ``bind_session`` runs in the setup of a ``def`` dependency
    with ``yield``.

    FastAPI sends that setup, the route and the teardown to a worker thread
    one by one, each in its own copy of the request's context, so the route
    would publish unbound. The setup shows as a generator context manager that
    a thread pool entered, where a ``with`` statement would have.
    """
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        pass
    else:
        return  # an event loop's thread, not a pool's
    frame = sys._getframe(2)
    while (caller := frame.f_back) is not None:
        if (
            frame.f_code.co_name == "__enter__"
            and frame.f_globals.get("__name__") == "contextlib"
            and caller.f_globals.get("__name__", "").partition(".")[0] in ("anyio", "concurrent")
        ):
            raise ConfigurationError(
                "bind_session() was called in a `def` dependency with `yield`. FastAPI runs "
                "that dependency in another context than the route, so the route's events "
                "would skip the outbox: they would be delivered before the commit, even when "
                "the transaction rolls back. Declare the dependency with `async def` (its "
                "body can stay as it is, also for a sync Session), or leave the bind out of "
                "it and write `with transaction(session):` in the route "
                "(from modulith.builtin.outbox import transaction)."
            )
        frame = caller


def bind_session(session: Any) -> Any:
    """Bind a SQLAlchemy session to the current context.

    ``transaction`` does this for you, together with the commit and the
    unbind, and cannot be wired wrongly: prefer it. Use ``bind_session`` where
    something else owns the commit.

    Call at the start of a transaction so publish() finds the session via
    ``_current_session``. Returns the contextvar token; pass it to
    ``unbind_session`` when the transaction ends::

        async def place_order(order_id: str) -> None:
            async with async_session_maker() as session:
                token = bind_session(session)
                try:
                    session.add(Order(id=order_id))
                    await publish(OrderPlaced(order_id=order_id))
                    await session.commit()
                finally:
                    unbind_session(token)

    Commit before the route returns, as ``place_order`` does. FastAPI runs a
    ``yield`` dependency's teardown after the response is sent, so a commit
    there can fail after the client has already received a 200.

    A publish while bound joins the session's open transaction (autobegun if
    needed) and is delivered only when a later ``commit()`` covers it. A
    transaction that ends uncommitted (rollback, or the session closing)
    discards its publications and logs a WARNING naming their event types.

    A task created with ``asyncio.create_task`` inside the bound scope shares
    the binding until ``unbind_session``: its publishes before then enlist in
    this session under the same rule, and its publishes after then take the
    unbound path (direct dispatch, no outbox row).

    ``bind_session(None)`` steps out of the binding around it: until its token
    is unbound, publishes take the unbound path.

    Raises ``TypeError`` for an object the bound store cannot save through,
    such as a connection or a sessionmaker, and ``ConfigurationError`` in the
    setup of a ``def`` dependency with ``yield``, whose context the route
    never sees. An ``async def`` dependency works, for a sync session too.
    """
    if session is not None:
        check = getattr(_store, "check_session", None)
        if check is not None:
            check(session)
        _refuse_a_bind_the_route_cannot_see()
    return _current_session.set(_SessionBinding(session, _current_session.get()))


def unbind_session(token: Any) -> None:
    """Undo a ``bind_session`` call, restoring whatever was bound before it.

    Call with the token ``bind_session`` returned, once the request/
    transaction it was bound for ends. Restores the *previous* binding
    (``None`` at the outermost scope, or an outer session if this bind was
    nested inside one) rather than unconditionally clearing it — the same
    guarantee ``contextvars.ContextVar.reset()`` gives, which this wraps.
    The binding that token's ``bind_session`` call created ends for every task
    that inherited it, even when a later bind is still open: that later
    binding is left bound.

    Unbinding neither commits nor discards: publications enlisted since the
    last commit are still delivered if the session commits afterwards, and
    are discarded, with a WARNING, if it closes or rolls back instead.
    """
    newest = _current_session.get()
    try:
        _current_session.reset(token)
    except ValueError:
        raise ValueError(
            "unbind_session() ran in another context than the bind_session() that returned "
            "this token, so publishes between the two may not have seen the session and "
            "skipped the outbox. Bind and unbind in the same function, or use "
            "`transaction(session)` around the work that publishes."
        ) from None
    before = None if token.old_value is Token.MISSING else token.old_value
    binding = newest
    while isinstance(binding, _SessionBinding):
        if binding.previous is before:
            binding.end()
            return
        binding = binding.previous


_S = TypeVar("_S")


class transaction(Generic[_S]):
    """Save the rows a block writes and the events it publishes in one commit.

    Give it your SQLAlchemy sessionmaker; the block gets a new session::

        async def place_order(order_id: str) -> None:
            async with transaction(async_session_maker) as session:
                session.add(Order(id=order_id))
                await publish(OrderPlaced(order_id=order_id))

    The block's end commits, and only then are the events delivered. An
    exception rolls everything back, events included, and propagates. The
    session is bound for exactly as long as it is open, so no publish can miss
    it or outlive it.

    With a sync sessionmaker, write ``with`` and call ``publish_sync()``::

        with transaction(session_maker) as session:
            session.add(Order(id=order_id))
            publish_sync(OrderPlaced(order_id=order_id))

    An open session, such as the one a FastAPI dependency yields, works in
    place of the sessionmaker: ``transaction`` commits it or rolls it back and
    leaves closing it to its owner.

    Put the block in the route or in a function it calls, not in a ``yield``
    dependency: FastAPI runs a dependency's teardown after the response is
    sent, so a commit that failed there would still have answered 200. Each
    ``with`` needs its own ``transaction(...)`` call.
    """

    @overload
    def __init__(self, sessions: Callable[[], _S]) -> None: ...
    @overload
    def __init__(self, sessions: _S) -> None: ...
    def __init__(self, sessions: Any) -> None:
        self._sessions = sessions
        self._block: Any = None

    async def __aenter__(self) -> _S:
        self._block = _async_transaction(self._open("async with"))
        session: _S = await self._block.__aenter__()
        return session

    async def __aexit__(self, *exc_info: Any) -> bool | None:
        suppressed: bool | None = await self._block.__aexit__(*exc_info)
        return suppressed

    def __enter__(self) -> _S:
        self._block = _sync_transaction(self._open("with"))
        session: _S = self._block.__enter__()
        return session

    def __exit__(self, *exc_info: Any) -> bool | None:
        suppressed: bool | None = self._block.__exit__(*exc_info)
        return suppressed

    def _open(self, statement: str) -> Any:
        """The session wrapped so that leaving the wrapper closes it only when
        it was opened here."""
        if self._block is not None:
            raise RuntimeError("write transaction(...) in each `with`: one call runs one block")
        session = self._sessions
        # A session class has commit() too, and is called like a sessionmaker.
        borrowed = hasattr(session, "commit") and not isinstance(session, type)
        if not borrowed and callable(session):
            session = session()
        if not hasattr(session, "commit"):
            raise TypeError(
                "transaction() takes a sessionmaker, such as async_sessionmaker(engine), or an "
                f"open SQLAlchemy session, got {type(session).__name__}"
            )
        needed = "async with" if inspect.iscoroutinefunction(session.commit) else "with"
        if statement != needed:
            raise TypeError(
                f"use `{needed} transaction(...)` for a {type(session).__name__}, not `{statement}`"
            )
        return contextlib.nullcontext(session) if borrowed else session


@contextlib.asynccontextmanager
async def _async_transaction(opened: Any) -> AsyncIterator[Any]:
    async with opened as session:
        token = bind_session(session)
        try:
            yield session
            await session.commit()
        except BaseException:
            await session.rollback()
            raise
        finally:
            unbind_session(token)


@contextlib.contextmanager
def _sync_transaction(opened: Any) -> Iterator[Any]:
    with opened as session:
        token = bind_session(session)
        try:
            yield session
            session.commit()
        except BaseException:
            session.rollback()
            raise
        finally:
            unbind_session(token)


# Module-level state. Bound during configure().
_store: PublicationStore | None = None
_serializer: Any = None  # the EventSerializer instance
_completion_mode: str = "update"
_dead_letter_after_attempts: int = 10
_retry_interval_seconds: float = 30.0
_max_retry_backoff_seconds: float = 300.0
_retry_stale_seconds: float = 30.0
_retry_loop_enabled: bool = True
_retry_task: asyncio.Task[None] | None = None

# The (store, engine) pair Runtime.bind_configured_outbox built from
# ``outbox_url``. shutdown() disposes it; a store the application passed to
# configure() is never recorded here, so it is never disposed.
_owned_resources: tuple[Any, Any] | None = None

# Claim coordination (see modulith._claims). Bound in configure().
# Default ``"lease"``; third-party stores without ClaimingStore fall back to
# the unclaimed find_incomplete path at sweep time (capability duck-typing).
_claim_strategy: str = DEFAULT_CLAIM_STRATEGY
_claim_lease_seconds: float = DEFAULT_CLAIM_LEASE_SECONDS
_claim_batch_size: int = DEFAULT_CLAIM_BATCH_SIZE
_claim_owner: str = ""

# A dispatch renews its lease for at most this many leases, the same bound
# the brokers put on claim renewal (_MAX_LEASE_EXTENSION_FACTOR in
# modulith/adapters/_delivery_dispatch.py), so a listener that never returns
# does not hold its row forever.
_MAX_LEASE_RENEWAL_FACTOR = 10.0

# A full SHM store is backpressure: the broker route stays pending, uncharged,
# and this warning is logged at most once per interval.
_STORE_FULL_WARNING_INTERVAL_S = 60.0
_store_full_warned_at = -math.inf
_store_full_suppressed = 0

_warned_late_start = False

# Sweeps that found rows and no bootstrapped runtime to deliver them.
_unready_sweeps = 0

# Set once a sweep failed for want of the outbox tables; a sweep that works
# clears it.
_missing_schema_reported = False

# Old listener id -> the id its waiting rows go to now.
_renamed_listeners: dict[str, str] = {}

# The ``time.monotonic()`` of the last look for rows no worker takes, and the
# listeners it has reported.
_untaken_checked_at = 0.0
_untaken_reported: set[str] = set()

# Guards check-then-set access to ``_retry_task``. The module slot is
# process-global while event loops are not: the main loop and sync.py's
# persistent daemon-thread loop can race _ensure_retry_loop() from two OS
# threads, and without a threading-level lock each would spawn its own
# retry-loop task, orphaning one with no cancellation path.
_retry_task_lock = threading.Lock()

# shutdown() asks the retry loop to stop between rows instead of cancelling it
# inside a store statement: on rollback-journal SQLite, an aiosqlite statement
# cancelled mid-read leaves a closed connection that still holds its read lock
# until GC, and every later COMMIT waits out the busy timeout. A
# threading.Event, because shutdown() may run on another thread's loop.
_stop_requested = threading.Event()

# Set by shutdown() and read under ``_retry_task_lock``, so a cascading publish
# during the runtime's drain cannot start a loop after it. Only configure() and
# _reset_for_testing() clear it: shutdown is final until the next configure().
_shut_down = False

# Retry-loop tasks currently inside a sweep. Read and written only on each
# task's own loop, so shutdown() decides "cancel at once" from there.
_sweeping: set[asyncio.Task[Any]] = set()

# How long shutdown() waits for a sweep to reach a row boundary before it
# cancels the loop anyway. Container platforms commonly allow ~30 s for a
# whole shutdown (Kubernetes terminationGracePeriodSeconds, ECS stopTimeout),
# so this leaves most of that budget to the rest of the teardown.
_shutdown_grace_seconds: float = 10.0

# Publication ids currently being dispatched in THIS process. The after-commit
# dispatch task and the crash-recovery sweep can both pick up the same freshly
# committed row; this set makes a publication's delivery non-reentrant within a
# process (the cross-process case is handled by the store's row-level claim).
_inflight_ids: set[UUID] = set()

ForceRetryOutcome = Literal["retried", "failed", "held", "not_found"]

# (id, attempt_count) of rows a sweep already recorded as dead-lettered. Keyed
# on the count so a row reopened with a fresh budget is not mistaken for one.
_swept_dead_letters: set[tuple[UUID, int]] = set()

# Guards the check-then-add on ``_inflight_ids``. The non-reentrancy guarantee
# is documented at *process* granularity, but a bare set is only safe against
# interleaving on a single event loop — two loops on two OS threads (main loop
# + sync.py's daemon-thread loop) could both pass the membership check before
# either added, delivering the same publication concurrently. The lock is only
# ever held across the synchronous check+add / discard, never across an await.
_inflight_lock = threading.Lock()

# Listener-column sentinel marking a publication row as a *deferred broker
# send* rather than a local listener delivery (defined in ``_claims`` so a
# store's ``listeners`` claim filter can keep these rows claimable). The
# durable path must not hand an event to the broker inside publish() — the
# business transaction hasn't committed yet and a broker send cannot be
# un-sent on rollback — so the route is persisted as its own row (enlisted in
# the bound session, atomic with the business work) and dispatched to the
# broker after commit, with the same at-least-once retry machinery local
# listeners get. The double-underscore namespace can't collide with a real
# listener id (module-qualified qualnames never start with it).
_BROKER_ROUTE_LISTENER_PREFIX = BROKER_ROUTE_LISTENER_PREFIX

# Set in the carrier of such a row when a listener of the publisher took the
# event too, so that a broker without subscribers for it is no failure.
_OPTIONAL_ROUTE_KEY = "optional_route"


def _listener_id(handler: Any) -> str:
    return _listener_names(handler)[0]


def _listener_names(
    handler: Any, *, for_header: bool = False, for_workers: bool = False
) -> tuple[str, ...]:
    """Stable, module-qualified identity for a listener.

    ``__qualname__`` alone is not unique: two modules can each define a
    module-level ``def on_order_created`` for the same event, and the bare
    qualname would collide — one listener delivered twice, the other never.
    Qualifying with ``__module__`` disambiguates them.

    A callable instance or bound method is named after its class, so one class
    registered from two application modules would give both the same id; its
    id is prefixed with the registering module package (``orders:shared.X``)
    so each module's rows reach only that module's instance, in whichever
    worker sweeps them. A function registered in its own package keeps its
    plain qualified name. An imported helper gets the registering prefix.

    A ``functools.partial`` is named by the function it wraps (nested partials
    unwrapped): its ``repr`` embeds a memory address, which would give the row a
    different id after every restart. Prefix every imported binding, even
    in the helper's own module, so a sibling never mistakes a fresh row
    for an old unprefixed one. A shared file is its own registration site
    regardless of which worker imported it first.
    """
    from .. import runtime as _rt

    named = handler
    while isinstance(named, functools.partial):
        named = named.func
    qualname = getattr(named, "__qualname__", None)
    if qualname is None:
        return (repr(named),)
    module = getattr(named, "__module__", None)
    base = f"{module}.{qualname}" if module else qualname
    rt = _rt._runtime
    owner = rt._listener_owners.get(handler)
    source = rt._listener_sources.get(handler)
    scope = (rt._owning_module_package((source,)) or source) if source else owner
    instance = inspect.ismethod(handler) or getattr(
        handler, "__modulith_instance_listener__", False
    )
    if owner and instance:
        # A shared file creates the same logical instance on every worker.
        # Its original owner-prefixed rows still belong to that worker.
        if scope != owner:
            # Older cohosted workers imported all initializers before any
            # manifest. An instance first seen through a manifest today may
            # have belonged to a different initializer then. Do not apply
            # that historical name to either a row or an acknowledgement.
            if handler in rt._manifest_imports and (rt._cohosted_modules or for_workers):
                return (f"{scope}:{base}",)
            return (f"{scope}:{base}", f"{owner}:{base}")
        return (f"{owner}:{base}",)
    package = rt.config.package if rt.config else None
    if source and (owner or (package and (source == package or source.startswith(f"{package}.")))):
        wrapped = getattr(handler, "__modulith_sync_wrapped__", handler)
        # The app root owns no module. Its imported helpers are still
        # independent bindings, even when defined under the same app prefix.
        imported = not base.startswith(f"{scope}.") if owner else module != source
        if instance or isinstance(wrapped, functools.partial) or imported:
            # A worker imports its own manifest only. A helper from a sibling
            # may also be the sibling's current, unprefixed listener. Without
            # discovery its absence from this bus is no proof to the contrary.
            # An old broker header still spells the helper's name this way.
            home = rt._owning_module_package((module or "",))
            if for_workers and home and owner and home != owner:
                # Full discovery loaded both manifests. An isolated worker
                # cannot rule out a current listener in the helper's module.
                separate = rt.config.own_process if rt.config else ()
                if not separate or any(p.rpartition(".")[2] in separate for p in (home, owner)):
                    return (f"{scope}:{base}",)
            if (
                not for_header
                and home
                and rt._hosted_module
                and home not in (rt._hosted_module, *rt._cohosted_modules)
                and not any(info.package == home for info in rt.modules)
            ):
                return (f"{scope}:{base}",)
            return (f"{scope}:{base}", base)
    return (base,)


def _foreign_to_this_worker(listener_id: str | None, event_type: str | None = None) -> bool:
    """True for the rows of a listener a sibling process-topology worker owns.

    Workers share one outbox table, but each dispatches only its own module's
    listeners. A sweep that claimed a sibling's row must hand it back
    untouched: dispatching it here would find no handler and charge the row
    an attempt, pushing it toward dead-letter before its owner delivers it.
    Broker-route rows carry no listener and any worker may send them.
    """
    from .. import runtime as _rt

    listener_id = listener_id or ""
    rt = _rt._runtime
    if rt._hosted_module is None or listener_id.startswith(_BROKER_ROUTE_LISTENER_PREFIX):
        return False
    bus = rt.event_bus
    if bus is None:
        return True
    if event_type is None:
        return listener_id not in _local_listener_ids()
    for registered in bus.registered_event_types():
        if _event_type_name(registered) == event_type:
            return _listener_bindings(registered).get(listener_id) is None
    # An unknown event under a current local id still goes through the
    # dispatcher's allowlist failure. A legacy alias alone proves nothing
    # about ownership of an event this worker has never imported.
    return not any(
        listener_id == _listener_id(handler)
        for registered in bus.registered_event_types()
        for handler in rt.local_listeners(bus.listeners_for(registered))
    )


def _listener_bindings(event_type: type, *, for_workers: bool = False) -> dict[str, Any]:
    """Index one event's local handlers by stored id. None marks a collision."""
    from .. import runtime as _rt

    rt = _rt._runtime
    bus = rt.event_bus
    assert bus is not None
    handlers = bus.listeners_for(event_type)
    names = {h: _listener_names(h, for_workers=for_workers) for h in handlers}
    current = {ids[0] for ids in names.values()}
    bindings: dict[str, Any] = {}
    for handler in rt.local_listeners(handlers):
        for key in names[handler]:
            alias = key != names[handler][0]
            # An alias must never claim a sibling's current function or
            # take precedence over an explicit operator mapping.
            if alias and (key in current or key in _renamed_listeners):
                continue
            other = bindings.setdefault(key, handler)
            if other is handler:
                continue
            if alias or getattr(other, "__modulith_sync_wrapped__", other) is not getattr(
                handler, "__modulith_sync_wrapped__", handler
            ):
                bindings[key] = None
    bindings.update(
        {
            old: bindings[new]
            for old, new in _renamed_listeners.items()
            if old not in bindings and new in bindings
        }
    )
    return bindings


class _ListenerFilter(NamedTuple):
    """Store-side equivalent of the event checks in _foreign_to_this_worker."""

    registered: frozenset[str]
    bindings: frozenset[tuple[str, str]]
    current: frozenset[str]

    @property
    def ids(self) -> frozenset[str]:
        """Fallback for stores that accept only a collection of listener ids."""
        return frozenset(name for _, name in self.bindings)


def _listener_filter(*, for_workers: bool = False) -> _ListenerFilter:
    from .. import runtime as _rt

    bus = _rt._runtime.event_bus
    assert bus is not None
    registered: set[str] = set()
    bindings: set[tuple[str, str]] = set()
    current: set[str] = set()
    for event_type in bus.registered_event_types():
        event = _event_type_name(event_type)
        registered.add(event)
        handlers = _listener_bindings(event_type, for_workers=for_workers)
        bindings.update((event, name) for name, handler in handlers.items() if handler is not None)
        local = _rt._runtime.local_listeners(bus.listeners_for(event_type))
        current.update(_listener_id(h) for h in local)
    return _ListenerFilter(frozenset(registered), frozenset(bindings), frozenset(current))


def _local_listener_ids(*, for_workers: bool = False) -> frozenset[str]:
    return _listener_filter(for_workers=for_workers).ids


def _renaming_advice(listener_id: str, new_id: str = "<its new id>") -> str:
    """How to hand the rows of a listener nobody registers to another one."""
    tried = _renamed_listeners.get(listener_id)
    if tried is not None:
        return (
            f"renamed_listeners sends {listener_id!r} to {tried!r}, which this process does not "
            "register either: check that name under [tool.modulith.outbox_options]"
        )
    return (
        f'If it was renamed or moved, set renamed_listeners = {{ "{listener_id}" = "{new_id}" }} '
        "under [tool.modulith.outbox_options] and restart"
    )


def _require_distinct_listener_ids(event_type: type, handlers: list[Any]) -> None:
    """Refuse to persist rows under a listener id two handlers share.

    Two instances of one callable class, or bound methods of two instances,
    can collide this way. Delivery must reject the same ambiguity on old rows.
    """
    seen: dict[str, Any] = {}
    for handler in handlers:
        target = getattr(handler, "__modulith_sync_wrapped__", handler)
        listener_id = _listener_id(handler)
        other = seen.setdefault(listener_id, target)
        if other is not target:
            raise ConfigurationError(
                f"listeners {other!r} and {target!r} for {event_type.__qualname__} share "
                f"the outbox listener id {listener_id!r}, so durable delivery cannot "
                "tell them apart. Register each as a distinct class or module-level "
                "function: the stored id is the handler's module-qualified name."
            )


# ---------------------------------------------------------------------------
# Plugin initialization
# ---------------------------------------------------------------------------


def _resolve_dead_letter_threshold(store: Any, configured: int | None) -> int:
    """Unify the plugin's dead-letter threshold with the store's own.

    A store MAY duck-type expose ``dead_letter_after_attempts`` (e.g.
    ``PostgresPublicationStore`` writes an ``is_dead_lettered`` flag from ITS
    OWN threshold at ``save()`` time) plus a ``dead_letter_after_attempts_
    explicit`` marker. Stores without either attribute (the in-memory test
    double, third-party stores with no threshold of their own) simply defer
    entirely to this plugin's value.

    Precedence: if BOTH sides were explicitly set and disagree, that is a
    genuine misconfiguration — fail loudly here rather than silently picking
    one and leaving the store's ``is_dead_lettered`` flag and the plugin's own
    skip-check disagreeing on which rows are dead. If only one side is
    explicit, that value wins and is pushed onto the store so both agree.
    """
    store_value = getattr(store, "dead_letter_after_attempts", None)
    store_explicit = getattr(store, "dead_letter_after_attempts_explicit", False)
    if configured is not None and store_explicit and store_value != configured:
        raise ConfigurationError(
            "conflicting dead_letter_after_attempts: outbox.configure() got "
            f"{configured!r} but the store was constructed with {store_value!r}. "
            "Set it in exactly one place and let the other default, or set the "
            "same value in both."
        )
    if configured is not None:
        resolved = configured
    elif store_explicit and isinstance(store_value, int) and not isinstance(store_value, bool):
        resolved = store_value
    else:
        resolved = 10
    if resolved < 1:
        # 0 or negative would make every record — including never-attempted
        # crash-recovered ones — count as already dead-lettered: the sweep
        # would skip them all forever, silently blackholing publications.
        raise ValueError(f"dead_letter_after_attempts must be >= 1, got {resolved!r}")
    if hasattr(store, "dead_letter_after_attempts"):
        store.dead_letter_after_attempts = resolved
    return resolved


def configure(
    store: PublicationStore,
    serializer: Any,
    *,
    completion_mode: str = "update",
    dead_letter_after_attempts: int | None = None,
    retry_interval_seconds: float = 30.0,
    max_retry_backoff_seconds: float = 300.0,
    retry_stale_seconds: float = 30.0,
    start_loop: bool = True,
    claim_strategy: str = DEFAULT_CLAIM_STRATEGY,
    claim_lease_seconds: float = DEFAULT_CLAIM_LEASE_SECONDS,
    claim_batch_size: int = DEFAULT_CLAIM_BATCH_SIZE,
    renamed_listeners: Mapping[str, str] | None = None,
) -> None:
    """Wire up the outbox at startup.

    Binds the store/serializer and (when a loop is running and ``start_loop``
    is true) kicks off the background retry loop plus a one-shot crash sweep
    that retries what a previous process left incomplete, once nothing holds
    the row (see the module docstring).

    ``completion_mode`` is one of ``"update"`` (set ``completed_at``),
    ``"delete"`` (remove the row), or ``"archive"`` (move to archive). A
    record is dead-lettered once ``attempt_count`` reaches
    ``dead_letter_after_attempts``. ``None`` (the default) means "unset here";
    the effective value is unified with the store's own setting if it has one
    (see ``_resolve_dead_letter_threshold``), else defaults to 10.

    ``claim_strategy`` coordinates concurrent sweepers (see
    ``modulith._claims``): ``"lease"`` (default), ``"advisory_lock"``, or
    ``"none"``. Stores without the matching capability fall back to the
    unclaimed ``find_incomplete`` path at sweep time. ``"advisory_lock"``
    is the exception: it raises ``ConfigurationError`` for a store without
    ``supports_advisory_lock``, without ``find_by_id``, or whose own
    ``check_advisory_lock_config()`` rejects its engine.

    ``renamed_listeners`` maps the old id of a listener (its
    ``module.function`` path) to its current one, so that events saved before a
    deploy renamed or moved it are still delivered. A listener registered under
    an old id keeps its own events.

    ``start_loop=False`` binds state without starting the loop — used by
    tests that drive ``_dispatch_publication`` directly, and by callers that
    start the loop later on their own running loop.

    ``configure()`` and ``shutdown()`` are a paired lifecycle. Re-configuring
    while a previous retry loop is still alive cancels that stale task first:
    left alive, it would silently keep polling the NEW store without ever
    running the new configuration's one-shot crash sweep.
    """
    global _store, _serializer, _completion_mode
    global _dead_letter_after_attempts, _retry_interval_seconds
    global _max_retry_backoff_seconds, _retry_stale_seconds, _retry_loop_enabled
    global _claim_strategy, _claim_lease_seconds, _claim_batch_size, _claim_owner
    global _shut_down, _renamed_listeners

    given = dict(locals())
    if completion_mode not in ("update", "delete", "archive"):
        raise ValueError(
            f"completion_mode must be 'update', 'delete', or 'archive', got {completion_mode!r}"
        )
    if claim_strategy not in VALID_CLAIM_STRATEGIES:
        raise ValueError(
            f"claim_strategy must be one of {VALID_CLAIM_STRATEGIES}, got {claim_strategy!r}"
        )
    if not isinstance(claim_lease_seconds, (int, float)) or not (
        math.isfinite(claim_lease_seconds) and claim_lease_seconds > 0
    ):
        # Reject NaN, +/-inf, and non-positive leases — matching
        # config.py's _validate_outbox_options, which already does this.
        raise ValueError(
            f"claim_lease_seconds must be a positive finite number, got {claim_lease_seconds!r}"
        )
    if claim_lease_seconds > MAX_CLAIM_LEASE_SECONDS:
        raise ConfigurationError(
            f"claim_lease_seconds must be at most {MAX_CLAIM_LEASE_SECONDS} seconds (one day), "
            f"got {claim_lease_seconds!r}"
        )
    if (
        not isinstance(claim_batch_size, int)
        or isinstance(claim_batch_size, bool)
        or claim_batch_size < 1
    ):
        raise ValueError(f"claim_batch_size must be a positive integer, got {claim_batch_size!r}")
    if renamed_listeners is not None:
        validate_renamed_listeners(renamed_listeners)
    if claim_strategy == "advisory_lock" and not getattr(store, "supports_advisory_lock", False):
        raise ConfigurationError(
            "claim_strategy='advisory_lock' requires a store with "
            "supports_advisory_lock=True (Postgres pg_try_advisory_lock)"
        )
    if claim_strategy == "advisory_lock":
        if not callable(getattr(store, "find_by_id", None)):
            raise ConfigurationError(
                "claim_strategy='advisory_lock' requires a store with find_by_id: the row "
                "is re-read under its lock, and without a lookup a row a peer already "
                "delivered would be delivered again from the sweep's stale snapshot"
            )
        check_lock_config = getattr(store, "check_advisory_lock_config", None)
        if callable(check_lock_config):
            check_lock_config()
    if claim_strategy == "none":
        # Intentional contract: concurrent sweepers MAY double-dispatch.
        # Log once per configure so operators see the tradeoff.
        logger.warning(
            "outbox claim_strategy='none': concurrent sweepers may double-dispatch "
            "the same publication; listeners must be idempotent"
        )
    unfenced = claim_strategy == "none" or (
        claim_strategy == "lease" and not hasattr(store, "claim_batch")
    )
    if (
        unfenced
        and completion_mode in ("delete", "archive")
        and getattr(store, "record_attempt", None) is None
    ):
        logger.warning(
            "outbox store %s has no record_attempt, so failed attempts are recorded with "
            "save: with completion_mode=%r and no claim fencing, a duplicate delivery that "
            "fails can insert again a row another sweeper delivered and removed, and that "
            "row is delivered again until it dead-letters",
            type(store).__name__,
            completion_mode,
        )

    resolved_dead_letter = _resolve_dead_letter_threshold(store, dead_letter_after_attempts)

    _cancel_retry_task()

    with _retry_task_lock:
        _shut_down = False
    _store = store
    _serializer = serializer
    _completion_mode = completion_mode
    _dead_letter_after_attempts = resolved_dead_letter
    _retry_interval_seconds = retry_interval_seconds
    _max_retry_backoff_seconds = max_retry_backoff_seconds
    _retry_stale_seconds = retry_stale_seconds
    _retry_loop_enabled = start_loop
    _claim_strategy = claim_strategy
    _claim_lease_seconds = float(claim_lease_seconds)
    _claim_batch_size = claim_batch_size
    _renamed_listeners = dict(renamed_listeners or {})
    # Unique per configure() so two processes / reconfigs don't share an owner id.
    _claim_owner = uuid4().hex

    from .. import runtime as _rt

    _rt._runtime.remember_import_time_call(lambda: configure(**given), is_setting=True)

    if start_loop:
        _ensure_retry_loop()


def start() -> None:
    """Start the retry loop and its one-shot crash sweep on the running loop.

    Idempotent, and a no-op when no loop is running. Without a store it logs a
    WARNING when ``outbox`` names one, and otherwise does nothing.
    ``configure()`` at module import time runs before the server's event loop
    exists, so a server calls this from its ASGI startup, after
    ``modulith.bootstrap()``: every sweep skips its rows until the runtime is
    bootstrapped, so with ``start()`` alone, rows a crashed process left
    undelivered still wait for the first publish. CLI processes never call
    it, so they never sweep or dispatch.
    """
    from .. import runtime as _rt

    if _store is None:
        _rt._runtime._warn_once_if_outbox_store_missing()
        return
    _ensure_retry_loop()


def _ensure_retry_loop_for_publish() -> None:
    """Start the retry loop at a transactional publish when startup did not."""
    if not _retry_loop_enabled:
        return
    never_started = _retry_task is None
    _ensure_retry_loop()
    if never_started:
        _warn_once_of_a_late_start()


def _start_on_the_servers_loop(deadline: float | None = None) -> None:
    """Start the retry loop on the event loop a ``def`` route's server runs on.

    ``publish_sync()`` runs the publish, and so would start the retry loop, on
    a loop of its own. The deliveries that follow would run there, while the
    server's async routes use the same async engines on the server's loop, and
    an async engine works on one loop only.
    """
    if not _retry_loop_enabled or _retry_loop_alive() or "anyio" not in sys.modules:
        return
    try:
        from anyio import from_thread

        if deadline is None:
            from_thread.run_sync(_ensure_retry_loop_for_publish)
            return

        # AnyIO's run_sync waits unconditionally. Use the same worker token
        # to post a bounded callback to the asyncio server. AnyIO 4.11+
        # wraps the native loop in an EventLoopToken.
        token = getattr(getattr(from_thread, "threadlocals", None), "current_token", None)
        loop = getattr(token, "native_token", token)
        if not isinstance(loop, asyncio.AbstractEventLoop):
            return

        finished = threading.Event()
        failure: BaseException | None = None

        def start_if_current() -> None:
            nonlocal failure
            try:
                if time.monotonic() < deadline:
                    _ensure_retry_loop_for_publish()
            except BaseException as exc:
                failure = exc
            finally:
                finished.set()

        loop.call_soon_threadsafe(start_if_current, context=Context())
        # publish_sync checks the same deadline before submitting any work.
        if finished.wait(max(0, deadline - time.monotonic())) and failure is not None:
            raise failure
    except (ImportError, RuntimeError):
        pass  # not a server's worker thread: there is no other loop


def _warn_once_of_a_late_start() -> None:
    """Say that a publish, not the application's startup, started the retry loop."""
    global _warned_late_start
    if _retry_task is None or _warned_late_start:
        return
    _warned_late_start = True
    logger.warning(
        "the outbox retry loop starts only now, at the first publish: events a crashed "
        "process left undelivered had to wait for it. In a server, call "
        "modulith.bootstrap() and then outbox.start() in the lifespan. A script that "
        "only publishes can ignore this."
    )


def _ensure_retry_loop() -> None:
    """Start the retry loop + crash sweep if a loop is running and none runs.

    No-ops outside a running loop (e.g. synchronous bootstrap). The loop is
    then started lazily on the first transactional publish, which always
    happens inside a running loop.

    The check-then-create runs under ``_retry_task_lock``: without it, two
    event loops on two OS threads could both see the slot empty and each
    spawn a retry-loop task, with the single-slot module global orphaning
    the loser (no reference, no cancellation path).

    A task whose loop has since been closed (e.g. ``sync._run_nested_dispatch``
    ran a transactional publish on a throwaway loop, then closed it) is
    treated as absent rather than merely "not done" — it will never run
    another step, so the ``not _retry_task.done()`` guard alone would block
    every future retry loop for the rest of the process.

    Returns at once after ``shutdown()``, until the next ``configure()``.
    """
    global _retry_task
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return
    with _retry_task_lock:
        if _shut_down:
            return
        if _retry_loop_alive():
            return
        _stop_requested.clear()
        # Empty context: a task copies its creator's ContextVars, and this
        # call site is inside a publish (its bound session, its publish span).
        _retry_task = loop.create_task(_retry_loop(), context=Context())


def _retry_loop_alive() -> bool:
    task = _retry_task
    return task is not None and not task.done() and not task.get_loop().is_closed()


def _on_task_loop(task: asyncio.Task[Any], callback: Callable[[], object]) -> bool:
    """Run ``callback`` on ``task``'s loop: directly when that loop is the
    running one, otherwise thread-safely on its next iteration. Returns False
    when the task's loop has already closed, so ``callback`` never runs."""
    try:
        running = asyncio.get_running_loop()
    except RuntimeError:
        running = None
    if task.get_loop() is running:
        callback()
        return True
    try:
        task.get_loop().call_soon_threadsafe(callback)
    except RuntimeError:
        return False
    return True


def _running_retry_loop() -> asyncio.AbstractEventLoop | None:
    """Return the loop to which a synchronous commit can hand its deliveries."""
    task = _retry_task
    if task is not None and not task.done() and task.get_loop().is_running():
        return task.get_loop()
    return None


def _request_stop(task: asyncio.Task[Any]) -> None:
    """Ask the retry loop to stop; cancel it at once unless it is mid-sweep.

    Runs on the task's own loop, where membership in ``_sweeping`` cannot
    change underneath it. A loop sleeping between sweeps, or not yet started,
    holds no store connection, so cancelling it is safe.
    """
    _stop_requested.set()
    if task not in _sweeping:
        task.cancel()


def _cancel_retry_task() -> None:
    """Best-effort, non-blocking cancellation of the current retry task.

    Used by the synchronous teardown paths (``configure()`` replacing a live
    loop, ``_reset_for_testing()``) that cannot ``await`` the cancellation
    like ``shutdown()`` does. The task may live on another thread's loop
    (sync.py's daemon loop), so cancellation is scheduled thread-safely; a
    task whose loop is already closed has nothing left to cancel.
    """
    global _retry_task
    with _retry_task_lock:
        task = _retry_task
        _retry_task = None
    if task is None or task.done():
        return
    _on_task_loop(task, task.cancel)


# ---------------------------------------------------------------------------
# The publish-time path
# ---------------------------------------------------------------------------


@hookimpl
def modulith_before_event_published(event: Any) -> None:
    """Validation/enrichment slot (SPEC §4.1). The outbox does not persist
    here — persistence is async and is driven by ``persist`` from the runtime
    (pluggy hooks cannot ``await``). Kept so the hookspec stays exercised and
    so other plugins composing on this hook see a registered implementation.
    """


@hookimpl
def modulith_after_event_published(event: Any, publication: EventPublication) -> None:
    """Observability hook — the outbox itself does nothing here."""


def _publish_trace_context() -> dict[str, str] | None:
    """The carrier a row stores so its dispatch span can join the publish span's trace.

    Imported lazily: this module never depends on OpenTelemetry; the
    observability plugin owns that and returns None when tracing is off.
    """
    from .observability import _publish_trace_context as carrier

    return carrier()


async def persist(event: Any) -> list[EventPublication]:
    """Persist one publication per registered listener, inside the txn.

    Called by ``Runtime.publish`` when the outbox owns dispatch (a store is
    configured AND a session is bound). Each ``_store.save`` enlists the
    record in the bound session so it commits atomically with the business
    work; after commit the adapter's after-commit hook fires dispatch.

    Returns the actual persisted records (empty when the event has no
    registered listener) — the runtime wraps these in an
    ``EventPublishReceipt`` for ``modulith_after_event_published`` instead
    of fabricating a placeholder unrelated to what was really saved.
    """
    from .. import runtime as _rt

    assert _store is not None  # owns-dispatch guarantees this
    _ensure_retry_loop_for_publish()
    bus = _rt._runtime.event_bus
    if bus is None:
        return []
    handlers = _rt._runtime.local_listeners(bus.listeners_for(type(event)))
    if not handlers:
        return []
    _require_distinct_listener_ids(type(event), handlers)

    fqcn = f"{type(event).__module__}.{type(event).__qualname__}"
    payload = _serializer.serialize(event)
    if isinstance(_serializer, JsonEventSerializer):
        # dispatch deserializes with this serializer, which refuses an oversized
        # row; a custom serializer owns its own limits.
        _serializer.check_payload_size(payload, "persist")
    now = datetime.now(UTC)
    trace_context = _publish_trace_context()
    saved: list[EventPublication] = []
    for handler in handlers:
        pub = EventPublication(
            id=uuid4(),
            payload=payload,
            event_type=fqcn,
            listener=_listener_id(handler),
            published_at=now,
            trace_context=trace_context,
        )
        await _store.save(pub)
        saved.append(pub)
    return saved


async def persist_broker_route(event: Any, target: str) -> EventPublication:
    """Persist a deferred broker send for this transaction's publish.

    Called by ``Runtime.publish`` on the durable path when the event resolves
    to a broker target (cross-process topology). The route commits — or rolls
    back — atomically with the business transaction; the after-commit dispatch
    (``_dispatch_publication``) recognizes the sentinel listener id and sends
    the already-serialized payload to the broker. See
    ``_BROKER_ROUTE_LISTENER_PREFIX`` for why the send must not happen inside
    publish() itself.

    The payload is serialized with the WIRE serializer (fixed JSON),
    not the configured storage serializer — the row's payload goes to the
    broker verbatim, and the worker consumer decodes the wire format (see
    ``_WIRE_SERIALIZER``).

    Returns the persisted record — folded into the runtime's
    ``EventPublishReceipt`` alongside any per-listener records ``persist()``
    saved for the same publish.
    """
    return await _persist_broker_payload(event, target, _WIRE_SERIALIZER.serialize(event))


async def _persist_broker_payload(
    event: Any, target: str, payload: bytes, *, optional: bool = False
) -> EventPublication:
    """``persist_broker_route`` for an event already encoded with ``_WIRE_SERIALIZER``."""
    from .. import runtime as _rt

    assert _store is not None  # owns-dispatch guarantees this
    _ensure_retry_loop_for_publish()
    fqcn = f"{type(event).__module__}.{type(event).__qualname__}"
    carrier = _publish_trace_context()
    publisher = _rt._runtime.publisher_modules(event_type=type(event))
    if publisher is not None:
        # Any worker may send this row, so the publisher's modules must travel
        # with it. EventPublication has no column for it; every store keeps the
        # carrier as JSON and trace_headers ignores keys it does not know.
        carrier = {**(carrier or {}), _rt._PUBLISHER_MODULE_HEADER: publisher}
    if optional:
        carrier = {**(carrier or {}), _OPTIONAL_ROUTE_KEY: "1"}
    _WIRE_SERIALIZER.check_payload_size(payload, "persist")
    pub = EventPublication(
        id=uuid4(),
        payload=payload,
        event_type=fqcn,
        listener=_BROKER_ROUTE_LISTENER_PREFIX + target,
        published_at=datetime.now(UTC),
        trace_context=carrier,
    )
    await _store.save(pub)
    return pub


# ---------------------------------------------------------------------------
# Dispatch
# ---------------------------------------------------------------------------


def _resolve_listener(publication: EventPublication, event: Any) -> Any:
    """Find the registered handler whose id matches the publication's, or the
    id ``renamed_listeners`` replaces it with.

    Raises ``LookupError`` when there is none. Only reached for a publication
    whose event type is registered, which cannot be true without a bound bus —
    so the bus is never None here.
    """
    from .. import runtime as _rt

    bus = _rt._runtime.event_bus
    assert bus is not None and publication.listener is not None
    saved_as = publication.listener
    bindings = _listener_bindings(type(event))
    if saved_as in bindings:
        if bindings[saved_as] is not None:
            return bindings[saved_as]
        raise LookupError(
            f"more than one listener matches {saved_as!r}. {_renaming_advice(saved_as)}"
        )
    local = _rt._runtime.local_listeners(bus.listeners_for(type(event)))
    handlers = {_listener_id(handler) for handler in local}
    advice = _renaming_advice(saved_as, *(handlers if len(handlers) == 1 else ()))
    raise LookupError(
        f"no registered listener {saved_as!r} for publication {publication.id}. {advice}. "
        f"{type(event).__name__} goes to {', '.join(handlers)}"
    )


async def _complete(publication: EventPublication) -> None:
    """Apply the configured completion mode to a delivered publication.

    ``completed_at`` is stamped only AFTER the store call returns — not
    before. Setting it optimistically first (then having the store call
    fail) would leave the in-memory record looking completed while
    _record_failure went on to persist attempt_count/last_error on it: an
    inconsistent row that is simultaneously "completed" and "failed". If the
    store call below raises, the caller (_dispatch_publication) routes to
    _record_failure, which must see completed_at still None.

    Lease mode: when ``publication.claim_token`` is set and the store
    exposes ``complete_claim``, fence the write by token. A stale token
    means another sweeper already owns the row — abandon quietly without
    burning retry attempts (do not raise).
    """
    assert _store is not None
    token = publication.claim_token
    complete_claim = getattr(_store, "complete_claim", None) if token else None
    if token is not None and complete_claim is not None:
        ok = await complete_claim(publication.id, token, _completion_mode)
        if not ok:
            logger.warning(
                "stale claim token on complete for publication %s — abandoning "
                "(another sweeper owns this row)",
                publication.id,
            )
            return
        publication.completed_at = datetime.now(UTC)
        return

    if _completion_mode == "delete":
        await _store.delete(publication.id)
    elif _completion_mode == "archive":
        await _store.archive(publication.id)
    else:
        await _store.mark_complete(publication.id)
    publication.completed_at = datetime.now(UTC)


def _being_cancelled() -> bool:
    """Whether someone asked this task to stop. A ``CancelledError`` seen while
    nobody did escaped from what the task awaited: a closed client, say."""
    task = asyncio.current_task()
    return task is not None and task.cancelling() > 0


async def _observe(context: Context, hook: Callable[..., Any], **kwargs: Any) -> None:
    """Run a synchronous observer without giving it the delivery task to cancel."""

    async def call() -> None:
        context.run(hook, **kwargs)

    # The hook has no await points. Even a stop between scheduling it and
    # its first step must let it run (in particular, to close the span).
    task = asyncio.create_task(call())
    try:
        await asyncio.shield(task)
    except asyncio.CancelledError:
        if _being_cancelled():
            with contextlib.suppress(asyncio.CancelledError):
                await task
            raise


@contextlib.asynccontextmanager
async def _isolated_observers(
    scope: contextlib.AbstractContextManager[_S],
) -> AsyncIterator[tuple[Context, _S]]:
    """Keep hook state across tasks. OTel must detach in the context that attached."""
    context = copy_context()
    hooks = contextlib.ExitStack()
    outcome = context.run(hooks.enter_context, scope)
    try:
        yield context, outcome
    finally:
        await _observe(context, hooks.close)


async def _record_failure(publication: EventPublication, exc: BaseException) -> None:
    """Persist one failed delivery attempt without hiding the publication.

    Lease mode: fence the failure write with ``fail_claim`` when a claim
    token is present. A stale token means we lost the lease mid-dispatch —
    revert the in-memory attempt bump so we don't pretend the failure was
    recorded, and leave the peer claimant alone. An unclaimed row a peer
    already completed or removed is left alone the same way.
    """
    assert _store is not None
    publication.attempt_count += 1
    publication.last_error = storable_text(error_text(exc))
    publication.last_attempt_at = datetime.now(UTC)

    try:
        recorded = await _persist_failure(publication)
    except Exception:
        if publication.last_error.isascii():
            raise
        # The database's character set may be narrower than UTF-8.
        publication.last_error = ascii(publication.last_error)[1:-1][:500]
        recorded = await _persist_failure(publication)
    if not recorded:
        # Revert optimistic bump — the failure was not persisted.
        publication.attempt_count -= 1
        logger.warning(
            "failure of publication %s not recorded — abandoning (another "
            "sweeper owns, completed or removed this row)",
            publication.id,
        )
        return

    if publication.attempt_count >= _dead_letter_after_attempts:
        _log_dead_lettered(publication)


async def _persist_failure(publication: EventPublication) -> bool:
    """Write the publication's attempt state; False when a held claim was
    lost, or the row was completed or removed elsewhere.

    A claimed row goes through the token-fenced ``fail_claim`` (which also
    releases the claim); an unclaimed one through ``record_attempt`` when the
    store has it, else ``save``. ``record_attempt`` never inserts: under
    ``claim_strategy="none"`` a peer may have delivered the row and the delete
    or archive completion removed it, and ``save`` would bring it back.
    """
    assert _store is not None
    token = publication.claim_token
    fail_claim = getattr(_store, "fail_claim", None) if token else None
    if token is not None and fail_claim is not None:
        return bool(await fail_claim(publication, token))
    record_attempt = getattr(_store, "record_attempt", None)
    if record_attempt is not None:
        return bool(await record_attempt(publication))
    await _store.save(publication)
    return True


def _log_dead_lettered(publication: EventPublication) -> None:
    logger.error(
        "publication %s dead-lettered after %d attempt(s): %s (event %s, listener %s). "
        "Fix the cause, then run `modulith outbox retry %s`.",
        publication.id,
        publication.attempt_count,
        publication.last_error,
        publication.event_type,
        publication.listener,
        publication.id,
    )


async def _dead_letter_swept(publication: EventPublication) -> bool:
    """Record a swept row already at or over the threshold as dead-lettered;
    False when this process had already done so or lost the row's claim.

    Lowering ``dead_letter_after_attempts`` leaves rows over the new value
    stored as live, and a sweep that merely skipped them would see them again
    every cycle (``claim_batch`` keeps handing them back and filling its
    batch). The write lets the store flag them. A store that keeps returning
    dead-lettered rows gets one write and one error per row: a held claim is
    then just released.
    """
    assert _store is not None
    key = (publication.id, publication.attempt_count)
    if key in _swept_dead_letters:
        if publication.claim_token:
            await _renew_swept_claim(publication, 0.0)
        return False
    if not await _persist_failure(publication):
        return False
    _swept_dead_letters.add(key)
    _log_dead_lettered(publication)
    return True


@contextlib.contextmanager
def _reserve_delivery(publication_id: UUID) -> Iterator[bool]:
    """Reserve before taking or re-arming a lease, including across event loops."""
    with _inflight_lock:
        available = publication_id not in _inflight_ids
        if available:
            _inflight_ids.add(publication_id)
    try:
        yield available
    finally:
        if available:
            with _inflight_lock:
                _inflight_ids.discard(publication_id)


async def _dispatch_publication(publication: EventPublication, *, reserved: bool = False) -> None:
    """Deliver one publication to its listener and complete or fail it.

    On success: completion mode is applied (mark_complete / delete / archive).
    On failure: ``attempt_count`` is incremented, ``last_error`` recorded, the
    record re-saved (upsert) so the failure persists, and observability error
    hooks fire. The record stays incomplete for the retry loop — or is
    considered dead-lettered once it reaches the attempt threshold.
    """
    from .. import runtime as _rt

    assert _store is not None and _serializer is not None
    assert publication.event_type is not None

    with contextlib.nullcontext(True) if reserved else _reserve_delivery(publication.id) as held:
        if not held:
            return
        if (publication.listener or "").startswith(_BROKER_ROUTE_LISTENER_PREFIX):
            # A deferred broker send (see persist_broker_route) — no local
            # listener to resolve; the serialized payload goes to the wire.
            await _dispatch_broker_route(publication)
            return

        # After-commit delivery can reach this point without a sweep. Check
        # ownership before even a decoding failure can spend an attempt.
        if _foreign_to_this_worker(publication.listener, publication.event_type):
            if publication.claim_token:
                await _renew_swept_claim(publication, 0.0)
            return

        # Fail closed on unregistered event types — regardless of whether
        # ``_serializer`` was itself constructed with an allowlist. Deserializing
        # an attacker-controlled ``event_type`` (a forged outbox row) resolves and
        # instantiates ANY importable class (see JsonEventSerializer.deserialize /
        # _resolve_class), so this is the shared seam that must gate it, not
        # something left to the caller's serializer configuration.
        bus = _rt._runtime.event_bus
        registered_type_names = (
            {_event_type_name(t) for t in _rt._runtime.local_event_types(bus)}
            if bus is not None
            else set()
        )
        if publication.event_type not in registered_type_names:
            unregistered_err = ValueError(
                f"event type {publication.event_type!r} is not a registered event type "
                f"for publication {publication.id} — refusing to deserialize"
            )
            logger.warning("%s", unregistered_err)
            await _record_failure(publication, unregistered_err)
            return

        try:
            event = _serializer.deserialize(publication.payload, publication.event_type)
        except Exception as exc:
            logger.exception(
                "could not deserialize publication %s (%s) — recording failed attempt",
                publication.id,
                publication.event_type,
            )
            await _record_failure(publication, exc)
            return

        try:
            handler = _resolve_listener(publication, event)
        except LookupError as err:
            logger.warning("%s", err)
            await _record_failure(publication, err)
            return
        pm = _rt._runtime.plugin_manager

        scope = _rt._runtime._listener_scope(event, publication, from_publish=False)
        async with _isolated_observers(scope) as (observers, outcome):
            in_listener = observers.run(_rt._in_listener.set, True)
            try:
                if pm is not None:
                    await _observe(
                        observers,
                        pm.hook.modulith_on_listener_dispatch,
                        event=event,
                        listener_name=publication.listener,
                        publication=publication,
                    )
                # Isolate current_task().cancel() inside the listener. A stop
                # of this delivery still propagates through the direct await.
                await observers.run(asyncio.create_task, invoke_listener(handler, event))
            except (Exception, asyncio.CancelledError) as exc:
                outcome.exception = exc
                if isinstance(exc, asyncio.CancelledError) and _being_cancelled():
                    raise
                # The traceback once: a retry fails the same way, up to ten times.
                logger.warning(
                    "listener %s failed on %s (publication %s, %s): %s",
                    publication.listener,
                    publication.event_type,
                    publication.id,
                    _this_attempt(publication),
                    error_text(exc),
                    exc_info=listener_exc_info(exc) if publication.attempt_count == 0 else None,
                )
                try:
                    await _record_failure(publication, exc)
                finally:
                    if pm is not None:
                        await _observe(
                            observers,
                            pm.hook.modulith_on_listener_error,
                            event=event,
                            listener_name=publication.listener,
                            publication=publication,
                            exception=exc,
                        )
                return
            finally:
                observers.run(_rt._in_listener.reset, in_listener)

            try:
                await _complete(publication)
            except Exception as exc:
                # Completion-marking failed AFTER a successful delivery. Route it
                # through _record_failure like a listener failure: otherwise the
                # record stays at attempt_count == 0 forever, _backoff_elapsed
                # treats it as immediately eligible on every sweep, and it can
                # never dead-letter — unbounded duplicate listener invocations.
                # The re-invocation this schedules is the documented at-least-once
                # property #3; listeners must be idempotent.
                logger.exception(
                    "completion (%s) failed for publication %s after successful "
                    "delivery — recording the attempt so backoff and dead-lettering "
                    "still apply",
                    _completion_mode,
                    publication.id,
                )
                await _record_failure(publication, exc)


async def _dispatch_broker_route(publication: EventPublication) -> None:
    """Deliver a deferred broker send (see ``persist_broker_route``).

    Runs after commit (or from the retry loop / crash sweep). Success applies
    the configured completion mode; failure records the attempt so the retry
    loop re-sends — broker delivery gets the same at-least-once guarantee as
    local listeners, and a crash between commit and send is recovered by the
    sweep instead of losing the event for every remote consumer.
    """
    from .. import runtime as _rt
    from .observability import trace_headers

    assert publication.listener is not None  # caller matched the prefix
    target = publication.listener[len(_BROKER_ROUTE_LISTENER_PREFIX) :]
    try:
        registry = _rt._runtime.broker_registry
        scheme = _split_broker_target(target)[0]
        if registry is None or scheme not in registry.schemes():
            registered = registry.schemes() if registry is not None else []
            raise LookupError(
                f"no broker adapter registered for scheme {scheme!r} "
                f"(publication {publication.id} targeting {target!r}; "
                f"registered schemes: {registered or 'none'})"
            )
        headers = {
            "event_type": publication.event_type or "",
            "publication_id": str(publication.id),
            **trace_headers(publication.trace_context),
        }
        carrier = publication.trace_context if isinstance(publication.trace_context, dict) else {}
        publisher = carrier.get(_rt._PUBLISHER_MODULE_HEADER)
        if isinstance(publisher, str) and publisher:
            headers[_rt._PUBLISHER_MODULE_HEADER] = publisher
        try:
            # A broker cancelling its own task fails this row. Cancelling
            # the delivery still reaches the broker through the direct await.
            await asyncio.create_task(registry.publish(target, publication.payload, headers))
        except Exception as exc:
            if not (_OPTIONAL_ROUTE_KEY in carrier and _rt._nobody_subscribes(exc)):
                raise
    except ShmStoreFullError as exc:
        # No attempt is spent: the send succeeds once consumers drain the store,
        # and the row stays pending for a later sweep instead of dead-lettering.
        # The attempt time moves it behind newer rows in the sweep order, so a
        # page of such rows cannot hold every sweep back from the rest.
        _warn_store_full(target, publication, exc)
        publication.last_attempt_at = datetime.now(UTC)
        await _persist_failure(publication)
        return
    except (Exception, asyncio.CancelledError) as exc:
        if isinstance(exc, asyncio.CancelledError) and _being_cancelled():
            raise
        logger.warning(
            "broker route %s failed for publication %s (%s): %s",
            target,
            publication.id,
            _this_attempt(publication),
            error_text(exc),
        )
        await _record_failure(publication, exc)
        return
    try:
        await _complete(publication)
    except Exception as exc:
        # Same rationale as the local-listener path: a failed completion write
        # must age the record so backoff/dead-lettering engage — the broker
        # send already happened, so the retry this schedules is the documented
        # at-least-once delivery, not a lost event.
        logger.exception(
            "completion (%s) failed for broker-routed publication %s — "
            "recording the attempt so backoff and dead-lettering still apply",
            _completion_mode,
            publication.id,
        )
        await _record_failure(publication, exc)
        return
    logger.debug("routed publication %s to broker target %s", publication.id, target)


def _warn_store_full(target: str, publication: EventPublication, exc: Exception) -> None:
    global _store_full_warned_at, _store_full_suppressed
    now = time.monotonic()
    if now - _store_full_warned_at < _STORE_FULL_WARNING_INTERVAL_S:
        _store_full_suppressed += 1
        return
    suppressed, _store_full_suppressed = _store_full_suppressed, 0
    _store_full_warned_at = now
    logger.warning(
        "broker route %s cannot take publication %s: the broker store is full. It stays "
        "pending without spending an attempt and is sent again on a later sweep "
        "(%d more such sends since the last warning). %s",
        target,
        publication.id,
        suppressed,
        exc,
    )


# ---------------------------------------------------------------------------
# The retry loop
# ---------------------------------------------------------------------------


# Largest exponent ``2.0 ** n`` accepts before overflowing a float64.
_MAX_BACKOFF_EXPONENT = 1023


def _retry_schedule(publication: EventPublication) -> tuple[datetime, float] | None:
    """The ``(anchor, backoff seconds)`` a retry waits on; None when due at once.

    A never-attempted record (count 0) dispatches immediately — this is the
    crash-recovery case, where a committed-but-undelivered publication must go
    out as soon as the sweep finds it. Backoff applies only to *re*-tries:
    exponential in ``attempt_count``, capped at the configured maximum, and
    measured from the *last attempt* (not the original publish) so a
    persistently-failing record actually backs off instead of being retried on
    every sweep once it ages past the cap.
    """
    if publication.attempt_count == 0:
        return None
    anchor = publication.last_attempt_at or publication.published_at
    if anchor is None:
        return None
    if anchor.tzinfo is None:
        # The plugin always WRITES UTC-aware timestamps, but a custom store's
        # find_incomplete() may round-trip them naive (SQLite, for one, drops
        # the tz). Interpret naive as UTC instead of letting the naive/aware
        # subtraction below raise TypeError and kill the sweep.
        anchor = anchor.replace(tzinfo=UTC)
    return anchor, _backoff_seconds(publication.attempt_count)


def _backoff_seconds(attempts: int) -> float:
    # Cap the exponent BEFORE exponentiating. ``2.0 ** 1024`` overflows the
    # float range and raises OverflowError, and that raise escapes the whole
    # sweep cycle rather than skipping one row — a permanent head-of-line
    # block, since the offending row sorts first (oldest last attempt) on the
    # very next cycle. Reachable whenever ``dead_letter_after_attempts`` is set
    # high enough for a row to keep accumulating attempts past 1024. 1023 is
    # the largest non-overflowing exponent and ``2.0 ** 1023`` already dwarfs
    # any finite backoff cap, so the min() below is unchanged.
    return min(2.0 ** min(attempts - 1, _MAX_BACKOFF_EXPONENT), _max_retry_backoff_seconds)


def _this_attempt(publication: EventPublication) -> str:
    """The attempt that just failed, not recorded yet, and the latest time of the next one:
    the first sweep after the backoff that finds the row older than the staleness threshold."""
    attempt = publication.attempt_count + 1
    wait = max(_backoff_seconds(attempt), _retry_stale_seconds) + _retry_interval_seconds
    return attempt_note(attempt, _dead_letter_after_attempts, f"next try within {wait_text(wait)}")


def _backoff_schedule() -> list[float]:
    """``_backoff_seconds`` after 1, 2, ... attempts, up to the first
    that reaches the cap (or 32 entries), for a store to skip rows still
    waiting. A row past the last entry is held to it, a wait no longer than
    its own, so the store never hides a due row."""
    schedule = [_backoff_seconds(1)]
    while schedule[-1] < _max_retry_backoff_seconds and len(schedule) < 32:
        schedule.append(_backoff_seconds(len(schedule) + 1))
    return schedule


def _backoff_elapsed(publication: EventPublication) -> bool:
    """True when enough time has passed since the last attempt to retry this record."""
    schedule = _retry_schedule(publication)
    if schedule is None:
        return True
    anchor, backoff = schedule
    return (datetime.now(UTC) - anchor).total_seconds() >= backoff


def next_retry_at(publication: EventPublication) -> datetime | None:
    """When the retry sweep next considers ``publication`` due; None when due now.

    The same backoff ``_backoff_elapsed`` applies, as a timestamp instead of a
    verdict.
    """
    schedule = _retry_schedule(publication)
    if schedule is None:
        return None
    anchor, backoff = schedule
    return anchor + timedelta(seconds=backoff)


async def _sweep(older_than: timedelta) -> bool:
    """One pass: dispatch every eligible incomplete publication.

    Returns True when the store handed over a full batch and this pass moved
    some of it out of the way (``_moved_on``): more rows are probably due.

    Pre-dispatch guard: when the runtime isn't bootstrapped (startup
    ordering, or a bootstrap that is currently failing), dispatch cannot
    succeed for ANY row — no event bus to resolve listeners, no broker
    registry for routes. That is an infrastructure outage, not a poison
    message: skip the cycle WITHOUT incrementing attempts or touching
    backoff bookkeeping, so committed rows aren't burned toward the
    dead-letter threshold while the outage lasts. Genuine dispatch failures
    (listener raised, broker rejected) still record attempts and can
    dead-letter.

    The configured claim strategy selects the concurrency path:
      * lease + ClaimingStore → claim_batch, renew during dispatch, fence
      * advisory_lock + AdvisoryLockingStore → try_lock around dispatch
      * none, or missing capability → unclaimed find_incomplete path
    """
    from .. import runtime as _rt

    assert _store is not None

    runtime_ready = _rt._runtime.event_bus is not None
    if _claim_strategy == "lease" and hasattr(_store, "claim_batch"):
        return await _sweep_lease(older_than, runtime_ready=runtime_ready)
    if _claim_strategy == "advisory_lock" and hasattr(_store, "try_lock_publication"):
        return await _sweep_advisory(older_than, runtime_ready=runtime_ready)
    return await _sweep_unclaimed(older_than, runtime_ready=runtime_ready)


# The most rows a store whose ``find_incomplete`` takes no ``limit`` is expected
# to return at a time.
_PAGE_SIZE = 100


def _full_page(pending: list[EventPublication]) -> bool:
    return len(pending) >= min(_claim_batch_size, _PAGE_SIZE)


def _moved_on(publication: EventPublication, attempts_before: int) -> bool:
    """Whether a delivery took the row out of the way of those behind it:
    completed, or tried for the first time and now waiting for its backoff.

    Later failures do not count, so a batch of rows that only ever fail is
    retried at the interval's pace.
    """
    return publication.completed_at is not None or (
        attempts_before == 0 and publication.attempt_count > 0
    )


def _report_unready_runtime(count: int) -> None:
    """Log rows that wait for ``bootstrap()``: at INFO the first time, when it
    may be about to run, and as one WARNING once an interval has passed."""
    global _unready_sweeps
    _unready_sweeps += 1
    logger.log(
        logging.WARNING if _unready_sweeps == 2 else logging.INFO,
        "outbox sweep: %d saved event(s) wait for modulith to start, and no attempt is spent "
        "on them meanwhile. Call modulith.bootstrap() before outbox.start() in the server's "
        "lifespan; otherwise they wait for the first publish",
        count,
    )


def _hosted_listeners(*, runtime_ready: bool) -> dict[str, Any]:
    """Only a process-per-module worker narrows the store's sweep."""
    from .. import runtime as _rt

    if not runtime_ready or _rt._runtime._hosted_module is None:
        return {}
    hosted = _listener_filter()
    return {"listeners": hosted.ids, "listener_filter": hosted}


async def _find_pending(older_than: timedelta, *, runtime_ready: bool) -> list[EventPublication]:
    """``find_incomplete`` for this process's due rows, ``claim_batch_size`` at
    most. A page of a store that does not take ``listeners`` or
    ``backoff_seconds`` may hold only a sibling worker's rows, or rows still
    waiting, which the sweep skips."""
    assert _store is not None
    return await _store.find_incomplete(
        older_than,
        **_optional_kwargs(
            _store.find_incomplete,
            **_hosted_listeners(runtime_ready=runtime_ready),
            limit=_claim_batch_size,
            backoff_seconds=_backoff_schedule(),
        ),
    )


async def _sweep_unclaimed(older_than: timedelta, *, runtime_ready: bool) -> bool:
    """Unclaimed find_incomplete path (claim_strategy=none or no capability)."""
    pending = await _find_pending(older_than, runtime_ready=runtime_ready)
    if pending and not runtime_ready:
        _report_unready_runtime(len(pending))
        return False
    progressed = False
    for pub in pending:
        if _stop_requested.is_set():
            return False
        if _foreign_to_this_worker(pub.listener, pub.event_type):
            continue
        if pub.attempt_count >= _dead_letter_after_attempts:
            progressed |= await _dead_letter_swept(pub)
            continue
        if not _backoff_elapsed(pub):
            continue
        attempts = pub.attempt_count
        await _dispatch_publication(pub)
        progressed |= _moved_on(pub, attempts)
    return progressed and _full_page(pending)


async def _renew_swept_claim(publication: EventPublication, lease_seconds: float) -> bool:
    """Report a failed renewal without stranding the rest of the batch."""
    assert _store is not None and publication.claim_token
    try:
        renew = _store.renew_claim  # type: ignore[attr-defined]
        return bool(
            await renew(
                publication.id,
                publication.claim_token,
                lease_seconds,
                **_optional_kwargs(renew, for_dispatch=lease_seconds > 0),
            )
        )
    except Exception:
        logger.warning(
            "outbox sweep: %s publication %s failed",
            "releasing" if lease_seconds <= 0 else "re-arming the lease on",
            publication.id,
            exc_info=True,
        )
        return False


_releasing_on_stop = ContextVar("modulith_releasing_on_stop", default=False)


async def _release_claim(store: Any, publication_id: UUID, token: str) -> None:
    """Release only this token, even if another cancellation arrives during cleanup."""
    from ..adapters._delivery_dispatch import _wait_for_store_task

    # Shield the write from repeated cancellation, but keep the database's
    # short shutdown timeout. The new task's cancelling() count starts at zero.
    context = copy_context()
    context.run(_releasing_on_stop.set, _being_cancelled())
    release = asyncio.create_task(store.renew_claim(publication_id, token, 0.0), context=context)
    cancelled = await _wait_for_store_task(release)
    try:
        release.result()
    except (Exception, asyncio.CancelledError):
        logger.warning(
            "could not release publication %s; it is delivered again once its lease expires",
            publication_id,
            exc_info=True,
        )
    if cancelled is not None:
        raise cancelled


async def _release_claims(
    store: Any, publications: list[EventPublication], *, exclude_ids: frozenset[UUID] | None = None
) -> None:
    """Finish the undispatched suffix before propagating a repeated stop."""
    if exclude_ids is None:
        with _inflight_lock:
            exclude_ids = frozenset(_inflight_ids)
    cancelled = None
    for pub in publications:
        if pub.claim_token and pub.id not in exclude_ids:
            try:
                await _release_claim(store, pub.id, pub.claim_token)
            except asyncio.CancelledError as exc:
                cancelled = exc
    if cancelled is not None:
        raise cancelled


@functools.cache
def _declared_parameters(func: Callable[..., Any]) -> frozenset[str]:
    try:
        parameters = inspect.signature(func).parameters.values()
    except (TypeError, ValueError):
        return frozenset()
    named = (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)
    return frozenset(p.name for p in parameters if p.kind in named)


def _optional_kwargs(method: Callable[..., Any], **candidates: Any) -> dict[str, Any]:
    """The keywords beyond the protocol's required ones that a store's
    ``claim_batch``, ``claim_publication``, ``renew_claim`` or ``find_incomplete`` names as
    parameters (see ``ClaimingStore`` and ``PublicationStore``). A signature is
    read once per function, a ``**kwargs`` store receives none of them, and a
    candidate of ``None`` is never passed."""
    declared = _declared_parameters(getattr(method, "__func__", method))
    return {
        name: value for name, value in candidates.items() if name in declared and value is not None
    }


async def _sweep_lease(older_than: timedelta, *, runtime_ready: bool) -> bool:
    """Lease mode: claim a batch, re-arm each row's lease before its turn,
    renew during dispatch, fence complete/fail. A stop request releases the
    rows not yet dispatched."""
    from ..adapters._delivery_dispatch import _wait_for_store_task

    assert _store is not None
    with _inflight_lock:
        delivering = frozenset(_inflight_ids)
    store = _store
    claim_batch = store.claim_batch  # type: ignore[attr-defined]
    pending = claim_batch(
        owner=_claim_owner,
        batch_size=_claim_batch_size,
        lease_seconds=_claim_lease_seconds,
        older_than=older_than,
        **_optional_kwargs(
            claim_batch,
            exclude_ids=delivering,
            **_hosted_listeners(runtime_ready=runtime_ready),
            backoff_seconds=_backoff_schedule(),
        ),
    )
    # Cancellation during COMMIT cannot tell us which rows we own. Let the
    # transaction settle, then return its tokens before propagating the stop.
    claim: asyncio.Task[list[EventPublication]] = asyncio.create_task(pending)
    cancelled = await _wait_for_store_task(claim)
    if cancelled is not None:
        if not claim.cancelled() and claim.exception() is None:
            await _release_claims(store, claim.result(), exclude_ids=delivering)
        raise cancelled
    claimed = claim.result()
    first_pending = 0
    try:
        if claimed and not runtime_ready:
            _report_unready_runtime(len(claimed))
            return False
        progressed = False
        for index, pub in enumerate(claimed):
            first_pending = index
            if _stop_requested.is_set():
                return False
            if _foreign_to_this_worker(pub.listener, pub.event_type):
                # A custom store may filter only on listener id. A sibling
                # can own the same historical spelling for a different event.
                if pub.claim_token:
                    await _renew_swept_claim(pub, 0.0)
                continue
            if pub.attempt_count >= _dead_letter_after_attempts:
                progressed |= await _dead_letter_swept(pub)
                continue
            if not _backoff_elapsed(pub):
                if pub.claim_token:
                    await _renew_swept_claim(pub, 0.0)
                continue
            with _reserve_delivery(pub.id) as held:
                if not held:
                    # A local retry can reserve the id while our batch commits.
                    # A legacy store may also return an already-running delivery.
                    if pub.id not in delivering and pub.claim_token:
                        await _release_claim(store, pub.id, pub.claim_token)
                    continue
                # A slow head can outlive the whole batch's lease. Re-arm only
                # our token immediately before handing this row to its listener.
                if pub.claim_token and not await _renew_swept_claim(pub, _claim_lease_seconds):
                    continue
                attempts = pub.attempt_count
                # From here the dispatch owns cancellation cleanup for this row.
                first_pending = index + 1
                await _dispatch_with_lease_renewal(pub, reserved=True)
                progressed |= _moved_on(pub, attempts)
        first_pending = len(claimed)
        return progressed and len(claimed) >= _claim_batch_size
    finally:
        if first_pending < len(claimed):
            await _release_claims(store, claimed[first_pending:])


_LockConnectionTimeout = LockConnectionTimeout  # keeps the name importable from this module


async def _sweep_advisory(older_than: timedelta, *, runtime_ready: bool) -> bool:
    """Advisory-lock mode: hold a PG advisory lock through each dispatch.

    When the lock pool has no free connection within its timeout, the
    after-commit dispatches of a burst hold all of them. Waiting that timeout
    again for every remaining row would only stretch this sweep, so the
    sweep stops and the next one resumes the batch.

    A row another dispatcher holds the lock of is left to it. Each such row is
    logged at DEBUG as it is skipped, and a sweep that skipped any ends with
    one INFO line counting them."""
    pending = await _find_pending(older_than, runtime_ready=runtime_ready)
    if pending and not runtime_ready:
        _report_unready_runtime(len(pending))
        return False
    progressed = False
    skipped = 0
    for pub in pending:
        if _stop_requested.is_set():
            break
        if _foreign_to_this_worker(pub.listener, pub.event_type):
            continue
        if pub.attempt_count >= _dead_letter_after_attempts:
            progressed |= await _dead_letter_swept(pub)
            continue
        if not _backoff_elapsed(pub):
            continue
        attempts = pub.attempt_count
        try:
            if not await _dispatch_under_advisory_lock(pub):
                skipped += 1
            progressed |= _moved_on(pub, attempts)
        except _LockConnectionTimeout:
            logger.warning(
                "outbox sweep: no advisory-lock connection for publication %s "
                "within the pool timeout; leaving it and the rest of this batch "
                "to the next sweep",
                pub.id,
            )
            progressed = False  # give the lock pool the interval to recover
            break
    if skipped:
        logger.info("outbox sweep: skipped %d row(s) locked by another dispatcher", skipped)
    return progressed and _full_page(pending)


async def _dispatch_under_advisory_lock(
    publication: EventPublication, *, ignore_backoff: bool = False
) -> bool:
    """Deliver ``publication`` while holding its advisory lock; skip it when
    another dispatcher (a peer's sweep or after-commit task) holds the lock.
    ``ignore_backoff`` delivers a row still inside its retry backoff.

    Returns False when the lock was held elsewhere and the row was skipped,
    True when this call took the lock.

    ``publication`` may have been read before locking, and a peer may have
    delivered or failed the row and released its lock since, so it is re-read
    under the lock and delivered only if still pending and past its backoff.
    Both the advisory sweep and the Postgres adapter's after-commit dispatch
    route through here.

    A release that raises is logged at WARNING and does not propagate: the
    dispatch and its bookkeeping are done by then, the built-in store has
    already invalidated the lock's connection, and an error from here would
    replace the dispatch's own, record a failed dispatch and stop the sweep's
    batch.
    """
    assert _store is not None
    store_any: Any = _store  # AdvisoryLockingStore capability
    handle = await store_any.try_lock_publication(publication.id)
    if handle is None:
        logger.debug("publication %s is locked by another dispatcher; skipping it", publication.id)
        return False
    delivered = False
    try:
        finder = getattr(_store, "find_by_id", None)
        current = await finder(publication.id) if finder is not None else publication
        if (
            current is not None
            and current.completed_at is None
            and current.attempt_count < _dead_letter_after_attempts
            and (ignore_backoff or _backoff_elapsed(current))
        ):
            await _dispatch_publication(current)
            delivered = current.completed_at is not None
            # The caller judges the delivery by the row it passed in.
            _copy_attempt(current, publication)
    finally:
        try:
            await store_any.unlock_publication(handle, publication.id)
        except Exception:
            logger.warning(
                "publication %s: %s its advisory lock failed",
                publication.id,
                "delivered, but releasing" if delivered else "releasing",
                exc_info=True,
            )
    return True


async def _finished_elsewhere(publication_id: UUID) -> bool:
    """True when the store shows the row completed, or removed by the delete or
    archive completion modes. A store without ``find_by_id``, or a lookup that
    raises, reads as not finished.

    A renewal refused on a row a completion just finished is not a lost lease.
    """
    finder = getattr(_store, "find_by_id", None)
    if finder is None:
        return False
    try:
        row = await finder(publication_id)
    except Exception:
        return False
    return row is None or row.completed_at is not None


async def _dispatch_with_lease_renewal(
    publication: EventPublication, *, reserved: bool = False
) -> None:
    """Dispatch under an active lease, renewing at one-third of the lease.

    A lost lease (stale token) stops the renew loop but does not cancel
    dispatch — fencing happens in ``_complete`` / ``_record_failure``. A
    renewal that raises is logged and retried on the next interval until the
    lease it protects has expired; it never fails the delivery. Renewal stops
    ``_MAX_LEASE_RENEWAL_FACTOR`` leases after dispatch began, so the lease of
    a listener that never returns lapses and a peer's sweep reclaims the row,
    charged as an interrupted delivery.
    """
    token = publication.claim_token
    # ClaimingStore capability -- not on the base PublicationStore Protocol. Kept
    # for the whole delivery, which a test's reset of the module can interrupt.
    store: Any = _store
    if not token or not hasattr(store, "renew_claim"):
        await _dispatch_publication(publication, reserved=reserved)
        return

    stop = asyncio.Event()
    renew_interval = _claim_lease_seconds / 3.0

    async def _renew_loop() -> None:
        loop = asyncio.get_running_loop()
        lease_deadline = loop.time() + _claim_lease_seconds
        renew_until = loop.time() + _claim_lease_seconds * _MAX_LEASE_RENEWAL_FACTOR
        while True:
            try:
                await asyncio.wait_for(stop.wait(), timeout=renew_interval)
                return
            except TimeoutError:
                pass
            if loop.time() >= renew_until:
                logger.error(
                    "lease renewal for publication %s stopped after %gs with listener %s "
                    "still running -- the lease lapses, so another process's sweep may "
                    "deliver it again, charged as an interrupted delivery; this "
                    "process's sweep waits until the listener returns",
                    publication.id,
                    _claim_lease_seconds * _MAX_LEASE_RENEWAL_FACTOR,
                    publication.listener,
                )
                return
            try:
                ok = await store.renew_claim(publication.id, token, _claim_lease_seconds)
            except Exception:
                expired = loop.time() >= lease_deadline
                logger.warning(
                    "lease renewal for publication %s raised — %s",
                    publication.id,
                    "the lease has expired; stopping renewals, completion will be fenced"
                    if expired
                    else "retrying until the lease expires",
                    exc_info=True,
                )
                if expired:
                    return
                continue
            if not ok:
                if not await _finished_elsewhere(publication.id):
                    logger.warning(
                        "lost lease on publication %s during dispatch — "
                        "stopping renewals; completion will be fenced",
                        publication.id,
                    )
                return
            lease_deadline = loop.time() + _claim_lease_seconds

    renew_task = asyncio.create_task(_renew_loop())
    try:
        await _dispatch_publication(publication, reserved=reserved)
    except asyncio.CancelledError:
        if _being_cancelled():
            # A stop cancelled the listener mid-delivery. Release the row so a
            # peer takes it at once, and so its next claim does not count the
            # stop as an interrupted delivery (PostgresPublicationStore.claim_batch).
            stop.set()
            renew_task.cancel()
            await _release_claim(store, publication.id, token)
        raise
    finally:
        stop.set()
        renew_task.cancel()
        try:
            await renew_task
        except asyncio.CancelledError:
            # This may be renew_task's own expected exit, or a cancellation
            # aimed at the ENCLOSING task (e.g. outbox.shutdown()) landing at
            # this exact suspension point. Re-raise only the latter, matching
            # _polling_consumer.PollingConsumer._cancel's idiom — otherwise
            # shutdown()'s cancellation is silently discarded here and its
            # poll loop spins forever.
            if _being_cancelled():
                raise


async def _report_untaken_rows() -> None:
    """Warn, once per listener, about rows that no worker takes.

    A process-per-module worker leaves a row whose listener it does not
    register to the sibling that does. When none does, because the listener
    was renamed or removed while the row waited, each worker would leave it to
    the others for ever. A worker cannot see what its siblings register, so it
    looks for listeners with rows that nobody has touched for longer than any
    retry waits, and leaves the rows as they are: they are delivered once the
    setting names the listener that replaced theirs.
    """
    global _untaken_checked_at
    from .. import runtime as _rt

    find = getattr(_store, "find_untaken_listeners", None)
    idle = _max_retry_backoff_seconds + 10 * _retry_interval_seconds
    if (
        find is None
        or _rt._runtime._hosted_module is None
        or time.monotonic() - _untaken_checked_at < idle
    ):
        return
    _untaken_checked_at = time.monotonic()
    for listener_id, count in await find(timedelta(seconds=idle)):
        if listener_id in _untaken_reported or not _foreign_to_this_worker(listener_id):
            continue
        _untaken_reported.add(listener_id)
        logger.warning(
            "%d saved event(s) for listener %s have waited more than %.0f seconds for a process "
            "that takes them. %s. If the listener still exists, check the worker of its module",
            count,
            listener_id,
            idle,
            _renaming_advice(listener_id),
        )


async def _guarded_sweep(older_than: timedelta) -> bool:
    """Run one sweep, containing failures so the retry loop survives them.
    Returns what ``_sweep`` does, and False for one that failed.

    A transient store error (connection blip, failover) must only cost the
    one sweep it hit — without this containment it would kill the retry-loop
    task outright, permanently stalling retries for EVERY pending
    publication until the next transactional publish happened to restart it.
    A cancellation of the loop itself still propagates for clean shutdown.
    """
    global _missing_schema_reported
    try:
        more = await _sweep(older_than)
        await _report_untaken_rows()
    except (Exception, asyncio.CancelledError) as exc:
        if _being_cancelled():
            raise
        advise = getattr(_store, "missing_schema_advice", None)
        advice = advise(exc) if advise is not None else None
        if advice is None:
            logger.exception("outbox sweep failed — retrying on the next interval")
        elif not _missing_schema_reported:
            _missing_schema_reported = True
            logger.error("outbox sweep failed: %s", advice)
        return False
    _missing_schema_reported = False
    return more


async def _retry_loop() -> None:
    """Background task: poll for incomplete publications and retry them.

    On entry, runs a crash-recovery sweep (``older_than=0``) over the records
    a previous process left incomplete. A row the dead process still holds,
    under a lease (``claim_strategy="lease"``) or an advisory lock, waits:
    the first sweep that runs after the lease expires or the lock's session
    ends retries it. Then polls on the configured
    interval with a staleness threshold so freshly-published-but-not-yet-
    committed-dispatched events aren't thrashed. A sweep that found a full
    batch and got through some of it is followed by another at once, so
    ``claim_batch_size`` per interval does not cap the rate at which a backlog
    drains. Returns after the sweep in
    progress once ``shutdown()`` requests a stop; ``shutdown()`` cancels it
    while it sleeps between sweeps.
    """
    # ``_ensure_retry_loop`` starts this task in an empty context. A copy of
    # the creating call site's — a live request's bound session, its publish
    # span — would be frozen in here forever: a cascading publish() from a
    # retry-dispatched listener would enlist in that stale, already-closed
    # session and never be committed. Every dispatch this loop drives runs
    # session-less (a listener's own transactional work rebinds explicitly).
    global _untaken_checked_at
    task = asyncio.current_task()
    assert task is not None
    older_than = timedelta(0)  # crash recovery
    started = _untaken_checked_at = time.monotonic()
    try:
        while True:
            _sweeping.add(task)
            try:
                more = await _guarded_sweep(older_than)
            finally:
                _sweeping.discard(task)
            if _stop_requested.is_set():
                return
            if more:
                # Rows older than this loop are what a dead process left: due
                # now, however recent.
                elapsed = time.monotonic() - started
                older_than = timedelta(seconds=min(elapsed, _retry_stale_seconds))
                await asyncio.sleep(0)
                continue
            older_than = timedelta(seconds=_retry_stale_seconds)
            await asyncio.sleep(_retry_interval_seconds)
    except asyncio.CancelledError:
        logger.debug("outbox retry loop stopping")
        raise


async def shutdown() -> None:
    """Stop the retry loop and drain deliveries, then close resources from ``outbox_url``.

    Idempotent, and final until the next ``configure()``: a publish after it
    does not restart the retry loop. Once the loop has stopped, a store and engine that
    ``Runtime.bind_configured_outbox`` created from ``outbox_url`` are
    disposed, closing the engine's pooled connections. A store the
    application passed to ``configure()`` is never disposed: its engine
    belongs to the application. When the retry loop ran on another event loop
    than the one awaiting ``shutdown()``, such as ``publish_sync()``'s
    daemon-thread loop, the disposal runs on that loop, where its pooled
    connections were opened. If that loop is closed or stopped, or does not
    finish the disposal within ``_shutdown_grace_seconds``, the engine is left
    open and a warning says so.

    Everything in flight, a sweep's delivery and the after-commit ones, shares
    one ``_shutdown_grace_seconds`` to finish and is then cancelled. Its rows
    are released uncharged. Python cannot stop the thread of a ``def`` listener:
    it runs on after its row was released, and the process exits when it returns.
    An ``async def`` listener that swallows the cancellation is waited for here.

    See ``_stop_retry_loop`` for how the loop is stopped.
    """
    global _shut_down
    with _retry_task_lock:
        _shut_down = True
    deadline = time.monotonic() + _shutdown_grace_seconds
    # Cleanup may outlast grace. Neither delivery should have to wait for the
    # other's cleanup before it receives its own cancellation.
    draining = asyncio.create_task(_drain_store(_store, deadline))
    try:
        task_loop = await _stop_retry_loop(deadline)
    except BaseException:
        # The retry loop may still be using the engine. Leave ownership
        # intact so the next shutdown can finish stopping it.
        await draining
        raise
    try:
        await draining
    finally:
        # A replacement store can fail its drain independently of the
        # engine that the runtime opened and still needs to close.
        await _dispose_owned_resources(task_loop, max(0.0, deadline - time.monotonic()))


async def _drain_store(store: Any, deadline: float) -> None:
    """Give the active store the same deadline regardless of engine ownership."""
    waiter = getattr(store, "wait_for_dispatch", None)
    if waiter is None:
        return
    store_timeout: TimeoutError | None = None
    try:
        async with asyncio.timeout(max(0.0, deadline - time.monotonic())):
            try:
                await waiter()
            except TimeoutError as error:
                # Preserve the store's own timeout, even during cancellation cleanup.
                store_timeout = error
    except TimeoutError:
        logger.warning(
            "after-commit deliveries did not finish within the shutdown grace "
            "period. Incomplete events stay saved to be delivered again"
        )
    if store_timeout is not None:
        raise store_timeout


async def _dispose_owned_resources(
    task_loop: asyncio.AbstractEventLoop | None, drain_timeout: float
) -> None:
    """Dispose and forget the store and engine built from ``outbox_url``.

    ``task_loop`` is the loop the retry task ran on, if there was one.
    """
    global _owned_resources
    owned, _owned_resources = _owned_resources, None
    if owned is None:
        return
    from modulith.adapters.postgres_outbox import _close_engine

    store, engine = owned
    if store is not _store:
        # An application may have replaced the configured store.
        await store._drain(drain_timeout)

    async def dispose() -> None:
        # The engine before the store: until the store is disposed, its pool
        # listeners close a connection another loop opened (publish_sync()'s)
        # on that loop.
        await _close_engine(engine)
        await store._dispose_after_drain()

    if task_loop is None or task_loop is asyncio.get_running_loop():
        await dispose()
        return
    # The retry sweeps pooled their connections on task_loop, and a driver
    # such as asyncpg closes a connection only on the loop that opened it.
    if task_loop.is_running():
        future = asyncio.run_coroutine_threadsafe(dispose(), task_loop)
        try:
            await asyncio.wait_for(asyncio.wrap_future(future), _shutdown_grace_seconds)
            return
        except TimeoutError:
            pass
    logger.warning(
        "outbox shutdown could not run on the retry loop's event loop, which is closed, "
        "stopped, or did not finish the disposal within %.1f s; leaving the engine built "
        "from outbox_url open",
        _shutdown_grace_seconds,
    )


async def _wait_for_cancellation(task: asyncio.Task[None], what: str) -> None:
    """Wait for cooperative cleanup while the owner loop keeps making progress.

    A positive cancelling() count only means cancel() ran. Another callback
    could still block the loop before the listener wakes or releases its row.
    """
    owner = task.get_loop()
    if owner is asyncio.get_running_loop():
        await asyncio.wait({task})
        return
    while not task.done() and owner.is_running():
        progress = threading.Event()
        if not _on_task_loop(task, progress.set):
            break
        deadline = time.monotonic() + max(0.01, _shutdown_grace_seconds)
        while not task.done() and owner.is_running() and time.monotonic() < deadline:
            await asyncio.sleep(0.01)
        if not progress.is_set():
            break
    if not task.done():
        logger.warning(
            "%s is still pending. Its event loop stopped or is not responding during cancellation",
            what,
        )


async def _stop_retry_loop(deadline: float) -> asyncio.AbstractEventLoop | None:
    """Stop the retry loop and wait for it to finish. Idempotent.

    Returns the loop the retry task ran on, or None when there was no task.

    A loop sleeping between sweeps is cancelled at once. A loop inside a
    sweep is asked to stop instead: the store call or listener delivery in
    flight completes, the lease sweep releases its undispatched rows
    uncharged, and the loop returns. Cancelling a store call mid-statement
    can leave a SQLite read lock behind (see ``_stop_requested``). If the
    sweep has not returned within ``_shutdown_grace_seconds``, the loop is
    cancelled anyway, which re-delivers its in-flight row later.

    The module slot keeps pointing at the task until cancellation has
    actually completed: nulling it up front would open a window (cancel() only
    *requests*; the task needs another loop turn to unwind) where a
    concurrent transactional publish's ``_ensure_retry_loop()`` sees "no
    loop" and spawns a second retry task that survives shutdown entirely.

    Cross-loop safe: the retry task may live on a DIFFERENT event loop than
    the one ``shutdown()`` is awaited from — sync.py's persistent
    daemon-thread loop runs the retry task while the application's main loop
    awaits ``shutdown()`` during teardown. The stop request and any cancel
    therefore run on the task's own loop (``_on_task_loop``). Likewise
    ``await task`` on a foreign-loop task raises ("Task got Future attached
    to a different loop"), so completion is observed by polling
    ``task.done()`` instead, and only while that loop runs: the exit handler
    of ``publish_sync()`` stops its loop without closing it, and a task on a
    stopped loop never finishes. Such a task is cleared without waiting; the
    stop request stays queued on its loop in case that loop runs again.
    """
    global _retry_task
    task = _retry_task
    if task is None:
        return None
    if not task.done():
        if task.get_loop().is_closed():
            # Stranded on a closed foreign loop — it will never take another
            # step, so cancelling or waiting for it would hang forever.
            logger.warning(
                "outbox retry task was stranded on a closed event loop; "
                "clearing it without waiting for it to finish"
            )
        elif _on_task_loop(task, lambda: _request_stop(task)):
            while not task.done() and task.get_loop().is_running() and time.monotonic() < deadline:
                await asyncio.sleep(min(0.01, deadline - time.monotonic()))
            if not task.done():
                logger.warning("outbox retry loop has not stopped. Requesting cancellation")
                _on_task_loop(task, task.cancel)
                await _wait_for_cancellation(task, "outbox retry task")
    with _retry_task_lock:
        # Clear the slot only if no concurrent configure()/_ensure_retry_loop()
        # installed a fresh task while we awaited the cancellation.
        if _retry_task is task:
            _retry_task = None
    return task.get_loop()


# ---------------------------------------------------------------------------
# Maintenance APIs (used by the CLI)
# ---------------------------------------------------------------------------


async def status() -> dict[str, int]:
    """Return counts: incomplete, completed, dead-lettered.

    Counts come from the store's *unbounded* ``count_open``/
    ``count_dead_lettered`` capabilities when available — the SQL store's
    ``find_incomplete`` is capped (LIMIT 100) and must NOT be the source of
    operational counts (a 50k backlog would otherwise read as 100). Stores
    without those capabilities (the in-memory test double) fall back to
    partitioning the incomplete set by the attempt threshold. ``completed``
    comes from ``count_completed`` plus the store's optional
    ``count_archived`` (rows moved out of the primary table under
    ``completion_mode="archive"`` are gone from ``count_completed`` by
    construction, so a store using that mode must expose ``count_archived``
    for its archived rows to be counted at all). Stores that delete on
    completion report zero, which is correct for them.
    """
    assert _store is not None
    count_open = getattr(_store, "count_open", None)
    count_dead = getattr(_store, "count_dead_lettered", None)
    if count_open is not None and count_dead is not None:
        incomplete = await count_open()
        dead = await count_dead()
    else:
        pubs = await _store.find_incomplete(timedelta(0))
        incomplete = sum(1 for p in pubs if p.attempt_count < _dead_letter_after_attempts)
        dead = sum(1 for p in pubs if p.attempt_count >= _dead_letter_after_attempts)
    completed = 0
    counter = getattr(_store, "count_completed", None)
    if counter is not None:
        completed = await counter()
    archived_counter = getattr(_store, "count_archived", None)
    if archived_counter is not None:
        completed += await archived_counter()
    return {"incomplete": incomplete, "completed": completed, "dead_lettered": dead}


async def unknown_listeners() -> dict[str, int] | None:
    """Pending publications per listener id unavailable to the module
    workers, including unresolved former ids. The built-in store checks the
    listener against each publication's event type. None when we cannot tell.

    A process-per-module worker's sweep asks only for its own listeners'
    rows, so a row naming a listener no module registers any more (renamed
    without ``renamed_listeners``, removed, or of a dropped module) is never
    delivered or charged, and never dead-letters. Counted only when this
    process imported every module (bootstrapped with ``auto_discover`` on and
    hosting no module, as the CLI is) and the store has
    ``count_unknown_listeners``; otherwise None. Incomplete publications
    include them; dead-lettered rows are left out. A listener registered after
    import, such as in the app's lifespan, which the CLI never runs, counts
    here too, although the app delivers its rows.
    """
    from .. import runtime as _rt

    rt = _rt._runtime
    counter = getattr(_store, "count_unknown_listeners", None)
    if (
        counter is None
        or rt.event_bus is None
        or rt._hosted_module is not None
        or rt.config is None
        or not rt.config.auto_discover
    ):
        return None
    known = _listener_filter(for_workers=True)
    return dict(await counter(known.ids, **_optional_kwargs(counter, listener_filter=known)))


async def _status_with_listeners() -> tuple[dict[str, int], dict[str, int] | None]:
    """Read both counts before the CLI closes the store's event loop."""
    return await status(), await unknown_listeners()


def _unresolved_aliases(unknown: Mapping[str, int]) -> list[str]:
    """Explain former ids that discovery can see but workers cannot safely use."""
    from .. import runtime as _rt

    bus = _rt._runtime.event_bus
    if bus is None or not unknown:
        return []
    # An id can already work for a different event. A global rename could
    # redirect its valid rows too, so don't suggest one for these cases.
    mismatched = unknown.keys() & _local_listener_ids(for_workers=True)
    details = [
        f"Workers recognize {name!r} but cannot assign {unknown[name]} publication(s) "
        "for the stored event type. Check which events this listener handles."
        for name in sorted(mismatched)
    ]
    candidates: dict[str, set[str]] = {}
    for event_type in bus.registered_event_types():
        for handler in bus.listeners_for(event_type):
            name, *former = _listener_names(handler)
            for old in former:
                if old in unknown and old not in mismatched:
                    candidates.setdefault(old, set()).add(name)
    return details + [
        f"Workers cannot safely assign {old!r}. Confirm which listener owns all its rows "
        f"before mapping it. {_renaming_advice(old, *(names if len(names) == 1 else ()))}."
        for old, names in sorted(candidates.items())
    ]


async def force_retry(publication_id: UUID) -> ForceRetryOutcome:
    """Immediately retry a specific publication, bypassing backoff.

    The row is delivered under the fence the configured claim strategy gives
    ``retry_all_dead_lettered`` (``_dispatch_resubmitted``), and a dead-lettered
    row first gets a fresh attempt budget. Returns ``"retried"`` once the row
    was delivered here, ``"failed"`` when the delivery ran here and failed
    again (the retry loop goes on with it), ``"held"`` when the listener belongs
    to another worker or another dispatcher holds its live claim or its lock
    (or the lock pool had no free connection)
    or another retry took the dead letter first, and the row was left to it,
    and ``"not_found"`` for an unknown or already completed id.

    Uses the store's ``find_by_id`` capability (a direct point lookup) when
    available: ``find_incomplete``/``find_dead_lettered`` are both capped
    windows (LIMIT 100), so scanning them could never reach a targeted row
    sitting further back in a large backlog. Stores without ``find_by_id``
    (third-party stores implementing only the paged finders) fall back to the
    bounded scan.
    """
    _, outcome = await _force_retry(publication_id)
    if outcome == "not_found":
        logger.warning("force_retry: publication %s not found or already complete", publication_id)
    return outcome


async def _force_retry(
    publication_id: UUID,
) -> tuple[EventPublication | None, ForceRetryOutcome]:
    """``force_retry``, with the publication as the attempt left it."""
    assert _store is not None
    pub: EventPublication | None = None
    finder = getattr(_store, "find_by_id", None)
    if finder is not None:
        pub = await finder(publication_id)
        if pub is not None and pub.completed_at is not None:
            pub = None
    else:
        candidates = list(await _store.find_incomplete(timedelta(0)))
        candidates += await list_dead_lettered()
        pub = next((c for c in candidates if c.id == publication_id), None)
    if pub is None:
        return None, "not_found"
    if _foreign_to_this_worker(pub.listener, pub.event_type):
        return pub, "held"
    if _is_dead_lettered(pub) and not await _reopen(pub):
        return pub, "held"
    return pub, await _dispatch_resubmitted(pub)


async def purge_completed(older_than: timedelta) -> int:
    """Delete completed publications older than threshold; return count deleted.

    Delegates to an optional ``purge_completed`` store capability (a bulk
    delete is inherently storage-specific). Stores without it report zero.
    """
    assert _store is not None
    purger = getattr(_store, "purge_completed", None)
    if purger is None:
        return 0
    result: int = await purger(older_than)
    return result


async def list_dead_lettered() -> list[EventPublication]:
    """Return ALL publications that have exhausted their retry budget.

    Uses the store's dedicated ``find_dead_lettered`` capability when available
    (the SQL store excludes dead-letters from ``find_incomplete`` so its capped
    retry window isn't starved). Stores without it fall back to partitioning the
    incomplete set by the attempt threshold.

    Pages through the store's keyset-pagination capability
    (``find_dead_lettered(after=..., limit=...)``) so a backlog past a single
    100-row page is fully returned rather than silently truncated. A
    third-party store predating that signature — ``find_dead_lettered()``
    taking no arguments — raises ``TypeError`` on the first paginated call,
    which is caught to fall back to its single unbounded/capped result
    unchanged.
    """
    assert _store is not None
    finder = getattr(_store, "find_dead_lettered", None)
    if finder is None:
        pubs = await _store.find_incomplete(timedelta(0))
        return [p for p in pubs if p.attempt_count >= _dead_letter_after_attempts]
    results: list[EventPublication] = []
    after: tuple[datetime | None, UUID] | None = None
    page_size = 100
    while True:
        try:
            page = await finder(after=after, limit=page_size)
        except TypeError:
            return list(await finder())
        if not page:
            break
        results.extend(page)
        if len(page) < page_size:
            break
        last = page[-1]
        after = (last.published_at, last.id)
    return results


async def list_failing() -> list[EventPublication]:
    """Return ALL publications that have failed but are not yet dead-lettered.

    Pages through the store's optional ``find_failing(after=..., limit=...)``
    keyset capability, like ``list_dead_lettered``. There is no fallback: a
    store without it raises ``NotImplementedError``.
    """
    assert _store is not None
    finder = getattr(_store, "find_failing", None)
    if finder is None:
        raise NotImplementedError(f"{type(_store).__name__} does not implement find_failing")
    results: list[EventPublication] = []
    after: tuple[datetime | None, UUID] | None = None
    page_size = 100
    while True:
        page = await finder(after=after, limit=page_size)
        results.extend(page)
        if len(page) < page_size:
            return results
        last = page[-1]
        after = (last.published_at, last.id)


async def retry_all_dead_lettered() -> int:
    """Resubmit every dead-lettered publication with a fresh retry budget.

    Each record's ``attempt_count``/``last_error`` is reset before
    dispatch, so a transient failure that exhausted the budget gets a clean
    start rather than immediately re-dead-lettering. Returns the number of
    publications resubmitted. A row another retry reopened first is left to
    it and not counted.

    Each reopened row is delivered under the fence the configured claim
    strategy gives a sweep (``_dispatch_resubmitted``), so a sweep in another
    process cannot deliver it at the same time. A row a peer already holds is
    the peer's to deliver, and a row whose listener fails again goes back to
    the retry loop; both still count as resubmitted.
    """
    outcomes = [o async for _, o in _retry_dead_lettered(await list_dead_lettered())]
    return len(outcomes) - outcomes.count("not_found")


async def _retry_dead_lettered(
    dead: list[EventPublication],
) -> AsyncIterator[tuple[EventPublication, ForceRetryOutcome]]:
    """Reopen and deliver each of ``dead``, yielding every row with its outcome:
    ``"not_found"`` for one that is no longer the caller's to retry (``_reopen``)."""
    for pub in dead:
        if _foreign_to_this_worker(pub.listener, pub.event_type) or not await _reopen(pub):
            yield pub, "not_found"
        else:
            yield pub, await _dispatch_resubmitted(pub)


def _is_dead_lettered(publication: EventPublication) -> bool:
    """Whether the row is a dead letter: under the limit it died with, which the
    store flagged, or under today's."""
    return publication.is_dead_lettered or publication.attempt_count >= _dead_letter_after_attempts


async def _reopen(publication: EventPublication) -> bool:
    """Give a dead-lettered row a fresh retry budget. False when it is no
    longer the caller's to retry: another retry reopened it first, a peer
    still delivers it, or it has been delivered since.

    Goes through the store's ``reopen(publication_id)`` when it has one:
    ``save`` would insert a row the delete or archive completion removed, and
    have it delivered again."""
    assert _store is not None
    reopen = getattr(_store, "reopen", None)
    if reopen is not None and not await reopen(publication.id):
        return False
    publication.attempt_count = 0
    publication.last_error = None
    publication.is_dead_lettered = False
    if reopen is None:
        await _store.save(publication)
    return True


async def _dispatch_resubmitted(publication: EventPublication) -> ForceRetryOutcome:
    """Deliver a reopened row the way the configured claim strategy delivers a
    swept one: under a lease, under its advisory lock, or unfenced.

    ``publication`` ends up with the state the attempt left: ``"retried"`` means
    it is complete, ``"failed"`` that ``last_error`` holds the reason (or the log
    does, for a broker that was full), and ``"held"`` that nothing was attempted
    here, because a peer holds its claim or lock, or no lock connection was free.
    The retry backoff does not apply, and a claim whose lease lapsed is taken
    over without charging the delivery it cut off.
    """
    last_attempt = publication.last_attempt_at
    await _attempt_resubmitted(publication)
    if publication.completed_at is not None:
        return "retried"
    return "held" if publication.last_attempt_at == last_attempt else "failed"


async def _attempt_resubmitted(publication: EventPublication) -> None:
    assert _store is not None
    store_any: Any = _store
    if _claim_strategy == "lease" and hasattr(_store, "claim_publication"):
        claim = store_any.claim_publication
        with _reserve_delivery(publication.id) as held:
            if not held:
                return
            claimed = await claim(
                publication.id,
                owner=_claim_owner,
                lease_seconds=_claim_lease_seconds,
                **_optional_kwargs(claim, take_lapsed=True),
            )
            if claimed is not None:
                await _dispatch_with_lease_renewal(claimed, reserved=True)
                _copy_attempt(claimed, publication)
        return
    if _claim_strategy == "advisory_lock" and hasattr(_store, "try_lock_publication"):
        try:
            await _dispatch_under_advisory_lock(publication, ignore_backoff=True)
        except _LockConnectionTimeout:
            logger.warning(
                "retry-all: no advisory-lock connection for publication %s within "
                "the pool timeout; it stays reopened for the next sweep",
                publication.id,
            )
        return
    await _dispatch_publication(publication)


def _copy_attempt(source: EventPublication, target: EventPublication) -> None:
    """Carry what an attempt did to a fresh read of a row over to the caller's copy."""
    target.completed_at = source.completed_at
    target.attempt_count = source.attempt_count
    target.last_error = source.last_error
    target.last_attempt_at = source.last_attempt_at


# ---------------------------------------------------------------------------
# Test support
# ---------------------------------------------------------------------------


def _reset_for_testing() -> None:
    """Reset module state to uninitialized. ONLY for tests.

    Cancels any live retry task (best-effort, like ``shutdown()`` but
    synchronous): merely dropping the reference would leak ghost retry loops
    that keep polling — and dispatching against — whatever store a later
    ``configure()`` binds.
    """
    global _store, _serializer, _completion_mode
    global _dead_letter_after_attempts, _retry_interval_seconds
    global _max_retry_backoff_seconds, _retry_stale_seconds, _retry_loop_enabled
    global _claim_strategy, _claim_lease_seconds, _claim_batch_size, _claim_owner
    global _owned_resources, _shut_down, _store_full_warned_at, _store_full_suppressed
    global _warned_late_start, _unready_sweeps, _missing_schema_reported, _renamed_listeners
    _cancel_retry_task()
    _stop_requested.clear()
    _shut_down = False
    _owned_resources = None
    _store = None
    _serializer = None
    _completion_mode = "update"
    _dead_letter_after_attempts = 10
    _retry_interval_seconds = 30.0
    _max_retry_backoff_seconds = 300.0
    _retry_stale_seconds = 30.0
    _retry_loop_enabled = True
    _claim_strategy = DEFAULT_CLAIM_STRATEGY
    _claim_lease_seconds = DEFAULT_CLAIM_LEASE_SECONDS
    _claim_batch_size = DEFAULT_CLAIM_BATCH_SIZE
    _claim_owner = ""
    _store_full_warned_at = -math.inf
    _store_full_suppressed = 0
    _warned_late_start = False
    _unready_sweeps = 0
    _missing_schema_reported = False
    _renamed_listeners = {}
    _untaken_reported.clear()
    with _inflight_lock:
        _inflight_ids.clear()
    _swept_dead_letters.clear()


__all__ = [
    "bind_session",
    "configure",
    "force_retry",
    "list_dead_lettered",
    "list_failing",
    "modulith_after_event_published",
    "modulith_before_event_published",
    "next_retry_at",
    "persist",
    "persist_broker_route",
    "purge_completed",
    "retry_all_dead_lettered",
    "shutdown",
    "start",
    "status",
    "transaction",
    "unbind_session",
    "unknown_listeners",
]
