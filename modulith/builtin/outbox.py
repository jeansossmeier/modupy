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

import ast
import asyncio
import functools
import importlib.machinery
import importlib.util
import inspect
import logging
import math
import os
import sys
import threading
import time
import types
from collections.abc import Callable, Iterator
from contextvars import Context, ContextVar, Token
from datetime import UTC, datetime, timedelta
from typing import Any, Literal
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
from modulith._errors import exception_text
from modulith.adapters._shm_types import ShmStoreFullError
from modulith.brokers import _split_broker_target
from modulith.config import MAX_CLAIM_LEASE_SECONDS, ConfigurationError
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
    this very object. ``unbind_session`` clears ``session``, which ends the
    binding for those tasks too: their later publishes take the unbound path
    instead of enlisting in a session nobody will commit again.
    """

    __slots__ = ("previous", "session")

    def __init__(self, session: Any, previous: Any | None) -> None:
        self.session: Any | None = session
        # The value ``_current_session`` held before this bind: ``unbind_session``
        # follows these links to find the holder a token's bind created.
        self.previous = previous


def _bound_session() -> Any | None:
    """The session bound to the current context, or None if unbound or the
    binding has ended."""
    value = _current_session.get()
    if isinstance(value, _SessionBinding):
        return value.session
    return value


def bind_session(session: Any) -> Any:
    """Bind a SQLAlchemy session to the current context.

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
    """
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
    _current_session.reset(token)
    before = None if token.old_value is Token.MISSING else token.old_value
    binding = newest
    while isinstance(binding, _SessionBinding):
        if binding.previous is before:
            binding.session = None
            return
        binding = binding.previous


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

# A process-per-module worker counts the rows of its modules' listeners it does
# not register at most once per interval (see _warn_unknown_listeners).
_UNKNOWN_LISTENER_CHECK_INTERVAL_S = 60.0
_unknown_listeners_checked_at = -math.inf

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


def _listener_id(handler: Any) -> str:
    """Stable, module-qualified identity for a listener.

    ``__qualname__`` alone is not unique: two modules can each define a
    module-level ``def on_order_created`` for the same event, and the bare
    qualname would collide — one listener delivered twice, the other never.
    Qualifying with ``__module__`` disambiguates them.

    A callable instance or bound method is named after its class, so one class
    registered from two application modules would give both the same id; its
    id is prefixed with the registering module package (``orders:shared.X``)
    so each module's rows reach only that module's instance, in whichever
    worker sweeps them. A plain function's id stays module-qualified only.

    A ``functools.partial`` is named by the function it wraps (nested partials
    unwrapped): its ``repr`` embeds a memory address, which would give the row a
    different id after every restart. Two partials of one function therefore
    share an id, which ``_require_distinct_listener_ids`` refuses at publish.
    """
    from .. import runtime as _rt

    named = handler
    while isinstance(named, functools.partial):
        named = named.func
    qualname = getattr(named, "__qualname__", None)
    if qualname is None:
        return repr(named)
    module = getattr(named, "__module__", None)
    base = f"{module}.{qualname}" if module else qualname
    owner = None
    if inspect.ismethod(handler) or getattr(handler, "__modulith_instance_listener__", False):
        owner = _rt._runtime._listener_owners.get(handler)
    return f"{owner}:{base}" if owner else base


def _foreign_to_this_worker(publication: EventPublication) -> bool:
    """True for a listener row a sibling process-topology worker owns.

    Workers share one outbox table, but each dispatches only its own module's
    listeners. A sweep that claimed a sibling's row must hand it back
    untouched: dispatching it here would find no handler and charge the row
    an attempt, pushing it toward dead-letter before its owner delivers it.
    Broker-route rows carry no listener and any worker may send them.
    """
    from .. import runtime as _rt

    listener_id = publication.listener or ""
    if _rt._runtime._hosted_module is None or listener_id.startswith(_BROKER_ROUTE_LISTENER_PREFIX):
        return False
    return listener_id not in _local_listener_ids()


def _local_listener_ids() -> frozenset[str]:
    """The ids of the listeners this process runs: those registered on the
    bus that the hosted module owns (every one when no module is hosted)."""
    from .. import runtime as _rt

    rt = _rt._runtime
    bus = rt.event_bus
    assert bus is not None  # sweeps dispatch nothing until bootstrap installs the bus
    return frozenset(
        _listener_id(handler)
        for event_type in bus.registered_event_types()
        for handler in rt.local_listeners(bus.listeners_for(event_type))
    )


def _require_distinct_listener_ids(event_type: type, handlers: list[Any]) -> None:
    """Refuse to persist rows under a listener id two handlers share.

    ``_resolve_listener`` hands every row stamped with that id to the first
    matching handler, so the other would silently never run — two instances
    of one callable class, or bound methods of two instances, collide this way.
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
    global _shut_down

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
    # Unique per configure() so two processes / reconfigs don't share an owner id.
    _claim_owner = uuid4().hex

    if start_loop:
        _ensure_retry_loop()


def start() -> None:
    """Start the retry loop and its one-shot crash sweep on the running loop.

    Idempotent, and a no-op when no store is bound or no loop is running.
    ``configure()`` at module import time runs before the server's event loop
    exists, so a server calls this from its ASGI startup, after
    ``modulith.bootstrap()``: every sweep skips its rows until the runtime is
    bootstrapped, so with ``start()`` alone, rows a crashed process left
    undelivered still wait for the first publish. CLI processes never call
    it, so they never sweep or dispatch.
    """
    if _store is not None:
        _ensure_retry_loop()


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
        if (
            _retry_task is not None
            and not _retry_task.done()
            and not _retry_task.get_loop().is_closed()
        ):
            return
        _stop_requested.clear()
        # Empty context: a task copies its creator's ContextVars, and this
        # call site is inside a publish (its bound session, its publish span).
        _retry_task = loop.create_task(_retry_loop(), context=Context())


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
    if _retry_loop_enabled:
        _ensure_retry_loop()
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


async def _persist_broker_payload(event: Any, target: str, payload: bytes) -> EventPublication:
    """``persist_broker_route`` for an event already encoded with ``_WIRE_SERIALIZER``."""
    from .. import runtime as _rt

    assert _store is not None  # owns-dispatch guarantees this
    if _retry_loop_enabled:
        _ensure_retry_loop()
    fqcn = f"{type(event).__module__}.{type(event).__qualname__}"
    carrier = _publish_trace_context()
    publisher = _rt._runtime.publisher_modules()
    if publisher is not None:
        # Any worker may send this row, so the publisher's modules must travel
        # with it. EventPublication has no column for it; every store keeps the
        # carrier as JSON and trace_headers ignores keys it does not know.
        carrier = {**(carrier or {}), _rt._PUBLISHER_MODULE_HEADER: publisher}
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
    """Find the registered handler whose qualname matches the publication.

    Only reached for a publication whose event type is registered, which
    cannot be true without a bound bus — so the bus is never None here.
    """
    from .. import runtime as _rt

    bus = _rt._runtime.event_bus
    assert bus is not None
    for handler in _rt._runtime.local_listeners(bus.listeners_for(type(event))):
        if _listener_id(handler) == publication.listener:
            return handler
    return None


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
    # Escape what the database cannot store (a lone surrogate from os.fsdecode,
    # a NUL byte on Postgres TEXT): a failing failure write would never charge
    # the row and would abort the sweep at it.
    error = exception_text(exc).encode("utf-8", "backslashreplace").decode()
    publication.last_error = error.replace("\x00", "\\x00")[:500]
    publication.last_attempt_at = datetime.now(UTC)

    if not await _persist_failure(publication):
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
        "publication %s dead-lettered after %d attempt(s): %s",
        publication.id,
        publication.attempt_count,
        publication.last_error,
    )


async def _dead_letter_swept(publication: EventPublication) -> None:
    """Record a swept row already at or over the threshold as dead-lettered.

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
        return
    if await _persist_failure(publication):
        _swept_dead_letters.add(key)
        _log_dead_lettered(publication)


async def _dispatch_publication(publication: EventPublication) -> None:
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

    with _inflight_lock:
        if publication.id in _inflight_ids:
            # Already being delivered by a concurrent task in this process (the
            # after-commit dispatch racing the crash-recovery sweep, say). Skip so
            # a publication is never delivered twice concurrently within one
            # process — the lock makes the check+add atomic across OS threads,
            # not just across tasks on one event loop.
            return
        _inflight_ids.add(publication.id)
    try:
        if (publication.listener or "").startswith(_BROKER_ROUTE_LISTENER_PREFIX):
            # A deferred broker send (see persist_broker_route) — no local
            # listener to resolve; the serialized payload goes to the wire.
            await _dispatch_broker_route(publication)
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

        handler = _resolve_listener(publication, event)
        pm = _rt._runtime.plugin_manager

        if handler is None:
            err = LookupError(
                f"no registered listener {publication.listener!r} for publication {publication.id}"
            )
            logger.warning("%s", err)
            await _record_failure(publication, err)
            return

        if pm is not None:
            pm.hook.modulith_on_listener_dispatch(
                event=event, listener_name=publication.listener, publication=publication
            )

        outcome: BaseException | None = None
        try:
            try:
                await handler(event)
            except (Exception, asyncio.CancelledError) as exc:
                outcome = exc
                current = asyncio.current_task()
                if isinstance(exc, asyncio.CancelledError) and current and current.cancelling():
                    raise  # a stop cancelled this delivery
                # Otherwise the listener raised CancelledError itself (it awaited a
                # task cancelled elsewhere, say): it fails like any listener error,
                # since escaping would end the sweep and the retry loop with it.
                try:
                    await _record_failure(publication, exc)
                finally:
                    if pm is not None:
                        pm.hook.modulith_on_listener_error(
                            event=event,
                            listener_name=publication.listener,
                            publication=publication,
                            exception=exc,
                        )
                return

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
        finally:
            # Fires on every exit, a stop's cancel or a failing store write
            # included, so the dispatch span always ends. It reports the
            # listener's own outcome, not the completion write's.
            if pm is not None:
                pm.hook.modulith_on_listener_complete(
                    event=event,
                    listener_name=publication.listener,
                    publication=publication,
                    exception=outcome,
                )
    finally:
        with _inflight_lock:
            _inflight_ids.discard(publication.id)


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
        carrier = publication.trace_context
        publisher = carrier.get(_rt._PUBLISHER_MODULE_HEADER) if isinstance(carrier, dict) else None
        if isinstance(publisher, str) and publisher:
            headers[_rt._PUBLISHER_MODULE_HEADER] = publisher
        await registry.publish(target, publication.payload, headers)
    except ShmStoreFullError as exc:
        # No attempt is spent: the send succeeds once consumers drain the store,
        # and the row stays pending for a later sweep instead of dead-lettering.
        # The attempt time moves it behind newer rows in the sweep order, so a
        # page of such rows cannot hold every sweep back from the rest.
        _warn_store_full(target, publication, exc)
        publication.last_attempt_at = datetime.now(UTC)
        await _persist_failure(publication)
        return
    except Exception as exc:
        logger.warning(
            "broker route %s failed for publication %s: %s",
            target,
            publication.id,
            exception_text(exc),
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
    # Cap the exponent BEFORE exponentiating. ``2.0 ** 1024`` overflows the
    # float range and raises OverflowError, and that raise escapes the whole
    # sweep cycle rather than skipping one row — a permanent head-of-line
    # block, since the offending row sorts first (oldest last attempt) on the
    # very next cycle. Reachable whenever ``dead_letter_after_attempts`` is set
    # high enough for a row to keep accumulating attempts past 1024. 1023 is
    # the largest non-overflowing exponent and ``2.0 ** 1023`` already dwarfs
    # any finite backoff cap, so the min() below is unchanged.
    exponent = min(publication.attempt_count - 1, _MAX_BACKOFF_EXPONENT)
    return anchor, min(2.0**exponent, _max_retry_backoff_seconds)


def _backoff_schedule() -> list[float]:
    """``_retry_schedule``'s backoff after 1, 2, ... attempts, up to the first
    that reaches the cap (or 32 entries), for a store to skip rows still
    waiting. A row past the last entry is held to it, a wait no longer than
    its own, so the store never hides a due row."""
    schedule = [min(1.0, _max_retry_backoff_seconds)]
    while schedule[-1] < _max_retry_backoff_seconds and len(schedule) < 32:
        schedule.append(min(2.0 ** len(schedule), _max_retry_backoff_seconds))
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
    """One pass: dispatch every eligible incomplete publication. True when
    the pass took a full batch and completed a delivery from it, so more
    deliverable rows may be waiting: the retry loop then sweeps again at once
    instead of sleeping. Failed, held-back or skipped rows never count, so a
    page of rows that cannot go out yet waits for the interval.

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

    ready = _rt._runtime.event_bus is not None
    if _claim_strategy == "lease" and hasattr(_store, "claim_batch"):
        more = await _sweep_lease(older_than, runtime_ready=ready)
    elif _claim_strategy == "advisory_lock" and hasattr(_store, "try_lock_publication"):
        more = await _sweep_advisory(older_than, runtime_ready=ready)
    else:
        more = await _sweep_unclaimed(older_than, runtime_ready=ready)
    if ready and not _stop_requested.is_set():
        await _warn_unknown_listeners()
    return more


_MISSING = object()


def _names_existing_code(listener_id: str) -> bool:
    """Whether a listener id names code that exists, or code this process
    cannot judge without running it. A function's id is ``module.qualname``,
    the module and qualname of its ``def``; an instance listener's is
    ``package:module.qualname``, naming its class or its method, and is
    judged by the part after the colon.

    The deepest module of the path this process imported is read through its
    attributes. A module it never imported is found on disk below a package
    it imported (or on ``sys.path``) and its source is parsed, the qualname
    looked up among the ``def`` and ``class`` statements of the module and
    then of the classes it names. A dotted path below a module names a
    submodule or what the module binds, such as a class it defines, and
    names existing code when either has it: the submodule is looked for on
    disk first, even when the module binds the same name, so nothing in a
    package hides its submodules' listeners, and no submodule file hides
    the classes of its package. A namespace package binds nothing but its
    submodules. Counted as existing, since only running the code could
    tell: a qualname
    with ``<locals>`` or ``<lambda>``; a function or class directly in a
    module that defines a module-level ``__getattr__``; and, in a module read
    from source, a function or class the module binds other than by ``def``
    or ``class`` (an import, a star import, an assignment, a loop, ``with``
    or ``except`` target, a ``global`` statement in a function) or that a
    write can bind (``_writes_module_names``), a name a class binds other
    than by ``def`` or ``class``, anything in a module that can run code it
    does not spell (``_runs_code``), a module that is not a ``.py`` file (an
    extension, bytecode only), a namespace package with no submodule of the
    path's next name, and a file that cannot be read or parsed. Imports
    nothing and runs no attribute hooks; the id comes from a stored row."""
    parts = listener_id.split(":", 1)[-1].split(".")
    if "<locals>" in parts or "<lambda>" in parts:
        return True
    for i in range(len(parts) - 1, 0, -1):
        module = sys.modules.get(".".join(parts[:i]), _MISSING)
        if module is not _MISSING:
            return _in_imported(module, ".".join(parts[:i]), parts[i:])
    try:
        # A top-level name: finding it imports nothing.
        spec = importlib.util.find_spec(parts[0])
    except (ImportError, ValueError):
        return False
    return spec is not None and bool(_in_unimported(spec, parts[0], parts[1:]))


def _in_imported(found: Any, name: str, rest: list[str]) -> bool:
    """Whether the imported module ``found`` (named ``name``) has the
    attribute path ``rest``, a module file below it that was never imported
    counting when it binds the next name of the path."""
    for i, part in enumerate(rest):
        attribute = inspect.getattr_static(found, part, _MISSING)
        # A dotted path below a module names a submodule's file before anything
        # the module binds, as importing it would.
        if isinstance(found, types.ModuleType) and (attribute is _MISSING or i < len(rest) - 1):
            module_name = ".".join([name, *rest[:i]])
            spec = _find_submodule(f"{module_name}.{part}", found)
            # A file that lacks the path leaves it to the module's own names, as
            # when there is no such file: the id can name either.
            if spec is not None and _in_unimported(spec, f"{module_name}.{part}", rest[i + 1 :]):
                return True
        if attribute is not _MISSING:
            found = attribute
            continue
        if not isinstance(found, types.ModuleType):
            return False
        # A module-level __getattr__ can stand only for this module's own
        # names: an id's dotted path is where its code is defined, in a
        # submodule's file or a class body.
        return i == len(rest) - 1 and (
            inspect.getattr_static(found, "__getattr__", _MISSING) is not _MISSING
        )
    return True


def _find_submodule(name: str, package: Any) -> importlib.machinery.ModuleSpec | None:
    """The spec of module ``name`` in the search locations of ``package`` (a
    module, or the spec of one never imported); None when there is none."""
    locations = (
        package.submodule_search_locations
        if isinstance(package, importlib.machinery.ModuleSpec)
        else inspect.getattr_static(package, "__path__", None)
    )
    if locations is None:
        return None
    try:
        return importlib.machinery.PathFinder.find_spec(name, list(locations))
    except KeyError:
        # Only namespace portions were found, below a package never imported:
        # CPython looks that package up in sys.modules to build their path.
        tail = name.rpartition(".")[2]
        spec = importlib.machinery.ModuleSpec(name, None, is_package=True)
        spec.submodule_search_locations = [
            os.path.join(location, tail)
            for location in locations
            if isinstance(location, str) and os.path.isdir(os.path.join(location, tail))
        ]
        return spec
    except (ImportError, ValueError, OSError, TypeError):
        return None


def _in_unimported(spec: importlib.machinery.ModuleSpec, name: str, rest: list[str]) -> bool | None:
    """Whether the module ``spec`` finds (named ``name``), which this process
    never imported, has the attribute path ``rest``: read from its source.
    None when neither its source nor a submodule file binds ``rest[0]``."""
    if not rest:
        return True
    submodule = _find_submodule(f"{name}.{rest[0]}", spec) if len(rest) > 1 else None
    if submodule is not None and _in_unimported(submodule, f"{name}.{rest[0]}", rest[1:]):
        return True
    origin = spec.origin
    if not spec.has_location or origin is None or not origin.endswith(".py"):
        # A namespace package (no loader) binds nothing but its submodules.
        return spec.loader is not None or submodule is None
    try:
        with open(origin, "rb") as source:
            tree = ast.parse(source.read(), origin)
    except (OSError, SyntaxError, ValueError, RecursionError, MemoryError):
        return True
    in_source = _source_names(tree, name, rest)
    if in_source is not None or len(rest) > 1:
        return in_source
    return True if _find_submodule(f"{name}.{rest[0]}", spec) is not None else None


def _source_names(tree: ast.Module, name: str, rest: list[str]) -> bool | None:
    """Whether the parsed module ``tree`` (named ``name``) has the attribute
    path ``rest``, or may have it (see ``_names_existing_code``); None when
    it binds no name ``rest[0]`` at all, so that only a submodule, or the
    package of a submodule's file, could provide it. A dotted ``rest`` names
    a class body: code bound other than by ``class`` keeps the module and
    qualname of where it is defined, so only a ``def`` or ``class`` of that
    name binds it here, and only code the module runs (``_runs_code``) can
    still provide one otherwise."""
    defined, bound = _scope_names(tree.body)
    if len(rest) > 1:
        if _runs_code(tree):
            return True
        if rest[0] not in defined:
            return None
        return any(_class_has(node, rest[1:]) for node in defined[rest[0]])
    for node in ast.walk(tree):
        if isinstance(node, ast.Global):
            bound.update(node.names)
    if "__getattr__" in defined or "*" in bound or rest[0] in bound:
        return True
    if _writes_module_names(tree, name):
        return True
    return True if rest[0] in defined else None


def _runs_code(tree: ast.AST) -> bool:
    """Whether the module ``tree`` can run code it does not spell: it names
    ``exec``, ``eval`` or ``__builtins__`` (called, aliased or passed on), or
    imports the builtins module."""
    for node in ast.walk(tree):
        if isinstance(node, ast.Name) and node.id in _CODE_RUNNERS:
            return True
        if isinstance(node, ast.Import) and any(a.name == "builtins" for a in node.names):
            return True
        if isinstance(node, ast.ImportFrom) and node.module == "builtins" and not node.level:
            return True
    return False


_CODE_RUNNERS = frozenset({"exec", "eval", "__builtins__"})
# Calls that return a module's namespace: ``vars()`` and ``locals()`` only
# with no argument and outside a function or class body.
_NAMESPACE_CALLS = frozenset({"globals", "vars", "locals"})
# Builtins ``_writes_module_names`` judges by their calls: named other than as
# the function a call calls (``ns = globals``), they may bind anything.
_CALLED_BUILTINS = _NAMESPACE_CALLS | {"setattr", "__import__", "import_module"}
# Uses of a namespace that only read it.
_NAMESPACE_READS = frozenset({"get", "keys", "values", "items", "copy"})


def _writes_module_names(tree: ast.Module, name: str) -> bool:
    """Whether the module ``tree`` (named ``name``) can bind a module-level
    name without spelling it: code it runs (``_runs_code``), a builtin that
    writes named other than as a call's function (``ns = globals``), a
    write through its namespace (``globals()``, or ``vars()`` or
    ``locals()`` at module level), or a ``setattr``, attribute or
    ``__dict__`` write, or an ``exec`` or ``eval``, on the module object
    (``sys.modules[...]``, ``import_module(...)``, ``__import__(...)``, an
    import of the module itself, or a name assigned one). A read of the
    namespace, a copy of it
    (``other.update(globals())``), a ``setattr`` on another object and
    ``vars(obj)`` bind nothing of the module."""
    parents = {child: node for node in ast.walk(tree) for child in ast.iter_child_nodes(node)}
    in_scopes = {
        id(node)
        for scope in ast.walk(tree)
        if isinstance(scope, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef | ast.Lambda)
        for part in (scope.body if isinstance(scope.body, list) else [scope.body])
        for node in ast.walk(part)
    }
    aliases: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            aliases.update(a.asname for a in node.names if a.asname and a.name == name)
        elif isinstance(node, ast.ImportFrom) and not node.level:
            aliases.update(
                a.asname or a.name for a in node.names if f"{node.module}.{a.name}" == name
            )

    def is_module(expr: ast.AST) -> bool:
        if isinstance(expr, ast.Name):
            return expr.id in aliases
        if isinstance(expr, ast.Call):
            func = expr.func
            if isinstance(func, ast.Attribute) and func.attr == "get":
                return is_module(func.value)
            return (isinstance(func, ast.Name) and func.id in ("import_module", "__import__")) or (
                isinstance(func, ast.Attribute) and func.attr == "import_module"
            )
        value = expr.value if isinstance(expr, ast.Subscript) else expr
        return (
            isinstance(value, ast.Attribute)
            and value.attr == "modules"
            and isinstance(value.value, ast.Name)
            and value.value.id == "sys"
        )

    def written(namespace: ast.AST) -> bool:
        parent = parents.get(namespace)
        if isinstance(parent, ast.Subscript) and parent.value is namespace:
            return not isinstance(parent.ctx, ast.Load)
        if isinstance(parent, ast.Compare) and namespace is not parent.left:
            return not all(isinstance(op, ast.In | ast.NotIn) for op in parent.ops)
        if isinstance(parent, ast.Call) and parent.args == [namespace] and not parent.keywords:
            # ``other.update(globals())`` copies the namespace into ``other``.
            func = parent.func
            return not (isinstance(func, ast.Attribute) and func.attr == "update")
        return not (isinstance(parent, ast.Attribute) and parent.attr in _NAMESPACE_READS)

    while True:
        found = {
            target.id
            for node in ast.walk(tree)
            if isinstance(node, ast.Assign | ast.AnnAssign | ast.NamedExpr)
            and node.value is not None
            and is_module(node.value)
            for target in (node.targets if isinstance(node, ast.Assign) else [node.target])
            if isinstance(target, ast.Name)
        }
        if found <= aliases:
            break
        aliases |= found
    if _runs_code(tree):
        return True
    for node in ast.walk(tree):
        if isinstance(node, ast.Name) and node.id in _CALLED_BUILTINS:
            parent = parents.get(node)
            if not (isinstance(parent, ast.Call) and parent.func is node):
                return True
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
            call, args = node.func.id, node.args
            if (
                call in _NAMESPACE_CALLS
                and not args
                and (call == "globals" or id(node) not in in_scopes)
            ):
                if written(node):
                    return True
            elif call == "vars" and args and is_module(args[0]) and written(node):
                return True
            elif call == "setattr" and args and is_module(args[0]):
                return True
        elif isinstance(node, ast.Attribute) and is_module(node.value):
            if (
                isinstance(node.ctx, ast.Store)
                or node.attr in _CODE_RUNNERS
                or (node.attr == "__dict__" and written(node))
            ):
                return True
    return False


def _class_has(node: ast.stmt, rest: list[str]) -> bool:
    """Whether the ``def`` or ``class`` statement ``node`` has the attribute
    path ``rest``, looked up in class bodies."""
    if not rest:
        return True
    if not isinstance(node, ast.ClassDef):
        return False
    defined, bound = _scope_names(node.body)
    if rest[0] in bound:
        return True
    return any(_class_has(child, rest[1:]) for child in defined.get(rest[0], ()))


# The fields of a compound statement that hold statements of the same scope.
_SAME_SCOPE_BODIES = ("body", "orelse", "finalbody", "handlers", "cases")


def _scope_names(body: list[ast.stmt]) -> tuple[dict[str, list[ast.stmt]], set[str]]:
    """The names a module or class body binds: by ``def`` or ``class`` (with
    their statements), and otherwise. Statements nested in ``if``, ``try``,
    loops, ``with`` and ``match`` bind in the same scope."""
    defined: dict[str, list[ast.stmt]] = {}
    bound: set[str] = set()
    pending: list[ast.AST] = list(body)
    while pending:
        node = pending.pop()
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
            defined.setdefault(node.name, []).append(node)
            continue
        if isinstance(node, ast.Import | ast.ImportFrom):
            bound.update(alias.asname or alias.name.split(".")[0] for alias in node.names)
            continue
        if isinstance(node, ast.ExceptHandler) and node.name:
            bound.add(node.name)
        for field, value in ast.iter_fields(node):
            if field in _SAME_SCOPE_BODIES:
                pending.extend(value)
            elif isinstance(value, ast.AST):
                bound.update(_stored_names(value))
            elif isinstance(value, list):
                for item in value:
                    if isinstance(item, ast.AST):
                        bound.update(_stored_names(item))
    return defined, bound


def _stored_names(node: ast.AST) -> Iterator[str]:
    """The names an expression or pattern binds (assignment and loop targets,
    ``with`` and walrus targets, ``match`` captures)."""
    for child in ast.walk(node):
        if isinstance(child, ast.Name) and isinstance(child.ctx, ast.Store):
            yield child.id
        elif isinstance(child, ast.MatchAs | ast.MatchStar) and child.name:
            yield child.name
        elif isinstance(child, ast.MatchMapping) and child.rest:
            yield child.rest


async def _warn_unknown_listeners() -> None:
    """In a process-per-module worker, log at most once per interval the
    pending rows that name a listener of a module it hosts but does not
    register and whose code it no longer has: one renamed or removed, or one
    only newer code has during a rolling deploy. Its sweep asks only for its
    own listeners' rows, so without this nothing delivers, charges or reports
    them.

    A listener belongs to the module whose import registered it, which for a
    function can be another module that imported it, and a worker imports
    only its own modules. So a listener whose code still exists, or that it
    cannot judge without running code (``_names_existing_code``), is not
    reported here: a function by its module and qualname, an instance
    listener by its class or method, each judged in the module its id names
    (a submodule's file, or a class its package defines). A lookup that
    fails counts as code it cannot judge. Nor are a sibling's listeners: a
    function's id names its module, and an instance listener's id its
    registering package. ``modulith outbox status`` counts every listener no
    module registers."""
    from .. import runtime as _rt

    global _unknown_listeners_checked_at
    rt = _rt._runtime
    counter = getattr(_store, "count_unknown_listeners", None)
    now = time.monotonic()
    if (
        counter is None
        or rt._hosted_module is None
        or now - _unknown_listeners_checked_at < _UNKNOWN_LISTENER_CHECK_INTERVAL_S
    ):
        return
    _unknown_listeners_checked_at = now
    hosted = (rt._hosted_module, *rt._cohosted_modules)
    prefixes = tuple(f"{package}{sep}" for package in hosted for sep in (".", ":"))
    try:
        counts = await counter(_local_listener_ids())
    except Exception:
        logger.warning(
            "outbox sweep: counting the rows of listeners this worker does not register "
            "failed; trying again in %gs",
            _UNKNOWN_LISTENER_CHECK_INTERVAL_S,
            exc_info=True,
        )
        return
    unknown = {}
    for lid, n in counts.items():
        if not lid.startswith(prefixes):
            continue
        try:
            exists = _names_existing_code(lid)
        except Exception:
            # A lookup that fails is code only running it could judge.
            logger.debug("outbox sweep: cannot judge listener %s", lid, exc_info=True)
            continue
        if not exists:
            unknown[lid] = n
    if unknown:
        logger.warning(
            "outbox: %d pending publication(s) name a listener of %s that this worker "
            "does not register and whose code is gone, so no worker delivers or charges "
            "them: %s. Rows of a renamed or removed listener stay until removed by hand; "
            "first check that no process delivers them, such as a worker running newer "
            "code during a rolling deploy",
            sum(unknown.values()),
            ", ".join(hosted),
            ", ".join(f"{lid} ({n})" for lid, n in sorted(unknown.items())),
        )


async def _sweep_unclaimed(older_than: timedelta, *, runtime_ready: bool) -> bool:
    """Unclaimed find_incomplete path (claim_strategy=none or no capability)."""
    assert _store is not None
    pending = await _find_pending(older_than, runtime_ready=runtime_ready)
    if pending and not runtime_ready:
        logger.info(
            "outbox sweep: runtime is not bootstrapped — skipping %d pending "
            "publication(s) this cycle without burning retry attempts",
            len(pending),
        )
        return False
    for pub in pending:
        if _stop_requested.is_set():
            return False
        if pub.attempt_count >= _dead_letter_after_attempts:
            await _dead_letter_swept(pub)
            continue
        if not _backoff_elapsed(pub) or _foreign_to_this_worker(pub):
            continue
        await _dispatch_publication(pub)
    return _completed_a_full_batch(pending)


def _completed_a_full_batch(batch: list[EventPublication]) -> bool:
    """A sweep's verdict on sweeping again at once (see ``_sweep``)."""
    return len(batch) >= _claim_batch_size and any(p.completed_at for p in batch)


async def _renew_swept_claim(publication: EventPublication, lease_seconds: float) -> bool:
    """``renew_claim`` for one row of a sweep's batch; False when it did not land.

    A store error is logged and leaves the row to its lease, so one failing row
    does not strand the rest of the batch under the lease it was claimed with.
    """
    assert _store is not None and publication.claim_token
    try:
        return bool(
            await _store.renew_claim(  # type: ignore[attr-defined]
                publication.id, publication.claim_token, lease_seconds
            )
        )
    except Exception:
        logger.warning(
            "outbox sweep: %s publication %s failed; leaving it to its lease",
            "releasing" if lease_seconds <= 0 else "re-arming the lease on",
            publication.id,
            exc_info=True,
        )
        return False


async def _release_claims(publications: list[EventPublication]) -> None:
    """Hand claimed rows back at once, uncharged (``renew_claim`` with 0 s)."""
    for pub in publications:
        if pub.claim_token:
            await _renew_swept_claim(pub, 0.0)


@functools.cache
def _declared_parameters(func: Callable[..., Any]) -> frozenset[str]:
    try:
        parameters = inspect.signature(func).parameters.values()
    except (TypeError, ValueError):
        return frozenset()
    named = (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)
    return frozenset(p.name for p in parameters if p.kind in named)


def _optional_kwargs(method: Callable[..., Any], **candidates: Any) -> dict[str, Any]:
    """The optional keywords a store ``method`` names as parameters, beyond
    its protocol's required ones (see ``ClaimingStore.claim_batch``). A
    store's signature is read once per function, a ``**kwargs`` store
    receives none of them, and a candidate of ``None`` is never passed."""
    declared = _declared_parameters(getattr(method, "__func__", method))
    return {
        name: value for name, value in candidates.items() if name in declared and value is not None
    }


async def _find_pending(older_than: timedelta, *, runtime_ready: bool) -> list[EventPublication]:
    """``find_incomplete`` for the unclaimed and advisory sweeps.

    Like the lease sweep's claim, a process-per-module worker asks only for
    the rows its listeners deliver when the store takes ``listeners``: the
    store returns a capped window, which a sibling worker's backlog would
    otherwise fill, hiding this worker's own rows from every sweep. A store
    that takes ``limit`` caps that window at ``claim_batch_size``.
    """
    from .. import runtime as _rt

    assert _store is not None
    hosted = runtime_ready and _rt._runtime._hosted_module is not None
    return await _store.find_incomplete(
        older_than,
        **_optional_kwargs(
            _store.find_incomplete,
            listeners=_local_listener_ids() if hosted else None,
            limit=_claim_batch_size,
            backoff_seconds=_backoff_schedule(),
        ),
    )


async def _sweep_lease(older_than: timedelta, *, runtime_ready: bool) -> bool:
    """Lease mode: claim a batch, re-arm each row's lease before its turn,
    renew during dispatch, fence complete/fail. A stop request releases the
    rows not yet dispatched."""
    assert _store is not None
    with _inflight_lock:
        delivering = frozenset(_inflight_ids)
    from .. import runtime as _rt

    # A process-per-module worker claims only the rows its listeners deliver;
    # one hosting every module (or not yet bootstrapped) claims them all.
    hosted = runtime_ready and _rt._runtime._hosted_module is not None
    claimed = await _store.claim_batch(  # type: ignore[attr-defined]
        owner=_claim_owner,
        batch_size=_claim_batch_size,
        lease_seconds=_claim_lease_seconds,
        older_than=older_than,
        **_optional_kwargs(
            _store.claim_batch,  # type: ignore[attr-defined]
            exclude_ids=delivering,
            listeners=_local_listener_ids() if hosted else None,
            backoff_seconds=_backoff_schedule(),
        ),
    )
    if claimed and not runtime_ready:
        logger.info(
            "outbox sweep: runtime is not bootstrapped — releasing %d claimed "
            "publication(s) this cycle without burning retry attempts",
            len(claimed),
        )
        # Release immediately so another process can reclaim once ready.
        await _release_claims(claimed)
        return False
    for index, pub in enumerate(claimed):
        if _stop_requested.is_set():
            # Rows another task here is delivering keep their claim, as below.
            with _inflight_lock:
                undelivered = [p for p in claimed[index:] if p.id not in _inflight_ids]
            await _release_claims(undelivered)
            return False
        if pub.attempt_count >= _dead_letter_after_attempts:
            await _dead_letter_swept(pub)
            continue
        if not _backoff_elapsed(pub) or _foreign_to_this_worker(pub):
            # Release early: holding a full lease on a not-yet-due row, or on
            # a row only a sibling worker can deliver, would block every other
            # sweeper from picking it up sooner.
            # A store that declares ``listeners`` never hands a foreign row
            # back; one that does not still can, and its claim slots go to them.
            if pub.claim_token:
                await _renew_swept_claim(pub, 0.0)
            continue
        with _inflight_lock:
            delivering_here = pub.id in _inflight_ids
        if delivering_here:
            # Another task in this process is delivering the row, so the
            # dispatch below would skip it. Re-arming first would mark the row
            # started, and its next claim would charge an interruption that
            # never happened (PostgresPublicationStore.claim_batch). Holding the
            # claim unrenewed keeps peers off the row until it lapses, uncharged.
            continue
        # ``claim_batch`` stamps ONE shared expiry on the whole batch, but the
        # rows dispatch serially: a slow head of the batch can leave the tail's
        # lease expired before its turn, and a peer sweeper reclaims it. Re-arm
        # this row's lease immediately before dispatching it, and dispatch only
        # while the row is still ours — a lost re-arm means the peer owns the
        # row now, so delivering it here would be a second delivery under a
        # dead lease.
        if not pub.claim_token or await _renew_swept_claim(pub, _claim_lease_seconds):
            await _dispatch_with_lease_renewal(pub)
    return _completed_a_full_batch(claimed)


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
    assert _store is not None
    pending = await _find_pending(older_than, runtime_ready=runtime_ready)
    if pending and not runtime_ready:
        logger.info(
            "outbox sweep: runtime is not bootstrapped — skipping %d pending "
            "publication(s) this cycle without burning retry attempts",
            len(pending),
        )
        return False
    skipped = 0
    finished = True
    for pub in pending:
        if _stop_requested.is_set():
            finished = False
            break
        if pub.attempt_count >= _dead_letter_after_attempts:
            await _dead_letter_swept(pub)
            continue
        if not _backoff_elapsed(pub) or _foreign_to_this_worker(pub):
            continue
        try:
            if not await _dispatch_under_advisory_lock(pub):
                skipped += 1
        except _LockConnectionTimeout:
            logger.warning(
                "outbox sweep: no advisory-lock connection for publication %s "
                "within the pool timeout; leaving it and the rest of this batch "
                "to the next sweep",
                pub.id,
            )
            finished = False
            break
    if skipped:
        logger.info("outbox sweep: skipped %d row(s) locked by another dispatcher", skipped)
    return finished and _completed_a_full_batch(pending)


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
            # The sweep and a retry read the outcome from their own copy.
            publication.completed_at = current.completed_at
            publication.attempt_count = current.attempt_count
            publication.last_error = current.last_error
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


async def _dispatch_with_lease_renewal(publication: EventPublication) -> None:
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
    if not token or not hasattr(_store, "renew_claim"):
        await _dispatch_publication(publication)
        return

    stop = asyncio.Event()
    renew_interval = _claim_lease_seconds / 3.0

    async def _renew_loop() -> None:
        assert _store is not None and token is not None
        # ClaimingStore capability — not on the base PublicationStore Protocol.
        store_any: Any = _store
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
                ok = await store_any.renew_claim(publication.id, token, _claim_lease_seconds)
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
        await _dispatch_publication(publication)
    except asyncio.CancelledError:
        current = asyncio.current_task()
        if current is not None and current.cancelling() > 0:
            # A stop cancelled the listener mid-delivery. Release the row so a
            # peer takes it at once, and so its next claim does not count the
            # stop as an interrupted delivery (PostgresPublicationStore.claim_batch).
            # A CancelledError the listener raised itself never gets here:
            # _dispatch_publication records it as a failed attempt.
            stop.set()
            renew_task.cancel()
            store_any: Any = _store
            try:
                await store_any.renew_claim(publication.id, token, 0.0)
            except Exception:
                logger.warning(
                    "could not release publication %s after its delivery was "
                    "cancelled; it is delivered again once its lease expires",
                    publication.id,
                    exc_info=True,
                )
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
            current = asyncio.current_task()
            if current is not None and current.cancelling() > 0:
                raise


async def _guarded_sweep(older_than: timedelta) -> bool:
    """Run one sweep, containing failures so the retry loop survives them.
    Returns ``_sweep``'s verdict on sweeping again at once; False on a failure.

    A transient store error (connection blip, failover) must only cost the
    one sweep it hit — without this containment it would kill the retry-loop
    task outright, permanently stalling retries for EVERY pending
    publication until the next transactional publish happened to restart it.
    ``asyncio.CancelledError`` propagates only when this task is being
    cancelled, for clean shutdown; one nothing aimed at it (a driver awaiting
    a future cancelled elsewhere) is contained like any other sweep error.
    """
    try:
        return await _sweep(older_than)
    except (Exception, asyncio.CancelledError) as exc:
        current = asyncio.current_task()
        if isinstance(exc, asyncio.CancelledError) and current and current.cancelling():
            raise
        logger.exception("outbox sweep failed — retrying on the next interval")
        return False


async def _retry_loop() -> None:
    """Background task: poll for incomplete publications and retry them.

    On entry, runs a crash-recovery sweep (``older_than=0``) over the records
    a previous process left incomplete. A row the dead process still holds,
    under a lease (``claim_strategy="lease"``) or an advisory lock, waits:
    the first sweep that runs after the lease expires or the lock's session
    ends retries it. Then polls on the configured
    interval with a staleness threshold so freshly-published-but-not-yet-
    committed-dispatched events aren't thrashed. A sweep that took a full
    batch and completed a delivery from it is followed at once by the next,
    so a backlog drains without waiting an interval per batch. Returns after the
    sweep in progress once ``shutdown()`` requests a stop; ``shutdown()``
    cancels it while it sleeps between sweeps.
    """
    # ``_ensure_retry_loop`` starts this task in an empty context. A copy of
    # the creating call site's — a live request's bound session, its publish
    # span — would be frozen in here forever: a cascading publish() from a
    # retry-dispatched listener would enlist in that stale, already-closed
    # session and never be committed. Every dispatch this loop drives runs
    # session-less (a listener's own transactional work rebinds explicitly).
    task = asyncio.current_task()
    assert task is not None
    older_than = timedelta(0)  # crash recovery
    try:
        while True:
            _sweeping.add(task)
            try:
                more = await _guarded_sweep(older_than)
            finally:
                _sweeping.discard(task)
            if _stop_requested.is_set():
                return
            older_than = timedelta(seconds=_retry_stale_seconds)
            if not more:
                await asyncio.sleep(_retry_interval_seconds)
    except asyncio.CancelledError:
        logger.debug("outbox retry loop stopping")
        raise


async def shutdown() -> None:
    """Stop the retry loop, then close what modulith built from ``outbox_url``.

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

    See ``_stop_retry_loop`` for how the loop is stopped.
    """
    global _shut_down
    with _retry_task_lock:
        _shut_down = True
    task_loop = await _stop_retry_loop()
    await _dispose_owned_resources(task_loop)


async def _dispose_owned_resources(task_loop: asyncio.AbstractEventLoop | None) -> None:
    """Dispose and forget the store and engine built from ``outbox_url``.

    ``task_loop`` is the loop the retry task ran on, if there was one.
    """
    global _owned_resources
    owned, _owned_resources = _owned_resources, None
    if owned is None:
        return
    store, engine = owned

    async def dispose() -> None:
        # The engine first: until the store is disposed, its pool listeners close a
        # connection another loop opened (publish_sync()'s) on that loop.
        await store.wait_for_dispatch()
        await engine.dispose()
        await store.dispose()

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


async def _stop_retry_loop() -> asyncio.AbstractEventLoop | None:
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
            deadline = time.monotonic() + _shutdown_grace_seconds
            cancelled = False
            while not task.done() and task.get_loop().is_running():
                if not cancelled and time.monotonic() >= deadline:
                    cancelled = True
                    logger.warning(
                        "outbox retry loop did not stop within %.1f s; cancelling it",
                        _shutdown_grace_seconds,
                    )
                    _on_task_loop(task, task.cancel)
                await asyncio.sleep(0.01)
            if not task.done():
                logger.warning(
                    "outbox retry task's event loop stopped running; clearing the task "
                    "without waiting for it, and it stops if that loop runs again"
                )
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
    ``find_incomplete`` is capped (``limit``, 100 by default) and must NOT be the source of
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
    """Pending publications per listener id that no listener registered in
    this process has; None when this process cannot tell.

    A process-per-module worker's sweep asks only for its own listeners'
    rows, so a row naming a listener no module registers any more (renamed,
    removed, or of a dropped module) is never delivered or charged, and never
    dead-letters. Counted only when this process imported every module
    (bootstrapped with ``auto_discover`` on and hosting no module, as the CLI
    is) and the store has ``count_unknown_listeners``; otherwise None.
    Incomplete publications include them; dead-lettered rows are left out.
    A listener registered after import, such as in the app's lifespan, which
    the CLI never runs, counts here too, although the app delivers its rows.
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
    return dict(await counter(_local_listener_ids()))


async def force_retry(publication_id: UUID) -> ForceRetryOutcome:
    """Immediately retry a specific publication, bypassing backoff.

    Returns ``"retried"`` once the row was delivered here; ``"failed"`` when
    this attempt failed (the listener raised, say), which the row's
    ``last_error`` records; ``"held"`` when the row stays pending uncharged,
    because another dispatcher holds its live claim or its lock (or the lock
    pool had no free connection), or its broker's store is full; and
    ``"not_found"`` for an unknown or already completed id.

    The row is delivered under the fence the configured claim strategy gives
    ``retry_all_dead_lettered`` (``_dispatch_resubmitted``), and a dead-lettered
    row first gets a fresh attempt budget: one whose count reached the
    threshold, which a lowered threshold leaves unflagged, or one the store's
    ``is_dead_lettered`` capability flags, which a raised threshold leaves
    flagged.

    Uses the store's ``find_by_id`` capability (a direct point lookup) when
    available: ``find_incomplete``/``find_dead_lettered`` are both capped
    windows (100 rows by default), so scanning them could never reach a targeted row
    sitting further back in a large backlog. Stores without ``find_by_id``
    (third-party stores implementing only the paged finders) fall back to the
    bounded scan.
    """
    return (await _force_retry(publication_id))[0]


async def _force_retry(publication_id: UUID) -> tuple[ForceRetryOutcome, str | None]:
    """``force_retry``, with the error of an attempt that failed."""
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
        logger.warning("force_retry: publication %s not found or already complete", publication_id)
        return "not_found", None
    # A stored flag outlives a raised threshold; a lowered one leaves the count past it unflagged.
    flagged = getattr(_store, "is_dead_lettered", None)
    dead = pub.attempt_count >= _dead_letter_after_attempts or (
        flagged is not None and await flagged(pub.id)
    )
    if dead and not await _reopen(pub):
        return "held", None
    return await _dispatch_resubmitted(pub), pub.last_error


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
    publications resubmitted, one whose listener failed again included. A row
    another retry reopened first is left to it and not counted.

    Each reopened row is delivered under the fence the configured claim
    strategy gives a sweep (``_dispatch_resubmitted``), so a sweep in another
    process cannot deliver it at the same time. A row a peer already holds is
    the peer's to deliver; it still counts as resubmitted.
    """
    return len(await _retry_dead_lettered())


async def _retry_dead_lettered() -> list[tuple[EventPublication, ForceRetryOutcome]]:
    """``retry_all_dead_lettered``, returning each resubmitted publication and
    how its attempt went; ``last_error`` holds a failed one's error."""
    return [
        (pub, await _dispatch_resubmitted(pub))
        for pub in await list_dead_lettered()
        if await _reopen(pub)
    ]


async def _reopen(publication: EventPublication) -> bool:
    """Give a dead-lettered row a fresh retry budget. False when it is no
    longer the caller's to retry: another retry reopened it first, or it has
    been delivered since.

    Goes through the store's ``reopen(publication_id)`` when it has one:
    ``save`` would insert a row the delete or archive completion removed, and
    have it delivered again."""
    assert _store is not None
    reopen = getattr(_store, "reopen", None)
    if reopen is not None and not await reopen(publication.id):
        return False
    publication.attempt_count = 0
    publication.last_error = None
    if reopen is None:
        await _store.save(publication)
    return True


async def _dispatch_resubmitted(publication: EventPublication) -> ForceRetryOutcome:
    """Deliver a retried row the way the configured claim strategy delivers a
    swept one: under a lease, under its advisory lock, or unfenced. The retry
    backoff does not apply, and a claim whose lease lapsed is taken over
    without charging the delivery it cut off.

    Returns ``"held"`` when the row was left pending uncharged: a peer holds
    its claim or lock, no lock connection was free, or its broker's store is
    full. ``last_error`` holds the error of a ``"failed"`` attempt.
    """
    assert _store is not None
    store_any: Any = _store
    delivery = publication
    leased = _claim_strategy == "lease" and hasattr(_store, "claim_publication")
    if leased:
        claim = store_any.claim_publication
        delivery = await claim(
            publication.id,
            owner=_claim_owner,
            lease_seconds=_claim_lease_seconds,
            **_optional_kwargs(claim, take_lapsed=True),
        )
        if delivery is None:
            return "held"
    attempts = delivery.attempt_count
    if leased:
        await _dispatch_with_lease_renewal(delivery)
    elif _claim_strategy == "advisory_lock" and hasattr(_store, "try_lock_publication"):
        try:
            await _dispatch_under_advisory_lock(delivery, ignore_backoff=True)
        except _LockConnectionTimeout:
            logger.warning(
                "retry-all: no advisory-lock connection for publication %s within "
                "the pool timeout; it stays reopened for the next sweep",
                publication.id,
            )
    else:
        await _dispatch_publication(delivery)
    publication.last_error = delivery.last_error
    if delivery.completed_at is not None:
        return "retried"
    return "failed" if delivery.attempt_count > attempts else "held"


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
    global _unknown_listeners_checked_at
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
    _unknown_listeners_checked_at = -math.inf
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
    "unbind_session",
    "unknown_listeners",
]
