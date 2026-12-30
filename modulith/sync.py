"""Sync entrypoint and sync listener support.

This module is what lets modulith integrate with FastAPI sync views,
sync database code, scripts, and any other context where the user
can't easily `await`. The async API is preferred for new code; this
module exists because most real Python apps in 2026 are mixed.

Design principles:
1. Detection over configuration — publish_sync() figures out the
   calling context and does the right thing.
2. No new concepts for the user — sync code uses publish_sync() and
   `def listener(...)` (no async); the framework handles the rest.
3. Transactional semantics preserved — publish_sync() inside a
   SQLAlchemy session uses the same outbox path as async publish().
"""

from __future__ import annotations

import asyncio
import atexit
import contextlib
import contextvars
import functools
import inspect
import logging
import os
import threading
import time
from collections.abc import Callable, Coroutine
from concurrent.futures import Future, ThreadPoolExecutor
from typing import Any, TypeVar

from .event_bus import _listener_name

logger = logging.getLogger("modulith.sync")


class PublishSyncTimeout(TimeoutError):
    """publish_sync's OWN budget timeout: the dispatch did not complete
    within ``timeout`` seconds and was cancelled.

    Distinct by type from a TimeoutError raised BY application code (a
    listener), which propagates out of publish_sync unchanged — on Python
    3.11+ ``concurrent.futures.TimeoutError`` IS ``TimeoutError``, so
    without the dedicated type the two are indistinguishable and the
    testing plugin's scenario runner would swallow real application failures
    as budget overruns. Subclasses TimeoutError, so
    ``except TimeoutError`` handlers also catch it.
    """


# ---------------------------------------------------------------------------
# SECTION 1: The persistent thread-pool event loop
# ---------------------------------------------------------------------------
# Used when publish_sync() is called from a context with no running loop.
# We start one loop in a daemon thread on first use and reuse it for all
# subsequent calls. Cheaper than spinning up asyncio.run() each time, and
# avoids loop-policy conflicts with frameworks that have their own loops.

_loop: asyncio.AbstractEventLoop | None = None
_loop_lock = threading.Lock()

# Runs the sync listeners of the persistent loop. The loop's default executor is
# where asyncio.to_thread() calls of async listeners run, and one of those can
# block on a publish_sync() whose sync listener then needs a thread.
_listener_executor: ThreadPoolExecutor | None = None


# asyncio.to_thread copies the dispatch context into its worker, and
# run_coroutine_threadsafe copies it back onto the loop on a nested publish.
_daemon_depth = contextvars.ContextVar("modulith_sync_dispatch_depth", default=0)
_daemon_worker = threading.local()
_T = TypeVar("_T")


def _mark_daemon_worker(depth: int) -> None:
    # A worker occupies its pool slot even inside an explicitly empty Context.
    _daemon_worker.depth = depth


class _DaemonExecutor(ThreadPoolExecutor):
    """Keep a nested dispatch on the same loop without waiting for its caller's pool."""

    def __init__(self, max_workers: int | None = None) -> None:
        super().__init__(
            max_workers,
            thread_name_prefix="asyncio",
            initializer=_mark_daemon_worker,
            initargs=(1,),
        )
        # All default workers may be waiting in publish_sync(). Nested work
        # can itself wait for a sync listener, so it needs a third pool.
        self._nested = ThreadPoolExecutor(
            max_workers,
            thread_name_prefix="modulith-sync-offload",
            initializer=_mark_daemon_worker,
            initargs=(2,),
        )

    def submit(self, fn: Callable[..., _T], /, *args: Any, **kwargs: Any) -> Future[_T]:
        if _daemon_depth.get() > 1:
            # run_in_executor doesn't copy the dispatch context as to_thread does.
            # Keep the pool thread's own context empty on inheriting runtimes.
            ctx = contextvars.copy_context()
            return contextvars.Context().run(
                lambda: self._nested.submit(ctx.run, fn, *args, **kwargs)
            )
        return super().submit(fn, *args, **kwargs)

    def shutdown(self, wait: bool = True, *, cancel_futures: bool = False) -> None:
        super().shutdown(wait=wait, cancel_futures=cancel_futures)
        self._nested.shutdown(wait=wait, cancel_futures=cancel_futures)


def _forget_loop_in_child() -> None:
    """Drop the loop state a forked child inherits, so its first call starts its own.

    fork() copies the cached loop but not the daemon thread that ran it, so a
    child that reused the loop queued dispatches nothing would run. A copied
    ``_loop_lock`` stays locked for good when another parent thread held it at
    fork time, because no child thread exists to release it.
    """
    global _loop, _loop_lock, _listener_executor, _daemon_worker
    _loop = None
    _loop_lock = threading.Lock()
    _listener_executor = None
    _daemon_worker = threading.local()
    _daemon_depth.set(0)
    _in_sync_listener.set(False)


if hasattr(os, "register_at_fork"):  # absent on Windows
    os.register_at_fork(after_in_child=_forget_loop_in_child)


def _run_until_stopped(loop: asyncio.AbstractEventLoop, listeners: ThreadPoolExecutor) -> None:
    """Run ``loop`` until ``loop.stop()``, whatever its tasks raise.

    asyncio lets a task's ``SystemExit`` or ``KeyboardInterrupt`` out of
    ``run_forever()``; the task keeps the exception, and the loop can go on. If
    the thread ended instead, every later publish_sync() would wait on a loop
    that nothing runs.
    """
    global _loop, _listener_executor
    try:
        while True:
            with contextlib.suppress(SystemExit, KeyboardInterrupt):
                return loop.run_forever()
    finally:
        with _loop_lock:
            if _loop is loop:
                _loop = None
                _listener_executor = None
        listeners.shutdown(wait=False)
        loop.close()  # shuts down both pools owned by _DaemonExecutor


def _stop_at_exit(loop: asyncio.AbstractEventLoop) -> None:
    """Stop ``loop`` and forget it, so a later publish_sync() starts a fresh one.

    atexit runs handlers last-registered-first, so this runs before any
    handler the application registered ahead of the first publish_sync().
    """
    global _loop, _listener_executor
    with _loop_lock:
        if _loop is not loop:  # already stopped, or inherited across fork()
            return
        _loop = None
        _listener_executor = None
        loop.call_soon_threadsafe(loop.stop)


def _get_or_create_loop() -> asyncio.AbstractEventLoop:
    """Return a long-lived event loop running on a daemon thread.

    First call: starts a thread, creates a loop, runs it forever.
    Subsequent calls: returns the same loop, except in a process forked after
    the first call, whose own first call starts a new loop and thread, and
    after interpreter shutdown stopped the loop (a publish_sync() from an
    atexit handler).
    Thread-safe via _loop_lock.
    """
    if _loop is not None:
        return _loop
    with _loop_lock:
        if _loop is not None:  # double-checked locking
            return _loop  # type: ignore[unreachable]
        # The loop keeps callbacks created at startup for its entire lifetime.
        # Only the submitted dispatch should inherit the caller's context.
        return contextvars.Context().run(_start_loop)


def _start_loop() -> asyncio.AbstractEventLoop:
    global _loop, _listener_executor
    loop = asyncio.new_event_loop()
    loop.set_default_executor(_DaemonExecutor())
    listeners = ThreadPoolExecutor(thread_name_prefix="modulith-sync-listener")
    thread = threading.Thread(
        target=_run_until_stopped,
        args=(loop, listeners),
        name="modulith-sync-loop",
        daemon=True,
    )
    thread.start()
    _listener_executor = listeners
    _loop = loop
    atexit.register(_stop_at_exit, loop)
    return loop


# ---------------------------------------------------------------------------
# SECTION 2: publish_sync()
# ---------------------------------------------------------------------------
# The user-facing sync entrypoint. Detects context and dispatches.


# Set (in the copied context) for the duration of a sync listener's body by
# wrap_sync_listener below. Lets a nested publish_sync() — a sync listener
# publishing a follow-up event — detect that it is running inside the shared
# executor and pick the fresh-thread dispatch path instead of competing for
# the same bounded pool that is running its caller.
_in_sync_listener: contextvars.ContextVar[bool] = contextvars.ContextVar(
    "_modulith_in_sync_listener", default=False
)


def publish_sync(event: Any, *, timeout: float | None = 30.0) -> None:
    """Publish an event from synchronous code.

    Detection strategy:
      1. A loop is running in the current thread (accidentally called from
         inside async code): raise RuntimeError — use ``await publish(event)``
         instead. ``asyncio.get_running_loop()`` is thread-local, so a running
         loop it returns is by construction *this* thread's; a loop running on
         a different thread (e.g. FastAPI's main-thread loop while a sync view
         runs in Starlette's threadpool) is invisible here and falls through
         to case 2 — exactly what those callers need.
      2. Called from inside a *sync listener* (itself running in the daemon
         loop's executor): dispatch on a fresh short-lived thread + loop.
         Nested dispatches must not compete for the same bounded executor
         that is running their caller — with a shared pool, N concurrent
         outer listeners each blocking on a nested publish_sync() exhaust the
         pool (spurious TimeoutErrors under load; a permanent deadlock with
         ``timeout=None``).
      3. Otherwise (no loop in this thread): dispatch on the persistent
         daemon-thread loop from _get_or_create_loop() and block on the
         result. Covers plain scripts, threadpool sync views, and sync code an
         async listener runs with ``asyncio.to_thread``, so the async listeners
         of all of these share one loop and can share one async client. A process
         created with ``os.fork()`` after the first call starts a loop of its
         own, so publish_sync() also works in the child.

    In async listeners prefer ``await publish(event)``. When synchronous code
    called via ``asyncio.to_thread`` publishes again, the daemon loop uses its
    own separate pool for that dispatch's thread work. A custom default executor
    or another level of nesting can exhaust the available workers. In these
    cases an unbounded nested wait raises RuntimeError.

    The timeout protects against listener deadlocks. None disables it.
    Default of 30s matches typical HTTP timeouts; pass ``timeout`` per call
    to change it (no configuration key sets it).
    On timeout, the submitted dispatch is cancelled (best-effort: the
    cancellation lands at the coroutine's next await point, so a sync
    listener already blocking inside an executor thread still runs to
    completion there, but the abandoned dispatch does not accumulate on
    the shared persistent loop).

    The first call also bootstraps modulith, lazily, as the first
    ``publish()`` does. The bootstrap runs on the calling thread, before the
    event is handed to the daemon-thread loop and outside ``timeout``: it
    sees the caller's stack, so the application package is auto-detected
    from the module that called publish_sync(), and a failing bootstrap
    raises its own error from this call. A later call finds modulith
    already bootstrapped and skips it. Called from sync code, bootstrap
    starts no outbox retry loop, because no event loop is running on that
    thread: with a durable outbox bound from ``outbox_url``, the retry loop
    and its crash-recovery sweep start at the first publish made inside a
    bound session. They run on the server's loop when that publish comes from
    a ``def`` route, and on the daemon-thread loop otherwise.

    Calling publish_sync() while modulith is bootstrapping on this same
    thread (module code imported by discovery) raises RuntimeError
    immediately instead of deadlocking against the bootstrap lock until the
    timeout expires. What ``publish()`` refuses with a TypeError, such as a class
    in place of an event instance, raises it here too.

    From an ``atexit`` handler, only async listeners run. Python shuts its
    thread pools down before atexit handlers run, so a plain-def listener,
    which runs in one, fails at once with RuntimeError ("cannot schedule new
    futures after interpreter shutdown").

    Example::

        publish_sync(OrderCreated(order_id="o-1"))
    """
    from concurrent.futures import TimeoutError as FuturesTimeoutError

    from .runtime import _require_event_instance, _runtime

    _require_event_instance(event, "publish_sync")
    if _runtime._bootstrapping_thread == threading.get_ident():
        raise RuntimeError(
            "publish_sync() called while modulith is bootstrapping on this "
            "thread (typically from module code imported during discovery). "
            "Import time is for registering listeners; publish after startup."
        )

    try:
        running_loop = asyncio.get_running_loop()
    except RuntimeError:
        running_loop = None

    if running_loop is not None:
        # Same thread as a running loop: .result() would deadlock it.
        raise RuntimeError(
            "publish_sync() called from inside an async context on the same "
            "thread as the event loop. Use `await publish(event)` instead."
        )

    # Bootstrap here, not on the loop thread: package auto-detection walks THIS
    # thread's call stack, and a failure should raise from the caller's frame.
    _runtime.ensure_bootstrapped(type(event))
    _runtime._question_a_value_that_is_no_event(event, "publish_sync")
    if _runtime._outbox_owns_dispatch():
        from .builtin import outbox

        outbox._start_on_the_servers_loop()

    module = None
    if _runtime._dev_events is not None or _runtime.plugin_manager.has_plugin(
        "modulith.builtin.observability"
    ):
        from .builtin.observability import _detect_calling_module

        module = _detect_calling_module(event)
    if _in_sync_listener.get():
        _run_nested_dispatch(_runtime.publish(event, _sync_module=module), event, timeout)
        return

    loop = _get_or_create_loop()
    worker_depth = getattr(_daemon_worker, "depth", 0)
    depth = max(_daemon_depth.get(), worker_depth)
    if depth and timeout is None and (depth > 1 or not worker_depth):
        raise RuntimeError(
            "publish_sync(timeout=None) from an async listener's worker can deadlock "
            "the executor. Use await publish(event) in the listener or set a finite timeout."
        )
    token = _daemon_depth.set(depth + 1)
    try:
        future = asyncio.run_coroutine_threadsafe(
            _runtime.publish(event, _sync_module=module), loop
        )
    finally:
        _daemon_depth.reset(token)

    try:
        future.result(timeout=timeout)
    except FuturesTimeoutError as exc:
        if future.done() and not future.cancelled() and future.exception() is exc:
            # The dispatch COMPLETED by raising this very exception — on 3.11+
            # FuturesTimeoutError is TimeoutError, so a listener's own
            # TimeoutError lands in this handler too. That is an application
            # failure, not a budget overrun: surface it unchanged.
            # Identity — not ``done()`` alone — is the
            # discriminator: an expired wait raises a FRESH bare TimeoutError
            # that is never the future's stored exception, so even when the
            # dispatch completes inside the race window between budget expiry
            # and this check, a genuine overrun still converts to
            # PublishSyncTimeout below instead of leaking the bare error.
            raise
        # Budget overrun. Cancel the dispatch: without this, a hung listener
        # keeps running (or hanging) invisibly on the process-lifetime daemon
        # loop after the caller was already told it failed — one abandoned
        # task per timed-out call, forever. (A no-op when the dispatch
        # completed inside the race window above.)
        future.cancel()
        logger.warning(
            "publish_sync timeout after %s s for %s",
            timeout,
            type(event).__name__,
        )
        message = f"publish_sync({type(event).__name__}) did not complete within {timeout}s"
        if depth:
            message += (
                ". Nested thread work may have exhausted the executor. "
                "Use await publish(event) in the async listener."
            )
        raise PublishSyncTimeout(message) from exc


def _run_nested_dispatch(
    coro: Coroutine[Any, Any, None], event: Any, timeout: float | None
) -> None:
    """Run a nested publish coroutine on a fresh thread with its own loop.

    Used when publish_sync() is called from inside a sync listener (see
    detection case 2). The fresh loop gives the nested dispatch its own
    event loop AND its own default executor, so nested sync listeners never
    queue behind — or deadlock against — the bounded pool slot occupied by
    their caller.

    Three properties a bare ``asyncio.run(coro)`` on a fresh thread doesn't
    give us, all needed here:

      * ContextVar propagation. Only the dispatch task inherits the calling
        listener's context. The loop may outlive the request by hours.
      * Cross-thread cancellation on timeout. ``asyncio.run`` hands back no
        handle once it's running, so a timed-out nested call would abandon
        the coroutine to run (or hang) unobserved for as long as it liked —
        forever, for a permanently-hung listener. Creating the task
        ourselves keeps a reference this function can cancel via
        ``call_soon_threadsafe`` from the calling thread, bounding the
        nested thread's lifetime to "until cancellation lands" instead of
        "until the hung coroutine finishes."
      * Background work. A task a listener starts outlives the dispatch, as it
        does on the persistent loop: the caller gets its result at once, and
        the thread and its loop end when the last task does.
    """
    from concurrent.futures import Future
    from concurrent.futures import TimeoutError as FuturesTimeoutError

    deadline = None if timeout is None else time.monotonic() + timeout
    message = f"publish_sync({type(event).__name__}) did not complete within {timeout}s"
    done: Future[None] = Future()
    abandoned = threading.Event()
    running: asyncio.Task[None] | None = None
    ctx = contextvars.copy_context()

    async def dispatch() -> None:
        nonlocal running
        # Register before checking abandonment. A timeout either sees the
        # running task to cancel or precedes this check and prevents entry.
        running = asyncio.current_task()
        if abandoned.is_set() or (deadline is not None and time.monotonic() >= deadline):
            coro.close()
            raise PublishSyncTimeout(message)
        await coro

    def run_dispatch() -> asyncio.AbstractEventLoop | None:
        try:
            loop = asyncio.new_event_loop()
        except BaseException as exc:
            coro.close()
            done.set_exception(exc)
            return None
        guarded = dispatch()
        try:
            asyncio.set_event_loop(loop)
            loop.run_until_complete(loop.create_task(guarded, context=ctx))
        except BaseException as exc:
            if running is None:
                guarded.close()
                coro.close()
            done.set_exception(exc)
        else:
            done.set_result(None)
        return loop

    def _run_on_fresh_loop() -> None:
        nonlocal run_dispatch
        loop = run_dispatch()
        # Drop the entire dispatch closure (task, context and result) before
        # waiting for background tasks such as the outbox retry loop.
        del run_dispatch
        if loop is None:
            return
        try:
            while pending := asyncio.all_tasks(loop):
                # A task's SystemExit leaves the loop but not the other tasks done.
                with contextlib.suppress(SystemExit, KeyboardInterrupt):
                    loop.run_until_complete(asyncio.wait(pending))
            loop.run_until_complete(loop.shutdown_asyncgens())
        finally:
            loop.close()

    thread = threading.Thread(target=_run_on_fresh_loop, name="modulith-sync-nested", daemon=True)
    try:
        contextvars.Context().run(thread.start)
    except BaseException:
        coro.close()
        raise
    try:
        done.result(timeout=None if deadline is None else max(0, deadline - time.monotonic()))
    except FuturesTimeoutError as exc:
        if done.done() and not done.cancelled() and done.exception() is exc:
            # The nested dispatch completed by raising this very TimeoutError
            # — an application failure, not the budget. Same identity
            # discrimination as publish_sync's own wait: the bare
            # TimeoutError an expired wait raises is never the future's stored
            # exception, so a genuine overrun converts to PublishSyncTimeout
            # even when the dispatch completes inside the race window between
            # wait expiry and this check.
            raise
        abandoned.set()
        if running is not None:
            # The task may already have finished and closed its loop.
            with contextlib.suppress(RuntimeError):
                running.get_loop().call_soon_threadsafe(running.cancel)
        logger.warning(
            "publish_sync timeout after %s s for %s (nested dispatch)",
            timeout,
            type(event).__name__,
        )
        raise PublishSyncTimeout(message) from exc


# ---------------------------------------------------------------------------
# SECTION 3: Sync listener support in @listener
# ---------------------------------------------------------------------------
# This function wraps a sync handler so the event bus can call it as if
# it were async. Called from decorators.listener() when the function is
# detected as sync.


def _run_in_listener_context(func: Callable[..., Any], event: Any) -> Any:
    """Executor-thread shim: run the sync handler with the nesting flag set.

    Runs inside the copied context (see wrap_sync_listener), so the flag is
    visible only to code the handler itself calls — a nested publish_sync()
    uses it to pick the fresh-thread dispatch path.
    """
    token = _in_sync_listener.set(True)
    try:
        result = func(event)
    except StopIteration as exc:
        # Python 3.11 cannot store it in the executor's future, so the await on
        # that future would never end.
        raise RuntimeError(
            f"listener {_listener_name(func)} raised StopIteration: give next() a default, "
            "or catch it"
        ) from exc
    finally:
        _in_sync_listener.reset(token)
    if inspect.isgenerator(result) or inspect.isasyncgen(result):
        raise TypeError(
            f"listener {_listener_name(func)} returned a "
            f"{type(result).__name__} that nothing runs, so its work would be lost. Loop "
            "over it inside the listener."
        )
    return result


def wrap_sync_listener(func: Callable[..., Any]) -> Callable[..., Any]:
    """Wrap a sync listener so it runs in a thread-pool executor.

    The bus expects async handlers. We adapt sync ones by submitting them
    to loop.run_in_executor(): on the event loop's default executor, or on
    ``_listener_executor`` for the persistent loop. The returned wrapper has
    the same name and annotations so listener registration sees the right
    event type. An awaitable the handler returns (a plain def wrapping an
    async handler without functools.wraps) is awaited on the loop, not dropped.

    contextvars.copy_context() propagates caller context (values bound in
    ContextVars) into the executor thread. Two sharp edges around the
    popular "bound DB session in a ContextVar" pattern:

      * Only *synchronous* SQLAlchemy sessions/engines work here. An
        ``AsyncSession`` does NOT: sync-style calls on its underlying
        ``sync_session`` must run inside SQLAlchemy's greenlet bridge
        (``AsyncSession.run_sync``), not an arbitrary executor thread, and
        raise ``MissingGreenlet`` if tried. Use an async listener for
        AsyncSession work.
      * Multiple sync listeners for the same event run CONCURRENTLY on
        separate executor threads, each with a *copy* of the same context —
        so a shared bound resource (one session object, say) is touched from
        several OS threads at once with no synchronization. Share only
        thread-safe resources across sync listeners, or give each listener
        its own session/lock.
    """

    @functools.wraps(func)
    async def wrapper(event: Any) -> None:
        loop = asyncio.get_running_loop()
        ctx = contextvars.copy_context()
        executor = _listener_executor if loop is _loop else None
        result = await loop.run_in_executor(
            executor, ctx.run, _run_in_listener_context, func, event
        )
        if inspect.isawaitable(result):
            await result

    # Introspection marker: lets tools and tests identify wrapped sync handlers.
    wrapper.__modulith_sync_wrapped__ = func  # type: ignore[attr-defined]
    return wrapper


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

__all__ = [
    "PublishSyncTimeout",
    "publish_sync",
    "wrap_sync_listener",
]
