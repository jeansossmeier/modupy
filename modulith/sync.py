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
from collections.abc import Callable, Coroutine, Iterator
from concurrent.futures import Future, ThreadPoolExecutor
from typing import Any, TypeVar

from .event_bus import _listener_name

logger = logging.getLogger("modulith.sync")
_T = TypeVar("_T")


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


class _PublishBudget:
    """One deadline across server handoff, loop startup, queuing and dispatch."""

    def __init__(self, event: Any, timeout: float | None) -> None:
        self.deadline = None if timeout is None else time.monotonic() + timeout
        self.message = f"publish_sync({type(event).__name__}) did not complete within {timeout}s"
        self.abandoned = threading.Event()

    def remaining(self) -> float | None:
        return None if self.deadline is None else max(0, self.deadline - time.monotonic())

    def check(self) -> None:
        if self.abandoned.is_set() or self.remaining() == 0:
            raise PublishSyncTimeout(self.message)

    def wait(self, future: Future[_T]) -> _T:
        try:
            return future.result(timeout=self.remaining())
        except TimeoutError as exc:
            # A listener's TimeoutError is the very object in the future.
            # done() alone also matches completion just after the wait expired.
            if future.done() and not future.cancelled() and future.exception() is exc:
                raise
            self.abandoned.set()
            logger.warning("%s", self.message)
            raise PublishSyncTimeout(self.message) from exc


# ---------------------------------------------------------------------------
# SECTION 1: The persistent thread-pool event loop
# ---------------------------------------------------------------------------
# Used when publish_sync() is called from a context with no running loop.
# We start one loop in a daemon thread on first use and reuse it for all
# subsequent calls. Cheaper than spinning up asyncio.run() each time, and
# avoids loop-policy conflicts with frameworks that have their own loops.

_loop: asyncio.AbstractEventLoop | None = None
_loop_lock = threading.Lock()
_starting: Future[asyncio.AbstractEventLoop] | None = None
# The value records the owning loop and whether this call occupies one of
# its default workers. Registration and loop retirement share the same lock.
_submissions: dict[Future[None], tuple[asyncio.AbstractEventLoop, bool]] = {}

# Runs the sync listeners of the persistent loop. The loop's default executor is
# where asyncio.to_thread() calls of async listeners run, and one of those can
# block on a publish_sync() whose sync listener then needs a thread.
_listener_executor: ThreadPoolExecutor | None = None
# A fresh dispatch can return to the daemon through an explicit executor
# that carries neither ContextVars nor our thread-local worker marker.
_listener_spares: dict[ThreadPoolExecutor, _ListenerSpare] = {}


# asyncio.to_thread copies the dispatch context into its worker, and
# run_coroutine_threadsafe copies it back onto the loop on a nested publish.
_daemon_depth = contextvars.ContextVar("modulith_sync_dispatch_depth", default=0)
_daemon_worker = threading.local()


@contextlib.contextmanager
def _locked_loop(budget: _PublishBudget | None) -> Iterator[None]:
    remaining = budget.remaining() if budget is not None else None
    if not _loop_lock.acquire(timeout=-1 if remaining is None else remaining):
        assert budget is not None
        raise PublishSyncTimeout(budget.message)
    try:
        yield
    finally:
        _loop_lock.release()


class _ListenerSpare(ThreadPoolExecutor):
    """Shared by all listeners waiting in one pool until the last one returns."""

    waiters = 0


@contextlib.contextmanager
def _park_listener(budget: _PublishBudget) -> Iterator[None]:
    pool = getattr(_daemon_worker, "listener_pool", None)
    if pool is None:
        yield
        return

    # Register before starting the nested loop. No spare thread is started
    # unless a listener actually needs to bypass this occupied pool.
    with _locked_loop(budget):
        spare = _listener_spares.get(pool)
        if spare is None:
            spare = _ListenerSpare(thread_name_prefix="modulith-sync-listener")
            _listener_spares[pool] = spare
        spare.waiters += 1
    try:
        yield
    finally:
        with _loop_lock:
            spare.waiters -= 1
            if not spare.waiters:
                del _listener_spares[pool]
                spare.shutdown(wait=False)


@contextlib.contextmanager
def _listener_pool(loop: asyncio.AbstractEventLoop) -> Iterator[ThreadPoolExecutor | None]:
    if loop is not _loop:
        yield None
        return

    # Keep the spare alive through submit. A listener on the spare can
    # itself be waiting for a nested dispatch via a custom executor.
    with _loop_lock:
        pool = _listener_executor
        if loop is not _loop or pool is None:
            raise RuntimeError("publish_sync() event loop stopped")
        while pool in _listener_spares:
            pool = _listener_spares[pool]
        yield pool


def _mark_daemon_worker(depth: int) -> None:
    # A worker occupies its pool slot even inside an explicitly empty Context.
    _daemon_worker.depth = depth


class _ContextExecutor(ThreadPoolExecutor):
    """Carry the same request and transaction at every managed offload depth."""

    def submit(self, fn: Callable[..., _T], /, *args: Any, **kwargs: Any) -> Future[_T]:
        ctx = contextvars.copy_context()
        # Keep the pool thread's own context empty on inheriting runtimes.
        submit = super().submit
        return contextvars.Context().run(lambda: submit(ctx.run, fn, *args, **kwargs))


class _DaemonExecutor(_ContextExecutor):
    """Keep a nested dispatch on the same loop without waiting for its caller's pool."""

    def __init__(self, max_workers: int | None = None) -> None:
        super().__init__(
            max_workers,
            thread_name_prefix="asyncio",
            initializer=_mark_daemon_worker,
            initargs=(1,),
        )
        self._capacity = getattr(self, "_max_workers", 1)
        self._pending = 0
        # All default workers may be waiting in publish_sync(). Nested work
        # can itself wait for a sync listener, so it needs a third pool.
        self._nested = _ContextExecutor(
            max_workers,
            thread_name_prefix="modulith-sync-offload",
            initializer=_mark_daemon_worker,
            initargs=(2,),
        )

    def submit(self, fn: Callable[..., _T], /, *args: Any, **kwargs: Any) -> Future[_T]:
        depth = _daemon_depth.get()
        # An outer or empty context can hide a parked ancestor. At depth
        # one, keep free default slots available to independent publishers.
        with _loop_lock:
            nested = depth > 1 or (
                (not depth or self._pending >= self._capacity)
                and any(owner is _loop and parked for owner, parked in _submissions.values())
            )
            if not nested:
                self._pending += 1
        if nested:
            return self._nested.submit(fn, *args, **kwargs)
        try:
            future = super().submit(fn, *args, **kwargs)
        except BaseException:
            self._finished()
            raise
        future.add_done_callback(self._finished)
        return future

    def _finished(self, future: Future[Any] | None = None) -> None:
        with _loop_lock:
            self._pending -= 1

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
    global _loop, _loop_lock, _daemon_worker, _starting, _submissions
    global _listener_executor, _listener_spares
    _loop = None
    _loop_lock = threading.Lock()
    _starting = None
    _submissions = {}
    _listener_executor = None
    _listener_spares = {}
    _daemon_worker = threading.local()
    _daemon_depth.set(0)
    _in_sync_listener.set(False)


if hasattr(os, "register_at_fork"):  # absent on Windows
    os.register_at_fork(after_in_child=_forget_loop_in_child)


def _run_until_stopped(loop: asyncio.AbstractEventLoop) -> None:
    """A background task's SystemExit or KeyboardInterrupt leaves run_forever
    but belongs to that task. Resume the other tasks until an explicit stop.
    """
    while True:
        with contextlib.suppress(SystemExit, KeyboardInterrupt):
            return loop.run_forever()


def _retire_loop(loop: asyncio.AbstractEventLoop) -> None:
    global _loop, _listener_executor
    with _loop_lock:
        if _loop is loop:
            _loop = None
            _listener_executor = None
        pending = [future for future, (owner, _) in _submissions.items() if owner is loop]

    # loop.stop() can precede either the submission callback or the callback
    # that transfers a task's result. Wake even callers with no timeout.
    for future in pending:
        future.cancel()

    async def cancel_pending() -> None:
        # Run after queued submission callbacks have created their tasks.
        # Cancellation may have to travel through several layers of gather().
        tasks = asyncio.all_tasks() - {asyncio.current_task()}
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.wait(tasks, timeout=1)

    with contextlib.suppress(RuntimeError):
        _run_to_completion(loop, loop.create_task(cancel_pending()))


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


def _get_or_create_loop(budget: _PublishBudget | None = None) -> asyncio.AbstractEventLoop:
    """Share one startup, allowing each caller to stop waiting independently."""
    global _starting
    with _locked_loop(budget):
        if _loop is not None:
            return _loop
        if _starting is None:
            ready: Future[asyncio.AbstractEventLoop] = Future()
            thread = threading.Thread(
                target=_start_loop, args=(ready,), name="modulith-sync-loop", daemon=True
            )
            # Startup callbacks live as long as the loop. Only individual
            # dispatches should inherit the caller's context.
            contextvars.Context().run(thread.start)
            _starting = ready
        starting = _starting
    return starting.result() if budget is None else budget.wait(starting)


def _start_loop(ready: Future[asyncio.AbstractEventLoop]) -> None:
    global _loop, _listener_executor, _starting
    try:
        loop = asyncio.new_event_loop()
        loop.set_default_executor(_DaemonExecutor())
        listeners = ThreadPoolExecutor(thread_name_prefix="modulith-sync-listener")
    except BaseException as exc:
        with _loop_lock:
            _starting = None
        ready.set_exception(exc)
        return

    stop = functools.partial(_stop_at_exit, loop)
    atexit.register(stop)
    with _loop_lock:
        _listener_executor = listeners
        _loop = loop
        _starting = None
    ready.set_result(loop)
    try:
        _run_until_stopped(loop)
    finally:
        atexit.unregister(stop)
        try:
            _retire_loop(loop)
        finally:
            listeners.shutdown(wait=False)
            loop.close()  # shuts down both pools owned by _DaemonExecutor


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

    On the framework's loops, the managed default executors copy ContextVars,
    including a bound transaction, even for ``run_in_executor(None, ...)``.
    Use ``asyncio.to_thread`` for portable propagation on other loops or custom
    executors. Avoid using the same session concurrently from multiple workers.

    The timeout protects against listener deadlocks. None disables it.
    Default of 30s matches typical HTTP timeouts; pass ``timeout`` per call
    to change it (no configuration key sets it).
    The budget includes server handoff and loop startup. A publish still
    queued at expiry will never start. Cancellation after dispatch starts
    is best-effort and cannot undo writes or stop a running sync listener.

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
    budget = _PublishBudget(event, timeout)
    _runtime._question_a_value_that_is_no_event(event, "publish_sync")
    if _runtime._outbox_owns_dispatch():
        from .builtin import outbox

        outbox._start_on_the_servers_loop(budget.deadline)
        budget.check()

    module = None
    if _runtime._dev_events is not None or _runtime.plugin_manager.has_plugin(
        "modulith.builtin.observability"
    ):
        from .builtin.observability import _detect_calling_module

        module = _detect_calling_module(event)
    if _in_sync_listener.get() or getattr(_daemon_worker, "in_listener", False):
        with _park_listener(budget):
            _run_nested_dispatch(
                _runtime.publish(event, _sync_module=module), event, timeout, budget=budget
            )
        return

    loop = _get_or_create_loop(budget)
    worker_depth = getattr(_daemon_worker, "depth", 0)
    depth = max(_daemon_depth.get(), worker_depth)
    caller = threading.current_thread()
    if depth:
        budget.message += (
            ". Nested thread work may have exhausted the executor. "
            "Use await publish(event) in the async listener."
        )

    async def dispatch() -> None:
        # Cancellation of run_coroutine_threadsafe alone can arrive *after*
        # the first step. Check before even creating the publish coroutine.
        budget.check()
        if loop is not _loop:
            raise RuntimeError("publish_sync() event loop stopped")
        if timeout is None:
            # A replacement default pool has no worker initializer. Check on
            # the loop, after submit() has finished registering the thread.
            pool = getattr(loop, "_default_executor", None)
            custom_worker = not isinstance(pool, _DaemonExecutor) and caller in getattr(
                pool, "_threads", ()
            )
            if custom_worker or (depth and (depth > 1 or not worker_depth)):
                raise RuntimeError(
                    "publish_sync(timeout=None) from an async listener's worker can deadlock "
                    "the executor. Use await publish(event) in the listener or set a finite timeout."
                )
        await _runtime.publish(event, _sync_module=module)

    with _locked_loop(budget):
        budget.check()
        if loop is not _loop:
            raise RuntimeError("publish_sync() event loop stopped")
        token = _daemon_depth.set(depth + 1)
        guarded = dispatch()
        try:
            future = asyncio.run_coroutine_threadsafe(guarded, loop)
        except BaseException:
            guarded.close()
            raise
        finally:
            _daemon_depth.reset(token)
        _submissions[future] = loop, worker_depth == 1
    try:
        budget.wait(future)
    except PublishSyncTimeout:
        future.cancel()
        raise
    finally:
        with _loop_lock:
            del _submissions[future]


def _run_to_completion(loop: asyncio.AbstractEventLoop, task: asyncio.Task[Any]) -> None:
    """Only the observed task's completion and exception belong to its caller."""
    completed = False

    def stop(_: asyncio.Task[Any]) -> None:
        nonlocal completed
        completed = True
        loop.stop()

    task.add_done_callback(stop)
    # Another task can interrupt run_forever even in the same batch of
    # callbacks as stop(). Never wait for an already-consumed stop callback.
    while not completed:
        try:
            loop.run_forever()
        except (SystemExit, KeyboardInterrupt):
            continue
        if not task.done():
            task.remove_done_callback(stop)
            task.cancel()
            raise RuntimeError("publish_sync() event loop stopped before dispatch completed")
    task.result()


def _mark_nested_worker() -> None:
    # A raw offload on a fresh loop can still have an ancestor occupying a
    # listener slot on the daemon, even if it clears its entire Context.
    _daemon_worker.in_listener = True


def _run_nested_dispatch(
    coro: Coroutine[Any, Any, None],
    event: Any,
    timeout: float | None,
    *,
    budget: _PublishBudget | None = None,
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

    if budget is None:
        budget = _PublishBudget(event, timeout)
    done: Future[None] = Future()
    running: asyncio.Task[None] | None = None
    ctx = contextvars.copy_context()

    async def dispatch() -> None:
        nonlocal running
        # Register before checking abandonment. A timeout either sees the
        # running task to cancel or precedes this check and prevents entry.
        running = asyncio.current_task()
        try:
            budget.check()
        except PublishSyncTimeout:
            coro.close()
            raise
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
            loop.set_default_executor(_ContextExecutor(initializer=_mark_nested_worker))
            _run_to_completion(loop, loop.create_task(guarded, context=ctx))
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
                # Release completed tasks and their request contexts even
                # when another task (e.g. outbox retry) lives indefinitely.
                wait = asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
                _run_to_completion(loop, loop.create_task(wait))
            _run_to_completion(loop, loop.create_task(loop.shutdown_asyncgens()))
        finally:
            loop.close()

    thread = threading.Thread(target=_run_on_fresh_loop, name="modulith-sync-nested", daemon=True)
    try:
        contextvars.Context().run(thread.start)
    except BaseException:
        coro.close()
        raise
    try:
        budget.wait(done)
    except PublishSyncTimeout:
        if running is not None:
            # The task may already have finished and closed its loop.
            with contextlib.suppress(RuntimeError):
                running.get_loop().call_soon_threadsafe(running.cancel)
        raise


# ---------------------------------------------------------------------------
# SECTION 3: Sync listener support in @listener
# ---------------------------------------------------------------------------
# This function wraps a sync handler so the event bus can call it as if
# it were async. Called from decorators.listener() when the function is
# detected as sync.


def _run_in_listener_context(
    func: Callable[..., Any], event: Any, pool: ThreadPoolExecutor | None
) -> Any:
    """Executor-thread shim: run the sync handler with the nesting flag set.

    Runs inside the copied context (see wrap_sync_listener), so the flag is
    visible only to code the handler itself calls — a nested publish_sync()
    uses it to pick the fresh-thread dispatch path.
    """
    token = _in_sync_listener.set(True)
    previous = getattr(_daemon_worker, "in_listener", False)
    previous_pool = getattr(_daemon_worker, "listener_pool", None)
    _daemon_worker.in_listener = True
    _daemon_worker.listener_pool = pool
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
        _daemon_worker.in_listener = previous
        _daemon_worker.listener_pool = previous_pool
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
        with _listener_pool(loop) as pool:
            pending = loop.run_in_executor(
                pool, ctx.run, _run_in_listener_context, func, event, pool
            )
        result = await pending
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
