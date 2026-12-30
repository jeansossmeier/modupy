"""Behavioral tests for the sync entrypoint and sync-listener support.

Covers modulith/sync.py — publish_sync() context detection/dispatch (including
in a forked child) and wrap_sync_listener() executor dispatch + contextvars
propagation — plus the end-to-end sync @listener path. No mocks: real runtime,
real event loop(s), real threads, and a real forked process (same style as the
rest of the suite).

The runtime needs configuration before bootstrap; these tests use
auto_discover=False so bootstrap builds the bus and flushes the listeners they
register directly, without importing a real package from disk.

Importing publish_sync from the top-level package (not modulith.sync) also
guards the public-API export — sync-only users have no other entrypoint.

NOTE: this module intentionally does NOT use `from __future__ import
annotations`. @listener reads the event type from the listener's parameter
annotation at runtime; PEP 563 would stringize it. The event classes here are
defined in local scope, so the realistic resolution path (typing.get_type_hints
over a module's globals) cannot see them — real annotations keep these tests
focused on sync behavior rather than annotation resolution.
"""

import argparse
import asyncio
import contextvars
import gc
import json
import os
import signal
import subprocess
import sys
import threading
import time
import warnings
import weakref
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from functools import partial
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from textwrap import dedent
from typing import Any

import httpx
import pytest

from modulith import (
    ConfigurationError,
    configure,
    event,
    listener,
    publish,
    publish_sync,
)
from modulith import sync as sync_module
from modulith.sync import wrap_sync_listener


@pytest.fixture(autouse=True)
def _reset_runtime():
    """Each test gets a clean runtime + manifest registry."""
    from modulith import manifest as manifest_module
    from modulith.runtime import _runtime

    _runtime._reset_for_testing()
    manifest_module._reset_for_testing()
    yield
    _runtime._reset_for_testing()
    manifest_module._reset_for_testing()


# ---------------------------------------------------------------------------
# publish_sync() — context detection & dispatch
# ---------------------------------------------------------------------------


def test_publish_sync_no_running_loop_dispatches() -> None:
    """Pure sync context (no running loop) → dispatches via the daemon loop."""
    configure(package="synctest", auto_discover=False)

    @event
    @dataclass(frozen=True)
    class Pinged:
        value: int

    received: list[int] = []

    @listener
    async def on_ping(evt: Pinged) -> None:
        received.append(evt.value)

    publish_sync(Pinged(value=7))

    assert received == [7]


def test_cold_publish_sync_releases_the_first_event(tmp_path: Path) -> None:
    """A fresh interpreter has no persistent loop yet, regardless of test order."""
    script = tmp_path / "cold.py"
    script.write_text(
        dedent(
            """
            import asyncio
            import contextvars
            import gc
            import weakref
            from dataclasses import dataclass

            from modulith import configure, event, listener, publish_sync
            from modulith.sync import _get_or_create_loop

            configure(package="cold", auto_discover=False, observability=False)

            @event
            @dataclass(frozen=True)
            class Ping:
                value: int

            request = contextvars.ContextVar("request")
            refs = []

            @listener
            async def receive(evt: Ping) -> None:
                assert request.get().value == evt.value

            def send(value):
                evt = Ping(value)
                metadata = Ping(value)
                refs.extend([weakref.ref(evt), weakref.ref(metadata)])
                token = request.set(metadata)
                try:
                    publish_sync(evt, timeout=5)
                finally:
                    request.reset(token)

            for value in range(5):
                send(value)
            # The caller can resume while the last loop callback is still
            # returning the result. Let that callback unwind before collecting.
            asyncio.run_coroutine_threadsafe(asyncio.sleep(0), _get_or_create_loop()).result(5)
            gc.collect()
            assert not any(ref() is not None for ref in refs), [ref() for ref in refs]
            """
        )
    )
    result = subprocess.run(
        [sys.executable, str(script)],
        capture_output=True,
        text=True,
        timeout=30,
        cwd=tmp_path,
        check=False,
    )
    assert result.returncode == 0, result.stderr


def test_sync_publisher_metadata_is_scoped_to_the_before_hook() -> None:
    from modulith.builtin.observability import _sync_caller

    configure(package="synctest", auto_discover=False)

    @event
    @dataclass(frozen=True)
    class Tick:
        pass

    @listener
    async def on_tick(evt: Tick) -> None:
        assert _sync_caller.get() is None

    publish_sync(Tick(), timeout=5)


def test_publish_sync_from_worker_thread_dispatches() -> None:
    """Starlette-style sync view: a worker thread with no running loop.

    Starlette runs sync views in a threadpool, so the calling thread has no
    running event loop and publish_sync() falls back to the persistent daemon
    loop. (asyncio.get_running_loop() only ever returns the *current* thread's
    loop, so the "submit to a loop on another thread" branch is not reached
    this way — the threadpool-view path is exactly this daemon-loop fallback.)
    """
    configure(package="synctest", auto_discover=False)

    @event
    @dataclass(frozen=True)
    class Tick:
        n: int

    received: list[int] = []

    @listener
    async def on_tick(evt: Tick) -> None:
        received.append(evt.n)

    errors: list[Exception] = []

    def worker() -> None:
        try:
            publish_sync(Tick(n=9))
        except Exception as exc:
            errors.append(exc)

    t = threading.Thread(target=worker)
    t.start()
    t.join(timeout=10)

    assert not errors
    assert received == [9]


def test_publish_sync_timeout_raises() -> None:
    """A listener that does not finish in time → TimeoutError."""
    configure(package="synctest", auto_discover=False)

    @event
    @dataclass(frozen=True)
    class Slow:
        pass

    gate = threading.Event()

    @listener
    def slow_listener(evt: Slow) -> None:
        # Sync listener runs in the loop's executor; block it so the dispatch
        # cannot complete within the timeout window.
        gate.wait(timeout=5)

    try:
        with pytest.raises(TimeoutError):
            publish_sync(Slow(), timeout=0.05)
    finally:
        # Release the executor thread so no work lingers past the test.
        gate.set()


async def test_publish_sync_on_loop_thread_raises() -> None:
    """Called from inside a running loop on the same thread → RuntimeError.

    This test runs inside the event loop (asyncio_mode=auto), so publish_sync()
    must detect the same-thread loop and refuse, pointing the caller at
    `await publish(...)` instead.
    """
    configure(package="synctest", auto_discover=False)

    @event
    @dataclass(frozen=True)
    class E:
        pass

    with pytest.raises(RuntimeError, match="async context"):
        publish_sync(E())


# ---------------------------------------------------------------------------
# publish_sync() bootstrap placement
# ---------------------------------------------------------------------------

_ORDERS_MODULE = """
    from dataclasses import dataclass
    from modulith import event, listener

    @event
    @dataclass(frozen=True)
    class OrderPlaced:
        order_id: str

    seen = []

    @listener
    async def on_placed(evt: OrderPlaced) -> None:
        seen.append(evt.order_id)
"""

_API_MODULE = """
    from modulith import publish_sync
    from fakeapp.orders import OrderPlaced

    def fire(order_id):
        publish_sync(OrderPlaced(order_id=order_id), timeout=10)
"""


def _record_bootstrap_threads(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Names of the threads each Runtime._bootstrap call runs on.

    The wrapper is a frame of this test file on the stack package detection
    walks, so a test using it must configure(package=...) explicitly.
    """
    from modulith.runtime import _runtime

    threads: list[str] = []
    real_bootstrap = _runtime._bootstrap

    def recording_bootstrap() -> None:
        threads.append(threading.current_thread().name)
        real_bootstrap()

    monkeypatch.setattr(_runtime, "_bootstrap", recording_bootstrap)
    return threads


def test_publish_sync_as_first_runtime_call_detects_the_package(
    make_fake_app: Callable[..., str],
) -> None:
    """The package comes from the caller's stack, which only exists on the caller's thread."""
    from modulith.runtime import _runtime

    make_fake_app({"orders": _ORDERS_MODULE}, extra_files={"api.py": _API_MODULE})

    api = __import__("fakeapp.api", fromlist=["fire"])
    api.fire("s-1")

    assert _runtime.config is not None and _runtime.config.package == "fakeapp"
    assert sys.modules["fakeapp.orders"].seen == ["s-1"]


def test_publish_sync_bootstrap_failure_raises_on_the_caller_thread(
    make_fake_app: Callable[..., str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A failing bootstrap surfaces its own error, never a loop-thread bootstrap."""
    make_fake_app(
        {"orders": "raise ValueError('orders import blew up')"},
    )
    configure(package="fakeapp")
    threads = _record_bootstrap_threads(monkeypatch)

    @event
    @dataclass(frozen=True)
    class Anything:
        pass

    with pytest.raises(ConfigurationError, match="failed to import"):
        publish_sync(Anything(), timeout=10)

    assert threads == [threading.current_thread().name]


def test_publish_sync_second_call_skips_bootstrap(
    make_fake_app: Callable[..., str], monkeypatch: pytest.MonkeyPatch
) -> None:
    make_fake_app({"orders": _ORDERS_MODULE}, extra_files={"api.py": _API_MODULE})
    configure(package="fakeapp")  # the recording wrapper below sits on the detection stack
    threads = _record_bootstrap_threads(monkeypatch)

    api = __import__("fakeapp.api", fromlist=["fire"])
    api.fire("s-1")
    api.fire("s-2")

    assert sys.modules["fakeapp.orders"].seen == ["s-1", "s-2"]
    assert len(threads) == 1


# ---------------------------------------------------------------------------
# publish_sync() after os.fork()
# ---------------------------------------------------------------------------


def _in_forked_child(work: Callable[[], Any], *, budget: float) -> dict[str, Any] | None:
    """Run ``work()`` in a forked child and return the JSON report it sent back.

    The report is ``{"result": ...}`` or ``{"error": repr(exc)}``. A child still
    running after ``budget`` seconds is killed and reported as ``None``.
    """
    read_fd, write_fd = os.pipe()
    with warnings.catch_warnings():
        # Python 3.12+ warns that fork() in a multi-threaded process may deadlock.
        # The parent's loop thread makes it multi-threaded on purpose: that is the
        # scenario under test.
        warnings.simplefilter("ignore", DeprecationWarning)
        pid = os.fork()
    if pid == 0:
        status = 1
        try:
            os.close(read_fd)
            try:
                report: dict[str, Any] = {"result": work()}
            except BaseException as exc:
                report = {"error": repr(exc)}
            os.write(write_fd, json.dumps(report).encode())
            status = 0
        finally:
            os._exit(status)
    os.close(write_fd)
    try:
        deadline = time.monotonic() + budget
        while True:
            done, wait_status = os.waitpid(pid, os.WNOHANG)
            if done:
                break
            if time.monotonic() > deadline:
                os.kill(pid, signal.SIGKILL)
                os.waitpid(pid, 0)
                return None
            time.sleep(0.01)
        data = os.read(read_fd, 65536)
        if not data:
            return {"error": f"no report; exit code {os.waitstatus_to_exitcode(wait_status)}"}
        parsed: dict[str, Any] = json.loads(data)
        return parsed
    finally:
        os.close(read_fd)


@pytest.mark.skipif(not hasattr(os, "fork"), reason="os.fork is unavailable on this platform")
@pytest.mark.parametrize("loop_lock_held", [False, True], ids=["lock_free", "lock_held"])
def test_publish_sync_works_in_a_forked_child(loop_lock_held: bool) -> None:
    """A child forked after the parent used publish_sync() gets its own loop thread.

    fork() copies the parent's cached loop but not the daemon thread that ran it,
    so a child that reused the loop queued its dispatch where nothing ran it and
    timed out (hung forever under timeout=None). A lock that another parent
    thread held at fork time is copied locked, and nothing in the child would
    ever release it.
    """
    configure(package="synctest", auto_discover=False)

    @event
    @dataclass(frozen=True)
    class Forked:
        who: str

    received: list[str] = []

    @listener
    async def on_forked(evt: Forked) -> None:
        received.append(evt.who)

    publish_sync(Forked(who="parent"))
    assert received == ["parent"]

    def child_publishes() -> list[str]:
        publish_sync(Forked(who="child"), timeout=5)
        return received

    loop_lock = sync_module._loop_lock
    if loop_lock_held:
        loop_lock.acquire()
    try:
        report = _in_forked_child(child_publishes, budget=20)
    finally:
        if loop_lock_held:
            loop_lock.release()

    assert report is not None, "the forked child did not finish within 20s and was killed"
    assert report == {"result": ["parent", "child"]}


def test_publish_sync_survives_a_listener_raising_system_exit() -> None:
    """A listener's SystemExit is that listener's failure; the loop keeps serving.

    asyncio re-raises SystemExit out of run_forever(), which ended the daemon
    loop's thread. The cached loop was still handed out, so that call and every
    later publish_sync() waited out its timeout (forever under timeout=None).
    """
    configure(package="synctest", auto_discover=False)

    @event
    @dataclass(frozen=True)
    class Job:
        n: int

    ran: list[int] = []

    @listener
    def run_job(evt: Job) -> None:
        ran.append(evt.n)
        if evt.n == 1:
            sys.exit("bad job config")

    with pytest.raises(RuntimeError, match="bad job config"):
        publish_sync(Job(n=1), timeout=5)
    publish_sync(Job(n=2), timeout=5)

    assert ran == [1, 2]


def test_publish_sync_from_an_atexit_handler_registered_before_first_use(
    tmp_path: Path,
) -> None:
    """publish_sync() works from an atexit handler the app registered first.

    The first publish_sync() registers the daemon loop's stop with atexit, which
    runs handlers last-registered-first: the loop was stopped before the app's
    handler ran, and its publish_sync() queued on it and waited out the timeout.
    """
    script = tmp_path / "announce.py"
    script.write_text(
        dedent(
            """
            import atexit
            from dataclasses import dataclass

            from modulith import configure, event, listener, publish_sync

            configure(package="exitdemo", auto_discover=False)


            @event
            @dataclass(frozen=True)
            class Announced:
                when: str


            @listener
            async def on_announced(evt: Announced) -> None:
                print(evt.when, flush=True)


            @atexit.register
            def announce_shutdown() -> None:
                publish_sync(Announced("stopping"), timeout=5)


            publish_sync(Announced("started"), timeout=5)
            """
        )
    )
    result = subprocess.run(
        [sys.executable, str(script)],
        capture_output=True,
        text=True,
        timeout=60,
        cwd=tmp_path,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.splitlines() == ["started", "stopping"], result.stderr


def test_publish_sync_from_an_atexit_handler_fails_a_plain_def_listener_at_once(
    tmp_path: Path,
) -> None:
    """A plain-def listener cannot run from an atexit handler, as documented.

    Python shuts its thread pools down before atexit handlers run, so the
    executor the listener needs refuses the work: the listener fails at once
    instead of the publish waiting out its timeout.
    """
    script = tmp_path / "announce_sync.py"
    script.write_text(
        dedent(
            """
            import atexit
            import time
            from dataclasses import dataclass

            from modulith import configure, event, listener, publish_sync

            configure(package="exitdemo", auto_discover=False)


            @event
            @dataclass(frozen=True)
            class Announced:
                when: str


            @listener
            def on_announced(evt: Announced) -> None:
                print(evt.when, flush=True)


            @atexit.register
            def announce_shutdown() -> None:
                started = time.monotonic()
                try:
                    publish_sync(Announced("stopping"), timeout=30)
                except RuntimeError as exc:
                    print(f"RuntimeError: {exc}", flush=True)
                print(f"fast={time.monotonic() - started < 10}", flush=True)


            publish_sync(Announced("started"), timeout=5)
            """
        )
    )
    result = subprocess.run(
        [sys.executable, str(script)],
        capture_output=True,
        text=True,
        timeout=60,
        cwd=tmp_path,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.splitlines() == [
        "started",
        "RuntimeError: cannot schedule new futures after interpreter shutdown",
        "fast=True",
    ], result.stderr


# ---------------------------------------------------------------------------
# wrap_sync_listener() — executor dispatch + contextvars propagation
# ---------------------------------------------------------------------------


async def test_wrap_sync_listener_runs_in_executor_with_contextvars() -> None:
    """The wrapper runs the sync handler off the loop thread and carries the
    caller's ContextVar values into the executor thread."""
    cv: contextvars.ContextVar[str] = contextvars.ContextVar("cv", default="unset")
    cv.set("propagated")

    @dataclass(frozen=True)
    class E:
        pass

    seen: dict[str, object] = {}

    def handler(evt: E) -> None:
        seen["thread"] = threading.get_ident()
        seen["cv"] = cv.get()

    wrapper = wrap_sync_listener(handler)

    # Marker that verify_manifest (D1) and tooling use to recognize wrappers.
    assert wrapper.__modulith_sync_wrapped__ is handler

    await wrapper(E())

    assert seen["cv"] == "propagated"
    assert seen["thread"] != threading.get_ident()


# ---------------------------------------------------------------------------
# End-to-end: a sync @listener dispatched via async publish()
# ---------------------------------------------------------------------------


async def test_sync_listener_runs_on_publish() -> None:
    """A sync @listener actually receives events dispatched via publish()."""
    configure(package="synctest", auto_discover=False)

    @event
    @dataclass(frozen=True)
    class E:
        n: int

    calls: list[int] = []

    @listener
    def handle(evt: E) -> None:  # sync def — wrapped for executor dispatch
        calls.append(evt.n)

    await publish(E(n=3))

    assert calls == [3]


async def test_plain_def_listener_returning_a_coroutine_has_it_awaited() -> None:
    """A plain def that returns a coroutine has it awaited, not dropped.

    That is what a decorator without functools.wraps over an async handler
    registers. The executor ran the plain def, which only created the
    coroutine; it was discarded, so publish() succeeded while the handler body
    never ran (a "never awaited" RuntimeWarning was the only trace).
    """
    configure(package="synctest", auto_discover=False)

    @event
    @dataclass(frozen=True)
    class E:
        n: int

    calls: list[int] = []

    def audited(fn: Callable[[E], Any]) -> Callable[[E], Any]:
        def wrapper(evt: E) -> Any:  # plain def, no functools.wraps
            return fn(evt)

        return wrapper

    @listener
    @audited
    async def handle(evt: E) -> None:
        calls.append(evt.n)

    await publish(E(n=4))

    assert calls == [4]


async def test_sync_listener_stopiteration_fails_publish_instead_of_hanging() -> None:
    """A plain-def listener that lets StopIteration escape fails publish().

    asyncio cannot carry StopIteration across a Future: on Python 3.11 the
    executor future it lands in never resolved, so publish() hung forever (and
    a broker consumer wedged on the message); 3.12+ raised a RuntimeError that
    named generators rather than the listener.
    """
    configure(package="synctest", auto_discover=False)

    @event
    @dataclass(frozen=True)
    class OrderPlaced:
        skus: tuple[str, ...]

    @listener
    def pick_gift(evt: OrderPlaced) -> None:
        next(s for s in evt.skus if s.startswith("GIFT-"))  # no gift line

    with pytest.raises(RuntimeError, match="pick_gift raised StopIteration") as excinfo:
        await asyncio.wait_for(publish(OrderPlaced(skus=("A-1",))), timeout=5)
    assert isinstance(excinfo.value.__cause__, StopIteration)


@pytest.mark.asyncio
async def test_a_class_whose_constructor_takes_the_event_is_a_listener() -> None:
    @event
    @dataclass(frozen=True)
    class Shipped:
        order_id: str

    seen: list[Shipped] = []

    @listener
    class Handle:
        def __init__(self, evt: Shipped) -> None:
            seen.append(evt)

    await publish(Shipped("o-1"))

    assert seen == [Shipped("o-1")]


# ---------------------------------------------------------------------------
# What a listener raises stays that listener's failure
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_plain_def_listener_whose_next_finds_nothing_fails_the_publish() -> None:
    """On Python 3.11 asyncio cannot store a StopIteration, so publish() never returned."""

    @event
    @dataclass(frozen=True)
    class Looked:
        rows: tuple[int, ...]

    @listener
    def pick(evt: Looked) -> None:
        next(row for row in evt.rows if row > 10)

    configure(package="modulith", auto_discover=False)

    with pytest.raises(RuntimeError, match=r"listener .*pick raised StopIteration"):
        await asyncio.wait_for(publish(Looked((1, 2))), timeout=10)


@pytest.mark.parametrize("is_async", [False, True], ids=["def", "async def"])
def test_a_listener_that_exits_fails_its_publish_and_no_later_one(is_async: bool) -> None:
    @event
    @dataclass(frozen=True)
    class ExportAsked:
        format: str

    @event
    @dataclass(frozen=True)
    class Placed:
        order_id: str

    def parse(evt: ExportAsked) -> None:
        parser = argparse.ArgumentParser(prog="export")
        parser.add_argument("--format", choices=["csv"])
        parser.parse_args(["--format", evt.format])

    seen: list[str] = []

    if is_async:

        @listener
        async def export(evt: ExportAsked) -> None:
            parse(evt)
    else:

        @listener
        def export(evt: ExportAsked) -> None:
            parse(evt)

    @listener
    async def reserve(evt: Placed) -> None:
        seen.append(evt.order_id)

    configure(package="modulith", auto_discover=False)

    with pytest.raises(RuntimeError, match=r"listener .*export raised SystemExit\(2\)"):
        publish_sync(ExportAsked("xml"), timeout=10)
    publish_sync(Placed("o-1"), timeout=10)

    assert seen == ["o-1"]


@pytest.mark.filterwarnings("ignore::pytest.PytestUnraisableExceptionWarning")
def test_publish_sync_survives_a_background_task_that_exits() -> None:
    """asyncio lets a task's SystemExit out of the loop, which ended the thread running it."""

    @event
    @dataclass(frozen=True)
    class Placed:
        order_id: str

    seen: list[str] = []
    tasks: list[asyncio.Task[None]] = []

    async def leave() -> None:
        sys.exit(3)

    @listener
    async def reserve(evt: Placed) -> None:
        tasks.append(asyncio.create_task(leave()))
        await asyncio.sleep(0.01)
        seen.append(evt.order_id)

    configure(package="modulith", auto_discover=False)

    publish_sync(Placed("o-1"), timeout=10)
    publish_sync(Placed("o-2"), timeout=10)

    assert seen == ["o-1", "o-2"]
    assert [type(task.exception()) for task in tasks] == [SystemExit, SystemExit]


# ---------------------------------------------------------------------------
# Publishing from inside a dispatch
# ---------------------------------------------------------------------------


def test_publishing_through_to_thread_does_not_starve_the_shared_executor() -> None:
    """Each dispatch holds an executor thread while the event it publishes needs another."""

    @event
    @dataclass(frozen=True)
    class Asked:
        number: int

    @event
    @dataclass(frozen=True)
    class Done:
        number: int

    done: list[int] = []
    executor_threads = min(32, (os.cpu_count() or 1) + 4)
    calls = executor_threads + 4
    all_inside = threading.Barrier(executor_threads)

    def legacy(number: int) -> None:
        try:
            all_inside.wait(timeout=2)  # every executor thread is taken
        except threading.BrokenBarrierError:
            pass
        publish_sync(Done(number), timeout=20)

    @listener
    async def on_asked(evt: Asked) -> None:
        await asyncio.to_thread(legacy, evt.number)

    @listener
    def on_done(evt: Done) -> None:
        done.append(evt.number)

    configure(package="modulith", auto_discover=False)
    failures: list[BaseException] = []

    def view(number: int) -> None:
        try:
            publish_sync(Asked(number), timeout=30)
        except BaseException as exc:
            failures.append(exc)

    views = [threading.Thread(target=view, args=(number,)) for number in range(calls)]
    for thread in views:
        thread.start()
    for thread in views:
        thread.join()

    assert failures == []
    assert sorted(done) == list(range(calls))


@pytest.mark.parametrize(
    ("custom_pool", "timeout", "copy_context"),
    [
        (False, 2.0, True),
        (False, None, True),
        (False, None, False),
        (True, 0.1, True),
        (True, None, True),
    ],
)
def test_nested_async_offload_with_one_default_worker(
    monkeypatch: pytest.MonkeyPatch, custom_pool: bool, timeout: float | None, copy_context: bool
) -> None:
    """Preserve loop affinity and bound the failure if a custom pool cannot help."""
    configure(package="synctest", auto_discover=False)

    @event
    @dataclass(frozen=True)
    class Outer:
        pass

    @event
    @dataclass(frozen=True)
    class Inner:
        pass

    loops: list[asyncio.AbstractEventLoop] = []
    done = threading.Event()

    @listener
    async def start(evt: Outer) -> None:
        loops.append(asyncio.get_running_loop())
        if copy_context:
            await asyncio.to_thread(publish_sync, Inner(), timeout=timeout)
        else:
            await loops[0].run_in_executor(None, partial(publish_sync, Inner(), timeout=timeout))

    @listener
    async def finish(evt: Inner) -> None:
        loops.append(asyncio.get_running_loop())
        # Bound even a regression with timeout=None, so pool shutdown can join.
        async with asyncio.timeout(2):
            await asyncio.to_thread(done.set)

    loop = sync_module._get_or_create_loop()
    # Exercise the real default executor with a single worker, and restore
    # the original pool for other tests after the dispatch completes.
    assert isinstance(loop._default_executor, sync_module._DaemonExecutor)
    pool_type = ThreadPoolExecutor if custom_pool else sync_module._DaemonExecutor
    pool = pool_type(max_workers=1)
    with pool:
        monkeypatch.setattr(loop, "_default_executor", pool)
        if custom_pool:
            expected = RuntimeError if timeout is None else sync_module.PublishSyncTimeout
            with pytest.raises(expected, match="await publish"):
                publish_sync(Outer(), timeout=5)
        else:
            publish_sync(Outer(), timeout=5)
            assert done.is_set()
            assert loops == [loop, loop]


@event
@dataclass(frozen=True)
class NestedStep:
    number: int


def test_stopping_the_daemon_loop_releases_its_workers() -> None:
    configure(package="synctest", auto_discover=False)
    threads: set[threading.Thread] = set()
    delivered: list[int] = []

    def next_step() -> None:
        threads.add(threading.current_thread())
        publish_sync(NestedStep(2), timeout=3)

    @listener
    async def handle(evt: NestedStep) -> None:
        if evt.number == 1:
            threads.add(threading.current_thread())
            await asyncio.to_thread(next_step)
        else:
            threads.add(await asyncio.to_thread(threading.current_thread))

    @listener
    def record(evt: NestedStep) -> None:
        if evt.number == 2:
            threads.add(threading.current_thread())
            delivered.append(evt.number)

    publish_sync(NestedStep(1), timeout=5)
    loop = sync_module._get_or_create_loop()
    loop.call_soon_threadsafe(loop.stop)
    for thread in threads:
        thread.join(3)
        assert not thread.is_alive()
    assert loop.is_closed()
    publish_sync(NestedStep(1), timeout=5)
    assert delivered == [2, 2]


@pytest.mark.parametrize("clear_context", [False, True])
def test_nested_executor_rejects_unbounded_recursion(clear_context: bool) -> None:
    configure(package="synctest", auto_discover=False)
    request = contextvars.ContextVar("request", default="missing")
    dispatched: list[int] = []
    seen: list[str] = []

    def recurse() -> None:
        seen.append(request.get())
        if clear_context:
            contextvars.Context().run(publish_sync, NestedStep(3), timeout=None)
        else:
            publish_sync(NestedStep(3), timeout=None)

    @listener
    async def handle(evt: NestedStep) -> None:
        dispatched.append(evt.number)
        loop = asyncio.get_running_loop()
        async with asyncio.timeout(3):
            if evt.number == 1:
                await loop.run_in_executor(None, partial(publish_sync, NestedStep(2), timeout=None))
            elif evt.number == 2:
                request.set("nested")
                await loop.run_in_executor(None, recurse)
            # A regression reaches step 3. Let it finish so no worker is stranded.

    with pytest.raises(RuntimeError, match="await publish"):
        publish_sync(NestedStep(1), timeout=5)
    assert dispatched == [1, 2]
    assert seen == ["nested"]


def test_an_unrelated_sync_listener_can_release_nested_offloads(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    configure(package="synctest", auto_discover=False)

    @event
    @dataclass(frozen=True)
    class Work:
        nested: bool

    @event
    @dataclass(frozen=True)
    class Release:
        pass

    waiting = threading.Event()
    released = threading.Event()
    results: list[bool] = []

    def wait_for_listener() -> None:
        waiting.set()
        results.append(released.wait(3))

    @listener
    async def work(evt: Work) -> None:
        if evt.nested:
            await asyncio.to_thread(wait_for_listener)
        else:
            await asyncio.to_thread(publish_sync, Work(True), timeout=5)

    @listener
    def release(evt: Release) -> None:
        released.set()

    sync_module._get_or_create_loop()
    with ThreadPoolExecutor(1) as listeners, ThreadPoolExecutor(1) as caller:
        monkeypatch.setattr(sync_module, "_listener_executor", listeners)
        outer = caller.submit(publish_sync, Work(False), timeout=7)
        try:
            assert waiting.wait(3)
            publish_sync(Release(), timeout=2)
            outer.result(timeout=3)
            assert results == [True]
        finally:
            released.set()


@pytest.mark.parametrize("delay", ["creation", "first_step"])
def test_timed_out_nested_publish_never_starts(monkeypatch: pytest.MonkeyPatch, delay: str) -> None:
    configure(package="synctest", auto_discover=False)
    sync_module._get_or_create_loop()

    resume = threading.Event()
    threads: list[threading.Thread] = []
    effects: list[int] = []
    new_loop = asyncio.new_event_loop

    def delayed_loop() -> asyncio.AbstractEventLoop:
        threads.append(threading.current_thread())
        loop = new_loop()
        if delay == "creation":
            assert resume.wait(3)
        else:
            run = loop.run_forever

            def delayed_run() -> None:
                assert resume.wait(3)
                run()

            monkeypatch.setattr(loop, "run_forever", delayed_run)
        return loop

    @listener
    def handle(evt: NestedStep) -> None:
        effects.append(evt.number)
        if evt.number == 1:
            try:
                with pytest.raises(sync_module.PublishSyncTimeout):
                    publish_sync(NestedStep(2), timeout=0.1)
            finally:
                resume.set()

    monkeypatch.setattr(asyncio, "new_event_loop", delayed_loop)
    publish_sync(NestedStep(1), timeout=5)
    assert len(threads) == 1
    threads[0].join(3)
    assert not threads[0].is_alive()
    assert effects == [1]


def test_nested_loop_startup_and_dispatch_share_one_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    new_loop = asyncio.new_event_loop
    cancelled = threading.Event()

    def delayed_loop() -> asyncio.AbstractEventLoop:
        time.sleep(0.3)
        return new_loop()

    async def dispatch() -> None:
        try:
            await asyncio.sleep(0.4)
        except asyncio.CancelledError:
            cancelled.set()
            raise

    monkeypatch.setattr(asyncio, "new_event_loop", delayed_loop)
    with pytest.raises(sync_module.PublishSyncTimeout):
        sync_module._run_nested_dispatch(dispatch(), object(), timeout=0.5)
    assert cancelled.wait(3)


def test_nested_transaction_releases_request_while_outbox_is_running() -> None:
    from modulith.builtin import outbox
    from modulith.serializers import JsonEventSerializer

    request: contextvars.ContextVar[NestedStep] = contextvars.ContextVar("request")
    saved: list[weakref.ReferenceType[NestedStep]] = []

    class Store:
        async def save(self, publication: Any) -> None:
            saved.append(weakref.ref(request.get()))

        async def find_incomplete(self, older_than: Any) -> list[Any]:
            return []

    @listener
    def handle(evt: NestedStep) -> None:
        assert evt.number == 1, "the nested publish must use the bound session"
        token = request.set(NestedStep(42))
        session = outbox.bind_session(object())
        try:
            publish_sync(NestedStep(2), timeout=3)
        finally:
            outbox.unbind_session(session)
            request.reset(token)

    configure(package="synctest", auto_discover=False, observability=False)
    outbox.configure(Store(), JsonEventSerializer())
    try:
        publish_sync(NestedStep(1), timeout=5)
        retry = outbox._retry_task
        assert retry is not None
        # Let the callback that completed the publish unwind before collecting.
        asyncio.run_coroutine_threadsafe(asyncio.sleep(0), retry.get_loop()).result(3)
        gc.collect()
        assert not retry.done()
        assert len(saved) == 1 and saved[0]() is None
    finally:
        asyncio.run(asyncio.wait_for(outbox.shutdown(), timeout=5))


def test_background_work_started_under_a_nested_publish_finishes() -> None:
    @event
    @dataclass(frozen=True)
    class Placed:
        order_id: str

    @event
    @dataclass(frozen=True)
    class Reserved:
        order_id: str

    finished = threading.Event()
    returned = threading.Event()
    tasks: list[asyncio.Task[None]] = []

    async def index() -> None:
        while not returned.is_set():  # the publish does not wait for this work
            await asyncio.sleep(0.01)
        finished.set()

    @listener
    async def on_reserved(evt: Reserved) -> None:
        tasks.append(asyncio.create_task(index()))

    @listener
    def on_placed(evt: Placed) -> None:
        publish_sync(Reserved(evt.order_id), timeout=10)
        returned.set()

    configure(package="modulith", auto_discover=False)

    publish_sync(Placed("o-1"), timeout=20)

    assert finished.wait(10), "the task died with the loop of the nested publish"


def test_a_shared_async_client_works_across_nested_publishes() -> None:
    """A connection pool is bound to the event loop it was first used on, so every async
    listener that publish_sync() reaches has to run on one loop."""

    @event
    @dataclass(frozen=True)
    class Ordered:
        number: int

    @event
    @dataclass(frozen=True)
    class Invoiced:
        number: int

    class Answer(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"  # keeps the connection open for the next request

        def do_GET(self) -> None:
            self.send_response(200)
            self.send_header("Content-Length", "2")
            self.end_headers()
            self.wfile.write(b"ok")

        def log_message(self, *args: Any) -> None: ...

    client = httpx.AsyncClient()
    answers: list[tuple[int, str]] = []

    def legacy(number: int) -> None:
        publish_sync(Invoiced(number), timeout=20)

    @listener
    async def on_ordered(evt: Ordered) -> None:
        await client.get(url)
        await asyncio.to_thread(legacy, evt.number)

    @listener
    async def on_invoiced(evt: Invoiced) -> None:
        answers.append((evt.number, (await client.get(url)).text))

    configure(package="modulith", auto_discover=False)
    with ThreadingHTTPServer(("127.0.0.1", 0), Answer) as server:
        server.daemon_threads = True
        url = f"http://127.0.0.1:{server.server_port}/"
        threading.Thread(target=server.serve_forever, daemon=True).start()
        for number in range(4):
            publish_sync(Ordered(number), timeout=30)
        server.shutdown()

    assert answers == [(number, "ok") for number in range(4)]
