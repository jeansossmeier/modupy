"""Dedicated single-thread execution for one SQLite queue connection."""

from __future__ import annotations

import asyncio
import logging
import os
import threading
import weakref
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from typing import Any

from ._shm_store import SqliteQueueStore

logger = logging.getLogger("modulith.adapters.shm")


class SerialStoreExecutor:
    """Serialize async calls onto one lazily-created synchronous store."""

    def __init__(self, factory: Callable[[], SqliteQueueStore]) -> None:
        self._factory = factory
        self._closed = False
        self._start()
        _live_executors.add(self)

    def _start(self) -> None:
        self._executor = ThreadPoolExecutor(
            max_workers=1,
            thread_name_prefix="modulith-shm-store",
        )
        # Held during each SQLite call, for _close_before_fork.
        self._in_sqlite = threading.Lock()
        # Keyed per running loop: an asyncio.Lock binds to the first loop that
        # contends it and raises (or wedges the other side) for every other
        # loop thereafter, but this object is reached from more than one loop
        # by design (the async worker's loop and sync.publish_sync's
        # daemon-thread loop). Each loop only needs to serialize against
        # itself here — the single-worker executor already serializes the
        # actual SQLite calls across loops. A weak key lets a closed loop's
        # entry disappear once nothing else holds it — sync.py's
        # _run_nested_dispatch creates and closes a fresh loop per call, and a
        # plain dict would grow one dead Lock per call for the life of the
        # process.
        self._locks: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock] = (
            weakref.WeakKeyDictionary()
        )
        self._store: SqliteQueueStore | None = None
        self._worker_thread_id: int | None = None
        self._close_task: asyncio.Task[None] | None = None

    def _lock_for_running_loop(self) -> asyncio.Lock:
        loop = asyncio.get_running_loop()
        lock = self._locks.get(loop)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[loop] = lock
        return lock

    async def _call(self, method: str, *args: Any) -> Any:
        if self._closed:
            raise RuntimeError("SHM cold store is closed")
        async with self._lock_for_running_loop():
            if self._closed:
                raise RuntimeError("SHM cold store is closed")
            loop = asyncio.get_running_loop()
            operation = partial(self._invoke, method, args)
            future = loop.run_in_executor(self._executor, operation)
            try:
                return await _await_settled(future)
            except asyncio.CancelledError:
                # A cancelled poll never receives the tokens of a claim that
                # committed on the worker. Reconcile it before unlocking for close.
                if method == "claim" and not future.cancelled() and future.exception() is None:
                    await self._release_cancelled_claim(future.result())
                raise

    async def _release_cancelled_claim(self, rows: list[dict[str, Any]]) -> None:
        if not rows:
            return
        # Use the ordinary owner, generation and dispatch_started fences. A
        # peer can already have reclaimed one of these rows in the meantime.
        args = ([row["id"] for row in rows], rows[0]["claimed_by"])
        loop = asyncio.get_running_loop()
        try:
            release = loop.run_in_executor(self._executor, self._invoke, "release_claims", args)
            await _await_settled(release)
        except Exception:
            logger.warning(
                "could not release %d rows from a cancelled claim; "
                "another consumer can reclaim them when their leases expire",
                len(rows),
                exc_info=True,
            )

    def _invoke(self, method: str, args: tuple[Any, ...]) -> Any:
        self._worker_thread_id = threading.get_ident()
        if self._closed:
            raise RuntimeError("SHM cold store is closed")
        with self._in_sqlite:
            if self._store is None:
                self._store = self._factory()
            return getattr(self._store, method)(*args)

    async def close(self) -> None:
        """Shield one close path so a cancelled caller can safely retry it."""
        task = self._close_task
        if task is None:
            task = asyncio.create_task(self._close_once())
            self._close_task = task
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            raise
        except BaseException:
            if self._close_task is task:
                self._close_task = None
            raise

    async def _close_once(self) -> None:
        async with self._lock_for_running_loop():
            if self._closed:
                return
            loop = asyncio.get_running_loop()
            await loop.run_in_executor(self._executor, self._close_worker)
            self._executor.shutdown(wait=True)

    def _close_worker(self) -> None:
        self._worker_thread_id = threading.get_ident()
        with self._in_sqlite:
            if self._store is not None:
                self._store.close()
                self._store = None
        # Set on the worker thread, so a call another loop queued behind this
        # one finds the store closed in _invoke instead of opening a new one.
        self._closed = True


async def _await_settled(future: asyncio.Future[Any]) -> Any:
    """Let queued SQLite work settle before exposing caller cancellation."""
    try:
        return await asyncio.shield(future)
    except asyncio.CancelledError:
        while not future.done():
            try:
                await asyncio.shield(future)
            except asyncio.CancelledError:
                continue
            except BaseException:
                break
        if not future.cancelled():
            try:
                future.result()
            except BaseException:
                pass
        raise


_live_executors: weakref.WeakSet[SerialStoreExecutor] = weakref.WeakSet()
_fork_lock = threading.Lock()
_held_for_fork: list[threading.Lock] = []


def _close_before_fork() -> None:
    """Close each live store before a fork; its next call opens it again.

    A child copies what SQLite records about the file locks its parent holds,
    and holds none of them itself. Its calls hung or failed with "database is
    locked" when the copy caught one halfway, and once the parent was gone they
    wrote to a log the app's next start had replaced.
    """
    _fork_lock.acquire()
    for executor in list(_live_executors):
        executor._in_sqlite.acquire()
        _held_for_fork.append(executor._in_sqlite)
        if executor._store is not None:
            executor._store.close()
            executor._store = None


def _resume_in_parent() -> None:
    while _held_for_fork:
        _held_for_fork.pop().release()
    _fork_lock.release()


def _start_over_in_child() -> None:
    """Give each live executor in a forked child a thread and locks of its own:
    fork() does not copy the parent's store thread, so a call queued for it
    waited for good."""
    _held_for_fork.clear()
    _fork_lock.release()
    for executor in _live_executors:
        executor._start()


if hasattr(os, "register_at_fork"):  # absent on Windows
    os.register_at_fork(
        before=_close_before_fork,
        after_in_parent=_resume_in_parent,
        after_in_child=_start_over_in_child,
    )
