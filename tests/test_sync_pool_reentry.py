"""Mixed sync/async publishing must make progress even with one worker."""

import asyncio
import contextvars
import threading
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from functools import partial

import pytest

from modulith import configure, event, listener, manifest, publish_sync
from modulith import sync as sync_module
from modulith.builtin import outbox
from modulith.runtime import _runtime


@event
@dataclass(frozen=True)
class Outer:
    pass


@event
@dataclass(frozen=True)
class Step:
    number: int


@pytest.fixture(autouse=True)
def _reset() -> Iterator[None]:
    for module in (_runtime, manifest, outbox):
        module._reset_for_testing()
    configure(package="synctest", auto_discover=False, observability=False)
    yield
    for module in (_runtime, manifest, outbox):
        module._reset_for_testing()


@pytest.mark.parametrize("route", ["sync", "raw", "raw_empty", "custom"])
def test_sync_listener_can_reenter_with_a_lost_context(
    monkeypatch: pytest.MonkeyPatch, route: str
) -> None:
    seen: list[int] = []

    @listener
    def first(evt: Outer) -> None:
        if route == "sync":
            contextvars.Context().run(publish_sync, Step(2), timeout=None)
        else:
            publish_sync(Step(1), timeout=None)

    def last(evt: Step) -> None:
        seen.append(evt.number)

    @listener
    async def follow(evt: Step) -> None:
        if evt.number == 1:
            call = partial(publish_sync, Step(2), timeout=None)
            if route == "raw_empty":
                call = partial(contextvars.Context().run, call)
            pool = custom if route == "custom" else None
            await asyncio.get_running_loop().run_in_executor(pool, call)
        else:
            # Bound a regression even if the caller holds the only listener slot.
            async with asyncio.timeout(2):
                await sync_module.wrap_sync_listener(last)(evt)

    sync_module._get_or_create_loop()
    with ThreadPoolExecutor(1) as listeners, ThreadPoolExecutor(1) as custom:
        monkeypatch.setattr(sync_module, "_listener_executor", listeners)
        publish_sync(Outer(), timeout=5)
    assert seen == [2]


@pytest.mark.parametrize("context_source", ["empty", "outer"])
@pytest.mark.parametrize("restore_at", ["task", "submit"])
def test_offload_in_restored_context_avoids_parked_default_worker(
    monkeypatch: pytest.MonkeyPatch, context_source: str, restore_at: str
) -> None:
    done = threading.Event()
    context = contextvars.Context()

    @listener
    async def handle(evt: Step) -> None:
        nonlocal context
        if evt.number == 1:
            if context_source == "outer":
                context = contextvars.copy_context()
            await asyncio.to_thread(publish_sync, Step(2), timeout=None)
            return
        async with asyncio.timeout(2):
            if restore_at == "task":
                await asyncio.create_task(asyncio.to_thread(done.set), context=context)
            else:
                loop = asyncio.get_running_loop()
                await context.run(loop.run_in_executor, None, done.set)

    loop = sync_module._get_or_create_loop()
    with sync_module._DaemonExecutor(1) as pool:
        monkeypatch.setattr(loop, "_default_executor", pool)
        publish_sync(Step(1), timeout=5)
    assert done.is_set()


def test_unrelated_publish_can_use_a_free_default_worker(monkeypatch: pytest.MonkeyPatch) -> None:
    waiting = asyncio.Event()
    release = asyncio.Event()

    @listener
    async def handle(evt: Step) -> None:
        if evt.number == 1:
            first = asyncio.create_task(asyncio.to_thread(publish_sync, Step(2), timeout=None))
            try:
                await asyncio.wait_for(waiting.wait(), 5)
                await asyncio.to_thread(publish_sync, Step(3), timeout=None)
            finally:
                release.set()
                await first
        elif evt.number == 2:
            waiting.set()
            await asyncio.wait_for(release.wait(), 5)

    loop = sync_module._get_or_create_loop()
    with sync_module._DaemonExecutor(2) as pool:
        monkeypatch.setattr(loop, "_default_executor", pool)
        publish_sync(Step(1), timeout=10)


def test_unbounded_publish_from_raw_custom_worker_fails_before_entry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: list[int] = []

    @listener
    async def handle(evt: Step) -> None:
        seen.append(evt.number)
        if evt.number == 1:
            await asyncio.get_running_loop().run_in_executor(
                None, partial(publish_sync, Step(2), timeout=None)
            )

    loop = sync_module._get_or_create_loop()
    with ThreadPoolExecutor(1) as pool:
        monkeypatch.setattr(loop, "_default_executor", pool)
        with pytest.raises(RuntimeError, match="await publish"):
            publish_sync(Step(1), timeout=5)
    assert seen == [1]
