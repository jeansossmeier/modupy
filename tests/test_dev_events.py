"""``modulith dev`` prints one line per published event, and nothing else ever does."""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import re
import signal
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Iterator
from concurrent.futures import Future, ThreadPoolExecutor
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner

from modulith import configure, hookimpl
from modulith.builtin import outbox
from modulith.cli import app
from modulith.runtime import _runtime

from conftest import (
    _end_group,
    _free_port,
    _free_port_block,
    _start_group,
    _wait_for,
    replace_current_event_loop,
)

runner = CliRunner()

_EVENTS = """
from dataclasses import dataclass
from modulith import event

@event
@dataclass(frozen=True)
class OrderCreated:
    order_id: str

@event
@dataclass(frozen=True)
class PaymentReceived:
    order_id: str
"""
_ORDERS = """
from modulith import listener, publish
from fakeapp.contracts import OrderCreated, PaymentReceived

async def create(order_id):
    await publish(OrderCreated(order_id))

@listener
async def on_payment(event: PaymentReceived) -> None: ...
"""
_PAYMENTS = """
from modulith import listener, publish
from fakeapp.contracts import OrderCreated, PaymentReceived

@listener
async def charge(event: OrderCreated) -> None:
    await publish(PaymentReceived(event.order_id))
"""
_SHOP = {"contracts": _EVENTS, "orders": _ORDERS, "payments": _PAYMENTS}


@pytest.fixture(autouse=True)
def _reset(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    monkeypatch.setenv("MODULITH_DEV_EVENTS", "plain")
    outbox._reset_for_testing()
    yield
    outbox._reset_for_testing()
    replace_current_event_loop()


def _lines(capsys: pytest.CaptureFixture[str]) -> list[str]:
    """The event log, with every duration written as ``N ms``."""
    out = capsys.readouterr().out
    lines = [line for line in out.splitlines() if line.startswith("event:")]
    return [re.sub(r"(<?\d+ ms|\d+\.\d s)", "N ms", line) for line in lines]


async def test_a_line_names_the_publisher_and_each_listener(
    make_fake_app: Callable[..., str], capsys: pytest.CaptureFixture[str]
) -> None:
    make_fake_app(_SHOP)
    configure(package="fakeapp")
    from fakeapp.orders import create  # type: ignore[import-not-found]

    await create("ord-secret")

    assert _lines(capsys) == [
        "event:    OrderCreated from orders → payments.charge N ms",
        "event:      PaymentReceived from payments → orders.on_payment N ms",
    ]


def test_a_line_names_the_publisher_of_publish_sync(
    make_fake_app: Callable[..., str], capsys: pytest.CaptureFixture[str]
) -> None:
    """From a ``def`` route and from a ``def`` listener: each publishes on another thread."""
    source = {
        name: text.replace("async def", "def").replace("await publish(", "publish_sync(")
        for name, text in _SHOP.items()
    }
    make_fake_app({n: t.replace("publish\n", "publish_sync\n") for n, t in source.items()})
    configure(package="fakeapp")
    from fakeapp.orders import create

    create("ord-1")

    assert _lines(capsys) == [
        "event:    OrderCreated from orders → payments.charge N ms",
        "event:      PaymentReceived from payments → orders.on_payment N ms",
    ]


async def test_a_failure_names_its_type_and_line_but_not_its_text(
    make_fake_app: Callable[..., str], capsys: pytest.CaptureFixture[str]
) -> None:
    failing = (
        "from modulith import listener\n"
        "from fakeapp.contracts import OrderCreated\n"
        "def connect(url):\n"
        "    raise ConnectionError(f'no answer from {url}')\n"
        "@listener\n"
        "async def store(event: OrderCreated) -> None:\n"
        "    connect(f'postgres://me:hunter2@db/{event.order_id}')\n"
    )
    make_fake_app({**_SHOP, "storage": failing})
    configure(package="fakeapp")
    from fakeapp.orders import create

    with pytest.raises(ConnectionError):
        await create("ord-secret")

    lines = _lines(capsys)
    assert len(lines) == 2
    assert (
        "storage.store FAILED after N ms: ConnectionError at fakeapp/storage/__init__.py:4"
        in lines[0]
    )
    assert "payments.charge N ms" in lines[0]
    assert "hunter2" not in lines[0]
    assert "ord-secret" not in "".join(lines)


async def test_an_event_nobody_hears_says_so(
    make_fake_app: Callable[..., str], capsys: pytest.CaptureFixture[str]
) -> None:
    make_fake_app({"contracts": _EVENTS, "orders": _ORDERS})
    configure(package="fakeapp")
    from fakeapp.orders import create

    await create("1")
    await create("2")

    assert _lines(capsys) == ["event:    OrderCreated from orders → nobody listens"] * 2


async def test_an_event_published_after_its_cause_finished_has_a_line_of_its_own(
    make_fake_app: Callable[..., str], capsys: pytest.CaptureFixture[str]
) -> None:
    later = _PAYMENTS.replace(
        "    await publish(PaymentReceived(event.order_id))",
        "    async def settle():\n"
        "        await asyncio.sleep(0.05)\n"
        "        await publish(PaymentReceived(event.order_id))\n"
        "    tasks.append(asyncio.create_task(settle()))",
    )
    make_fake_app({**_SHOP, "payments": "import asyncio\ntasks = []\n" + later})
    configure(package="fakeapp")
    from fakeapp.orders import create
    from fakeapp.payments import tasks  # type: ignore[import-not-found]

    await create("1")
    await asyncio.gather(*tasks)

    assert _lines(capsys) == [
        "event:    OrderCreated from orders → payments.charge N ms",
        "event:    PaymentReceived from payments → orders.on_payment N ms",
    ]


async def test_an_event_of_the_outbox_is_logged_when_saved_and_when_delivered(
    make_fake_app: Callable[..., str], tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

    from modulith.adapters.postgres_outbox import Base

    failing_once = """
from modulith import listener
from fakeapp.contracts import PaymentReceived

seen = []

@listener
async def tell(event: PaymentReceived) -> None:
    seen.append(event)
    if len(seen) == 1:
        raise RuntimeError("not yet")
"""
    make_fake_app({**_SHOP, "mailer": failing_once})
    url = f"sqlite+aiosqlite:///{(tmp_path / 'outbox.db').as_posix()}"
    engine = create_async_engine(url)
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    configure(
        package="fakeapp",
        outbox="sqlite",
        outbox_url=url,
        outbox_options={"retry_interval_seconds": 0.2, "retry_stale_seconds": 0.2},
    )
    _runtime.ensure_bootstrapped()
    from fakeapp.mailer import seen  # type: ignore[import-not-found]
    from fakeapp.orders import create

    lines: list[str] = []

    def delivered() -> bool:
        lines.extend(_lines(capsys))
        return len(seen) == 2 and any("attempt 2" in line for line in lines)

    try:
        async with outbox.transaction(async_sessionmaker(engine)):
            await create("1")
        await _wait_for(delivered, 20.0)
    finally:
        await _runtime.shutdown()
        await engine.dispose()

    # Listeners of one event finish in any order.
    failed = "mailer.tell FAILED after N ms: RuntimeError at fakeapp/mailer/__init__.py:11"
    assert [line for line in lines if "PaymentReceived" not in line] == [
        "event:    OrderCreated from orders → saved in the outbox for payments.charge",
        f"event:    OrderCreated from the outbox → {failed.replace('mailer.tell', 'payments.charge')}",
        "event:    OrderCreated from the outbox → payments.charge N ms (attempt 2)",
    ]
    assert lines[2].startswith("event:      PaymentReceived from payments → ")
    assert failed in lines[2]


async def test_a_delivery_that_fails_is_left_to_the_consumer_that_logs_it(
    make_fake_app: Callable[..., str], capsys: pytest.CaptureFixture[str]
) -> None:
    """The consumer's line has the attempt and the next one, so a second would say less."""
    failing_once = (
        "from modulith import listener\n"
        "from fakeapp.contracts import OrderCreated\n"
        "seen = []\n"
        "@listener\n"
        "async def store(event: OrderCreated) -> None:\n"
        "    seen.append(event)\n"
        "    if len(seen) == 1:\n"
        "        raise ConnectionError\n"
    )
    make_fake_app({"contracts": _EVENTS, "storage": failing_once})
    configure(package="fakeapp")
    _runtime.ensure_bootstrapped()
    from fakeapp.contracts import OrderCreated  # type: ignore[import-not-found]

    assert _runtime.event_bus is not None
    with pytest.raises(ConnectionError):
        await _runtime.dispatch_local(OrderCreated("1"), _runtime.event_bus)
    assert _lines(capsys) == []

    await _runtime.dispatch_local(OrderCreated("1"), _runtime.event_bus)
    assert _lines(capsys) == ["event:    OrderCreated from the broker → storage.store N ms"]


_BLOCKED = " (blocked the event loop for N ms"
_HINT = ": use an async library, or make it a plain def)"


async def test_a_listener_that_blocks_the_event_loop_is_named(
    make_fake_app: Callable[..., str], capsys: pytest.CaptureFixture[str]
) -> None:
    """The others that ran meanwhile waited as long, one of them for its own reasons."""
    slow = """
import asyncio, threading, time
from modulith import listener
from fakeapp.contracts import OrderCreated

threads = []

@listener
async def blocks(event: OrderCreated) -> None:
    await asyncio.sleep(0)
    time.sleep(0.2)

@listener
async def waits(event: OrderCreated) -> None:
    await asyncio.sleep(0.3)

@listener
def plain(event: OrderCreated) -> None:
    threads.append(threading.current_thread())
    time.sleep(0.3)
"""
    make_fake_app({"contracts": _EVENTS, "orders": _ORDERS, "slow": slow})
    configure(package="fakeapp")
    from fakeapp.orders import create
    from fakeapp.slow import threads  # type: ignore[import-not-found]

    class SlowToStart(ThreadPoolExecutor):
        def submit(self, *args: Any, **kwargs: Any) -> Future[Any]:
            time.sleep(0.2)
            return super().submit(*args, **kwargs)

    asyncio.get_running_loop().set_default_executor(SlowToStart())
    await create("1")
    await create("2")

    first, second = _lines(capsys)
    assert f"slow.blocks N ms{_BLOCKED}{_HINT}" in first
    assert f"slow.blocks N ms{_BLOCKED})" in second
    for line in (first, second):
        assert line.count("blocked") == 1
        assert "slow.waits N ms" in line
        assert "slow.plain N ms" in line
    assert threading.current_thread() not in threads

    from fakeapp.contracts import OrderCreated

    assert _runtime.event_bus is not None
    await _runtime.dispatch_local(OrderCreated("3"), _runtime.event_bus)

    assert f"slow.blocks N ms{_BLOCKED})" in _lines(capsys)[0]


async def test_a_blocking_listener_is_not_blamed_on_the_one_that_published(
    make_fake_app: Callable[..., str], capsys: pytest.CaptureFixture[str]
) -> None:
    blocking = _ORDERS.replace(
        "PaymentReceived) -> None: ...",
        "PaymentReceived) -> None:\n    __import__('time').sleep(0.2)\n    raise ValueError",
    )
    make_fake_app({**_SHOP, "orders": blocking})
    configure(package="fakeapp")
    from fakeapp.orders import create

    with pytest.raises(ValueError):
        await create("1")

    charged, paid = _lines(capsys)
    assert "blocked" not in charged
    assert "orders.on_payment FAILED after N ms: ValueError at " in paid
    assert paid.endswith(f"{_BLOCKED}{_HINT}")


@pytest.mark.skipif(
    not Path("/proc/thread-self/schedstat").exists(), reason="this system does not tell"
)
async def test_a_listener_that_waited_for_a_processor_is_not_blamed(
    make_fake_app: Callable[..., str], capsys: pytest.CaptureFixture[str]
) -> None:
    """The few milliseconds of its work take long on a machine that is busy with others."""
    working = """
import time
from modulith import listener
from fakeapp.contracts import OrderCreated

took = []

@listener
async def work(event: OrderCreated) -> None:
    started, until = time.perf_counter(), time.thread_time() + 0.05
    while time.thread_time() < until:
        pass
    took.append(time.perf_counter() - started)
"""
    make_fake_app({"contracts": _EVENTS, "orders": _ORDERS, "working": working})
    configure(package="fakeapp")
    from fakeapp.orders import create
    from fakeapp.working import took  # type: ignore[import-not-found]

    processors = os.sched_getaffinity(0)
    one = {min(processors)}
    others = [
        subprocess.Popen(
            [sys.executable, "-S", "-c", "print(flush=True)\nwhile True: pass"],
            stdout=subprocess.PIPE,
        )
        for _ in range(8)
    ]
    try:
        for other in others:
            assert other.stdout is not None
            other.stdout.readline()
            os.sched_setaffinity(other.pid, one)
        os.sched_setaffinity(0, one)
        await create("1")
    finally:
        os.sched_setaffinity(0, processors)
        for other in others:
            other.kill()
            other.communicate()

    assert took[0] > 0.2
    assert _lines(capsys) == ["event:    OrderCreated from orders → working.work N ms"]


async def test_measuring_a_listener_changes_nothing_for_it(
    make_fake_app: Callable[..., str], capsys: pytest.CaptureFixture[str]
) -> None:
    """What it awaits still answers, fails and is cancelled as it does outside ``dev``."""
    listeners = """
import asyncio
from modulith import listener
from fakeapp.contracts import OrderCreated

seen = []

@listener
async def store(event: OrderCreated) -> None:
    future = asyncio.get_running_loop().create_future()
    asyncio.get_running_loop().call_soon(future.set_result, "answer")
    seen.append(await future)
    failing = asyncio.get_running_loop().create_future()
    asyncio.get_running_loop().call_soon(failing.set_exception, KeyError("k"))
    try:
        await failing
    except KeyError:
        seen.append("caught")
    try:
        async with asyncio.timeout(0.01):
            await asyncio.sleep(30)
    except TimeoutError:
        seen.append("timed out")
    try:
        await asyncio.sleep(30)
    finally:
        seen.append("cleaned up")
"""
    make_fake_app({"contracts": _EVENTS, "orders": _ORDERS, "slow": listeners})
    configure(package="fakeapp")
    from fakeapp.orders import create
    from fakeapp.slow import seen

    task = asyncio.create_task(create("1"))
    await _wait_for(lambda: "timed out" in seen, 20.0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert seen == ["answer", "caught", "timed out", "cleaned up"]


async def test_a_plugin_that_refuses_an_event_does_not_silence_the_next(
    make_fake_app: Callable[..., str], capsys: pytest.CaptureFixture[str]
) -> None:
    class Guard:
        @hookimpl
        def modulith_before_event_published(self, event: object) -> None:
            if getattr(event, "order_id", "") == "bad":
                raise PermissionError

    make_fake_app(_SHOP)
    configure(package="fakeapp")
    _runtime._extra_plugins.append(Guard())
    from fakeapp.orders import create

    with pytest.raises(PermissionError):
        await create("bad")
    await create("good")

    assert len(_lines(capsys)) == 2


async def test_wrapper_veto_restores_the_enclosing_publish(
    make_fake_app: Callable[..., str], capsys: pytest.CaptureFixture[str]
) -> None:
    class Guard:
        @hookimpl(wrapper=True)
        def modulith_before_event_published(self, event: object) -> Iterator[None]:
            yield
            if getattr(event, "order_id", "") == "bad":
                raise PermissionError

    payments = """
        from modulith import listener, publish
        from fakeapp.contracts import OrderCreated, PaymentReceived

        @listener
        async def charge(event: OrderCreated) -> None:
            try:
                await publish(PaymentReceived("bad"))
            except PermissionError:
                pass
            await publish(PaymentReceived(event.order_id))
    """
    make_fake_app({**_SHOP, "payments": payments})
    configure(package="fakeapp")
    _runtime._extra_plugins.append(Guard())
    from fakeapp.orders import create

    with pytest.raises(PermissionError):
        await create("bad")
    await create("good")
    assert _lines(capsys) == [
        "event:    OrderCreated from orders → payments.charge N ms",
        "event:      PaymentReceived from payments → orders.on_payment N ms",
    ]


async def test_cancelled_after_wrapper_does_not_swallow_this_or_the_next_event(
    make_fake_app: Callable[..., str], capsys: pytest.CaptureFixture[str]
) -> None:
    class Observer:
        @hookimpl(wrapper=True)
        def modulith_after_event_published(self, event: object) -> Iterator[None]:
            if getattr(event, "order_id", "") == "first":
                raise asyncio.CancelledError
            yield

    make_fake_app(_SHOP)
    configure(package="fakeapp")
    _runtime._extra_plugins.append(Observer())
    from fakeapp.orders import create

    await create("first")
    await create("second")
    expected = [
        "event:    OrderCreated from orders → payments.charge N ms",
        "event:      PaymentReceived from payments → orders.on_payment N ms",
    ]
    assert _lines(capsys) == expected * 2


async def test_a_closed_stdout_does_not_fail_the_publish(
    make_fake_app: Callable[..., str], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    make_fake_app(_SHOP)
    configure(package="fakeapp")
    from fakeapp.orders import create

    closed = (tmp_path / "out.txt").open("w", encoding="utf-8")
    closed.close()
    monkeypatch.setattr(sys, "stdout", closed)

    await create("1")


@pytest.mark.parametrize("off", ["unset", "production"])
async def test_nothing_is_logged_outside_dev(
    make_fake_app: Callable[..., str],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    off: str,
) -> None:
    if off == "unset":
        monkeypatch.delenv("MODULITH_DEV_EVENTS")
    make_fake_app(_SHOP)
    configure(package="fakeapp", outbox="memory", production=off == "production")
    from fakeapp.orders import create

    await create("1")

    assert _lines(capsys) == []
    names = [name for name, _ in _runtime.plugin_manager.list_name_plugin()]
    assert "modulith._dev_events" not in names


@pytest.mark.parametrize(
    ("args", "expected"),
    [
        (["dev", "fakeapp.main:app"], "plain"),
        (["dev", "fakeapp.main:app", "--no-events"], None),
        (["dev", "fakeapp.main:app", "--log-level", "warning"], None),
        (["run", "fakeapp.main:app"], None),
    ],
)
def test_only_dev_switches_the_log_on(
    make_fake_app: Callable[..., str],
    monkeypatch: pytest.MonkeyPatch,
    args: list[str],
    expected: str | None,
) -> None:
    monkeypatch.setenv("MODULITH_DEV_EVENTS", "color")
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_DEV_WARN_ONLY", "")
    make_fake_app(_SHOP)
    seen: list[str | None] = []
    monkeypatch.setattr(
        os, "execvp", lambda file, argv: seen.append(os.environ.get("MODULITH_DEV_EVENTS"))
    )

    result = runner.invoke(app, args)

    assert result.exit_code == 0, result.output
    assert seen == [expected]


# ----- the real command -------------------------------------------------------


@pytest.mark.parametrize("topology", ["single", "processes"])
def test_dev_shows_the_events_of_a_request(
    make_fake_app: Callable[..., str], tmp_path: Path, topology: str
) -> None:
    router = """
from fastapi import APIRouter
router = APIRouter()

@router.post("/{order_id}")
async def post(order_id: str) -> None:
    await create(order_id)
"""
    make_fake_app(
        {**_SHOP, "orders": _ORDERS + router},
        extra_files={
            "main.py": "from fastapi import FastAPI\n"
            "from fakeapp.orders import router\n"
            "app = FastAPI()\n"
            "app.include_router(router, prefix='/orders')\n"
        },
    )
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith]\npackage = "fakeapp"\nbroker = "shm"\n', encoding="utf-8"
    )
    port = _free_port()
    env = {k: v for k, v in os.environ.items() if not k.startswith("MODULITH_")}
    options = ["--topology", topology, "--port", str(port)]
    if topology == "processes":
        options += ["--worker-port-base", str(_free_port_block(3))]
    process = _start_group(
        [sys.executable, "-m", "modulith", "dev", "fakeapp.main:app", *options],
        cwd=tmp_path,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        encoding="utf-8",
    )
    printed: list[str] = []
    assert process.stdout is not None
    reader = threading.Thread(target=lambda stream: printed.extend(stream), args=(process.stdout,))
    reader.start()
    last = "PaymentReceived"
    try:
        deadline = time.monotonic() + 300
        while time.monotonic() < deadline and not any(last in line for line in printed):
            request = urllib.request.Request(
                f"http://127.0.0.1:{port}/orders/ord-secret", method="POST"
            )
            try:
                urllib.request.urlopen(request, timeout=10).close()
            except (OSError, urllib.error.HTTPError):
                pass
            time.sleep(0.5)
    finally:
        if os.name == "nt":
            process.terminate()
        else:
            os.killpg(process.pid, signal.SIGINT)
        with contextlib.suppress(subprocess.TimeoutExpired):
            process.wait(timeout=30)
        _end_group(process)
        reader.join(timeout=10)

    log = "".join(printed)
    # Once, whichever process of the command and its server or workers found them.
    assert log.count("discovered 3 module(s): contracts, orders, payments") == 1, log
    assert log.count("outbox disabled: ") == 1, log
    if topology == "single":
        assert re.search(
            r"^event:    OrderCreated from orders → payments\.charge .+ ms$", log, re.M
        )
        assert re.search(
            r"^event:      PaymentReceived from payments → orders\.on_payment ", log, re.M
        )
    else:
        assert "[orders] event:    OrderCreated from orders → sent to the shm broker" in log, log
        assert "[payments] event:    OrderCreated from the broker → payments.charge " in log
        assert (
            "[payments] event:      PaymentReceived from payments → sent to the shm broker" in log
        )
    events = [line for line in printed if "event:" in line]
    assert not any("ord-secret" in line for line in events), json.dumps(events)


async def test_dev_events_strips_internal_frames_and_cleans_up_state(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """_Steps defines __next__ inside modulith so listener_exc_info strips it,
    modulith_on_listener_complete resets _run, and Runtime._reset deactivates
    the event_bus.watch_listener hook."""
    import logging
    from dataclasses import dataclass

    from modulith import _dev_events, event_bus
    from modulith.event_bus import InMemoryEventBus
    from modulith.runtime import _runtime

    @dataclass(frozen=True)
    class Boom:
        n: int

    async def failing_listener(evt: Boom) -> None:
        raise RuntimeError(f"boom {evt.n}")

    _dev_events.activate()
    assert event_bus.watch_listener is _dev_events._watch

    bus = InMemoryEventBus()
    bus.register(Boom, failing_listener)
    entry = _dev_events._open(Boom(1), " from orders")
    _dev_events._run.set(_dev_events._Run(entry, False, 1, time.perf_counter()))
    with caplog.at_level(logging.ERROR, logger="modulith.event_bus"):
        with pytest.raises(RuntimeError, match="boom 1"):
            await bus.publish(Boom(1))
    assert caplog.records
    formatted = caplog.text
    assert "failing_listener" in formatted
    assert "_collections_abc" not in formatted
    assert "modulith/_dev_events.py" not in formatted

    _dev_events.modulith_on_listener_complete("orders.failing_listener", RuntimeError("boom 1"))
    assert _dev_events._run.get() is None

    _runtime._dev_events = _dev_events
    _runtime._reset_for_testing()
    assert event_bus.watch_listener is None
    assert _dev_events._advised == set()
