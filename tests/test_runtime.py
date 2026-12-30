"""Behavioral regression tests for the Runtime singleton.

Each test's docstring states the contract it pins.

NOTE: no `from __future__ import annotations` — some tests use @listener with
locally-defined event classes, whose annotations must stay real objects.
"""

import asyncio
import contextlib
import logging
import sys
import threading
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any
from uuid import UUID

import pytest

from modulith import (
    ConfigurationError,
    EventPublication,
    configure,
    event,
    externalized,
    hookimpl,
    listener,
)
from modulith.brokers import BrokerRegistry
from modulith.event_bus import InMemoryEventBus
from modulith.runtime import Runtime, _runtime
from modulith.serializers import JsonEventSerializer


@pytest.fixture(autouse=True)
def _reset_runtime():
    """Each test gets a clean runtime + manifest registry."""
    from modulith import manifest as manifest_module

    _runtime._reset_for_testing()
    manifest_module._reset_for_testing()
    yield
    _runtime._reset_for_testing()
    manifest_module._reset_for_testing()


class FakeBroker:
    """Records publishes; satisfies the Broker protocol (publish + close)."""

    def __init__(self) -> None:
        self.published: list[tuple[str, bytes, dict[str, str] | None]] = []
        self.closed = False

    async def publish(
        self, target: str, payload: bytes, headers: dict[str, str] | None = None
    ) -> None:
        self.published.append((target, payload, headers))

    async def close(self) -> None:
        self.closed = True


class StubStore:
    """Minimal PublicationStore for outbox module-state tests."""

    def __init__(self) -> None:
        self.saved: list[EventPublication] = []

    async def save(self, publication: EventPublication) -> None:
        self.saved.append(publication)

    async def mark_complete(self, publication_id: UUID) -> None:
        pass

    async def find_incomplete(self, older_than: timedelta) -> list[EventPublication]:
        return []

    async def archive(self, publication_id: UUID) -> None:
        pass

    async def delete(self, publication_id: UUID) -> None:
        pass


# ---------------------------------------------------------------------------
# ensure_bootstrapped() must be genuinely retryable
# ---------------------------------------------------------------------------


_LISTENER_MODULE = """
    from dataclasses import dataclass
    from modulith import event, listener

    @event
    @dataclass(frozen=True)
    class OrderCreated:
        order_id: str

    received = []

    @listener
    async def on_created(event: OrderCreated) -> None:
        received.append(event)
"""


async def test_failed_bootstrap_retry_keeps_already_imported_listeners(make_fake_app) -> None:
    """A bootstrap that fails AFTER discovery has imported modules
    must not strand those modules' listeners — a retry (once the transient
    failure clears) must deliver events to them. The old in-place bootstrap
    flushed-and-cleared the pending queue into a bus it then discarded, so
    the retry 'succeeded' with zero listeners and publishes went nowhere."""

    class FlakyModuleLoadHook:
        """Fails the first bootstrap attempt at step 6.6 (after discovery)."""

        def __init__(self) -> None:
            self.failed_once = False

        @hookimpl
        def modulith_after_module_load(self, module: Any) -> None:
            if not self.failed_once:
                self.failed_once = True
                raise RuntimeError("transient startup failure (first attempt only)")

    make_fake_app({"orders": _LISTENER_MODULE})
    configure(package="fakeapp")
    _runtime._extra_plugins.append(FlakyModuleLoadHook())

    with pytest.raises(RuntimeError, match="transient startup failure"):
        _runtime.ensure_bootstrapped()
    assert _runtime._bootstrapped is False

    # Retry: the transient failure has cleared; the module was already
    # imported by attempt 1 (its @listener decorator will NOT re-fire).
    _runtime.ensure_bootstrapped()
    assert _runtime._bootstrapped is True

    import fakeapp.orders as orders

    from modulith import publish

    await publish(orders.OrderCreated(order_id="o-retry"))
    assert [e.order_id for e in orders.received] == ["o-retry"]


async def test_retry_repeats_hook_registration_but_keeps_cached_imports(make_fake_app) -> None:
    calls: list[str] = []

    async def added_by_hook(evt: Any) -> None:
        calls.append(evt.order_id)

    class RegisterThenFail:
        first = True

        @hookimpl
        def modulith_after_module_load(self, module: Any) -> None:
            from fakeapp.orders import OrderCreated

            _runtime.register_listener(OrderCreated, added_by_hook)
            if self.first:
                self.first = False
                raise RuntimeError("try again")

    make_fake_app({"orders": _LISTENER_MODULE})
    configure(package="fakeapp")
    _runtime._extra_plugins.append(RegisterThenFail())
    with pytest.raises(RuntimeError, match="try again"):
        _runtime.ensure_bootstrapped()

    import fakeapp.orders as orders

    evt = orders.OrderCreated("o-retry")
    await _runtime.publish(evt)
    assert orders.received == [evt]
    assert calls == ["o-retry"]


@pytest.mark.parametrize("registration", ["separate", "loop", "retained"])
async def test_retry_keeps_guarded_hooks_and_replaces_repeated_registrations(
    make_fake_app, registration: str
) -> None:
    """A later hook fails twice. The guarded hook installs once, the other on every run."""
    calls: list[str] = []

    class Recorder:
        def __init__(self, source: str) -> None:
            self.source = source

        async def record(self, evt: Any) -> None:
            calls.append(self.source)

    class Plugin:
        installed = False
        attempts = 0
        always = Recorder("always")
        once = Recorder("once")

        @hookimpl
        def modulith_register_brokers(self, registry: Any) -> None:
            from fakeapp.orders import OrderCreated

            def install(source: str) -> None:
                _runtime.register_listener(OrderCreated, Recorder(source).record)

            if registration == "loop":
                for source in ["always"] if self.installed else ["always", "once"]:
                    install(source)
            elif registration == "retained":
                for recorder in [self.always] if self.installed else [self.once, self.always]:
                    _runtime.register_listener(OrderCreated, recorder.record)
            else:
                install("always")
                if not self.installed:
                    install("once")
            self.installed = True

        @hookimpl
        def modulith_after_module_load(self, module: Any) -> None:
            from fakeapp.orders import OrderCreated

            self.attempts += 1
            attempt = self.attempts

            @listener
            async def every_time(evt: OrderCreated) -> None:
                calls.append(f"attempt {attempt}")

            if attempt < 3:
                raise RuntimeError("retry startup")

    make_fake_app({"orders": _LISTENER_MODULE})
    configure(package="fakeapp")
    _runtime._extra_plugins.append(Plugin())
    for _ in range(2):
        with pytest.raises(RuntimeError, match="retry startup"):
            _runtime.ensure_bootstrapped()

    from fakeapp import orders

    evt = orders.OrderCreated("o-retry")
    await _runtime.publish(evt)
    assert orders.received == [evt]
    assert sorted(calls) == ["always", "attempt 3", "once"]


def test_register_brokers_hook_sees_resolved_config_during_bootstrap() -> None:
    """Making bootstrap atomic
    must NOT hide the resolved configuration from the broker-registration
    hook — adapter hookimpls (the shipped redis-streams broker,
    adapters/redis_broker.py) read it lazily via ``_runtime.config`` to
    decide whether/how to register. Holding config in a local until the
    commit point silently turned registration into a no-op: schemes() came
    back empty and every cross-process publish failed."""

    seen: dict[str, Any] = {}

    class ConfigReadingBrokerPlugin:
        @hookimpl
        def modulith_register_brokers(self, registry: Any) -> None:
            # Mirrors adapters/redis_broker.py's lazy config read.
            seen["config"] = _runtime.config
            if _runtime.config is not None and _runtime.config.broker == "cfgbroker":
                registry.register("cfgbroker", FakeBroker())

    configure(package="cfgtest", topology="processes", broker="cfgbroker", auto_discover=False)
    _runtime._extra_plugins.append(ConfigReadingBrokerPlugin())
    _runtime.ensure_bootstrapped()

    assert seen["config"] is not None, "hook fired before config was visible"
    registry = _runtime.broker_registry
    assert registry is not None
    assert "cfgbroker" in registry.schemes()


def test_failed_bootstrap_rolls_back_early_config_install() -> None:
    """The early config install that the broker hook
    needs (test above) must be rolled back when a later step fails, so a
    failed bootstrap still leaves the runtime pristine for a clean retry."""

    class AlwaysFailingModuleLoad:
        @hookimpl
        def modulith_register_brokers(self, registry: Any) -> None:
            raise RuntimeError("boom at step 4.5")

    configure(package="cfgtest", auto_discover=False)
    _runtime._extra_plugins.append(AlwaysFailingModuleLoad())

    with pytest.raises(RuntimeError, match=r"boom at step 4\.5"):
        _runtime.ensure_bootstrapped()

    assert _runtime._bootstrapped is False
    assert _runtime.config is None  # documented: "None before bootstrap"


def test_failed_outbox_bind_rolls_back_and_the_retry_keeps_listeners(
    make_fake_app, tmp_path
) -> None:
    """Binding the configured outbox store can fail, so it must roll back like
    every other bootstrap step: the failed attempt leaves no configuration
    behind, and the retry still delivers to the modules the first attempt
    imported. Bound after the commit point, it ran once the listener queue
    had been cleared, so the retry came up with no listeners."""
    make_fake_app({"orders": _LISTENER_MODULE})
    configure(
        package="fakeapp",
        outbox="postgres",
        outbox_url=f"sqlite+aiosqlite:///{tmp_path / 'outbox.db'}",
        outbox_options={"claim_strategy": "advisory_lock"},
    )

    with pytest.raises(ConfigurationError, match="advisory_lock"):
        _runtime.ensure_bootstrapped()
    assert _runtime._bootstrapped is False
    assert _runtime.config is None

    configure(outbox_options={})
    _runtime.ensure_bootstrapped()

    import fakeapp.orders as orders

    from modulith import publish_sync

    publish_sync(orders.OrderCreated(order_id="o-bind"))
    assert [e.order_id for e in orders.received] == ["o-bind"]


_LATE_LISTENER_APP = """
    from dataclasses import dataclass
    from modulith import event, listener

    received = []

    @event
    @dataclass(frozen=True)
    class OrderPlaced:
        order_id: str

    @event
    @dataclass(frozen=True)
    class OrderShipped:
        order_id: str

    @listener
    async def on_placed(evt: OrderPlaced) -> None:
        received.append(("placed", evt.order_id))
"""


async def test_a_listener_registered_after_bootstrap_gets_its_durable_events(
    make_fake_app, tmp_path
) -> None:
    """A single process wires a listener registered after bootstrap either
    way (ARCHITECTURE "Registration timing"), durable delivery included: the
    outbox store bound from outbox_url must deserialize its event type rather
    than dead-letter its rows unseen."""
    from sqlalchemy.ext.asyncio import async_sessionmaker

    from modulith import publish
    from modulith.adapters.postgres_outbox import Base, bind_session, unbind_session
    from modulith.builtin import outbox

    make_fake_app({"orders": _LATE_LISTENER_APP})
    configure(
        package="fakeapp",
        outbox="postgres",
        outbox_url=f"sqlite+aiosqlite:///{tmp_path / 'outbox.db'}",
    )
    _runtime.ensure_bootstrapped()
    try:
        assert _runtime._owned_outbox is not None
        store, engine = _runtime._owned_outbox
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        import fakeapp.orders as orders

        @listener
        async def on_shipped(evt: orders.OrderShipped) -> None:
            orders.received.append(("shipped", evt.order_id))

        async with async_sessionmaker(engine)() as session:
            token = bind_session(session)
            try:
                await publish(orders.OrderPlaced(order_id="A"))
                await publish(orders.OrderShipped(order_id="A"))
                await session.commit()
            finally:
                unbind_session(token)
        await store.wait_for_dispatch()

        assert sorted(orders.received) == [("placed", "A"), ("shipped", "A")]
        assert await outbox.status() == {"incomplete": 0, "completed": 2, "dead_lettered": 0}
    finally:
        await outbox.shutdown()
        outbox._reset_for_testing()


# `contracts` and `billing` import cleanly and stay cached in sys.modules. `orders`
# registers its listener and then raises while ORDERS_IMPORT_FAILS is set, so Python
# drops it from sys.modules and the retry imports it (and registers it) again.
_RETRY_APP = {
    "contracts": """
        from dataclasses import dataclass
        from modulith import event

        received = []

        @event
        @dataclass(frozen=True)
        class OrderCreated:
            order_id: str
    """,
    "billing": """
        from modulith import listener
        from fakeapp.contracts import OrderCreated, received

        @listener
        async def on_created(evt: OrderCreated) -> None:
            received.append(("billing", evt.order_id))
    """,
    "orders": """
        import os
        from modulith import listener
        from fakeapp.contracts import OrderCreated, received

        @listener
        async def on_created(evt: OrderCreated) -> None:
            received.append(("orders", evt.order_id))

        if os.environ.get("ORDERS_IMPORT_FAILS") == "1":
            raise RuntimeError("orders import fails after its listener registered")
    """,
}


async def test_bootstrap_retry_does_not_duplicate_the_failed_modules_listeners(
    make_fake_app, monkeypatch
) -> None:
    """A module whose import fails leaves sys.modules, so the retry imports it
    again and its @listener decorators fire a second time. The failed attempt
    kept the first run's handler queued and the retry flushed both: one publish
    ran that module's listener twice. The failed module's listeners register
    once on the retry, and a sibling whose import succeeded (cached, so its
    decorators never re-fire) still gets exactly one registration too."""
    make_fake_app(_RETRY_APP)
    configure(package="fakeapp")
    monkeypatch.setenv("ORDERS_IMPORT_FAILS", "1")

    with pytest.raises(ConfigurationError, match=r"fakeapp\.orders"):
        _runtime.ensure_bootstrapped()

    monkeypatch.delenv("ORDERS_IMPORT_FAILS")
    _runtime.ensure_bootstrapped()

    import fakeapp.contracts as contracts

    from modulith import publish

    await publish(contracts.OrderCreated(order_id="o-1"))
    assert sorted(contracts.received) == [("billing", "o-1"), ("orders", "o-1")]


async def test_bootstrap_retry_registers_a_bound_method_listener_once(
    make_fake_app, monkeypatch
) -> None:
    """``listener(Service().method)`` in a module whose import fails: the method's
    own ``__module__`` is the file defining the class, which stays imported, so the
    queued listener is told apart by the module that registered it."""
    make_fake_app(
        {
            "contracts": _RETRY_APP["contracts"],
            "orders": """
                import os
                from modulith import listener
                from fakeapp.orders.service import Service

                listener(Service().on_created)
                if os.environ.get("ORDERS_IMPORT_FAILS") == "1":
                    raise RuntimeError("orders import fails after its listener registered")
            """,
        },
        extra_files={
            "orders/service.py": """
                from fakeapp.contracts import OrderCreated, received

                class Service:
                    async def on_created(self, evt: OrderCreated) -> None:
                        received.append(evt.order_id)
            """
        },
    )
    configure(package="fakeapp")
    monkeypatch.setenv("ORDERS_IMPORT_FAILS", "1")
    with pytest.raises(ConfigurationError, match=r"fakeapp\.orders"):
        _runtime.ensure_bootstrapped()

    monkeypatch.delenv("ORDERS_IMPORT_FAILS")
    import fakeapp.contracts as contracts

    from modulith import publish

    await publish(contracts.OrderCreated(order_id="o-1"))
    assert contracts.received == ["o-1"]


def test_failed_package_import_forgets_what_the_package_configured(
    make_fake_app, tmp_path, monkeypatch
) -> None:
    """Python forgets a package whose ``__init__`` raised, so the retry runs its
    ``configure()`` again: the values of the failed run must not stay behind, where
    they would count as this process's own and win over the new ones."""
    make_fake_app({"orders": ""})
    (tmp_path / "fakeapp" / "__init__.py").write_text(
        "import os\n"
        "from modulith import configure\n"
        "configure(contracts_module=os.environ['CONTRACTS'])\n"
        "if os.environ['CONTRACTS'] == 'first':\n"
        "    raise RuntimeError('not ready')\n"
    )
    configure(package="fakeapp")
    monkeypatch.setenv("CONTRACTS", "first")
    with pytest.raises(ConfigurationError, match="RuntimeError: not ready"):
        _runtime.ensure_bootstrapped()

    monkeypatch.setenv("CONTRACTS", "second")
    _runtime.ensure_bootstrapped()

    assert _runtime.config is not None
    assert _runtime.config.contracts_module == "second"


def test_retry_keeps_settings_of_cached_imports(make_fake_app, monkeypatch) -> None:
    make_fake_app(
        {"orders": ""},
        extra_files={
            "settings.py": """
                from modulith import configure

                configure(contracts_module="events", strict_boundaries=True,
                          disable_plugins=["modulith.observe-shield"])
            """,
            "__init__.py": """
                import os
                from . import settings
                from modulith import configure

                if os.getenv("STARTUP_FAILS"):
                    configure(contracts_module="wrong", strict_boundaries=False, disable_plugins=[])
                    raise RuntimeError("not ready")
            """,
        },
    )
    configure(package="fakeapp")
    monkeypatch.setenv("STARTUP_FAILS", "1")
    with pytest.raises(ConfigurationError, match="not ready"):
        _runtime.ensure_bootstrapped()
    assert "fakeapp.settings" in sys.modules

    monkeypatch.delenv("STARTUP_FAILS")
    _runtime.ensure_bootstrapped()
    assert _runtime.config is not None
    assert _runtime.config.strict_boundaries is True
    assert _runtime.config.contracts_module == "events"
    assert not _runtime.plugin_manager.has_plugin("modulith.observe-shield")


def test_cached_settings_from_a_failed_package_do_not_apply_to_its_replacement(
    make_fake_app,
) -> None:
    make_fake_app(
        {"orders": ""},
        extra_files={
            "settings.py": """
                from modulith import configure
                configure(contracts_module="events", disable_plugins=["modulith.observe-shield"])
            """,
            "__init__.py": """
                from . import settings
                raise RuntimeError("app unavailable")
            """,
        },
    )
    make_fake_app({"orders": ""}, package_name="replacement")
    configure(package="fakeapp")
    with pytest.raises(ConfigurationError, match="app unavailable"):
        _runtime.ensure_bootstrapped()
    configure(package="replacement")
    _runtime.ensure_bootstrapped()
    assert _runtime.config is not None
    assert _runtime.config.contracts_module == "contracts"
    assert _runtime.plugin_manager.has_plugin("modulith.observe-shield")


@pytest.mark.parametrize("scenario", ["retry", "reload", "replace", "return"])
async def test_discovery_failure_keeps_listeners_and_defaults_only_for_that_application(
    make_fake_app, monkeypatch, scenario: str
) -> None:
    from importlib import import_module

    from modulith.manifest import get_manifest

    make_fake_app({"contracts": _RETRY_APP["contracts"]}, package_name="shared")
    contracts = import_module("shared.contracts")

    async def process_listener(evt: Any) -> None:
        contracts.received.append("process")

    _runtime.register_listener(contracts.OrderCreated, process_listener)

    handler = """
        from modulith import listener
        from shared.contracts import OrderCreated, received

        @listener
        async def on_created(evt: OrderCreated) -> None:
            received.append(__name__)
    """
    make_fake_app(
        {
            "billing": handler,
            "orders": """
                import os
                if os.getenv("STARTUP_FAILS"):
                    raise RuntimeError("discovery failed")
            """,
        },
        extra_files={
            "__init__.py": """
                from modulith import configure
                configure(contracts_module="events", strict_boundaries=True,
                          disable_plugins=["modulith.observe-shield"])
            """,
            "billing/_manifest.py": """
                from modulith import declare_module
                from . import on_created
                declare_module(listeners=[on_created])
            """,
        },
    )
    make_fake_app(
        {"billing": handler, "orders": "raise RuntimeError('broken')"}, package_name="second"
    )
    make_fake_app({"billing": handler}, package_name="replacement")
    configure(package="fakeapp", strict_boundaries=False)
    monkeypatch.setenv("STARTUP_FAILS", "1")
    with pytest.raises(ConfigurationError, match="discovery failed"):
        _runtime.ensure_bootstrapped()
    assert "fakeapp.billing" in sys.modules

    monkeypatch.delenv("STARTUP_FAILS")
    if scenario == "reload":
        del sys.modules["fakeapp.billing._manifest"]
        del sys.modules["fakeapp.billing"]
    if scenario == "return":
        configure(package="second")
        with pytest.raises(ConfigurationError, match="broken"):
            _runtime.ensure_bootstrapped()
        configure(package="fakeapp")
    replacement = scenario == "replace"
    if replacement:
        configure(package="replacement")
    await _runtime.publish(contracts.OrderCreated("o-retry"))
    expected = "replacement.billing" if replacement else "fakeapp.billing"
    assert sorted(contracts.received) == sorted(["process", expected])
    assert (get_manifest("fakeapp.billing") is None) is replacement
    assert _runtime.config is not None
    assert _runtime.config.strict_boundaries is False
    assert _runtime.config.contracts_module == ("contracts" if replacement else "events")
    assert _runtime.plugin_manager.has_plugin("modulith.observe-shield") is replacement


def test_retry_tracks_the_import_for_each_registration_of_the_same_handler(
    make_fake_app, monkeypatch
) -> None:
    make_fake_app(
        {"orders": ""},
        extra_files={
            "cached.py": """
                from modulith.runtime import _runtime
                class A: pass
                class B: pass
                async def handle(event): pass
                _runtime.register_listener(A, handle)
            """,
            "__init__.py": """
                import os
                from . import cached
                from modulith.runtime import _runtime
                _runtime.register_listener(cached.B, cached.handle)
                if os.getenv("STARTUP_FAILS"):
                    raise RuntimeError("app unavailable")
            """,
        },
    )
    configure(package="fakeapp")
    monkeypatch.setenv("STARTUP_FAILS", "1")
    with pytest.raises(ConfigurationError, match="app unavailable"):
        _runtime.ensure_bootstrapped()
    monkeypatch.delenv("STARTUP_FAILS")
    _runtime.ensure_bootstrapped()
    from fakeapp import cached

    bus = _runtime.event_bus
    assert bus is not None
    assert len(bus.listeners_for(cached.A)) == len(bus.listeners_for(cached.B)) == 1


def test_explicit_empty_disabled_plugins_wins_over_package(make_fake_app) -> None:
    make_fake_app(
        {"orders": ""},
        extra_files={
            "__init__.py": """
                from modulith import configure
                configure(disable_plugins=["modulith.observe-shield"])
            """
        },
    )
    configure(package="fakeapp", disable_plugins=[])
    _runtime.ensure_bootstrapped()
    assert _runtime.plugin_manager.has_plugin("modulith.observe-shield")


@pytest.mark.parametrize("retry", [False, True])
def test_concurrent_configure_during_package_import_is_not_lost(
    make_fake_app, monkeypatch, retry: bool
) -> None:
    from concurrent.futures import ThreadPoolExecutor

    from modulith.builtin import discovery

    entered = threading.Event()
    resume = threading.Event()
    original = discovery.import_application_package

    def paused_import(package: str) -> Any:
        entered.set()
        assert resume.wait(5)
        return original(package)

    make_fake_app(
        {"orders": ""},
        extra_files={
            "__init__.py": """
                import os
                from modulith import configure
                configure(contracts_module="package_default")
                if os.getenv("STARTUP_FAILS"):
                    raise RuntimeError("retry me")
            """
        },
    )
    monkeypatch.setattr(discovery, "import_application_package", paused_import)
    configure(package="fakeapp", contracts_module="initial")
    if retry:
        monkeypatch.setenv("STARTUP_FAILS", "1")
    with ThreadPoolExecutor(max_workers=1) as pool:
        bootstrap = pool.submit(_runtime.ensure_bootstrapped)
        try:
            assert entered.wait(5)
            configure(contracts_module="latest")
        finally:
            resume.set()
        if retry:
            with pytest.raises(ConfigurationError, match="retry me"):
                bootstrap.result(timeout=5)
            monkeypatch.delenv("STARTUP_FAILS")
            _runtime.ensure_bootstrapped()
        else:
            bootstrap.result(timeout=5)
    assert _runtime.config is not None
    assert _runtime.config.contracts_module == "latest"


def test_failed_bootstrap_forgets_the_listeners_of_a_module_that_left_sys_modules(
    make_fake_app, monkeypatch
) -> None:
    """The queue a failed bootstrap leaves behind is for the retry to flush, so it
    keeps only handlers whose module is still imported (their decorators never
    re-fire). A handler whose module failed to import is dropped from the queue
    together with its ownership entry, which would otherwise pin the dead module's
    namespace for the process lifetime."""
    make_fake_app(_RETRY_APP)
    configure(package="fakeapp")
    monkeypatch.setenv("ORDERS_IMPORT_FAILS", "1")

    with pytest.raises(ConfigurationError, match=r"fakeapp\.orders"):
        _runtime.ensure_bootstrapped()

    assert [h.__module__ for _, h in _runtime._pending_listeners] == ["fakeapp.billing"]
    assert set(_runtime._listener_owners.values()) == {"fakeapp.billing"}


# ---------------------------------------------------------------------------
# Reentrant runtime use during bootstrap must not deadlock
# ---------------------------------------------------------------------------


def test_configure_and_rebootstrap_during_bootstrap_raise_instead_of_deadlocking(
    make_fake_app,
) -> None:
    """configure() or ensure_bootstrapped() reached from
    plugin/module code running inside bootstrap (same thread, lock held) used
    to deadlock the process forever on the non-reentrant lock. It must now
    raise a clear ConfigurationError and let bootstrap proceed."""
    recorded: dict[str, str] = {}

    class ReentrantHook:
        @hookimpl
        def modulith_register_brokers(self, registry: Any) -> None:
            try:
                _runtime.configure(some_option="value")
            except ConfigurationError as exc:
                recorded["configure"] = str(exc)
            try:
                _runtime.ensure_bootstrapped()
            except ConfigurationError as exc:
                recorded["ensure_bootstrapped"] = str(exc)

    make_fake_app({"orders": _LISTENER_MODULE})
    configure(package="fakeapp")
    _runtime._extra_plugins.append(ReentrantHook())

    # Bootstrap on a daemon thread with a bounded join: under the old plain
    # Lock this deadlocked forever; the join turns that into a test failure
    # instead of a hung pytest process.
    t = threading.Thread(target=_runtime.ensure_bootstrapped, daemon=True)
    t.start()
    t.join(timeout=10)

    assert not t.is_alive(), "bootstrap deadlocked on reentrant runtime use"
    assert "bootstrapping" in recorded["configure"]
    assert "re-entered" in recorded["ensure_bootstrapped"]
    assert _runtime._bootstrapped is True


# ---------------------------------------------------------------------------
# register_listener vs bootstrap races
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class RtEvent:
    n: int


def test_register_listener_cannot_land_in_consumed_pending_list() -> None:
    """A register_listener() racing bootstrap's
    pending-listener flush must never append to the already-flushed list
    (which silently lost the listener forever). With the fix the registration
    blocks on the runtime lock until 'bootstrap' completes, then registers
    directly on the live bus. (A second crash mode — bootstrap iterating the
    handler dict while a concurrent registration mutates it — is excluded by
    the same lock.)"""
    rt = Runtime()
    entered_append = threading.Event()
    allow_append = threading.Event()

    class GatedList(list):
        """Parks the racing thread exactly at the lost-update window."""

        def append(self, item):
            entered_append.set()
            assert allow_append.wait(5)
            super().append(item)

    rt._pending_listeners = GatedList()

    async def handler(event: RtEvent) -> None:  # pragma: no cover - never dispatched
        pass

    racer = threading.Thread(target=lambda: rt.register_listener(RtEvent, handler), daemon=True)

    with rt._lock:  # simulate _bootstrap() holding the runtime lock
        racer.start()
        # Old code: the racer bypasses the lock and parks inside append().
        # Fixed code: the racer blocks on the lock; this wait times out.
        entered_append.wait(0.5)
        # Simulate bootstrap completing: flush + clear pending, publish state.
        bus = InMemoryEventBus()
        for event_type, h in list(rt._pending_listeners):
            bus.register(event_type, h)
        rt._pending_listeners.clear()
        rt._event_bus = bus
        rt._bootstrapped = True

    allow_append.set()
    racer.join(timeout=5)
    assert not racer.is_alive()

    assert rt._event_bus.listeners_for(RtEvent) == [handler]
    assert list(rt._pending_listeners) == []


# ---------------------------------------------------------------------------
# Unregistered broker schemes must fail loudly + uniformly
# ---------------------------------------------------------------------------


_PUBLISHER_MODULE = """
    from dataclasses import dataclass
    from modulith import event, publish

    @event
    @dataclass(frozen=True)
    class OrderPlaced:
        order_id: str

    async def place(order_id: str) -> None:
        await publish(OrderPlaced(order_id=order_id))
"""


async def test_unregistered_default_scheme_raises_config_error(make_fake_app, caplog) -> None:
    """A typo'd/uninstalled default broker scheme in a cross-process
    topology must not silently drop every cross-process event forever — the
    publish raises ConfigurationError and bootstrap warns about the mismatch."""
    make_fake_app({"orders": _PUBLISHER_MODULE})
    # 'redis-stream' is a one-character typo of the shipped 'redis-streams'.
    configure(package="fakeapp", topology="processes", broker="redis-stream")
    with caplog.at_level(logging.WARNING, logger="modulith"):
        _runtime.ensure_bootstrapped()

    assert any(
        "no broker adapter is registered" in record.getMessage()
        and "Did you mean 'redis-streams'?" in record.getMessage()
        for record in caplog.records
    )

    import fakeapp.orders as orders

    with pytest.raises(ConfigurationError, match="redis-stream"):
        await orders.place("o-1")


@pytest.mark.parametrize(
    ("broker", "suggested"),
    [("redis", "redis-streams"), ("shn", "shm"), ("databse", "database"), ("rabbitmq", None)],
)
def test_an_unknown_broker_warning_names_the_ones_modupy_ships(
    broker: str, suggested: str | None, caplog: pytest.LogCaptureFixture
) -> None:
    configure(package="brokertest", auto_discover=False, topology="processes", broker=broker)
    with caplog.at_level(logging.WARNING, logger="modulith"):
        _runtime.ensure_bootstrapped()

    (message,) = [r.getMessage() for r in caplog.records if "broker adapter" in r.getMessage()]
    assert f"no broker adapter is registered for the configured scheme {broker!r}" in message
    assert "modupy ships 'shm', 'database' and 'redis-streams'" in message
    if suggested is None:
        assert "Did you mean" not in message
    else:
        assert f"Did you mean {suggested!r}?" in message


_EXPLICIT_TARGET_MODULE = """
    from dataclasses import dataclass
    from modulith import event, externalized, publish

    @externalized(target="kafka:orders.placed")
    @event
    @dataclass(frozen=True)
    class OrderPlaced:
        order_id: str

    async def place(order_id: str) -> None:
        await publish(OrderPlaced(order_id=order_id))
"""


async def test_unregistered_explicit_target_scheme_raises_config_error(make_fake_app) -> None:
    """An @externalized(target=...) scheme with no registered broker
    must fail with the SAME loud ConfigurationError as the default-scheme case
    — not an undocumented UnknownBrokerError leaking out of publish()."""
    make_fake_app({"orders": _EXPLICIT_TARGET_MODULE})
    configure(package="fakeapp", topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    registry = _runtime.broker_registry
    assert registry is not None
    registry.register("testbroker", FakeBroker())

    import fakeapp.orders as orders

    with pytest.raises(ConfigurationError, match="kafka"):
        await orders.place("o-1")


@pytest.mark.parametrize(
    "bad_target",
    ["testbroker:", "testbroker:   ", "testbroker", ":orders.placed", " : "],
    ids=["no-destination", "blank-destination", "no-colon", "no-scheme", "blank-both"],
)
async def test_hook_target_with_empty_scheme_or_destination_raises_configuration_error(
    bad_target: str,
) -> None:
    """A modulith_resolve_event_target hook returns a free-form string, and an
    empty scheme or destination used to pass routing: the publish then failed
    deep inside the broker registry with a bare ValueError (the durable path
    would persist a route row that could only dead-letter), and an empty scheme
    was reported as a missing adapter. Routing rejects it up front with the
    same ConfigurationError as an unregistered scheme, before any broker is
    called."""

    class BadRouter:
        @hookimpl
        def modulith_resolve_event_target(self, event: Any) -> str:
            return bad_target

    @event
    @dataclass(frozen=True)
    class Routed:
        n: int

    broker = FakeBroker()
    configure(package="routebad", auto_discover=False, topology="processes", broker="testbroker")
    _runtime._extra_plugins.append(BadRouter())
    _runtime.ensure_bootstrapped()
    registry = _runtime.broker_registry
    assert registry is not None
    registry.register("testbroker", broker)

    from modulith import publish

    with pytest.raises(ConfigurationError, match="non-empty 'scheme:destination'"):
        await publish(Routed(n=1))
    assert broker.published == []


# ---------------------------------------------------------------------------
# Hook-facing publications must carry the real payload bytes
# ---------------------------------------------------------------------------


async def test_in_memory_dispatch_hook_publications_carry_real_payload() -> None:
    """The EventPublications handed to the lifecycle hooks on the
    in-memory dispatch path carried a hardcoded b'' payload, defeating the
    documented dead-letter/audit use cases. They must carry the event's
    serialized bytes."""

    class _Capture:
        def __init__(self) -> None:
            self.payloads: dict[str, bytes] = {}

        @hookimpl
        def modulith_after_event_published(self, event: Any, publication: Any) -> None:
            self.payloads["after"] = publication.payload

        @hookimpl
        def modulith_on_listener_dispatch(
            self, event: Any, listener_name: str, publication: Any
        ) -> None:
            self.payloads["dispatch"] = publication.payload

        @hookimpl
        def modulith_on_listener_complete(
            self, event: Any, listener_name: str, publication: Any, exception: Any
        ) -> None:
            self.payloads["complete"] = publication.payload

    capture = _Capture()
    configure(package="payloadtest", auto_discover=False)
    _runtime._extra_plugins.append(capture)

    @event
    @dataclass(frozen=True)
    class Ping:
        x: int

    seen: list[Ping] = []

    @listener
    async def on_ping(evt: Ping) -> None:
        seen.append(evt)

    from modulith import publish

    await publish(Ping(x=7))

    assert seen
    assert capture.payloads, "hooks never fired"
    for name, payload in capture.payloads.items():
        assert b'"x":7' in payload, f"{name} hook got payload {payload!r}"


class _UserBaseError(BaseException):
    pass


class _EncodeRaises(dict[str, int]):
    def __init__(self, error: type[BaseException]) -> None:
        super().__init__(a=1)
        self.error = error

    def items(self) -> Any:
        raise self.error("raised while encoding")


class _PublishHooks:
    def __init__(self) -> None:
        self.calls: list[str] = []
        self.payloads: list[bytes] = []

    @hookimpl
    def modulith_after_event_published(self, event: Any, publication: Any) -> None:
        self.calls.append("after")
        self.payloads.append(publication.payload)

    @hookimpl
    def modulith_on_publish_error(self, event: Any, exception: BaseException) -> None:
        self.calls.append(f"error:{type(exception).__name__}")


async def _publish_unencodable(
    error: type[BaseException],
) -> tuple[_PublishHooks, list[Any], BaseException | None]:
    """Publish an event whose encoding raises ``error``, with a hookimpl that
    reads publications registered: the hooks, what the listener saw, the raise."""
    hooks = _PublishHooks()
    configure(package="hookpayloaderror", auto_discover=False)
    _runtime._extra_plugins.append(hooks)

    @event
    @dataclass(frozen=True)
    class Blob:
        blob: Any

    seen: list[Blob] = []

    @listener
    async def on_blob(evt: Blob) -> None:
        seen.append(evt)

    from modulith import publish

    try:
        await publish(Blob(blob=_EncodeRaises(error)))
    except BaseException as exc:
        return hooks, seen, exc
    return hooks, seen, None


@pytest.mark.parametrize("error", [_UserBaseError, asyncio.CancelledError])
async def test_any_error_encoding_the_hook_payload_degrades_it_to_empty_bytes(
    error: type[BaseException], caplog: pytest.LogCaptureFixture
) -> None:
    """The hook payload is observational, so whatever its encoding raises must
    not fail the publish: an error that is not an Exception failed it before
    any listener ran, and fired no publish-error hook."""
    with caplog.at_level(logging.DEBUG, logger="modulith"):
        hooks, seen, raised = await _publish_unencodable(error)

    assert raised is None
    assert len(seen) == 1
    assert hooks.calls == ["after"]
    assert hooks.payloads == [b""]
    _assert_one_debug_record_names_the_failed_encode(caplog, error)


def _assert_one_debug_record_names_the_failed_encode(
    caplog: pytest.LogCaptureFixture, error: type[BaseException]
) -> None:
    records = [r for r in caplog.records if "for hook publications" in r.getMessage()]
    assert [(r.name, r.levelno) for r in records] == [("modulith", logging.DEBUG)]
    # The qualified name, as hook 6 documents it: Blob is local to its test.
    assert f"could not serialize {__name__}." in records[0].getMessage()
    assert ".<locals>.Blob for hook publications" in records[0].getMessage()
    assert records[0].exc_info and records[0].exc_info[0] is error


@pytest.mark.parametrize("error", [KeyboardInterrupt, SystemExit])
async def test_an_interrupt_encoding_the_hook_payload_fails_the_publish_and_fires_the_error_hook(
    error: type[BaseException],
) -> None:
    """These still stop the publish, before any listener runs, and the paired
    error hook closes what the before hook opened (a publish span)."""
    hooks, seen, raised = await _publish_unencodable(error)

    assert type(raised) is error
    assert seen == []
    assert hooks.calls == [f"error:{error.__name__}"]


class _DispatchHooks:
    def __init__(self) -> None:
        self.payloads: list[bytes] = []

    @hookimpl
    def modulith_on_listener_dispatch(
        self, event: Any, listener_name: str, publication: Any
    ) -> None:
        self.payloads.append(publication.payload)


@pytest.mark.parametrize("error", [_UserBaseError, asyncio.CancelledError])
async def test_any_error_encoding_the_hook_payload_of_a_delivered_event_degrades_it_to_empty_bytes(
    error: type[BaseException], caplog: pytest.LogCaptureFixture
) -> None:
    """An event another process sent reaches its listeners the same way: an
    error that is not an Exception left the delivery before any listener ran."""
    hooks = _DispatchHooks()
    configure(package="hookpayloaddelivery", auto_discover=False)
    _runtime._extra_plugins.append(hooks)

    @event
    @dataclass(frozen=True)
    class Blob:
        blob: Any

    seen: list[Blob] = []

    @listener
    async def on_blob(evt: Blob) -> None:
        seen.append(evt)

    _runtime.ensure_bootstrapped()
    with caplog.at_level(logging.DEBUG, logger="modulith"):
        await _runtime.dispatch_local(Blob(blob=_EncodeRaises(error)), _runtime.event_bus)

    assert len(seen) == 1
    assert hooks.payloads == [b""]
    _assert_one_debug_record_names_the_failed_encode(caplog, error)


async def test_hook_payload_is_written_from_the_event_as_published(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Nothing reads this payload back, so nothing has to be able to rebuild the event."""
    payloads: list[bytes] = []
    constructed: list[str] = []

    class _Audit:
        @hookimpl
        def modulith_after_event_published(self, event: Any, publication: Any) -> None:
            payloads.append(publication.payload)

    @event
    class OrderCreated:
        def __init__(self, order: dict[str, Any]) -> None:
            self.order_id = order["id"]

    @event
    @dataclass(frozen=True)
    class PageViewed:
        path: str
        context: dict[str, Any]

        def __post_init__(self) -> None:
            constructed.append(self.path)

    configure(package="auditpayload", auto_discover=False)
    _runtime._extra_plugins.append(_Audit())

    from modulith import publish

    await publish(OrderCreated({"id": "o-1"}))
    await publish(PageViewed("/", {"at": datetime(2026, 1, 1)}))

    assert payloads == [
        b'{"order_id":"o-1"}',
        b'{"context":{"at":"2026-01-01T00:00:00"},"path":"/"}',
    ]
    assert constructed == ["/"]
    assert [r.message for r in caplog.records if r.levelname == "WARNING"] == []


def test_is_builtin_plugin_module() -> None:
    """The builtin-module classifier is exact: it recognizes the package's
    own modules — and nothing that merely borrows its name. The old
    ``startswith("modulith.")`` check let a plugin physically placed under
    a ``modulith.*`` name masquerade as built-in and silently starve it of
    payload bytes; ``modulith`` is a regular package, so only its own
    directories can be real top-level subpackages."""
    from modulith.runtime import _is_builtin_plugin_module

    assert _is_builtin_plugin_module("modulith")
    assert _is_builtin_plugin_module("modulith.runtime")
    assert _is_builtin_plugin_module("modulith.builtin.outbox")
    assert _is_builtin_plugin_module("modulith.adapters.db_broker")
    # External by construction:
    assert not _is_builtin_plugin_module("")
    assert not _is_builtin_plugin_module("builtins")
    assert not _is_builtin_plugin_module("modulith_extras.thing")
    assert not _is_builtin_plugin_module("modulith.plugins.custom")
    assert not _is_builtin_plugin_module("myapp.plugins.audit")


async def test_payload_produced_for_modulith_named_external_hookimpl() -> None:
    """A third-party hookimpl that merely names its module ``modulith.*``
    (never a real top-level subpackage of this regular package) must still
    receive real payload bytes. The old prefix check classified it as a
    built-in, silently handing its dead-letter/audit logic ``b""``."""
    payloads: list[bytes] = []

    class _Spoofed:
        @hookimpl
        def modulith_after_event_published(self, event: Any, publication: Any) -> None:
            payloads.append(publication.payload)

    _Spoofed.modulith_after_event_published.__module__ = "modulith.plugins.custom"

    configure(package="spoofedpayload", auto_discover=False)
    _runtime._extra_plugins.append(_Spoofed())

    @event
    @dataclass(frozen=True)
    class Probe:
        x: int

    from modulith import publish

    await publish(Probe(x=9))

    assert payloads, "hooks never fired"
    assert b'"x":9' in payloads[0], f"got payload {payloads[0]!r}"


# ---------------------------------------------------------------------------
# shutdown() must drain the store's in-flight dispatch tasks
# ---------------------------------------------------------------------------


async def test_shutdown_waits_for_inflight_store_dispatch() -> None:
    """Runtime.shutdown() must drain the active publication store's
    in-flight after-commit dispatch tasks (duck-typed wait_for_dispatch())
    instead of abandoning mid-flight listener execution."""
    from modulith.builtin import outbox

    class DrainableStore(StubStore):
        def __init__(self) -> None:
            super().__init__()
            self.waited = False

        async def wait_for_dispatch(self) -> None:
            self.waited = True

    store = DrainableStore()
    outbox.configure(store, JsonEventSerializer(), start_loop=False)
    try:
        await _runtime.shutdown()
    finally:
        outbox._reset_for_testing()

    assert store.waited is True


# ---------------------------------------------------------------------------
# _reset_for_testing() must not leak brokers or outbox state
# ---------------------------------------------------------------------------


def test_reset_for_testing_closes_registered_brokers() -> None:
    """Broker half: the reset every test fixture calls must close
    registered brokers — the exact leak shutdown() exists to prevent."""
    rt = Runtime()
    registry = BrokerRegistry()
    fake = FakeBroker()
    registry.register("fake", fake)
    rt._broker_registry = registry
    rt._bootstrapped = True

    rt._reset_for_testing()

    assert fake.closed is True


async def test_reset_for_testing_clears_outbox_state_and_cancels_retry_task() -> None:
    """Outbox half: the reset must clear modulith.builtin.outbox's
    module state and cancel its retry task, so one test's durable-path
    configuration can't bleed into the next 'fresh' runtime."""
    from modulith.builtin import outbox

    outbox.configure(StubStore(), JsonEventSerializer(), start_loop=True)
    task = outbox._retry_task
    assert task is not None and not task.done()

    rt = Runtime()
    rt._reset_for_testing()

    assert outbox._store is None
    assert outbox._retry_task is None
    with contextlib.suppress(asyncio.CancelledError):
        await task
    assert task.cancelled() or task.done()


async def test_teardown_test_resources_never_cancels_retry_task_directly() -> None:
    """When a loop is running, _teardown_test_resources must not call
    retry_task.cancel() directly — that is a non-threadsafe mutation on a
    task that may live on another thread's loop (sync.py's daemon loop).
    outbox._reset_for_testing(), which always runs next, already performs the
    same cancellation through the threadsafe outbox._cancel_retry_task()."""
    from modulith.builtin import outbox

    class _FakeForeignLoop:
        def __init__(self) -> None:
            self.threadsafe_calls: list[Any] = []

        def call_soon_threadsafe(self, callback: Any) -> None:
            self.threadsafe_calls.append(callback)

    class _FakeForeignTask:
        def __init__(self, loop: _FakeForeignLoop) -> None:
            self._loop = loop
            self.direct_cancel_calls = 0

        def done(self) -> bool:
            return False

        def cancel(self) -> bool:
            self.direct_cancel_calls += 1
            return True

        def get_loop(self) -> _FakeForeignLoop:
            return self._loop

    fake_loop = _FakeForeignLoop()
    fake_task = _FakeForeignTask(fake_loop)
    outbox._retry_task = fake_task  # type: ignore[assignment]

    rt = Runtime()
    try:
        rt._teardown_test_resources()
    finally:
        outbox._reset_for_testing()

    assert fake_task.direct_cancel_calls == 0
    assert fake_loop.threadsafe_calls == [fake_task.cancel]


# ---------------------------------------------------------------------------
# A failed bootstrap must close provisional brokers
# ---------------------------------------------------------------------------


def test_failed_bootstrap_closes_provisional_brokers(make_fake_app) -> None:
    """bootstrap-leak: brokers registered at step 4.5 (modulith_register_brokers)
    are provisional until bootstrap commits — a LATER step failing (discovery,
    manifest verification, modulith_after_module_load) must not leave those
    already-registered brokers' connections open. The old bootstrap only
    rolled back ``self._config``, never closing the local ``broker_registry``
    it had already built and populated."""

    class RegisterThenFail:
        def __init__(self, broker: FakeBroker) -> None:
            self._broker = broker

        @hookimpl
        def modulith_register_brokers(self, registry: Any) -> None:
            registry.register("provisional", self._broker)

        @hookimpl
        def modulith_after_module_load(self, module: Any) -> None:
            raise RuntimeError("boom after brokers were registered")

    make_fake_app({"orders": ""})
    broker = FakeBroker()
    configure(package="fakeapp")
    _runtime._extra_plugins.append(RegisterThenFail(broker))

    with pytest.raises(RuntimeError, match="boom after brokers were registered"):
        _runtime.ensure_bootstrapped()

    assert _runtime._bootstrapped is False
    assert broker.closed is True, "provisionally-registered broker leaked past the failed bootstrap"


# ---------------------------------------------------------------------------
# shutdown() processes local/broker failures
# independently, raising an ExceptionGroup only when BOTH fail
# ---------------------------------------------------------------------------


class _FailingWaitStore(StubStore):
    """A store whose wait_for_dispatch() fails — the 'local' shutdown step."""

    async def wait_for_dispatch(self) -> None:
        raise ConnectionError("store connection dropped during drain")


class _FailingCloseRegistry(BrokerRegistry):
    """A broker registry whose close_all() fails — the 'broker' shutdown step."""

    async def close_all(self) -> None:
        raise RuntimeError("broker transport refused to close")


@pytest.mark.parametrize("broker_fails", [False, True])
async def test_shutdown_preserves_the_stores_own_timeout(broker_fails: bool) -> None:
    from modulith.builtin import outbox

    error = TimeoutError("driver timeout")

    class TimedOut(StubStore):
        async def wait_for_dispatch(self) -> None:
            raise error

    outbox.configure(TimedOut(), JsonEventSerializer(), start_loop=False)
    if broker_fails:
        _runtime._broker_registry = _FailingCloseRegistry()
        with pytest.raises(ExceptionGroup) as group:
            await _runtime.shutdown()
        local, broker = group.value.exceptions
        assert local is error
        assert isinstance(broker, RuntimeError)
    else:
        with pytest.raises(TimeoutError) as driver:
            await _runtime.shutdown()
        assert driver.value is error


async def test_shutdown_reports_a_store_timeout_during_cancellation(monkeypatch) -> None:
    from modulith.builtin import outbox

    class Busy(StubStore):
        async def wait_for_dispatch(self) -> None:
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError as exc:
                raise TimeoutError("cleanup timed out") from exc

    outbox.configure(Busy(), JsonEventSerializer(), start_loop=False)
    monkeypatch.setattr(outbox, "_shutdown_grace_seconds", 0.01)
    with pytest.raises(TimeoutError, match="cleanup timed out"):
        await _runtime.shutdown()


async def test_shutdown_warns_only_when_the_drain_exceeds_grace(monkeypatch, caplog) -> None:
    from modulith.builtin import outbox

    cancelled = asyncio.Event()

    class Busy(StubStore):
        async def wait_for_dispatch(self) -> None:
            try:
                await asyncio.Event().wait()
            finally:
                cancelled.set()

    outbox.configure(Busy(), JsonEventSerializer(), start_loop=False)
    monkeypatch.setattr(outbox, "_shutdown_grace_seconds", 0.05)
    await _runtime.shutdown()
    assert cancelled.is_set()
    assert "after-commit deliveries did not finish" in caplog.text


async def test_shutdown_closes_brokers_even_when_local_drain_fails() -> None:
    """simultaneous-error (local half): a failing store.wait_for_dispatch()
    must not skip broker close — local and broker cleanup are independent
    steps, mirroring the same guarantee _worker.py's lifespan teardown owes
    consumer.stop() vs runtime.shutdown()."""
    from modulith.builtin import outbox

    outbox.configure(_FailingWaitStore(), JsonEventSerializer(), start_loop=False)
    registry = BrokerRegistry()
    fake = FakeBroker()
    registry.register("fake", fake)
    _runtime._broker_registry = registry
    try:
        with pytest.raises(ConnectionError, match="store connection dropped"):
            await _runtime.shutdown()
    finally:
        outbox._reset_for_testing()

    assert fake.closed is True, "broker close was skipped because the local drain failed"


async def test_shutdown_raises_exception_group_when_local_and_broker_both_fail() -> None:
    """simultaneous-error (both halves): when BOTH the local drain and the
    broker close fail, shutdown() must surface both errors — not silently
    drop one in favor of the other."""
    from modulith.builtin import outbox

    outbox.configure(_FailingWaitStore(), JsonEventSerializer(), start_loop=False)
    _runtime._broker_registry = _FailingCloseRegistry()
    try:
        with pytest.raises(ExceptionGroup) as excinfo:
            await _runtime.shutdown()
    finally:
        outbox._reset_for_testing()

    causes = {type(exc) for exc in excinfo.value.exceptions}
    assert causes == {ConnectionError, RuntimeError}


# ---------------------------------------------------------------------------
# Bootstrap's pending-listener queue vs. the hooks that fire after the flush
# ---------------------------------------------------------------------------


async def test_listener_registered_from_after_module_load_hook_survives(make_fake_app) -> None:
    """A plugin registering a listener from modulith_after_module_load — the
    documented "react to module load completion" hook — runs on the bootstrap
    thread AFTER the pending-listener flush. Its registration therefore lands
    in the pending list the commit point clears one statement later, and the
    listener was destroyed with no error, no warning and no log line. The
    commit point must drain that tail before clearing it."""

    @dataclass(frozen=True)
    class LateEvent:
        n: int

    received: list[int] = []

    async def late_handler(evt: LateEvent) -> None:
        received.append(evt.n)

    class LateRegistrar:
        @hookimpl
        def modulith_after_module_load(self, module: Any) -> None:
            _runtime.register_listener(LateEvent, late_handler)

    make_fake_app({"orders": ""})
    configure(package="fakeapp")
    _runtime._extra_plugins.append(LateRegistrar())
    _runtime.ensure_bootstrapped()

    assert _runtime.event_bus is not None
    # Exactly one registration — the tail drain must not re-flush the whole
    # queue, since the bus appends without dedupe.
    assert _runtime.event_bus.listeners_for(LateEvent) == [late_handler]

    from modulith import publish

    await publish(LateEvent(n=3))
    assert received == [3]


# ---------------------------------------------------------------------------
# Fan-out publish: a failing broker route must not swallow listener diagnostics
# ---------------------------------------------------------------------------


@event
@externalized
@dataclass(frozen=True)
class FanOut:
    n: int


async def test_an_event_class_defined_in_a_function_is_not_sent_to_the_broker() -> None:
    """No consumer could import the class, so the message would fail at every delivery."""

    @event
    @externalized
    @dataclass(frozen=True)
    class Held:
        n: int

    configure(package="localclass", auto_discover=False, topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    registry = _runtime.broker_registry
    assert registry is not None
    broker = FakeBroker()
    registry.register("testbroker", broker)

    from modulith import publish

    with pytest.raises(TypeError, match="Held: the class is defined inside a function"):
        await publish(Held(n=1))
    await publish(FanOut(n=2))

    assert [payload for _, payload, _ in broker.published] == [b'{"n":2}']


async def test_broker_route_failure_does_not_swallow_listener_failure(caplog) -> None:
    """The fan-out broker route is awaited between the listener gather and the
    per-listener error logging, and it re-raises. A broker outage therefore
    dropped the listener results on the floor — never logged, never raised —
    so the operator had no record that local processing failed too. The
    diagnostics must land before the route can propagate."""

    class FailingBroker(FakeBroker):
        async def publish(self, target, payload, headers=None):
            raise ConnectionError("redis unreachable")

    configure(package="routefail", auto_discover=False, topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    registry = _runtime.broker_registry
    assert registry is not None
    registry.register("testbroker", FailingBroker())

    @listener
    async def on_fanout(evt: FanOut) -> None:
        raise ValueError("bad order total")

    from modulith import publish

    with caplog.at_level(logging.ERROR, logger="modulith"):
        # The fail-loud broker contract still wins the propagation.
        with pytest.raises(ConnectionError, match="redis unreachable"):
            await publish(FanOut(n=1))

    assert any("bad order total" in record.message for record in caplog.records), (
        "the listener failure vanished when the broker route raised"
    )


@pytest.mark.parametrize(
    ("error", "logged"),
    [(KeyError("missing"), "KeyError: 'missing'"), (TimeoutError(), "TimeoutError")],
)
async def test_a_failed_listener_is_logged_with_its_exception_type(
    error: Exception, logged: str, caplog: pytest.LogCaptureFixture
) -> None:
    """A KeyError was logged as ``'missing'``, with no word of what it was, on every
    path: a direct publish, a broker delivery and the bus alone."""

    @event
    @dataclass(frozen=True)
    class Opened:
        n: int

    @listener
    async def triage(evt: Opened) -> None:
        raise error

    configure(package="logtype", auto_discover=False)
    _runtime.ensure_bootstrapped()
    bus = _runtime.event_bus
    assert bus is not None

    from modulith import publish

    with caplog.at_level(logging.ERROR, logger="modulith"):
        for run in (publish, lambda evt: _runtime.dispatch_local(evt, bus), bus.publish):
            with pytest.raises(type(error)):
                await run(Opened(n=1))

    messages = [r.getMessage().partition("triage ")[2] for r in caplog.records]
    assert messages == [f"failed for Opened: {logged}"] * 3


def test_configure_refuses_an_unknown_key_at_the_call() -> None:
    """It was recorded, and raised only by the first publish or bootstrap."""
    with pytest.raises(ConfigurationError, match=r"\['brokr'\].*Did you mean: 'brokr' -> 'broker'"):
        configure(package="keytest", brokr="redis-streams")  # type: ignore[call-arg]
    with pytest.raises(ConfigurationError, match="'disable_plugin' -> 'disable_plugins'"):
        configure(disable_plugin=["modulith.builtin.docs"])  # type: ignore[call-arg]

    assert _runtime._config_overrides == {}
    configure(package="keytest", auto_discover=False)
    _runtime.ensure_bootstrapped()


# ---------------------------------------------------------------------------
# A publish nothing can receive
# ---------------------------------------------------------------------------


@event
@dataclass(frozen=True)
class Announced:
    n: int = 0


@dataclass(frozen=True)
class ConsumedElsewhere:
    n: int = 0


async def test_an_unmarked_event_another_process_may_consume_does_not_warn(
    caplog: pytest.LogCaptureFixture,
) -> None:
    from modulith import publish

    configure(package="unheardtest", auto_discover=False, topology="processes", broker="fake")
    _runtime.ensure_bootstrapped()
    broker = FakeBroker()
    assert _runtime.broker_registry is not None
    _runtime.broker_registry.register("fake", broker)

    with caplog.at_level(logging.WARNING, logger="modulith"):
        await publish(ConsumedElsewhere())

    assert [target for target, _, _ in broker.published] == [f"{__name__}.ConsumedElsewhere"]
    assert not [r for r in caplog.records if "@event" in r.getMessage()]


# ---------------------------------------------------------------------------
# The publish span must be closed on every escape from dispatch
# ---------------------------------------------------------------------------


async def test_cancelled_in_memory_publish_fires_the_publish_error_hook() -> None:
    """Cancellation while the listeners run escapes BETWEEN the paired publish
    hooks: modulith_after_event_published never fires, so without a matching
    modulith_on_publish_error the observability publish span opened in the
    before hook leaks — never ended, therefore never exported, and its child
    dispatch spans point at a parent the backend never receives."""

    class _PublishHooks:
        def __init__(self) -> None:
            self.errors: list[BaseException] = []
            self.after = 0

        @hookimpl
        def modulith_on_publish_error(self, event: Any, exception: BaseException) -> None:
            self.errors.append(exception)

        @hookimpl
        def modulith_after_event_published(self, event: Any, publication: Any) -> None:
            self.after += 1

    @event
    @dataclass(frozen=True)
    class Slow:
        n: int

    hooks = _PublishHooks()
    configure(package="canceltest", auto_discover=False)
    _runtime._extra_plugins.append(hooks)

    started = asyncio.Event()

    @listener
    async def on_slow(evt: Slow) -> None:
        started.set()
        await asyncio.sleep(30)

    from modulith import publish

    task = asyncio.create_task(publish(Slow(n=1)))
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert hooks.after == 0, "the after hook fired for a publish that never completed"
    assert [type(exc) for exc in hooks.errors] == [asyncio.CancelledError]


async def test_a_listeners_own_cancelled_error_fails_the_publish_as_an_error() -> None:
    """A listener can raise CancelledError itself, by awaiting a task something
    else cancelled. Leaving publish() as a cancellation, it passed ``except
    Exception`` and a TaskGroup dropped it, so a failed publish looked done."""

    @event
    @dataclass(frozen=True)
    class HelperCancelled:
        n: int

    configure(package="canceltest", auto_discover=False)

    @listener
    async def awaits_a_cancelled_task(evt: HelperCancelled) -> None:
        helper = asyncio.ensure_future(asyncio.sleep(30))
        helper.cancel()
        await helper

    from modulith import publish

    with pytest.raises(ExceptionGroup) as group:
        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(publish(HelperCancelled(n=1)))

    (error,) = group.value.exceptions
    assert isinstance(error, RuntimeError)
    assert "awaits_a_cancelled_task raised CancelledError" in str(error)
    assert isinstance(error.__cause__, asyncio.CancelledError)


# ---------------------------------------------------------------------------
# The in-memory payload is produced only for hooks that can actually read it
# ---------------------------------------------------------------------------


async def test_in_memory_publish_skips_payload_nobody_can_read(monkeypatch) -> None:
    """The hook-facing payload exists for third-party dead-letter/audit
    hookimpls; not one of modulith's own reads it. A full recursive dataclass
    walk dominated the cost of every in-memory publish, so with only built-in
    plugins registered the bytes must not be produced at all. (Its converse —
    real bytes as soon as an outside hookimpl is registered — is pinned by
    test_in_memory_dispatch_hook_publications_carry_real_payload above.)"""
    serialized: list[Any] = []
    real_serialize = JsonEventSerializer.serialize

    def _counting(self, evt):
        serialized.append(evt)
        return real_serialize(self, evt)

    monkeypatch.setattr(JsonEventSerializer, "serialize", _counting)

    @event
    @dataclass(frozen=True)
    class Quiet:
        x: int

    configure(package="payloadskip", auto_discover=False)

    seen: list[Any] = []

    @listener
    async def on_quiet(evt: Quiet) -> None:
        seen.append(evt)

    from modulith import publish

    await publish(Quiet(x=1))

    assert len(seen) == 1
    assert serialized == [], "serialized a payload no registered hookimpl can read"


# ---------------------------------------------------------------------------
# strict_boundaries — the dev warn-only escape hatch stops at production
# ---------------------------------------------------------------------------


def test_dev_warn_only_cannot_disarm_strict_boundaries_in_production(
    make_fake_app, monkeypatch
) -> None:
    """MODULITH_DEV_WARN_ONLY is an internal signal single-process `modulith
    dev` sets for itself, undocumented and with no other legitimate producer.
    `modulith dev` never runs in production, so a value inherited from a
    container image, a CI job or a copied shell profile must not turn the
    strict_boundaries gate into a log line there."""
    monkeypatch.setenv("MODULITH_DEV_WARN_ONLY", "1")
    make_fake_app(
        {
            "orders": "from fakeapp.inventory import _internal",
            "inventory": "",
        },
        extra_files={"inventory/_internal/__init__.py": "# private submodule\n"},
    )
    # outbox="memory" is the explicit production opt-in; without it config
    # validation raises first and never reaches the boundary gate.
    configure(package="fakeapp", strict_boundaries=True, production=True, outbox="memory")

    with pytest.raises(ConfigurationError, match="boundary violations detected"):
        _runtime.ensure_bootstrapped()


class _TeamRulePlugin:
    @hookimpl
    def modulith_verify_module(self, module: Any, all_modules: Any) -> list[Any]:
        from modulith import Violation

        return [Violation(rule="team-rule", message="team convention broken", module=module.name)]


def test_strict_boundaries_blocks_bootstrap_on_a_plugin_rule_violation(make_fake_app) -> None:
    make_fake_app({"orders": ""})
    configure(package="fakeapp", strict_boundaries=True)
    _runtime._extra_plugins.append(_TeamRulePlugin())

    with pytest.raises(ConfigurationError, match="team-rule"):
        _runtime.ensure_bootstrapped()


def test_memory_outbox_logs_migration_guidance(
    make_fake_app, caplog: pytest.LogCaptureFixture
) -> None:
    """When outbox is 'memory', bootstrap logs guidance naming outbox = 'postgres',
    outbox_url, modulith migrate, and the README section for session/lifespan wiring."""
    make_fake_app({"orders": ""})
    configure(package="fakeapp", outbox="memory", production=False)

    with caplog.at_level(logging.INFO, logger="modulith"):
        _runtime.ensure_bootstrapped()

    records = [r for r in caplog.records if "outbox disabled" in r.getMessage()]
    assert records, "Expected a log record mentioning 'outbox disabled'"

    message = records[0].getMessage()
    assert "outbox = 'postgres'" in message, "Message must name outbox = 'postgres'"
    assert "outbox_url" in message, "Message must mention outbox_url"
    assert "modulith migrate" in message, "Message must mention 'modulith migrate' command"
    assert "Never lose an event" in message, (
        "Message must reference README's 'Never lose an event' section"
    )


def test_disabled_rules_lets_strict_boundaries_boot_past_a_plugin_rule(make_fake_app) -> None:
    make_fake_app({"orders": ""})
    configure(package="fakeapp", strict_boundaries=True, verify_disabled_rules=("team-rule",))
    _runtime._extra_plugins.append(_TeamRulePlugin())

    _runtime.ensure_bootstrapped()

    assert _runtime._bootstrapped


# ---------------------------------------------------------------------------
# Listener ownership reads the module's own namespace, never its attribute hooks
# ---------------------------------------------------------------------------


_OWNERSHIP_CONTRACTS = """
    from dataclasses import dataclass
    from modulith import event

    @event
    @dataclass(frozen=True)
    class Ping:
        n: int
"""

_OWNERSHIP_LISTENER = """
from modulith import listener
from fakeapp.contracts import Ping

@listener
async def on_ping(evt: Ping) -> None:
    pass
"""


@pytest.mark.parametrize(
    "module_getattr",
    [
        pytest.param(
            """
def __getattr__(name):
    raise RuntimeError("lazy attribute table broke on " + name)
""",
            id="raises-non-attribute-error",
        ),
        pytest.param(
            """
def __getattr__(name):
    return object()
""",
            id="answers-every-name",
        ),
    ],
)
def test_listener_in_plain_file_with_module_getattr_belongs_to_the_importing_module(
    make_fake_app, module_getattr: str
) -> None:
    """A plain file's PEP 562 __getattr__ is no business of listener ownership:
    one that raises must not break bootstrap, and one that answers __path__ must
    not make the file count as a package of its own."""
    make_fake_app(
        {"contracts": _OWNERSHIP_CONTRACTS, "orders": "from fakeapp import shared\n"},
        extra_files={"shared.py": module_getattr + _OWNERSHIP_LISTENER},
    )
    configure(package="fakeapp")

    _runtime.ensure_bootstrapped()

    assert list(_runtime._listener_owners.values()) == ["fakeapp.orders"]


def test_listener_in_package_without_file_keeps_its_owner(make_fake_app) -> None:
    """A regular package loaded without a __file__ (a custom loader, a frozen
    package) is still a package: its listener belongs to it. Only a namespace
    package is told apart, by its loader."""
    make_fake_app(
        {
            "contracts": _OWNERSHIP_CONTRACTS,
            "orders": "del __file__\n" + _OWNERSHIP_LISTENER,
        }
    )
    configure(package="fakeapp")

    _runtime.ensure_bootstrapped()

    assert not hasattr(sys.modules["fakeapp.orders"], "__file__")
    assert list(_runtime._listener_owners.values()) == ["fakeapp.orders"]


_TALLIED_ORDERS = """
    from collections.abc import Sequence
    from dataclasses import dataclass, field
    from datetime import datetime, timezone
    from typing import Any
    from modulith import event, listener, publish

    @event
    @dataclass(frozen=True)
    class Tallied:
        tags: Sequence[str] = ()
        sizes: Sequence[int | str] = ()
        meta: dict[str, Any] = field(default_factory=dict)

    seen = []

    @listener
    async def on_tallied(evt: Tallied) -> None:
        seen.append(evt)

    async def tally() -> None:
        at = datetime(2024, 1, 1, tzinfo=timezone.utc)
        await publish(Tallied(tags=("a",), sizes=[1, "x"], meta={"at": at}))
"""

_TALLIED_BILLING = """
    from modulith import listener
    from fakeapp.orders import Tallied

    @listener
    async def on_tallied(evt: Tallied) -> None:
        pass
"""


async def test_cohosted_worker_still_sends_an_event_modulith_0_13_2_sent(
    make_fake_app, caplog: pytest.LogCaptureFixture
) -> None:
    """A worker hosting several modules keeps an event with no JSON form in
    process; one modulith 0.13.2 sent (a tuple under a Sequence, a union inside
    a Sequence, a datetime under Any) must still reach the broker, with 0.13.2's
    bytes, so a serializer change never drops another process's delivery."""
    from tests.test_cross_process import _register_fake_broker

    make_fake_app({"orders": _TALLIED_ORDERS, "billing": _TALLIED_BILLING})
    configure(package="fakeapp", topology="processes", broker="testbroker")
    _runtime.ensure_bootstrapped()
    _runtime.host_module("fakeapp.orders", "fakeapp.billing")
    fake = _register_fake_broker("testbroker")
    import fakeapp.billing  # noqa: F401
    import fakeapp.orders as orders

    with caplog.at_level(logging.WARNING, logger="modulith"):
        await orders.tally()

    assert len(orders.seen) == 1
    assert [(target, payload) for target, payload, _ in fake.published] == [
        (
            "fakeapp.orders.Tallied",
            b'{"meta":{"at":"2024-01-01T00:00:00+00:00"},"sizes":[1,"x"],"tags":["a"]}',
        )
    ]
    assert "cannot be sent" not in caplog.text


@pytest.mark.parametrize(
    "url", ["postgresql+asyncpg://u:p@127.0.0.1:1/app", "mysql+aiomysql://u:p@127.0.0.1:1/app"]
)
def test_an_unpooled_outbox_engine_on_a_server_keeps_no_connection(url: str) -> None:
    from sqlalchemy.pool import NullPool

    from modulith.runtime import _create_outbox_engine

    engine = _create_outbox_engine(url, {"pool_size": 3, "pool_pre_ping": False}, pooled=False)

    assert isinstance(engine.pool, NullPool)
