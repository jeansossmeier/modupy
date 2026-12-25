"""Smoke tests for the plugin contract and dispatch registry.

These verify the core mechanics work end-to-end:

  1. Plugins register and their hooks are invoked.
  2. The broker registry routes by URI scheme correctly.
  3. The plugin manager handles missing entry points gracefully.

Run with: pytest tests/
"""

from __future__ import annotations

import asyncio
import importlib.metadata

import pytest

from modulith import (
    BrokerRegistry,
    DuplicateBrokerError,
    UnknownBrokerError,
    create_plugin_manager,
    hookimpl,
)

# ---------------------------------------------------------------------------
# Plugin manager tests
# ---------------------------------------------------------------------------


class _RecordingPlugin:
    """Test plugin that captures hook invocations for assertion."""

    def __init__(self) -> None:
        self.brokers_called_with: list[BrokerRegistry] = []

    @hookimpl
    def modulith_register_brokers(self, registry: BrokerRegistry) -> None:
        self.brokers_called_with.append(registry)


def test_extra_plugin_is_registered_and_invoked() -> None:
    """A plugin passed via extra_plugins receives hook calls."""
    plugin = _RecordingPlugin()
    pm = create_plugin_manager(
        extra_plugins=[plugin],
        load_builtins=False,
        load_entrypoints=False,
    )

    registry = BrokerRegistry()
    pm.hook.modulith_register_brokers(registry=registry)

    assert plugin.brokers_called_with == [registry]


def test_builtin_outbox_plugin_loaded_by_default() -> None:
    """The outbox ships as a default built-in, registered under its module path.

    Built-ins are not privileged — the outbox loads through the same path as
    any plugin, so it must be present (and its publish-lifecycle hook
    discoverable) on a default manager.
    """
    pm = create_plugin_manager(load_entrypoints=False)

    assert pm.has_plugin("modulith.builtin.outbox")
    impls = pm.hook.modulith_before_event_published.get_hookimpls()
    plugins = {impl.plugin for impl in impls}
    from modulith.builtin import outbox

    assert outbox in plugins


@pytest.mark.parametrize(
    ("name", "suggestion"),
    [
        ("observability", "modulith.builtin.observability"),
        ("modulith.builtin.observabilty", "modulith.builtin.observability"),
        ("acme-metrics", None),
    ],
)
def test_disabling_a_plugin_that_does_not_exist_warns(
    name: str, suggestion: str | None, caplog: pytest.LogCaptureFixture
) -> None:
    pm = create_plugin_manager(disable=[name, "modulith.builtin.docs"])

    assert pm.has_plugin("modulith.builtin.observability")
    assert not pm.has_plugin("modulith.builtin.docs")
    (record,) = [r for r in caplog.records if r.levelname == "WARNING"]
    assert repr(name) in record.getMessage()
    if suggestion is not None:
        assert f"did you mean {suggestion!r}?" in record.getMessage()


def test_disabling_an_installed_entry_point_does_not_warn(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    installed = importlib.metadata.EntryPoint("acme-metrics", "acme.metrics", "modulith")
    monkeypatch.setattr(
        importlib.metadata, "entry_points", lambda **_: importlib.metadata.EntryPoints([installed])
    )

    create_plugin_manager(disable=["acme-metrics"])

    assert [r for r in caplog.records if r.levelname == "WARNING"] == []


def test_plugin_manager_handles_missing_entry_points() -> None:
    """Discovery succeeds even with no entry points installed."""
    # Real test environment has no "modulith" entry points registered,
    # so this exercises the empty-discovery code path.
    pm = create_plugin_manager(
        load_builtins=False,
        load_entrypoints=True,
    )
    # No assertions needed — the test is that this doesn't raise.
    assert pm is not None


# ---------------------------------------------------------------------------
# Broker registry tests
# ---------------------------------------------------------------------------


class _StubBroker:
    """Minimal Broker-conforming object for dispatch testing."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, bytes, dict | None]] = []

    async def publish(
        self,
        target: str,
        payload: bytes,
        headers: dict[str, str] | None = None,
    ) -> None:
        self.calls.append((target, payload, headers))

    async def close(self) -> None:
        pass


def test_registry_dispatches_to_correct_broker_by_scheme() -> None:
    """Each scheme routes to its own registered broker."""
    registry = BrokerRegistry()
    kafka = _StubBroker()
    sqs = _StubBroker()

    registry.register("kafka", kafka)
    registry.register("sqs", sqs)

    asyncio.run(registry.publish("kafka:orders.created", b"a"))
    asyncio.run(registry.publish("sqs:notifications-queue", b"b"))

    assert kafka.calls == [("orders.created", b"a", None)]
    assert sqs.calls == [("notifications-queue", b"b", None)]


def test_registry_rejects_duplicate_scheme_registration() -> None:
    """Two plugins registering the same scheme raises a clear error."""
    registry = BrokerRegistry()
    registry.register("kafka", _StubBroker())

    with pytest.raises(DuplicateBrokerError):
        registry.register("kafka", _StubBroker())


def test_registry_raises_on_unknown_scheme() -> None:
    """Publishing to an unregistered scheme fails with a helpful error."""
    registry = BrokerRegistry()

    with pytest.raises(UnknownBrokerError) as exc_info:
        asyncio.run(registry.publish("kafka:topic", b"x"))

    # Message should mention the scheme so users can debug typos quickly.
    assert "kafka" in str(exc_info.value)


def test_registry_rejects_target_without_destination() -> None:
    """Targets must include a destination after the scheme."""
    registry = BrokerRegistry()
    registry.register("kafka", _StubBroker())

    with pytest.raises(ValueError):
        asyncio.run(registry.publish("kafka:", b"x"))


def test_registry_destination_can_contain_colons() -> None:
    """Targets split on the FIRST colon — destinations may have more."""
    registry = BrokerRegistry()
    broker = _StubBroker()
    registry.register("amqp", broker)

    # AMQP routing keys often look like "exchange:routing.key" — the
    # first colon is the scheme separator, the rest is destination.
    asyncio.run(registry.publish("amqp:my-exchange:routing.key", b"x"))

    assert broker.calls == [("my-exchange:routing.key", b"x", None)]
