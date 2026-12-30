"""Exercise failed startup through real registrations, delivery and subscription resolution."""

import importlib
import sys
from dataclasses import dataclass
from textwrap import dedent

import pytest

from modulith import ConfigurationError, bootstrap, configure, hookimpl, listener, publish
from modulith._consumer import consumer_targets
from modulith.manifest import get_manifest
from modulith.runtime import _runtime

pytest_plugins = "pytester"


@dataclass
class Order:
    number: int = 1


async def test_retry_distinguishes_instances_using_the_same_hook_and_closure(make_fake_app):
    calls = []

    class Plugin:
        def __init__(self, name):
            self.name = name
            self.attempt = 0

        @hookimpl
        def modulith_register_brokers(self, registry):
            self.attempt += 1
            if self.name == "once" and self.attempt > 1:
                return
            attempt = self.attempt

            @listener
            async def record(event: Order):
                calls.append((self.name, attempt))

        @hookimpl
        def modulith_register_consumers(self, registry):
            if self.attempt == 1:
                raise RuntimeError("try again")

    make_fake_app({})
    _runtime._extra_plugins.extend([Plugin("always"), Plugin("once")])
    configure(package="fakeapp")
    with pytest.raises(RuntimeError, match="try again"):
        bootstrap()
    await publish(Order())
    assert calls == [("always", 2), ("once", 1)]


@pytest.mark.parametrize("discover", [True, False])
async def test_retry_only_restores_the_module_invocations_that_ran(make_fake_app, discover):
    calls = []
    seen = set()

    class Plugin:
        @hookimpl
        def modulith_after_module_load(self, module):
            name = module.name
            attempt = 2 if name in seen else 1
            seen.add(name)
            if name == "billing" and attempt == 2:
                return

            @listener
            async def record(event: Order):
                calls.append((name, attempt))

            if name == "orders" and attempt == 1:
                raise RuntimeError("try again")

    make_fake_app({"orders": "", "billing": ""})
    _runtime._extra_plugins.append(Plugin())
    configure(package="fakeapp")
    with pytest.raises(RuntimeError, match="try again"):
        bootstrap()
    configure(auto_discover=discover)
    await publish(Order())
    assert calls == ([("orders", 2), ("billing", 1)] if discover else [])


def test_retry_keeps_both_subscriptions_of_the_same_bound_method(make_fake_app):
    class Plugin:
        installed = False

        async def record(self, event: Order):
            pass

        @hookimpl
        def modulith_register_brokers(self, registry):
            for target in ["always"] if self.installed else ["once", "always"]:
                listener(broker_targets=["testbroker:" + target])(self.record)
            if not self.installed:
                self.installed = True
                raise RuntimeError("try again")

    make_fake_app({})
    _runtime._extra_plugins.append(Plugin())
    configure(
        package="fakeapp", broker="testbroker", auto_discover=False, subscription_source="listener"
    )
    with pytest.raises(RuntimeError, match="try again"):
        bootstrap()
    bootstrap()
    _runtime.host_module("fakeapp.billing")
    bus = _runtime.module_bus(_runtime.event_bus, "fakeapp.billing")
    targets = consumer_targets(bus, _runtime.config, "billing")
    assert targets == [f"{Order.__module__}.Order", "always", "once"]


@pytest.mark.parametrize("initial", [["always", "once"], ["once", "always"]])
@pytest.mark.parametrize("bound", [False, True])
async def test_early_second_failure_does_not_shift_retained_occurrences(
    make_fake_app, initial, bound
):
    calls = []

    class Recorder:
        def __init__(self, label):
            self.label = label

        async def record(self, event: Order):
            calls.append(self.label)

    def build(label):
        if bound:
            return Recorder(label).record

        async def record(event: Order):
            calls.append(label)

        return record

    class Plugin:
        attempt = 0

        @hookimpl
        def modulith_register_brokers(self, registry):
            self.attempt += 1
            for name in initial if self.attempt == 1 else ["always"]:
                listener(build((name, self.attempt)))
            if self.attempt == 2:
                raise RuntimeError("early failure")

        @hookimpl
        def modulith_after_module_load(self, module):
            if self.attempt == 1:
                raise RuntimeError("late failure")

    make_fake_app({"orders": ""})
    _runtime._extra_plugins.append(Plugin())
    configure(package="fakeapp")
    for failure in ("late failure", "early failure"):
        with pytest.raises(RuntimeError, match=failure):
            bootstrap()
    await publish(Order())
    assert calls == [("always", 3), ("once", 1)]


async def test_ambiguous_retry_preserves_the_original_callbacks_and_failure(make_fake_app):
    calls = []

    def build(label):
        async def record(event: Order):
            calls.append(label)

        return record

    class Plugin:
        attempt = 0

        @hookimpl
        def modulith_register_brokers(self, registry):
            self.attempt += 1
            for label in labels:
                listener(build(label))
            if self.attempt <= 2:
                raise RuntimeError("hook failed")

    make_fake_app({})
    _runtime._extra_plugins.append(Plugin())
    configure(package="fakeapp")
    labels = ["first", "second"]
    with pytest.raises(RuntimeError, match="hook failed"):
        bootstrap()
    labels = ["unknown"]
    with pytest.raises(RuntimeError, match="hook failed"):
        bootstrap()
    with pytest.raises(
        ConfigurationError, match=r"Ambiguous listener replay.*modulith_register_brokers"
    ):
        bootstrap()
    labels = []
    await publish(Order())
    assert calls == ["first", "second"]


_LISTENER = """
    from modulith import listener
    from common import Order, calls

    @listener
    async def record(event: Order):
        calls.append(__name__)
"""
_FAIL = """
    import common
    if not common.ready:
        raise RuntimeError("discovery failed")
"""


@pytest.fixture
def common(make_fake_app):
    make_fake_app(
        {},
        package_name="common",
        extra_files={
            "__init__.py": """
        from dataclasses import dataclass
        @dataclass
        class Order:
            number: int = 1
        calls = []
        ready = False
    """
        },
    )
    return importlib.import_module("common")


@pytest.mark.parametrize("hook", ["discovery", "brokers"])
async def test_hook_only_restores_listeners_for_its_application(make_fake_app, common, hook):
    def install(app_package):
        if app_package != "fakeapp":
            return

        @listener
        async def record(event: Order):
            common.calls.append(app_package)

    class Plugin:
        @hookimpl
        def modulith_discover_modules(self, app_package):
            if hook == "discovery":
                install(app_package)

        @hookimpl
        def modulith_register_brokers(self, registry):
            if hook == "brokers":
                assert _runtime.config is not None
                install(_runtime.config.package)

    make_fake_app({"orders": _FAIL})
    make_fake_app({"orders": ""}, package_name="second")
    _runtime._extra_plugins.append(Plugin())
    configure(package="fakeapp")
    with pytest.raises(ConfigurationError, match="discovery failed"):
        bootstrap()
    configure(package="second")
    await publish(Order())
    assert common.calls == []


@pytest.mark.parametrize("disable", [True, False])
async def test_installed_plugin_and_its_lazy_import_follow_the_active_manager(
    make_fake_app, common, tmp_path, disable
):
    make_fake_app({"orders": _FAIL})
    make_fake_app({"orders": ""}, package_name="second")
    make_fake_app({}, package_name="audit", extra_files={"__init__.py": _LISTENER})
    make_fake_app(
        {},
        package_name="addon",
        extra_files={
            "__init__.py": _LISTENER
            + """
    from modulith import hookimpl

    @hookimpl
    def modulith_register_brokers(registry):
        import audit

        @listener
        async def observe(event: Order):
            calls.append("hook")
    """
        },
    )
    dist = tmp_path / "addon-1.0.dist-info"
    dist.mkdir()
    (dist / "METADATA").write_text("Metadata-Version: 2.1\nName: addon\nVersion: 1.0\n")
    (dist / "entry_points.txt").write_text("[modulith]\naudit-plugin = addon\n")
    configure(package="fakeapp")
    with pytest.raises(ConfigurationError, match="discovery failed"):
        bootstrap()
    common.ready = True
    if disable:
        configure(disable_plugins=["audit-plugin"])
    else:
        configure(package="second")
    await publish(common.Order())
    assert _runtime.plugin_manager.has_plugin("audit-plugin") is not disable
    assert sorted(common.calls) == ([] if disable else ["addon", "audit", "hook"])


@pytest.mark.parametrize("return_to_first", [False, True])
async def test_cached_app_settings_manifests_and_shared_imports_survive_switches(
    make_fake_app, common, return_to_first
):
    make_fake_app({}, package_name="audit", extra_files={"__init__.py": _LISTENER})
    make_fake_app(
        {"orders": _FAIL, "billing": _LISTENER},
        extra_files={
            "__init__.py": """
            import second, audit
            from modulith import configure
            configure(contracts_module="first_events")
        """,
            "billing/_manifest.py": """
            from modulith import declare_module
            from . import record
            declare_module(listeners=[record])
        """,
            "billing/later.py": _LISTENER,
        },
    )
    make_fake_app(
        {"orders": _FAIL},
        package_name="second",
        extra_files={
            "__init__.py": _LISTENER
            + """
    import audit
    from modulith import configure
    configure(contracts_module="second_events")
    """
        },
    )
    configure(package="fakeapp")
    with pytest.raises(ConfigurationError, match="discovery failed"):
        bootstrap()
    importlib.import_module("fakeapp.billing.later")
    configure(package="second")
    if return_to_first:
        with pytest.raises(ConfigurationError, match="discovery failed"):
            bootstrap()
        configure(package="fakeapp")
    common.ready = True
    await publish(common.Order())
    assert (get_manifest("fakeapp.billing") is not None) is return_to_first
    assert _runtime.config is not None
    if return_to_first:
        assert sorted(common.calls) == ["audit", "fakeapp.billing", "fakeapp.billing.later"]
        assert _runtime.config.contracts_module == "first_events"
    else:
        assert sorted(common.calls) == ["audit", "second"]
        assert _runtime.config.contracts_module == "second_events"


def test_cached_settings_keep_their_place_between_parent_calls(make_fake_app, common):
    make_fake_app(
        {},
        extra_files={
            "__init__.py": """
                import common
                from modulith import configure
                configure(contracts_module="generic")
                from . import settings
                configure(strict_boundaries=False)
                if not common.ready:
                    raise RuntimeError("not ready")
            """,
            "settings.py": """
                from modulith import configure
                configure(contracts_module="specific", strict_boundaries=True)
            """,
        },
    )
    configure(package="fakeapp")
    with pytest.raises(ConfigurationError, match="not ready"):
        bootstrap()
    common.ready = True
    bootstrap()
    assert _runtime.config is not None
    assert _runtime.config.contracts_module == "specific"
    assert _runtime.config.strict_boundaries is False


@pytest.mark.parametrize("switch", [False, True])
async def test_reload_replaces_a_preimported_apps_listeners_and_defaults(
    make_fake_app, common, switch
):
    make_fake_app(
        {"orders": _FAIL},
        extra_files={
            "__init__.py": """
                from common import Order, calls, ready
                from modulith import configure, listener
                configure(contracts_module="reloaded" if ready else "initial")

                def install(version):
                    @listener
                    async def record(event: Order):
                        calls.append(version)
                install(ready)
            """
        },
    )
    make_fake_app({"orders": ""}, package_name="second")
    configure(package="fakeapp")
    original = importlib.import_module("fakeapp")
    with pytest.raises(ConfigurationError, match="discovery failed"):
        bootstrap()
    common.ready = True
    importlib.reload(original)
    if switch:
        configure(package="second")
    await publish(common.Order())
    assert common.calls == ([] if switch else [True])
    assert _runtime.config is not None
    assert _runtime.config.contracts_module == ("contracts" if switch else "reloaded")


def test_failed_parent_does_not_remove_a_cached_child_manifest(make_fake_app, common):
    make_fake_app(
        {
            "billing": _LISTENER
            + """
    from . import _manifest
    import common
    if not common.ready:
        raise ImportError("discovery failed")
    """
        },
        extra_files={
            "billing/_manifest.py": """
        from modulith import declare_module
        declare_module(publishes=["Missing"])
    """
        },
    )
    configure(package="fakeapp")
    with pytest.raises(ConfigurationError, match="discovery failed"):
        bootstrap()
    child = sys.modules["fakeapp.billing._manifest"]
    assert "fakeapp.billing" not in sys.modules
    common.ready = True
    with pytest.raises(ConfigurationError, match="Missing"):
        bootstrap()
    assert sys.modules["fakeapp.billing._manifest"] is child


def test_failed_app_can_start_again_in_the_next_fixture(pytester):
    pytester.makepyfile(common="class Order: pass\ncalls = []\nready = False")
    first = pytester.mkpydir("first")
    (first / "__init__.py").write_text(
        "from modulith import configure\nconfigure(contracts_module='events')\n"
    )
    billing = pytester.mkpydir("first/billing")
    (billing / "__init__.py").write_text(dedent(_LISTENER))
    (billing / "_manifest.py").write_text(
        "from modulith import declare_module\nfrom . import record\ndeclare_module(listeners=[record])"
    )
    orders = pytester.mkpydir("first/orders")
    (orders / "__init__.py").write_text(
        "import common\nif not common.ready: raise RuntimeError('broken')"
    )
    pytester.mkpydir("second")
    pytester.makepyfile(
        test_retry="""
        import asyncio, common, pytest
        from modulith import ConfigurationError, bootstrap, configure, publish
        from modulith.manifest import get_manifest
        from modulith.runtime import _runtime

        def test_fallback(modulith_app):
            configure(package="first")
            with pytest.raises(ConfigurationError, match="broken"):
                bootstrap()
            configure(package="second")
            bootstrap()
            assert get_manifest("first.billing") is None

        def test_original(modulith_app):
            common.ready = True
            configure(package="first")
            bootstrap()
            asyncio.run(publish(common.Order()))
            assert common.calls == ["first.billing"]
            assert get_manifest("first.billing") is not None
            assert _runtime.config.contracts_module == "events"
    """
    )
    pytester.runpytest_subprocess("-p", "no:cacheprovider").assert_outcomes(passed=2)
