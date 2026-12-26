"""Tests for the built-in documentation generator.

Diagrams and canvases show the events, imports and public API found in the
code, plus what the manifests declare (publishes/consumes, declared
dependencies, owned tables).
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from pathlib import Path

import pytest

from modulith import ModuleInfo
from modulith.builtin import docs
from modulith.config import ConfigurationError


def _module(name: str) -> ModuleInfo:
    return ModuleInfo(name=name, package=f"fakeapp.{name}")


def _declare(package: str, **kw) -> None:
    from modulith import manifest as manifest_module

    manifest_module._manifests[package] = manifest_module.Manifest(package=package, **kw)


def _defines_event(name: str) -> str:
    return f"""
        from dataclasses import dataclass
        from modulith import event

        @event
        @dataclass(frozen=True)
        class {name}:
            order_id: str
    """


# ---------------------------------------------------------------------------
# Architecture diagram
# ---------------------------------------------------------------------------


def test_architecture_diagram(make_fake_app) -> None:
    from modulith import manifest as manifest_module

    manifest_module._reset_for_testing()
    make_fake_app({"orders": "", "inventory": ""})
    _declare("fakeapp.orders", publishes=("OrderCreated",))
    _declare("fakeapp.inventory", consumes=("OrderCreated",))
    try:
        mmd = docs._render_architecture_diagram([_module("orders"), _module("inventory")])
    finally:
        manifest_module._reset_for_testing()

    assert mmd.startswith("graph TD")
    assert "orders[Orders Module]" in mmd
    assert "inventory[Inventory Module]" in mmd
    # Publisher -> consumer edge labelled with the event.
    assert "orders -->|publishes OrderCreated| inventory" in mmd


def test_architecture_diagram_import_fallback_without_manifests(make_fake_app) -> None:
    from modulith import manifest as manifest_module

    manifest_module._reset_for_testing()
    make_fake_app(
        {
            "orders": "from fakeapp.payments import charge",
            "payments": "",
        }
    )
    mmd = docs._render_architecture_diagram([_module("orders"), _module("payments")])
    # No manifests → fall back to import edges.
    assert "orders --> payments" in mmd


# ---------------------------------------------------------------------------
# Module canvas
# ---------------------------------------------------------------------------


def test_module_canvas(make_fake_app) -> None:
    from modulith import manifest as manifest_module

    manifest_module._reset_for_testing()
    make_fake_app(
        {
            "orders": """
                from dataclasses import dataclass
                from modulith import event

                @event
                @dataclass(frozen=True)
                class OrderCreated:
                    order_id: str

                def create_order(customer_id: str) -> str:
                    return customer_id

                def _private_helper() -> None:
                    pass
            """,
        },
        extra_files={"orders/_internal.py": "secret = 1\n"},
    )
    _declare(
        "fakeapp.orders",
        publishes=("OrderCreated",),
        consumes=("PaymentReceived",),
        declared_dependencies=("payments",),
        owns_tables=("orders", "order_items"),
    )
    try:
        canvas = docs._render_module_canvas(_module("orders"))
    finally:
        manifest_module._reset_for_testing()

    assert "# Orders Module" in canvas
    assert "`fakeapp.orders`" in canvas
    assert "## Public API" in canvas
    assert "create_order" in canvas
    assert "_private_helper" not in canvas  # private functions excluded
    assert "## Events Published" in canvas and "OrderCreated" in canvas
    assert "## Events Consumed" in canvas and "PaymentReceived" in canvas
    assert "## Dependencies" in canvas and "payments" in canvas
    assert "## Owned Tables" in canvas and "order_items" in canvas
    assert "## Internal Files" in canvas and "_internal.py" in canvas


def test_module_canvas_without_manifest(make_fake_app) -> None:
    from modulith import manifest as manifest_module

    manifest_module._reset_for_testing()
    make_fake_app({"solo": "def go() -> None: ...\n"})
    canvas = docs._render_module_canvas(_module("solo"))
    # Still renders a header + public API from introspection.
    assert "# Solo Module" in canvas
    assert "go" in canvas


def test_module_canvas_introspects_events_without_manifest(make_fake_app) -> None:
    # No _manifest.py: events sections must come from @event/@listener
    # introspection (the documented fallback), not be silently empty.
    from modulith import manifest as manifest_module

    manifest_module._reset_for_testing()
    make_fake_app(
        {
            "orders": """
                from dataclasses import dataclass
                from modulith import event, listener

                @event
                @dataclass(frozen=True)
                class OrderCreated:
                    order_id: str

                @listener
                async def on_payment(evt: PaymentReceived) -> None:
                    pass
            """,
        }
    )
    canvas = docs._render_module_canvas(_module("orders"))

    assert "## Events Published" in canvas and "OrderCreated" in canvas
    assert "## Events Consumed" in canvas and "PaymentReceived" in canvas
    # Dependencies/Owned Tables remain manifest-only (no introspection signal).
    assert "## Owned Tables" not in canvas


def test_contracts_canvas_without_manifest_lists_events_as_defined(make_fake_app) -> None:
    # The contracts module only defines the shared event types; the modules
    # that publish them live elsewhere, so introspection must not report every
    # event class it holds as published by it.
    from modulith import manifest as manifest_module

    manifest_module._reset_for_testing()
    make_fake_app({"contracts": _defines_event("OrderPlaced")})
    canvas = docs._render_module_canvas(_module("contracts"))

    assert "## Events Defined\n- `OrderPlaced`\n" in canvas
    assert "## Events Published" not in canvas


def test_contracts_canvas_with_manifest_keeps_the_declared_events_published(make_fake_app) -> None:
    # A manifest is the module's own declaration of what it publishes, so only
    # the introspection fallback is relabelled.
    from modulith import manifest as manifest_module

    manifest_module._reset_for_testing()
    make_fake_app({"contracts": _defines_event("OrderPlaced")})
    _declare("fakeapp.contracts", publishes=("OrderPlaced",))
    try:
        canvas = docs._render_module_canvas(_module("contracts"))
    finally:
        manifest_module._reset_for_testing()

    assert "## Events Published\n- `OrderPlaced`\n" in canvas
    assert "## Events Defined" not in canvas


def test_docs_command_lists_the_configured_contracts_module_events_as_defined(
    make_fake_app, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The name that decides is the configured one, read through the CLI's
    bootstrap: with ``contracts_module = "shared"``, ``shared`` defines its
    events and a module that is merely called ``contracts`` publishes its own."""
    from typer.testing import CliRunner

    from modulith.cli import app

    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_CONTRACTS_MODULE", "shared")
    make_fake_app(
        {
            "shared": _defines_event("OrderPlaced"),
            "contracts": _defines_event("LegacyEvent"),
            "orders": "",
        }
    )
    out = tmp_path / "generated-docs"

    result = CliRunner().invoke(app, ["docs", "--output-dir", str(out)])

    assert result.exit_code == 0, result.output
    shared = (out / "modules" / "shared.md").read_text(encoding="utf-8")
    assert "## Events Defined\n- `OrderPlaced`\n" in shared
    assert "## Events Published" not in shared
    contracts = (out / "modules" / "contracts.md").read_text(encoding="utf-8")
    assert "## Events Published\n- `LegacyEvent`\n" in contracts
    assert "## Events Defined" not in contracts


def test_event_edges_skip_manifests_outside_render_set(make_fake_app) -> None:
    # A manifest for a package not in the modules list (stale/out-of-scope
    # registry entry) must not produce an edge to an undeclared ghost node.
    from modulith import manifest as manifest_module

    manifest_module._reset_for_testing()
    make_fake_app({"orders": "", "inventory": ""})
    _declare("fakeapp.orders", publishes=("OrderCreated",))
    _declare("fakeapp.inventory", consumes=("OrderCreated",))
    # A stray manifest for a package NOT passed to the renderer.
    _declare("fakeapp.ghost", consumes=("OrderCreated",))
    try:
        mmd = docs._render_architecture_diagram([_module("orders"), _module("inventory")])
    finally:
        manifest_module._reset_for_testing()

    assert "orders -->|publishes OrderCreated| inventory" in mmd
    assert "ghost" not in mmd  # no edge/node for the out-of-scope manifest


# ---------------------------------------------------------------------------
# Event flow diagram
# ---------------------------------------------------------------------------


def test_event_flow(make_fake_app) -> None:
    from modulith import manifest as manifest_module

    manifest_module._reset_for_testing()
    make_fake_app({"orders": "", "inventory": ""})
    _declare("fakeapp.orders", publishes=("OrderCreated",))
    _declare("fakeapp.inventory", consumes=("OrderCreated",))
    try:
        mmd = docs._render_event_flow_diagram([_module("orders"), _module("inventory")])
    finally:
        manifest_module._reset_for_testing()

    assert mmd.startswith("sequenceDiagram")
    assert "participant orders" in mmd
    assert "orders->>inventory: OrderCreated" in mmd


_QUICKSTART_SHAPED_APP = {
    "contracts": _defines_event("OrderCreated") + _defines_event("PaymentReceived"),
    "orders": """
        from modulith import listener, publish
        from fakeapp.contracts import OrderCreated, PaymentReceived

        async def create_order(order_id: str) -> None:
            await publish(OrderCreated(order_id=order_id))

        @listener
        async def on_payment(event: PaymentReceived) -> None: ...
    """,
    "payments": """
        from modulith import listener
        from modulith.sync import publish_sync
        from fakeapp import contracts

        @listener
        def charge(event: contracts.OrderCreated) -> None:
            publish_sync(contracts.PaymentReceived(order_id=event.order_id))
    """,
    "inventory": """
        from modulith import listener
        from fakeapp.contracts import OrderCreated

        @listener
        async def reserve(event: OrderCreated, broker=None) -> None:
            broker.publish(StockRecord(event.order_id))  # not modulith's publish
    """,
}


def test_event_flow_and_canvas_without_manifests_read_publish_calls(make_fake_app) -> None:
    """Without manifests, the events a module passes to ``publish``/``publish_sync``
    are what it publishes: the canvas lists them and the event flow draws them
    against the listeners, while the contracts module that only defines the
    events publishes none."""
    from modulith import manifest as manifest_module

    manifest_module._reset_for_testing()
    make_fake_app(_QUICKSTART_SHAPED_APP)
    modules = [_module(name) for name in ("contracts", "inventory", "orders", "payments")]

    flow = docs._render_event_flow_diagram(modules)
    edges = [line.strip() for line in flow.splitlines() if "->>" in line]
    canvas = docs._render_module_canvas(_module("orders"))
    inventory_canvas = docs._render_module_canvas(_module("inventory"))

    assert edges == [
        "orders->>inventory: OrderCreated",
        "orders->>payments: OrderCreated",
        "payments->>orders: PaymentReceived",
    ]
    assert "## Events Published\n- `OrderCreated`\n" in canvas
    assert "StockRecord" not in inventory_canvas
    architecture = docs._render_architecture_diagram(modules)
    assert "orders -->|publishes OrderCreated| inventory" in architecture
    # Every module may import the contracts, so an arrow to them says nothing.
    assert "--> contracts" not in architecture


def test_introspection_lists_only_event_classes_built_in_publish_calls(make_fake_app) -> None:
    """A call inside ``publish(...)`` names an event only when it builds an
    ``@event`` class of the module or of the contracts module: a classmethod
    constructor names its class; a factory or wrapper function names nothing."""
    make_fake_app(
        {
            "contracts": _defines_event("OrderShipped")
            + """
        @event
        @dataclass(frozen=True)
        class OrderCreated:
            order_id: str

            @classmethod
            def from_order(cls, order: dict) -> "OrderCreated":
                return cls(order["id"])
    """,
            "orders": """
                from modulith import publish
                from fakeapp import contracts
                from fakeapp.contracts import OrderCreated, OrderShipped

                def make_shipped(order_id):
                    return OrderShipped(order_id)

                def build(evt):
                    return evt

                async def place(order):
                    await publish(OrderCreated.from_order(order))
                    await publish(contracts.OrderCreated.from_order(order))
                    await publish(make_shipped(order["id"]))
                    await publish(build(OrderShipped(order["id"])))
            """,
        }
    )

    published, _ = docs._introspect_events(_module("orders"))

    assert published == ["OrderCreated", "OrderShipped"]


def test_introspection_follows_a_published_name_and_an_attribute_call(make_fake_app) -> None:
    """The usual ways to write a publish besides ``publish(X(...))``. A function
    that builds an event counts too: what it returns is there to be published."""
    make_fake_app(
        {
            "contracts": "".join(
                _defines_event(name)
                for name in ("Placed", "Rejected", "Shipped", "Billed", "Built", "Kept")
            ),
            "orders": """
                import modulith
                from modulith import publish
                from fakeapp.contracts import Billed, Built, Kept, Placed, Rejected, Shipped

                async def place(ok):
                    event = Placed("1")
                    if not ok:
                        event = Rejected("1")
                    await publish(event)

                async def ship():
                    shipped: Shipped = Shipped("1")
                    await modulith.publish(shipped)

                def bill():
                    modulith.publish_sync(event=Billed("1"))

                async def build(event):
                    built = Built("1")
                    await publish(event)
                    return built

                def keep():
                    event = Kept("1")
                    return event
            """,
        }
    )

    published, _ = docs._introspect_events(_module("orders"))

    assert published == ["Billed", "Built", "Kept", "Placed", "Rejected", "Shipped"]


def test_event_flow_reads_the_events_of_a_single_file_contracts_module(make_fake_app) -> None:
    """A contracts module may be one file, ``contracts.py``, as well as a
    package: the events built from its classes count either way."""
    from modulith import manifest as manifest_module

    manifest_module._reset_for_testing()
    make_fake_app(
        {
            "orders": """
                from modulith import publish
                from fakeapp.contracts import OrderCreated

                async def place(order_id):
                    await publish(OrderCreated(order_id))
            """,
            "shipping": """
                from modulith import listener
                from fakeapp.contracts import OrderCreated

                @listener
                async def on_created(event: OrderCreated) -> None: ...
            """,
        },
        extra_files={"contracts.py": _defines_event("OrderCreated")},
    )

    flow = docs._render_event_flow_diagram([_module("orders"), _module("shipping")])

    assert docs._introspect_events(_module("orders")) == (["OrderCreated"], [])
    assert "orders->>shipping: OrderCreated" in flow


def test_introspection_reads_aliased_events_and_the_event_keyword(make_fake_app) -> None:
    """An event class imported under another name is listed under its own name,
    and ``publish(event=...)``/``publish_sync(event=...)`` count like the
    positional form. An alias applies only in the file that imports it."""
    make_fake_app(
        {
            "contracts": _defines_event("OrderPaid")
            + _defines_event("OrderShipped")
            + _defines_event("OrderClosed"),
            "orders": """
                from modulith import publish
                from modulith.sync import publish_sync
                from fakeapp.contracts import OrderPaid as OP, OrderShipped, OrderClosed

                async def place(order_id):
                    await publish(OP(order_id))
                    await publish(event=OrderShipped(order_id))
                    publish_sync(event=OP.from_id(order_id), timeout=1)

                def close(order_id):
                    publish_sync(timeout=1, event=OrderClosed(order_id))
            """,
        },
        extra_files={
            "orders/other.py": """
                from modulith import publish

                def OP(order_id):
                    return order_id

                async def nudge(order_id):
                    await publish(OP(order_id))
            """,
        },
    )

    published, _ = docs._introspect_events(_module("orders"))

    assert published == ["OrderClosed", "OrderPaid", "OrderShipped"]


def test_introspection_reads_a_listener_of_an_aliased_event_under_its_own_name(
    make_fake_app,
) -> None:
    """A listener annotated with an event class imported under another name
    consumes that class, also when the import comes after the listener."""
    make_fake_app(
        {
            "contracts": _defines_event("OrderPaid") + _defines_event("OrderShipped"),
            "shipping": """
                from modulith import listener

                @listener
                async def on_paid(event: OP) -> None: ...

                @listener
                async def on_shipped(event: Shipped) -> None: ...

                from fakeapp.contracts import OrderPaid as OP, OrderShipped as Shipped
            """,
        },
    )

    _, consumed = docs._introspect_events(_module("shipping"))

    assert consumed == ["OrderPaid", "OrderShipped"]


def test_introspection_reads_a_quoted_alias_of_an_event_under_its_own_name(
    make_fake_app,
) -> None:
    """A forward-reference string of an ``as`` name is read through the import too."""
    make_fake_app(
        {
            "contracts": _defines_event("OrderPaid") + _defines_event("OrderShipped"),
            "shipping": """
                from modulith import listener
                from fakeapp import contracts
                from fakeapp.contracts import OrderPaid as OP

                @listener
                async def on_paid(event: "OP") -> None: ...

                @listener
                async def on_shipped(event: "contracts.OrderShipped") -> None: ...
            """,
        },
    )

    _, consumed = docs._introspect_events(_module("shipping"))

    assert consumed == ["OrderPaid", "OrderShipped"]


def test_render_parses_an_unparseable_contracts_file_once(
    make_fake_app, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """Every module's introspection reads the contracts module; one render
    parses each of its files once, so a broken one is reported once."""
    from modulith import manifest as manifest_module

    manifest_module._reset_for_testing()
    make_fake_app(
        {"contracts": _defines_event("Ping"), "m1": "", "m2": "", "m3": ""},
        extra_files={"contracts/broken.py": "def oops(:\n"},
    )
    modules = [_module(name) for name in ("contracts", "m1", "m2", "m3")]

    with caplog.at_level(logging.WARNING, logger="modulith.docs"):
        docs.modulith_render_documentation(modules, str(tmp_path / "out"))

    assert sum("broken.py" in r.getMessage() for r in caplog.records) == 1


def test_event_flow_ignores_publish_calls_in_a_modules_tests(make_fake_app) -> None:
    """A test inside a module that publishes an event to drive another module's
    listener does not make that module the event's publisher."""
    from modulith import manifest as manifest_module

    manifest_module._reset_for_testing()
    make_fake_app(
        {
            "contracts": _defines_event("PaymentFailed"),
            "billing": "",
            "shipping": """
                from modulith import listener
                from fakeapp.contracts import PaymentFailed

                @listener
                async def on_failed(event: PaymentFailed) -> None: ...
            """,
        },
        extra_files={
            "billing/tests/__init__.py": "",
            "billing/tests/test_billing.py": """
                from modulith.sync import publish_sync
                from fakeapp.contracts import PaymentFailed

                def test_shipping_reacts():
                    publish_sync(PaymentFailed("1"))
            """,
            "billing/payments/__init__.py": "",
            "billing/payments/tests/test_payments.py": """
                from modulith.sync import publish_sync
                from fakeapp.contracts import PaymentFailed

                def test_shipping_reacts_to_a_payment():
                    publish_sync(PaymentFailed("2"))
            """,
        },
    )
    modules = [_module(name) for name in ("billing", "contracts", "shipping")]

    flow = docs._render_event_flow_diagram(modules)

    assert "->>" not in flow
    assert docs._introspect_events(_module("billing")) == ([], [])


def test_event_flow_reads_module_subpackages_named_like_build_output(make_fake_app) -> None:
    """``build``, ``dist`` and ``venv`` are ordinary subpackage names inside a
    module, so the events there count; a virtualenv inside it, known by its
    ``pyvenv.cfg``, holds no module source."""
    from modulith import manifest as manifest_module

    manifest_module._reset_for_testing()
    make_fake_app(
        {
            "ci": "",
            "notify": """
                from modulith import listener
                from fakeapp.ci.build import BuildFinished

                @listener
                async def on_build(event: BuildFinished) -> None: ...
            """,
        },
        extra_files={
            "ci/build/__init__.py": _defines_event("BuildFinished"),
            "ci/dist/__init__.py": _defines_event("Released"),
            "ci/venv/__init__.py": _defines_event("EnvReady"),
            "ci/localenv/pyvenv.cfg": "home = /usr/bin\n",
            "ci/localenv/lib/python3.13/site-packages/vendored.py": _defines_event("Vendored"),
        },
    )

    flow = docs._render_event_flow_diagram([_module("ci"), _module("notify")])

    assert docs._introspect_events(_module("ci")) == (["BuildFinished", "EnvReady", "Released"], [])
    assert "ci->>notify: BuildFinished" in flow


def test_event_flow_joins_a_manifest_publisher_to_a_listener_without_one(make_fake_app) -> None:
    from modulith import manifest as manifest_module

    manifest_module._reset_for_testing()
    make_fake_app({"orders": "", "inventory": _QUICKSTART_SHAPED_APP["inventory"]})
    _declare("fakeapp.orders", publishes=("OrderCreated",))
    try:
        flow = docs._render_event_flow_diagram([_module("orders"), _module("inventory")])
    finally:
        manifest_module._reset_for_testing()

    assert "orders->>inventory: OrderCreated" in flow


# ---------------------------------------------------------------------------
# Full render + registration
# ---------------------------------------------------------------------------


def test_render_documentation_produces_files(make_fake_app, tmp_path: Path) -> None:
    from modulith import manifest as manifest_module

    manifest_module._reset_for_testing()
    make_fake_app({"orders": "", "inventory": ""})
    out = tmp_path / "docs"
    try:
        produced = docs.modulith_render_documentation(
            [_module("orders"), _module("inventory")], str(out)
        )
    finally:
        manifest_module._reset_for_testing()

    assert "architecture.mmd" in produced
    assert "events.mmd" in produced
    assert "modules/orders.md" in produced
    assert (out / "architecture.mmd").exists()
    assert (out / "modules" / "orders.md").exists()


# ---------------------------------------------------------------------------
# Cross-platform encoding
# ---------------------------------------------------------------------------


def test_render_documentation_writes_utf8_explicitly(
    make_fake_app, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Every generated artifact must be written with an explicit ``utf-8``
    encoding, not the platform-default fallback (``locale.getpreferredencoding()``
    — cp1252 on Windows), which would raise ``UnicodeEncodeError`` or mangle
    non-ASCII content."""
    from modulith import manifest as manifest_module

    manifest_module._reset_for_testing()
    make_fake_app({"orders": ""})
    out = tmp_path / "docs"

    recorded_encodings: list[str | None] = []
    original_write_text = Path.write_text

    def _recording_write_text(self: Path, data: str, *args: object, **kwargs: object) -> int:
        recorded_encodings.append(kwargs.get("encoding"))  # type: ignore[arg-type]
        return original_write_text(self, data, *args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(Path, "write_text", _recording_write_text)
    try:
        docs.modulith_render_documentation([_module("orders")], str(out))
    finally:
        manifest_module._reset_for_testing()

    assert recorded_encodings, "expected write_text to be called"
    assert all(enc == "utf-8" for enc in recorded_encodings), recorded_encodings


def test_docs_registered_as_builtin() -> None:
    from modulith import create_plugin_manager

    pm = create_plugin_manager(load_entrypoints=False)
    assert pm.has_plugin("modulith.builtin.docs")


# ---------------------------------------------------------------------------
# `modulith docs`: what the code connects, with or without manifests
# ---------------------------------------------------------------------------

SHOP = {
    "contracts": _defines_event("Placed") + _defines_event("Reserved"),
    "orders": """
        from modulith import listener, publish_sync
        from fakeapp.contracts import Placed, Reserved

        def place(): publish_sync(Placed("1"))

        @listener
        def on_reserved(event: Reserved): ...
    """,
    "stock": """
        from modulith import listener, publish_sync
        from fakeapp.contracts import Placed, Reserved

        @listener
        def reserve(event: Placed): publish_sync(Reserved("1"))
    """,
    "reports": "from fakeapp.contracts import Placed\nfrom fakeapp.orders import place\n",
}


@pytest.fixture
def run_docs(make_fake_app, monkeypatch: pytest.MonkeyPatch, tmp_path: Path):
    """Run ``modulith docs`` on an application of *modules* plus *files*."""
    from typer.testing import CliRunner

    from modulith.cli import app
    from modulith.runtime import _runtime

    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")

    def run(modules: dict[str, str], files: dict[str, str] | None = None):
        _runtime._reset_for_testing()
        make_fake_app(modules, extra_files=files)
        result = CliRunner().invoke(app, ["docs", "--output-dir", "out"])
        assert result.exit_code == 0, result.output
        return result

    return run


def _generated(name: str) -> list[str]:
    return [line.strip() for line in Path("out", name).read_text(encoding="utf-8").splitlines()]


def test_docs_draw_events_and_imports_without_any_manifest(run_docs) -> None:
    run_docs(SHOP)

    architecture = _generated("architecture.mmd")
    assert "orders -->|publishes Placed| stock" in architecture
    assert "stock -->|publishes Reserved| orders" in architecture
    assert "reports --> orders" in architecture
    assert "reports --> contracts" not in architecture
    assert _generated("events.mmd")[-2:] == ["orders->>stock: Placed", "stock->>orders: Reserved"]
    canvas = _generated("modules/stock.md")
    assert canvas[canvas.index("## Events Published") + 1] == "- `Reserved`"
    assert canvas[canvas.index("## Events Consumed") + 1] == "- `Placed`"


def test_docs_draw_the_same_when_only_some_modules_have_a_manifest(run_docs) -> None:
    declared = "from modulith import declare_module\n\ndeclare_module(publishes=['Placed'])\n"

    run_docs(SHOP, {"orders/_manifest.py": declared})

    architecture = _generated("architecture.mmd")
    assert "orders -->|publishes Placed| stock" in architecture
    assert "stock -->|publishes Reserved| orders" in architecture
    assert "reports --> orders" in architecture


def test_the_sequence_diagram_puts_a_cause_before_its_effect(run_docs) -> None:
    """``Archived`` comes first by name and last in time."""
    modules = SHOP | {
        "contracts": SHOP["contracts"] + _defines_event("Archived"),
        "archive": """
            from modulith import listener, publish_sync
            from fakeapp.contracts import Archived, Reserved

            @listener
            def file(event: Reserved): publish_sync(Archived("1"))
        """,
        "reports": """
            from modulith import listener
            from fakeapp.contracts import Archived

            @listener
            def count(event: Archived): ...
        """,
    }

    run_docs(modules)

    messages = [line.partition(": ")[2] for line in _generated("events.mmd") if "->>" in line]
    assert messages == ["Placed", "Reserved", "Reserved", "Archived"]


def test_docs_leave_out_test_suites_and_listeners_that_never_run(run_docs) -> None:
    listener = """
        from modulith import listener, publish_sync
        from fakeapp.contracts import Placed

        @listener
        def on_placed(event: Placed): ...

        def again(): publish_sync(Placed("1"))
    """

    run_docs(SHOP, {"reports/tests/test_reports.py": listener, "reports/dead.py": listener})

    text = "\n".join(_generated("architecture.mmd"))
    assert "|publishes Placed| reports" not in text
    assert "## Events Consumed" not in _generated("modules/reports.md")


def test_canvas_lists_what_the_module_exports(run_docs) -> None:
    """A literal ``__all__`` counts, then definitions and re-exports; listeners never do."""
    service = "def create(): ...\ndef read(): ...\n"
    modules = {
        "orders": "from fakeapp.orders.service import create as create, read\n"
        "LIMIT = 5\n__all__ = ['create', 'read', 'LIMIT']\n",
        "stock": "from modulith import listener\n"
        "from fakeapp.stock.service import read as read\n\nclass Shelf: ...\n\n"
        "@listener\ndef on_event(event: Shelf): ...\n",
    }

    run_docs(modules, {"orders/service.py": service, "stock/service.py": service})

    orders, stock = _generated("modules/orders.md"), _generated("modules/stock.md")
    start = orders.index("## Public API") + 1
    assert orders[start : start + 4] == ["- `create`", "- `read`", "- `LIMIT`", ""]
    assert not any("No manifest declared" in line for line in orders)
    start = stock.index("## Public API") + 1
    assert stock[start : start + 3] == ["- `read`", "- `Shelf`", ""]


# ---------------------------------------------------------------------------
# Pages of modules that are gone
# ---------------------------------------------------------------------------


def _rename_module(old: str, new: str) -> None:
    Path("fakeapp", old).rename(Path("fakeapp", new))


def test_the_page_of_a_removed_module_is_deleted(run_docs) -> None:
    run_docs({"orders": "", "inventory": "x = 1\n"})
    _rename_module("inventory", "stock")

    result = run_docs({})

    assert sorted(path.name for path in Path("out/modules").iterdir()) == ["orders.md", "stock.md"]
    assert "removed modules/inventory.md: its module is gone\n" in result.stdout


@pytest.mark.parametrize("change", ["edited", "unsigned", "handwritten"])
def test_a_page_docs_did_not_write_as_it_is_stays_and_is_named(run_docs, change: str) -> None:
    run_docs({"orders": "", "inventory": ""})
    page = Path("out/modules/inventory.md")
    text = page.read_text(encoding="utf-8")
    page.write_text(
        {
            "edited": text.replace("# Inventory Module", "# Inventory\n\nAsk Ana first."),
            "unsigned": text.partition("<!--")[0],
            "handwritten": "# Our inventory\n",
        }[change],
        encoding="utf-8",
    )
    kept = page.read_bytes()
    _rename_module("inventory", "stock")

    result = run_docs({})

    assert page.read_bytes() == kept
    assert "left in place, not generated by this run: modules/inventory.md" in result.stderr
    assert "removed" not in result.stdout


@pytest.mark.parametrize("name", ["inventory-notes.md", "Inventory.md"])
def test_a_copy_of_a_page_under_another_name_is_never_deleted(run_docs, name: str) -> None:
    run_docs({"orders": "", "inventory": ""})
    page = Path("out/modules/inventory.md")
    text = page.read_text(encoding="utf-8")
    page.unlink()
    copy = page.with_name(name)
    copy.write_text(text, encoding="utf-8")
    _rename_module("inventory", "stock")

    result = run_docs({})

    assert copy.read_text(encoding="utf-8") == text
    assert f"left in place, not generated by this run: modules/{name}" in result.stderr
    assert "removed" not in result.stdout


def test_the_pages_of_another_application_in_the_same_directory_stay(run_docs) -> None:
    run_docs({"orders": ""})
    billing = ModuleInfo(name="billing", package="otherapp.billing")
    Path("out/modules/billing.md").write_text(docs._generated_page(billing, []), encoding="utf-8")

    result = run_docs({})

    assert Path("out/modules/billing.md").exists()
    assert "billing" not in result.output


# ---------------------------------------------------------------------------
# Introspection resilience to unparseable files
# ---------------------------------------------------------------------------


def test_introspection_skips_unparseable_file_and_keeps_good_events(make_fake_app) -> None:
    """A file that fails to parse (SyntaxError) is skipped without
    aborting event introspection of the module's other, valid files."""
    make_fake_app(
        {
            "orders": """
                from dataclasses import dataclass
                from modulith import event

                @event
                @dataclass(frozen=True)
                class OrderCreated:
                    order_id: str
            """,
        },
        extra_files={"orders/broken.py": "def broken(:\n    pass\n"},
    )

    published, consumed = docs._introspect_events(_module("orders"))

    assert published == ["OrderCreated"]
    assert consumed == []


def test_public_api_returns_empty_for_unparseable_init(make_fake_app) -> None:
    """An unparseable ``__init__.py`` degrades to an empty public
    API list instead of raising out of the docs generator."""
    make_fake_app({"badinit": "def broken(:\n    pass\n"})

    assert docs._public_api(_module("badinit")) == []


# ---------------------------------------------------------------------------
# Sources the interpreter accepts but a UTF-8 text read rejects: a UTF-8 BOM
# and a PEP 263 coding line. Each body below carries a non-ASCII character so
# the latin-1 variant is not valid UTF-8.
# ---------------------------------------------------------------------------


def _utf8_bom(body: str) -> bytes:
    return b"\xef\xbb\xbf" + body.encode("utf-8")


def _latin1_coding_line(body: str) -> bytes:
    return b"# -*- coding: latin-1 -*-\n" + body.encode("latin-1")


_interpreter_sources = pytest.mark.parametrize(
    "encode", [_utf8_bom, _latin1_coding_line], ids=["utf8-bom", "latin1-coding-line"]
)


@_interpreter_sources
def test_introspection_reads_events_from_a_bom_or_pep263_module(
    encode: Callable[[str], bytes], make_fake_app, tmp_path: Path
) -> None:
    make_fake_app({"orders": ""})
    (tmp_path / "fakeapp" / "orders" / "legacy.py").write_bytes(
        encode(
            "from dataclasses import dataclass\n"
            "from modulith import event, listener\n\n"
            'LABEL = "café"\n\n\n'
            "@event\n"
            "@dataclass(frozen=True)\n"
            "class OrderCreated:\n"
            "    order_id: str\n\n\n"
            "@listener\n"
            "def on_paid(evt: PaymentReceived) -> None: ...\n"
        )
    )

    published, consumed = docs._introspect_events(_module("orders"))

    assert published == ["OrderCreated"]
    assert consumed == ["PaymentReceived"]


@_interpreter_sources
def test_public_api_is_read_from_a_bom_or_pep263_init(
    encode: Callable[[str], bytes], make_fake_app, tmp_path: Path
) -> None:
    make_fake_app({"orders": ""})
    (tmp_path / "fakeapp" / "orders" / "__init__.py").write_bytes(
        encode('LABEL = "café"\n\n\ndef place_order() -> None: ...\n\n\nclass Order: ...\n')
    )

    assert docs._public_api(_module("orders")) == ["place_order", "Order"]


def test_introspection_still_skips_an_undecodable_file_and_logs_it(
    make_fake_app, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    make_fake_app(
        {
            "orders": """
                from dataclasses import dataclass
                from modulith import event

                @event
                @dataclass(frozen=True)
                class OrderCreated:
                    order_id: str
            """,
        }
    )
    (tmp_path / "fakeapp" / "orders" / "broken.py").write_bytes(b"NAME = 'caf\xe9'\n")

    with caplog.at_level(logging.WARNING, logger="modulith.docs"):
        published, consumed = docs._introspect_events(_module("orders"))

    assert published == ["OrderCreated"]
    assert consumed == []
    assert "broken.py" in caplog.text
    assert _names_byte_e9(caplog.text)


def test_public_api_still_returns_empty_for_an_undecodable_init(
    make_fake_app, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    make_fake_app({"orders": ""})
    (tmp_path / "fakeapp" / "orders" / "__init__.py").write_bytes(
        b"NAME = 'caf\xe9'\n\n\ndef place_order() -> None: ...\n"
    )

    with caplog.at_level(logging.WARNING, logger="modulith.docs"):
        assert docs._public_api(_module("orders")) == []

    assert "__init__.py" in caplog.text
    assert _names_byte_e9(caplog.text)


def _names_byte_e9(text: str) -> bool:
    # CPython before 3.14 says "can't decode byte 0xe9"; 3.14 says
    # "Non-UTF-8 code starting with '\xe9'".
    return "0xe9" in text or "\\xe9" in text


# ---------------------------------------------------------------------------
# docs.py hardening: name validation, sanitization, loud skips
# ---------------------------------------------------------------------------


def test_architecture_diagram_escapes_reserved_mermaid_node_ids(make_fake_app) -> None:
    """A module named after a Mermaid reserved word ('end') must not
    be emitted as a bare node id — that produces an unparseable diagram,
    contradicting the 'renders natively on GitHub/GitLab' claim. The sanitized
    id carries the display label with the real name; edges use the same id."""
    from modulith import manifest as manifest_module

    manifest_module._reset_for_testing()
    make_fake_app({"end": "", "orders": ""})
    _declare("fakeapp.orders", publishes=("OrderCreated",))
    _declare("fakeapp.end", consumes=("OrderCreated",))
    try:
        mmd = docs._render_architecture_diagram([_module("end"), _module("orders")])
    finally:
        manifest_module._reset_for_testing()

    lines = mmd.splitlines()
    assert "  end[End Module]" not in lines  # bare reserved id is a parse error
    assert "  m_end[End Module]" in lines  # sanitized id, real display label
    assert "  orders -->|publishes OrderCreated| m_end" in lines  # edges match ids
    assert "  orders[Orders Module]" in lines  # non-reserved names untouched


def test_event_flow_escapes_reserved_mermaid_participants(make_fake_app) -> None:
    """Sequence-diagram participants named after Mermaid reserved
    words ('end' terminates blocks in sequenceDiagram too) get a sanitized id
    with the real name as the display alias."""
    from modulith import manifest as manifest_module

    manifest_module._reset_for_testing()
    make_fake_app({"end": "", "orders": ""})
    _declare("fakeapp.orders", publishes=("OrderCreated",))
    _declare("fakeapp.end", consumes=("OrderCreated",))
    try:
        mmd = docs._render_event_flow_diagram([_module("end"), _module("orders")])
    finally:
        manifest_module._reset_for_testing()

    lines = mmd.splitlines()
    assert "  participant end" not in lines  # bare reserved participant
    assert "  participant m_end as end" in lines  # sanitized id, aliased name
    assert "  orders->>m_end: OrderCreated" in lines  # edges use the same id
    assert "  participant orders" in lines  # non-reserved names untouched


def test_mermaid_ids_of_end_and_m_end_do_not_collide(make_fake_app) -> None:
    """Sanitizing the reserved ``end`` to ``m_end`` must not merge it into a
    module that is really called ``m_end``: two modules stay two nodes."""
    from modulith import manifest as manifest_module

    manifest_module._reset_for_testing()
    make_fake_app({"end": "", "m_end": "", "orders": ""})
    _declare("fakeapp.orders", publishes=("OrderCreated",))
    _declare("fakeapp.end", consumes=("OrderCreated",))
    _declare("fakeapp.m_end", consumes=("OrderCreated",))
    try:
        mmd = docs._render_architecture_diagram(
            [_module("end"), _module("m_end"), _module("orders")]
        )
    finally:
        manifest_module._reset_for_testing()

    lines = mmd.splitlines()
    assert "  m_end[End Module]" in lines
    assert "  m_m_end[M_End Module]" in lines
    assert "  orders -->|publishes OrderCreated| m_end" in lines
    assert "  orders -->|publishes OrderCreated| m_m_end" in lines


def test_event_flow_participants_of_end_and_m_end_do_not_collide(make_fake_app) -> None:
    """The sequence diagram sanitizes ids with the same function, so ``end`` and
    ``m_end`` stay two participants there too."""
    from modulith import manifest as manifest_module

    manifest_module._reset_for_testing()
    make_fake_app({"end": "", "m_end": "", "orders": ""})
    _declare("fakeapp.orders", publishes=("OrderCreated",))
    _declare("fakeapp.end", consumes=("OrderCreated",))
    _declare("fakeapp.m_end", consumes=("OrderCreated",))
    try:
        mmd = docs._render_event_flow_diagram([_module("end"), _module("m_end"), _module("orders")])
    finally:
        manifest_module._reset_for_testing()

    lines = mmd.splitlines()
    assert "  participant m_end as end" in lines
    assert "  participant m_m_end as m_end" in lines
    assert "  orders->>m_end: OrderCreated" in lines
    assert "  orders->>m_m_end: OrderCreated" in lines


@pytest.mark.parametrize(
    "name",
    [
        *("links", "link", "properties", "details", "create", "destroy", "over", "off"),
        *("par_over", "sequencediagram", "acctitle", "accdescr", "call", "href"),
        *(
            "constructor",
            "hasOwnProperty",
            "__proto__",
            "_self",
            "_top",
            "Links",
            "altísimo",
            "pedidos_ação",
            "订单",
        ),
    ],
)
def test_every_word_mermaid_reserves_is_escaped_in_both_diagrams(name: str) -> None:
    modules = [_module(name), _module("orders")]

    flowchart = docs._render_architecture_diagram(modules, []).splitlines()
    sequence = docs._render_event_flow_diagram(modules, []).splitlines()

    assert f"  m_{name}[{name.title()} Module]" in flowchart
    assert f"  participant m_{name} as {name}" in sequence


def test_mermaid_id_never_gives_two_module_names_one_id() -> None:
    """Names that are a reserved word wrapped in any number of ``m_`` prefixes
    (in either case), plus names that merely look similar, all keep distinct
    ids, and no id is itself a reserved word."""
    wrapped = [
        f"{'m_' * depth}{word}"
        for word in (*sorted(docs._MERMAID_RESERVED), "End", "BREAK")
        for depth in range(4)
    ]
    names = [*wrapped, "orders", "m_orders", "M_end", "m_", "m", "endpoint", "m_endpoint"]
    names += ["ação", "m_ação", "m_m_ação"]
    names_by_id: dict[str, list[str]] = {}
    for name in names:
        names_by_id.setdefault(docs._mermaid_id(name), []).append(name)

    assert {i: ns for i, ns in names_by_id.items() if len(ns) > 1} == {}
    assert not {i.lower() for i in names_by_id} & docs._MERMAID_RESERVED
    assert docs._mermaid_id("orders") == "orders"
    assert docs._mermaid_id("m_orders") == "m_orders"


def test_render_documentation_rejects_path_traversal_module_name(tmp_path: Path) -> None:
    """ModuleInfo.name comes from the pluggable discovery hook and
    is used directly as a canvas file name — a traversal name must be rejected
    loudly BEFORE anything is written, never written outside output_dir."""
    out = tmp_path / "docs"
    (tmp_path / "outside").mkdir()  # a landing zone the traversal would reach
    evil = ModuleInfo(name="../../outside/pwned", package="fakeapp.whatever")

    with pytest.raises(ConfigurationError, match="module name"):
        docs.modulith_render_documentation([evil], str(out))

    assert not (tmp_path / "outside" / "pwned.md").exists()
    assert not out.exists()  # validation precedes ALL writes


def test_render_documentation_rejects_duplicate_module_names(tmp_path: Path) -> None:
    """Two modules sharing a name silently overwrote each other's
    canvas while 'produced' claimed both were written — duplicates must raise
    a loud error naming the colliding packages instead."""
    out = tmp_path / "docs"
    v1 = ModuleInfo(name="orders", package="fakeapp.orders_v1")
    v2 = ModuleInfo(name="orders", package="fakeapp.orders_v2")

    with pytest.raises(ConfigurationError, match="orders_v1"):
        docs.modulith_render_documentation([v1, v2], str(out))

    assert not out.exists()  # nothing written for an ambiguous module set


def test_render_documentation_rejects_casefold_colliding_module_names(tmp_path: Path) -> None:
    """Module names differing only by case pass the exact-duplicate check
    but collide on case-insensitive filesystems (macOS default, Windows) —
    <output_dir>/modules/Orders.md and modules/orders.md are the SAME file
    there, so one would silently overwrite the other while `produced`
    claims both were written. Must raise like an exact duplicate."""
    out = tmp_path / "docs"
    v1 = ModuleInfo(name="Orders", package="fakeapp.orders_v1")
    v2 = ModuleInfo(name="orders", package="fakeapp.orders_v2")

    with pytest.raises(ConfigurationError, match="orders_v1"):
        docs.modulith_render_documentation([v1, v2], str(out))

    assert not out.exists()  # nothing written for an ambiguous module set


def test_introspect_events_skips_unreadable_file_with_warning(
    make_fake_app, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """A broken symlink (OSError on read) must not crash the whole
    render — the file is skipped with a warning naming file and reason, and
    the module's other, valid files still contribute their events."""
    make_fake_app(
        {
            "orders": """
                from dataclasses import dataclass
                from modulith import event

                @event
                @dataclass(frozen=True)
                class OrderCreated:
                    order_id: str
            """,
        }
    )
    (tmp_path / "fakeapp" / "orders" / "ghost.py").symlink_to(tmp_path / "missing" / "nope.py")

    with caplog.at_level(logging.WARNING, logger="modulith.docs"):
        published, consumed = docs._introspect_events(_module("orders"))

    assert published == ["OrderCreated"]
    assert consumed == []
    assert "ghost.py" in caplog.text
    assert "could not be read: No such file or directory" in caplog.text


def test_introspect_events_logs_warning_for_unparseable_file(
    make_fake_app, caplog: pytest.LogCaptureFixture
) -> None:
    """The SyntaxError skip at the introspection
    scan must log a warning with the file and reason, not skip silently."""
    make_fake_app(
        {"orders": ""},
        extra_files={"orders/broken.py": "def broken(:\n    pass\n"},
    )

    with caplog.at_level(logging.WARNING, logger="modulith.docs"):
        docs._introspect_events(_module("orders"))

    assert "broken.py" in caplog.text
    assert "could not be parsed: invalid syntax" in caplog.text


def test_docs_names_a_file_that_does_not_parse_once(
    make_fake_app, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    make_fake_app(
        {"orders": ""},
        extra_files={"orders/broken.py": "import os\ndef broken(:\n    pass\n"},
    )

    with caplog.at_level(logging.WARNING, logger="modulith.docs"):
        docs.modulith_render_documentation([_module("orders")], str(tmp_path / "out"))

    assert caplog.text.count("broken.py") == 1
    assert "could not be parsed: invalid syntax (line 2)" in caplog.text


def test_public_api_logs_warning_for_unparseable_init(
    make_fake_app, caplog: pytest.LogCaptureFixture
) -> None:
    """The unparseable-__init__ skip in the public
    API scan must log a warning with the file and reason, not skip silently."""
    make_fake_app({"badinit": "def broken(:\n    pass\n"})

    with caplog.at_level(logging.WARNING, logger="modulith.docs"):
        assert docs._public_api(_module("badinit")) == []

    assert "__init__.py" in caplog.text
    assert "could not be parsed: invalid syntax" in caplog.text
