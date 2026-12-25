"""Tests for `modulith doctor` — the operational/architectural health check.

``run_doctor()`` bootstraps the app and runs six independent checks against
*real* runtime state (real discovery, real AST scanning of the discovered
modules' source, the real outbox API). Each check is exercised through the
public ``run_doctor()`` entrypoint against a fake app shaped to trigger the
condition under test, then the specific HealthCheck is pulled out by name and
asserted on. The CLI wiring is verified through typer's ``CliRunner``.

The checks write nothing, but outbox health calls ``asyncio.run``, which clears
the thread's current loop — restored on teardown, mirroring test_cli.py. What
schema drift reports is tested in test_event_schemas.py.
"""

from __future__ import annotations

import asyncio
import logging
import os
import sys
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import cast
from uuid import UUID, uuid4

import pytest
from typer.testing import CliRunner

from modulith import EventPublication, ModuleInfo, Violation, configure, hookimpl
from modulith.adapters._shm_ring import ShmRing
from modulith.builtin import outbox
from modulith.cli import app
from modulith.doctor import (
    HealthCheck,
    HealthReport,
    render_report,
    run_doctor,
)
from modulith.runtime import Runtime, _runtime
from modulith.serializers import JsonEventSerializer

from conftest import replace_current_event_loop

runner = CliRunner()


# ---------------------------------------------------------------------------
# Fixtures / helpers
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def _reset_state():
    """Isolate manifest + outbox module globals around each test.

    ``make_fake_app`` resets the runtime singleton but not the manifest
    registry or the outbox plugin's globals. The outbox check calls
    ``asyncio.run`` (in the wired-store path), which leaves the thread with no
    current event loop — harmless in production (one process per command) but
    poisonous to later sync tests under pytest, so re-establish a fresh loop on
    teardown.
    """
    from modulith import manifest as manifest_module

    manifest_module._reset_for_testing()
    outbox._reset_for_testing()
    yield
    manifest_module._reset_for_testing()
    outbox._reset_for_testing()
    replace_current_event_loop()


def _check(report: HealthReport, name: str) -> HealthCheck:
    for c in report.checks:
        if c.name == name:
            return c
    raise AssertionError(f"no check named {name!r}; have {[c.name for c in report.checks]}")


class _DeadLetterStore:
    """Minimal PublicationStore exposing only what ``outbox.status()`` reads."""

    def __init__(self, pubs: list[EventPublication]) -> None:
        self.pubs = {p.id: p for p in pubs}

    async def save(self, publication: EventPublication) -> None:  # pragma: no cover - unused
        self.pubs[publication.id] = publication

    async def mark_complete(self, publication_id: UUID) -> None:  # pragma: no cover - unused
        pass

    async def find_incomplete(self, older_than: timedelta) -> list[EventPublication]:
        return [p for p in self.pubs.values() if p.completed_at is None]

    async def archive(self, publication_id: UUID) -> None:  # pragma: no cover - unused
        pass

    async def delete(self, publication_id: UUID) -> None:  # pragma: no cover - unused
        pass

    async def count_completed(self) -> int:
        return sum(1 for p in self.pubs.values() if p.completed_at is not None)


class _CountStore:
    """Store that reports counts via the unbounded count_* capabilities only.

    ``find_incomplete`` returns [] so any check still reading it for counts
    would see zero — proving doctor uses count_open/count_dead_lettered.
    """

    def __init__(self, *, open_: int, dead: int, completed: int = 0) -> None:
        self._open, self._dead, self._completed = open_, dead, completed

    async def save(self, publication: EventPublication) -> None:  # pragma: no cover - unused
        pass

    async def mark_complete(self, publication_id: UUID) -> None:  # pragma: no cover - unused
        pass

    async def find_incomplete(self, older_than: timedelta) -> list[EventPublication]:
        return []

    async def archive(self, publication_id: UUID) -> None:  # pragma: no cover - unused
        pass

    async def delete(self, publication_id: UUID) -> None:  # pragma: no cover - unused
        pass

    async def count_open(self) -> int:
        return self._open

    async def count_dead_lettered(self) -> int:
        return self._dead

    async def count_completed(self) -> int:
        return self._completed


# ---------------------------------------------------------------------------
# Boundary health
# ---------------------------------------------------------------------------


def test_boundary_health_ok_for_independent_modules(make_fake_app) -> None:
    make_fake_app({"orders": "", "inventory": ""})
    configure(package="fakeapp")

    report = run_doctor()

    assert _check(report, "boundary health").status == "ok"


def test_boundary_health_error_on_internal_import(make_fake_app) -> None:
    make_fake_app(
        {"orders": "from fakeapp.inventory._internal import secret\n", "inventory": ""},
        extra_files={"inventory/_internal.py": "secret = 1\n"},
    )
    configure(package="fakeapp")

    report = run_doctor()

    check = _check(report, "boundary health")
    assert check.status == "error"
    assert any("private" in d for d in check.details)


class _TeamRulePlugin:
    @hookimpl
    def modulith_verify_module(self, module, all_modules):
        return [Violation(rule="team-rule", message="team convention broken", module=module.name)]


def test_boundary_health_reports_a_plugin_rule_violation(make_fake_app) -> None:
    make_fake_app({"orders": ""})
    configure(package="fakeapp")
    _runtime._extra_plugins.append(_TeamRulePlugin())

    check = _check(run_doctor(), "boundary health")

    assert check.status == "error"
    assert any("team convention broken" in d for d in check.details)


def test_a_check_raising_without_a_message_still_names_the_exception(
    make_fake_app, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The summary showed such an exception's ``repr()``, ``KeyError()``,
    where the outbox's stored error and the listener-failure log lines show
    its class name."""
    make_fake_app({"orders": ""})
    configure(package="fakeapp")

    def _raise(_rt: object) -> None:
        raise KeyError

    monkeypatch.setattr("modulith.doctor._check_actuator_token", _raise)

    check = _check(run_doctor(), "actuator token")

    assert check.status == "error"
    raised_at = f"{__file__}:{_raise.__code__.co_firstlineno + 1}"
    assert check.summary == f"check raised: KeyError ({raised_at})"


def test_a_check_raising_an_exception_whose_text_cannot_be_produced_is_still_reported(
    make_fake_app, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Formatting the error raised inside the handler that keeps one broken
    check from aborting the rest, so the whole report was lost."""
    make_fake_app({"orders": ""})
    configure(package="fakeapp")

    class _UnprintableError(Exception):
        def __str__(self) -> str:
            return str(self.message)  # type: ignore[attr-defined]

    def _raise(_rt: object) -> None:
        raise _UnprintableError(7)

    monkeypatch.setattr("modulith.doctor._check_actuator_token", _raise)

    check = _check(run_doctor(), "actuator token")

    assert check.status == "error"
    raised_at = f"{__file__}:{_raise.__code__.co_firstlineno + 1}"
    assert check.summary == f"check raised: _UnprintableError(7) ({raised_at})"


def test_a_check_raising_an_os_error_keeps_the_file_name_in_its_summary(
    make_fake_app, monkeypatch: pytest.MonkeyPatch
) -> None:
    make_fake_app({"orders": ""})
    configure(package="fakeapp")

    def _raise(_rt: object) -> None:
        raise PermissionError(13, "Permission denied", ".modulith-schemas.json")

    monkeypatch.setattr("modulith.doctor._check_actuator_token", _raise)

    check = _check(run_doctor(), "actuator token")

    raised_at = f"{__file__}:{_raise.__code__.co_firstlineno + 1}"
    assert check.summary == (
        f"check raised: [Errno 13] Permission denied: '.modulith-schemas.json' ({raised_at})"
    )


def test_doctor_reports_an_unreachable_database_in_one_line(
    make_fake_app, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """The failed check's line in the report says it; its traceback, some 140
    lines of driver frames, is only for debug logging."""
    from conftest import _free_port

    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_OUTBOX", "postgres")
    monkeypatch.setenv(
        "MODULITH_OUTBOX_URL", f"postgresql+asyncpg://alice:TOPSECRET@127.0.0.1:{_free_port()}/app"
    )
    make_fake_app({"orders": ""})

    with caplog.at_level(logging.DEBUG, logger="modulith.doctor"):
        result = CliRunner().invoke(app, ["doctor"])

    assert result.exit_code == 1, result.output
    assert "outbox health — check raised: " in result.stdout
    logged = [r for r in caplog.records if r.name == "modulith.doctor" and r.exc_info]
    assert [r.levelno for r in logged] == [logging.DEBUG], logged


def test_a_check_s_error_names_where_it_was_raised_and_debug_logging_shows_its_traceback(
    make_fake_app, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A bug in a check is located on the report's line, and ``--log-level
    debug`` makes its traceback reachable from the command line."""
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app({"orders": ""})

    def _raise(_rt: object) -> None:
        raise TypeError("argument of type 'NoneType' is not iterable")

    monkeypatch.setattr("modulith.doctor._check_actuator_token", _raise)
    raised_at = f"{__file__}:{_raise.__code__.co_firstlineno + 1}"
    root = logging.getLogger()
    level = root.level
    try:
        quiet = CliRunner().invoke(app, ["doctor"])
        quiet_records = [r for r in caplog.records if r.exc_info]
        caplog.clear()
        verbose = CliRunner().invoke(app, ["doctor", "--log-level", "debug"])
    finally:
        root.setLevel(level)

    line = (
        f"actuator token — check raised: argument of type 'NoneType' is not iterable ({raised_at})"
    )
    assert line in quiet.stdout, quiet.stdout
    assert quiet_records == []
    assert line in verbose.stdout, verbose.stdout
    logged = [r for r in caplog.records if r.name == "modulith.doctor" and r.exc_info]
    assert [r.levelno for r in logged] == [logging.DEBUG], logged


def test_boundary_health_honors_disabled_rules_for_a_plugin_rule(make_fake_app) -> None:
    make_fake_app({"orders": ""})
    configure(package="fakeapp", verify_disabled_rules=("team-rule",))
    _runtime._extra_plugins.append(_TeamRulePlugin())

    assert _check(run_doctor(), "boundary health").status == "ok"


# ---------------------------------------------------------------------------
# Process-split readiness
# ---------------------------------------------------------------------------


def test_split_readiness_high_when_event_driven(make_fake_app) -> None:
    # A single self-contained module that publishes and has no cross-module
    # imports → 100% of interactions are event-shaped.
    make_fake_app(
        {
            "orders": """
                from dataclasses import dataclass
                from modulith import event, publish

                @event
                @dataclass(frozen=True)
                class OrderPlaced:
                    order_id: str

                async def place(order_id: str) -> None:
                    await publish(OrderPlaced(order_id=order_id))
            """
        }
    )
    configure(package="fakeapp")

    report = run_doctor()

    assert _check(report, "process-split readiness").status == "ok"


def test_split_readiness_warns_on_direct_coupling(make_fake_app) -> None:
    # orders reaches directly into inventory's public API (no events at all).
    # Readiness is an informational maturity metric (SPEC/
    # MIGRATION_GUIDE frame it as "are you ready to split?"), so a low score
    # caps at "warn" — it must never fail the doctor CI gate on its own.
    make_fake_app({"orders": "from fakeapp.inventory import thing\n", "inventory": "thing = 1\n"})
    configure(package="fakeapp")

    report = run_doctor()

    check = _check(report, "process-split readiness")
    assert check.status == "warn"
    assert any("orders" in d for d in check.details)


def test_split_readiness_shared_tables_block_microservice_tier(make_fake_app) -> None:
    # A ForeignKey into a table owned by another module is cross-module
    # coupling the import/publish ratio can't see on its own — at 100%
    # event-driven the report would otherwise call this "microservice-ready"
    # while a shared table still blocks a clean extraction.
    make_fake_app(
        {
            "orders": """
                from dataclasses import dataclass
                from modulith import event, publish
                import sqlalchemy as sa

                customer_id = sa.Column(sa.ForeignKey("customers.id"))

                @event
                @dataclass(frozen=True)
                class OrderPlaced:
                    order_id: str

                async def place(order_id: str) -> None:
                    await publish(OrderPlaced(order_id=order_id))
            """,
            "customers": "",
        },
        extra_files={
            "customers/_manifest.py": """
                from modulith.manifest import declare_module

                declare_module(owns_tables=["customers"])
            """
        },
    )
    configure(package="fakeapp")

    report = run_doctor()

    check = _check(report, "process-split readiness")
    assert check.status == "ok"
    assert "100%" in check.summary
    assert "process-split ready" in check.summary
    assert "microservice-ready" not in check.summary
    assert any("1 cross-module table reference(s)" in d for d in check.details)


def test_split_readiness_reports_table_only_cross_module_coupling(make_fake_app) -> None:
    make_fake_app(
        {
            "orders": """
                import sqlalchemy as sa

                customer_id = sa.Column(sa.ForeignKey("customers.id"))
            """,
            "customers": "",
        },
        extra_files={
            "customers/_manifest.py": """
                from modulith.manifest import declare_module

                declare_module(owns_tables=["customers"])
            """
        },
    )
    configure(package="fakeapp")

    check = _check(run_doctor(), "process-split readiness")

    assert check.status == "warn"
    assert "table coupling" in check.summary
    assert any("1 cross-module table reference(s)" in detail for detail in check.details)


def test_split_readiness_details_unprefixed_tables(make_fake_app) -> None:
    # When a module defines tables without the module prefix, the details
    # should include an informational line: "<mod>: N table(s) not prefixed <mod>_"
    make_fake_app(
        {
            "orders": """
                from sqlalchemy import Integer, String
                from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

                class Base(DeclarativeBase):
                    pass

                class OrderRow(Base):
                    __tablename__ = "order_items"  # not prefixed with orders_
                    id: Mapped[int] = mapped_column(Integer, primary_key=True)

                class OrderDetailRow(Base):
                    __tablename__ = "order_details"  # not prefixed
                    id: Mapped[int] = mapped_column(Integer, primary_key=True)
            """,
            "inventory": """
                from sqlalchemy import Integer
                from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

                class Base(DeclarativeBase):
                    pass

                class StockRow(Base):
                    __tablename__ = "inventory_stock"  # correctly prefixed
                    id: Mapped[int] = mapped_column(Integer, primary_key=True)
            """,
        }
    )
    configure(package="fakeapp")

    report = run_doctor()

    check = _check(report, "process-split readiness")
    # Should have details for orders with 2 unprefixed tables
    assert any("orders" in d and "2 table(s) not prefixed orders_" in d for d in check.details)
    # Should NOT have details for inventory (all tables are correctly prefixed)
    assert not any("inventory" in d and "not prefixed" in d for d in check.details)


# ---------------------------------------------------------------------------
# Outbox health
# ---------------------------------------------------------------------------


def test_outbox_health_ok_in_memory_mode(make_fake_app) -> None:
    make_fake_app({"orders": ""})
    configure(package="fakeapp")  # default outbox == "memory"

    report = run_doctor()

    check = _check(report, "outbox health")
    assert check.status == "ok"
    assert "outbox" in check.summary.lower()


def test_outbox_health_warns_on_dead_letters(make_fake_app) -> None:
    make_fake_app({"orders": ""})
    configure(package="fakeapp", outbox="postgres")
    now = datetime.now(UTC)
    dead = EventPublication(
        id=uuid4(),
        payload=b"{}",
        event_type="fakeapp.orders.Boom",
        listener="handler",
        published_at=now,
        attempt_count=10,  # >= default dead-letter threshold
    )
    outbox.configure(
        store=_DeadLetterStore([dead]),
        serializer=JsonEventSerializer(),
        start_loop=False,
    )

    report = run_doctor()

    check = _check(report, "outbox health")
    assert check.status == "warn"
    assert "dead-lettered" in check.summary


# ---------------------------------------------------------------------------
# Listener registration
# ---------------------------------------------------------------------------


def test_listener_registration_ok_when_manifest_matches(make_fake_app) -> None:
    make_fake_app(
        {
            "orders": """
                from dataclasses import dataclass
                from modulith import event, listener

                @event
                @dataclass(frozen=True)
                class OrderPlaced:
                    order_id: str

                @listener
                async def on_order_placed(evt: OrderPlaced) -> None:
                    pass
            """
        },
        extra_files={
            "orders/_manifest.py": """
                from modulith.manifest import declare_module
                from fakeapp.orders import on_order_placed

                declare_module(listeners=[on_order_placed])
            """
        },
    )
    configure(package="fakeapp")

    report = run_doctor()

    check = _check(report, "listener registration")
    assert check.status == "ok"
    assert "1 declared listener" in check.summary


def test_listener_registration_error_when_declared_listener_missing(make_fake_app) -> None:
    make_fake_app(
        {
            "orders": """
                from dataclasses import dataclass
                from modulith import event

                @event
                @dataclass(frozen=True)
                class OrderPlaced:
                    order_id: str
            """
        },
        extra_files={
            "orders/_manifest.py": """
                from modulith.manifest import declare_module

                async def orphan_listener(e: object) -> None:
                    pass

                declare_module(listeners=[orphan_listener])
            """
        },
    )
    # verify_manifests=False so bootstrap doesn't abort — we want doctor to
    # be the one that surfaces the unregistered listener.
    configure(package="fakeapp", verify_manifests=False)

    report = run_doctor()

    check = _check(report, "listener registration")
    assert check.status == "error"
    assert any("orphan_listener" in d for d in check.details)


_LISTENER_FILE = """
from dataclasses import dataclass

from modulith import event, listener as on


@event
@dataclass(frozen=True)
class OrderPlaced:
    order_id: str


@on(timeout=5)
async def ship(event: OrderPlaced) -> None: ...
"""


def test_listener_registration_warns_of_a_listener_file_nothing_imports(make_fake_app) -> None:
    """Discovery imports ``__init__.py`` alone, so every command said all is well."""
    make_fake_app({"shipping": ""}, extra_files={"shipping/handlers.py": _LISTENER_FILE})
    configure(package="fakeapp")

    check = _check(run_doctor(), "listener registration")

    assert check.status == "warn"
    assert check.summary == "1 file(s) with a listener that never runs"
    assert check.details == [
        "fakeapp/shipping/handlers.py defines a @listener, but nothing imports the file, so the "
        "listener never runs: add `from fakeapp.shipping import handlers as handlers` at the "
        "bottom of the __init__.py of fakeapp.shipping"
    ]


@pytest.mark.parametrize(
    ("shipping", "extra_files"),
    [
        pytest.param(
            "from . import handlers\n", {"shipping/handlers.py": _LISTENER_FILE}, id="imported"
        ),
        pytest.param(
            "",
            {
                "shipping/handlers.py": _LISTENER_FILE,
                "main.py": "import fakeapp.shipping.handlers\n",
            },
            id="imported-by-main",
        ),
        pytest.param(
            "",
            {
                "shipping/sub/__init__.py": "",
                "shipping/sub/handlers.py": _LISTENER_FILE,
                "shipping/wiring.py": "from .sub import handlers\n",
            },
            id="imported-by-a-file-not-loaded",
        ),
        pytest.param(
            "",
            {
                "shipping/tests/__init__.py": "",
                "shipping/tests/fakes.py": _LISTENER_FILE,
                "shipping/test_flow.py": _LISTENER_FILE,
            },
            id="test-code",
        ),
        pytest.param(
            "",
            {
                "shipping/factory.py": "def make():\n    from modulith import listener\n\n"
                "    @listener\n    async def ship(event: object) -> None: ...\n",
                "shipping/signals.py": "from blinker import listener\n\n\n"
                "@listener\ndef ship(event: object) -> None: ...\n",
            },
            id="no-top-level-modulith-listener",
        ),
    ],
)
def test_listener_registration_accepts_a_listener_file_that_is_imported_or_is_none(
    make_fake_app, shipping: str, extra_files: dict[str, str]
) -> None:
    make_fake_app({"shipping": shipping}, extra_files=extra_files)
    configure(package="fakeapp")

    assert _check(run_doctor(), "listener registration").status == "ok"


@pytest.mark.parametrize(
    ("example", "package"),
    [
        ("quickstart", "myapp"),
        ("demo_app", "shop"),
        ("marketplace", "marketplace"),
        ("agent_desk", "desk"),
        ("ai_studio", "studio"),
    ],
)
def test_no_example_has_a_listener_file_nothing_imports(
    monkeypatch, example: str, package: str
) -> None:
    """Read from the source alone: the examples' own dependencies are not here."""
    from modulith.doctor import unimported_listeners

    root = Path(__file__).resolve().parent.parent / "examples" / example
    monkeypatch.syspath_prepend(str(root))
    modules = [
        ModuleInfo(name=init.parent.name, package=f"{package}.{init.parent.name}")
        for init in (root / package).glob("[!_]*/__init__.py")
    ]
    assert modules
    for module in modules:  # as discovery leaves it
        monkeypatch.setitem(sys.modules, module.package, None)
    rt = SimpleNamespace(modules=modules, config=SimpleNamespace(package=package))

    assert unimported_listeners(cast("Runtime", rt)) == []


# ---------------------------------------------------------------------------
# SHM notifier
# ---------------------------------------------------------------------------


class _RingBroker:
    """A Broker whose only interesting feature is the hint ring it carries.

    ``ShmBroker`` holds its notifier as ``_ring``; the doctor check duck-types
    on that rather than importing the adapter, so this stands in for it while
    the ring itself stays a real ``ShmRing``.
    """

    def __init__(self, ring: ShmRing) -> None:
        self._ring = ring

    async def publish(
        self, target: str, payload: bytes, headers: dict[str, str] | None = None
    ) -> None:  # pragma: no cover - the doctor check never publishes
        pass

    async def close(self) -> None:
        self._ring.close()


def _register_ring(ring: ShmRing) -> None:
    """Attach a hint-ring-carrying broker to the bootstrapped runtime."""
    from modulith.runtime import _runtime

    _runtime.ensure_bootstrapped()
    registry = _runtime.broker_registry
    assert registry is not None
    registry.register("shm", _RingBroker(ring))


def test_shm_notifier_ok_when_no_shm_broker_is_registered(make_fake_app) -> None:
    """The check must stay silent for the (overwhelmingly common) deployments
    that use a different broker or none at all."""
    make_fake_app({"orders": ""})
    configure(package="fakeapp")

    report = run_doctor()

    check = _check(report, "shm notifier")
    assert check.status == "ok"
    assert "no shm broker" in check.summary


def test_shm_notifier_ok_when_the_hint_ring_attached(make_fake_app, tmp_path) -> None:
    make_fake_app({"orders": ""})
    configure(package="fakeapp")
    ring = ShmRing(tmp_path / "attached.hint", 64, create=True)
    assert ring.available  # premise: a genuinely live notifier
    _register_ring(ring)

    try:
        report = run_doctor()
    finally:
        ring.close()

    check = _check(report, "shm notifier")
    assert check.status == "ok"
    assert "1 hint ring(s) attached" in check.summary


def test_shm_notifier_warns_when_the_hint_ring_could_not_attach(make_fake_app, tmp_path) -> None:
    """A hint file is never re-created and attaching demands an exact capacity
    match, so raising ``shm_capacity`` on a deployment whose file already
    exists leaves the notifier permanently dead: delivery still works (SQLite
    is authoritative) but every consumer drops to its safety poll. The only
    trace used to be a single WARNING at broker construction, invisible to
    anyone looking at an already-running process."""
    make_fake_app({"orders": ""})
    configure(package="fakeapp")
    path = tmp_path / "capacity-mismatch.hint"
    existing = ShmRing(path, 64, create=True)  # the file the deployment already has
    after_capacity_change = ShmRing(path, 128, create=True)
    assert not after_capacity_change.available
    _register_ring(after_capacity_change)

    try:
        report = run_doctor()
    finally:
        after_capacity_change.close()
        existing.close()

    check = _check(report, "shm notifier")
    assert check.status == "warn"
    assert any("capacity=128" in d for d in check.details)
    assert any(str(path) in d for d in check.details)
    assert any("does not match capacity=128" in d for d in check.details)


# ---------------------------------------------------------------------------
# Report rendering
# ---------------------------------------------------------------------------


def test_render_report_shows_icons_details_and_overall() -> None:
    report = HealthReport(
        checks=[
            HealthCheck("boundary health", "ok", "0 violation(s)"),
            HealthCheck("schema drift", "warn", "1 changed", ["orders.OrderPlaced"]),
            HealthCheck("listener registration", "error", "1 issue(s)", ["missing handler"]),
        ]
    )

    text = render_report(report)

    assert "✓ boundary health" in text
    assert "⚠ schema drift" in text
    assert "✗ listener registration" in text
    assert "    orders.OrderPlaced" in text  # detail indented
    assert "overall: error" in text


def test_overall_status_is_worst_of_checks() -> None:
    assert HealthReport([HealthCheck("a", "ok", "")]).overall_status == "ok"
    assert (
        HealthReport([HealthCheck("a", "ok", ""), HealthCheck("b", "warn", "")]).overall_status
        == "warn"
    )
    assert (
        HealthReport([HealthCheck("a", "warn", ""), HealthCheck("b", "error", "")]).overall_status
        == "error"
    )


# ---------------------------------------------------------------------------
# CLI wiring
# ---------------------------------------------------------------------------


def test_doctor_cli_runs_and_reports(make_fake_app, monkeypatch) -> None:
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app({"orders": "", "inventory": ""})

    result = runner.invoke(app, ["doctor"])

    assert result.exit_code == 0, result.output
    assert "modulith doctor" in result.output
    assert "boundary health" in result.output
    assert "no modules discovered" not in result.stderr


def test_doctor_cli_warns_when_no_module_is_discovered(make_fake_app, monkeypatch) -> None:
    """Every check passes vacuously over an app with no discovered module, so
    the report must not read as a clean bill of health without a warning."""
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_AUTO_DISCOVER", "0")
    make_fake_app({"orders": "", "inventory": ""})

    result = runner.invoke(app, ["doctor"])

    assert result.exit_code == 0, result.output
    assert "no modules discovered under 'fakeapp'" in result.stderr


def test_doctor_cli_exits_nonzero_on_error(make_fake_app, monkeypatch) -> None:
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app(
        {"orders": "from fakeapp.inventory._internal import secret\n", "inventory": ""},
        extra_files={"inventory/_internal.py": "secret = 1\n"},
    )

    result = runner.invoke(app, ["doctor"])

    assert result.exit_code == 1
    assert "boundary health" in result.output


def test_doctor_cli_under_strict_boundaries_reports_its_own_verdict(
    make_fake_app, monkeypatch
) -> None:
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_STRICT_BOUNDARIES", "1")
    make_fake_app(
        {"orders": "from fakeapp.inventory._internal import secret\n", "inventory": ""},
        extra_files={"inventory/_internal.py": "secret = 1\n"},
    )

    result = runner.invoke(app, ["doctor"])

    assert result.exit_code == 1
    assert "modulith doctor" in result.output
    assert "boundary health" in result.output
    assert "boundary violations detected with strict_boundaries" not in result.output


def _make_app_with_a_boundary_violation(make_fake_app, monkeypatch) -> None:
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app(
        {"orders": "from fakeapp.inventory._internal import secret\n", "inventory": ""},
        extra_files={"inventory/_internal.py": "secret = 1\n"},
    )


def _record_baseline(path: str) -> None:
    """Accept today's violations the way a project does, through ``verify``."""
    seed = runner.invoke(app, ["verify", "--baseline", path, "--update-baseline"])
    assert seed.exit_code == 0, seed.output


def test_doctor_reads_the_default_baseline_file(make_fake_app, monkeypatch) -> None:
    """Pins the default that the ``--baseline`` option leaves unchanged."""
    _make_app_with_a_boundary_violation(make_fake_app, monkeypatch)
    _record_baseline(".modulith-baseline.json")

    result = runner.invoke(app, ["doctor"])

    assert result.exit_code == 0, result.output
    assert "⚠ boundary health — 1 violation(s), all baselined" in result.output


def test_doctor_honors_a_custom_baseline_path(make_fake_app, monkeypatch) -> None:
    """``verify --baseline`` accepts any path, so a project that keeps its
    baseline elsewhere must be judged against that file by ``doctor`` too."""
    _make_app_with_a_boundary_violation(make_fake_app, monkeypatch)
    _record_baseline("custom-baseline.json")

    result = runner.invoke(app, ["doctor", "--baseline", "custom-baseline.json"])

    assert result.exit_code == 0, result.output
    assert "⚠ boundary health — 1 violation(s), all baselined" in result.output


def test_doctor_with_another_baseline_ignores_the_default_file(make_fake_app, monkeypatch) -> None:
    _make_app_with_a_boundary_violation(make_fake_app, monkeypatch)
    _record_baseline(".modulith-baseline.json")

    result = runner.invoke(app, ["doctor", "--baseline", "missing-baseline.json"])

    assert result.exit_code == 1, result.output
    assert "✗ boundary health — 1 violation(s)" in result.output
    assert "all baselined" not in result.output


def test_doctor_names_an_unreadable_custom_baseline(make_fake_app, monkeypatch) -> None:
    _make_app_with_a_boundary_violation(make_fake_app, monkeypatch)
    Path("custom-baseline.json").write_text("not json", encoding="utf-8")

    result = runner.invoke(app, ["doctor", "--baseline", "custom-baseline.json"])

    assert result.exit_code == 1, result.output
    assert "custom-baseline.json is not valid JSON" in result.output


# ---------------------------------------------------------------------------
# regression: audit findings
# ---------------------------------------------------------------------------


def test_boundary_health_warns_on_warning_only_violations(make_fake_app) -> None:
    # Data-ownership WARNINGs with zero ERRORs must read as 'warn', not 'ok' —
    # warnings used to be invisible in the overall status.
    make_fake_app(
        {
            "orders": "",
            "reporting": """
                from sqlalchemy import MetaData, Table
                metadata = MetaData()
                orders_table = Table("orders", metadata)
            """,
        },
        extra_files={
            "orders/_manifest.py": """
                from modulith.manifest import declare_module
                declare_module(owns_tables=["orders"])
            """
        },
    )
    configure(package="fakeapp")

    check = _check(run_doctor(), "boundary health")
    assert check.status == "warn"
    assert "warning" in check.summary
    assert any("orders" in d for d in check.details)


def test_split_readiness_does_not_penalize_contracts_imports(make_fake_app) -> None:
    # Importing the shared contracts module is the prescribed pattern, not
    # coupling. Without the exemption this scored 0% → 'error'.
    make_fake_app(
        {
            "contracts": "from dataclasses import dataclass\n",
            "orders": "from fakeapp.contracts import dataclass\n",
        }
    )
    configure(package="fakeapp")

    check = _check(run_doctor(), "process-split readiness")
    assert check.status == "ok"
    assert "no cross-module interactions" in check.summary


<<<<<<< HEAD
def test_split_readiness_counts_an_import_once_however_often_it_is_used(make_fake_app) -> None:
    """Each ``payments.Gateway()`` after ``from fakeapp import payments`` was
    counted as one more direct import: 4 instead of 1."""
    make_fake_app(
        {
            "payments": "class Gateway: ...\n",
            "orders": """
                from fakeapp import payments

                def charge_all():
                    return [payments.Gateway(), payments.Gateway(), payments.Gateway()]
            """,
        }
    )
    configure(package="fakeapp")

    check = _check(run_doctor(), "process-split readiness")
    assert check.details == ["orders: 1 direct cross-module import(s)"]


def test_schema_drift_detects_default_value_change(make_fake_app, tmp_path) -> None:
    # Adding a default (required → optional) is a wire-compatibility change even
    # though the annotation text is unchanged — the fingerprint must catch it.
    make_fake_app(
        {
            "orders": """
                from dataclasses import dataclass
                from modulith import event

                @event
                @dataclass(frozen=True)
                class OrderPlaced:
                    order_id: str
            """
        }
    )
    configure(package="fakeapp")
    assert _check(run_doctor(), "schema drift").status == "ok"

    (tmp_path / "fakeapp" / "orders" / "__init__.py").write_text(
        "from dataclasses import dataclass\n"
        "from modulith import event\n\n"
        "@event\n"
        "@dataclass(frozen=True)\n"
        "class OrderPlaced:\n"
        '    order_id: str = ""\n'
    )

    drift = _check(run_doctor(), "schema drift")
    assert drift.status == "warn"
    assert any("OrderPlaced" in d for d in drift.details)


||||||| 4145127
def test_schema_drift_detects_default_value_change(make_fake_app, tmp_path) -> None:
    # Adding a default (required → optional) is a wire-compatibility change even
    # though the annotation text is unchanged — the fingerprint must catch it.
    make_fake_app(
        {
            "orders": """
                from dataclasses import dataclass
                from modulith import event

                @event
                @dataclass(frozen=True)
                class OrderPlaced:
                    order_id: str
            """
        }
    )
    configure(package="fakeapp")
    assert _check(run_doctor(), "schema drift").status == "ok"

    (tmp_path / "fakeapp" / "orders" / "__init__.py").write_text(
        "from dataclasses import dataclass\n"
        "from modulith import event\n\n"
        "@event\n"
        "@dataclass(frozen=True)\n"
        "class OrderPlaced:\n"
        '    order_id: str = ""\n'
    )

    drift = _check(run_doctor(), "schema drift")
    assert drift.status == "warn"
    assert any("OrderPlaced" in d for d in drift.details)


=======
>>>>>>> 26ac8f8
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
def test_schema_drift_reads_events_from_a_bom_or_pep263_module(
    encode: Callable[[str], bytes], make_fake_app, tmp_path: Path
) -> None:
    make_fake_app({"orders": "from . import legacy"})
    (tmp_path / "fakeapp" / "orders" / "legacy.py").write_bytes(
        encode(
            "from dataclasses import dataclass\n"
            "from modulith import event\n\n"
            'LABEL = "café"\n\n\n'
            "@event\n"
            "@dataclass(frozen=True)\n"
            "class OrderPlaced:\n"
            "    order_id: str\n"
        )
    )
    configure(package="fakeapp")
    assert runner.invoke(app, ["events", "--update-schemas"]).exit_code == 0

    check = _check(run_doctor(), "schema drift")

    assert check.summary == "1 event schema(s) as recorded"
    assert "orders.legacy.OrderPlaced" in Path(".modulith-schemas.json").read_text(encoding="utf-8")


def test_schema_drift_still_skips_an_undecodable_file(make_fake_app, tmp_path: Path) -> None:
    make_fake_app(
        {
            "orders": """
                from dataclasses import dataclass
                from modulith import event

                @event
                @dataclass(frozen=True)
                class OrderPlaced:
                    order_id: str
            """
        }
    )
    (tmp_path / "fakeapp" / "orders" / "broken.py").write_bytes(b"NAME = 'caf\xe9'\n")
    configure(package="fakeapp")
    assert runner.invoke(app, ["events", "--update-schemas"]).exit_code == 0

    check = _check(run_doctor(), "schema drift")

    assert check.summary == "1 event schema(s) as recorded"


def test_outbox_health_uses_unbounded_counts_for_large_backlog(make_fake_app) -> None:
    # status() must read the store's unbounded count_open, not the capped
    # find_incomplete (which returns [] here) — a real backlog → 'warn'.
    make_fake_app({"orders": ""})
    configure(package="fakeapp", outbox="postgres")
    outbox.configure(
        store=_CountStore(open_=50_000, dead=0),
        serializer=JsonEventSerializer(),
        start_loop=False,
    )

    check = _check(run_doctor(), "outbox health")
    assert check.status == "warn"
    assert "50000 incomplete" in check.summary


def test_outbox_health_errors_on_large_dead_letter_pile(make_fake_app) -> None:
    make_fake_app({"orders": ""})
    configure(package="fakeapp", outbox="postgres")
    outbox.configure(
        store=_CountStore(open_=0, dead=500),
        serializer=JsonEventSerializer(),
        start_loop=False,
    )

    check = _check(run_doctor(), "outbox health")
    assert check.status == "error"
    assert "500 dead-lettered" in check.summary


# ---------------------------------------------------------------------------
# regression: W2 audit fixes (G06_cli)
# ---------------------------------------------------------------------------


def test_split_readiness_ok_at_80_percent(make_fake_app) -> None:
    """MIGRATION_GUIDE documents '80%+' as split-ready — the 80%
    boundary must be inclusive 'ok', not 'warn'."""
    make_fake_app(
        {
            # 1 direct cross-module import + 4 publish calls → exactly 80%.
            "orders": (
                "from fakeapp.inventory import thing\n"
                "from modulith import publish\n\n"
                "async def go() -> None:\n" + "".join(f"    await publish({i})\n" for i in range(4))
            ),
            "inventory": "thing = 1\n",
        }
    )
    configure(package="fakeapp")

    check = _check(run_doctor(), "process-split readiness")

    assert check.status == "ok"
    assert "80%" in check.summary
    assert "process-split ready" in check.summary


def test_split_readiness_names_microservice_tier_at_95_percent(make_fake_app) -> None:
    """MIGRATION_GUIDE's 95%+ 'microservice-ready' tier must be
    visible in the report, distinct from plain 80%+ split-readiness."""
    make_fake_app(
        {
            # 1 direct cross-module import + 19 publish calls → exactly 95%.
            "orders": (
                "from fakeapp.inventory import thing\n"
                "from modulith import publish\n\n"
                "async def go() -> None:\n"
                + "".join(f"    await publish({i})\n" for i in range(19))
            ),
            "inventory": "thing = 1\n",
        }
    )
    configure(package="fakeapp")

    check = _check(run_doctor(), "process-split readiness")

    assert check.status == "ok"
    assert "95%" in check.summary
    assert "microservice-ready" in check.summary


<<<<<<< HEAD
def test_corrupt_schema_cache_is_detected_and_not_overwritten(make_fake_app) -> None:
    """A corrupt (malformed JSON) schema cache was silently treated as empty
    and immediately overwritten — the corruption evidence vanished and the
    check reported 'ok'. It must surface the corruption and leave the file
    untouched so it can be inspected."""
    make_fake_app(
        {
            "orders": """
                from dataclasses import dataclass
                from modulith import event

                @event
                @dataclass(frozen=True)
                class OrderPlaced:
                    order_id: str
            """
        }
    )
    configure(package="fakeapp")
    cache_path = Path(".modulith-schemas.json")
    cache_path.write_text("{not valid json", encoding="utf-8")

    report = run_doctor()

    check = _check(report, "schema drift")
    assert check.status != "ok"
    assert cache_path.read_text(encoding="utf-8") == "{not valid json"


_ONE_EVENT_APP = {
    "orders": """
        from dataclasses import dataclass
        from modulith import event

        @event
        @dataclass(frozen=True)
        class OrderPlaced:
            order_id: str
    """
}


@pytest.mark.parametrize("cached", ["null", "[]", '"text"'])
def test_non_object_schema_cache_is_reported_as_corrupt(make_fake_app, cached: str) -> None:
    """Valid JSON that is not an object raised a TypeError that named neither the
    cache nor the problem."""
    make_fake_app(_ONE_EVENT_APP)
    configure(package="fakeapp")
    cache_path = Path(".modulith-schemas.json")
    cache_path.write_text(cached, encoding="utf-8")

    check = _check(run_doctor(), "schema drift")

    assert check.status == "error"
    assert ".modulith-schemas.json" in check.summary
    assert "corrupt" in check.summary
    assert cache_path.read_text(encoding="utf-8") == cached


@pytest.mark.skipif(os.geteuid() == 0, reason="root ignores directory permissions")
@pytest.mark.parametrize("cache_exists", [False, True])
def test_unwritable_schema_cache_warns_instead_of_failing_doctor(
    make_fake_app, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, cache_exists: bool
) -> None:
    """A working directory the user cannot write is no fault of the app, so it must
    not turn the doctor's verdict into an error."""
    make_fake_app(_ONE_EVENT_APP)
    configure(package="fakeapp")
    read_only = tmp_path / "read-only"
    read_only.mkdir()
    cache_path = read_only / ".modulith-schemas.json"
    if cache_exists:
        cache_path.write_text("{}", encoding="utf-8")
        cache_path.chmod(0o444)
    read_only.chmod(0o555)
    monkeypatch.setattr("modulith.doctor._SCHEMA_CACHE_PATH", cache_path)
    try:
        report = run_doctor()
    finally:
        read_only.chmod(0o755)

    check = _check(report, "schema drift")
    assert check.status == "warn"
    assert str(cache_path) in check.summary
    assert any("Permission denied" in detail for detail in check.details)
    assert report.overall_status != "error"


def test_removed_event_is_flagged_by_schema_drift(make_fake_app, tmp_path) -> None:
    """An event that existed in the cached baseline but no longer exists in
    the code is a schema-drift signal too (e.g. a consumer still deployed
    against the old schema) — dropping it from the current scan must not
    silently drop it from the report."""
    make_fake_app(
        {
            "orders": """
                from dataclasses import dataclass
                from modulith import event

                @event
                @dataclass(frozen=True)
                class OrderPlaced:
                    order_id: str
            """
        }
    )
    configure(package="fakeapp")
    first = run_doctor()
    assert _check(first, "schema drift").status == "ok"

    # The event is removed entirely from the source.
    (tmp_path / "fakeapp" / "orders" / "__init__.py").write_text("", encoding="utf-8")

    second = run_doctor()
    drift = _check(second, "schema drift")
    assert drift.status == "warn"
    assert any("OrderPlaced" in d for d in drift.details)


||||||| 4145127
def test_corrupt_schema_cache_is_detected_and_not_overwritten(make_fake_app) -> None:
    """A corrupt (malformed JSON) schema cache was silently treated as empty
    and immediately overwritten — the corruption evidence vanished and the
    check reported 'ok'. It must surface the corruption and leave the file
    untouched so it can be inspected."""
    make_fake_app(
        {
            "orders": """
                from dataclasses import dataclass
                from modulith import event

                @event
                @dataclass(frozen=True)
                class OrderPlaced:
                    order_id: str
            """
        }
    )
    configure(package="fakeapp")
    cache_path = Path(".modulith-schemas.json")
    cache_path.write_text("{not valid json", encoding="utf-8")

    report = run_doctor()

    check = _check(report, "schema drift")
    assert check.status != "ok"
    assert cache_path.read_text(encoding="utf-8") == "{not valid json"


def test_removed_event_is_flagged_by_schema_drift(make_fake_app, tmp_path) -> None:
    """An event that existed in the cached baseline but no longer exists in
    the code is a schema-drift signal too (e.g. a consumer still deployed
    against the old schema) — dropping it from the current scan must not
    silently drop it from the report."""
    make_fake_app(
        {
            "orders": """
                from dataclasses import dataclass
                from modulith import event

                @event
                @dataclass(frozen=True)
                class OrderPlaced:
                    order_id: str
            """
        }
    )
    configure(package="fakeapp")
    first = run_doctor()
    assert _check(first, "schema drift").status == "ok"

    # The event is removed entirely from the source.
    (tmp_path / "fakeapp" / "orders" / "__init__.py").write_text("", encoding="utf-8")

    second = run_doctor()
    drift = _check(second, "schema drift")
    assert drift.status == "warn"
    assert any("OrderPlaced" in d for d in drift.details)


=======
>>>>>>> 26ac8f8
def test_outbox_health_check_is_bounded_by_a_timeout(make_fake_app, monkeypatch) -> None:
    """An unresponsive outbox store (network partition, stalled connection
    pool) must not hang the whole ``doctor`` command forever — the query
    needs an explicit timeout that turns into a reported error."""
    import modulith.doctor as doctor_module

    class _HangingStore:
        async def save(self, publication):  # pragma: no cover - unused
            pass

        async def mark_complete(self, publication_id):  # pragma: no cover - unused
            pass

        async def find_incomplete(self, older_than):  # pragma: no cover - unused
            return []

        async def archive(self, publication_id):  # pragma: no cover - unused
            pass

        async def delete(self, publication_id):  # pragma: no cover - unused
            pass

        async def count_open(self) -> int:
            await asyncio.sleep(10)
            return 0

        async def count_dead_lettered(self) -> int:
            return 0

    monkeypatch.setattr(doctor_module, "_OUTBOX_HEALTH_TIMEOUT", 0.05)
    make_fake_app({"orders": ""})
    configure(package="fakeapp", outbox="postgres")
    outbox.configure(store=_HangingStore(), serializer=JsonEventSerializer(), start_loop=False)

    report = run_doctor()

    check = _check(report, "outbox health")
    assert check.status == "error"
    assert "timed out" in check.summary.lower()


def test_outbox_health_says_to_run_migrate_for_a_never_migrated_outbox(
    make_fake_app, monkeypatch, tmp_path, caplog: pytest.LogCaptureFixture
) -> None:
    """A database whose outbox table was never created failed the check with
    ``check raised:`` and the driver's message, the SQL statement on three
    more lines, and no word of what to do."""
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_OUTBOX", "postgres")
    monkeypatch.setenv("MODULITH_OUTBOX_URL", f"sqlite+aiosqlite:///{tmp_path / 'empty.db'}")
    make_fake_app({"orders": ""})

    with caplog.at_level(logging.DEBUG, logger="modulith.doctor"):
        result = runner.invoke(app, ["doctor"])

    assert result.exit_code == 1, result.output
    lines = [line for line in result.stdout.splitlines() if "outbox health" in line]
    assert lines == [
        "✗ outbox health — the database is missing a table: OperationalError: "
        "(sqlite3.OperationalError) no such table: event_publications. "
        "Create the tables with `modulith migrate`."
    ]
    assert "[SQL:" not in result.stdout
    assert [r for r in caplog.records if r.exc_info] == []


class _UndefinedTable(Exception):
    sqlstate = "42P01"


@pytest.mark.parametrize(
    ("orig", "missing"),
    [
        (_UndefinedTable('relation "event_publications" does not exist'), True),
        (Exception(1146, "Table 'app.event_publications' doesn't exist"), True),
        (Exception("no such table: event_publications"), True),
        (Exception(1045, "Access denied"), False),
        (Exception("syntax error"), False),
    ],
)
def test_a_missing_table_is_read_from_each_driver_s_answer(orig: Exception, missing: bool) -> None:
    from sqlalchemy.exc import ProgrammingError

    from modulith.doctor import _is_missing_table

    assert _is_missing_table(ProgrammingError("SELECT 1", {}, orig)) is missing
    assert _is_missing_table(RuntimeError("no such table: event_publications")) is False


def test_doctor_cli_passes_with_low_readiness_score(make_fake_app, monkeypatch) -> None:
    """A low readiness score is an informational maturity signal —
    it renders as 'warn' and must not fail the doctor CI gate on its own."""
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app({"orders": "from fakeapp.inventory import thing\n", "inventory": "thing = 1\n"})

    result = runner.invoke(app, ["doctor"])

    assert result.exit_code == 0, result.output
    assert "⚠ process-split readiness" in result.output


# ---------------------------------------------------------------------------
# Actuator token
# ---------------------------------------------------------------------------


def test_actuator_check_ok_for_single_process_topology(make_fake_app) -> None:
    """The actuator proxy only exists under topology='processes' — nothing to
    warn about for the default single-process topology."""
    make_fake_app({"orders": ""})
    configure(package="fakeapp")

    report = run_doctor()

    check = _check(report, "actuator token")
    assert check.status == "ok"


def test_actuator_check_ok_when_mode_is_disabled(make_fake_app) -> None:
    make_fake_app({"orders": ""})
    configure(
        package="fakeapp", topology="processes", broker="testbroker", actuator_mode="disabled"
    )

    report = run_doctor()

    check = _check(report, "actuator token")
    assert check.status == "ok"


def test_actuator_check_ok_when_mode_is_open(make_fake_app) -> None:
    make_fake_app({"orders": ""})
    configure(package="fakeapp", topology="processes", broker="testbroker", actuator_mode="open")

    report = run_doctor()

    check = _check(report, "actuator token")
    assert check.status == "ok"


def test_actuator_check_ok_when_token_is_configured(make_fake_app, monkeypatch) -> None:
    make_fake_app({"orders": ""})
    monkeypatch.setenv("MODULITH_ACTUATOR_TOKEN", "s3cret")
    configure(package="fakeapp", topology="processes", broker="testbroker")

    report = run_doctor()

    check = _check(report, "actuator token")
    assert check.status == "ok"


def test_actuator_check_errors_when_token_mode_has_no_token(make_fake_app, monkeypatch) -> None:
    make_fake_app({"orders": ""})
    monkeypatch.delenv("MODULITH_ACTUATOR_TOKEN", raising=False)
    configure(package="fakeapp", topology="processes", broker="testbroker", actuator_mode="token")

    report = run_doctor()

    check = _check(report, "actuator token")
    assert check.status == "error"
    assert "refuse to start" in check.summary


def test_actuator_check_warns_when_auto_mode_has_no_token(make_fake_app, monkeypatch) -> None:
    """'auto' mode with no token leaves /_modulith/* unmounted under the
    conditions 'modulith run' hits by default (0.0.0.0 bind) — the doctor
    check must name both, since 'refuse to start' would be the wrong fix here
    (the app *starts*; only the actuator proxy is skipped)."""
    make_fake_app({"orders": ""})
    monkeypatch.delenv("MODULITH_ACTUATOR_TOKEN", raising=False)
    configure(package="fakeapp", topology="processes", broker="testbroker")

    report = run_doctor()

    check = _check(report, "actuator token")
    assert check.status == "warn"
    assert "UNMOUNTED" in check.summary
    assert "0.0.0.0" in check.summary


# ---------------------------------------------------------------------------
# Single-host broker
# ---------------------------------------------------------------------------


def test_single_host_broker_ok_for_single_process_topology(make_fake_app) -> None:
    make_fake_app({"orders": ""})
    configure(package="fakeapp")

    report = run_doctor()

    check = _check(report, "single-host broker")
    assert check.status == "ok"


def test_single_host_broker_ok_for_host_independent_broker(make_fake_app, monkeypatch) -> None:
    """A broker scheme that isn't the embedded-sqlite 'database' or 'shm' is
    host-independent — even under a detected container runtime, there is
    nothing to warn about."""
    make_fake_app({"orders": ""})
    monkeypatch.setenv("KUBERNETES_SERVICE_HOST", "10.0.0.1")
    configure(package="fakeapp", topology="processes", broker="testbroker")

    report = run_doctor()

    check = _check(report, "single-host broker")
    assert check.status == "ok"


def test_single_host_broker_warns_for_sqlite_under_kubernetes(
    make_fake_app, monkeypatch, tmp_path
) -> None:
    make_fake_app({"orders": ""})
    monkeypatch.setenv("KUBERNETES_SERVICE_HOST", "10.0.0.1")
    configure(
        package="fakeapp",
        topology="processes",
        broker="database",
        broker_options={"url": f"sqlite+aiosqlite:///{tmp_path}/test.db"},
    )

    report = run_doctor()

    check = _check(report, "single-host broker")
    assert check.status == "warn"


def test_single_host_broker_errors_for_sqlite_under_kubernetes_in_production(
    make_fake_app, monkeypatch, tmp_path
) -> None:
    make_fake_app({"orders": ""})
    monkeypatch.setenv("KUBERNETES_SERVICE_HOST", "10.0.0.1")
    configure(
        package="fakeapp",
        topology="processes",
        broker="database",
        broker_options={"url": f"sqlite+aiosqlite:///{tmp_path}/test.db"},
        production=True,
        outbox="memory",
    )

    report = run_doctor()

    check = _check(report, "single-host broker")
    assert check.status == "error"


def test_single_host_broker_warns_for_sqlite_under_docker_marker(
    make_fake_app, monkeypatch, tmp_path
) -> None:
    from modulith import doctor as doctor_module

    make_fake_app({"orders": ""})
    monkeypatch.delenv("KUBERNETES_SERVICE_HOST", raising=False)
    marker = tmp_path / "dockerenv-marker"
    marker.write_text("")
    monkeypatch.setattr(doctor_module, "_CONTAINER_MARKERS", (marker,))
    monkeypatch.setattr(doctor_module, "_CGROUP_PATH", tmp_path / "no-such-cgroup-file")
    configure(
        package="fakeapp",
        topology="processes",
        broker="database",
        broker_options={"url": f"sqlite+aiosqlite:///{tmp_path}/test.db"},
    )

    report = run_doctor()

    check = _check(report, "single-host broker")
    assert check.status == "warn"


def test_single_host_broker_ok_when_no_container_runtime_detected(
    make_fake_app, monkeypatch, tmp_path
) -> None:
    """Neutralise all three detection sources — env, marker files, and the
    cgroup path — since CI itself may run inside a container and would
    otherwise leak a false positive into this negative test."""
    from modulith import doctor as doctor_module

    make_fake_app({"orders": ""})
    monkeypatch.delenv("KUBERNETES_SERVICE_HOST", raising=False)
    monkeypatch.delenv("MODULITH_CONTAINER_RUNTIME", raising=False)
    monkeypatch.setattr(doctor_module, "_CONTAINER_MARKERS", ())
    monkeypatch.setattr(doctor_module, "_CGROUP_PATH", tmp_path / "no-such-cgroup-file")
    configure(
        package="fakeapp",
        topology="processes",
        broker="database",
        broker_options={"url": f"sqlite+aiosqlite:///{tmp_path}/test.db"},
    )

    report = run_doctor()

    check = _check(report, "single-host broker")
    assert check.status == "ok"


def test_single_host_broker_honors_explicit_container_runtime_override(
    make_fake_app, monkeypatch, tmp_path
) -> None:
    from modulith import doctor as doctor_module

    make_fake_app({"orders": ""})
    monkeypatch.delenv("KUBERNETES_SERVICE_HOST", raising=False)
    monkeypatch.setenv("MODULITH_CONTAINER_RUNTIME", "kubernetes")
    monkeypatch.setattr(doctor_module, "_CONTAINER_MARKERS", ())
    monkeypatch.setattr(doctor_module, "_CGROUP_PATH", tmp_path / "markerless-cgroup-v2")
    configure(
        package="fakeapp",
        topology="processes",
        broker="database",
        broker_options={"url": f"sqlite+aiosqlite:///{tmp_path}/test.db"},
        production=True,
        outbox="memory",
    )

    check = _check(run_doctor(), "single-host broker")

    assert check.status == "error"
    assert "kubernetes" in check.summary


def test_single_host_broker_warns_for_shm_under_container(
    make_fake_app, monkeypatch, tmp_path
) -> None:
    make_fake_app({"orders": ""})
    monkeypatch.setenv("KUBERNETES_SERVICE_HOST", "10.0.0.1")
    configure(
        package="fakeapp",
        topology="processes",
        broker="shm",
        broker_options={"state_dir": str(tmp_path)},
    )

    report = run_doctor()

    check = _check(report, "single-host broker")
    assert check.status == "warn"


# ---------------------------------------------------------------------------
# Redis retention
# ---------------------------------------------------------------------------


def test_redis_retention_ok_when_broker_is_not_redis(make_fake_app) -> None:
    make_fake_app({"orders": ""})
    configure(package="fakeapp")

    report = run_doctor()

    check = _check(report, "redis retention")
    assert check.status == "ok"


def test_redis_retention_ok_for_default_maxlen(make_fake_app) -> None:
    make_fake_app({"orders": ""})
    configure(package="fakeapp", topology="processes", broker="redis-streams")
    _register_fake_redis_broker(_FakeRedisScanClient({}), max_stream_len=10_000)

    report = run_doctor()

    check = _check(report, "redis retention")
    assert check.status == "ok"


def test_redis_retention_warns_for_low_maxlen(make_fake_app) -> None:
    make_fake_app({"orders": ""})
    configure(
        package="fakeapp",
        topology="processes",
        broker="redis-streams",
        broker_options={"max_stream_len": 100},
    )
    _register_fake_redis_broker(_FakeRedisScanClient({}), max_stream_len=100)

    report = run_doctor()

    check = _check(report, "redis retention")
    assert check.status == "warn"
    assert any("reclaim_min_idle_ms=60000" in d for d in check.details)


# ---------------------------------------------------------------------------
# Redis retention — live backlog
# ---------------------------------------------------------------------------


class _FakeRedisScanClient:
    """A minimal async Redis double exposing only the commands the doctor
    issues: PING, SCAN (via ``scan_iter``) to enumerate streams, XINFO GROUPS
    per stream for pending/lag counts and XREVRANGE for its newest entry, always
    an event of the fake app. Mirrors the hand-rolled ``FakeRedis`` convention
    in test_redis_broker.py rather than depending on the (not installed)
    ``fakeredis`` package."""

    def __init__(self, streams: dict[str, list[dict]]) -> None:
        self._streams = streams

    async def ping(self) -> bool:
        return True

    async def xrevrange(self, key: str, count: int) -> list[tuple[bytes, dict[bytes, bytes]]]:
        return [(b"1-0", {b"h:event_type": b"fakeapp.orders.OrderPlaced"})]

    async def scan_iter(self, *, match: str, _type: str = "STREAM"):
        for key in self._streams:
            yield key.encode()

    async def xinfo_groups(self, key: bytes | str) -> list[dict]:
        name = key.decode() if isinstance(key, bytes) else key
        return self._streams[name]

    async def aclose(self) -> None:  # pragma: no cover - broker teardown only
        pass


class _RaisingRedisClient:
    """Simulates a connection lost after the PING."""

    async def ping(self) -> bool:
        return True

    async def scan_iter(self, *, match: str, _type: str = "STREAM"):
        raise ConnectionError("connection refused")
        yield  # pragma: no cover - unreachable; keeps this an async generator

    async def aclose(self) -> None:  # pragma: no cover - broker teardown only
        pass


class _HangingRedisClient:
    """Answers PING only: the first SCAN waits until the doctor's timeout cancels it."""

    async def ping(self) -> bool:
        return True

    async def scan_iter(self, *, match: str, _type: str = "STREAM"):
        await asyncio.sleep(10)
        yield  # pragma: no cover - unreachable; keeps this an async generator

    async def aclose(self) -> None:  # pragma: no cover - broker teardown only
        pass


def _register_fake_redis_broker(
    client, *, max_stream_len: int, stream_prefix: str = "modulith.events"
):
    """Bootstrap, then swap the real redis-streams broker for one wrapping a
    fake client — the real one (built lazily by ``modulith_register_brokers``,
    no eager connection) is harmless but must be replaced to control both
    ``_max_stream_len`` and what the live backlog query sees."""
    from modulith.adapters.redis_broker import RedisStreamsBroker
    from modulith.runtime import _runtime

    _runtime.ensure_bootstrapped()
    registry = _runtime.broker_registry
    assert registry is not None
    registry.unregister("redis-streams")
    broker = RedisStreamsBroker(
        client=client, stream_prefix=stream_prefix, max_stream_len=max_stream_len
    )
    registry.register("redis-streams", broker)
    return broker


def test_redis_retention_live_warns_at_sixty_percent_backlog(make_fake_app) -> None:
    make_fake_app({"orders": ""})
    configure(package="fakeapp", topology="processes", broker="redis-streams")
    client = _FakeRedisScanClient(
        {"modulith.events.orders": [{"name": "modulith", "pending": 600, "lag": 0}]}
    )
    _register_fake_redis_broker(client, max_stream_len=1000)

    report = run_doctor()

    check = _check(report, "redis retention")
    assert check.status == "warn"
    assert any("60%" in d for d in check.details)


def test_redis_retention_live_errors_at_near_full_backlog(make_fake_app) -> None:
    make_fake_app({"orders": ""})
    configure(package="fakeapp", topology="processes", broker="redis-streams")
    client = _FakeRedisScanClient(
        {"modulith.events.orders": [{"name": "modulith", "pending": 950, "lag": 0}]}
    )
    _register_fake_redis_broker(client, max_stream_len=1000)

    report = run_doctor()

    check = _check(report, "redis retention")
    assert check.status == "error"


def test_redis_retention_live_ok_when_query_fails(make_fake_app) -> None:
    """A connection failure during the live check must not fail the doctor
    CI gate on its own — the static maxlen sizing check already ran and
    passed, so the check falls back to that result plus a note."""
    make_fake_app({"orders": ""})
    configure(package="fakeapp", topology="processes", broker="redis-streams")
    _register_fake_redis_broker(_RaisingRedisClient(), max_stream_len=10_000)

    report = run_doctor()

    check = _check(report, "redis retention")
    assert check.status == "ok"
    assert any("skipped" in d for d in check.details)


def test_redis_retention_live_keeps_the_error_text_when_the_query_fails(make_fake_app) -> None:
    """Pins that a non-empty reason is printed as it is; only an empty one is
    replaced by the exception's name."""
    make_fake_app({"orders": ""})
    configure(package="fakeapp", topology="processes", broker="redis-streams")
    _register_fake_redis_broker(_RaisingRedisClient(), max_stream_len=10_000)

    check = _check(run_doctor(), "redis retention")

    assert check.details == ["live backlog check skipped: connection refused"]


def test_redis_retention_live_names_the_timeout_when_the_query_hangs(
    make_fake_app, monkeypatch
) -> None:
    """A timeout exception stringifies to nothing, which left the reason after
    the colon empty."""
    monkeypatch.setattr("modulith.doctor._REDIS_BACKLOG_TIMEOUT", 0.05)
    make_fake_app({"orders": ""})
    configure(package="fakeapp", topology="processes", broker="redis-streams")
    _register_fake_redis_broker(_HangingRedisClient(), max_stream_len=10_000)

    check = _check(run_doctor(), "redis retention")

    assert check.status == "ok"
    assert check.details == ["live backlog check skipped: TimeoutError"]


def test_redis_retention_live_ignores_dead_letter_stream(make_fake_app) -> None:
    """The DLQ stream (``<stream>.dead``) is bounded independently and is
    expected to run near its own cap — counting it against the primary
    stream's backlog would falsely flag every deployment with any dead
    letters at all."""
    make_fake_app({"orders": ""})
    configure(package="fakeapp", topology="processes", broker="redis-streams")
    client = _FakeRedisScanClient(
        {
            "modulith.events.orders": [{"name": "modulith", "pending": 100, "lag": 0}],
            "modulith.events.orders.dead": [{"name": "modulith", "pending": 9500, "lag": 0}],
        }
    )
    _register_fake_redis_broker(client, max_stream_len=10_000)

    report = run_doctor()

    check = _check(report, "redis retention")
    assert check.status == "ok"
