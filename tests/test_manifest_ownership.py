"""A manifest describes the registrations available to its own worker."""

from __future__ import annotations

import importlib

import pytest

from modulith import ConfigurationError, bootstrap, configure
from modulith._worker import _bootstrap_worker, _load_worker_modules
from modulith.doctor import run_doctor
from modulith.runtime import _runtime

_CONTRACTS = """
from dataclasses import dataclass

class Placed: pass

calls = []
async def notify(event: Placed):
    calls.append("helper")

@dataclass
class Notifier:
    async def __call__(self, event: Placed):
        calls.append("instance")

    async def send(self, event: Placed):
        calls.append("method")
"""


@pytest.mark.parametrize("path", ["bootstrap", "doctor", "worker"])
def test_sibling_registration_cannot_satisfy_manifest(make_fake_app, path):
    make_fake_app(
        {
            "contracts": _CONTRACTS,
            "orders": """
                from modulith import listener
                from fakeapp.contracts import notify
                listener(notify)
            """,
            "billing": "",
        },
        extra_files={
            "billing/_manifest.py": """
                from modulith import declare_module
                from fakeapp.contracts import notify
                declare_module(listeners=[notify])
            """,
        },
    )
    if path == "doctor":
        configure(package="fakeapp", verify_manifests=False)
        report = run_doctor()
        check = next(c for c in report.checks if c.name == "listener registration")
        assert check.status == "error"
        assert "notify" in check.details[0] and "fakeapp.billing" in check.details[0]
    elif path == "worker":
        _bootstrap_worker("fakeapp")
        with pytest.raises(ConfigurationError, match=r"notify.*fakeapp\.billing"):
            _load_worker_modules("fakeapp", ["orders", "billing"])
    else:
        configure(package="fakeapp")
        with pytest.raises(ConfigurationError, match=r"notify.*fakeapp\.billing"):
            bootstrap()


@pytest.mark.parametrize("names", [(), ("billing",), ("billing", "orders"), ("orders", "billing")])
@pytest.mark.parametrize("root_import", [False, True])
def test_shared_import_ownership_matches_discovery(make_fake_app, names, root_import):
    make_fake_app(
        {"contracts": _CONTRACTS, "billing": "", "orders": "import fakeapp.shared"},
        extra_files={
            "__init__.py": "import fakeapp.shared" if root_import else "",
            "shared.py": """
                from modulith import listener
                from fakeapp.contracts import Placed

                @listener
                async def handle(event: Placed): pass
            """,
            "billing/_manifest.py": """
                from modulith import declare_module
                from fakeapp.shared import handle
                declare_module(listeners=[handle])
            """,
        },
    )

    def load():
        if names:
            _bootstrap_worker("fakeapp")
            modules = _load_worker_modules("fakeapp", list(names))
            assert [m.__name__ for m in modules] == [f"fakeapp.{name}" for name in names]
        else:
            configure(package="fakeapp")
            bootstrap()

    if root_import:
        with pytest.raises(ConfigurationError, match=r"handle.*fakeapp\.billing"):
            load()
    else:
        load()
        shared = importlib.import_module("fakeapp.shared")
        assert _runtime._listener_owners[shared.handle] == "fakeapp.billing"


@pytest.mark.parametrize("worker", [True, False])
@pytest.mark.parametrize("module", ["billing", "orders"])
def test_registration_imported_via_contracts_has_the_same_owner(make_fake_app, worker, module):
    make_fake_app(
        {module: "", "contracts": _CONTRACTS + "\nfrom fakeapp.shared import handle\n"},
        extra_files={
            "shared.py": """
                from modulith import listener
                from fakeapp.contracts import Placed
                @listener
                async def handle(event: Placed): pass
            """,
            f"{module}/_manifest.py": """
                from modulith import declare_module
                from fakeapp.contracts import handle
                declare_module(listeners=[handle])
            """,
        },
    )

    def load():
        if worker:
            _bootstrap_worker("fakeapp")
            _load_worker_modules("fakeapp", [module])
        else:
            configure(package="fakeapp")
            bootstrap()

    if module == "orders":
        # Contracts is itself a package, so discovery imports it before orders.
        with pytest.raises(ConfigurationError, match=r"handle.*fakeapp\.orders"):
            load()
    else:
        load()
        handle = importlib.import_module("fakeapp.shared").handle
        assert _runtime._listener_owners[handle] == "fakeapp.billing"


@pytest.mark.parametrize("mode", ["discovery", "preimport", "worker"])
@pytest.mark.parametrize("declared", ["notify, notify.send", ""])
async def test_manifest_accepts_unhashable_callable_and_fresh_method_lookup(
    make_fake_app, mode, declared
):
    make_fake_app(
        {
            "contracts": _CONTRACTS,
            "orders": """
                from modulith import listener
                from fakeapp.contracts import Notifier
                notify = Notifier()
                listener(notify)
                listener(notify.send)
            """,
        },
        extra_files={
            "orders/_manifest.py": f"""
                from modulith import declare_module
                from . import notify
                declare_module(owns_tables=["orders"], listeners=[{declared}])
            """,
        },
    )
    if mode == "worker":
        _bootstrap_worker("fakeapp")
        _load_worker_modules("fakeapp", ["orders"])
    else:
        if mode == "preimport":
            importlib.import_module("fakeapp.orders")
        configure(package="fakeapp")
        bootstrap()
    contracts = importlib.import_module("fakeapp.contracts")
    assert _runtime.event_bus is not None
    await _runtime.event_bus.publish(contracts.Placed())
    assert sorted(contracts.calls) == ["instance", "method"]


@pytest.mark.parametrize("target", ["Notifier()", "Notifier().send"])
def test_equal_callable_is_not_the_registered_instance(make_fake_app, target):
    make_fake_app(
        {
            "contracts": _CONTRACTS,
            "orders": """
                from modulith import listener
                from fakeapp.contracts import Notifier
                notify = Notifier()
                listener(notify)
                listener(notify.send)
            """,
        },
        extra_files={
            "orders/_manifest.py": f"""
                from modulith import declare_module
                from fakeapp.contracts import Notifier
                declare_module(listeners=[{target}])
            """,
        },
    )
    configure(package="fakeapp")
    with pytest.raises(ConfigurationError, match="not registered against the event bus"):
        bootstrap()
