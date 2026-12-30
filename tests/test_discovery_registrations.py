"""Startup, audit and the event inventory must agree about live registrations."""

from __future__ import annotations

import importlib
import json
import sys
from pathlib import Path
from textwrap import indent

import pytest
from typer.testing import CliRunner

from modulith import publish
from modulith.audit import audit_codebase
from modulith.cli import app
from modulith.runtime import _runtime

CONTRACTS = "class Paid: pass\nreceived = []\n"
IMPORTS = "from fakeapp.contracts import Paid, received\nfrom modulith import listener\n"
HANDLER = "async def handle(event: Paid): received.append('delivered')\n"


def _listeners() -> list[tuple[str, str, str, str]]:
    result = CliRunner().invoke(app, ["events", "--json"])
    assert result.exit_code == 0, result.output
    return [
        (site["module"], site["function"], site["status"], site["location"])
        for flow in json.loads(result.stdout)["events"]
        if flow["name"] == "Paid"
        for site in flow["listeners"]
    ]


@pytest.mark.parametrize(
    ("source", "extra"),
    [
        pytest.param(
            "from . import test\n",
            {"tests/test/__init__.py": IMPORTS + "@listener\n" + HANDLER},
            id="nested-production-test",
        ),
        pytest.param(
            "class H:\n    from typing import TYPE_CHECKING as active\n"
            "active = True\nif active:\n" + indent("@listener\n" + HANDLER, "    "),
            {},
            id="class-type-checking",
        ),
        pytest.param(
            "from typing import TYPE_CHECKING as active\nactive = True\nif active:\n"
            + indent("@listener\n" + HANDLER, "    "),
            {},
            id="rebound-type-checking",
        ),
        pytest.param(
            "on = listener\nif __name__:\n" + indent("@on\n" + HANDLER, "    "),
            {},
            id="assigned",
        ),
        pytest.param(
            "from .hooks import on\nif __name__:\n" + indent("@on\n" + HANDLER, "    "),
            {"tests/hooks.py": "from modulith import listener as on\n"},
            id="reexport",
        ),
        pytest.param(
            "from fakeapp.hooks import listener\n@listener(timeout=1)\n" + HANDLER,
            {"hooks.py": "from modulith import listener\n"},
            id="application-reexport",
        ),
        pytest.param(
            HANDLER + "if __name__:\n    listener(timeout=1)(handle)\n",
            {},
            id="configured-call",
        ),
        pytest.param(
            "on = listener(timeout=1)\nif __name__:\n" + indent("@on\n" + HANDLER, "    "),
            {},
            id="assigned-factory",
        ),
        pytest.param(
            HANDLER + "if __name__ == '__main__':\n    pass\nelse:\n    listener(handle)\n",
            {},
            id="direct-call",
        ),
    ],
)
async def test_production_tests_module_delivers_at_startup(
    make_fake_app, tmp_path: Path, source: str, extra: dict[str, str]
) -> None:
    pkg = make_fake_app(
        {"contracts": CONTRACTS, "tests": IMPORTS + source},
        extra_files={
            "tests/test_business.py": "raise AssertionError('pytest file imported')\n",
            **extra,
        },
    )
    _runtime.configure(package=pkg, strict_boundaries=True)
    _runtime.ensure_bootstrapped()
    contracts = importlib.import_module(f"{pkg}.contracts")
    await publish(contracts.Paid())

    assert contracts.received == ["delivered"]
    assert {module.name for module in _runtime.modules} == {"contracts", "tests"}
    assert "tests" in audit_codebase(tmp_path / pkg).proposed_modules
    assert [site[:3] for site in _listeners()] == [("tests", "handle", "registered")]


@pytest.mark.parametrize(
    "source",
    [
        "if __name__ == '__main__':\n" + indent(IMPORTS + "@listener\n" + HANDLER, "    "),
        IMPORTS + "if '__main__' == __name__:\n    listener(object)\n",
        IMPORTS + "while False:\n    listener(object)\n",
        IMPORTS + "for item in ():\n    listener(item)\n",
        IMPORTS + "for item in range(0):\n    listener(item)\n",
        "from unittest.mock import Mock\nmock = Mock()\nmock.listener(object)\n",
        "from unittest.mock import Mock\nfor listener in (Mock(),): listener(object)\n",
        "from modulith import listener\nfrom unittest.mock import MagicMock\n"
        "with MagicMock() as listener: listener(object)\n",
        "from unittest.mock import Mock\nmatch Mock():\n    case listener: listener(object)\n",
        "from fakeapp.cycle import listener\nlistener(object)\n",
        "def listener(fn): return fn\nlistener(object)\n",
        "from modulith import listener as on\non = lambda fn: fn\n@on\ndef fake(): ...\n",
        "from .hooks import listener\nlistener(object)\n",
        "from modulith import listener\non = listener(timeout=1)\n",
        "class Helper:\n    from modulith import listener as on\n",
    ],
)
async def test_real_suite_is_never_imported(make_fake_app, tmp_path: Path, source: str) -> None:
    pkg = make_fake_app(
        {"contracts": CONTRACTS, "tests": source + "raise AssertionError('suite imported')\n"},
        extra_files={
            "tests/test_business.py": "",
            "tests/hooks.py": "def listener(fn): return fn\n",
            "cycle.py": "from .other import listener\n",
            "other.py": "from .cycle import listener\n",
            "tests/test/test_helpers.py": "",
            "tests/test/helpers.py": IMPORTS + "@listener\n" + HANDLER,
        },
    )
    _runtime.configure(package=pkg, strict_boundaries=True)
    _runtime.ensure_bootstrapped()
    contracts = importlib.import_module(f"{pkg}.contracts")
    await publish(contracts.Paid())

    assert contracts.received == []
    assert [module.name for module in _runtime.modules] == ["contracts"]
    assert f"{pkg}.tests" not in sys.modules
    assert "tests" not in audit_codebase(tmp_path / pkg).proposed_modules
    assert _listeners() == []


def test_events_keeps_a_partial_separate_from_an_uncalled_installer(
    make_fake_app, monkeypatch: pytest.MonkeyPatch
) -> None:
    pkg = make_fake_app(
        {
            "contracts": CONTRACTS
            + "from functools import partial\n"
            + "async def notify(event: Paid, *, channel): ...\n"
            + "bound = partial(notify, channel='shared')\n",
            "orders": """\
                from functools import partial
                from fakeapp.contracts import Paid, bound
                from modulith import listener
                async def send(event: Paid, *, channel): ...
                listener(partial(send, channel="orders"))
                listener(bound)
                def install():
                    @listener
                    async def forgotten(event: Paid): ...
                def logged(fn):
                    async def wrapper(event: Paid): await fn(event)
                    return wrapper
                @listener
                @logged
                async def wrapped(event: Paid): ...
                if __name__ == "__main__":
                    @listener
                    async def notify(event: Paid): ...
            """,
        }
    )
    monkeypatch.setenv("MODULITH_PACKAGE", pkg)
    assert sorted(_listeners()) == [
        ("orders", "install.forgotten", "conditional", "fakeapp/orders/__init__.py:9"),
        ("orders", "notify", "conditional", "fakeapp/orders/__init__.py:18"),
        ("orders", "notify", "registered", "fakeapp/orders/__init__.py:6"),
        ("orders", "send", "registered", "fakeapp/orders/__init__.py:5"),
        ("orders", "wrapped", "registered", "fakeapp/orders/__init__.py:15"),
    ]
