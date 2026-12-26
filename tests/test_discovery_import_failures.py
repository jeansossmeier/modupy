"""Broken module / manifest imports must not be silent.

Covers three failure modes of modulith/builtin/discovery.py:

* The discover hook's "never raises" contract must hold for ANY exception
  raised by the top-level application package, not just ImportError.
* A module whose own package fails to import must fail bootstrap loudly
  instead of being reported as a healthy discovered module with its
  listeners silently missing.
* A module whose ``_manifest.py`` raises during import must fail bootstrap
  loudly instead of being silently exempted from the very manifest
  verification that is documented to catch failed imports.
"""

from __future__ import annotations

import asyncio
import logging
import os
import subprocess
import sys
from pathlib import Path

import pytest

from modulith import ConfigurationError
from modulith import manifest as manifest_module


def _run(coro):
    """Drive a coroutine on a private loop without touching the policy loop.

    ``asyncio.run`` calls ``set_event_loop(None)`` on exit, which breaks
    older tests in the same session that still rely on
    ``asyncio.get_event_loop()``.
    """
    loop = asyncio.new_event_loop()
    try:
        return loop.run_until_complete(coro)
    finally:
        loop.close()


@pytest.fixture(autouse=True)
def reset_manifests():
    """Ensure the manifest registry is clean around each test."""
    manifest_module._reset_for_testing()
    yield
    manifest_module._reset_for_testing()


# ---------------------------------------------------------------------------
# The application package's OWN import failure fails loud. Returning an
# empty module list instead made verify/doctor exit 0 — CI-green — on an
# unimportable application package.
# ---------------------------------------------------------------------------


def test_app_package_import_failure_raises_configuration_error(
    make_fake_app,
) -> None:
    """A bug in the application package's own __init__ must fail
    discovery loudly (ConfigurationError, original exception chained as the
    cause) — not degrade to '0 modules discovered', which turned an
    unimportable app into a green `modulith verify`. Treatment is uniform:
    NameError and ImportError are handled the SAME way; the raw exception
    never propagates untyped out of the hook."""
    from modulith.builtin.discovery import modulith_discover_modules

    pkg = make_fake_app(
        {},
        package_name="buggyrootapp",
        extra_files={"__init__.py": "raise NameError('oops, a real bug in app init')\n"},
    )

    with pytest.raises(ConfigurationError, match="buggyrootapp") as excinfo:
        modulith_discover_modules(pkg)
    # The real traceback cause is preserved for diagnosis.
    assert isinstance(excinfo.value.__cause__, NameError)


def test_missing_app_package_raises_configuration_error() -> None:
    """A package that cannot be found at all (typo'd name, wrong
    cwd) is the same fatal misconfiguration as a broken __init__."""
    from modulith.builtin.discovery import modulith_discover_modules

    with pytest.raises(ConfigurationError, match="w3_no_such_ghost_pkg"):
        modulith_discover_modules("w3_no_such_ghost_pkg")


# ---------------------------------------------------------------------------
# Module package import failure fails bootstrap loudly
# ---------------------------------------------------------------------------


def test_broken_module_package_fails_bootstrap(make_fake_app) -> None:
    """A module whose __init__ raises used to be recorded as a
    healthy discovered module while its listeners silently never
    registered — bootstrap succeeded with only a log line. SPEC promises
    startup fails with a clear error when a module fails to import."""
    from modulith import configure, publish

    make_fake_app({"orders": "raise RuntimeError('simulated bug: module fails to import')\n"})
    configure(package="fakeapp")

    with pytest.raises(ConfigurationError, match="failed to import"):
        _run(publish(object()))  # triggers bootstrap


def test_an_import_error_is_shown_from_the_applications_first_frame(
    make_fake_app, caplog: pytest.LogCaptureFixture, tmp_path
) -> None:
    """The frames of the import system and of discovery itself hid the two lines
    that say what to fix, and the message named neither file nor line."""
    from modulith import bootstrap, configure

    make_fake_app(
        {"orders": "from fakeapp.orders import service\n"},
        extra_files={"orders/service.py": "import json\n\njson.loads('{')\n"},
    )
    configure(package="fakeapp")

    with pytest.raises(ConfigurationError) as caught:
        bootstrap()

    package = tmp_path / "fakeapp" / "orders"
    message = "Expecting property name enclosed in double quotes: line 1 column 2 (char 1)"
    assert (
        f"  - module 'fakeapp.orders' failed to import: JSONDecodeError: {message} "
        f"({package / 'service.py'}:3)\n"
    ) in str(caught.value)
    [record] = [r for r in caplog.records if r.levelname == "ERROR"]
    assert record.getMessage().startswith("module 'fakeapp.orders' failed to import")
    lines = logging.Formatter().formatException(record.exc_info).splitlines()  # type: ignore[arg-type]
    assert lines[:2] == [
        "Traceback (most recent call last):",
        f'  File "{package / "__init__.py"}", line 1, in <module>',
    ]
    # A library the application called stays, down to where it raised.
    assert any("decoder.py" in line for line in lines)
    assert lines[-1].endswith(message)


def test_a_syntax_error_names_its_own_file_and_line(make_fake_app, tmp_path) -> None:
    from modulith import bootstrap, configure

    make_fake_app({"orders": "x = 1\ndef broken(:\n"})
    configure(package="fakeapp")

    with pytest.raises(ConfigurationError) as caught:
        bootstrap()

    path = tmp_path / "fakeapp" / "orders" / "__init__.py"
    assert f"SyntaxError: invalid syntax ({path}:2)" in str(caught.value)


def test_broken_module_does_not_abort_healthy_sibling_discovery(make_fake_app) -> None:
    """Companion to the broken-package case: the loud failure is aggregated
    AFTER the walk — the healthy sibling module is still imported before
    bootstrap fails, and the error names the broken module."""
    import sys as _sys

    from modulith import configure, publish

    pkg = make_fake_app(
        {
            "good": "value = 1\n",
            "broken": "raise RuntimeError('boom at import time')\n",
        }
    )
    configure(package=pkg)

    with pytest.raises(ConfigurationError, match=f"{pkg}.broken"):
        _run(publish(object()))
    assert f"{pkg}.good" in _sys.modules


# ---------------------------------------------------------------------------
# _manifest.py import failure fails bootstrap loudly
# ---------------------------------------------------------------------------


def test_broken_manifest_file_fails_bootstrap(make_fake_app) -> None:
    """A _manifest.py that raises before declare_module() used to
    leave the module absent from the manifest registry, so verification —
    documented to catch exactly 'module silently failed to import' — never
    ran for it and bootstrap succeeded."""
    from modulith import configure, publish

    make_fake_app(
        {"orders": "value = 1\n"},
        extra_files={
            "orders/_manifest.py": "raise RuntimeError('simulated bug inside _manifest.py')\n"
        },
    )
    configure(package="fakeapp")

    with pytest.raises(ConfigurationError, match="_manifest"):
        _run(publish(object()))


# ---------------------------------------------------------------------------
# sys.exit() on import is a failure of the module, not an order to the command
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("file", ["__init__.py", "payments/__init__.py", "payments/_manifest.py"])
def test_sys_exit_on_import_is_an_import_failure(make_fake_app, file: str) -> None:
    """A leftover ``main(); sys.exit()`` used to end `modulith verify` with exit
    code 0 and no output, which a CI gate reads as a clean project."""
    from typer.testing import CliRunner

    from modulith import cli, configure

    pkg = make_fake_app({"payments": "", "orders": ""}, extra_files={file: "raise SystemExit"})
    configure(package=pkg)

    result = CliRunner().invoke(cli.app, ["verify"])

    assert result.exit_code == 1, result.output
    broken = f"{pkg}.payments" if "payments" in file else pkg
    assert f"{broken}" in result.stderr
    assert "calls sys.exit() when it is imported" in result.stderr


@pytest.mark.parametrize(
    ("source", "first_line"),
    [
        ("import missing_library\n", ", line 1, in <module>\n    import missing_library"),
        ("def broken(:\n", ", line 1\n    def broken(:"),
    ],
)
@pytest.mark.parametrize("file", ["__init__.py", "_manifest.py"])
def test_the_traceback_of_a_module_starts_in_the_application(
    make_fake_app, caplog, source: str, first_line: str, file: str
) -> None:
    from modulith import configure, publish

    configure(package=make_fake_app({"broken": ""}, extra_files={f"broken/{file}": source}))

    with pytest.raises(ConfigurationError):
        _run(publish(object()))

    traceback = caplog.text.split("failed to import", 1)[1]
    assert first_line in traceback
    assert traceback.count('  File "') == 1, traceback


def test_inspection_that_ends_early_is_an_error(make_fake_app, capsys) -> None:
    """The child that inspects the application for `modulith run` can end with code
    0 and no report, which reached the user as a FileNotFoundError traceback."""
    import typer

    from modulith import cli

    pkg = make_fake_app({"payments": "import os\nos._exit(0)\n"})

    with pytest.raises(typer.Exit) as stopped:
        cli._inspect_application(
            pkg, app_module=f"{pkg}.main:app", log_level="error", verify_warn=False, isolate=None
        )

    assert stopped.value.exit_code == 1
    assert "error: inspecting package 'fakeapp' ended without a report" in capsys.readouterr().err


_HEARD = """
from dataclasses import dataclass
from modulith import event, listener

@event
@dataclass(frozen=True)
class OrderPlaced:
    order_id: str

@listener
async def on_placed(event: OrderPlaced) -> None: ...
"""
_STORE = """
from modulith.serializers import JsonEventSerializer
from modulith.builtin import outbox
outbox.configure(object(), JsonEventSerializer(), start_loop=False)
"""


@pytest.mark.parametrize(
    ("settings", "refusal"),
    [
        (
            'outbox = "postgres"\n',
            "error: outbox is 'postgres' and no outbox_url is set, so no worker starts",
        ),
        (
            'broker = "kafka"\n',
            "error: nothing installed delivers broker = 'kafka', so no worker with a listener "
            "starts (orders). modupy ships 'shm', 'database' and 'redis-streams'.",
        ),
        (
            'subscription_source = "config"\n[tool.modulith.subscriptions]\norders = ["a::b"]\n',
            "error: the worker of 'orders' cannot start: ",
        ),
    ],
)
def test_a_deployment_whose_workers_cannot_start_is_refused_before_any_does(
    make_fake_app, tmp_path, monkeypatch, settings: str, refusal: str
) -> None:
    """Each worker would exit as it starts, and be started again until the supervisor gives up."""
    from typer.testing import CliRunner

    from modulith import cli
    from modulith.runtime import _runtime

    pkg = make_fake_app({"orders": _HEARD, "stock": ""}, extra_files={"main.py": ""})
    project = tmp_path / "pyproject.toml"
    project.write_text(f'[tool.modulith]\npackage = "{pkg}"\ntopology = "processes"\n{settings}')
    monkeypatch.setattr(
        "modulith.supervisor.run_supervised", lambda *a, **k: pytest.fail("the workers started")
    )
    runner = CliRunner()

    started = runner.invoke(cli.app, ["run", f"{pkg}.main:app"])
    _runtime._reset_for_testing()
    diagnosed = runner.invoke(cli.app, ["doctor"])

    assert (started.exit_code, diagnosed.exit_code) == (1, 1), started.output + diagnosed.output
    assert refusal in started.stderr
    assert "Traceback" not in started.output


@pytest.mark.parametrize("auto_discover", ["true", "false"])
def test_a_store_bound_while_a_module_is_imported_is_no_reason_to_refuse(
    make_fake_app, tmp_path, monkeypatch, auto_discover: str
) -> None:
    from typer.testing import CliRunner

    from modulith import cli

    pkg = make_fake_app({"orders": _HEARD + _STORE}, extra_files={"main.py": ""})
    (tmp_path / "pyproject.toml").write_text(
        f'[tool.modulith]\npackage = "{pkg}"\ntopology = "processes"\nbroker = "shm"\n'
        f'outbox = "postgres"\nauto_discover = {auto_discover}\n'
    )
    started: list[object] = []

    async def run_supervised(specs, *args, **kwargs):
        started.extend(specs)

    monkeypatch.setattr("modulith.supervisor.run_supervised", run_supervised)

    result = CliRunner().invoke(cli.app, ["run", f"{pkg}.main:app"])

    assert result.exit_code == 0, result.output
    assert len(started) == 1


def test_modules_that_only_have_a_manifest_start_without_an_installed_broker(
    make_fake_app, tmp_path, monkeypatch
) -> None:
    """Their workers consume nothing, so they serve HTTP whatever ``broker`` says."""
    from typer.testing import CliRunner

    from modulith import cli

    event_only = _HEARD.partition("@listener")[0]
    pkg = make_fake_app(
        {"contracts": event_only, "orders": "from fakeapp.contracts import OrderPlaced\n"},
        extra_files={
            "main.py": "",
            "orders/_manifest.py": """
                from modulith import declare_module

                declare_module(publishes=("OrderPlaced",))
            """,
        },
    )
    (tmp_path / "pyproject.toml").write_text(
        f'[tool.modulith]\npackage = "{pkg}"\ntopology = "processes"\nbroker = "kafka"\n'
    )
    started: list[object] = []

    async def run_supervised(specs, *args, **kwargs):
        started.extend(specs)

    monkeypatch.setattr("modulith.supervisor.run_supervised", run_supervised)

    result = CliRunner().invoke(cli.app, ["run", f"{pkg}.main:app"])

    assert result.exit_code == 0, result.output
    assert len(started) == 1


# ---------------------------------------------------------------------------
# Commands that report on the modules see them with auto_discover off
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("command", "exit_code", "expected"),
    [
        (["verify"], 1, "no-internal-imports"),
        (["doctor"], 1, "1 violation(s)"),
        (["info"], 0, "- orders"),
        (["docs", "--output-dir", "out"], 0, "modules/orders.md"),
        (["extract", "orders", "--output", "svc"], 1, "extraction blocked"),
        (["openapi"], 0, "wrote OpenAPI for 1 module(s)"),
    ],
    ids=lambda value: value[0] if isinstance(value, list) else "",
)
def test_commands_see_the_modules_with_auto_discover_off(
    make_fake_app, monkeypatch, command: list[str], exit_code: int, expected: str
) -> None:
    """``auto_discover = false`` is about the application's startup. `verify` used to
    check nothing under it and report a clean project."""
    from typer.testing import CliRunner

    from modulith import cli, configure

    pkg = make_fake_app(
        {
            "orders": "from fastapi import APIRouter\nrouter = APIRouter()\n",
            "inventory": "",
        },
        extra_files={
            "orders/bad.py": "from fakeapp.inventory import _x\n",
            "inventory/_x.py": "",
        },
    )
    monkeypatch.setenv("MODULITH_AUTO_DISCOVER", "false")
    configure(package=pkg)

    result = CliRunner().invoke(cli.app, command)

    assert expected in result.output, result.output
    assert result.exit_code == exit_code, result.output


@pytest.mark.parametrize("wrong", ["shopp", "shop.api", "my-shop", "./shop", ""])
def test_a_wrong_package_name_is_one_line_that_lists_the_packages_there_are(
    tmp_path: Path, wrong: str
) -> None:
    (tmp_path / "pyproject.toml").write_text(f'[tool.modulith]\npackage = "{wrong}"\n')
    for package in ("shop", "tests"):
        (tmp_path / package).mkdir()
        (tmp_path / package / "__init__.py").write_text("")
    env = {k: v for k, v in os.environ.items() if not k.startswith("MODULITH_")}

    result = subprocess.run(
        [sys.executable, "-m", "modulith", "info"],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )

    assert result.returncode == 1
    (line,) = result.stderr.splitlines()
    assert line.startswith(f"error: the application package {wrong!r} failed to import (")
    assert line.endswith(f"Packages in {tmp_path}: shop.")
