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
    lines = record.getMessage().splitlines()
    assert lines[:3] == [
        "module 'fakeapp.orders' failed to import",
        "Traceback (most recent call last):",
        f'  File "{package / "__init__.py"}", line 1, in <module>',
    ]
    # A library the application called stays, down to where it raised.
    assert "decoder.py" in record.getMessage()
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
