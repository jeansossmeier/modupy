"""Listener registrations must survive the move to a standalone worker."""

from __future__ import annotations

import sys

import pytest
from typer.testing import CliRunner

from modulith import ConfigurationError, configure
from modulith._worker import create_app
from modulith.cli import app

runner = CliRunner()

_CONTRACTS = "class Notice: pass\n"
_HANDLER = """\
from fakeapp.contracts import Notice

async def notify(event: Notice): pass
"""
_LISTENER = "from modulith import listener\n" + _HANDLER.replace(
    "async def", "@listener\nasync def"
)
_MANIFEST = """\
from modulith import declare_module
from . import notify

declare_module(listeners=[notify])
"""
_REGISTER_MAIL_HANDLER = """\
from modulith import listener
from fakeapp.mail import notify
listener(notify)
"""


@pytest.mark.parametrize("flags", [[], ["--force"]])
@pytest.mark.parametrize("factory", [False, True], ids=["router", "routerless-factory"])
def test_extract_checks_listeners_imported_only_by_the_app_entry_point(
    flags, factory, make_fake_app, monkeypatch, tmp_path
):
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    if factory:
        mail = ""
        main = "def app():\n    import fakeapp.mail.handlers\n    return FastAPI()\n"
    else:
        mail = "from fastapi import APIRouter\nrouter = APIRouter()\n"
        main = (
            "from fakeapp.mail import router, handlers\n"
            "app = FastAPI()\napp.include_router(router)\n"
        )
    make_fake_app(
        {"mail": mail},
        extra_files={
            "contracts.py": _CONTRACTS,
            "mail/handlers.py": _LISTENER,
            "main.py": "from fastapi import FastAPI\n" + main,
        },
    )
    output = tmp_path / "services" / "mail-service"

    result = runner.invoke(app, ["extract", "mail", "--output", str(output), *flags])

    assert result.exit_code == 1, result.output
    assert "missing listener registration" in result.stderr
    assert "fakeapp.mail.handlers.notify for fakeapp.contracts.Notice" in result.stderr
    assert "fakeapp.main" not in sys.modules
    assert "fakeapp.mail.handlers" not in sys.modules
    assert not output.parent.exists()


@pytest.mark.parametrize("flags", [[], ["--force"]])
def test_extract_refuses_to_lose_a_listener_only_a_sibling_imported(
    flags, make_fake_app, monkeypatch, tmp_path
):
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app(
        {
            "mail": _LISTENER.replace("notify", "archive"),
            "orders": "import fakeapp.mail.handlers\n",
        },
        extra_files={"contracts.py": _CONTRACTS, "mail/handlers.py": _LISTENER},
    )
    output = tmp_path / "mail-service"

    result = runner.invoke(app, ["extract", "mail", "--output", str(output), *flags])

    assert result.exit_code == 1, result.output
    assert "fakeapp.mail.handlers.notify" in result.stderr
    assert "fakeapp.contracts.Notice" in result.stderr
    assert "archive" not in result.stderr
    assert not output.exists()


@pytest.mark.parametrize(
    ("manifest", "flags", "failure"),
    [(False, [], "missing listener registration"), (True, ["--force"], "not registered")],
)
def test_extract_checks_listeners_with_the_generated_worker_broker(
    manifest, flags, failure, make_fake_app, monkeypatch, tmp_path
):
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.delenv("MODULITH_BROKER", raising=False)
    files = {"contracts.py": _CONTRACTS}
    if manifest:
        files["mail/_manifest.py"] = _MANIFEST
    make_fake_app(
        {
            "mail": _HANDLER
            + "from modulith import listener\n"
            + "from modulith.runtime import _runtime\n"
            + "if _runtime.config.broker != 'shm':\n"
            + "    listener(notify)\n"
        },
        extra_files=files,
    )
    output = tmp_path / "mail-service"

    result = runner.invoke(app, ["extract", "mail", "--output", str(output), *flags])

    assert result.exit_code == 1, result.output
    assert failure in result.stderr
    assert "notify" in result.stderr
    assert not output.exists()


def test_extract_preserves_worker_settings_without_creating_brokers(
    make_fake_app, monkeypatch, tmp_path
):
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_STRICT_BOUNDARIES", "1")
    monkeypatch.setenv("MODULITH_BROKER", "memory")
    make_fake_app(
        {
            "mail": _HANDLER
            + "import os\n"
            + "from modulith import listener\n"
            + "from modulith.runtime import _runtime\n"
            + "if _runtime.config.topology == 'processes':\n"
            + "    assert _runtime.config.broker == 'shm'\n"
            + "    assert os.environ['MODULITH_BROKER'] == ''\n"
            + "    assert not _runtime.broker_registry.schemes()\n"
            + "if _runtime.config.strict_boundaries:\n"
            + "    listener(notify)\n"
        },
        extra_files={"contracts.py": _CONTRACTS, "mail/_manifest.py": _MANIFEST},
    )
    output = tmp_path / "mail-service"

    result = runner.invoke(app, ["extract", "mail", "--output", str(output), "--force"])

    assert result.exit_code == 0, result.output
    assert (output / "fakeapp/mail/_manifest.py").exists()


def test_extract_counts_repeated_registrations_of_the_same_handler(
    make_fake_app, monkeypatch, tmp_path
):
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app(
        {"mail": _LISTENER, "orders": "import fakeapp.mail.extra\n"},
        extra_files={"contracts.py": _CONTRACTS, "mail/extra.py": _REGISTER_MAIL_HANDLER},
    )
    output = tmp_path / "mail-service"

    result = runner.invoke(app, ["extract", "mail", "--output", str(output)])

    assert result.exit_code == 1, result.output
    assert "fakeapp.mail.notify for fakeapp.contracts.Notice" in result.stderr
    assert not output.exists()


def test_extract_keeps_an_explicitly_imported_listener_and_ignores_siblings(
    make_fake_app, monkeypatch, tmp_path
):
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app(
        {"mail": "from .handlers import notify\n", "orders": _LISTENER},
        extra_files={
            "contracts.py": _CONTRACTS,
            "mail/handlers.py": _LISTENER.replace("async def", "def"),
            "mail/_manifest.py": _MANIFEST,
        },
    )
    output = tmp_path / "mail-service"

    result = runner.invoke(app, ["extract", "mail", "--output", str(output)])

    assert result.exit_code == 0, result.output
    assert (output / "fakeapp/mail/handlers.py").exists()


def test_extract_checks_the_manifest_even_when_a_sibling_owns_the_registration(
    make_fake_app, monkeypatch, tmp_path
):
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app(
        {"mail": _HANDLER, "orders": _REGISTER_MAIL_HANDLER},
        extra_files={"contracts.py": _CONTRACTS, "mail/_manifest.py": _MANIFEST},
    )
    output = tmp_path / "mail-service"

    result = runner.invoke(app, ["extract", "mail", "--output", str(output), "--force"])

    assert result.exit_code == 1, result.output
    assert "notify" in result.stderr
    assert "not registered" in result.stderr
    assert not output.exists()


@pytest.mark.parametrize("hosted", ["mail", "orders,mail"])
def test_worker_checks_each_manifest_against_its_own_listeners(hosted, make_fake_app, monkeypatch):
    make_fake_app(
        {"mail": _HANDLER, "orders": _REGISTER_MAIL_HANDLER},
        extra_files={"contracts.py": _CONTRACTS, "mail/_manifest.py": _MANIFEST},
    )
    monkeypatch.setenv("MODULITH_APP_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_MODULE", hosted)
    monkeypatch.setenv("MODULITH_BROKER", "test-noop-broker")

    with pytest.raises(ConfigurationError, match=r"notify.*fakeapp.mail.*not registered"):
        create_app()

    if hosted == "mail":
        assert "fakeapp.orders" not in sys.modules


def test_worker_honours_disabled_manifest_verification(make_fake_app, monkeypatch):
    make_fake_app(
        {"mail": _HANDLER},
        extra_files={"contracts.py": _CONTRACTS, "mail/_manifest.py": _MANIFEST},
    )
    monkeypatch.setenv("MODULITH_APP_PACKAGE", "fakeapp")
    monkeypatch.setenv("MODULITH_MODULE", "mail")
    monkeypatch.setenv("MODULITH_BROKER", "test-noop-broker")
    configure(verify_manifests=False)

    create_app()

    assert "fakeapp.mail._manifest" in sys.modules


def test_extracted_worker_reads_its_own_manifest_setting(make_fake_app, tmp_path, tmp_path_factory):
    make_fake_app(
        {"mail": _HANDLER},
        extra_files={"contracts.py": _CONTRACTS, "mail/_manifest.py": _MANIFEST},
    )
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith]\npackage = "fakeapp"\nverify_manifests = false\n'
    )
    output = tmp_path_factory.mktemp("elsewhere") / "mail-service"

    result = runner.invoke(app, ["extract", "mail", "--output", str(output)])

    assert result.exit_code == 0, result.output
    assert (output / "fakeapp/mail/_manifest.py").exists()


def test_extract_blocks_verification_errors_and_records_forced_ones(
    make_fake_app, monkeypatch, tmp_path
):
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app(
        {
            "mail": "from modulith import publish\nasync def send(event):\n    publish(event)\n",
            "orders": "",
        },
        extra_files={"contracts.py": _CONTRACTS, "mail/handlers.py": _LISTENER},
    )
    output = tmp_path / "mail-service"
    command = ["extract", "mail", "--output", str(output)]

    blocked = runner.invoke(app, command)

    assert blocked.exit_code == 1, blocked.output
    for rule in ("publish-not-awaited", "listener-not-imported"):
        assert rule in blocked.stderr
    assert not output.exists()

    forced = runner.invoke(app, [*command, "--force"])
    assert forced.exit_code == 0, forced.output
    readme = (output / "README.md").read_text()
    assert "[ERROR] publish-not-awaited" in readme
    assert "[ERROR] listener-not-imported" in readme

    other = runner.invoke(app, ["extract", "orders"])
    assert other.exit_code == 0, other.output
