"""How ``modulith dev`` and ``modulith run`` start the application and what
they say when they cannot.

Most of these run the command as its own process, since what matters is what a
user sees: the exit status, the message, the server that answers, and what is
left running behind it.
"""

from __future__ import annotations

import os
import signal
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

import pytest
from typer.testing import CliRunner

from modulith.cli import app

from conftest import _free_port

runner = CliRunner()


def _write_project(root: Path, modules: dict[str, str], *, options: str = "") -> Path:
    """A project named ``shop`` with ``main.py`` and one package per module;
    returns the package's folder."""
    package = root / "shop"
    package.mkdir()
    (root / "pyproject.toml").write_text(f'[tool.modulith]\npackage = "shop"\n{options}')
    (package / "__init__.py").write_text("")
    (package / "main.py").write_text(
        "from fastapi import FastAPI\n\napp = FastAPI()\n\n"
        "@app.get('/')\nasync def root() -> str:\n    return 'up'\n"
    )
    for name, source in modules.items():
        (package / name).mkdir()
        (package / name / "__init__.py").write_text(source)
    return package


def _launch(cwd: Path, *args: str) -> subprocess.Popen[str]:
    env = {k: v for k, v in os.environ.items() if not k.startswith(("MODULITH_", "UVICORN_"))}
    return subprocess.Popen(
        [sys.executable, "-m", "modulith.cli", *args],
        cwd=cwd,
        env={**env, "XDG_STATE_HOME": str(cwd / "state"), "PYTHONUNBUFFERED": "1"},
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )


def _get(process: subprocess.Popen[str], url: str) -> str:
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline and process.poll() is None:
        try:
            with urllib.request.urlopen(url, timeout=5) as response:
                body: str = response.read().decode()
                return body
        except (urllib.error.URLError, ConnectionError):
            time.sleep(0.1)
    process.kill()
    pytest.fail(f"no answer from {url}:\n{process.communicate()[0]}")


@pytest.mark.real_process
@pytest.mark.parametrize("command", [["dev", "--no-reload"], ["run", "--host", "127.0.0.1"]])
def test_dev_and_run_find_the_app_from_inside_its_package(command: list[str], tmp_path) -> None:
    """uvicorn looks for the app in the working directory only, while modulith's
    own commands import from the folder of the pyproject.toml above it."""
    package = _write_project(tmp_path, {})
    port = _free_port()

    process = _launch(package, command[0], "shop.main:app", *command[1:], "--port", str(port))
    try:
        assert _get(process, f"http://127.0.0.1:{port}/") == '"up"'
    finally:
        process.terminate()
        process.communicate(timeout=30)


@pytest.mark.parametrize("command", ["dev", "run"])
def test_an_app_the_working_directory_holds_is_still_found_there(
    command: str, tmp_path, monkeypatch
) -> None:
    """In a repository whose pyproject.toml is a level up, the app next to the
    user wins, as it does with uvicorn."""
    _write_project(tmp_path, {})
    backend = tmp_path / "backend"
    (backend / "shop").mkdir(parents=True)
    monkeypatch.chdir(backend)
    argv: list[str] = []
    monkeypatch.setattr(os, "execvp", lambda file, args: argv.extend(args))

    result = runner.invoke(app, [command, "shop.main:app", "--port", str(_free_port())])

    assert result.exit_code == 0, result.output
    assert "--app-dir" not in argv


@pytest.mark.parametrize("command", ["dev", "run"])
def test_a_busy_port_is_named_with_the_option_that_changes_it(
    command: str, tmp_path, monkeypatch
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))
    with socket.socket() as holder:
        holder.bind(("127.0.0.1", 0))
        holder.listen()
        port = holder.getsockname()[1]

        result = runner.invoke(
            app, [command, "shop.main:app", "--host", "127.0.0.1", "--port", str(port)]
        )

    assert result.exit_code == 1
    assert result.stderr == f"error: port {port} is already in use; choose another --port\n"


@pytest.mark.parametrize("command", ["dev", "run"])
def test_an_app_argument_without_an_attribute_is_refused(command: str, monkeypatch) -> None:
    """uvicorn's reloader prints an error for it and then waits for ever."""
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))

    result = runner.invoke(app, [command, "marketplace"])

    assert result.exit_code == 1
    assert result.stderr == (
        "error: invalid app module 'marketplace': expected 'package.module:app', "
        "such as marketplace.main:app\n"
    )


@pytest.mark.parametrize("command", ["dev", "run"])
@pytest.mark.parametrize(
    ("given", "meant"),
    [
        ("myapp/main.py", "myapp.main:app"),
        ("./myapp/main.py:api", "myapp.main:api"),
        ("myapp\\main.py", "myapp.main:app"),
        ("main.py", "main:app"),
    ],
)
def test_a_file_as_the_app_argument_is_answered_with_its_module(
    command: str, given: str, meant: str, monkeypatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(os, "execvp", lambda *a: pytest.fail("must not exec uvicorn"))
    monkeypatch.chdir(tmp_path)
    (tmp_path / "main.py").touch()

    result = runner.invoke(app, [command, given])

    assert result.exit_code == 1
    assert result.stderr.endswith(f"expected 'package.module:app', such as {meant}\n")


@pytest.mark.parametrize(
    "argv",
    [
        ["run", "shop.main:app", "--topology", "sngle"],
        ["run", "shop.main:app", "--log-level", "verbose"],
        ["run", "shop.main:app", "--port", "70000"],
        ["verify", "--mode", "ratchset"],
    ],
)
def test_an_invalid_option_value_is_reported_as_an_error(argv: list[str]) -> None:
    result = runner.invoke(app, argv)

    assert result.exit_code == 1
    assert result.stderr.startswith("error: ")


@pytest.mark.parametrize("command", ["dev", "run"])
def test_help_describes_the_app_argument(command: str) -> None:
    result = runner.invoke(app, [command, "--help"], env={"COLUMNS": "200"})

    assert result.exit_code == 0, result.output
    assert "ASGI app, e.g. 'myapp.main:app'" in result.stdout


@pytest.mark.real_process
@pytest.mark.skipif(os.name != "posix", reason="POSIX signals")
def test_sigterm_while_the_modules_are_imported_leaves_no_process_behind(tmp_path) -> None:
    pid_file = tmp_path / "importing.pid"
    _write_project(
        tmp_path,
        {
            "slow": "import os, pathlib, time\n"
            f"pathlib.Path({str(pid_file)!r}).write_text(str(os.getpid()))\n"
            "time.sleep(60)\n"
        },
        options='broker = "shm"\n',
    )
    process = _launch(
        tmp_path, "run", "shop.main:app", "--topology", "processes", "--port", str(_free_port())
    )
    try:
        deadline = time.monotonic() + 30
        while not (pid_file.exists() and pid_file.read_text()):
            assert time.monotonic() < deadline and process.poll() is None
            time.sleep(0.05)
        importing = int(pid_file.read_text())
        process.terminate()
        process.communicate(timeout=30)
    finally:
        process.kill()

    # As a process with no handler for it ends, for service managers.
    assert process.returncode == -signal.SIGTERM
    with pytest.raises(ProcessLookupError):
        os.kill(importing, signal.SIGKILL)
