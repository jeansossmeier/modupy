"""``modulith`` commands run as a user runs them: one process, in a project folder."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest
import typer.main

from modulith.cli import app

ENV = {
    name: value
    for name, value in os.environ.items()
    if not name.startswith(("MODULITH_", "PYTEST_")) and name not in ("UV", "PYTHONIOENCODING")
}


def _modulith(
    *argv: str, cwd: Path, stdout_encoding: str = "utf-8"
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "modulith", *argv],
        cwd=cwd,
        env={**ENV, "PYTHONIOENCODING": stdout_encoding},
        capture_output=True,
        encoding=stdout_encoding,
        errors="replace",
        timeout=60,
    )


def _project(root: Path, files: dict[str, str]) -> Path:
    """A project at ``root`` with the application ``shop`` and its module ``orders``."""
    files = {
        "pyproject.toml": '[project]\nname = "shop"\nversion = "0"\n',
        "shop/__init__.py": "",
        "shop/orders/__init__.py": "",
        **files,
    }
    for name, source in files.items():
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(source, encoding="utf-8")
    return root


# `dev` ends here because the application module does not exist.
_DEV = ("dev", "shop.missing:app", "--no-reload")


@pytest.mark.parametrize("encoding", ["cp1252", "ascii"])
def test_no_command_fails_on_a_stdout_without_check_marks_and_arrows(
    encoding: str, tmp_path: Path
) -> None:
    """A pipe on Windows is cp1252, and one in a container without a locale is ASCII."""
    _project(tmp_path, {})
    for argv in (
        ["verify"],
        ["verify", "--mode", "ratchet", "--update-baseline"],
        ["doctor"],
        ["info"],
        ["docs"],
        ["audit"],
        ["add", "module", "billing"],
        ["init", "bakery"],
        ["skill", "install"],
        ["--help"],
        ["dev", "--help"],
        list(_DEV),
    ):
        result = _modulith(*argv, cwd=tmp_path, stdout_encoding=encoding)

        assert "UnicodeEncodeError" not in result.stderr, argv
        if argv == list(_DEV):
            assert "shop.missing:app on http" in result.stdout, result.stderr
        else:
            assert result.returncode == 0, (argv, result.stdout + result.stderr)


@pytest.mark.parametrize("command", ["verify", "doctor", "info", "docs"])
@pytest.mark.parametrize(
    ("call", "shown"),
    [
        ("sys.exit()", "SystemExit()"),
        ("sys.exit(0)", "SystemExit(0)"),
        ("sys.exit(3)", "SystemExit(3)"),
    ],
)
def test_a_module_that_exits_on_import_fails_the_command_with_a_message(
    command: str, call: str, shown: str, tmp_path: Path
) -> None:
    """`modulith verify` exited 0 in silence, which CI reads as a clean run."""
    _project(tmp_path, {"shop/orders/__init__.py": f"import sys\n\n{call}\n"})

    result = _modulith(command, cwd=tmp_path)

    module = tmp_path / "shop" / "orders" / "__init__.py"
    assert result.returncode == 1
    assert (
        "error: module discovery recorded import failure(s):\n"
        f"  - module 'shop.orders' failed to import: {shown}: "
        f"it calls sys.exit() when it is imported ({module}:3)\n"
    ) in result.stderr


def test_dev_names_the_module_that_exits_on_import_and_goes_on(tmp_path: Path) -> None:
    _project(tmp_path, {"shop/orders/__init__.py": "raise SystemExit(0)\n"})

    result = _modulith(*_DEV, cwd=tmp_path)

    assert "boundary check skipped (module discovery recorded import failure(s)" in result.stderr
    assert "module 'shop.orders' failed to import: SystemExit(0)" in result.stderr
    assert "modulith dev " in result.stdout


@pytest.mark.parametrize("command", ["verify", "doctor", "info", "docs"])
def test_a_command_above_the_project_names_the_folder_to_run_it_from(
    command: str, tmp_path: Path
) -> None:
    _project(tmp_path / "shop", {})
    # The folder above has a pyproject.toml too, as in a repository of several projects.
    (tmp_path / "pyproject.toml").write_text('[tool.modulith]\npackage = "shop"\n', "utf-8")

    result = _modulith(command, cwd=tmp_path)

    folder = tmp_path / "shop"
    assert result.returncode == 1
    assert (
        f"'shop' here is the project folder {folder}, not the package inside it. "
        f"Run this from {folder}."
    ) in result.stderr


@pytest.mark.parametrize("command", ["verify", "doctor", "info", "docs"])
def test_a_command_without_a_project_says_where_to_run_it_or_how_to_start_one(
    command: str, tmp_path: Path
) -> None:
    result = _modulith(command, cwd=tmp_path)

    assert result.returncode == 1
    assert result.stderr == (
        "error: could not determine the application package. There is no pyproject.toml here or "
        "above: run this in your project's directory, start a project with `modulith init "
        "myapp`, or set the MODULITH_PACKAGE environment variable.\n"
    )


@pytest.mark.parametrize("command", ["verify", "doctor", "info", "docs"])
def test_an_import_error_shows_one_traceback_that_starts_in_the_application(
    command: str, tmp_path: Path
) -> None:
    _project(
        tmp_path,
        {
            "shop/orders/__init__.py": "from shop.orders import service\n",
            "shop/orders/service.py": "import not_installed\n",
        },
    )

    result = _modulith(command, cwd=tmp_path)

    orders = tmp_path / "shop" / "orders"
    assert result.returncode == 1
    assert result.stderr.count("Traceback (most recent call last):") == 1
    first_frame = result.stderr.split("Traceback (most recent call last):\n")[1].splitlines()[0]
    assert first_frame == f'  File "{orders / "__init__.py"}", line 1, in <module>'
    assert (
        "ModuleNotFoundError: No module named 'not_installed' "
        f"({orders / 'service.py'}:1)" in result.stderr
    )


def test_dev_shows_an_import_error_once_without_its_traceback(tmp_path: Path) -> None:
    """The server imports the module again and prints the traceback itself."""
    _project(tmp_path, {"shop/orders/__init__.py": "import not_installed\n"})

    result = _modulith(*_DEV, cwd=tmp_path)

    assert "Traceback" not in result.stderr
    assert result.stderr.count("No module named 'not_installed'") == 1


_LISTENER_FILE = """\
from modulith import listener


@listener
async def ship(event: object) -> None: ...
"""


def test_dev_and_verify_report_a_listener_nothing_imports(tmp_path: Path) -> None:
    _project(tmp_path, {"shop/orders/handlers.py": _LISTENER_FILE})
    line = "nothing imports shop/orders/handlers.py, so its listener never runs"

    dev = _modulith(*_DEV, cwd=tmp_path)
    verify = _modulith("verify", cwd=tmp_path)

    assert line in dev.stderr
    assert "modulith dev " in dev.stdout
    assert verify.returncode == 1
    assert line in verify.stdout


def test_commands_find_a_package_in_src_that_is_not_installed(tmp_path: Path) -> None:
    for name, source in {
        "pyproject.toml": '[project]\nname = "shop"\nversion = "0"\n',
        "src/shop/__init__.py": "",
        "src/shop/orders/__init__.py": "from shop.billing import _rate\n",
        "src/shop/billing/__init__.py": "_rate = 1\n",
    }.items():
        path = tmp_path / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(source, encoding="utf-8")

    verify = _modulith("verify", cwd=tmp_path)
    assert verify.returncode == 1
    assert "orders imports _rate from billing" in verify.stdout + verify.stderr

    for argv in (["info"], ["docs"], ["doctor"]):
        result = _modulith(*argv, cwd=tmp_path)
        assert "could not import" not in result.stderr, argv
        assert result.returncode == (1 if argv == ["doctor"] else 0), (argv, result.stderr)
    assert "orders" in _modulith("info", cwd=tmp_path / "src").stdout


def test_docs_takes_output_as_the_other_writing_commands_do(tmp_path: Path) -> None:
    _project(tmp_path, {})

    result = _modulith("docs", "--output", "out", cwd=tmp_path)

    assert result.returncode == 0, result.stderr
    assert (tmp_path / "out" / "modules" / "orders.md").is_file()
    assert not (tmp_path / "docs").exists()


@pytest.mark.parametrize(
    "command",
    ["verify", "docs", "info", "doctor", "audit", "init", "add module", "skill install"],
)
def test_every_option_and_argument_has_a_help_text(command: str) -> None:
    group = typer.main.get_command(app)
    for part in command.split():
        group = group.commands[part]  # type: ignore[attr-defined]

    assert [p.name for p in group.params if not getattr(p, "help", None)] == []
