"""The CLI on a stdout that cannot encode every character, the default for a pipe on Windows."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest


@pytest.fixture
def project(tmp_path: Path) -> Path:
    for name in ("orders", "billing"):
        (tmp_path / "shop" / name).mkdir(parents=True)
        (tmp_path / "shop" / name / "__init__.py").write_text("", encoding="utf-8")
    (tmp_path / "shop" / "__init__.py").write_text("", encoding="utf-8")
    (tmp_path / "pyproject.toml").write_text(
        '[tool.modulith]\npackage = "shop"\n', encoding="utf-8"
    )
    return tmp_path


def _run(project: Path, *args: str, encoding: str) -> subprocess.CompletedProcess[bytes]:
    env = {k: v for k, v in os.environ.items() if not k.startswith("MODULITH_")}
    return subprocess.run(
        [sys.executable, "-m", "modulith", *args],
        cwd=project,
        env={**env, "PYTHONIOENCODING": encoding, "PYTHONUTF8": "0"},
        capture_output=True,
        timeout=60,
    )


@pytest.mark.parametrize("encoding", ["cp1252", "latin-1", "ascii"])
@pytest.mark.parametrize(
    "command", [("verify",), ("doctor",), ("info",), ("run", "--help"), ("dev", "--help")]
)
def test_commands_work_when_stdout_is_not_utf_8(
    project: Path, command: tuple[str, ...], encoding: str
) -> None:
    result = _run(project, *command, encoding=encoding)

    assert result.returncode == 0, result.stderr.decode(encoding, "replace")
    assert result.stdout
    assert b"Traceback" not in result.stderr


def test_the_marks_of_a_report_stay_apart_where_they_cannot_be_encoded(project: Path) -> None:
    (project / "shop" / "orders" / "api.py").write_text(
        "from shop.billing._secret import x\n", encoding="utf-8"
    )

    result = _run(project, "doctor", encoding="cp1252")

    assert result.returncode == 1
    lines = result.stdout.decode("cp1252").splitlines()
    assert any(line.startswith("[x] boundary health") for line in lines), lines
    assert any(line.startswith("[ok] modules") for line in lines), lines


def test_a_name_in_another_script_is_escaped_and_not_lost(project: Path) -> None:
    (project / "shop" / "заказы").mkdir()
    (project / "shop" / "заказы" / "__init__.py").write_text("", encoding="utf-8")

    result = _run(project, "info", encoding="cp1252")

    assert result.returncode == 0, result.stderr
    assert "заказы".encode("ascii", "backslashreplace") in result.stdout
