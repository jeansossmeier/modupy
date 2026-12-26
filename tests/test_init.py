"""Tests for `modulith init` and `modulith add module` — writing the starter project."""

from __future__ import annotations

import importlib.util
import os
import re
import shutil
import subprocess
import sys
import tomllib
from pathlib import Path
from typing import Any

import pytest
import yaml
from typer.testing import CliRunner

from modulith.cli import app
from modulith.runtime import _runtime

runner = CliRunner()

REPO = Path(__file__).resolve().parent.parent
QUICKSTART = REPO / "examples" / "quickstart"
ENV = {
    name: value
    for name, value in os.environ.items()
    if not name.startswith(("MODULITH_", "PYTEST_")) and name != "UV"
}


@pytest.fixture(autouse=True)
def _not_through_uv(monkeypatch: pytest.MonkeyPatch) -> None:
    """``uv run pytest`` sets UV, and an environment uv made has no pip; either
    turns the printed next steps into uv commands."""
    find_spec = importlib.util.find_spec
    monkeypatch.delenv("UV", raising=False)
    monkeypatch.setattr(
        importlib.util,
        "find_spec",
        lambda name, *args: object() if name == "pip" else find_spec(name, *args),
    )


def _files(root: Path) -> dict[str, str]:
    return {
        path.relative_to(root).as_posix(): path.read_text(encoding="utf-8")
        for path in root.rglob("*")
        if path.is_file()
    }


def _run(*argv: str, cwd: Path, timeout: int = 120) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", *argv],
        cwd=cwd,
        env=ENV,
        capture_output=True,
        text=True,
        timeout=timeout,
    )


def _lint(project: Path, *paths: str) -> None:
    """ruff check and ruff format --check pass on ``paths``, under ``project``'s ruff config."""
    ruff = shutil.which("ruff", path=str(Path(sys.executable).parent)) or shutil.which("ruff")
    if ruff is None:
        pytest.skip("ruff is not installed")
    for check in (["check"], ["format", "--check"]):
        linted = subprocess.run([ruff, *check, *paths], cwd=project, capture_output=True, text=True)
        assert linted.returncode == 0, linted.stdout + linted.stderr


def test_init_writes_the_quickstart_example_under_the_given_name(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The starter is the quickstart example, not a lookalike.

    ``examples/quickstart`` is the project the README shows and CI runs, so a
    starter equal to it file for file is one that is known to work.
    """
    monkeypatch.chdir(tmp_path)

    result = runner.invoke(app, ["init", "bakery", "--no-skill"])

    assert result.exit_code == 0, result.output
    expected = {
        path.relative_to(QUICKSTART).as_posix().replace("myapp", "bakery"): path.read_text(
            encoding="utf-8"
        ).replace("myapp", "bakery")
        for path in (QUICKSTART / "pyproject.toml", *QUICKSTART.rglob("*.py"))
    }
    written = _files(tmp_path / "bakery")
    assert ".venv/" in written.pop(".gitignore")
    assert written == expected, (
        "modulith/_starter.py no longer matches examples/quickstart; copy the changed file over"
    )
    for rel in [".gitignore", *expected]:
        assert f"  {rel}\n" in result.stdout
    assert "modulith dev bakery.main:app" in result.stdout
    assert "modulith add module NAME" in result.stdout
    assert "modulith skill install  # teaches AI coding assistants modupy" in result.stdout


def test_init_installs_the_skill_into_the_project(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)

    result = runner.invoke(app, ["init", "bakery"])

    assert result.exit_code == 0, result.output
    packaged = _files(REPO / "modulith" / "skill")
    for where in (".claude/skills/modupy", ".agents/skills/modupy"):
        assert _files(tmp_path / "bakery" / where) == packaged
        assert f"installed the modupy skill in {Path('bakery', where)}\n" in result.stdout
    assert "modulith skill install" not in result.stdout


def test_init_refuses_a_modupy_skill_dir_that_is_not_the_skill_and_writes_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / ".claude" / "skills").mkdir(parents=True)
    (tmp_path / ".claude" / "skills" / "modupy").write_text("mine", encoding="utf-8")

    result = runner.invoke(app, ["init", "bakery", "."])

    assert result.exit_code == 1
    assert "is not the modupy skill" in result.stderr
    assert _files(tmp_path) == {".claude/skills/modupy": "mine"}


def test_init_keeps_an_existing_gitignore(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / ".gitignore").write_text("mine\n", encoding="utf-8")

    result = runner.invoke(app, ["init", "bakery", ".", "--no-skill"])

    assert result.exit_code == 0, result.output
    assert (tmp_path / ".gitignore").read_text(encoding="utf-8") == "mine\n"
    assert "  .gitignore\n" not in result.stdout
    assert "kept the existing .gitignore" in result.stdout


def test_the_empty_starter_passes_its_test_and_grows_with_add_module(tmp_path: Path) -> None:
    created = _run("modulith", "init", "bakery", "--empty", cwd=tmp_path)
    assert created.returncode == 0, created.stderr
    project = tmp_path / "bakery"
    assert sorted(_files(project / "bakery")) == [
        "__init__.py",
        "contracts/__init__.py",
        "contracts/events.py",
        "main.py",
    ]
    assert "1 passed" in _run("pytest", "-q", cwd=project).stdout

    added = _run("modulith", "add", "module", "shipping", cwd=project)

    assert added.returncode == 0, added.stderr
    tests = _run("pytest", "-q", cwd=project)
    assert "2 passed" in tests.stdout, tests.stdout + tests.stderr
    verify = _run("modulith", "verify", cwd=project)
    assert verify.returncode == 0 and "no boundary violations" in verify.stdout, verify.stdout


def test_add_module_mounts_each_router_where_ruff_sorts_it(tmp_path: Path) -> None:
    """Into the full starter, before and after its own router imports."""
    assert _run("modulith", "init", "bakery", "--no-skill", cwd=tmp_path).returncode == 0
    project = tmp_path / "bakery"

    for module in ("billing", "shipping"):
        added = _run("modulith", "add", "module", module, cwd=project)
        assert added.returncode == 0, added.stderr
        assert f"mounted its router at /{module} in bakery/main.py" in added.stdout

    main = (project / "bakery" / "main.py").read_text(encoding="utf-8")
    imports = [line for line in main.splitlines() if line.startswith("from bakery.")]
    assert imports == [
        "from bakery.billing import router as billing_router",
        "from bakery.inventory import router as inventory_router",
        "from bakery.orders import router as orders_router",
        "from bakery.shipping import router as shipping_router",
    ]
    assert main.count("app.include_router(") == 4
    tests = _run("pytest", "-q", cwd=project)
    assert "7 passed" in tests.stdout, tests.stdout + tests.stderr
    _lint(project, "bakery", "tests")


# The project the main.py shapes below are added to; each shape imports from it.
_SHAPES_PYPROJECT = """\
[project]
name = "bakery"

[tool.ruff]
line-length = 100

[tool.ruff.lint]
select = ["E", "I"]
"""
_ROUTER = "from fastapi import APIRouter\n\nrouter = APIRouter()\n"


@pytest.mark.parametrize(
    ("before", "module", "after"),
    [
        pytest.param(
            "from fastapi import FastAPI\n\nfrom bakery import settings\n\n"
            "app = FastAPI(title=settings.TITLE)\n",
            "billing",
            "from fastapi import FastAPI\n\nfrom bakery import settings\n"
            "from bakery.billing import router as billing_router\n\n"
            "app = FastAPI(title=settings.TITLE)\n"
            'app.include_router(billing_router, prefix="/billing")\n',
            id="from-package-import",
        ),
        pytest.param(
            "from fastapi import FastAPI\n\nimport bakery.settings\n\n"
            "app = FastAPI(title=bakery.settings.TITLE)\n",
            "billing",
            "from fastapi import FastAPI\n\nimport bakery.settings\n"
            "from bakery.billing import router as billing_router\n\n"
            "app = FastAPI(title=bakery.settings.TITLE)\n"
            'app.include_router(billing_router, prefix="/billing")\n',
            id="plain-import",
        ),
        pytest.param(
            "from fastapi import FastAPI\n\nfrom .orders import router\n\n"
            'app = FastAPI()\napp.include_router(router, prefix="/orders")\n',
            "billing",
            "from fastapi import FastAPI\n\n"
            "from bakery.billing import router as billing_router\n\n"
            "from .orders import router\n\n"
            'app = FastAPI()\napp.include_router(router, prefix="/orders")\n'
            'app.include_router(billing_router, prefix="/billing")\n',
            id="relative-import",
        ),
        pytest.param(
            "from fastapi import FastAPI\n\nfrom bakery.v10 import router as v10_router\n\n"
            'app = FastAPI()\napp.include_router(v10_router, prefix="/v10")\n',
            "v2",
            "from fastapi import FastAPI\n\nfrom bakery.v2 import router as v2_router\n"
            "from bakery.v10 import router as v10_router\n\n"
            'app = FastAPI()\napp.include_router(v10_router, prefix="/v10")\n'
            'app.include_router(v2_router, prefix="/v2")\n',
            id="numbers-by-value",
        ),
        pytest.param(
            "from fastapi import FastAPI\n\napp: FastAPI = FastAPI()\n",
            "billing",
            "from fastapi import FastAPI\n\n"
            "from bakery.billing import router as billing_router\n\n"
            'app: FastAPI = FastAPI()\napp.include_router(billing_router, prefix="/billing")\n',
            id="annotated-app",
        ),
        pytest.param(
            "from fastapi import FastAPI\r\n\r\napp = FastAPI()\r\n",
            "billing",
            "from fastapi import FastAPI\r\n\r\n"
            "from bakery.billing import router as billing_router\r\n\r\n"
            'app = FastAPI()\r\napp.include_router(billing_router, prefix="/billing")\r\n',
            id="crlf-line-endings",
        ),
        pytest.param(
            "# The app.\x0c(page two)\n\nfrom fastapi import FastAPI\n\napp = FastAPI()\n",
            "billing",
            "# The app.\x0c(page two)\n\nfrom fastapi import FastAPI\n\n"
            "from bakery.billing import router as billing_router\n\n"
            'app = FastAPI()\napp.include_router(billing_router, prefix="/billing")\n',
            id="form-feed",
        ),
        pytest.param(
            "from fastapi import FastAPI\n\napp = FastAPI()\n",
            "a_module_name_long_enough_to_wrap",
            "from fastapi import FastAPI\n\n"
            "from bakery.a_module_name_long_enough_to_wrap import (\n"
            "    router as a_module_name_long_enough_to_wrap_router,\n)\n\n"
            "app = FastAPI()\napp.include_router(\n"
            "    a_module_name_long_enough_to_wrap_router,\n"
            '    prefix="/a_module_name_long_enough_to_wrap",\n)\n',
            id="long-name",
        ),
        pytest.param(
            "from fastapi import FastAPI\n\nfrom bakery import settings\n\n"
            "# Everything about orders.\nfrom bakery.orders import router\n\n"
            'app = FastAPI(title=settings.TITLE)\napp.include_router(router, prefix="/orders")\n',
            "billing",
            "from fastapi import FastAPI\n\nfrom bakery import settings\n"
            "from bakery.billing import router as billing_router\n\n"
            "# Everything about orders.\nfrom bakery.orders import router\n\n"
            'app = FastAPI(title=settings.TITLE)\napp.include_router(router, prefix="/orders")\n'
            'app.include_router(billing_router, prefix="/billing")\n',
            id="comment-of-the-next-import",
        ),
        pytest.param(
            "from fastapi import FastAPI\n\nfrom bakery.billing import router\n\n"
            'app = FastAPI()\napp.include_router(router, prefix="/billing")\n',
            "billing",
            "from fastapi import FastAPI\n\nfrom bakery.billing import router\n\n"
            'app = FastAPI()\napp.include_router(router, prefix="/billing")\n',
            id="mounted-before-the-module-was-written",
        ),
    ],
)
def test_add_module_mounts_the_router_in_each_shape_of_main_py(
    before: str, module: str, after: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The import lands where ruff's isort puts it, and the app serves the module."""
    monkeypatch.chdir(tmp_path)
    (tmp_path / "pyproject.toml").write_text(_SHAPES_PYPROJECT, encoding="utf-8")
    package = tmp_path / "bakery"
    package.mkdir()
    (package / "__init__.py").write_text("", encoding="utf-8")
    (package / "settings.py").write_text('TITLE = "Bakery"\n', encoding="utf-8")
    (package / "orders.py").write_text(_ROUTER, encoding="utf-8")
    (package / "v10.py").write_text(_ROUTER, encoding="utf-8")
    (package / "main.py").write_bytes(before.encode("utf-8"))

    result = runner.invoke(app, ["add", "module", module])

    assert result.exit_code == 0, result.output
    assert f"mounted its router at /{module} in bakery/main.py" in result.stdout
    assert (package / "main.py").read_bytes().decode("utf-8") == after
    _lint(tmp_path, "bakery/main.py")
    assert _statuses(tmp_path, f"/{module}") == [200]


def _statuses(project: Path, *urls: str) -> list[int]:
    """What ``bakery.main``'s app answers to a GET of each URL."""
    served = subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys; from fastapi.testclient import TestClient; from bakery.main import app; "
            "print(*(TestClient(app).get(url).status_code for url in sys.argv[1:]))",
            *urls,
        ],
        cwd=project,
        env=ENV,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert served.returncode == 0, served.stderr
    return [int(status) for status in served.stdout.split()]


_INVOICES = """\
from fastapi import APIRouter

billing_router = APIRouter()


@billing_router.get("/invoices")
async def invoices() -> list[str]:
    return ["inv-1"]
"""


def _bakery_with_invoices(root: Path, main: str) -> None:
    (root / "pyproject.toml").write_text(
        _SHAPES_PYPROJECT.replace('["E", "I"]', '["E", "F", "I"]'), encoding="utf-8"
    )
    (root / "bakery").mkdir()
    (root / "bakery" / "__init__.py").write_text("", encoding="utf-8")
    (root / "bakery" / "api.py").write_text(_INVOICES, encoding="utf-8")
    (root / "bakery" / "main.py").write_text(main, encoding="utf-8")


@pytest.mark.parametrize(
    "main",
    [
        pytest.param(
            "from fastapi import FastAPI\n\nfrom bakery.api import billing_router\n\n"
            'app = FastAPI()\napp.include_router(billing_router, prefix="/v1/billing")\n',
            id="imported",
        ),
        pytest.param(
            _INVOICES.replace("import APIRouter", "import APIRouter, FastAPI")
            + '\n\napp = FastAPI()\napp.include_router(billing_router, prefix="/v1/billing")\n',
            id="defined",
        ),
        pytest.param(
            "from fastapi import FastAPI\n\nfrom bakery.api import *  # noqa: F403\n\n"
            "app = FastAPI()\n"
            'app.include_router(billing_router, prefix="/v1/billing")  # noqa: F405\n',
            id="star-imported",
        ),
    ],
)
def test_add_module_leaves_a_router_of_the_same_name_serving_its_routes(
    main: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    _bakery_with_invoices(tmp_path, main)
    assert _statuses(tmp_path, "/v1/billing/invoices", "/billing") == [200, 404]

    result = runner.invoke(app, ["add", "module", "billing"])

    assert result.exit_code == 0, result.output
    assert "mounted its router at /billing in bakery/main.py" in result.stdout
    assert _statuses(tmp_path, "/v1/billing/invoices", "/billing") == [200, 200]
    _lint(tmp_path, "bakery", "tests")
    tests = _run("pytest", "-q", cwd=tmp_path)
    assert "1 passed" in tests.stdout, tests.stdout + tests.stderr


def test_add_module_leaves_main_py_alone_when_it_uses_the_modules_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Mounting there too would hide the module's routes behind the old ones."""
    monkeypatch.chdir(tmp_path)
    main = (
        "from fastapi import FastAPI\n\nfrom bakery.api import billing_router\n\n"
        'app = FastAPI()\napp.include_router(billing_router, prefix="/billing")\n'
    )
    _bakery_with_invoices(tmp_path, main)

    result = runner.invoke(app, ["add", "module", "billing"])

    assert result.exit_code == 0, result.output
    assert (tmp_path / "bakery" / "main.py").read_text(encoding="utf-8") == main
    assert "warning: bakery/main.py uses the path /billing already (line 6)" in result.stderr
    # A name of its own, so pasting the lines does not unbind the old router.
    assert "  from bakery.billing import router as billing_module_router\n" in result.stderr
    assert _statuses(tmp_path, "/billing/invoices") == [200]
    tests = _run("pytest", "-q", cwd=tmp_path)
    assert "1 passed" in tests.stdout, tests.stdout + tests.stderr


@pytest.mark.parametrize(
    ("main", "reason"),
    [
        (b"from fastapi import FastAPI\n\napp = FastAPI(\n", "(line 3: "),
        (b"from fastapi import FastAPI\n\n# caf\xe9\napp = FastAPI()\n", "decode byte 0xe9"),
    ],
    ids=["unclosed-parenthesis", "undeclared-encoding"],
)
def test_add_module_names_the_error_in_a_main_py_that_does_not_parse_and_writes_nothing(
    main: bytes, reason: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    assert runner.invoke(app, ["init", "bakery", ".", "--empty", "--no-skill"]).exit_code == 0
    (tmp_path / "bakery" / "main.py").write_bytes(main)
    before = sorted(tmp_path.rglob("*"))

    result = runner.invoke(app, ["add", "module", "billing"])

    assert result.exit_code == 1
    assert "error: bakery/main.py does not parse" in result.stderr
    assert reason in result.stderr
    assert sorted(tmp_path.rglob("*")) == before


@pytest.mark.parametrize(
    "head",
    [b"\xef\xbb\xbf# caf\xc3\xa9\n", b"# -*- coding: latin-1 -*-\n# caf\xe9\n"],
    ids=["byte-order-mark", "coding-comment"],
)
def test_add_module_mounts_in_any_encoding_python_reads_and_keeps_it(
    head: bytes, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    assert runner.invoke(app, ["init", "bakery", ".", "--empty", "--no-skill"]).exit_code == 0
    main = tmp_path / "bakery" / "main.py"
    main.write_bytes(head + b"from fastapi import FastAPI\n\napp = FastAPI()\n")

    result = runner.invoke(app, ["add", "module", "billing"])

    assert result.exit_code == 0, result.output
    assert "mounted its router at /billing in bakery/main.py" in result.stdout
    assert main.read_bytes().startswith(head + b"from fastapi")
    assert _statuses(tmp_path, "/billing") == [200]


@pytest.mark.parametrize("factory", [False, True], ids=["mounted", "own-app"])
@pytest.mark.parametrize(
    ("package", "module"),
    [
        ("bakery", "a_module_name_long_enough_to_wrap"),
        ("a_really_long_company_product_name", "customer_notification_preferences"),
    ],
)
def test_long_names_keep_the_project_lint_clean(
    package: str, module: str, factory: bool, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    assert runner.invoke(app, ["init", package, ".", "--empty", "--no-skill"]).exit_code == 0
    if factory:
        (tmp_path / package / "main.py").write_text(
            "from fastapi import FastAPI\n\n\ndef create_app() -> FastAPI:\n"
            "    return FastAPI()\n\n\napp = create_app()\n",
            encoding="utf-8",
        )

    result = runner.invoke(app, ["add", "module", module])

    assert result.exit_code == 0, result.output
    tests = _run("pytest", "-q", cwd=tmp_path)
    assert "2 passed" in tests.stdout, tests.stdout + tests.stderr
    _lint(tmp_path, package, "tests")


def test_add_module_finds_a_dotted_package(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / "pyproject.toml").write_text(
        '[project]\nname = "company-bakery"\n\n[tool.modulith]\npackage = "company.bakery"\n\n'
        '[tool.pytest.ini_options]\npythonpath = ["."]\n',
        encoding="utf-8",
    )
    (tmp_path / "company" / "bakery").mkdir(parents=True)
    (tmp_path / "company" / "__init__.py").write_text("", encoding="utf-8")
    (tmp_path / "company" / "bakery" / "__init__.py").write_text("", encoding="utf-8")
    (tmp_path / "company" / "bakery" / "main.py").write_text(
        "from fastapi import FastAPI\n\napp = FastAPI()\n", encoding="utf-8"
    )

    result = runner.invoke(app, ["add", "module", "billing"])

    assert result.exit_code == 0, result.output
    assert "mounted its router at /billing in company/bakery/main.py" in result.stdout
    tests = _run("pytest", "-q", cwd=tmp_path)
    assert "1 passed" in tests.stdout, tests.stdout + tests.stderr
    verify = _run("modulith", "verify", cwd=tmp_path)
    assert "no boundary violations (1 module," in verify.stdout, verify.stdout + verify.stderr


def test_add_module_says_that_the_package_is_missing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / "pyproject.toml").write_text('[project]\nname = "bakery"\n', encoding="utf-8")

    result = runner.invoke(app, ["add", "module", "billing"])

    assert result.exit_code == 1
    assert "there is no package 'bakery' in" in result.stderr
    assert "bakery/__init__.py" in result.stderr.replace("\\", "/")
    assert not (tmp_path / "tests").exists()


@pytest.mark.parametrize("pyproject", ["", '[project]\nname = "company-bakery"\n'])
def test_add_module_finds_the_package_the_variable_it_names_gives(
    pyproject: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / "pyproject.toml").write_text(pyproject, encoding="utf-8")
    (tmp_path / "bakery").mkdir()
    (tmp_path / "bakery" / "__init__.py").write_text("", encoding="utf-8")

    refused = runner.invoke(app, ["add", "module", "billing"])
    monkeypatch.setenv("MODULITH_PACKAGE", "bakery")
    _runtime._reset_for_testing()
    added = runner.invoke(app, ["add", "module", "billing"])

    assert refused.exit_code == 1
    assert "or the MODULITH_PACKAGE environment variable" in refused.stderr
    assert added.exit_code == 0, added.output
    assert (tmp_path / "bakery" / "billing" / "api.py").is_file()


def test_add_module_in_the_package_directory_says_where_its_next_steps_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """From below the project root, pytest ignores `testpaths` and finds no test."""
    monkeypatch.chdir(tmp_path)
    assert runner.invoke(app, ["init", "bakery", ".", "--empty", "--no-skill"]).exit_code == 0
    monkeypatch.chdir(tmp_path / "bakery")

    result = runner.invoke(app, ["add", "module", "billing"])

    assert result.exit_code == 0, result.output
    assert result.stdout.endswith("next:\n  cd ..\n  pytest\n  modulith verify\n")


def test_add_without_module_shows_the_whole_command(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)

    result = runner.invoke(app, ["add", "billing"])

    assert result.exit_code == 2
    assert "`modulith add module billing`" in re.sub(r"[\s│]+", " ", result.stderr)


def test_add_module_leaves_an_app_from_a_factory_to_its_author(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Mounting after `app = create_app()` would miss every app the factory builds."""
    monkeypatch.chdir(tmp_path)
    (tmp_path / "pyproject.toml").write_text(_SHAPES_PYPROJECT, encoding="utf-8")
    (tmp_path / "bakery").mkdir()
    (tmp_path / "bakery" / "__init__.py").write_text("", encoding="utf-8")
    main = (
        "from fastapi import FastAPI\n\n\ndef create_app() -> FastAPI:\n"
        "    return FastAPI()\n\n\napp = create_app()\n"
    )
    (tmp_path / "bakery" / "main.py").write_text(main, encoding="utf-8")

    result = runner.invoke(app, ["add", "module", "billing"])

    assert result.exit_code == 0, result.output
    assert (tmp_path / "bakery" / "main.py").read_text(encoding="utf-8") == main
    assert '  app.include_router(billing_router, prefix="/billing")\n' in result.stderr
    tests = _run("pytest", "-q", cwd=tmp_path)
    assert "1 passed" in tests.stdout, tests.stdout + tests.stderr


@pytest.mark.skipif(
    os.name == "nt" or os.geteuid() == 0, reason="needs a file mode the user cannot write through"
)
def test_add_module_prints_the_mount_when_main_py_is_read_only(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    assert runner.invoke(app, ["init", "bakery", ".", "--empty", "--no-skill"]).exit_code == 0
    main = tmp_path / "bakery" / "main.py"
    before = main.read_text(encoding="utf-8")
    main.chmod(0o444)

    result = runner.invoke(app, ["add", "module", "billing"])

    assert result.exit_code == 0, result.output
    assert main.read_text(encoding="utf-8") == before
    assert '  app.include_router(billing_router, prefix="/billing")\n' in result.stderr
    tests = _run("pytest", "-q", cwd=tmp_path)
    assert "2 passed" in tests.stdout, tests.stdout + tests.stderr


def test_add_module_without_a_main_app_writes_the_module_and_prints_the_mount(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A src layout whose app is built elsewhere; the module's test passes all the same."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(sys, "path", [*sys.path])  # the command adds src/ to it
    (tmp_path / "pyproject.toml").write_text(
        '[project]\nname = "bakery"\n\n[tool.pytest.ini_options]\npythonpath = ["src"]\n',
        encoding="utf-8",
    )
    (tmp_path / "src" / "bakery").mkdir(parents=True)
    (tmp_path / "src" / "bakery" / "__init__.py").write_text("", encoding="utf-8")

    result = runner.invoke(app, ["add", "module", "billing"])

    assert result.exit_code == 0, result.output
    assert sorted(_files(tmp_path)) == [
        "pyproject.toml",
        "src/bakery/__init__.py",
        "src/bakery/billing/__init__.py",
        "src/bakery/billing/api.py",
        "tests/test_billing.py",
    ]
    assert (
        "  from bakery.billing import router as billing_router\n"
        '  app.include_router(billing_router, prefix="/billing")\n'
    ) in result.stderr
    tests = _run("pytest", "-q", cwd=tmp_path)
    assert "1 passed" in tests.stdout, tests.stdout + tests.stderr


def test_add_module_points_the_next_steps_at_uv_run_in_a_uv_project(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    assert runner.invoke(app, ["init", "bakery", ".", "--empty", "--no-skill"]).exit_code == 0
    (tmp_path / "uv.lock").write_text("", encoding="utf-8")

    result = runner.invoke(app, ["add", "module", "billing"])

    assert result.exit_code == 0, result.output
    assert result.stdout.endswith("next:\n  uv run pytest\n  uv run modulith verify\n")


@pytest.mark.parametrize(
    ("package", "directory"),
    [
        ("shop", "shop"),
        ("shop", "src/shop"),
        ("acme.shop", "acme/shop"),
        ("acme.shop", "src/acme/shop"),
    ],
)
@pytest.mark.parametrize("init", [True, False], ids=["init-file", "no-init-file"])
def test_add_module_writes_into_every_package_the_other_commands_accept(
    package: str, directory: str, init: bool, tmp_path: Path
) -> None:
    (tmp_path / "pyproject.toml").write_text(
        f'[tool.modulith]\npackage = "{package}"\n', encoding="utf-8"
    )
    package_dir = tmp_path / directory
    package_dir.mkdir(parents=True)
    if init:
        (package_dir / "__init__.py").touch()

    added = _run("modulith", "add", "module", "billing", cwd=tmp_path)

    assert added.returncode == 0, added.stdout + added.stderr
    assert (package_dir / "billing" / "__init__.py").is_file()
    source = (tmp_path / "tests" / "test_billing.py").read_text(encoding="utf-8")
    assert f"from {package}.billing import router" in source
    info = _run("modulith", "info", cwd=tmp_path)
    assert info.returncode == 0, info.stdout + info.stderr
    assert "billing" in info.stdout


def test_add_module_refuses_a_file_where_the_tests_folder_goes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    assert runner.invoke(app, ["init", "bakery", ".", "--empty", "--no-skill"]).exit_code == 0
    shutil.rmtree(tmp_path / "tests")
    (tmp_path / "tests").write_text("mine", encoding="utf-8")
    before = _files(tmp_path)

    result = runner.invoke(app, ["add", "module", "billing"])

    assert result.exit_code == 1
    assert "error: tests already exists; add never overwrites it" in result.stderr
    assert _files(tmp_path) == before


@pytest.mark.parametrize(
    ("argv", "message"),
    [
        (["add", "module", "Billing"], "error: 'Billing' is not a lowercase Python module name"),
        (["add", "module", "contracts"], "error: 'contracts' is the contracts package"),
        (["add", "module", "orders"], "error: bakery/orders already exists; add never"),
        (["add", "module", "test"], "error: 'test' is a name modupy takes for test code, not a"),
        (["add", "module", "tests"], "error: 'tests' is a name modupy takes for test code, not a"),
        (["add", "module", "gift-cards"], "module name, such as 'gift_cards'"),
        (["add", "module", "docs"], "error: 'docs' cannot be a module: FastAPI serves its API"),
        (["add", "module", "redoc"], "error: 'redoc' cannot be a module: FastAPI serves its API"),
        (["add", "module", "health"], "error: 'health' cannot be a module: a worker process"),
    ],
)
def test_add_module_refuses_and_writes_nothing(
    argv: list[str], message: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    assert runner.invoke(app, ["init", "bakery", ".", "--no-skill"]).exit_code == 0
    before = _files(tmp_path)

    result = runner.invoke(app, argv)

    assert result.exit_code == 1
    assert message in result.stderr
    assert _files(tmp_path) == before


def test_add_module_refuses_a_taken_test_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    assert runner.invoke(app, ["init", "bakery", ".", "--no-skill"]).exit_code == 0
    (tmp_path / "tests" / "test_billing.py").write_text("mine", encoding="utf-8")
    before = _files(tmp_path)

    result = runner.invoke(app, ["add", "module", "billing"])

    assert result.exit_code == 1
    assert f"error: {Path('tests/test_billing.py')} already exists" in result.stderr
    assert _files(tmp_path) == before


def test_add_module_outside_a_project_says_how_to_start_one(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)

    result = runner.invoke(app, ["add", "module", "billing"])

    assert result.exit_code == 1
    assert "start a project with `modulith init`" in result.stderr
    assert not list(tmp_path.iterdir())


def test_init_ci_github_writes_a_workflow_that_checks_the_project(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)

    result = runner.invoke(app, ["init", "bakery", "--ci", "github", "--no-skill"])

    assert result.exit_code == 0, result.output
    assert "  .github/workflows/ci.yml\n" in result.stdout
    workflow: dict[Any, Any] = yaml.safe_load(
        (tmp_path / "bakery" / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    )
    runs = [step["run"] for step in workflow["jobs"]["check"]["steps"] if "run" in step]
    assert runs == [
        "uv sync",
        "uv run modulith verify",
        "uv run pytest",
        "uvx ruff check bakery tests",
        "uvx ruff format --check bakery tests",
    ]
    # `uv sync` installs the `dev` group unasked, and an extra only by name.
    pyproject = tomllib.loads((tmp_path / "bakery" / "pyproject.toml").read_text(encoding="utf-8"))
    assert pyproject["dependency-groups"]["dev"] == ["pytest", "httpx2"]


@pytest.mark.parametrize("git", ["directory", "file"])
def test_init_ci_in_a_directory_of_a_repository_writes_the_workflow_github_runs(
    git: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """At the top of the repository, with its steps in the project. `.git` is a
    file in a worktree and in a submodule."""
    if git == "directory":
        (tmp_path / ".git").mkdir()
    else:
        (tmp_path / ".git").write_text("gitdir: elsewhere\n", encoding="utf-8")
    (tmp_path / "back end").mkdir()
    monkeypatch.chdir(tmp_path / "back end")

    result = runner.invoke(app, ["init", "bakery", "--ci", "github", "--no-skill"])

    assert result.exit_code == 0, result.output
    project = tmp_path / "back end" / "bakery"
    assert not (project / ".github").exists()
    workflow = Path("..", ".github", "workflows", "bakery.yml")
    assert f"created {workflow}, at the top of the repository" in result.stdout
    loaded: dict[Any, Any] = yaml.safe_load(workflow.read_text(encoding="utf-8"))
    assert loaded["name"] == "bakery"
    job = loaded["jobs"]["check"]
    assert job["defaults"] == {"run": {"working-directory": "back end/bakery"}}
    assert "uv run modulith verify" in [step.get("run") for step in job["steps"]]

    shutil.rmtree(project)
    again = runner.invoke(app, ["init", "bakery", "--ci", "github", "--no-skill"])

    assert again.exit_code == 1
    assert f"error: {workflow} already exists; init never overwrites it" in again.stderr
    assert "To keep it, leave out `--ci`" in again.stderr
    assert not project.exists()


def test_init_ci_refuses_an_existing_workflow_and_an_unknown_provider(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / ".github" / "workflows").mkdir(parents=True)
    (tmp_path / ".github" / "workflows" / "ci.yml").write_text("mine", encoding="utf-8")

    taken = runner.invoke(app, ["init", "bakery", ".", "--ci", "github"])
    unknown = runner.invoke(app, ["init", "bakery", "--ci", "gitlab"])

    assert taken.exit_code == 1
    assert f"error: {Path('.github/workflows/ci.yml')} already exists" in taken.stderr
    assert unknown.exit_code == 1
    assert "error: --ci 'gitlab' is not supported" in unknown.stderr
    assert _files(tmp_path) == {".github/workflows/ci.yml": "mine"}


@pytest.mark.parametrize("taken", [".github", ".github/workflows"])
def test_init_ci_refuses_a_file_where_a_workflow_folder_goes_and_writes_nothing(
    taken: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / taken).parent.mkdir(parents=True, exist_ok=True)
    (tmp_path / taken).write_text("mine", encoding="utf-8")

    result = runner.invoke(app, ["init", "bakery", ".", "--ci", "github"])

    assert result.exit_code == 1
    assert f"error: {Path(taken)} already exists; init never overwrites it" in result.stderr
    assert _files(tmp_path) == {taken: "mine"}


REQUIREMENTS = ["modupy[fastapi,cli]", "pytest", "httpx2"]


def _fake_uv(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, exit_code: int = 0) -> Path:
    """A `uv` first on PATH that records its arguments and working directory."""
    bin_dir = tmp_path / "fake-bin"
    bin_dir.mkdir()
    record = tmp_path / "uv-calls.txt"
    uv = bin_dir / "uv"
    uv.write_text(
        f"#!{sys.executable}\nimport os, sys\n"
        f"with open({str(record)!r}, 'a') as f:\n"
        "    f.write(os.getcwd() + ' ' + ' '.join(sys.argv[1:]) + '\\n')\n"
        f"sys.exit({exit_code})\n",
        encoding="utf-8",
    )
    uv.chmod(0o755)
    monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}{os.environ['PATH']}")
    return record


@pytest.mark.skipif(os.name == "nt", reason="the fake uv is a POSIX script")
def test_init_install_runs_uv_sync_and_points_the_next_steps_at_uv_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    record = _fake_uv(tmp_path, monkeypatch)
    monkeypatch.chdir(tmp_path)

    result = runner.invoke(app, ["init", "bakery", "--install", "--no-skill"])

    assert result.exit_code == 0, result.output
    assert record.read_text(encoding="utf-8") == f"{tmp_path / 'bakery'} sync\n"
    assert "next:\n  cd bakery\n  uv run pytest\n  uv run modulith dev bakery.main:app  #" in (
        result.stdout
    )
    assert "pip install" not in result.stdout


@pytest.mark.skipif(os.name == "nt", reason="the fake uv is a POSIX script")
def test_init_install_failure_exits_1_and_keeps_the_project(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _fake_uv(tmp_path, monkeypatch, exit_code=3)
    monkeypatch.chdir(tmp_path)

    result = runner.invoke(app, ["init", "bakery", "--install", "--no-skill"])

    assert result.exit_code == 1
    assert (
        "the project is written, so install its dependencies yourself:\n  cd bakery\n  uv sync\n"
    ) in result.stderr
    assert (tmp_path / "bakery" / "bakery" / "main.py").is_file()


@pytest.mark.parametrize(
    ("directory", "cd"),
    [([], "  cd bakery\n"), (["."], ""), (["proj"], "  cd proj\n"), (["a/b"], "  cd a/b\n")],
    ids=["default", "dot", "relative", "nested"],
)
def test_init_install_without_uv_makes_a_venv_and_pip_installs_the_dependencies(
    directory: list[str], cd: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[tuple[list[str], Path]] = []

    def run(command: list[str], *, cwd: Path, check: bool) -> None:
        calls.append((command, cwd))

    monkeypatch.setattr(shutil, "which", lambda *args, **kwargs: None)
    monkeypatch.setattr(subprocess, "run", run)
    monkeypatch.chdir(tmp_path)

    result = runner.invoke(app, ["init", "bakery", *directory, "--install", "--no-skill"])

    assert result.exit_code == 0, result.output
    scripts = "Scripts" if os.name == "nt" else "bin"
    root = tmp_path / (directory[0] if directory else "bakery")
    # Absolute, since the command runs in the project and not where `init` was called.
    python = str(root / ".venv" / scripts / "python")
    assert [command for command, _ in calls] == [
        [sys.executable, "-m", "venv", ".venv"],
        [python, "-m", "pip", "install", *REQUIREMENTS],
    ]
    assert [cwd.resolve() for _, cwd in calls] == [root.resolve()] * 2
    activate = r".venv\Scripts\activate" if os.name == "nt" else "source .venv/bin/activate"
    assert f"next:\n{cd}  {activate}\n  pytest\n" in result.stdout


def test_the_starter_passes_its_own_tests(tmp_path: Path) -> None:
    """Plus one that publishes from its own body, which finds the modules only
    because the starter names its package under `[tool.modulith]`."""
    env = ENV
    created = subprocess.run(
        [sys.executable, "-m", "modulith", "init", "bakery"],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert created.returncode == 0, created.stderr
    (tmp_path / "bakery" / "tests" / "test_publish_from_a_test.py").write_text(
        "from bakery.contracts.events import OrderCreated, PaymentReceived\n\n\n"
        "def test_a_test_may_publish(scenario):\n"
        '    scenario.publish(OrderCreated(order_id="ord-9"))'
        ".expect_event(PaymentReceived).within(seconds=2)\n",
        encoding="utf-8",
    )

    tests = subprocess.run(
        [sys.executable, "-m", "pytest", "-q"],
        cwd=tmp_path / "bakery",
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
    )

    assert tests.returncode == 0, tests.stdout + tests.stderr
    assert "6 passed" in tests.stdout, tests.stdout


def test_init_install_interrupted_prints_the_commands_left_to_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def interrupted(*args: Any, **kwargs: Any) -> None:
        raise KeyboardInterrupt

    monkeypatch.setenv("PATH", "")  # no uv
    monkeypatch.setattr(subprocess, "run", interrupted)
    monkeypatch.chdir(tmp_path)

    result = runner.invoke(app, ["init", "bakery", "--install", "--no-skill"])

    assert result.exit_code == 130
    left = result.stderr.partition("so install its dependencies yourself:\n")[2].splitlines()
    assert left[0] == "  cd bakery"
    assert left[1].endswith("-m venv .venv")
    assert left[2].endswith("-m pip install 'modupy[fastapi,cli]' pytest httpx2")


@pytest.mark.parametrize(
    ("uv", "pip", "steps"),
    [
        (False, True, "  pip install 'modupy[fastapi,cli]' pytest httpx2\n  pytest\n"),
        (True, True, "  pip install 'modupy[fastapi,cli]' pytest httpx2\n  pytest\n"),
        (True, False, "  uv sync\n  uv run pytest\n  uv run modulith dev bakery.main:app"),
    ],
    ids=["pip", "pip-and-uv", "uv"],
)
def test_init_names_an_installer_that_is_there(
    uv: bool, pip: bool, steps: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Under `uvx`, and in an environment uv made, there is no pip."""
    find_spec = importlib.util.find_spec
    monkeypatch.setattr(shutil, "which", lambda *args, **kwargs: "/bin/uv" if uv else None)
    monkeypatch.setattr(
        importlib.util,
        "find_spec",
        lambda name, *args: (object() if pip else None) if name == "pip" else find_spec(name),
    )
    monkeypatch.chdir(tmp_path)

    result = runner.invoke(app, ["init", "bakery", "--no-skill"])

    assert result.exit_code == 0, result.output
    assert f"next:\n  cd bakery\n{steps}" in result.stdout


def _in_a_process_that_cannot_write_more_than(
    size: int, *argv: str, cwd: Path
) -> subprocess.CompletedProcess[str]:
    """Run modulith where a write past ``size`` bytes of a file fails, as on a full disk."""
    import resource

    return subprocess.run(
        [sys.executable, "-m", "modulith", *argv],
        cwd=cwd,
        env={**ENV, "PYTHONDONTWRITEBYTECODE": "1"},
        capture_output=True,
        text=True,
        timeout=60,
        preexec_fn=lambda: resource.setrlimit(resource.RLIMIT_FSIZE, (size, size)),
    )


@pytest.mark.skipif(os.name == "nt", reason="needs a limit on the size of a file")
def test_init_that_cannot_write_a_file_names_it_and_leaves_nothing(tmp_path: Path) -> None:
    (tmp_path / ".git").mkdir()
    full = _in_a_process_that_cannot_write_more_than(
        700, "init", "bakery", "apps/bakery", "--ci", "github", cwd=tmp_path
    )

    assert full.returncode == 1
    assert re.search(r"error: cannot write \S*\.py: File too large; no part", full.stderr), (
        full.stderr
    )
    assert [path.name for path in tmp_path.rglob("*")] == [".git"]


@pytest.mark.skipif(os.name == "nt", reason="needs a limit on the size of a file")
def test_add_module_that_cannot_change_main_py_leaves_the_project_as_it_was(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    assert runner.invoke(app, ["init", "bakery", ".", "--empty", "--no-skill"]).exit_code == 0
    with (tmp_path / "bakery" / "main.py").open("a", encoding="utf-8") as main:
        main.write("# more\n" * 1000)
    before = _files(tmp_path)

    full = _in_a_process_that_cannot_write_more_than(5000, "add", "module", "billing", cwd=tmp_path)

    assert full.returncode == 1
    assert "bakery/main.py: File too large; the project is as it was" in full.stderr
    assert _files(tmp_path) == before
    assert not (tmp_path / "bakery" / "billing").exists()


@pytest.mark.skipif(os.name == "nt", reason="needs a limit on the size of a file")
def test_init_keeps_the_project_when_only_the_skill_cannot_be_written(tmp_path: Path) -> None:
    full = _in_a_process_that_cannot_write_more_than(3500, "init", "bakery", cwd=tmp_path)

    assert full.returncode == 1
    assert "File too large; the project is written, without this skill" in full.stderr
    assert "modulith skill install  #" in full.stdout
    assert not (tmp_path / "bakery" / ".claude").exists()
    assert "5 passed" in _run("pytest", "-q", cwd=tmp_path / "bakery").stdout


@pytest.mark.parametrize("command", [["bakery"], ["bakery", "bakery"]], ids=["name", "directory"])
def test_init_uses_an_empty_directory_of_the_projects_name(
    command: list[str], tmp_path: Path
) -> None:
    """`python -m` puts the working directory on sys.path, where ./bakery then
    imports as a namespace package; it is still not a module to protect."""
    (tmp_path / "bakery").mkdir()

    created = _run("modulith", "init", *command, "--empty", "--no-skill", cwd=tmp_path)

    assert created.returncode == 0, created.stderr
    assert (tmp_path / "bakery" / "bakery" / "main.py").is_file()


def test_init_shows_how_to_start_in_a_directory_that_holds_other_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / "bakery").mkdir()
    (tmp_path / "bakery" / "README.md").write_text("mine", encoding="utf-8")

    refused = runner.invoke(app, ["init", "bakery"])

    assert refused.exit_code == 1
    assert "bakery already exists; init never overwrites it. To start the project in it: " in (
        refused.stderr
    )
    command = refused.stderr.split("`")[1]
    assert command == "modulith init bakery bakery"
    assert runner.invoke(app, command.split()[1:]).exit_code == 0
    assert (tmp_path / "bakery" / "README.md").read_text(encoding="utf-8") == "mine"


@pytest.mark.parametrize("held", ["__init__.py", "pyproject.toml", "tests"])
def test_init_never_suggests_starting_inside_existing_code(
    held: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / "bakery").mkdir()
    (tmp_path / "bakery" / held).write_text("", encoding="utf-8")

    result = runner.invoke(app, ["init", "bakery"])

    assert result.exit_code == 1
    assert "To start a new project in another directory: `modulith init bakery DIRECTORY`" in (
        result.stderr
    )
    assert ("go on in it: `cd bakery`" in result.stderr) == (held == "pyproject.toml")


@pytest.mark.parametrize(
    ("name", "hint"),
    [
        ("my-app", "such as 'my_app'\n"),
        ("MyApp", "such as 'myapp'\n"),
        (".", "such as 'myapp'; the directory comes after the name: `modulith init myapp .`\n"),
        ("apps/shop", "the directory comes after the name: `modulith init shop apps/shop`\n"),
        ("shop/", "the directory comes after the name: `modulith init shop shop/`\n"),
    ],
)
def test_init_suggests_a_name_that_works(
    name: str, hint: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)

    result = runner.invoke(app, ["init", name])

    assert result.exit_code == 1
    assert result.stderr.endswith(hint)


@pytest.mark.parametrize("cwd_importable", [False, True], ids=["console-script", "python-m"])
def test_init_never_writes_into_an_existing_path(
    cwd_importable: bool, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Under `python -m modulith` the cwd is on sys.path, so ./bakery is importable
    there; the refusal must still name the directory, not importability."""
    monkeypatch.chdir(tmp_path)
    if cwd_importable:
        monkeypatch.syspath_prepend(str(tmp_path))
    (tmp_path / "bakery" / ".claude" / "skills").mkdir(parents=True)
    (tmp_path / "bakery" / ".claude" / "skills" / "modupy").write_text("mine", encoding="utf-8")

    result = runner.invoke(app, ["init", "bakery"])

    assert result.exit_code == 1
    assert "error: bakery already exists; init never overwrites it" in result.stderr
    assert _files(tmp_path) == {"bakery/.claude/skills/modupy": "mine"}


def test_init_dot_starts_the_project_in_the_current_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A fresh repository keeps what it holds and becomes the project root."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("PATH", "")  # no uv
    (tmp_path / ".git").mkdir()
    (tmp_path / "README.md").write_text("mine", encoding="utf-8")

    result = runner.invoke(app, ["init", "bakery", "."])

    assert result.exit_code == 0, result.output
    assert (tmp_path / "pyproject.toml").is_file()
    assert (tmp_path / "bakery" / "main.py").is_file()
    assert (tmp_path / "tests" / "test_quickstart_flow.py").is_file()
    assert (tmp_path / "README.md").read_text(encoding="utf-8") == "mine"
    assert "  cd " not in result.stdout
    assert "next:\n  pip install" in result.stdout


def test_init_prints_the_address_of_the_api_docs_under_the_dev_step(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)

    result = runner.invoke(app, ["init", "bakery"])

    assert (
        "\n  modulith dev bakery.main:app  # then open http://127.0.0.1:8000/docs\n"
    ) in result.stdout


def test_init_through_uv_prints_uv_commands(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``uvx --from 'modupy[cli]' modulith init`` leaves no ``pip`` and no
    ``modulith`` on the PATH."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("UV", "/usr/bin/uv")

    result = runner.invoke(app, ["init", "bakery"])

    assert result.exit_code == 0, result.output
    assert result.stdout.split("next:\n")[1].splitlines()[:4] == [
        "  cd bakery",
        "  uv sync",
        "  uv run pytest",
        "  uv run modulith dev bakery.main:app  # then open http://127.0.0.1:8000/docs",
    ]


@pytest.mark.parametrize(
    ("uv", "start", "add"),
    [
        (None, "`modulith init bakery DIRECTORY`", "`modulith add module NAME`"),
        (
            "/usr/bin/uv",
            "`uvx --from 'modupy[cli]' modulith init bakery DIRECTORY`",
            "`uv run modulith add module NAME`",
        ),
    ],
)
def test_init_inside_a_project_says_what_to_do_instead(
    uv: str | None, start: str, add: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    if uv:
        monkeypatch.setenv("UV", uv)
    (tmp_path / "pyproject.toml").write_text("[project]\n", encoding="utf-8")

    result = runner.invoke(app, ["init", "bakery", "."])

    assert result.exit_code == 1
    refusal, _, advice = result.stderr.partition(". ")
    assert refusal == "error: pyproject.toml already exists; init never overwrites it"
    assert start in advice
    assert "set package under [tool.modulith]" in advice
    assert add in advice
    assert _files(tmp_path) == {"pyproject.toml": "[project]\n"}


@pytest.mark.parametrize("empty", [False, True])
def test_the_starter_tests_say_to_import_app_code_inside_the_test(
    empty: bool, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    argv = ["init", "bakery", ".", "--no-skill", *(["--empty"] if empty else [])]
    assert runner.invoke(app, argv).exit_code == 0
    assert runner.invoke(app, ["add", "module", "billing"]).exit_code == 0

    files = [p for p in (tmp_path / "tests").glob("test_*.py") if "modulith_app" in p.read_text()]
    assert len(files) == 2
    for path in files:
        assert path.read_text(encoding="utf-8").count("# Import app code inside the test") == 1


def test_init_into_a_new_nested_directory_says_where_to_cd(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)

    result = runner.invoke(app, ["init", "bakery", "apps/shop"])

    assert result.exit_code == 0, result.output
    assert (tmp_path / "apps" / "shop" / "bakery" / "main.py").is_file()
    assert f"  cd {Path('apps/shop')}\n" in result.stdout


def test_init_quotes_the_cd_step_for_a_directory_with_a_space(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)

    result = runner.invoke(app, ["init", "bakery", "my shop", "--no-skill"])

    assert result.exit_code == 0, result.output
    assert "  cd 'my shop'\n" in result.stdout


def test_init_keeps_an_earlier_install_of_the_skill(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The team may have edited it or added notes; `modulith skill install` is the update."""
    monkeypatch.chdir(tmp_path)
    earlier = tmp_path / ".claude" / "skills" / "modupy"
    shutil.copytree(REPO / "modulith" / "skill", earlier)
    (earlier / "team-notes.md").write_text("ours", encoding="utf-8")
    kept = _files(earlier)

    result = runner.invoke(app, ["init", "bakery", "."])

    assert result.exit_code == 0, result.output
    assert _files(earlier) == kept
    assert f"kept the existing modupy skill in {Path('.claude/skills/modupy')}" in result.stdout
    assert _files(tmp_path / ".agents" / "skills" / "modupy") == _files(REPO / "modulith" / "skill")
    assert f"installed the modupy skill in {Path('.agents/skills/modupy')}\n" in result.stdout


@pytest.mark.parametrize("taken", ["pyproject.toml", "bakery", "bakery.py", "tests"])
def test_init_into_a_directory_refuses_one_that_holds_the_project_paths(
    taken: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / "README.md").write_text("mine", encoding="utf-8")
    if taken.endswith((".toml", ".py")):
        (tmp_path / taken).write_text("[project]\n", encoding="utf-8")
    else:
        (tmp_path / taken).mkdir()
    before = sorted(p.relative_to(tmp_path).as_posix() for p in tmp_path.rglob("*"))

    result = runner.invoke(app, ["init", "bakery", "."])

    assert result.exit_code == 1
    assert f"error: {taken} already exists; init never overwrites it" in result.stderr
    assert sorted(p.relative_to(tmp_path).as_posix() for p in tmp_path.rglob("*")) == before


@pytest.mark.parametrize(
    "name", ["my-app", "MyApp", "2fast", "class", "modulith", "modupy", "tests", "../up"]
)
def test_init_refuses_a_name_that_cannot_be_the_package(
    name: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)

    result = runner.invoke(app, ["init", name])

    assert result.exit_code == 1
    assert f"error: {name!r}" in result.stderr
    assert not list(tmp_path.parent.glob("up")) and not list(tmp_path.iterdir())
