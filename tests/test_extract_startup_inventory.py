"""Entrypoint and router registrations checked before publishing a service."""

from __future__ import annotations

import subprocess
import sys

import pytest
from typer.testing import CliRunner

from modulith._inspect import source_app, startup_listeners
from modulith.cli import _find_app, app
from modulith.extract import _worker_environment

runner = CliRunner()
_HANDLERS = """\
from modulith import listener
from fakeapp.contracts import Notice

@listener
async def notify(event: Notice):
    return "delivered"
"""
_FILES = {"contracts.py": "class Notice: pass\n", "mail/handlers.py": _HANDLERS}
_ROUTER = """\
from fastapi import APIRouter
router = APIRouter()

@router.get("/health")
async def check():
    return "ok"
"""
_LAZY = """\
def __getattr__(name):
    if name == "router":
        from .api import router
        return router
    raise AttributeError(name)
"""
_WEB = """\
from fastapi import FastAPI
from fakeapp.mail import router
app = FastAPI()
app.include_router(router, prefix="/mail")
"""
_FACTORY = """\
from functools import cache
from fastapi import FastAPI

@cache
def create_app():
    from fakeapp.mail import handlers
    return FastAPI()
"""


@pytest.fixture(autouse=True)
def _package(monkeypatch):
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")


def _extract(output, *options):
    return runner.invoke(app, ["extract", "mail", "--output", str(output), *options])


def _missing(result, output):
    assert result.exit_code == 1, result.output
    assert "missing listener registration" in result.stderr
    assert "fakeapp.mail.handlers.notify for fakeapp.contracts.Notice" in result.stderr
    assert "fakeapp.mail.handlers" not in sys.modules
    assert not output.parent.exists()


def _run_worker(output, *, route=False):
    worker = subprocess.run(
        [
            sys.executable,
            "-c",
            "import asyncio, sys\n"
            "from fastapi.testclient import TestClient\n"
            "from modulith._worker import create_app\n"
            "from modulith.runtime import _runtime\n"
            "app = create_app()\n"
            "from fakeapp.contracts import Notice\n"
            "handler, = _runtime.event_bus.listeners_for(Notice)\n"
            "print(asyncio.run(handler(Notice())))\n"
            "if sys.argv[1] == 'True':\n"
            "    print(TestClient(app).get('/mail/health').json())\n",
            str(route),
        ],
        cwd=output,
        env=_worker_environment(output),
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert worker.returncode == 0, worker.stderr
    assert worker.stdout.splitlines() == (["delivered", "ok"] if route else ["delivered"])


def test_unrelated_root_script_does_not_shadow_a_wrapped_app(make_fake_app, tmp_path):
    make_fake_app({"mail": ""})
    (tmp_path / "main.py").write_text("def app(): print('a script')\napp()\n")
    (tmp_path / "app.py").write_text(
        "from fastapi import FastAPI\n"
        "from starlette.middleware.cors import CORSMiddleware\n"
        "app = CORSMiddleware(FastAPI())\n"
    )
    assert _find_app("fakeapp") == "app"


@pytest.mark.parametrize("flags", [[], ["--force"]])
@pytest.mark.parametrize("layout", ["root", "alias", "shadow", "explicit"])
def test_extract_resolves_the_source_app(layout, flags, make_fake_app, tmp_path):
    files = {**_FILES, "web.py": _WEB + "from fakeapp.mail import handlers\n"}
    if layout == "root":
        (tmp_path / "main.py").write_text("from fakeapp.web import app\n")
    elif layout == "alias":
        files["web.py"] = _FACTORY
        (tmp_path / "app.py").write_text("from fakeapp.web import create_app as app\n")
    elif layout == "shadow":
        files["main.py"] = "raise AssertionError('unrelated script')\n"
        files["app.py"] = "from .web import app\n"
    else:
        files["main.py"] = _FACTORY
        flags = [*flags, "--app", "fakeapp.main:create_app"]
    make_fake_app({"mail": _ROUTER}, extra_files=files)
    output = tmp_path / "services" / "worker"
    _missing(_extract(output, *flags), output)


@pytest.mark.parametrize("flags", [[], ["--force"]])
@pytest.mark.parametrize(
    "statement",
    [
        "from fakeapp.mail import handlers",
        "from .mail.handlers import notify",
        "import fakeapp.mail.bootstrap",
    ],
)
def test_extract_detects_lifespan_import_without_running_startup(
    statement, flags, make_fake_app, tmp_path
):
    marker = tmp_path / "startup-called"
    main = f"""\
from contextlib import asynccontextmanager
from fastapi import FastAPI
from pathlib import Path

@asynccontextmanager
async def startup(app):
    Path({str(marker)!r}).touch()
    {statement}
    yield

app = FastAPI(lifespan=startup)
"""
    files = {**_FILES, "main.py": main, "mail/bootstrap.py": "from . import handlers\n"}
    files["mail/handlers.py"] = (
        f"from pathlib import Path\nPath({str(marker)!r}).touch()\n" + _HANDLERS
    )
    make_fake_app({"mail": ""}, extra_files=files)
    output = tmp_path / "services" / "worker"
    _missing(_extract(output, *flags), output)
    assert not marker.exists()


def test_startup_follows_only_reachable_imports_once(make_fake_app):
    make_fake_app(
        {"mail": ""},
        extra_files={
            **_FILES,
            "main.py": """
                from fastapi import FastAPI
                def startup():
                    from . import setup
                app = FastAPI(on_startup=[startup])
            """,
            "setup.py": "from .mail import bootstrap\n",
            "mail/bootstrap.py": """
                from typing import TYPE_CHECKING as checking
                from .install.wiring import ready
                if checking:
                    from . import other
                if False:
                    from . import other
                if __name__ == "__main__":
                    from . import other
                def unused():
                    from . import other
                label = "fakeapp.mail.other"
            """,
            "mail/install/__init__.py": (
                "from .. import bootstrap, handlers\nfrom ..handlers import notify\n"
            ),
            "mail/install/wiring.py": "ready = True\n",
            "mail/other.py": _HANDLERS,
        },
    )
    _, loaded = source_app(["fakeapp.main:app"], explicit=True)
    assert list(startup_listeners(loaded, "fakeapp.mail")) == [
        "fakeapp.mail.handlers.notify for fakeapp.contracts.Notice"
    ]
    assert not any(name.startswith("fakeapp.mail.") for name in sys.modules)


def test_factory_startup_inventory_excludes_nested_type_only_and_shutdown_imports(make_fake_app):
    files = {
        **_FILES,
        "mail/other.py": _HANDLERS,
        "main.py": """
            from contextlib import asynccontextmanager
            from typing import TYPE_CHECKING
            from fastapi import FastAPI
            from starlette.middleware.cors import CORSMiddleware

            def create_app():
                @asynccontextmanager
                async def startup(app):
                    if TYPE_CHECKING:
                        from .mail import other
                    def unused():
                        from .mail import other
                    import fakeapp.mail.handlers
                    yield
                    from .mail import other
                return CORSMiddleware(FastAPI(lifespan=startup))
        """,
    }
    make_fake_app({"mail": ""}, extra_files=files)
    _, loaded = source_app(["fakeapp.main:create_app"], explicit=True)
    assert list(startup_listeners(loaded, "fakeapp.mail")) == [
        "fakeapp.mail.handlers.notify for fakeapp.contracts.Notice"
    ]
    assert "fakeapp.mail.handlers" not in sys.modules
    assert "fakeapp.mail.other" not in sys.modules


@pytest.mark.parametrize(
    "entry",
    [
        "import typer\napp = typer.Typer()\n@app.command()\ndef report(period: str): pass\n",
        "import click\n@click.command()\ndef app(): raise AssertionError('called')\n"
        "app.__wrapped__ = app.callback\n",
        "class Command:\n    def __call__(self): raise AssertionError('called')\napp = Command()\n",
    ],
)
def test_extract_does_not_dispatch_a_cli(entry, make_fake_app, tmp_path):
    (tmp_path / "main.py").write_text("raise AssertionError('unrelated script')\n")
    make_fake_app({"mail": "from . import handlers\n"}, extra_files={**_FILES, "main.py": entry})
    output = tmp_path / "worker"
    result = _extract(output)
    assert result.exit_code == 0, result.output
    _run_worker(output)


@pytest.mark.parametrize("flags", [[], ["--force"]])
def test_extract_rejects_lazy_router_dependency_outside_service(
    flags, make_fake_app, tmp_path, monkeypatch
):
    (tmp_path / "localformat.py").write_text("VERSION = 1\n")
    monkeypatch.setenv("PYTHONPATH", str(tmp_path))
    make_fake_app(
        {"mail": _LAZY},
        extra_files={"main.py": _WEB, "mail/api.py": "import localformat\n" + _ROUTER},
    )
    output = tmp_path / "services" / "worker"
    result = _extract(output, *flags)
    assert result.exit_code == 1, result.output
    assert "localformat" in result.stderr and "outside the extracted service" in result.stderr
    assert not output.parent.exists()


@pytest.mark.parametrize("flags", [[], ["--force"]])
def test_extract_counts_lazy_router_listeners_and_checks_dependencies(
    flags, make_fake_app, tmp_path
):
    make_fake_app(
        {"mail": _LAZY},
        extra_files={
            **_FILES,
            "main.py": _WEB,
            "mail/api.py": "from . import handlers\nimport sqlalchemy\n" + _ROUTER,
        },
    )
    output = tmp_path / "worker"
    result = _extract(output, *flags)
    assert result.exit_code == 0, result.output
    assert "sqlalchemy" in result.stderr.lower()
    _run_worker(output, route=True)
