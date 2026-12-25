"""How a real application starts modulith, in a process of its own.

Threads that wait for each other's imports, and package detection from the call
stack, depend on frames pytest would add to, so each test runs a small
application in a child process with a hard timeout.
"""

from __future__ import annotations

import os
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path
from textwrap import dedent

import pytest

RunApp = Callable[..., str]


@pytest.fixture
def run_app(tmp_path: Path) -> RunApp:
    """Write ``files`` into a project directory and return the output of ``main.py``."""

    def _run(files: dict[str, str], *, main: str = "main.py") -> str:
        for name, source in files.items():
            path = tmp_path / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(dedent(source), encoding="utf-8")
        env = {k: v for k, v in os.environ.items() if not k.startswith("MODULITH_")}
        child = subprocess.run(
            [sys.executable, main],
            cwd=tmp_path,
            env={**env, "PYTHONPATH": str(tmp_path)},
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            encoding="utf-8",
            timeout=60,
        )
        assert child.returncode == 0, child.stdout
        return child.stdout

    return _run


_EVENTS = """
    from dataclasses import dataclass

    from modulith import event

    @event
    @dataclass(frozen=True)
    class OrderPlaced:
        order_id: str
"""

_LISTENER = """
    from modulith import listener
    from shop.contracts import OrderPlaced

    @listener
    def charge(evt: OrderPlaced) -> None:
        print("charged", evt.order_id)
"""


# ---------------------------------------------------------------------------
# A bootstrap and an import of a module, at the same time
# ---------------------------------------------------------------------------

# `run_both` runs two callables in threads and reports each one's outcome.
# Importing `slow_import` parks a module's import until the other thread's
# bootstrap waits for it.
_THREADS = {
    "threads.py": """
        import threading

        def run_both(**work):
            def run(name, call):
                try:
                    call()
                except BaseException as exc:
                    print(name, "raised", type(exc).__name__, exc)
                else:
                    print(name, "finished")

            threads = [
                threading.Thread(target=run, args=item, daemon=True) for item in work.items()
            ]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(20)
            print("stuck:", sum(thread.is_alive() for thread in threads))
    """,
    "signals.py": """
        import threading

        importing = threading.Event()
        bootstrapping = threading.Event()
    """,
    "slow_import.py": """
        import time

        import signals

        signals.importing.set()
        signals.bootstrapping.wait(10)
        time.sleep(0.5)
    """,
    "main.py": """
        import signals
        from modulith import configure, publish_sync
        from shop.contracts import OrderPlaced
        from threads import run_both

        configure(package="shop")

        def publish():
            signals.importing.wait(10)
            signals.bootstrapping.set()
            publish_sync(OrderPlaced("o1"))

        def lazy_import():
            import shop.payments

        run_both(publish=publish, lazy_import=lazy_import)
    """,
}


def test_first_publish_while_another_thread_imports_a_module(run_app: RunApp) -> None:
    """A route with an import inside it runs in one thread while the first publish
    bootstraps in another: both finish, and the module's listener runs once."""
    output = run_app(
        {
            **_THREADS,
            "shop/__init__.py": "",
            "shop/contracts/__init__.py": _EVENTS,
            "shop/payments/__init__.py": f"import slow_import\n{dedent(_LISTENER)}",
        }
    )
    assert "stuck: 0" in output, output
    assert "publish finished" in output, output
    assert "lazy_import finished" in output, output
    assert output.count("charged o1") == 1, output


def test_module_that_publishes_on_import_during_a_bootstrap_raises(run_app: RunApp) -> None:
    """A module publishes while it is imported, and another thread's bootstrap is
    waiting for that import. Neither can go on, so the publish says what is wrong."""
    output = run_app(
        {
            **_THREADS,
            "shop/__init__.py": "",
            "shop/contracts/__init__.py": _EVENTS,
            "shop/payments/__init__.py": """
                import slow_import
                from modulith import publish_sync
                from shop.contracts import OrderPlaced

                publish_sync(OrderPlaced("import-time"))
            """,
        }
    )
    assert "stuck: 0" in output, output
    assert "publish raised ConfigurationError" in output, output
    (stopped,) = (line for line in output.splitlines() if line.startswith("lazy_import"))
    assert stopped.startswith("lazy_import raised ConfigurationError"), stopped
    assert "'shop.payments'" in stopped, stopped
    assert "publish after startup" in stopped, stopped


# ---------------------------------------------------------------------------
# Which package is the application
# ---------------------------------------------------------------------------

# A main.py that serves `shop.main:app` under uvicorn for one start and stop, and
# an app whose lifespan makes the first publish the way `HOW` says.
_SERVED = {
    "shop/__init__.py": "",
    "shop/contracts/__init__.py": _EVENTS,
    "shop/payments/__init__.py": _LISTENER,
    "main.py": """
        import logging
        import uvicorn

        logging.basicConfig(level="INFO", format="%(levelname)s %(message)s")
        server = uvicorn.Server(uvicorn.Config("shop.main:app", port=0, log_config=None))
        server.should_exit = True
        server.run()
    """,
}
_FIRST_PUBLISH_BY = {
    "background_task": """
        tasks = BackgroundTasks()
        tasks.add_task(publish, OrderPlaced("o1"))
        await tasks()
    """,
    "create_task": """
        await asyncio.create_task(publish(OrderPlaced("o1")))
    """,
}


@pytest.mark.parametrize("how", list(_FIRST_PUBLISH_BY))
@pytest.mark.parametrize("project", ["shop", "my-service", None])
def test_first_publish_made_by_the_web_framework(
    run_app: RunApp, how: str, project: str | None
) -> None:
    """The nearest caller is starlette or uvicorn, which is never the application."""
    body = dedent(_FIRST_PUBLISH_BY[how]).strip().replace("\n", "\n    ")
    output = run_app(
        {
            **_SERVED,
            "shop/main.py": f"""\
import asyncio
from contextlib import asynccontextmanager
from fastapi import BackgroundTasks, FastAPI
from modulith import publish
from shop.contracts import OrderPlaced

@asynccontextmanager
async def lifespan(app):
    {body}
    yield

app = FastAPI(lifespan=lifespan)
""",
            **({"pyproject.toml": f'[project]\nname = "{project}"\n'} if project else {}),
        }
    )
    assert "detected application package 'shop'" in output, output
    assert output.count("charged o1") == 1, output


def test_bootstrap_from_a_main_file_beside_the_package(run_app: RunApp) -> None:
    output = run_app(
        {
            **_SERVED,
            "pyproject.toml": '[project]\nname = "shop"\n',
            "shop/main.py": "",
            "server.py": """
                from modulith import bootstrap, publish_sync
                from shop.contracts import OrderPlaced

                def start():
                    bootstrap()
                    publish_sync(OrderPlaced("o1"))
            """,
            "main.py": "import server\nserver.start()\n",
        }
    )
    assert output.count("charged o1") == 1, output


@pytest.mark.parametrize("project", ["shop", None])
def test_first_publish_made_by_a_test_file(run_app: RunApp, project: str | None) -> None:
    """Whatever the test imported, the application's own modules are the ones loaded."""
    output = run_app(
        {
            **_SERVED,
            "tests/test_orders.py": """
                from modulith import publish_sync
                from shop.contracts import OrderPlaced

                def test_order():
                    publish_sync(OrderPlaced("o1"))
            """,
            "main.py": "from tests.test_orders import test_order\ntest_order()\n",
            **({"pyproject.toml": f'[project]\nname = "{project}"\n'} if project else {}),
        }
    )
    assert output.count("charged o1") == 1, output


def test_the_calling_package_wins_over_the_project_name(run_app: RunApp) -> None:
    """A repository of several packages: the one that publishes is the application."""
    output = run_app(
        {
            **_SERVED,
            "pyproject.toml": '[project]\nname = "platform-tools"\n',
            "platform_tools/__init__.py": "",
            "shop/orders/__init__.py": """
                from modulith import publish_sync
                from shop.contracts import OrderPlaced

                def place():
                    publish_sync(OrderPlaced("o1"))
            """,
            "main.py": "from shop.orders import place\nplace()\n",
        }
    )
    assert output.count("charged o1") == 1, output


def test_an_installed_application_that_starts_itself(run_app: RunApp) -> None:
    output = run_app(
        {
            **{f"site-packages/{name}": source for name, source in _SERVED.items()},
            "site-packages/shop/cli.py": """
                from modulith import bootstrap, publish_sync
                from shop.contracts import OrderPlaced

                def start():
                    bootstrap()
                    publish_sync(OrderPlaced("o1"))
            """,
            "main.py": """
                import sys
                sys.path.insert(0, "site-packages")
                from shop.cli import start
                start()
            """,
        }
    )
    assert output.count("charged o1") == 1, output


_ONE_FILE = """
    import logging

    from modulith import bootstrap, event, listener, publish_sync
    from dataclasses import dataclass

    logging.basicConfig(format="%(levelname)s %(message)s")

    @event
    @dataclass(frozen=True)
    class Asked:
        n: int
"""


def test_an_application_in_one_file_starts_without_a_warning(run_app: RunApp) -> None:
    output = run_app(
        {
            "pyproject.toml": '[project]\nname = "my-service"\n',
            "app.py": _ONE_FILE
            + """
    @listener
    def answer(evt: Asked) -> None:
        print("answered", evt.n)

    def start():
        bootstrap()
        publish_sync(Asked(1))
""",
            "main.py": "import app\napp.start()\n",
        }
    )
    assert output.strip() == "answered 1", output


def test_a_guessed_package_without_any_listener_is_a_warning(run_app: RunApp) -> None:
    """The start file sits beside the package and nothing names the package: every
    event would be dropped, so the log says which package was taken and what to set."""
    output = run_app(
        {
            **_SERVED,
            "app.py": _ONE_FILE + "\n    def start():\n        bootstrap()\n",
            "main.py": "import app\napp.start()\n",
        }
    )
    (warning,) = output.splitlines()
    assert warning.startswith("WARNING no @listener was found in 'app'"), warning
    assert '[tool.modulith] package = "' in warning, warning
