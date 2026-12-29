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
    """Write ``files`` into a project directory and return the output of ``python main.py``,
    or of ``python`` with the arguments given."""

    def _run(files: dict[str, str], *args: str, exit_code: int = 0, **extra_env: str) -> str:
        for name, source in files.items():
            path = tmp_path / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(dedent(source), encoding="utf-8")
        env = {k: v for k, v in os.environ.items() if not k.startswith("MODULITH_")}
        child = subprocess.run(
            [sys.executable, *(args or ("main.py",))],
            cwd=tmp_path,
            env={**env, "PYTHONPATH": str(tmp_path), "COLUMNS": "200", **extra_env},
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            encoding="utf-8",
            timeout=60,
        )
        assert child.returncode == exit_code, child.stdout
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
            # Keep a concurrent import's stderr from splitting a result line.
            results = {}

            def run(name, call):
                try:
                    call()
                except BaseException as exc:
                    results[name] = f"raised {type(exc).__name__} {exc}"
                else:
                    results[name] = "finished"

            threads = [
                threading.Thread(target=run, args=item, daemon=True) for item in work.items()
            ]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(20)
            for name in work:
                if name in results:
                    print(name, results[name])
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
    assert "INFO package=shop," in output, output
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


_AUDIT_LIBRARY = """
    from dataclasses import dataclass
    from modulith import event, listener

    @event
    @dataclass(frozen=True)
    class Audited:
        n: int

    @listener
    def note(evt: Audited) -> None: ...
"""

# An installed application: its events in a distribution of their own, its listener
# found by discovery only, and the first publish made by its own code.
_INSTALLED = {
    "site-packages/acme_contracts/__init__.py": _EVENTS,
    "site-packages/shop/__init__.py": "",
    "site-packages/shop/payments/__init__.py": _LISTENER.replace(
        "shop.contracts", "acme_contracts"
    ),
    "site-packages/shop/orders/__init__.py": """
        from modulith import publish_sync
        from acme_contracts import OrderPlaced

        def place():
            publish_sync(OrderPlaced("o1"))
    """,
    "main.py": """
        import sys
        sys.path.insert(0, "site-packages")
        from shop.orders import place
        place()
    """,
}


@pytest.mark.parametrize(
    "folder",
    [
        {},
        {"pyproject.toml": '[project]\nname = "acme-shop"\n'},
        # The folder of another project, whose package is importable from there.
        {"pyproject.toml": '[project]\nname = "tools"\n', "tools/__init__.py": ""},
        {
            "pyproject.toml": '[project]\nname = "tools"\n',
            "site-packages/tools/__init__.py": "",
        },
        # A library with a listener of its own, imported first.
        {
            "site-packages/acme_audit/__init__.py": _AUDIT_LIBRARY,
            "main.py": f"import site_first, acme_audit\n{dedent(_INSTALLED['main.py'])}",
            "site_first.py": "import sys\nsys.path.insert(0, 'site-packages')\n",
        },
    ],
)
@pytest.mark.parametrize("contracts", ["site-packages/acme_contracts/__init__.py", "contracts.py"])
def test_an_installed_application_whose_events_live_elsewhere(
    run_app: RunApp, folder: dict[str, str], contracts: str
) -> None:
    """The package of the event has no listener; the installed code that publishes is
    the application, whatever the folder it is started in."""
    files = {**_INSTALLED, **folder}
    if contracts == "contracts.py":
        files = {name: text.replace("acme_contracts", "contracts") for name, text in files.items()}
        files[contracts] = _EVENTS
    assert run_app(files).strip() == "charged o1"


@pytest.mark.parametrize("project", ["shop", None])
@pytest.mark.parametrize("home", ["", "site-packages/"])
def test_an_installed_library_that_publishes_for_the_application(
    run_app: RunApp, home: str, project: str | None
) -> None:
    """The library calls modulith itself, but the listeners are in the application."""
    output = run_app(
        {
            **{f"{home}{name}": text for name, text in _SERVED.items() if name != "main.py"},
            "site-packages/platform_kit/__init__.py": """
                from modulith import publish_sync

                def send(event):
                    publish_sync(event)
            """,
            "main.py": """
                import sys
                sys.path.insert(0, "site-packages")
                from platform_kit import send
                from shop.contracts import OrderPlaced
                send(OrderPlaced("o1"))
            """,
            **({"pyproject.toml": f'[project]\nname = "{project}"\n'} if project else {}),
        }
    )
    assert output.count("charged o1") == 1, output


@pytest.mark.parametrize("project", ["my-service", None])
@pytest.mark.parametrize("contracts", ["contracts.py", "contracts/__init__.py"])
@pytest.mark.parametrize(
    "publish",
    [
        "publish_sync(OrderPlaced('o1'))",
        # A listener of a library is no sign that the package was right.
        "import acme_audit; publish_sync(OrderPlaced('o1'))",
        # What a web framework does for a background task.
        "from fw import call; call(publish_sync, OrderPlaced('o1'))",
    ],
)
def test_events_that_only_a_contracts_package_points_at_stop_the_first_publish(
    run_app: RunApp, project: str | None, contracts: str, publish: str
) -> None:
    """The modules are in ``shop``, which nothing names: guessing the package of the event
    would start without them and lose every event."""
    output = run_app(
        {
            contracts: _EVENTS,
            "shop/__init__.py": "",
            "shop/payments/__init__.py": _LISTENER.replace("shop.contracts", "contracts"),
            "site-packages/fw/__init__.py": "def call(func, *args): func(*args)\n",
            "site-packages/acme_audit/__init__.py": _AUDIT_LIBRARY,
            "main.py": f"""
                import sys
                sys.path.insert(0, "site-packages")
                from modulith import publish_sync
                from contracts import OrderPlaced
                {publish}
            """,
            **({"pyproject.toml": f'[project]\nname = "{project}"\n'} if project else {}),
        },
        exit_code=1,
    )
    (error,) = (line for line in output.splitlines() if "ConfigurationError" in line)
    assert "Could not auto-detect the application package" in error, output
    assert "points at 'contracts'" in error, output
    assert "[tool.modulith].package = 'myapp'" in output, output


def test_a_script_that_publishes_an_event_nobody_listens_to_yet(run_app: RunApp) -> None:
    """The package is right, as its other listener shows, so the script goes on."""
    output = run_app(
        {
            **_SERVED,
            "shop/contracts/__init__.py": _EVENTS
            + """
    @event
    @dataclass(frozen=True)
    class Refunded:
        order_id: str
""",
            "main.py": """
                from modulith import publish_sync
                from shop.contracts import OrderPlaced, Refunded
                publish_sync(Refunded("o1"))
                publish_sync(OrderPlaced("o1"))
            """,
        }
    )
    assert output.strip() == "charged o1", output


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


# ---------------------------------------------------------------------------
# configure() at the top of the application package's __init__.py
# ---------------------------------------------------------------------------

_CONFIGURED = {
    **_SERVED,
    "shop/__init__.py": """
        import os

        from modulith import configure

        configure(
            production=os.environ.get("DEPLOY_ENV") == "prod",
            outbox="memory",
            workers={"payments": 2},
            broker_options={"state_dir": os.environ.get("STATE_DIR", "state")},
        )
    """,
    "pyproject.toml": '[project]\nname = "shop"\n',
}


@pytest.mark.parametrize("package", ["", 'package = "shop"'])
def test_configure_in_the_package_counts_when_modulith_starts_first(
    run_app: RunApp, package: str
) -> None:
    """The start file publishes without importing the package. What it configures
    itself wins over the package's own values."""
    output = run_app(
        {
            **_CONFIGURED,
            "pyproject.toml": f'[project]\nname = "shop"\n[tool.modulith]\n{package}\n',
            "main.py": """
                from modulith import bootstrap, configure
                from modulith.runtime import _runtime

                configure(broker_options={"state_dir": "mine"})
                bootstrap()
                config = _runtime.config
                print(config.package, config.production, config.workers, config.broker_options)
            """,
        },
        DEPLOY_ENV="prod",
    )
    assert output.strip() == "shop True {'payments': 2} {'state_dir': 'mine'}", output


@pytest.mark.parametrize("command", ["verify", "info", "doctor", "docs"])
def test_configure_in_the_package_reaches_the_commands(run_app: RunApp, command: str) -> None:
    output = run_app(_CONFIGURED, "-m", "modulith", command, DEPLOY_ENV="prod")
    if command == "info":
        assert "production:    True" in output, output


def test_configure_in_the_package_reaches_the_supervisor_and_the_workers(run_app: RunApp) -> None:
    """The supervisor imports no application code, so the inspecting child reports
    what the package configured; a worker imports the package before it starts."""
    output = run_app(
        {
            **_CONFIGURED,
            "main.py": """
                from modulith import cli
                from modulith.runtime import _runtime

                package = cli._configure_process_runtime("shop.main:app")
                found = cli._inspect_application(
                    package, app_module="shop.main:app", log_level="error",
                    verify_warn=False, isolate=None,
                )
                _runtime.configure(**found.configured)
                _runtime.configure(auto_discover=False)
                _runtime.ensure_bootstrapped()
                config = _runtime.config
                print("supervisor", found.modules, config.production, config.workers, config.topology)
                import sys
                assert "shop" not in sys.modules
            """,
            "worker.py": """
                from modulith._worker import create_app
                from modulith.runtime import _runtime

                create_app()
                config = _runtime.config
                print("worker", config.production, config.workers, config.topology)
            """,
        },
        DEPLOY_ENV="prod",
    )
    assert "supervisor ['payments'] True {'payments': 2} processes" in output, output
    output = run_app(
        {},
        "worker.py",
        DEPLOY_ENV="prod",
        MODULITH_MODULE="payments",
        MODULITH_APP_PACKAGE="shop",
    )
    assert "worker True {'payments': 2} processes" in output, output


def test_production_with_an_outbox_the_package_configures(run_app: RunApp) -> None:
    """`run` refuses production without an outbox, but only once the package had its say."""
    files = {
        **_CONFIGURED,
        "main.py": """
            import modulith.cli as cli

            cli._exec_uvicorn = print
            cli.app(["run", "shop.main:app"])
        """,
    }
    output = run_app(files, MODULITH_PRODUCTION="true", DEPLOY_ENV="prod")
    assert "modulith run → shop.main:app" in output, output

    output = run_app({**files, "shop/__init__.py": ""}, MODULITH_PRODUCTION="true", exit_code=1)
    assert "error: Cannot start in production mode" in output, output


def test_migrate_uses_the_outbox_url_the_package_configures(
    run_app: RunApp, tmp_path: Path
) -> None:
    output = run_app(
        {
            **_CONFIGURED,
            "shop/__init__.py": """
                import os
                from modulith import configure

                configure(outbox="postgres", outbox_url=os.environ["DATABASE_URL"])
            """,
        },
        "-m",
        "modulith",
        "migrate",
        DATABASE_URL=f"sqlite+aiosqlite:///{(tmp_path / 'app.db').as_posix()}",
    )
    assert "migrated sqlite:///" in output, output
    assert (tmp_path / "app.db").is_file()


def test_configure_in_a_module_says_where_to_put_it(run_app: RunApp) -> None:
    output = run_app(
        {
            **_CONFIGURED,
            "shop/payments/__init__.py": "from modulith import configure\nconfigure()\n",
        },
        "-m",
        "modulith",
        "verify",
        exit_code=1,
    )
    assert "at the top of the application package's __init__.py" in output, output


def test_an_inspection_is_heard_out_by_a_terminal_that_is_slow(run_app: RunApp) -> None:
    output = run_app(
        {
            **_CONFIGURED,
            "shop/payments/__init__.py": """
                for number in range(4):
                    print("line", number)
                print("the last one", end="")
            """,
            "main.py": """
                import time

                import typer

                from modulith import cli

                echo = typer.echo

                def slow_echo(message, **options):
                    time.sleep(0.7)
                    echo(message, **options)

                typer.echo = slow_echo
                cli._inspect_application(
                    "shop", app_module="shop.main:app", log_level="error",
                    verify_warn=False, isolate=None,
                )
                echo("returned", err=True)
            """,
        },
    )
    said, _, after = output.partition("returned")
    assert "line 3" in said and "the last one" in said, output
    assert not after.strip(), output


def test_the_limit_for_importing_the_app_leaves_out_what_the_check_loads_itself(
    run_app: RunApp,
) -> None:
    """FastAPI alone can take seconds to load from a cold disk or on a busy machine."""
    output = run_app(
        {
            **_CONFIGURED,
            "main.py": """
                import time

                from modulith import _inspect, _worker, bootstrap
                from modulith.runtime import _runtime

                module_router = _worker.module_router

                def slow(module):
                    time.sleep(1)
                    return module_router(module)

                _worker.module_router = slow
                bootstrap()
                _inspect._report_app_differences(
                    "shop.mian:app", "shop", ["payments"], ["payments"], _runtime.config, 0.5
                )
            """,
        }
    )
    assert "there is no module 'shop.mian'" in output
    assert "its import took" not in output


@pytest.mark.skipif(sys.platform == "win32", reason="needs process groups")
@pytest.mark.parametrize("where", ["shop/__init__.py", "shop/main.py"])
def test_an_import_that_leaves_a_process_running_does_not_hold_the_inspection_up(
    run_app: RunApp, where: str
) -> None:
    """The process inherits the output of the inspection and would keep it open."""
    output = run_app(
        {
            **_CONFIGURED,
            "shop/payments/__init__.py": """
                from fastapi import APIRouter

                router = APIRouter()

                @router.get("/")
                def index() -> None: ...
            """,
            where: """
                import subprocess, sys

                left = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(600)"])
                print("started", left.pid)
            """,
            "main.py": """
                from modulith import cli

                found = cli._inspect_application(
                    "shop", app_module="shop.main:app", log_level="error",
                    verify_warn=False, isolate=None,
                )
                print("found", found.modules)
            """,
            "running.py": """
                import subprocess, sys

                state = subprocess.run(["ps", "-o", "stat=", "-p", sys.argv[1]], capture_output=True)
                print("running", state.stdout.strip()[:1] not in (b"", b"Z"))
            """,
        },
    )
    assert "found ['payments']" in output, output
    pid = output.partition("started ")[2].split()[0]
    assert "running False" in run_app({}, "running.py", pid)


_AWAY_FROM_DISCOVERY = {
    "pyproject.toml": """
        [tool.modulith]
        package = "shop"
        auto_discover = false
        strict_boundaries = true
    """,
    "shop/__init__.py": "",
    "shop/contracts/__init__.py": _EVENTS,
    "shop/payments/__init__.py": _LISTENER,
    "shop/payments/_store.py": "rows = []\n",
    "shop/reports/__init__.py": "from shop.payments._store import rows\n",
    "main.py": """
        from modulith import cli

        found = cli._inspect_application(
            "shop", app_module="shop.main:app", log_level="warning", verify_warn=True, isolate=None
        )
        print("found", found.modules, found.consumers)
    """,
}


def test_dev_warns_about_boundaries_with_auto_discover_off(run_app: RunApp) -> None:
    """``auto_discover = false`` is about what the application imports as it starts. The
    checks still see the modules, and refuse nothing that started without them."""
    output = run_app(_AWAY_FROM_DISCOVERY)
    assert "[ERROR] reports: no-internal-imports" in output, output
    assert "found ['payments', 'reports'] {'shop.contracts.OrderPlaced': ['payments']}" in output


def test_a_broken_module_with_auto_discover_off_leaves_the_consumers_unknown(
    run_app: RunApp,
) -> None:
    """Its worker fails, the others start, and they send every event to the broker."""
    output = run_app(
        {**_AWAY_FROM_DISCOVERY, "shop/reports/__init__.py": "raise RuntimeError('boom')\n"}
    )
    assert "RuntimeError: boom" in output, output
    assert "found ['payments', 'reports'] None" in output, output


def test_run_warns_about_a_subscription_of_no_module(run_app: RunApp) -> None:
    output = run_app(
        {
            **_AWAY_FROM_DISCOVERY,
            "pyproject.toml": """
                [tool.modulith]
                package = "shop"
                subscription_source = "config"
                [tool.modulith.subscriptions]
                payment = ["shm:orders"]
            """,
        }
    )
    assert "names 'payment'" in output, output
    assert "Did you mean 'payments'?" in output, output
