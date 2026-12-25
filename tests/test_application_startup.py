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
