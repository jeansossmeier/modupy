"""What a user's test suite sees of the transactional outbox with the pytest plugin."""

from textwrap import dedent

import pytest

pytest_plugins = "pytester"

_FILES = {
    "pyproject.toml": """
        [project]
        name = "shop"
        version = "0"

        [tool.modulith]
        package = "shop"
        outbox = "postgres"

        [tool.pytest.ini_options]
        pythonpath = ["."]
        asyncio_mode = "auto"
    """,
    "shop/__init__.py": "",
    "shop/orders/__init__.py": """
        import asyncio
        import os
        import time
        from dataclasses import dataclass

        from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
        from sqlalchemy.pool import NullPool

        from modulith import event, listener, publish
        from modulith.builtin import outbox

        engine = create_async_engine(os.environ["MODULITH_OUTBOX_URL"], poolclass=NullPool)
        shipping = asyncio.Event()
        shipped: list[str] = []


        @event
        @dataclass(frozen=True)
        class OrderPlaced:
            order_id: str


        async def place_order(order_id: str) -> None:
            async with async_sessionmaker(engine)() as session:
                token = outbox.bind_session(session)
                await publish(OrderPlaced(order_id))
                await session.commit()
                outbox.unbind_session(token)


        @listener
        async def ship(event: OrderPlaced) -> None:
            shipping.set()
            if event.order_id == "slow":
                try:
                    await asyncio.sleep(60)
                finally:
                    time.sleep(0.5)  # the fixture's teardown overtakes the cancellation
            shipped.append(event.order_id)
    """,
    "tests/conftest.py": """
        import pytest
        from typer.testing import CliRunner

        from modulith.cli import app


        @pytest.fixture
        def database(modulith_app, monkeypatch, tmp_path):
            monkeypatch.setenv("MODULITH_OUTBOX_URL", f"sqlite+aiosqlite:///{tmp_path / 'shop.db'}")
            assert CliRunner().invoke(app, ["migrate"]).exit_code == 0
    """,
}


@pytest.fixture
def suite(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.delenv("MODULITH_OUTBOX_URL", raising=False)

    def run(tests: str, *args: str) -> pytest.RunResult:
        for name, source in {**_FILES, "tests/test_outbox.py": tests}.items():
            path = pytester.path / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(dedent(source), encoding="utf-8")
        return pytester.runpytest_subprocess("-p", "no:cacheprovider", *args, timeout=120)

    return run


def test_outbox_tests_leave_no_connection_open(suite) -> None:
    """A suite that turns warnings into errors sees each one that is left as a
    ResourceWarning, in whichever test the garbage collector runs."""
    result = suite(
        """
        import asyncio
        import gc

        import pytest


        @pytest.mark.parametrize("order_id", ["a", "b", "c"])
        async def test_an_order_is_shipped(database, order_id):
            from shop.orders import place_order, shipped

            await place_order(order_id)
            async with asyncio.timeout(20):
                while order_id not in shipped:
                    await asyncio.sleep(0.02)


        def test_scenario(database, scenario):
            from shop.orders import OrderPlaced, place_order

            scenario.call(place_order, "d").expect_event(OrderPlaced).within(seconds=20)


        def test_collects():
            gc.collect()
        """,
        "-W",
        "error::ResourceWarning",
        "-W",
        "error::pytest.PytestUnraisableExceptionWarning",
    )

    result.assert_outcomes(passed=5)


def test_a_test_that_ends_while_the_outbox_opens_a_connection_leaves_none_open(suite) -> None:
    result = suite(
        """
        import asyncio
        import gc
        import sqlite3
        import time

        import pytest

        connect = sqlite3.connect


        def slow_connect(*args, **kwargs):
            time.sleep(0.3)
            return connect(*args, **kwargs)


        async def test_an_order_is_shipped(database, monkeypatch):
            from shop.orders import place_order, shipped

            monkeypatch.setattr(sqlite3, "connect", slow_connect)
            await place_order("a")
            async with asyncio.timeout(20):
                while "a" not in shipped:
                    await asyncio.sleep(0.02)


        def test_collects():
            time.sleep(1)
            gc.collect()
        """,
        "-W",
        "error::ResourceWarning",
        "-W",
        "error::pytest.PytestUnraisableExceptionWarning",
    )

    result.assert_outcomes(passed=2)


def test_a_store_that_a_test_configures_is_gone_for_the_next(suite) -> None:
    """It would take the events of the next test's sessions for its own."""
    result = suite(
        """
        import pytest
        from sqlalchemy.ext.asyncio import create_async_engine

        from modulith.adapters import postgres_outbox
        from modulith.builtin import outbox
        from modulith.serializers import JsonEventSerializer


        def configure(directory):
            store = postgres_outbox.PostgresPublicationStore(
                create_async_engine(f"sqlite+aiosqlite:///{directory / 'shop.db'}")
            )
            outbox.configure(store, JsonEventSerializer(), start_loop=False)
            return store


        @pytest.fixture(scope="module", autouse=True)
        def lasting(tmp_path_factory):
            return configure(tmp_path_factory.mktemp("lasting"))


        @pytest.mark.parametrize("run", [1, 2])
        def test_own_store(modulith_app, tmp_path, lasting, run):
            assert postgres_outbox._active_store is lasting
            configure(tmp_path)
        """
    )

    result.assert_outcomes(passed=2)


def test_a_test_that_ends_during_a_delivery_logs_no_error(suite) -> None:
    result = suite(
        """
        import time


        def test_order(database, scenario):
            from shop.orders import OrderPlaced, place_order, shipping

            scenario.call(place_order, "slow").expect_event(OrderPlaced).within(seconds=20)
            deadline = time.monotonic() + 20
            while not shipping.is_set():
                assert time.monotonic() < deadline
                time.sleep(0.02)


        def test_later(modulith_app):
            time.sleep(1)
        """,
        "-o",
        "log_cli=true",
    )

    result.assert_outcomes(passed=2)
    result.stdout.no_fnmatch_line("*Error*")
    result.stdout.no_fnmatch_line("*could not release*")
