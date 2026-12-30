"""What a user's test suite sees of the transactional outbox with the pytest plugin."""

import re
from textwrap import dedent

import pytest

from modulith.testing import eventually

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

    def run(tests: str, *args: str, files: dict[str, str] | None = None) -> pytest.RunResult:
        for name, source in {**_FILES, **(files or {}), "tests/test_outbox.py": tests}.items():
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


# ---------------------------------------------------------------------------
# modulith_database and eventually
# ---------------------------------------------------------------------------

# The application of a user: its engine keeps connections, and nothing disposes of it.
_POOLED = {
    "shop/orders/__init__.py": _FILES["shop/orders/__init__.py"].replace(", poolclass=NullPool", "")
}
_NO_LEAK = ("-W", "error::ResourceWarning", "-W", "error::pytest.PytestUnraisableExceptionWarning")


def test_the_database_fixture_gives_each_test_an_outbox_of_its_own(suite) -> None:
    """Also to an application that has the outbox off, and with nothing left open."""
    result = suite(
        """
        import gc

        import pytest
        from sqlalchemy import func, select

        from modulith.adapters.postgres_outbox import EventPublicationRow
        from modulith.testing import eventually


        async def stored():
            from shop.orders import engine

            async with engine.connect() as connection:
                query = select(func.count()).select_from(EventPublicationRow)
                return (await connection.execute(query)).scalar_one()


        @pytest.mark.parametrize("order_id", ["a", "b"])
        async def test_an_order_is_shipped(modulith_database, modulith_app, order_id):
            from shop.orders import place_order, shipped

            assert await stored() == 0
            await place_order(order_id)
            assert await stored() == 1

            await eventually(lambda: order_id in shipped, seconds=20)
            assert shipped == [order_id]
            assert len(modulith_app.published_events) == 1


        async def test_that_ends_during_a_delivery(modulith_database):
            from shop.orders import place_order, shipping

            await place_order("slow")
            await eventually(shipping.is_set, seconds=20)


        def test_with_a_scenario(modulith_database, scenario):
            from shop.orders import OrderPlaced, place_order

            scenario.call(place_order, "c").expect_event(OrderPlaced).within(seconds=20)


        @pytest.mark.modulith_isolated
        async def test_isolated(modulith_database):
            from shop.orders import place_order, shipped

            await place_order("d")
            await eventually(lambda: shipped == ["d"], seconds=20)


        def test_without_it(modulith_app, monkeypatch):
            monkeypatch.setenv("MODULITH_OUTBOX_URL", "sqlite+aiosqlite:///unused.db")
            import shop.orders
            from modulith.builtin import outbox
            from modulith.runtime import _runtime

            _runtime.ensure_bootstrapped()
            assert outbox._store is None


        def test_collects():
            gc.collect()
        """,
        *_NO_LEAK,
        files={
            **_POOLED,
            "pyproject.toml": _FILES["pyproject.toml"].replace('outbox = "postgres"', ""),
        },
    )

    result.assert_outcomes(passed=7)


def test_an_event_that_is_not_delivered_fails_the_test(suite) -> None:
    result = suite(
        """
        from modulith.testing import eventually


        async def test_shipped(modulith_database, caplog):
            from shop.orders import place_order, shipped

            def is_shipped():
                assert shipped == ["a"], "the order was not shipped"

            await place_order("a")
            # Let the delivery fail before timing the assertion about its outcome.
            await eventually(lambda: "shop.orders.ship failed" in caplog.text, seconds=20)
            await eventually(is_shipped, seconds=1)
        """,
        files={
            "shop/orders/__init__.py": _FILES["shop/orders/__init__.py"].replace(
                "shipping.set()", "raise ConnectionError('no carrier')"
            )
        },
    )

    result.assert_outcomes(failed=1)
    result.stdout.fnmatch_lines(
        ["E * AssertionError: the order was not shipped", "*WARNING*shop.orders.ship failed*"]
    )


def test_a_project_keeps_or_extends_its_own_database_fixture(suite) -> None:
    own = """
        import sqlite3

        import pytest


        @pytest.fixture
        def modulith_database({requested}):
            {body}
    """
    test = """
        def test_it(modulith_database):
            assert modulith_database == "{expected}"
    """
    keeps = {"tests/conftest.py": own.format(requested="", body="return 'mine'")}
    extends = {
        "tests/conftest.py": own.format(
            requested="modulith_database",
            body="return modulith_database.partition('///')[0]",
        )
    }

    suite(test.format(expected="mine"), files=keeps).assert_outcomes(passed=1)
    suite(test.format(expected="sqlite+aiosqlite:"), files=extends).assert_outcomes(passed=1)


def test_an_application_that_names_another_database_does_not_start(suite) -> None:
    """Its events would go to that one, such as the one it is developed with."""
    result = suite(
        """
        async def test_an_order_is_shipped(modulith_database):
            from shop.orders import place_order

            await place_order("a")
        """,
        files={
            "shop/__init__.py": """
                import modulith

                modulith.configure(outbox_url="sqlite+aiosqlite:///development.db")
            """
        },
    )

    result.assert_outcomes(failed=1)
    result.stdout.fnmatch_lines(["*ConfigurationError: the application sets outbox_url with*"])


async def test_eventually_returns_what_the_check_returned_once_it_passes() -> None:
    answers = iter([False, None, 0, "shipped"])

    async def asks() -> object:
        answer = next(answers)
        assert answer is not None, "not yet"
        return answer

    assert await eventually(asks) == "shipped"
    assert await eventually(lambda: "a", seconds=0) == "a"


async def test_eventually_takes_a_check_that_only_asserts() -> None:
    calls: list[int] = []

    def three_calls() -> None:
        calls.append(1)
        assert len(calls) == 3

    assert await eventually(three_calls) is None
    assert len(calls) == 3


async def test_eventually_fails_as_the_check_did() -> None:
    calls: list[int] = []

    def fails() -> None:
        calls.append(1)
        assert not calls, f"call {len(calls)}"

    with pytest.raises(AssertionError) as failure:
        await eventually(fails, seconds=0.1)
    assert re.match(rf"call {len(calls)}\b", str(failure.value))
    assert len(calls) > 1

    with pytest.raises(AssertionError, match=r"check still returned \[\] after 0 s$"):
        await eventually(lambda: [], seconds=0)
    # Most likely a value that is not there yet, and no assertion that passed.
    with pytest.raises(AssertionError, match=r"returned None .* \(a lambda has to return"):
        await eventually(lambda: None, seconds=0)


async def test_eventually_does_not_wait_out_another_exception() -> None:
    with pytest.raises(ZeroDivisionError):
        await eventually(lambda: 1 // 0, seconds=60)


def test_modulith_database_sets_known_outbox_name_without_warning(
    modulith_database: str, caplog: pytest.LogCaptureFixture
) -> None:
    import logging
    import os

    from modulith.config import load_configuration

    assert os.environ.get("MODULITH_OUTBOX") == "postgres"
    with caplog.at_level(logging.WARNING):
        cfg = load_configuration()
    assert cfg.outbox == "postgres"
    assert not any("modupy's outboxes are" in r.getMessage() for r in caplog.records), caplog.text
