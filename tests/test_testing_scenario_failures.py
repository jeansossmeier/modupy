"""A scenario of more than one step, and what a scenario that fails tells the developer.

Note: like tests/test_testing_plugin.py, this file deliberately does *not*
use ``from __future__ import annotations`` so that ``@listener`` sees real
annotation objects (module-level event classes).
"""

import asyncio
import subprocess
import sys
import threading
from dataclasses import dataclass
from textwrap import dedent

import pytest

from modulith import event, listener, publish, publish_sync
from modulith.decorators import configure
from modulith.testing import ModulithTestApp, Scenario

pytest_plugins = "pytester"


@event
@dataclass(frozen=True)
class Placed:
    order_id: str


@event
@dataclass(frozen=True)
class Paid:
    order_id: str


@event
@dataclass(frozen=True)
class Shipped:
    order_id: str


@pytest.fixture(autouse=True)
def _bare_runtime(modulith_app: ModulithTestApp) -> None:
    configure(package="modulith_scenario_metatest", auto_discover=False)


def _miss(scenario: Scenario, seconds: float = 0.2) -> str:
    with pytest.raises(AssertionError) as caught:
        scenario.within(seconds)
    return str(caught.value)


# ---------------------------------------------------------------------------
# More than one step
# ---------------------------------------------------------------------------


def test_a_call_after_a_publish_runs_the_call_and_not_the_publish(scenario, modulith_app) -> None:
    scenario.publish(Paid("1")).expect_event(Paid).within(2)

    second = scenario.call(publish_sync, Paid("2")).expect_event(Paid).within(2)

    assert second == Paid("2")
    assert modulith_app.published_events == [Paid("1"), Paid("2")]


def test_a_publish_after_a_call_runs_the_publish_and_not_the_call(scenario, modulith_app) -> None:
    scenario.call(publish_sync, Paid("1")).expect_event(Paid).within(2)

    second = scenario.publish(Paid("2")).expect_event(Paid).within(2)

    assert second == Paid("2")
    assert modulith_app.published_events == [Paid("1"), Paid("2")]


def test_the_filter_of_one_step_does_not_apply_to_the_next(scenario) -> None:
    scenario.publish(Paid("1")).expect_event(Paid).matching(lambda e: e.order_id == "1").within(2)

    assert scenario.publish(Paid("2")).expect_event(Paid).within(2) == Paid("2")


def test_a_step_that_failed_does_not_leak_into_the_next(scenario) -> None:
    scenario.publish(Paid("1")).expect_event(Paid).matching(lambda e: False)
    _miss(scenario)

    assert scenario.publish(Paid("2")).expect_event(Paid).within(2) == Paid("2")


def test_a_second_expectation_looks_at_the_same_run_of_the_trigger(scenario, modulith_app) -> None:
    @listener
    async def charge(evt: Placed) -> None:
        await publish(Paid(evt.order_id))

    assert scenario.publish(Placed("1")).expect_event(Paid).within(2) == Paid("1")
    assert scenario.expect_event(Placed).within(2) == Placed("1")

    assert modulith_app.published_events_of_type(Placed) == [Placed("1")]


def test_a_second_expectation_sees_events_published_after_a_reset(scenario, modulith_app) -> None:
    scenario.publish(Placed("1")).expect_event(Placed).within(2)
    modulith_app.reset()
    later = threading.Timer(0.1, publish_sync, [Paid("1")])
    later.start()

    assert scenario.expect_event(Paid).within(5) == Paid("1")


def test_within_again_repeats_the_step(scenario, modulith_app) -> None:
    scenario.publish(Paid("1")).expect_event(Paid).within(2)
    scenario.within(2)

    assert modulith_app.published_events == [Paid("1"), Paid("1")]


# ---------------------------------------------------------------------------
# What a miss says
# ---------------------------------------------------------------------------


def test_a_miss_lists_the_events_and_who_received_them(scenario) -> None:
    @listener
    async def reserve(evt: Placed) -> None:
        pass

    message = _miss(scenario.publish(Placed("1")).expect_event(Paid))

    assert message.startswith("expected event Paid not seen within 0.2s\n")
    assert "\n  Placed(order_id='1')\n    -> " in message
    assert "reserve: done" in message
    assert "likely cause: none of the listeners below published it" in message


def test_a_miss_names_an_event_that_reached_no_listener(scenario) -> None:
    message = _miss(scenario.publish(Placed("1")).expect_event(Paid))

    assert "likely cause: no listener received Placed(order_id='1')" in message
    assert "modulith found no module in 'modulith_scenario_metatest'" in message


def test_a_miss_names_the_modules_that_modulith_found(make_fake_app, scenario) -> None:
    from modulith.runtime import _runtime

    make_fake_app({"orders": "", "payments": ""}, package_name="seenshop")
    _runtime.configure(package="seenshop", auto_discover=True)

    message = _miss(scenario.publish(Placed("1")).expect_event(Paid))

    assert "modulith found these modules in 'seenshop': orders, payments" in message


def test_a_miss_says_that_nothing_was_published(scenario) -> None:
    message = _miss(scenario.call(lambda: None).expect_event(Paid))

    assert "likely cause: the trigger published no event" in message


def test_a_miss_says_that_the_filter_refused_every_event(scenario) -> None:
    @listener
    async def charge(evt: Placed) -> None:
        await publish(Paid("1"))
        await publish(Paid("2"))

    message = _miss(scenario.publish(Placed("1")).expect_event(Paid).matching(lambda e: False))

    assert "likely cause: matching(...) returned False for each of the 2 Paid published" in message
    assert "Paid(order_id='2')" in message


def test_a_miss_names_the_trigger_and_the_listener_still_running(scenario) -> None:
    @listener
    async def slow(evt: Placed) -> None:
        await asyncio.sleep(30)

    async def place_order() -> None:
        await publish(Placed("1"))

    message = _miss(scenario.call(place_order).expect_event(Paid), seconds=0.5)

    assert "likely cause: " in message
    assert "place_order() was still running" in message
    assert "slow: still running" in message

    message = _miss(scenario.publish(Placed("2")).expect_event(Paid), seconds=0.5)

    assert "likely cause: the publish of Placed(order_id='2') was still running" in message
    assert "slow: still running" in message


def test_a_miss_names_the_listener_that_failed_and_its_error(scenario) -> None:
    @listener
    async def charge(evt: Placed) -> None:
        raise RuntimeError("card declined")

    async def places_the_order_whatever_happens() -> None:
        try:
            await publish(Placed("1"))
        except RuntimeError:
            pass

    message = _miss(scenario.call(places_the_order_whatever_happens).expect_event(Paid))

    assert "charge failed on Placed(order_id='1') with RuntimeError: card declined" in message
    assert "charge: failed with RuntimeError: card declined" in message


@pytest.mark.parametrize(
    ("commits", "cause"),
    [
        (False, "charge has not finished with Placed(order_id='1'): saved in the outbox, not"),
        (True, "charge failed on Placed(order_id='1') with RuntimeError: card declined"),
    ],
    ids=["never-committed", "listener-failed"],
)
def test_a_miss_says_what_became_of_an_event_in_the_outbox(
    scenario, tmp_path, commits: bool, cause: str
) -> None:
    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
    from sqlalchemy.pool import NullPool

    from modulith.adapters.postgres_outbox import Base, PostgresPublicationStore
    from modulith.builtin import outbox
    from modulith.serializers import JsonEventSerializer

    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'miss.db'}", poolclass=NullPool)
    outbox.configure(
        PostgresPublicationStore(engine),
        JsonEventSerializer(allowed_event_types=[Placed]),
        start_loop=False,
    )

    @listener
    async def charge(evt: Placed) -> None:
        raise RuntimeError("card declined")

    async def create_tables() -> None:
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)

    asyncio.run(create_tables())  # not on the clock of the scenario

    async def place_order() -> None:
        async with async_sessionmaker(engine)() as session:
            token = outbox.bind_session(session)
            await publish(Placed("1"))
            if commits:
                await session.commit()
            outbox.unbind_session(token)

    message = _miss(scenario.call(place_order).expect_event(Paid), seconds=5)

    assert cause in message


def test_a_miss_says_that_the_event_is_of_another_copy_of_the_class(scenario) -> None:
    other = type("Paid", (), {"__module__": Paid.__module__})

    message = _miss(scenario.publish(other()).expect_event(Paid))

    assert f"likely cause: the Paid that was published is of another copy of {__name__}" in message


def test_a_miss_tells_two_classes_of_one_name_apart(scenario) -> None:
    other = type("Paid", (), {"__module__": "shop.legacy"})

    message = _miss(scenario.publish(other()).expect_event(Paid))

    assert f"the Paid that was published is shop.legacy.Paid, not {__name__}.Paid" in message


def test_a_miss_after_many_or_huge_events_stays_readable(scenario) -> None:
    async def publishes_a_lot() -> None:
        for number in range(30):
            await publish(Placed(f"{number}-" + "x" * 5000))

    message = _miss(scenario.call(publishes_a_lot).expect_event(Paid), seconds=2)

    assert "and 20 more" in message
    assert len(message) < 4000


@pytest.mark.parametrize("wrong", [Paid("1"), "Paid", None], ids=["instance", "name", "none"])
def test_expect_event_refuses_what_is_not_an_event_class(scenario, wrong) -> None:
    with pytest.raises(TypeError, match=r"expect_event\(\) needs an event class, got"):
        scenario.publish(Paid("1")).expect_event(wrong)


def test_expect_event_takes_any_of_several_classes(scenario) -> None:
    assert scenario.publish(Paid("1")).expect_event(Paid | Shipped).within(2) == Paid("1")
    assert "Shipped" in _miss(scenario.publish(Placed("1")).expect_event(Paid | Shipped))


def test_publish_refuses_the_class_at_the_line_that_passes_it(scenario) -> None:
    with pytest.raises(TypeError, match=r"scenario.publish\(\) needs an event instance"):
        scenario.publish(Paid)


# ---------------------------------------------------------------------------
# A chain without within(), and a slow start
# ---------------------------------------------------------------------------


def test_a_scenario_that_never_ran_fails_the_test(pytester: pytest.Pytester) -> None:
    pytester.makeini("[pytest]\nasyncio_default_fixture_loop_scope = function\n")
    pytester.makepyfile(
        """
        import pytest
        from dataclasses import dataclass
        from modulith import configure, event


        @event
        @dataclass(frozen=True)
        class Paid:
            order_id: str


        @pytest.fixture(autouse=True)
        def package():
            configure(package="modulith_scenario_metatest", auto_discover=False)


        def test_forgets_within(scenario):
            scenario.publish(Paid("1")).expect_event(Paid)


        def test_forgets_within_in_the_second_step(scenario):
            scenario.publish(Paid("1")).expect_event(Paid).within(5)
            scenario.publish(Paid("2")).expect_event(Paid)


        def test_requests_the_fixture_only(scenario):
            pass


        def test_expects_a_refusal(scenario):
            with pytest.raises(ValueError):
                scenario.publish(Paid("1")).within(5)


        def test_fails_for_its_own_reason(scenario):
            scenario.publish(Paid("1")).expect_event(Paid)
            assert "own reason" == ""
        """
    )

    result = pytester.runpytest_subprocess("-p", "no:cacheprovider")

    result.assert_outcomes(passed=2, failed=3)
    assert result.stdout.str().count("The scenario never ran: end the chain with .within(") == 2
    assert "own reason" in result.stdout.str()


def test_modulith_starting_does_not_use_up_the_time_of_the_scenario(tmp_path) -> None:
    """The first test of a suite pays for the import of the whole application.

    In a process with a hard limit: before, the start went on in another thread
    after the scenario had given up, and the next test waited for it for ever.
    """
    files = {
        "shop/__init__.py": "",
        "shop/events.py": """
            from dataclasses import dataclass


            @dataclass(frozen=True)
            class OrderCreated:
                order_id: str
        """,
        "shop/orders/__init__.py": """
            from modulith import listener, publish

            from shop.events import OrderCreated


            async def create_order():
                await publish(OrderCreated("1"))


            @listener
            async def on_order(event: OrderCreated) -> None:
                pass
        """,
        "shop/slow/__init__.py": "import time; time.sleep(2)",
        "tests/test_shop.py": """
            def test_with_less_time_than_the_start_takes(scenario):
                from shop.events import OrderCreated
                from shop.orders import create_order

                scenario.call(create_order).expect_event(OrderCreated).within(seconds=1)


            def test_after_it(scenario):
                from shop.events import OrderCreated
                from shop.orders import create_order

                scenario.call(create_order).expect_event(OrderCreated).within(seconds=5)
        """,
        "pyproject.toml": """
            [tool.modulith]
            package = "shop"

            [tool.pytest.ini_options]
            pythonpath = ["."]
            asyncio_default_fixture_loop_scope = "function"
        """,
    }
    for name, source in files.items():
        path = tmp_path / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(dedent(source), encoding="utf-8")

    done = subprocess.run(
        [sys.executable, "-m", "pytest", "-p", "no:cacheprovider"],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=120,
    )

    assert "2 passed" in done.stdout, done.stdout + done.stderr
