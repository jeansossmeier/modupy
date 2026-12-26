"""What a user's test suite sees of its own application with the pytest plugin.

Each test runs the suite of a small project in its own process: where that suite
imports the application, and in which order its files run, must not decide
whether the application's listeners run.
"""

from textwrap import dedent

import pytest

pytest_plugins = "pytester"

_PROJECT = {
    "pyproject.toml": """
        [project]
        name = "shop"
        version = "0"

        [tool.pytest.ini_options]
        pythonpath = ["."]
        asyncio_default_fixture_loop_scope = "function"
    """,
    "shop/__init__.py": "",
    "shop/events.py": """
        from dataclasses import dataclass

        from modulith import event


        @event
        @dataclass(frozen=True)
        class OrderCreated:
            order_id: str


        @event
        @dataclass(frozen=True)
        class PaymentReceived:
            order_id: str
    """,
    "shop/orders/__init__.py": """
        from modulith import listener, publish

        from shop.events import OrderCreated, PaymentReceived

        orders: list[str] = []
        paid: set[str] = set()


        async def create_order() -> str:
            orders.append(f"ord-{len(orders) + 1}")
            await publish(OrderCreated(orders[-1]))
            return orders[-1]


        @listener
        async def on_payment(event: PaymentReceived) -> None:
            paid.add(event.order_id)
    """,
    "shop/payments/__init__.py": """
        from modulith import listener, publish

        from shop.events import OrderCreated, PaymentReceived


        @listener
        async def charge(event: OrderCreated) -> None:
            await publish(PaymentReceived(event.order_id))
    """,
    "shop/main.py": """
        from fastapi import FastAPI

        from shop import orders


        def create_app() -> FastAPI:
            app = FastAPI()

            @app.post("/orders")
            async def create() -> dict[str, str]:
                return {"id": await orders.create_order()}

            @app.get("/orders/{order_id}")
            async def paid(order_id: str) -> dict[str, bool]:
                return {"paid": order_id in orders.paid}

            return app


        app = create_app()
    """,
}

# The test of FastAPI's documentation: the application at the top, no fixture.
_ORDINARY_TEST = dedent("""
    from fastapi.testclient import TestClient
    from shop.main import app

    client = TestClient(app)


    def test_an_order_is_paid():
        order_id = client.post("/orders").json()["id"]
        assert client.get(f"/orders/{order_id}").json() == {"paid": True}
""")

# The test of modupy's documentation: everything inside, a fresh application each time.
_SCENARIO_TEST = """
    import pytest


    @pytest.mark.parametrize("attempt", [1, 2])
    def test_the_first_order_is_paid(scenario, attempt):
        from shop.events import PaymentReceived
        from shop.orders import create_order

        payment = scenario.call(create_order).expect_event(PaymentReceived).within(seconds=20)

        assert payment == PaymentReceived("ord-1")
"""

# A mix of both.
_SCENARIO_TEST_WITH_TOP_LEVEL_IMPORTS = """
    from shop.events import PaymentReceived
    from shop.orders import create_order, paid


    def test_an_order_is_paid(scenario):
        payment = scenario.call(create_order).expect_event(PaymentReceived).within(seconds=20)
        assert payment.order_id in paid


    def test_another_order_is_paid(scenario):
        payment = scenario.call(create_order).expect_event(PaymentReceived).within(seconds=20)
        assert payment.order_id in paid
"""


# What a session fixture calls to get a client: the application is imported there.
_LAZY_CLIENTS = """
    from fastapi.testclient import TestClient


    def make_client():
        from shop.main import app

        return TestClient(app)


    class Shop:
        def __init__(self):
            self.http = make_client()
"""


@pytest.fixture
def project(pytester: pytest.Pytester):
    """Write the application and the given files; the returned function runs pytest there."""

    def run(files: dict[str, str], *args: str) -> pytest.RunResult:
        for name, source in {**_PROJECT, **files}.items():
            path = pytester.path / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(dedent(source), encoding="utf-8")
        return pytester.runpytest_subprocess("-p", "no:cacheprovider", "-p", "no:randomly", *args)

    return run


@pytest.mark.parametrize(
    "files",
    [
        ["test_api.py", "test_flow.py", "test_mixed.py"],
        ["test_mixed.py", "test_flow.py", "test_api.py"],
    ],
    ids="-".join,
)
def test_an_import_at_the_top_of_a_test_file_works_beside_scenario_tests(project, files) -> None:
    result = project(
        {
            "tests/conftest.py": """
                import pytest
                from shop.main import app


                @pytest.fixture
                def the_app():
                    return app
            """,
            "tests/test_api.py": _ORDINARY_TEST,
            "tests/test_flow.py": _SCENARIO_TEST,
            "tests/test_mixed.py": _SCENARIO_TEST_WITH_TOP_LEVEL_IMPORTS,
        },
        *(f"tests/{name}" for name in files),
    )

    result.assert_outcomes(passed=5)


@pytest.mark.parametrize(
    "files",
    [
        {
            "tests/conftest.py": """
                import pytest
                from fastapi.testclient import TestClient
                from shop.main import app


                @pytest.fixture
                def client():
                    return TestClient(app)
            """
        },
        {
            "tests/conftest.py": """
                import pytest
                from fastapi.testclient import TestClient


                def make_client():
                    from shop.main import app

                    return TestClient(app)


                @pytest.fixture(scope="module")
                def client():
                    return make_client()
            """,
            "tests/test_a_loads_the_application_first.py": "import shop.main",
        },
        {
            "tests/clients.py": """
                from fastapi.testclient import TestClient
                from shop.main import app

                client = TestClient(app)
            """,
            "tests/conftest.py": """
                import pytest
                from clients import client as the_client


                @pytest.fixture
                def client():
                    return the_client
            """,
        },
        {
            "tests/clients.py": _LAZY_CLIENTS,
            "tests/conftest.py": """
                import clients
                import pytest


                @pytest.fixture(scope="session")
                def client():
                    return clients.make_client()
            """,
            "tests/test_a_loads_the_application_first.py": "import shop.main",
        },
        {
            "tests/clients.py": _LAZY_CLIENTS,
            "tests/conftest.py": """
                import pytest


                @pytest.fixture(scope="session")
                def client():
                    from clients import Shop

                    return Shop().http
            """,
            "tests/test_a_loads_the_application_first.py": "import shop.main",
        },
    ],
    ids=["conftest", "earlier-fixture", "helper", "function-of-a-helper", "class-of-a-helper"],
)
def test_modulith_app_keeps_the_listeners_of_an_application_the_test_already_has(
    project, files
) -> None:
    result = project(
        {
            **files,
            "tests/test_orders.py": """
                def test_an_order_is_paid(client, modulith_app):
                    order_id = client.post("/orders").json()["id"]
                    assert client.get(f"/orders/{order_id}").json() == {"paid": True}


                def test_another_order_is_paid(client, modulith_app):
                    order_id = client.post("/orders").json()["id"]
                    assert client.get(f"/orders/{order_id}").json() == {"paid": True}
            """,
        }
    )

    result.assert_outcomes(passed=2)


def test_modulith_app_keeps_what_an_earlier_fixture_patched(project) -> None:
    result = project(
        {
            "shop/payments/__init__.py": """
                from modulith import listener, publish

                from shop.events import OrderCreated, PaymentReceived


                def provider(order_id: str) -> None:
                    raise RuntimeError("the real provider was called")


                @listener
                async def charge(event: OrderCreated) -> None:
                    provider(event.order_id)
                    await publish(PaymentReceived(event.order_id))
            """,
            "tests/test_a_loads_the_application_first.py": "import shop.payments",
            "tests/test_payments.py": """
                import pytest


                @pytest.fixture
                def charged(monkeypatch):
                    orders = []
                    monkeypatch.setattr("shop.payments.provider", orders.append)
                    return orders


                def test_an_order_is_charged(charged, scenario):
                    from shop.events import PaymentReceived
                    from shop.orders import create_order

                    scenario.call(create_order).expect_event(PaymentReceived).within(seconds=20)

                    assert charged == ["ord-1"]
            """,
        }
    )

    result.assert_outcomes(passed=1)


_SETTINGS = {
    "shop/settings.py": """
        from modulith import configure


        class Settings:
            database_url = "postgresql://production/shop"


        settings = Settings()
        configure(worker_port_base=9100)
    """,
    "shop/orders/__init__.py": f"""
from shop.settings import settings
{dedent(_PROJECT["shop/orders/__init__.py"])}

def database():
    return settings.database_url
""",
    "tests/test_orders.py": """
        import pytest


        @pytest.mark.parametrize("attempt", [1, 2])
        def test_the_first_order_is_paid_in_the_test_database(scenario, attempt):
            import shop.settings
            from modulith.runtime import _runtime
            from shop.events import PaymentReceived
            from shop.orders import create_order, database

            payment = scenario.call(create_order).expect_event(PaymentReceived).within(seconds=20)

            assert payment == PaymentReceived("ord-1")
            assert database() == shop.settings.settings.database_url == "sqlite:///test.db"
            assert _runtime.config.worker_port_base == 9100
    """,
}


@pytest.mark.parametrize(
    "conftest",
    [
        """
        from shop.settings import settings
        settings.database_url = "sqlite:///test.db"
        """,
        """
        def pytest_configure(config):
            from shop.settings import settings
            settings.database_url = "sqlite:///test.db"
        """,
        """
        import helpers

        def pytest_sessionstart(session):
            helpers.use_the_test_database()
        """,
    ],
    ids=["top", "pytest_configure", "helper"],
)
def test_settings_that_conftest_changes_apply_to_a_fresh_application(project, conftest) -> None:
    result = project(
        {
            **_SETTINGS,
            "tests/conftest.py": conftest,
            "tests/helpers.py": """
                def use_the_test_database():
                    from shop.settings import settings
                    settings.database_url = "sqlite:///test.db"
            """,
        }
    )

    result.assert_outcomes(passed=2)


def test_settings_that_conftest_changes_apply_when_the_package_imports_its_modules(project) -> None:
    """``import shop.settings`` in conftest.py then loads the listeners as well, and the
    settings are an attribute of that copy of the package: the tests share all of it."""
    result = project(
        {
            **_SETTINGS,
            "shop/__init__.py": "from shop import orders, payments",
            "tests/conftest.py": """
                from shop.settings import settings
                settings.database_url = "sqlite:///test.db"
            """,
            "tests/test_orders.py": """
                def test_an_order_is_paid_in_the_test_database(scenario):
                    import shop.settings
                    from shop.events import PaymentReceived
                    from shop.orders import create_order, database

                    scenario.call(create_order).expect_event(PaymentReceived).within(seconds=20)

                    assert database() == shop.settings.settings.database_url == "sqlite:///test.db"
            """,
        }
    )

    result.assert_outcomes(passed=1)


def test_an_event_made_by_conftest_reaches_the_listeners_of_a_fresh_application(project) -> None:
    result = project(
        {
            "tests/factories.py": """
                from shop.events import OrderCreated


                def order():
                    return OrderCreated("ord-7")
            """,
            "tests/conftest.py": """
                from factories import order


                def pytest_configure(config):
                    config.make_order = order
            """,
            "tests/test_payments.py": """
                def test_the_order_is_paid(request, scenario):
                    import shop.payments
                    from shop.events import PaymentReceived

                    order = request.config.make_order()
                    scenario.publish(order).expect_event(PaymentReceived).within(seconds=20)
            """,
        }
    )

    result.assert_outcomes(passed=1)


def test_modules_of_the_project_that_import_the_application_are_as_fresh_as_it(project) -> None:
    """A main.py beside the package and a factory of the tests would keep handing
    out classes of the application that the test before used."""
    result = project(
        {
            "main.py": _PROJECT["shop/main.py"],
            "tests/factories.py": """
                from shop.events import PaymentReceived


                def payment():
                    return PaymentReceived("ord-7")
            """,
            "tests/test_twice.py": """
                import pytest


                @pytest.mark.parametrize("attempt", [1, 2])
                def test_main(modulith_app, attempt):
                    from fastapi.testclient import TestClient
                    from main import app

                    client = TestClient(app)
                    assert client.post("/orders").json() == {"id": "ord-1"}
                    assert client.get("/orders/ord-1").json() == {"paid": True}


                @pytest.mark.parametrize("attempt", [1, 2])
                def test_factory(scenario, attempt):
                    from factories import payment
                    from shop.events import PaymentReceived
                    from shop.orders import paid

                    scenario.publish(payment()).expect_event(PaymentReceived).within(seconds=20)
                    assert paid == {"ord-7"}
            """,
        }
    )

    result.assert_outcomes(passed=4)


_MODEL = """
    from sqlalchemy.orm import Mapped, mapped_column

    from {base} import Base


    class Order(Base):
        __tablename__ = "orders"
        id: Mapped[int] = mapped_column(primary_key=True)
"""
_BASE = """
    from sqlalchemy.orm import DeclarativeBase


    class Base(DeclarativeBase):
        pass
"""
_USES_THE_MODEL_TWICE = dedent("""
    import pytest


    @pytest.mark.parametrize("attempt", [1, 2])
    def test_order(modulith_app, attempt):
        import shop.models
""")


@pytest.mark.parametrize(
    "files",
    [
        {
            "common_db.py": _BASE,
            "shop/models.py": _MODEL.format(base="common_db"),
            "tests/test_model.py": _USES_THE_MODEL_TWICE,
        },
        {
            "shop/db.py": _BASE,
            "shop/models.py": _MODEL.format(base="shop.db"),
            "tests/test_model.py": f"import shop.db\n{_USES_THE_MODEL_TWICE}",
        },
        {
            "shop/db.py": """
                from sqlalchemy import MetaData

                metadata = MetaData()
            """,
            "shop/models.py": """
                from sqlalchemy import Column, Integer, Table

                from shop.db import metadata

                orders = Table("orders", metadata, Column("id", Integer, primary_key=True))
            """,
            "tests/test_model.py": f"import shop.db\n{_USES_THE_MODEL_TWICE}",
        },
    ],
    ids=["base-outside-the-application", "base-imported-at-the-top", "core-table"],
)
def test_two_tests_can_import_a_table_whose_base_class_stays_loaded(project, files) -> None:
    """SQLAlchemy refuses to define a table twice on one base class, and every
    SQLModel table has the same one."""
    project(files).assert_outcomes(passed=2)


def test_an_application_that_cannot_be_imported_twice_is_shared(project) -> None:
    result = project(
        {
            "metrics.py": """
                names = set()


                def counter(name):
                    if name in names:
                        raise ValueError(f"Duplicated timeseries: {name}")
                    names.add(name)
            """,
            "shop/metrics.py": "import metrics; metrics.counter('orders')",
            "tests/test_api.py": f"import shop.metrics\n{_ORDINARY_TEST}",
            "tests/test_flow.py": """
                def test_an_order_is_paid(scenario):
                    import shop.metrics
                    from shop.events import PaymentReceived
                    from shop.orders import create_order

                    scenario.call(create_order).expect_event(PaymentReceived).within(seconds=20)
            """,
        }
    )

    result.assert_outcomes(passed=2)


def test_modulith_app_leaves_the_next_test_what_the_application_had_set_up(project) -> None:
    """A test without the fixture runs against the application its file imported,
    settings included, whatever ran before it."""
    result = project(
        {
            "shop/settings.py": "import modulith; modulith.configure(worker_port_base=9100)",
            "tests/test_a_scenario.py": _SCENARIO_TEST,
            "tests/test_api.py": f"import shop.settings\n{_ORDINARY_TEST}",
            "tests/test_settings.py": """
                def test_the_settings_apply():
                    from modulith.runtime import _runtime

                    _runtime.ensure_bootstrapped()

                    assert _runtime.config.worker_port_base == 9100
            """,
        }
    )

    result.assert_outcomes(passed=4)


def test_a_listener_of_another_test_file_stays_out(project) -> None:
    result = project(
        {
            "tests/test_a.py": """
                from modulith import listener
                from shop.events import OrderCreated


                @listener
                async def fails(event: OrderCreated) -> None:
                    raise RuntimeError("not for test_b")


                def test_the_file_has_its_own_listener(scenario):
                    import pytest

                    with pytest.raises(RuntimeError, match="not for test_b"):
                        scenario.publish(OrderCreated("1")).expect_event(OrderCreated).within(20)
            """,
            "tests/test_b.py": _SCENARIO_TEST_WITH_TOP_LEVEL_IMPORTS,
        }
    )

    result.assert_outcomes(passed=3)


@pytest.mark.parametrize("isolated", [False, True], ids=["inline", "isolated"])
def test_pytest_started_above_the_project_reads_the_projects_settings(
    pytester: pytest.Pytester, isolated: bool
) -> None:
    """An editor or a CI job starts pytest at the root of a monorepo."""
    mark = "@pytest.mark.modulith_isolated" if isolated else ""
    for name in ("billing", "shop"):
        project = pytester.mkdir(name)
        (project / "pyproject.toml").write_text(
            f"""[tool.modulith]\npackage = "{name}_app"\n"""
            """[tool.pytest.ini_options]\npythonpath = ["."]\n"""
        )
        (project / f"{name}_app" / "orders").mkdir(parents=True)
        (project / f"{name}_app" / "__init__.py").touch()
        (project / f"{name}_app" / "orders" / "__init__.py").touch()
        (project / f"test_{name}.py").write_text(
            dedent(f"""
            import sys
            from pathlib import Path

            import pytest

            import modulith
            from modulith.runtime import _runtime

            sys.path.insert(0, str(Path(__file__).parent))
            if "{name}" == "billing":  # one application per process, outside the fixture
                modulith.bootstrap()
                assert _runtime.config.package == "billing_app"


            {mark}
            def test_package(modulith_app):
                modulith.bootstrap()
                assert _runtime.config.package == "{name}_app"


            def test_in_a_project_it_makes_itself(modulith_app, tmp_path, monkeypatch):
                (tmp_path / "pyproject.toml").write_text('[tool.modulith]\\npackage = "json"\\n')
                monkeypatch.chdir(tmp_path)
                modulith.bootstrap()
                assert _runtime.config.package == "json"
            """)
        )

    result = pytester.runpytest_subprocess("-p", "no:cacheprovider", "billing", "shop")

    result.assert_outcomes(passed=4)


@pytest.mark.parametrize(
    "beside_the_tests", ["", "[tool.pytest.ini_options]\n"], ids=["no-file", "without-settings"]
)
def test_pytest_started_in_the_project_reads_its_settings_there(
    pytester: pytest.Pytester, beside_the_tests: str
) -> None:
    pytester.makepyprojecttoml('[tool.modulith]\npackage = "json"\n')
    tests = pytester.mkdir("tests")
    if beside_the_tests:
        (tests / "pyproject.toml").write_text(beside_the_tests)
    (tests / "test_package.py").write_text(
        dedent("""
        import modulith
        from modulith.runtime import _runtime


        def test_package(modulith_app):
            modulith.bootstrap()
            assert _runtime.config.package == "json"
        """)
    )

    pytester.runpytest_subprocess("-p", "no:cacheprovider", "tests").assert_outcomes(passed=1)
