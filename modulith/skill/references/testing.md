# Testing a modupy application

Read this when:

- you are writing or fixing tests for code that publishes events or has `@listener` functions;
- a test passes alone and fails in the full run, or a scenario fails with `expected event X not seen within Ns`;
- you need to test HTTP routes, the outbox, one module as a worker, or a listener that fails or times out.

## Contents

- [Setup](#setup)
- [The fixtures and what they reset](#the-fixtures-and-what-they-reset)
- [Scenario: trigger, then expect](#scenario-trigger-then-expect)
- [What was published, and what was not](#what-was-published-and-what-was-not)
- [Listeners that fail or time out](#listeners-that-fail-or-time-out)
- [Async tests](#async-tests)
- [HTTP tests](#http-tests)
- [Apps with the outbox](#apps-with-the-outbox)
- [One module as a worker](#one-module-as-a-worker)
- [One module with its neighbours mocked](#one-module-with-its-neighbours-mocked)
- [Markers and the ini option](#markers-and-the-ini-option)
- [Mistakes that look right](#mistakes-that-look-right)

Every example below ran green in a project laid out as `myapp/orders`, `myapp/payments`, `myapp/inventory` and `myapp/contracts/events.py` (with `OrderCreated` and `PaymentReceived`), where `create_order()` publishes `OrderCreated`, `payments.charge` answers with `PaymentReceived`, and `orders.on_payment` marks the order fulfilled.

## Setup

The pytest plugin ships inside modupy and loads by itself in every pytest run where modupy is installed (entry point `pytest11`, name `modulith`). Do not also list it: `pytest_plugins = ["modulith.testing"]` stops pytest with `ValueError: Plugin already registered under a different name: modulith.testing=...`. To switch it off in a suite that does not use it: `pytest -p no:modulith`.

Install `pip install 'modupy[test]' httpx2` (`modupy[test]` is pytest and pytest-asyncio), then:

```toml
[tool.pytest.ini_options]
testpaths = ["tests"]
pythonpath = ["."]       # the directory that holds myapp/; without it: ModuleNotFoundError: No module named 'myapp'
asyncio_mode = "auto"    # without it an `async def` test fails: "async def functions are not natively supported."
asyncio_default_fixture_loop_scope = "function"  # without it pytest-asyncio prints a deprecation warning on every run

[tool.modulith]
package = "myapp"        # so your app, your tests and the CLI all use the same package
```

**Set `package`.** Without it, modupy uses `[project] name` when a package of that name can be imported, and otherwise guesses from the calling code. A test that publishes an event it defines itself, in a project whose package has another name, then becomes the package: the log says `no @listener was found in 'test_orders', the application package modupy detected`, only the listeners of modules the test imported register, and the teardown cleans up the wrong package, so state leaks between tests. Setting `package` rules that out ([configuration.md](configuration.md#how-the-application-package-is-found)).

From the root of a monorepo, `pytest services/shop` works too: the tests read `[tool.modulith]` from the nearest `pyproject.toml` at or above their own file. When that one has no `[tool.modulith]` and the one where you started pytest has, they read the latter.

## The fixtures and what they reset

| Fixture | Before the test | After the test |
|---|---|---|
| `modulith_app` | resets the runtime (no bootstrap, no `configure()` values, no outbox store, brokers closed), makes your app importable afresh, and installs a spy that records events; returns a `ModulithTestApp` | resets the runtime again and puts back the modules, listeners and settings it found |
| `scenario` | requests `modulith_app`; returns a `Scenario` | as `modulith_app` |
| `modulith_module` | nothing; returns a context manager | the context manager puts back the modules of your project on exit |

Where a test imports your app decides which copy of it the test gets:

<<<<<<< HEAD
- **Import your app inside the test function**, or in a fixture that requests `modulith_app`. A test file that does `from myapp.orders import create_order` at the top registers `orders.on_payment` at collection; the fixture's reset then drops that registration, the cached module is never imported again, and `is_fulfilled("ord-1")` stays `False`.
- **A fixture that imports your app must request `modulith_app`.** Otherwise it can run before the reset (it does when the test lists it before `scenario` or `modulith_app`), its import registers the listeners, the reset drops them, and the expected event never arrives.
- **A `conftest.py` that imports your SQLAlchemy `Base` or `engine` at the top breaks the second test.** `myapp/db.py` stays loaded, `myapp.orders.models` is imported again, and SQLAlchemy refuses the second declaration: `Table 'orders' is already defined for this MetaData instance`. `modulith_app` gives a `RuntimeWarning` naming both modules when it sees this. Import `Base` and the models inside the tests, or in a fixture that requests `modulith_app`:

  ```python
  from collections.abc import Iterator

  import pytest
  from modulith.testing import ModulithTestApp


  @pytest.fixture
  def tables(modulith_app: ModulithTestApp) -> Iterator[None]:
      from myapp.db import Base, engine
      from myapp.orders import models  # declares the tables on Base

      Base.metadata.create_all(engine)
      yield
      Base.metadata.drop_all(engine)
  ```
- **Each test starts with fresh module state**, so in-memory counters and dicts restart (`ord-1` in every test). Without the fixture they carry over: two tests that each call `create_order` get `ord-1` and `ord-2`.
- Modules of other packages (SQLAlchemy, pydantic, modupy itself) are never removed.
||||||| 4145127
- **Import your app inside the test function**, or in a fixture that requests `modulith_app`. A test file that does `from myapp.orders import create_order` at the top registers `orders.on_payment` at collection; the fixture's reset then drops that registration, the cached module is never imported again, and `is_fulfilled("ord-1")` stays `False`.
- **A fixture that imports your app must request `modulith_app`.** Otherwise it can run before the reset (it does when the test lists it before `scenario` or `modulith_app`), its import registers the listeners, the reset drops them, and the expected event never arrives.
- **Each test starts with fresh module state**, so in-memory counters and dicts restart (`ord-1` in every test). Without the fixture they carry over: two tests that each call `create_order` get `ord-1` and `ord-2`.
- Modules of other packages (SQLAlchemy, pydantic, modupy itself) are never removed.
=======
- **Inside the test function, or in a fixture that requests `modulith_app`: a fresh copy.** In-memory counters and dicts restart (`ord-1` in every test), and environment variables read at import are read again. Write new tests this way.
- **At the top of the test file, or of the file that defines one of its fixtures: the loaded copy**, listeners included. Such tests share its in-memory state, as without modupy: two that each call `create_order` get `ord-1` and `ord-2`. The ordinary `from myapp.main import app` with `client = TestClient(app)` at the top works beside tests of the first kind, in any order.
- **What `conftest.py` imports at its top, in `pytest_configure` or in `pytest_sessionstart`: also the loaded copy**, unless it leads to a listener. So `from myapp.settings import settings` with `settings.database_url = "sqlite:///test.db"` in `conftest.py` counts in every test. A change to the app object itself does not, because the app has listeners: put `app.dependency_overrides[...] = ...` in a fixture that the test uses.
- With the loaded copy, `configure()` values and an `outbox.configure()` store that your modules set at import do not apply in a `modulith_app` or `scenario` test. `[tool.modulith]` and environment variables do.
- Your app is the application package and the files that import it, such as a root-level `main.py` or `tests/factories.py`. Modules of other packages (SQLAlchemy, pydantic, modupy itself) are never loaded twice.
- Some code cannot run twice in one process. With SQLModel tables, every test gets the loaded copy. For a Prometheus metric (`Duplicated timeseries`), import the app at the top of the test file or in `conftest.py`.
>>>>>>> 26ac8f8

## Scenario: trigger, then expect

```python
from modulith.testing import ModulithTestApp, Scenario


def test_creating_an_order_charges_it(scenario: Scenario, modulith_app: ModulithTestApp) -> None:
    # Import app code inside the test: each test gets a fresh copy of your modules.
    from myapp.contracts.events import OrderCreated, PaymentReceived
    from myapp.orders import create_order

    payment = (
        scenario.call(create_order, "alice")
        .expect_event(PaymentReceived)
        .matching(lambda e: e.order_id == "ord-1")
        .within(seconds=2)
    )

    assert payment == PaymentReceived(order_id="ord-1")
    assert OrderCreated(order_id="ord-1") in modulith_app.published_events
    assert ("myapp.payments.charge", OrderCreated(order_id="ord-1")) in modulith_app.listener_calls


def test_a_payment_fulfils_the_order(scenario: Scenario) -> None:
    from myapp.contracts.events import PaymentReceived
    from myapp.orders import is_fulfilled

    scenario.publish(PaymentReceived(order_id="ord-7")).expect_event(PaymentReceived).within(
        seconds=2
    )

    assert is_fulfilled("ord-7")
```

| Step | What it does |
|---|---|
| `.call(fn, *args, **kwargs)` | the trigger: runs `fn` on a background thread; when it returns a coroutine, runs that to completion. Prefer this: it drives the same code path as your app |
| `.publish(event)` | the trigger: publishes `event` as if from the test (needs `package` set) |
| `.expect_event(EventType)` | required: the event type to wait for |
| `.matching(predicate)` | optional: the event must also satisfy `predicate` |
| `.within(seconds)` | required: fires the trigger, then waits for a matching event published after it; returns that event. One budget covers both; the time modupy needs to start is not counted |

<<<<<<< HEAD
- On a miss, the `AssertionError` says what was published instead, and names the modules whose listeners are missing because something imported them before the test:

  ```text
  AssertionError: expected event PaymentReceived not seen within 2s; published instead:
    OrderCreated(order_id='ord-1')
  The listeners in myapp.payments are not registered: a module imported before the test loses them. Import application code inside the test, not at the top of the test file or conftest.py: each test gets a fresh copy of your modules.
  ```

  An event listed with `which matching() rejected` had the right type and failed your predicate. `nothing was published` means the trigger never reached its `publish()`.
||||||| 4145127
- On a miss: `AssertionError: expected event PaymentReceived not seen within 2s`.
=======
- **Read the whole failure**: it names the likely cause, the events published, and what became of each in every listener:

  ```text
  AssertionError: expected event OrderShipped not seen within 2s
  likely cause: none of the listeners below published it. If one is missing, import its file in the __init__.py of its module. modulith found these modules in 'myapp': contracts, inventory, orders, payments
  events published:
    OrderCreated(order_id='ord-1')
      -> myapp.inventory.reserve: done
      -> myapp.payments.charge: done
    PaymentReceived(order_id='ord-1')
      -> myapp.orders.on_payment: done
  ```

- **Several steps**: after `.within()`, start the next chain on the same `scenario`. It takes nothing over from the last one. A chain without a trigger, `scenario.expect_event(PaymentReceived).within(seconds=2)`, looks at what the last trigger published.
>>>>>>> 26ac8f8
- An exception from the trigger or from a listener is raised as is, never turned into that `AssertionError`.
- `within()` without `expect_event` raises `ValueError: call expect_event(...) before within(...)`; without any trigger so far, `ValueError: call publish(...) or call(...) before within(...)`.
- The trigger runs only inside `within()`. A test that leaves `within()` off fails with `The scenario never ran`.

## What was published, and what was not

`ModulithTestApp` (the `modulith_app` fixture) records everything since the test began:

- `published_events`: every event published.
- `published_events_of_type(EventType)`: those of one type, in a list.
- `listener_calls`: `(listener name, event)` tuples, the name fully qualified: `("myapp.orders.on_payment", PaymentReceived(order_id="ord-1"))`.
- `reset()`: empties both lists, to assert on a second step only.

Do not assert on the order of `published_events`. In memory, an event is recorded once all its listeners have finished, so a nested event comes first: `[PaymentReceived(order_id='ord-1'), OrderCreated(order_id='ord-1')]`. With the outbox the same flow recorded `OrderCreated` first.

To prove an event was **not** published, assert after the trigger has finished. In memory, `publish()` returns only after every listener ran, so an empty list is final:

```python
def test_a_rejected_request_publishes_nothing(modulith_app: ModulithTestApp) -> None:
    from myapp.main import app

    response = TestClient(app).post("/orders", json={})

    assert response.status_code == 422
    assert modulith_app.published_events == []
```

With the outbox or a broker, delivery happens later; assert absence only after waiting for an event that the same flow publishes after it.

## Listeners that fail or time out

In one process without the outbox, `publish()` waits for every listener and re-raises the first error, so the caller of `create_order` sees it. A listener defined inside the test is registered for that test only:

```python
import asyncio

import pytest


def test_a_failing_listener_fails_the_publisher(scenario: Scenario) -> None:
    from modulith import listener

    from myapp.contracts.events import OrderCreated
    from myapp.orders import create_order

    @listener
    async def declined(event: OrderCreated) -> None:
        raise RuntimeError("card declined")

    with pytest.raises(RuntimeError, match="card declined"):
        scenario.call(create_order, "alice").expect_event(OrderCreated).within(seconds=2)


def test_a_listener_past_its_timeout(scenario: Scenario) -> None:
    from modulith import ListenerTimeoutError, listener

    from myapp.contracts.events import OrderCreated
    from myapp.orders import create_order

    @listener(timeout=0.1)
    async def slow(event: OrderCreated) -> None:
        await asyncio.sleep(5)

    with pytest.raises(ListenerTimeoutError, match="did not finish within 0.1s"):
        scenario.call(create_order, "alice").expect_event(OrderCreated).within(seconds=2)
```

The full message is `listener slow did not finish within 0.1s`. To make your real listener fail on demand (a model that hangs, a provider that errors), use a stand-in read from an environment variable at import; `monkeypatch.setenv(...)` before an import inside the test works, because `modulith_app` runs your modules again ([ai-features.md](ai-features.md#stand-in-models-and-fault-injection)). With the outbox or a broker, a failing listener does not fail the publisher: it is retried and then dead-lettered ([outbox.md](outbox.md)).

## Async tests

With `asyncio_mode = "auto"`, `await` your code and assert on `modulith_app`:

```python
async def test_create_order_in_an_async_test(modulith_app: ModulithTestApp) -> None:
    from myapp.contracts.events import PaymentReceived
    from myapp.orders import create_order, is_fulfilled

    order_id = await create_order("alice")

    assert order_id == "ord-1"
    assert modulith_app.published_events_of_type(PaymentReceived) == [
        PaymentReceived(order_id="ord-1")
    ]
    assert is_fulfilled("ord-1")
```

Do not use `scenario.publish(...)` in an `async def` test: `RuntimeError: publish_sync() called from inside an async context on the same thread as the event loop. Use await publish(event) instead.`

## HTTP tests

```python
from fastapi.testclient import TestClient


def test_http_flow_reaches_orders_and_inventory(modulith_app: ModulithTestApp) -> None:
    from myapp.main import app

    client = TestClient(app)

    created = client.post("/orders", json={"customer_id": "alice"})

    assert created.json() == {"order_id": "ord-1"}
    assert client.get("/orders/ord-1/fulfilment").json() == {"order_id": "ord-1", "fulfilled": True}
    assert client.get("/inventory/ord-1").status_code == 200
```

- Request `modulith_app` even when the test does not read it: it gives the test a fresh runtime and fresh module state.
- Use `with TestClient(app) as client:` when `main.py` has a lifespan (`bootstrap()`, `outbox.start()`). Without `with`, the lifespan never runs.
- **Why `httpx2`.** Starlette's `TestClient`, which FastAPI re-exports, imports `httpx2` first. With only `httpx` installed it warns `Using httpx with starlette.testclient is deprecated; install httpx2 instead.`, which fails a suite that turns warnings into errors; with neither it raises. `modupy[fastapi]` installs `httpx` (modupy's proxy uses it), not `httpx2`, so add `httpx2` to your test dependencies.

## Apps with the outbox

Point the outbox at a throwaway SQLite file, create its tables with `modulith migrate`, and run the app through its lifespan. Delivery happens after the commit, on the retry loop, so poll instead of asserting at once:

```python
import time
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from modulith.cli import app as cli
from typer.testing import CliRunner


@pytest.fixture
def database(
    modulith_app: ModulithTestApp, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> Path:
    path = tmp_path / "myapp.db"
    monkeypatch.setenv("MODULITH_OUTBOX_URL", f"sqlite+aiosqlite:///{path}")
<<<<<<< HEAD
    # Creates only modupy's tables: create your own here too.
    result = CliRunner().invoke(cli, ["migrate"])
||||||| 4145127
    result = CliRunner().invoke(cli, ["migrate"])  # creates the outbox tables
=======
    result = CliRunner().invoke(cli, ["migrate"])  # creates the outbox tables, not your own
>>>>>>> 26ac8f8
    assert result.exit_code == 0, result.output
    return path


def eventually(check, seconds: float = 5.0):
    deadline = time.monotonic() + seconds
    while not (value := check()) and time.monotonic() < deadline:
        time.sleep(0.05)
    return value


def test_an_order_is_fulfilled_after_the_commit(
    modulith_app: ModulithTestApp, database: Path
) -> None:
    from myapp.main import app

    with TestClient(app) as client:  # `with` runs the lifespan: bootstrap() and outbox.start()
        created = client.post("/orders", json={"customer_id": "alice"})
        fulfilled = eventually(lambda: client.get("/orders/ord-1/fulfilment").status_code == 200)

    assert created.json() == {"order_id": "ord-1"}
    assert fulfilled


@pytest.mark.modulith_no_outbox
def test_payment_logic_without_the_outbox(scenario: Scenario) -> None:
    from myapp.contracts.events import PaymentReceived
    from myapp.orders import create_order, is_fulfilled

    scenario.call(create_order, "alice").expect_event(PaymentReceived).within(seconds=2)

    assert is_fulfilled("ord-1")
```

- **Tables of your own**: `migrate` does not create them, so the test fails with `sqlite3.OperationalError: no such table: payments_payment`. Create them in the fixture, after `migrate`, with your migrations or like this:

  ```python
  from myapp.database import Base  # imported inside the fixture, for this test's fresh copy
  from myapp.payments import models  # noqa: F401  (each file that defines tables)

  engine = create_engine(f"sqlite:///{path}")  # from sqlalchemy import create_engine
  Base.metadata.create_all(engine)
  engine.dispose()
  ```

- The app's own engine must read the same variable at import (`os.environ.get("MODULITH_OUTBOX_URL", ...)`); the per-test re-import picks up the `monkeypatch` value.
- `scenario.call(create_order, "alice")...within(seconds=5)` also works with the `database` fixture; give it a few seconds.
- Pointed at a database that was never migrated, an outbox test fails with `sqlite3.OperationalError: no such table: event_publications`. Without the fixture, it uses `outbox_url` from `pyproject.toml`, which may be your development database.
- `from modulith.cli import app` needs `modupy[cli]`.
- In a `modulith_app` or `scenario` test, modupy closes each connection it opens to `outbox_url` after use, so none outlives the test. `pool_size` and `max_overflow` have no effect there.

## One module as a worker

`modulith run myapp.main:app --topology processes` serves each module from `modulith._worker:create_app`, a documented, stable entry point. Build the same app in a test to check that a module's routes stand alone:

```python
def test_an_orders_worker_serves_orders_and_not_inventory(
    modulith_app: ModulithTestApp, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from modulith._worker import create_app

    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path))  # the broker's state lands in tmp
    monkeypatch.setenv("MODULITH_MODULE", "orders")
    monkeypatch.setenv("MODULITH_APP_PACKAGE", "myapp")

    client = TestClient(create_app())

    paths = client.get("/orders/openapi.json").json()["paths"]

    assert "/orders" in paths
    assert "/orders/{order_id}/fulfilment" in paths
    assert not any(path.startswith("/inventory") for path in paths)
    assert client.get("/inventory/ord-1").status_code == 404
```

The worker mounts the module package's `router` under `/<module>` and never runs `main.py`, so middleware, lifespan and auth kept there are absent. A route that works through `main.py` and fails here depends on something only `main.py` sets up.

## One module with its neighbours mocked

```python
def test_inventory_with_orders_mocked(modulith_module) -> None:
    with modulith_module("myapp.inventory", mock_modules=["myapp.orders"]):
        from myapp.inventory import can_ship
        from myapp.orders import is_fulfilled  # the MagicMock's attribute

        is_fulfilled.return_value = True

        assert can_ship("ord-1") is True
        is_fulfilled.assert_called_once_with("ord-1")
```

Inside the block, the other modules of the package are unloaded, each name in `mock_modules` is a `MagicMock`, and the target is imported fresh against the mocks. Write full names: a misspelled or shortened one raises `ValueError: mock_modules names 'myapp.ordres', which is no module, ...` instead of leaving the real module in place. Reach a mock with `from myapp.orders import ...`. `import myapp.orders` followed by `myapp.orders.is_fulfilled` raises `AttributeError: module 'myapp' has no attribute 'orders'` when `myapp` was not imported before the block.

## Markers and the ini option

<<<<<<< HEAD
- `@pytest.mark.modulith_isolated`: runs the test in a fresh `python -m pytest` subprocess (it sees `MODULITH_ISOLATED_SUBPROCESS=1`), for import-time state that a re-import cannot reset. The subprocess uses the options, rootdir, `conftest.py` files and ini file of the run, also in a monorepo member that has its own.
||||||| 4145127
- `@pytest.mark.modulith_isolated`: runs the test in a fresh `python -m pytest` subprocess (it sees `MODULITH_ISOLATED_SUBPROCESS=1`), for import-time state that a re-import cannot reset.
=======
- `@pytest.mark.modulith_isolated`: runs the test in a fresh `python -m pytest` subprocess (it sees `MODULITH_ISOLATED_SUBPROCESS=1`), for import-time state that a re-import cannot reset. It gets the options of the whole run, from `addopts`, `PYTEST_ADDOPTS` and the command line.
- **Debugging an isolated test**: run pytest with `-s` for a `breakpoint()`, or with `--pdb`. The subprocess then uses your terminal, without a time limit. Without `-s`, a `breakpoint()` fails the test at once.
- **Coverage of an isolated test**: none. Code that only isolated tests reach counts as not covered.
>>>>>>> 26ac8f8
- `modulith_isolated_timeout` (ini option, seconds, default `300`): the subprocess limit. Past it: `AssertionError: isolated subprocess for <test id> timed out after 1.0s (tune via the modulith_isolated_timeout ini option)`.
- `@pytest.mark.modulith_no_outbox`: no outbox store is bound in this test, so events dispatch in memory and the outbox tables are not needed.

## Mistakes that look right

| Looks right | Why it is wrong | Do this |
|---|---|---|
<<<<<<< HEAD
| `from myapp.orders import create_order` at the top of the test file | registers listeners before the fixture's reset; they never run | import inside the test function |
| `await publish(OrderCreated(...))` or `scenario.publish(...)` with `package` unset | the test module becomes the application package | `package = "myapp"` under `[tool.modulith]` |
| `from myapp.db import Base` at the top of `conftest.py` | the models are imported again in every test and declare their tables twice on the same `Base` | import it in a fixture that requests `modulith_app` |
| A fixture that imports `myapp` and does not request `modulith_app` | it can run before the reset and register listeners that are then dropped | `def my_fixture(modulith_app, ...)` |
||||||| 4145127
| `from myapp.orders import create_order` at the top of the test file | registers listeners before the fixture's reset; they never run | import inside the test function |
| `await publish(OrderCreated(...))` or `scenario.publish(...)` with `package` unset | the test module becomes the application package | `package = "myapp"` under `[tool.modulith]` |
| A fixture that imports `myapp` and does not request `modulith_app` | it can run before the reset and register listeners that are then dropped | `def my_fixture(modulith_app, ...)` |
=======
| `from myapp.orders import create_order` at the top of a file whose tests expect `ord-1` | the tests share the modules, so the second one gets `ord-2` | import inside the test function |
| Leaving `package` unset when the import package is not `[project] name` | a test that publishes can become the application package | `package = "myapp"` under `[tool.modulith]` |
| A fixture that imports `myapp` and does not request `modulith_app` | when it runs first, the test gets the loaded copy with its in-memory state | `def my_fixture(modulith_app, ...)` |
>>>>>>> 26ac8f8
| `pytest_plugins = ["modulith.testing"]` in `conftest.py` | the plugin is already registered; pytest refuses to start | nothing; it loads by itself |
| `assert modulith_app.published_events == [OrderCreated(...), PaymentReceived(...)]` | nested events are recorded first in memory, last with the outbox | `published_events_of_type(...)` or `in` |
| `TestClient(app)` for an app whose lifespan starts the outbox | the lifespan only runs inside `with` | `with TestClient(app) as client:` |
| Asserting right after a request when the outbox is on | delivery happens after the commit, on the retry loop | poll with a deadline, or `scenario.call(...)` with `.within(seconds=5)` |
| `scenario.publish(...)` inside an `async def` test | it calls `publish_sync`, which refuses to run on the loop's thread | `await` your code and assert on `modulith_app` |
| Testing without `modulith_app` because the test "does not publish" | module state and listeners leak from earlier tests | request `modulith_app` in every test that imports `myapp` |
| `time.sleep(1)` before asserting | slow and still flaky | `scenario...within(seconds=...)` or a polling helper |

Depth: [COOKBOOK.md section 9](https://github.com/jeansossmeier/modupy/blob/main/docs/COOKBOOK.md#9-test-an-event-flow-with-the-pytest-plugin) and [modulith/testing.py](https://github.com/jeansossmeier/modupy/blob/main/modulith/testing.py).
