# Modules and contracts

Read this when:

- you are adding or moving code and need to know which module, file or package it belongs in;
- `modulith verify` reported a violation and you need the correct fix for that rule;
- one module needs something another module owns, and you are choosing between an event, a function call and a shared type.

Contents: [Layout](#project-layout) · [Discovery](#how-modupy-finds-the-package-and-its-modules) · [Public API](#a-modules-public-api) · [Contracts](#the-contracts-package) · [Events and listeners](#events-publish-and-listeners) · [Routers](#routers) · [Manifests](#manifests) · [Boundary rules](#the-boundary-rules) · [Interaction](#how-two-modules-may-interact) · [Not shared](#what-modules-must-not-share) · [Mistakes](#mistakes-that-look-right)

## Project layout

```text
myproject/
├── pyproject.toml          # [tool.modulith] package = "myapp" names the application package
├── myapp/                  # the application package
│   ├── __init__.py
│   ├── main.py             # the FastAPI app; mounts each module's router. Not a module.
│   ├── contracts/          # events and types that modules share. Imports no module.
│   │   ├── __init__.py
│   │   └── events.py
│   ├── orders/             # a module
│   │   ├── __init__.py     # public API; imports handlers; re-exports `router`
│   │   ├── api.py          # FastAPI routes on `router`
│   │   ├── handlers.py     # @listener functions
│   │   ├── _internal/      # private: any name that starts with `_`
│   │   └── _manifest.py    # optional: declare_module(...)
│   ├── payments/
│   │   └── __init__.py     # a small module can keep everything here
│   └── inventory/
│       └── __init__.py
└── tests/
```

## How modupy finds the package and its modules

- **The package.** CLI commands use `MODULITH_PACKAGE`, else `[tool.modulith] package`, else `[project] name` from the nearest `pyproject.toml` at or above the current directory, with `-` turned into `_`. The CLI puts that `pyproject.toml`'s directory on the import path, so run commands from the project. When the import package is not `[project] name`, set `[tool.modulith] package = "myapp"`.
<<<<<<< HEAD
- **The package at runtime.** The app and tests read `MODULITH_PACKAGE` and `[tool.modulith] package` too, but without them they take the top-level package of the code that calls the first `publish()`, and only then `[project] name`. A test that publishes from its own body (`scenario.publish(...)`, `publish_sync(...)`, `await publish(...)`) is then taken for the package: no module is discovered, and only modules the test imported have listeners. Set `[tool.modulith] package = "myapp"` in every project.
- **The modules.** Every directory directly under the package that has an `__init__.py` and a name not starting with `_`. These are not modules: plain files (`main.py`, `db.py`), `_`-prefixed packages, a package named `tests` or `test`, nested packages (they belong to their parent module), and a directory without `__init__.py`, which is skipped with no message. A `tests` or `test` package that holds a `_manifest.py`, a `@listener` or an `APIRouter` logs one WARNING: if it is a module, rename it.
||||||| 4145127
- **The package at runtime.** The app and tests read `MODULITH_PACKAGE` and `[tool.modulith] package` too, but without them they take the top-level package of the code that calls the first `publish()`, and only then `[project] name`. A test that publishes from its own body (`scenario.publish(...)`, `publish_sync(...)`, `await publish(...)`) is then taken for the package: no module is discovered, and only modules the test imported have listeners. Set `[tool.modulith] package = "myapp"` in every project.
- **The modules.** Every directory directly under the package that has an `__init__.py` and a name not starting with `_`. These are not modules: plain files (`main.py`, `db.py`), `_`-prefixed packages, nested packages (they belong to their parent module), and a directory without `__init__.py`, which is skipped with no message.
=======
- **The package at runtime.** The app and tests read `MODULITH_PACKAGE` and `[tool.modulith] package` too. Without them they take the package of the code that calls the first `publish()`, else `[project] name` when that package can be imported, else the package of the first listener or of the published event ([configuration.md](configuration.md#how-the-application-package-is-found)). Set `[tool.modulith] package = "myapp"` in every project, so nothing is guessed.
- **The modules.** Every directory directly under the package that has an `__init__.py` and a name not starting with `_`. These are not modules: plain files (`main.py`, `db.py`), `_`-prefixed packages, nested packages (they belong to their parent module), and a directory without `__init__.py`, which is skipped with no message.
>>>>>>> 26ac8f8
- **When.** At the first `publish()` or an explicit `modulith.bootstrap()`, modupy imports each module's `__init__.py`, then its `_manifest.py` when present. It imports no other file.

Check what was found:

```text
$ modulith info
modulith
  package: myapp

  modules (4):
    - contracts  (myapp.contracts)  [no manifest]
    - inventory  (myapp.inventory)  [no manifest]
    - orders  (myapp.orders)  [no manifest]
    - payments  (myapp.payments)  [no manifest]
```

A module whose import raises stops `info`, `verify`, `doctor` and the app itself with `error: module discovery recorded import failure(s):` and the exception with its file and line; fix the import. A wrong package name gives `error: the application package 'shop_api' failed to import (ModuleNotFoundError: ...)`.

## A module's public API

Other modules may import any name without a leading underscore from `myapp.orders` or its public submodules. Everything with a leading underscore is private to the module: a `_internal/` package, a `_tracking.py` file, a `_orders` variable. Keep the public surface in `__init__.py`: functions that take and return plain data.

```python
# myapp/orders/__init__.py
_fulfilled: set[str] = set()  # private state


def is_fulfilled(order_id: str) -> bool:  # public: other modules may call it
    return order_id in _fulfilled
```

`modulith verify` reads only the `.py` files inside module packages. Files at the package root (`main.py`) and `tests/` are not checked, so a test may import a private name, though testing through the public API survives refactors.

## The contracts package

`myapp/contracts/` holds what more than one module must agree on. It is discovered as a module but gets no process of its own, and every module may import it. Its name comes from `[tool.modulith] contracts_module` (default `"contracts"`).

| Belongs in contracts | Does not belong |
|---|---|
| events that one module publishes and another listens to | business logic, queries, tables |
| types in more than one module's signatures: enums, small frozen dataclasses, shared exception classes | `@listener` functions (a listener there belongs to no module) |
| | any import from `myapp.orders` or another module |

An event is a class marked `@event`; a frozen dataclass is the recommended shape:

```python
# myapp/contracts/events.py
from dataclasses import dataclass

from modulith import event


@event
@dataclass(frozen=True)
class OrderCreated:
    order_id: str
```

- Keep fields plain data. With the outbox or a broker the event is stored as JSON and each field is read back by its annotation: `str`, `int`, `float`, `bool`, `None`, `datetime`, `date`, `UUID`, `Decimal`, enums, nested dataclasses, and lists, tuples, sets or dicts of these round-trip (`Sequence[Line]` and `Mapping[str, Decimal]` too). A live object (a session, an ORM row) works in one process and then fails with `TypeError: cannot JSON-serialize OrderCreated.customer: a Customer has no JSON form.`
- Annotate every field with the exact type it holds, and import that type normally, not under `if TYPE_CHECKING:`. A `datetime` under `Any`, in a bare `dict`, or behind a name that does not resolve at runtime reaches listeners as a `str`; a `modulith.serializers` WARNING names the field.
- An event is a contract with every listener. Once events are stored (outbox, broker), add a field only with a default: a stored event that lacks a field without a default fails to load with `TypeError`. An older version that reads a newer event ignores the fields it does not declare and logs a WARNING, so such an addition is also safe during a rolling deploy and after a rollback. That holds for the event's own fields; a new field on a nested dataclass still fails in the older version.
- Publish an instance of the event class. `publish()` raises `TypeError: publish() needs an event instance, got ...` for the class itself, `None`, or a dict no listener takes, and logs one warning for an object of another class (an ORM row, a request body) that nothing listens to.
- Define the class at the top level of a module. One defined inside a function works in one process and raises `TypeError: cannot JSON-serialize ...: the class is defined inside a function` once it has to be stored or sent.
- An event only one module uses may live in that module. Move it to contracts when a second module needs it.

## Events, publish and listeners

```python
# myapp/orders/__init__.py
from modulith import publish

from myapp.contracts.events import OrderCreated

_orders: dict[str, str] = {}


async def create_order(customer_id: str) -> str:
    order_id = f"ord-{len(_orders) + 1}"
    _orders[order_id] = customer_id
    await publish(OrderCreated(order_id=order_id))  # orders does not know who listens
    return order_id
```

```python
# myapp/payments/__init__.py
from modulith import listener, publish

from myapp.contracts.events import OrderCreated, PaymentReceived


@listener
async def charge(event: OrderCreated) -> None:
    await publish(PaymentReceived(order_id=event.order_id))
```

Listener rules:

<<<<<<< HEAD
- **The event type is the first parameter's annotation**, a class defined at module scope. Without it the module fails to import: `TypeError: @listener 'untyped' must annotate its event parameter so modulith knows which event type to route.` So does an event imported only under `if TYPE_CHECKING:`.
- **The decorator is a bare `@listener`, and the event is the listener's only required parameter.** `@listener(OrderCreated)`, `async def charge(event: OrderCreated, db: Session)` and a listener with a `yield` are each a `TypeError` at import. Give other parameters a default, or create what they hold inside the listener.
- **A listener registers when its file is imported, and modupy imports only `__init__.py`** (and `_manifest.py`). A listener in `handlers.py` needs `from myapp.orders import handlers as handlers` in the module's `__init__.py`. Without it the listener never runs: `modulith verify` passes and `publish()` raises nothing, and only `modulith doctor` (and single-process `modulith dev`, at startup) names the file. If `handlers.py` imports from its own package, put that import at the bottom of `__init__.py` with `# noqa: E402`.
||||||| 4145127
- **The event type is the first parameter's annotation**, a class defined at module scope. Without it the module fails to import: `TypeError: @listener 'untyped' must annotate its event parameter so modulith knows which event type to route.`
- **A listener registers when its file is imported, and modupy imports only `__init__.py`** (and `_manifest.py`). A listener in `handlers.py` needs `from myapp.orders import handlers as handlers` in the module's `__init__.py`. Without it the listener never runs and nothing reports it: `modulith verify` passes and `publish()` raises nothing. If `handlers.py` imports from its own package, put that import at the bottom of `__init__.py` with `# noqa: E402`.
=======
- **The event type is the first parameter's annotation**, a class defined at module scope. Without it the module fails to import: `TypeError: @listener 'untyped' must annotate its event parameter so modulith knows which event type to route.`
- **modupy calls a listener with the event and nothing else.** A second required parameter (`session`, `repo`) is a `TypeError` at import, and so are `@listener(OrderCreated)`, `event: Any`, `event: A | B`, a `yield` in the body, `@listener` on a method in a class body, and an event imported only under `if TYPE_CHECKING:`. Each message says what to write. Obtain what a listener needs inside it, write one listener per event type, and register a method on an instance: `listener(Handlers().on_order)`.
- **A listener registers when its file is imported, and modupy imports only `__init__.py`** (and `_manifest.py`). A listener in `handlers.py` needs `from myapp.orders import handlers as handlers` in the module's `__init__.py`. Without it the listener never runs and `publish()` raises nothing; `modulith verify` reports it as `listener-not-imported`. If `handlers.py` imports from its own package, put that import at the bottom of `__init__.py` with `# noqa: E402`.
>>>>>>> 26ac8f8
- **Dispatch is by exact class.** A listener annotated with a base class does not receive subclass events.
- **`async def` is preferred.** A plain `def` listener is accepted and runs on a worker thread.
- **`@listener(timeout=30)`** bounds one call of an `async def` listener, in seconds. Past it the listener is cancelled and fails with `modulith.ListenerTimeoutError` (`listener slow_check did not finish within 0.05s`). Cancellation lands at the next `await`; work handed to a thread keeps running. On a plain `def` listener it is a `TypeError` at import.
- **Sync callers** use `from modulith import publish_sync` (`publish_sync(event, timeout=30.0)`). On an event loop's own thread it raises `RuntimeError`; use `await publish(event)` there.

What a failure does in one process (the default: no outbox, `topology = "single"`):

1. `publish()` runs every listener of that event concurrently and waits for all of them, including the events they publish in turn.
2. Each failure is logged with the listener's full name, the exception's type and its traceback. The other listeners still finish. A `sys.exit()` in a listener is such a failure; it does not stop the process.
3. `publish()` then re-raises the first failure, in registration order, to the caller. A route that called it answers 500, although the publisher's earlier writes and the other listeners' effects stay.

So in one process a slow or failing listener slows or fails the publisher. With the outbox the listener runs after the commit and is retried ([outbox.md](outbox.md)); in a process of its own the broker retries it ([processes-and-brokers.md](processes-and-brokers.md)). Both deliver at least once, so write listeners that are safe to run twice.

## Routers

```python
# myapp/orders/api.py
from fastapi import APIRouter, Depends, Header, HTTPException

from myapp.orders import is_fulfilled


def require_user(x_user: str | None = Header(default=None)) -> str:
    if x_user is None:
        raise HTTPException(status_code=401, detail="not signed in")
    return x_user


router = APIRouter(dependencies=[Depends(require_user)])  # runs for every route of this module


@router.get("/{order_id}/fulfilment")  # no /orders prefix here
async def get_fulfilment(order_id: str) -> dict[str, str | bool]:
    return {"order_id": order_id, "fulfilled": is_fulfilled(order_id)}
```

```python
# bottom of myapp/orders/__init__.py, because api.py imports from this package
from myapp.orders.api import router as router  # noqa: E402
```

```python
# myapp/main.py
from fastapi import FastAPI

from myapp.orders import router as orders_router

app = FastAPI()
app.include_router(orders_router, prefix="/orders")  # prefix = the module's name
```

- **Re-export `router` from the module's `__init__.py`.** A module running in its own process serves exactly that attribute under `/<module>`. Without it the process answers 404 on `/<module>/...`, and startup says `module(s) with no 'router' attribute serve no HTTP routes: payments`, which is expected only for a module that just listens.
- **Mount it in `main.py` under `/<module>`** so URLs are the same in every topology.
- **A check every route needs (login, rate limit) goes on the module's own `router`,** as above. A module in its own process never runs `main.py`, so `main.py`'s middleware, exception handlers, lifespan and the `dependencies=` it passes to `include_router` do not exist there.

## Manifests

Optional. `myapp/orders/_manifest.py` declares the module's contract; modupy imports it after the module and checks it at every start.

```python
# myapp/orders/_manifest.py
from modulith import declare_module

from myapp import orders

declare_module(
    publishes=["OrderCreated"],  # must be importable as myapp.orders.OrderCreated
    consumes=["PaymentReceived"],  # descriptive only
    listeners=[orders.on_payment],  # each must have registered
    owns_tables=["orders_order"],  # feeds the data-ownership rule
    declared_dependencies=["contracts"],  # feeds the undeclared-dependency rule
)
```

- `publishes` names must exist in the module package's namespace, so `__init__.py` imports each event it publishes.
- `declared_dependencies` omitted leaves the dependency rule off. `[]` means "imports no other module". Entries are module names (`"shipping"`); `contracts` is always allowed.
<<<<<<< HEAD
- A mismatch stops every command and the app's start: `error: Manifest verification failed:` followed by `[myapp.orders] event type 'OrderRefunded' declared in myapp.orders but not defined in package namespace (...)` (plus `Did you mean 'OrderRefund'?` when the package has a class with a close name) or `[myapp.orders] listener on_payment (file:line) declared in myapp.orders but not registered against the event bus — module may have failed to import`. Fix the manifest or the code so they agree.
||||||| 4145127
- A mismatch stops every command and the app's start: `error: Manifest verification failed:` followed by `[myapp.orders] event type 'OrderRefunded' declared in myapp.orders but not defined in package namespace (...)` or `[myapp.orders] listener on_payment (file:line) declared in myapp.orders but not registered against the event bus — module may have failed to import`. Fix the manifest or the code so they agree.
=======
- A mismatch stops every command and the app's start: `error: Manifest verification failed:` followed by `[myapp.orders] event type 'OrderRefunded' declared in myapp.orders but not defined in package namespace (...)` or `[myapp.orders] listener on_payment (file:line) declared in myapp.orders but not registered against the event bus: is it decorated with @listener?`. Fix the manifest or the code so they agree.
- Every field takes a list of names as strings, except `listeners`, which takes the functions. A lone string (`owns_tables=("orders")`, without the comma) or an event class is read as that one name and logged: `WARNING [myapp.orders] declare_module() takes owns_tables as a list of names, got 'orders': write owns_tables=['orders']`.
>>>>>>> 26ac8f8
- Call `declare_module` once per module. `modulith info` shows `[manifest]` beside the module.

## The boundary rules

`modulith verify` parses the source of every module and prints violations grouped by module:

```text
$ modulith verify

payments:
  [ERROR] no-internal-imports: payments imports _orders from orders, reaching into orders's private package. Cross-module access must go through orders's public API. orders exposes create_order, is_fulfilled, router. If that is not enough, add a public function to myapp/orders/__init__.py.  (myapp/payments/__init__.py:1)

1 error(s), 0 warning(s) (4 modules, 6 files)
```

Exit code 1 when any `[ERROR]` is reported, else 0. Warnings pass unless you add `--fail-on-warnings`. A clean run prints `✓ no boundary violations (4 modules, 6 files)`; read the counts, and what follows `not checked:` when it is there. A package without modules exits 1. In a project with a `.modulith-baseline.json`, run `modulith verify --mode=ratchet` instead ([adopting-existing-code.md](adopting-existing-code.md)).

| Rule | Level | Fires when a module... |
|---|---|---|
| `no-internal-imports` | ERROR | imports a `_` name, or a path with a `_` segment, from another module, or reads one off it (`orders._orders`) |
| `use-contracts` | ERROR | imports a Capitalized name from another module and uses it only in annotations or not at all, or imports `*` from it |
| `undeclared-dependency` | ERROR | has a manifest with `declared_dependencies` and imports a module not listed there; WARNING when it lists a name that is no module |
| `contracts-is-sink` | ERROR | is the contracts package and imports any module |
| `no-cyclic-dependency` | ERROR | is part of a loop of runtime imports between modules |
| `data-ownership` | WARNING | defines or references a table another module's `owns_tables` lists, or defines one its own non-empty `owns_tables` omits |
| `own-process-import` | WARNING | imports, at runtime, a module named in `[tool.modulith] own_process` |
| `listener-not-imported` | ERROR | has a file with `@listener` functions that nothing in the project imports; WARNING when a computed import, an entry point or a task autodiscovery may load it |
| `event-schema` | ERROR | in a project with a `.modulith-event-schemas.json`, changed an event class in a way stored events cannot survive; WARNING for a safe change that is not recorded yet, or for a file with an event that cannot be imported |
| `parse-error` | ERROR | contains a `.py` file or directory that cannot be read or parsed; cannot be disabled |
| `missing-init` | WARNING | is no module: a directory in the package that holds Python files and no `__init__.py`, so nothing checks it |
| `unused-ignore` | WARNING | has a `# modulith: ignore[...]` comment that silences nothing |

Messages and correct fixes:

- **`no-internal-imports`**: `payments imports _orders from orders, reaching into orders's private package. ...` `payments imports 'myapp.shipping._tracking', reaching into shipping's private package. ...` or `payments uses 'myapp.orders._orders', reaching into ...`. The message goes on with what the owner exposes. Fix: use what the owner already exposes. If nothing fits, add a public function to the owner's `__init__.py` that returns the answer, not the private object, or get the data from an event.
- **`use-contracts`**: `payments imports type(s) Shipment from shipping. Shared types must live in the 'contracts' module so modules depend on contracts, not each other's internals. Move Shipment there and write `from myapp.contracts import Shipment`.` or `payments imports * from shipping. Wildcard cross-module imports hide which names are shared ...`. Fix: move the class into `myapp/contracts/` and import it from there in both modules; replace `*` with the names you use.
- **`undeclared-dependency`**: `payments imports from shipping, which is not in its declared_dependencies. Add 'shipping' to the manifest or remove the import.` Fix: if the dependency is intended, add it to that module's manifest; otherwise remove the import and use an event. `payments lists 'shiping' in declared_dependencies, but no module has that name. Did you mean 'shipping'?` is a typo or a module renamed since.
- **`contracts-is-sink`**: `contracts imports from orders. The contracts module is a dependency sink: ...`. Fix: move the shared code into contracts, or delete the import. When the imported module imports contracts back, as every module that uses an event does, a runtime import never reaches this rule: discovery stops first with `error: module discovery recorded import failure(s):` and `cannot import name ... from partially initialized module ... (most likely due to a circular import)`.
- **`no-cyclic-dependency`**: `cyclic dependency among modules: orders, shipping. The module dependency graph must be acyclic — break the cycle by moving shared types to contracts or inverting a dependency via events.` Each direction follows on a line of its own with the import that makes it: `orders -> shipping  (myapp/orders/__init__.py:3)`. It is listed under the first member by name. Fix: replace one direction of the loop with an event.
- **`data-ownership`**: `payments references table 'orders_order', owned by orders. Access another module's data through its events or public API (best-effort static check).`, `payments defines table 'orders_order', which is already owned by orders's manifest. ...`, `orders defines table 'orders_audit' but does not declare it in owns_tables. Declare it or move it to its owning module.`, or `table 'x' is declared in owns_tables by multiple modules: ...`. Fix: drop the foreign key or copy of the table and keep a plain id column; list every table a module defines in its `owns_tables`, as `items` or with its database schema as `orders.items`; when two modules each own an `items` in a schema of their own, write the schema in both. The rule sees only SQLAlchemy `Table("name", ...)`, `__tablename__ = "name"` and `ForeignKey("table.col")` literals, never raw SQL.
- **`own-process-import`**: `orders imports 'myapp.shipping', but shipping runs in a process of its own (own_process): the import loads shipping's code into orders's process too. Share the events through the contracts module instead.` Fix: replace the import with an event.
- **`listener-not-imported`**: ``nothing imports myapp/shipping/handlers.py, so its listener never runs: ship (PaymentReceived). Add `from myapp.shipping import handlers as handlers  # noqa: E402` at the end of myapp/shipping/__init__.py. ...`` Fix: add that line. Imports by tests do not count. If a program outside the project loads the file, say so on the listener's `def` line: `# modulith: ignore[listener-not-imported]`.
- **`event-schema`**: ``OrderCreated gained `currency` without a default: events stored before it cannot be read. Give `currency` a default. ...``, ``OrderCreated has `amount` instead of `total`: events stored before know only `total`. Keep `total`, give `amount` a default, and fill both until nothing stored or in flight has the old form.``, `` `total` changed from int to str. ...``, `OrderCreated (...) is gone: ...`, `OrderCreated moved from ... to ...: stored events and other processes know it by the old path, under which no listener receives it any more ...`. Fix: do what the message says. Run `modulith events --update-schemas` and commit the file when the change is safe (the `[WARNING]` form) or the user confirms that no old event is left.
- **`parse-error`**: `myapp/payments/broken.py could not be parsed: invalid syntax (line 1) — no other rule saw its imports.` or `... could not be read: Permission denied ...`. Fix the syntax or the file.
- **`missing-init`**: `billing holds Python files but no __init__.py, so it is not a module and no rule checks it. ...` Fix: add an empty `__init__.py`; `verify` then checks the module, and may find more.
- **`unused-ignore`**: `` `# modulith: ignore[use-contracts]` suppresses nothing on this line. Remove it.`` The code was fixed, or the comment names another rule than the one reported on that line.

One accepted exception, which the user decides on, is written on the reported line and names the rule: `from myapp.orders import _orders  # modulith: ignore[no-internal-imports]`. It covers that rule on that line only, plugin rules and the `strict_boundaries` start included. There is no form without a rule name.

Wrong fixes. Each makes the report green and leaves the coupling in place:

- Adding the rule to `[tool.modulith.verify] disabled_rules`. That turns it off for the whole project, in `verify`, `doctor` and the `strict_boundaries` start check.
- Running `modulith verify --update-baseline`, editing `.modulith-baseline.json` or adding `# modulith: ignore[...]` so a violation you just introduced is accepted.
- Wrapping the import in `if TYPE_CHECKING:`. `no-internal-imports`, `use-contracts`, `undeclared-dependency` and `contracts-is-sink` still report it.
- Hiding the access: `getattr(orders, "_orders")`, a computed `importlib.import_module(name)`, or a helper in `main.py` that reaches in. The verifier cannot see these (it lists a computed import on stderr as `note: ... only a run can tell what ... imports`), and they break the same way.
- Renaming `_orders` to `orders_store` so the import is "public". Expose a function that answers the question instead of the state itself.
- Copying the private code into your module, or moving logic into `contracts`.

## How two modules may interact

| The need | Do this | Notes |
|---|---|---|
| Others should react to something `orders` did | `orders` publishes an event from contracts | First choice. The publisher imports no other module and works unchanged in every topology. |
| `orders` needs data that `shipping` owns, and may lag | Put the data on the event `shipping` already publishes; `orders` stores its own copy in a listener | Works when the modules run in separate processes or services. Events are not ordered, so the copy may not be there yet when a later event arrives. If a listener needs it to act, put the data on the event that triggers it, or raise when the copy is missing so the outbox or the broker delivers again ([recipe 8](recipes.md)). |
| `orders` needs an answer from `shipping` during a request | Call a public function: `from myapp.shipping import tracking_for` | Passes `verify`. `orders` now depends on `shipping`: see the costs below. |
| Both need the same type | Move the type to contracts | |

Costs of a direct public call, which events do not have:

- The call runs in the caller's process against the caller's own copy of the other module. It is correct only if that function reads shared storage, such as a database. Measured on this layout: `orders` calling `shipping.tracking_for()` over an in-memory dict answered 200 in one process and 404 with one process per module.
- It needs `"shipping"` in the caller's `declared_dependencies` when it has a manifest, fails `no-cyclic-dependency` if `shipping` also imports `orders`, and warns `own-process-import` if `shipping` is in `own_process`.
- `modulith doctor` counts it (`orders: 1 direct cross-module import(s)`) and lowers the process-split readiness score, and `modulith extract` refuses a module that imports another one.

## What modules must not share

| Never shared | Why it matters once modules run in separate processes |
|---|---|
| Tables. Each table has one owning module; no foreign keys, joins or writes into another module's tables | A module split into its own service takes its tables with it. Anything else reading them breaks, and `modulith extract` refuses the split. |
| In-memory state: module-level dicts, caches, singletons, locks | Each process imports its own copy. A write in one process is invisible in another, with no error. |
| Private code (`_` names) | It is the part the owner may change without telling anyone. |
| What `main.py` sets up: middleware, lifespan, app state | A module's own process never runs `main.py`. |

Shared infrastructure that is not business logic (the database engine, a session helper, settings) goes in a plain file at the package root, such as `myapp/db.py`. It is not a module, modules may import it, and every process gets its own instance of whatever it creates.

## Mistakes that look right

| Looks right | Do this instead |
|---|---|
| Putting `@listener` functions in `handlers.py` and stopping there | Import `handlers` from the module's `__init__.py` (`modulith verify` prints the line); then run the test that proves the listener fires |
| Importing the event class from the module that publishes it (`from myapp.orders import OrderCreated`) | Import it from `myapp.contracts.events` |
| Defining a new shared event next to its publisher | Define it in `myapp/contracts/events.py` |
| Creating a module directory without `__init__.py` | Add `__init__.py`; confirm with `modulith info` |
| Reading another module's dict or table "just for a query" | Ask through its public function, or keep your own copy fed by its events |
| Adding a login check as middleware in `main.py` | Put it on each module's `APIRouter(dependencies=[...])` |
| Declaring routes as `/orders/{id}` inside the orders router | Declare `/{id}`; the `/orders` prefix is added where the router is mounted |
| Making `orders` call `payments.charge()` directly so the flow is "explicit" | Publish `OrderCreated` and let `payments` listen |
| Catching the exception around `publish()` to hide a failing listener | Fix the listener, or move slow and fragile work behind the outbox |
| Putting a live session or ORM object on an event | Put ids and plain values on it |
| Silencing a violation with `disabled_rules`, the baseline or `TYPE_CHECKING` | Apply the fix listed for that rule |

Depth: [docs/ARCHITECTURE.md](https://github.com/jeansossmeier/modupy/blob/main/docs/ARCHITECTURE.md) (how bootstrap, dispatch and verification work) and [docs/COOKBOOK.md](https://github.com/jeansossmeier/modupy/blob/main/docs/COOKBOOK.md).
