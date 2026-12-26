# modupy

[![CI Status](https://github.com/jeansossmeier/modupy/actions/workflows/ci.yml/badge.svg)](https://github.com/jeansossmeier/modupy/actions?query=workflow%3ACI)
[![PyPI Version](https://img.shields.io/pypi/v/modupy)](https://pypi.org/project/modupy/)
[![Python Versions](https://img.shields.io/pypi/pyversions/modupy)](https://pypi.org/project/modupy/)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](https://github.com/jeansossmeier/modupy/blob/main/LICENSE)

**Start as one app. Grow into processes and services without re-architecting.**

![The same three modules in three shapes: one process on day one, one process per module when a feature gets busy, and payments split off into its own service](https://github.com/jeansossmeier/modupy/raw/main/docs/images/growth.svg)

modupy helps you build a Python backend as a **modular monolith**: one codebase, split into modules that talk through events and public functions, never through each other's private code.
On day one it is a plain FastAPI app.
As your company grows, the same code runs one process per module, scales the busy parts, keeps events safe in your database, and splits a module off into its own service.
Your events, listeners and module structure stay the same at every step.
The outbox needs a `transaction()` around each write, and splitting what modules share, such as tables, in-memory state and direct calls into another module, is your job.

**Building an AI product?** Your LangGraph, CrewAI or LangChain code lives in the same codebase, as modules beside your business code, with no second service just for the AI.
When a model hangs or crashes, its module can run in a process of its own, and the rest of the app keeps answering: [measured here](#keep-a-misbehaving-ai-feature-from-taking-the-api-down).
modupy is not an AI framework; it is the backend your AI framework runs in.

<<<<<<< HEAD
Start a project with pip:

```bash
pip install 'modupy[fastapi,cli]' pytest httpx2
modulith init myapp && cd myapp
pytest
modulith dev myapp.main:app
```

or with uv, which needs nothing installed first:

```bash
uvx --from 'modupy[cli]' modulith init myapp --install && cd myapp
uv run pytest
uv run modulith dev myapp.main:app
```

Then open <http://127.0.0.1:8000/docs> and send the first order.
To add modupy to an app you have, start with [the audit](#already-have-a-codebase).

modupy installs the `modulith` package, so you `import modulith`, run the `modulith` command and configure `[tool.modulith]`.
`pip install modulith` installs an unrelated project.

[Is it right for you?](#is-modupy-right-for-you) · [Quickstart](#quickstart) · [How it grows](#how-it-grows-with-your-company) · [Ready for AI](#ready-for-ai) · [Examples](#examples) · [Docs](#documentation)
||||||| 26ac8f8
```bash
pip install 'modupy[fastapi,cli]'
```

modupy installs the `modulith` package, so you `import modulith`, run the `modulith` command and configure `[tool.modulith]`.
`pip install modulith` installs an unrelated project.

[Quickstart](#quickstart) · [How it grows](#how-it-grows-with-your-company) · [Ready for AI](#ready-for-ai) · [Examples](#examples) · [Docs](#documentation)
=======
[See it work](#see-it-work) · [Quickstart](#quickstart) · [How it grows](#how-it-grows-with-your-company) · [Ready for AI](#ready-for-ai) · [Examples](#examples) · [Docs](#documentation)
>>>>>>> 081e4a9

> Pre-1.0 alpha: breaking changes can land in 0.x releases. See [Status](#status).

## See it work

Start a project and run it. Without uv, `pip install 'modupy[cli]'` and `modulith init myapp` do the same, and `init` prints the commands that follow:

```bash
uvx --from 'modupy[cli]' modulith init myapp --install
cd myapp
uv run modulith dev myapp.main:app
```

That is a FastAPI app with three modules, their tests, and a [skill](#keep-ai-coding-assistants-inside-the-lines) that teaches your AI assistant modupy.
Place an order at `http://127.0.0.1:8000/docs`, and the terminal shows where it went:

```text
event:    OrderCreated from orders → inventory.reserve <1 ms, payments.charge 1 ms
event:      PaymentReceived from payments → orders.on_payment <1 ms
```

`orders` imports neither `payments` nor `inventory`. `modulith events` maps who is connected to whom, without running anything:

```bash
$ modulith events
OrderCreated  myapp/contracts/events.py:8
  from  orders     create_order  myapp/orders/__init__.py:12
  to    inventory  reserve       myapp/inventory/__init__.py:12
  to    payments   charge        myapp/payments/__init__.py:7

PaymentReceived  myapp/contracts/events.py:14
  from  payments   charge        myapp/payments/__init__.py:8
  to    orders     on_payment    myapp/orders/__init__.py:21

2 events, all connected
```

Say someone, or an AI assistant, fixes a bug in `payments` with `from myapp.orders import _orders`. `modulith verify` exits 1, so CI stops it:

```bash
$ modulith verify

payments:
  [ERROR] no-internal-imports: payments imports _orders from orders, reaching into orders's private package. Cross-module access must go through orders's public API. orders exposes create_order, is_fulfilled, router. If that is not enough, add a public function to myapp/orders/__init__.py.  (myapp/payments/__init__.py:1)

1 error(s), 0 warning(s) (4 modules, 6 files)
```

When events must survive a crash, publish them [inside your database transaction](#2-never-lose-an-event):

```python
async def create_order(customer_id: str) -> str:
    order_id = str(uuid4())
    async with transaction(sessionmaker) as session:
        session.add(Order(id=order_id, customer_id=customer_id))
        await publish(OrderCreated(order_id=order_id))
    return order_id  # the order and its event were committed together
```

A listener that fails is retried, and `modulith outbox log` tells what happened to one order:

```bash
$ modulith outbox log 3fc57bc8-3263-4258-9495-e2b208fb8006
2026-12-25T19:05:53+00:00  11s ago  OrderCreated  myapp.payments.charge    delivered in 0.146s
2026-12-25T19:05:53+00:00  11s ago  OrderCreated  myapp.inventory.reserve  delivered in 7.784s after 1 failed attempt(s)
2 publication(s): 2 delivered
```

Before a deploy, `modulith doctor` says what would go wrong, and what to type:

```bash
$ modulith doctor
modulith doctor — myapp (topology single, broker memory, outbox postgres)

✗ outbox health — the outbox database sqlite+aiosqlite:///myapp.db does not exist yet
    → modulith migrate

✓ modules — 4 found: contracts, inventory, orders, payments
✓ boundary health — 0 violation(s)
...
overall: error (1 error)
```

## Why modupy

Most backends end up in one of two painful places, and AI products often add a third:

- **A big ball of mud.** One app where everything imports everything. It is quick to start, then every change breaks something far away, and splitting it up means a rewrite.
- **Microservices too early.** Network calls, a dozen deploy pipelines and a platform team, long before your traffic needs them.
- **A second language for the AI.** A TypeScript or Go backend plus a separate Python service, often only because the agent frameworks are Python-first: two languages, two deploys and a network contract from day one.

modupy is the path in between:

- **Modules with walls.** Each module is a Python package with a public API. Names that start with `_` are private, and `modulith verify` fails your build when another module imports them.
- **Events between modules.** A module publishes `OrderCreated`, and every module that cares reacts to it. The publisher never needs to know who is listening.
- **One codebase, any shape.** The same modules run in one process, in one process per module, or as separate services. Config picks the shape.
- **No lost events.** With the outbox on, an event published inside your database transaction is saved with your data, then retried until it is delivered or set aside as a *dead letter* you can replay.
- **Failures that stay put.** A module in its own process can block its event loop, crash or use up its connection pool while the other modules keep answering.

You don't have to pick your architecture on day one.
Start as one app, and split where your traffic and your failures show you, when they show you.
That matters most for AI features, where nobody knows in advance which one will take off, cost the most or misbehave.

## How it grows with your company

| When your company… | You change… | You get… |
|---|---|---|
| ships its first version | nothing: `uvicorn myapp.main:app` | one process, zero infrastructure |
| adds engineers and teams | [`modulith verify`](#1-keep-modules-independent) in CI | boundaries nobody breaks by accident |
| can't afford to lose data | [`outbox = "postgres"`](#2-never-lose-an-event), your database URL and a `transaction()` around each write | events saved with your data, retried, and kept as dead letters if they keep failing |
| sees one feature get busy | [`--topology processes`](#3-give-busy-modules-their-own-processes) plus a worker count | one process per module, and more of them for the busy one |
| outgrows one server | [`broker = "redis-streams"`](#4-spread-across-machines) | events that travel between machines |
| gives a team its own service | [`modulith extract <module>`](#5-split-off-a-service) | a standalone service built from one module |

Your events and listeners never change, and your URLs stay the same as long as `main.py` mounts each module's `router` at `/<module>`, as the quickstart does.

## Ready for AI

### Keep a misbehaving AI feature from taking the API down

AI features fail in ways ordinary code rarely does.
Model calls can hang, sync SDKs block the event loop, native code can crash its process, and a slow provider leaves calls waiting while they hold database connections.
`modulith run --topology processes` gives every module a process of its own, or, with `own_process = ["agent"]` under `[tool.modulith]`, only the agent, while the other modules share one.
The module's code does not change, as long as it follows the [layout below](#lay-out-your-project): workers do not run `main.py`, so its lifespan and middleware never reach them, including a login check kept there.
Two write-ups measure it with the LangGraph agent in [`examples/agent_desk`](https://github.com/jeansossmeier/modupy/tree/main/examples/agent_desk), whose stand-in model fails on demand:

- [An AI agent in its own process](https://github.com/jeansossmeier/modupy/blob/main/docs/posts/an-ai-agent-in-its-own-process.md): with the agent in the API's process, every request failed while the model call blocked its thread or crashed the process, 1,500 of 1,500 in each run. With the agent in its own process, none failed.
- [When model calls pile up](https://github.com/jeansossmeier/modupy/blob/main/docs/posts/when-model-calls-pile-up.md): with a slow model and the agent holding its database session across the calls on purpose, 61 to 65% of requests failed in one process, and none with the agent in its own, which also capped it at 10 calls at a time. Closing the session before the model calls fixed it in one process too.

[`examples/ai_studio`](https://github.com/jeansossmeier/modupy/tree/main/examples/ai_studio) keeps three AI modules of different shapes beside the business code, gives only its local model a process of its own, and crashes that model while the other modules keep answering.

A process of its own contains a crash, a blocked event loop or a drained connection pool.
It does not contain a host that runs out of memory or CPU, or a database server that runs out of connections.
The module's own routes still fail while it is down, and the supervisor restarts a blocked worker only when `worker_liveness_timeout_seconds` is set, which it is not by default.

### Take LLM calls off the request path

Model calls are slow, rate-limited and sometimes fail.
Put them in a listener in their own module, then turn on the outbox or give the module its own processes, so the call runs after the request has returned:

```python
# myapp/assistant/__init__.py, a new module that nothing else imports
from modulith import listener

from myapp.contracts.events import OrderCreated


@listener
async def write_thank_you_note(event: OrderCreated) -> None:
    note = await llm.generate(f"Write a two-line thank-you note for order {event.order_id}")
    await notes.save(event.order_id, note)  # llm and notes: your model client and your storage
```

Restart `modulith dev` after adding a module: modupy looks for modules once, at the first event, and a new directory does not trigger the reload.

![In one process the customer waits for the LLM call; with the outbox or a worker process the request returns at once, and the call runs and retries in the background](https://github.com/jeansossmeier/modupy/raw/main/docs/images/ai-listener.svg)

The listener does not change in any of these setups:

- **With the outbox on** and the order published inside `transaction()` ([step 2](#2-never-lose-an-event)), the note is written after the order commits, in the background, so placing an order stays fast. A failed model call is retried with backoff, up to 10 attempts by default, then kept as a dead letter. `modulith outbox dead-letter --retry-all` replays it by running the listener inside that command, so run it where your model credentials are.
- **In its own processes** ([step 3](#3-give-busy-modules-their-own-processes)), a slow model cannot hold up your API, and `assistant = 4` under `[tool.modulith.workers]` gives the assistant four of them. There the broker retries a failed call instead, 5 times by default, and keeps its dead letters itself.
- **As its own service** ([step 5](#5-split-off-a-service)), `modulith extract assistant` gives it its own deploys, scaling and model API keys, or hands it to another team, while the rest of the app keeps publishing the same events.

In the default single process, with neither, `publish()` waits for every listener and re-raises the first error, so a slow or failing model call slows down or fails the order request.
With the outbox or a broker, events are delivered at least once, so make listeners safe to run twice, for example by skipping an order that already has a note.

### Keep AI coding assistants inside the lines

Coding assistants write code fast, and they import whatever makes it work.
Tell yours to run `modulith verify` after each change (in `AGENTS.md` or `CLAUDE.md`), and it catches the private import [shown above](#see-it-work) before you see it.
Small modules with a public API also keep the context it needs small, and `modulith events` tells it who publishes an event and who listens before it changes one.

An assistant that has never seen modupy guesses at its API.
modupy ships an [Agent Skill](https://agentskills.io) that teaches it: modules and contracts, the outbox, processes and brokers, deployment, testing, configuration and the CLI, with recipes, troubleshooting and a guide to adopting modupy in existing code.
`modulith init` installs it in every project it starts, and in a project you already have one command copies it in:

```bash
pip install 'modupy[cli]'
modulith skill install
```

With uv, run `uv add 'modupy[cli]'` and then `uv run modulith skill install`.
It writes `.claude/skills/modupy`, which Claude Code reads, and `.agents/skills/modupy`, which Codex, Cursor, Gemini CLI, GitHub Copilot and OpenCode read, next to your `pyproject.toml`. Commit both, and your whole team's assistants have them.
`--user` installs them under your home directory for all your projects instead, and `--dir PATH` writes to any other skills directory.
Run the command again after upgrading modupy: it replaces the skill's files and keeps any you added beside them.

## The 30-second pitch

Three modules and one shared contract.
`orders` publishes an event, `payments` and `inventory` react to it, and no module imports another.
An event is any class marked `@event`; a frozen dataclass is the recommended shape.

![orders publishes OrderCreated, which payments and inventory receive; payments publishes PaymentReceived, which orders receives; both events live in contracts](https://github.com/jeansossmeier/modupy/raw/main/docs/images/event-flow.svg)

Every package also needs an `__init__.py`: the three modules below show theirs, and `myapp/__init__.py` and `myapp/contracts/__init__.py` are empty.

```python
# myapp/contracts/events.py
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
```

```python
# myapp/orders/__init__.py
from modulith import listener, publish

from myapp.contracts.events import OrderCreated, PaymentReceived

_orders: dict[str, str] = {}  # order_id -> customer_id
_fulfilled: set[str] = set()


async def create_order(customer_id: str) -> str:
    order_id = f"ord-{len(_orders) + 1}"
    _orders[order_id] = customer_id  # your real persistence goes here
    await publish(OrderCreated(order_id=order_id))
    return order_id


def is_fulfilled(order_id: str) -> bool:
    return order_id in _fulfilled


@listener
async def on_payment(event: PaymentReceived) -> None:
    """Cross-module communication via events, not direct calls."""
    _fulfilled.add(event.order_id)  # your real fulfilment goes here


# Re-export the router onto the module package. Process-per-module mode serves
# HTTP by mounting each module package's `router` attribute under /<module>.
from myapp.orders.api import router as router  # noqa: E402
```

```python
# myapp/payments/__init__.py
from modulith import listener, publish

from myapp.contracts.events import OrderCreated, PaymentReceived


@listener
async def charge(event: OrderCreated) -> None:
    await publish(PaymentReceived(order_id=event.order_id))  # your real charge goes here
```

<details>
<summary>The other three files: the orders routes, the inventory module and the app</summary>

```python
# myapp/orders/api.py
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

from myapp.orders import create_order, is_fulfilled

router = APIRouter()


class NewOrder(BaseModel):
    customer_id: str


@router.post("")
async def post_order(body: NewOrder) -> dict[str, str]:
    return {"order_id": await create_order(body.customer_id)}


@router.get("/{order_id}/fulfilment")
async def get_fulfilment(order_id: str) -> dict[str, str | bool]:
    if not is_fulfilled(order_id):
        raise HTTPException(status_code=404, detail="order not fulfilled")
    return {"order_id": order_id, "fulfilled": True}
```

```python
# myapp/inventory/__init__.py
from fastapi import APIRouter, HTTPException
from modulith import listener

from myapp.contracts.events import OrderCreated

_reserved: set[str] = set()

router = APIRouter()


@listener
async def reserve(event: OrderCreated) -> None:
    _reserved.add(event.order_id)  # your real stock reservation goes here


@router.get("/{order_id}")
async def get_reservation(order_id: str) -> dict[str, str | bool]:
    if order_id not in _reserved:
        raise HTTPException(status_code=404, detail="order not reserved")
    return {"order_id": order_id, "reserved": True}
```

```python
# myapp/main.py
import logging

from fastapi import FastAPI

from myapp.inventory import router as inventory_router
from myapp.orders import router as orders_router

logging.basicConfig(level=logging.INFO)  # so the banner below is visible

app = FastAPI()
app.include_router(orders_router, prefix="/orders")
app.include_router(inventory_router, prefix="/inventory")

# That's it. Modules auto-discovered. Listeners auto-registered.
```

</details>

Run it:

```bash
$ uvicorn myapp.main:app
INFO:     Uvicorn running on http://127.0.0.1:8000 (Press CTRL+C to quit)
INFO:modulith:discovered 4 module(s): contracts, inventory, orders, payments
<<<<<<< HEAD
INFO:modulith:outbox=memory, broker=memory, topology=single
INFO:modulith:outbox disabled — for durable delivery, set [tool.modulith].outbox = 'postgres' and outbox_url (or MODULITH_OUTBOX_URL), run `modulith migrate`, and wire the session and lifespan as modupy's README section "Never lose an event" shows
INFO:modulith:bootstrapped
||||||| 26ac8f8
INFO:modulith:outbox=memory, broker=memory, topology=single
INFO:modulith:outbox disabled — for durable delivery, set [tool.modulith].outbox = 'postgres' and outbox_url (or MODULITH_OUTBOX_URL), run `modulith migrate`, and wire the session and lifespan as modupy's README section "Never lose an event" shows
INFO:modulith:ready
=======
INFO:modulith:package=myapp, outbox=memory, broker=memory, topology=single
INFO:modulith:outbox disabled: an event published just before a crash is lost. To store events, set outbox = 'postgres' and outbox_url, run `modulith migrate` and wire the session as the README's "Never lose an event" shows
>>>>>>> 081e4a9
```

modupy starts lazily, so its log lines appear on the first `publish()`: the order below.

```bash
$ curl -sX POST localhost:8000/orders \
      -H 'content-type: application/json' -d '{"customer_id": "alice"}'
{"order_id":"ord-1"}
```

The order fanned out through events: `payments` charged it and published `PaymentReceived`, which marked it fulfilled, while `inventory` reserved the stock.

```bash
$ curl -s localhost:8000/orders/ord-1/fulfilment
{"order_id":"ord-1","fulfilled":true}
$ curl -s localhost:8000/inventory/ord-1
{"order_id":"ord-1","reserved":true}
```

## Quickstart

### Install

```bash
pip install 'modupy[fastapi,cli]'
```

In a uv project, run `uv add 'modupy[fastapi,cli]'`.
`fastapi` brings FastAPI and uvicorn, and `cli` adds the `modulith` command.
The other extras are `postgres` (the durable outbox), `redis` and `database` (brokers for more than one machine), `otel` (tracing), `test` (what the pytest fixtures use) and `all`.
The core alone, `pip install modupy`, has one dependency: `pluggy`.

### Lay out your project

`modulith init myapp` writes the example above and its tests into a new `myapp` directory, and `modulith init myapp .` into the current one, such as a fresh repository.
`--install` creates `.venv` with the dependencies, `--empty` leaves out the sample modules, and `--ci github` adds a workflow that runs `modulith verify`, pytest and ruff.
`modulith add module billing` then adds a module with a router and a test, and mounts the router in `main.py`.
To lay a project out yourself:

```text
myproject/
├── pyproject.toml          # names your package: [project] name = "myapp"
└── myapp/
    ├── __init__.py
    ├── contracts/          # the events that modules share
    │   ├── __init__.py
    │   └── events.py
    ├── orders/             # a module: a package with a public API
    │   ├── __init__.py     # public functions, plus `router` re-exported from api.py
    │   ├── _internal/      # private: other modules may not import it
    │   ├── api.py          # FastAPI routes
    │   └── handlers.py     # @listener functions, imported by __init__.py
    ├── inventory/
    │   └── __init__.py
    ├── payments/
    │   └── __init__.py
    └── main.py             # the FastAPI app
```

Four rules keep this working:

<<<<<<< HEAD
- Every module is a package with an `__init__.py`, and its `@listener` functions must be imported from there (for example `from . import handlers`) so they register. `modulith doctor` and `modulith dev` name a file whose listeners nothing imports.
||||||| 4145127
- Every module is a package with an `__init__.py`, and its `@listener` functions must be imported from there (for example `from . import handlers`) so they register.
=======
- Every module is a package with an `__init__.py`, and its `@listener` functions must be imported from there (for example `from . import handlers`) so they register. `modulith verify` fails on a file with listeners that nothing imports, and prints the import to add.
>>>>>>> 26ac8f8
- Names that start with `_` are private to their module.
- A module with routes re-exports its `router` from `__init__.py`, because a module running in its own process serves exactly that `router` under `/<module>`. A listener-only module like `payments` needs none.
- A check every route of a module needs, such as a login check or a rate limit, goes on that module's own `router`: `APIRouter(dependencies=[Depends(require_user)])`. A module in its own process never runs `main.py`, so no middleware, exception handler or `dependencies=` set up there protects it. `modulith run` and `modulith dev` name each of these [in a startup warning](https://github.com/jeansossmeier/modupy/blob/main/docs/DEPLOYMENT.md#process-per-module-topology), but only moving the check onto the router makes it run.

The CLI finds your package through `pyproject.toml`, and one pytest setting lets your tests import it:

```toml
[project]
name = "myapp"
version = "0.1.0"

[tool.pytest.ini_options]
pythonpath = ["."]
```

### Run it

```bash
modulith dev myapp.main:app
```

It restarts on every change and prints one line per published event.
It is a layer over `uvicorn myapp.main:app --reload`, which runs the same app without those lines.

Check the boundaries:

```bash
$ modulith verify
✓ no boundary violations (4 modules, 6 files)
```

### Run the same code, one process per module

```bash
$ modulith run myapp.main:app --topology=processes
modulith → process topology: 3 worker(s) [inventory:9001, orders:9002, payments:9003], reverse proxy on http://0.0.0.0:8000
```

![modulith run starts a main process holding the proxy on port 8000 and the supervisor, plus one worker process per module, connected by the built-in SHM broker](https://github.com/jeansossmeier/modupy/raw/main/docs/images/processes.svg)

Once every worker answers, one line gives the address: `ready on http://127.0.0.1:8000 after 2.4s: every worker answers`.
Each module now runs in its own process behind one public port, so the URLs do not change:

```bash
$ curl -sX POST localhost:8000/orders \
      -H 'content-type: application/json' -d '{"customer_id": "alice"}'
{"order_id":"ord-1"}
```

Events now cross process boundaries, so give the order a moment: until `payments` has charged it, the fulfilment route answers 404.
An event that its own publisher also listens to does not cross: mark it `@externalized` (`from modulith import externalized`), or no other module receives it here and startup logs a WARNING ([Cookbook](https://github.com/jeansossmeier/modupy/blob/main/docs/COOKBOOK.md#8-go-process-per-module-and-externalize-an-event)).
The proxy forwards HTTP only, so a WebSocket route answers 403 in this setup.
In a worker `request.url_for(...)` names the worker's own address: send its `.path`, or put your public URL in front ([details](https://github.com/jeansossmeier/modupy/blob/main/docs/DEPLOYMENT.md#process-per-module-topology)).

```bash
$ curl -s localhost:8000/orders/ord-1/fulfilment
{"order_id":"ord-1","fulfilled":true}
$ curl -s localhost:8000/inventory/ord-1
{"order_id":"ord-1","reserved":true}
```

The API docs do move: each module serves its own, at `/orders/docs` and `/inventory/docs`, and `/docs` answers 404.
`contracts` only defines events, so it gets no process of its own.
The warnings at startup are about the default broker's production settings, which [step 3](#3-give-busy-modules-their-own-processes) covers.

### Test it

modupy's pytest fixtures run a whole event flow in one process, with no server:

```python
from modulith.testing import Scenario


def test_an_order_gets_paid(scenario: Scenario) -> None:
    # Import app code inside the test: each test gets a fresh copy of your modules.
    from myapp.contracts.events import PaymentReceived
    from myapp.orders import create_order

    payment = scenario.call(create_order, "alice").expect_event(PaymentReceived).within(seconds=2)

    assert payment.order_id == "ord-1"
```

<<<<<<< HEAD
Save it under `tests/`:
||||||| 4145127
Save it under `tests/`; the imports sit inside the test because each test gets a fresh copy of your modules.
=======
Save it under `tests/`.
Imports inside the test give it a fresh copy of your modules, so its first order is always `ord-1`.
Imports at the top of the file, as in any FastAPI test, work beside it; such tests share one copy, so `ord-2` follows `ord-1`.
>>>>>>> 26ac8f8

```bash
pip install pytest httpx2
pytest
```

## Grow it, step by step

### 1. Keep modules independent

A module may call another module's public functions and use the events in `contracts`; `modulith verify` refuses the rest:

![payments may import the public API of orders and the events in contracts, but modulith verify refuses an import of a private name such as _orders](https://github.com/jeansossmeier/modupy/raw/main/docs/images/boundaries.svg)

Put the boundary check in CI, so nobody, human or AI, quietly couples two modules:

```yaml
# .github/workflows/ci.yml, in the job that installs your app's dependencies
- run: pip install 'modupy[cli]'
- run: modulith verify
```

For the one import you decide to keep, write `# modulith: ignore[no-internal-imports]` on its line: it silences that rule there and nowhere else, and `verify` warns once it silences nothing.

As teams take ownership, give each module a manifest.
modupy checks it when it boots, and `verify` uses it to police dependencies and table ownership:

```python
# myapp/orders/_manifest.py, optional
from modulith import declare_module

declare_module(
    publishes=["OrderCreated"],
    owns_tables=["orders_order"],
    declared_dependencies=["contracts"],
)
```

<<<<<<< HEAD
Set `strict_boundaries = true` and modupy refuses to boot on any boundary violation, warnings included.
<<<<<<< HEAD
`--topology processes` then fails before anything starts; in a single process, call `bootstrap()` at startup ([step 2](#2-never-lose-an-event) shows where) to fail there rather than at the first `publish()`.
In CI, `modulith verify --fail-on-warnings` refuses the same violations; plain `verify` exits 0 on warnings.
||||||| 4145127
`verify` and `--topology processes` then fail before anything starts; in a single process, call `bootstrap()` at startup ([step 2](#2-never-lose-an-event) shows where) to fail there rather than at the first `publish()`.
=======
With `--topology processes` it then stops before anything starts; in a single process, call `bootstrap()` at startup ([step 2](#2-never-lose-an-event) shows where) to fail there rather than at the first `publish()`.
`modulith verify` itself still passes on warnings, so run `modulith verify --fail-on-warnings` in CI to catch there what would stop the app.
>>>>>>> 26ac8f8
||||||| 26ac8f8
Set `strict_boundaries = true` and modupy refuses to boot on any boundary violation, warnings included.
With `--topology processes` it then stops before anything starts; in a single process, call `bootstrap()` at startup ([step 2](#2-never-lose-an-event) shows where) to fail there rather than at the first `publish()`.
`modulith verify` itself still passes on warnings, so run `modulith verify --fail-on-warnings` in CI to catch there what would stop the app.
=======
Set `strict_boundaries = true` and modupy refuses to boot on any boundary violation, warnings included: at startup with `--topology processes`, and at the first `publish()` in one process, or at startup when you call `bootstrap()` there ([step 2](#2-never-lose-an-event) shows where).
In CI, `modulith verify --fail-on-warnings` catches the same violations before a deploy.
>>>>>>> 081e4a9
Single-process `modulith dev` only warns, so a violation never stops your dev server.

### 2. Never lose an event

The outbox writes each event you publish inside a `transaction()` block into the same database transaction as your data.
If the transaction rolls back, the event is gone too; if the process crashes after the commit, the event is still there and is delivered after the app restarts.
<<<<<<< HEAD
<<<<<<< HEAD
A `publish()` outside a session is delivered directly and saves nothing (the first one logs a WARNING), so the session wiring below is required.
||||||| 4145127
A `publish()` outside a session is delivered directly and saves nothing, so the session wiring below is required.
=======
A `publish()` outside a session is delivered directly and saves nothing, so the `transaction()` block below is required; modupy logs one WARNING per event type published without it.
>>>>>>> 26ac8f8
With `auto_discover = false` the store is not bound at bootstrap: call `outbox.configure()` yourself, or a publish inside a session is also delivered directly, with one logged WARNING per process.
||||||| 26ac8f8
A `publish()` outside a session is delivered directly and saves nothing, so the `transaction()` block below is required; modupy logs one WARNING per event type published without it.
With `auto_discover = false` the store is not bound at bootstrap: call `outbox.configure()` yourself, or a publish inside a session is also delivered directly, with one logged WARNING per process.
=======
>>>>>>> 081e4a9

![One commit saves the order and one event_publications row per listener; after the commit each listener runs in the background, and a failing one is retried, then dead-lettered](https://github.com/jeansossmeier/modupy/raw/main/docs/images/outbox.svg)

```bash
pip install 'modupy[database]'   # MySQL and SQLite; for Postgres, 'modupy[postgres]'
```

```toml
[tool.modulith]
package = "myapp"
outbox = "postgres"                           # the SQL outbox: Postgres, MySQL or SQLite
outbox_url = "sqlite+aiosqlite:///myapp.db"   # the database your app writes to, such as
                                              # "postgresql+asyncpg://app@db/app"; or MODULITH_OUTBOX_URL
```

```bash
modulith migrate   # creates the outbox tables in that database
```

If your app has its own Alembic migrations, `--autogenerate` leaves these tables alone.

Your tables stay yours. A module that has none yet starts with a model and a sessionmaker:

```python
# myapp/orders/_storage.py, a new file
import os

from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

# The database of outbox_url: the events are saved in it with your data.
engine = create_async_engine(os.environ.get("MODULITH_OUTBOX_URL", "sqlite+aiosqlite:///myapp.db"))
sessionmaker = async_sessionmaker(engine, expire_on_commit=False)


class Base(DeclarativeBase):
    pass


class Order(Base):
    __tablename__ = "orders_order"

    id: Mapped[str] = mapped_column(primary_key=True)
    customer_id: Mapped[str]


async def create_tables() -> None:  # until you have migrations of your own
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
```

Publish inside your transaction. In `orders`, this replaces the in-memory `_orders` and `create_order`; the rest of the file stays:

```python
# in myapp/orders/__init__.py
from uuid import uuid4

from modulith import publish
from modulith.builtin.outbox import transaction

from myapp.contracts.events import OrderCreated
from myapp.orders._storage import Order, sessionmaker
from myapp.orders._storage import create_tables as create_tables  # for main.py


async def create_order(customer_id: str) -> str:
    order_id = str(uuid4())
    async with transaction(sessionmaker) as session:
        session.add(Order(id=order_id, customer_id=customer_id))
        await publish(OrderCreated(order_id=order_id))
    return order_id  # the order and its event were committed together
```

With a sync sessionmaker, write `with transaction(sessionmaker) as session:` and call `publish_sync()`.
A `publish()` outside such a block saves nothing: it is delivered directly, and modupy logs one WARNING per event type.

And start the outbox with your app. The `include_router()` lines below `app` stay:

```python
# in myapp/main.py
from contextlib import asynccontextmanager

from fastapi import FastAPI
from modulith import bootstrap
from modulith.builtin import outbox

from myapp.orders import create_tables


@asynccontextmanager
async def lifespan(app: FastAPI):
    await create_tables()
    bootstrap()
    outbox.start()  # also retries what a crash left behind, once the dead process's lease ends
    yield
    await outbox.shutdown()


app = FastAPI(lifespan=lifespan)
```

<<<<<<< HEAD
Your tests use this `outbox_url` too, so before the next `pytest`, point `MODULITH_OUTBOX_URL` at a throwaway database in a fixture ([how](https://github.com/jeansossmeier/modupy/blob/main/modulith/skill/references/testing.md#apps-with-the-outbox)), or mark a test `@pytest.mark.modulith_no_outbox` to run it without the outbox.

||||||| 26ac8f8
=======
Listeners now run after the commit, in the background, so the tests you have need a database and have to wait for the result: [Test an app that uses the outbox](https://github.com/jeansossmeier/modupy/blob/main/docs/COOKBOOK.md#test-an-app-that-uses-the-outbox) shows how.
Delivery is at least once, so make listeners safe to run twice.

>>>>>>> 081e4a9
Watch delivery, and fix it when a listener keeps failing:

```bash
<<<<<<< HEAD
modulith outbox status                    # incomplete, completed, dead-lettered and no-listener counts
||||||| 4145127
modulith outbox status                    # incomplete, completed and dead-lettered counts
=======
modulith outbox status                    # incomplete, completed and dead-lettered counts
<<<<<<< HEAD
modulith outbox log ord-1                 # what happened to one order, listener by listener
>>>>>>> 26ac8f8
||||||| 26ac8f8
modulith outbox log ord-1                 # what happened to one order, listener by listener
=======
modulith outbox log <order id>            # what happened to one order, listener by listener
>>>>>>> 081e4a9
modulith outbox dead-letter --retry-all   # replay the events whose listeners gave up
```

Retries are tuned under `[tool.modulith.outbox_options]`.
[`examples/demo_app`](https://github.com/jeansossmeier/modupy/tree/main/examples/demo_app) runs all of this on SQLite, then on Postgres.

### 3. Give busy modules their own processes

One flag runs every module in its own process, behind one public port:

```bash
modulith run myapp.main:app --topology processes
```

Give a busy module more processes:

```toml
[tool.modulith.workers]
reports = 4   # every other module keeps the default of 1
```

Each process has its own memory and the proxy spreads requests across them, so keep that module's state in your database.
A supervisor restarts a crashed worker after 1, 2, 4, 8, then 16 seconds, and gives up after six crashes in a row, leaving that module down until you fix it.
Events between processes travel through a built-in queue on the same machine, so there is still nothing extra to install; in production, set its `state_dir` under `[tool.modulith.broker_options]` ([DEPLOYMENT.md](https://github.com/jeansossmeier/modupy/blob/main/docs/DEPLOYMENT.md#process-per-module-topology)).

### 4. Spread across machines

Swap the broker, and events travel between hosts:

```toml
[tool.modulith]
topology = "processes"
broker = "redis-streams"   # reads REDIS_URL; pip install 'modupy[redis]'
```

Rather not run Redis?
`broker = "database"` puts the queue in Postgres or MySQL instead: install `modupy[database]` and set `url` under `[tool.modulith.broker_options]` ([Cookbook](https://github.com/jeansossmeier/modupy/blob/main/docs/COOKBOOK.md#use-a-shared-database-broker)).
Delivery is at least once, so listeners must be safe to run twice.
Then place modules on different machines: `modulith k8s-manifest` ([step 6](#6-run-it-in-production)) writes one Deployment per module, or start a single module anywhere with `MODULITH_MODULE=reports MODULITH_APP_PACKAGE=myapp uvicorn modulith._worker:create_app --factory`.

### 5. Split off a service

When a module needs its own deploys, its own team or its own hardware, extract it:

```bash
modulith extract payments --output payments-service
cd payments-service
cp .env.example .env   # then fill in your broker and database settings
docker build -t payments-service .
docker run --env-file .env -p 8000:8000 payments-service
```

This builds on step 4: the rest of the app must run with `topology = "processes"` and a shared broker, which `extract` also reads to pick the service's drivers.
The service gets the module, its contracts, a `pyproject.toml`, a `Dockerfile`, a `README.md` and a `.env.example`.
The rest of the app keeps publishing the same events through the broker, and the new service consumes them. Then delete the module from the main app, because while both run they split its events.
`extract` refuses a module that still reaches into other modules or shares their tables, so the check from step 1 is what makes splitting safe.

### 6. Run it in production

```bash
modulith doctor                             # can it start, do the broker and the outbox answer; exits 1 if not
modulith events --update-schemas            # records every event's fields: commit the file, and verify guards them
modulith k8s-manifest --image myapp:1.0.0   # a Deployment and a Service per module, plus one Ingress
modulith openapi --output openapi.json      # one OpenAPI spec covering every module
```

Events that wait in the outbox or a broker outlive a deploy, so once you commit `.modulith-event-schemas.json`, `modulith verify` fails on a change to an event that those could not survive, and says how to make it safely.

`k8s-manifest` needs the shared broker from [step 4](#4-spread-across-machines).
`k8s-manifest` refuses to replace an existing output file without `--force`; `openapi` replaces an OpenAPI document and refuses any other file.
Install `modupy[otel]` and configure an OpenTelemetry tracer provider, and every publish and every listener call gets a span.

## Already have a codebase?

Adopt modupy one module at a time:

```bash
modulith audit                      # proposes modules and writes MIGRATION.md with a readiness score (--force replaces an existing one)
modulith verify --update-baseline   # accepts today's violations; commit .modulith-baseline.json
modulith verify --mode=ratchet      # from now on, fails only on new violations
```

<<<<<<< HEAD
Keep `strict_boundaries` off while you adopt: it ignores the baseline, so the app refuses to start on the very violations the baseline records.
||||||| 4145127
Keep `strict_boundaries` off while you adopt: with it on, `verify` fails at boot on the very violations the baseline should record.
=======
Keep `strict_boundaries` off while you adopt: the baseline does not apply to it, so the app would not start until every accepted violation is fixed.
>>>>>>> 26ac8f8
[MIGRATION_GUIDE.md](https://github.com/jeansossmeier/modupy/blob/main/MIGRATION_GUIDE.md) walks through the whole move.

## Configuration

Everything lives in `pyproject.toml`, and the defaults need no changes to get started:

```toml
[tool.modulith]
package = "myapp"                                # default: [project].name
outbox = "postgres"                              # default: "memory"
outbox_url = "postgresql+asyncpg://app@db/app"
topology = "processes"                           # default: "single"
broker = "redis-streams"                         # with processes, default "shm" ("database" if a broker url is set)
strict_boundaries = true                         # refuse to boot on any boundary violation

[tool.modulith.workers]
default = 1
reports = 4
```

<<<<<<< HEAD
Every setting directly under `[tool.modulith]` except the `own_process` list can also come from an environment variable, such as `MODULITH_OUTBOX_URL` or `MODULITH_BROKER`.
[API_REFERENCE.md](https://github.com/jeansossmeier/modupy/blob/main/docs/API_REFERENCE.md#configuration) lists the top-level settings and their defaults, [the settings reference](https://github.com/jeansossmeier/modupy/blob/main/modulith/skill/references/configuration.md) every outbox and broker option, [ARCHITECTURE.md](https://github.com/jeansossmeier/modupy/blob/main/docs/ARCHITECTURE.md) explains how settings resolve (§3), outbox retries (§7) and brokers (§8), and [DEPLOYMENT.md](https://github.com/jeansossmeier/modupy/blob/main/docs/DEPLOYMENT.md#actuator-access-_modulith) covers securing the actuator endpoints.
||||||| 4145127
Every setting directly under `[tool.modulith]` can also come from an environment variable, such as `MODULITH_OUTBOX_URL` or `MODULITH_BROKER`.
[API_REFERENCE.md](https://github.com/jeansossmeier/modupy/blob/main/docs/API_REFERENCE.md#configuration) lists every setting and its default, [ARCHITECTURE.md](https://github.com/jeansossmeier/modupy/blob/main/docs/ARCHITECTURE.md) explains how settings resolve (§3), outbox retries (§7) and brokers (§8), and [DEPLOYMENT.md](https://github.com/jeansossmeier/modupy/blob/main/docs/DEPLOYMENT.md#actuator-access-_modulith) covers securing the actuator endpoints.
=======
Every single-value setting under `[tool.modulith]` can also come from an environment variable, such as `MODULITH_OUTBOX_URL` or `MODULITH_BROKER`. `own_process` and the tables (`outbox_options`, `broker_options`, `workers`, `subscriptions`) come from `pyproject.toml` only. A misspelled variable or broker option changes nothing, so modupy logs a warning that names it and the nearest real one.
[API_REFERENCE.md](https://github.com/jeansossmeier/modupy/blob/main/docs/API_REFERENCE.md#configuration) lists every setting and its default, [ARCHITECTURE.md](https://github.com/jeansossmeier/modupy/blob/main/docs/ARCHITECTURE.md) explains how settings resolve (§3), outbox retries (§7) and brokers (§8), and [DEPLOYMENT.md](https://github.com/jeansossmeier/modupy/blob/main/docs/DEPLOYMENT.md#actuator-access-_modulith) covers securing the actuator endpoints.
>>>>>>> 26ac8f8

## CLI

| Command | What it does | When you use it |
|---|---|---|
<<<<<<< HEAD
| `modulith init myapp` | writes the quickstart project, with its tests, a `.gitignore` and the AI skill, into a new `myapp` directory, or with `.` into the current one; `--empty` without the sample modules, `--install` with a ready `.venv`, `--ci github` with a CI workflow | starting a project |
| `modulith add module billing` | adds a module with a router and its test, and mounts the router in `main.py` | growing a project |
| `modulith skill install` | copies the modupy skill for AI coding assistants into `.claude/skills` and `.agents/skills` | starting a project, and after each upgrade |
<<<<<<< HEAD
| `modulith dev myapp.main:app` | runs with auto-reload and prints, at startup, boundary warnings and the listeners nothing imports | local development |
||||||| 4145127
| `modulith dev myapp.main:app` | runs with auto-reload and prints boundary warnings at startup | local development |
=======
| `modulith dev myapp.main:app` | runs with auto-reload, also with `--topology processes`, prints boundary warnings at startup, and one line per published event: which listeners ran, how long they took, what failed (`--no-events` turns that off) | local development |
>>>>>>> 26ac8f8
||||||| 26ac8f8
| `modulith init myapp` | writes the quickstart project, with its tests, a `.gitignore` and the AI skill, into a new `myapp` directory, or with `.` into the current one; `--empty` without the sample modules, `--install` with a ready `.venv`, `--ci github` with a CI workflow | starting a project |
| `modulith add module billing` | adds a module with a router and its test, and mounts the router in `main.py` | growing a project |
| `modulith skill install` | copies the modupy skill for AI coding assistants into `.claude/skills` and `.agents/skills` | starting a project, and after each upgrade |
| `modulith dev myapp.main:app` | runs with auto-reload, also with `--topology processes`, prints boundary warnings at startup, and one line per published event: which listeners ran, how long they took, what failed (`--no-events` turns that off) | local development |
=======
| `modulith init myapp` | writes the quickstart project into a new directory | starting a project |
| `modulith add module billing` | adds a module with a router and a test, and mounts it in `main.py` | growing a project |
| `modulith skill install` | gives AI coding assistants the modupy skill | once, and after each upgrade |
| `modulith dev myapp.main:app` | runs with auto-reload and prints one line per event | local development |
| `modulith events` | shows who publishes each event, who listens, and what is not connected; name an event or a module to see only that | finding your way, before changing an event |
| `modulith events --update-schemas` | records the fields of every event, so `verify` can guard them | once you use the outbox or a broker |
| `modulith info` | shows the detected package, modules and settings | finding your way |
| `modulith verify` | checks module boundaries, listeners nothing imports and recorded events | CI, and AI agents |
| `modulith doctor` | says whether the app can start, the broker and the outbox answer, and how healthy both are | before a deploy, in incidents |
>>>>>>> 081e4a9
| `modulith run myapp.main:app` | runs for production; add `--topology processes` for one process per module | deploying |
<<<<<<< HEAD
| `modulith verify` | checks module boundaries, says how many modules and files it read, and exits 1 on a violation or when it finds no module; `--json` for scripts | CI, and AI agents |
| `modulith info` | shows the detected package, modules and settings; `--json` for scripts | finding your way |
| `modulith events` | shows who publishes each event, who listens to it, and what is not connected; name an event or a module to see only that, or add `--json` | finding your way, and before you change an event |
| `modulith events --update-schemas` | records every event's fields in `.modulith-schemas.json`; commit it, and `verify` fails on a change that events already stored cannot survive | once you use the outbox or a broker |
| `modulith docs` | writes Mermaid diagrams and a page per module to `docs/modulith`, drawn from the events and imports in the code | onboarding |
| `modulith doctor` | says whether `modulith run` can start with this configuration, whether the broker and the outbox database answer, and how healthy the boundaries and events are; `--json` for scripts | before a deploy, in reviews and incidents |
| `modulith migrate` | creates the outbox and database-broker tables | deploying |
<<<<<<< HEAD
| `modulith outbox status` | counts incomplete, completed and dead-lettered events, and incomplete ones whose listener no module registers any more | operations |
||||||| 4145127
| `modulith outbox status` | counts incomplete, completed and dead-lettered events | operations |
=======
||||||| 26ac8f8
| `modulith verify` | checks module boundaries, says how many modules and files it read, and exits 1 on a violation or when it finds no module; `--json` for scripts | CI, and AI agents |
| `modulith info` | shows the detected package, modules and settings; `--json` for scripts | finding your way |
| `modulith events` | shows who publishes each event, who listens to it, and what is not connected; name an event or a module to see only that, or add `--json` | finding your way, and before you change an event |
| `modulith events --update-schemas` | records every event's fields in `.modulith-schemas.json`; commit it, and `verify` fails on a change that events already stored cannot survive | once you use the outbox or a broker |
| `modulith docs` | writes Mermaid diagrams and a page per module to `docs/modulith`, drawn from the events and imports in the code | onboarding |
| `modulith doctor` | says whether `modulith run` can start with this configuration, whether the broker and the outbox database answer, and how healthy the boundaries and events are; `--json` for scripts | before a deploy, in reviews and incidents |
| `modulith migrate` | creates the outbox and database-broker tables | deploying |
=======
| `modulith migrate` | creates or updates the outbox and database-broker tables | deploying, and after each upgrade |
| `modulith outbox log [text]` | shows what happened to recent events, or to those of one order, event or listener | support and incidents |
>>>>>>> 081e4a9
| `modulith outbox status` | counts incomplete, completed and dead-lettered events | operations |
<<<<<<< HEAD
| `modulith outbox log [text]` | shows what happened to recent events, or to those about one order id, event or listener: delivered, pending, failing or dead-lettered, with the last error | support and incidents |
>>>>>>> 26ac8f8
| `modulith outbox failing` | lists events that are failing but not yet dead-lettered, with their last error and next retry time | incidents |
<<<<<<< HEAD
| `modulith outbox dead-letter` | lists dead-lettered events, or replays them with `--retry-all` | incidents |
| `modulith broker dead-letter` | lists dead-lettered broker deliveries, or resubmits them with `--retry-all` (database, shm and redis-streams brokers; redis-streams resubmits only targets with one consumer group, and only while the entries its consumers have not read and acknowledged stay within half of `max_stream_len`, 1000 and, where Redis must copy them to count them, 4 MiB, exiting 1 when it leaves some: run it again once they catch up; a burst of new events larger than the rest of the stream still trims unread re-adds) | incidents |
||||||| 4145127
| `modulith outbox dead-letter` | lists dead-lettered events, or replays them with `--retry-all` | incidents |
| `modulith broker dead-letter` | lists dead-lettered broker deliveries, or resubmits them with `--retry-all` (database, shm and redis-streams brokers; redis-streams resubmits only targets with one consumer group) | incidents |
=======
| `modulith outbox dead-letter` | lists dead-lettered events, or replays them with `--retry-all` and says how each went; `--event` and `--listener` narrow both | incidents |
| `modulith broker dead-letter` | lists dead-lettered broker deliveries, or resubmits them with `--retry-all` (database, shm and redis-streams brokers; redis-streams resubmits only targets with one consumer group); `--json` for scripts | incidents |
>>>>>>> 26ac8f8
||||||| 26ac8f8
| `modulith outbox log [text]` | shows what happened to recent events, or to those about one order id, event or listener: delivered, pending, failing or dead-lettered, with the last error | support and incidents |
| `modulith outbox failing` | lists events that are failing but not yet dead-lettered, with their last error and next retry time | incidents |
| `modulith outbox dead-letter` | lists dead-lettered events, or replays them with `--retry-all` and says how each went; `--event` and `--listener` narrow both | incidents |
| `modulith broker dead-letter` | lists dead-lettered broker deliveries, or resubmits them with `--retry-all` (database, shm and redis-streams brokers; redis-streams resubmits only targets with one consumer group); `--json` for scripts | incidents |
=======
| `modulith outbox failing` | lists events still being retried, with their last error | incidents |
| `modulith outbox dead-letter` | lists the events whose listeners gave up; `--retry-all` replays them, `--event` and `--listener` narrow it | incidents |
| `modulith outbox retry <id>` | retries one publication now | incidents |
| `modulith outbox purge --older-than 30d` | deletes old completed rows | maintenance |
| `modulith broker dead-letter` | the same for deliveries a broker gave up on | incidents |
>>>>>>> 081e4a9
| `modulith broker drop-group <group>` | removes a retired module's consumer group | operations |
| `modulith docs` | draws your modules and events as Mermaid diagrams in `docs/modulith` | onboarding |
| `modulith extract <module>` | turns one module into a standalone service | splitting a service off |
| `modulith k8s-manifest` | writes Kubernetes manifests, one Deployment per module | deploying |
| `modulith openapi` | merges every module's API into one OpenAPI file | API portals and clients |
| `modulith audit` | proposes modules for an existing codebase | adopting modupy |

<<<<<<< HEAD
Commands that inspect your modules find your package through `[tool.modulith].package`, else `[project].name`, next to `pyproject.toml` or in `src/` there.
`disabled_rules = ["use-contracts"]` under `[tool.modulith.verify]` turns off boundary rules by their rule name, whether a built-in rule or one a plugin contributes, in `verify`, `doctor` and the `strict_boundaries` startup check; `parse-error` cannot be turned off.
`# modulith: ignore[<rule>]` at the end of a line turns one rule off for that line, in the same three places.
Every command except `init`, `add module`, `skill install`, `audit` and `migrate` imports your modules, `verify` included, so run them only on code you trust and where your app's dependencies are installed.
<<<<<<< HEAD
`modulith dev` and `modulith run` take `--log-level` (default `info`) for the supervisor and every worker, your own modules' loggers included unless your package configures logging itself; in one process they hand over to uvicorn, so modupy's startup banner shows only if your app configures logging, as `myapp/main.py` does.
With `strict_boundaries = true`, `run --topology processes` and `dev --topology=processes` refuse to start on warnings too, while `verify` still needs `--fail-on-warnings` for that; a single-process `run` fails when the app first boots modupy, and single-process `modulith dev` stays warn-only by design.
||||||| 4145127
`modulith dev` and `modulith run` take `--log-level` (default `info`) for the supervisor and every worker; in one process they hand over to uvicorn, so modupy's startup banner shows only if your app configures logging, as `myapp/main.py` does.
With `strict_boundaries = true`, `verify`, `run --topology processes` and `dev --topology=processes` fail on warnings too; a single-process `run` fails when the app first boots modupy, and single-process `modulith dev` stays warn-only by design.
=======
`modulith dev` and `modulith run` take `--log-level` (default `info`) for the supervisor and every worker; in one process they hand over to uvicorn, so modupy's startup banner shows only if your app configures logging, as `myapp/main.py` does.
With `strict_boundaries = true`, `run --topology processes`, `dev --topology=processes` and `info` fail on warnings too; a single-process `run` fails when the app first boots modupy, and single-process `modulith dev` stays warn-only by design.
`verify` exits 0 on warnings either way: add `--fail-on-warnings` in CI.
>>>>>>> 26ac8f8
Exit codes: 0 for success, 1 for violations or bad input, 2 for an internal error or a CLI usage error.
||||||| 26ac8f8
Commands that inspect your modules find your package through `[tool.modulith].package`, else `[project].name`.
`disabled_rules = ["use-contracts"]` under `[tool.modulith.verify]` turns off boundary rules by their rule name, whether a built-in rule or one a plugin contributes, in `verify`, `doctor` and the `strict_boundaries` startup check; `parse-error` cannot be turned off.
`# modulith: ignore[<rule>]` at the end of a line turns one rule off for that line, in the same three places.
Every command except `init`, `add module`, `skill install`, `audit` and `migrate` imports your modules, `verify` included, so run them only on code you trust and where your app's dependencies are installed.
`modulith dev` and `modulith run` take `--log-level` (default `info`) for the supervisor and every worker; in one process they hand over to uvicorn, so modupy's startup banner shows only if your app configures logging, as `myapp/main.py` does.
With `strict_boundaries = true`, `run --topology processes`, `dev --topology=processes` and `info` fail on warnings too; a single-process `run` fails when the app first boots modupy, and single-process `modulith dev` stays warn-only by design.
`verify` exits 0 on warnings either way: add `--fail-on-warnings` in CI.
Exit codes: 0 for success, 1 for violations or bad input, 2 for an internal error or a CLI usage error.
=======
`modulith <command> --help` lists every option.

- **For scripts**, `verify`, `doctor`, `info`, `events` and the lists of `outbox` and `broker` take `--json`: one JSON document on stdout, notes on stderr.
- **Exit codes** are 0 for success, 1 for violations or bad input, and 2 for an internal error or a mistyped option. Warnings pass; `verify --fail-on-warnings` fails on them too.
- **Commands import your modules**, except `init`, `add module`, `skill install`, `audit` and `migrate`, so run them on code you trust, where your app's dependencies are installed.
- **To turn a rule off**, end the line with `# modulith: ignore[<rule>]`, or list it in `disabled_rules` under `[tool.modulith.verify]` for the whole project.
>>>>>>> 081e4a9

## Examples

CI runs every command in every example's README exactly as written, from a fresh install of the built package.

| Example | Size | What it shows |
|---|---|---|
| [`quickstart`](https://github.com/jeansossmeier/modupy/tree/main/examples/quickstart) | small: 3 modules | the code above, in one process and in one process per module |
| [`demo_app`](https://github.com/jeansossmeier/modupy/tree/main/examples/demo_app) | mid: a shop with a database | the durable outbox on SQLite, `modulith migrate`, a scaled module, then Postgres and Redis |
| [`marketplace`](https://github.com/jeansossmeier/modupy/tree/main/examples/marketplace) | large: 7 modules | a payment saga that undoes itself on failure, dead-letter recovery, a team boundary rule shipped as a plugin, tracing, Kubernetes and extracting a service |
| [`agent_desk`](https://github.com/jeansossmeier/modupy/tree/main/examples/agent_desk) | mid: a help desk with a LangGraph agent | the agent in a process of its own while the rest share one, a listener timeout, and a benchmark of the API while the agent hangs, blocks or crashes |
| [`ai_studio`](https://github.com/jeansossmeier/modupy/tree/main/examples/ai_studio) | mid: a shop's reviews with three AI modules | a local moderation model in its own process, a LangGraph agent and a summary route under timeouts, and moderation crashing while the rest keep answering |

Single-file plugin examples: [a verifier rule](https://github.com/jeansossmeier/modupy/blob/main/examples/naming_convention_verifier.py), [a Redis Streams broker](https://github.com/jeansossmeier/modupy/blob/main/examples/redis_streams_broker.py) and [a storage serializer](https://github.com/jeansossmeier/modupy/blob/main/examples/versioned_json_serializer.py).

## Is modupy right for you?

It fits teams of roughly 3 to 15 engineers building a Python product, often B2B SaaS, who want to put off microservices for as long as possible without painting themselves into a corner.
If that is not you, it may not be the right fit; [SPEC.md](https://github.com/jeansossmeier/modupy/blob/main/SPEC.md) Part II explains who it is for.

| | modupy | FastAPI + folders | FastAPI + Celery + import-linter | Microservices |
|---|---|---|---|---|
| Module boundaries | ✓ enforced | ✗ convention only | ✓ enforced by import-linter | ✓ enforced by the network |
| Events between modules | ✓ in-process or through a broker | ✗ do it yourself | ✓ Celery | ✓ broker only |
| Transactional outbox | ✓ built in | ✗ do it yourself | ✗ do it yourself | ✗ do it yourself, per service |
| One process per module | ✓ one flag | ✗ | ✗ Celery workers split by task queue, not by module | n/a, already separate |
| Split a module into a service | ✓ `modulith extract` | ✗ by hand | ✗ by hand | n/a, already separate |
| Adopting on an existing codebase | ✓ baseline and ratchet | n/a | ✓ | ✗ a rewrite |
| Operational complexity | low in one process; process mode adds a supervisor and a reverse proxy | lowest | medium | highest |

[tach](https://github.com/gauge-sh/tach) and [import-linter](https://github.com/seddonym/import-linter) enforce import boundaries as a lint step or in CI (`tach check`, `lint-imports`), with no events, outbox, runtime or extraction.
Pick one of them when import rules are all you need.
`modulith verify` covers boundaries too, and modupy adds the runtime pieces: events, the outbox, one process per module and `modulith extract`.

modupy is inspired by [Spring Modulith](https://spring.io/projects/spring-modulith).

## Status

modupy is a **pre-1.0 alpha**: breaking changes may land in 0.x minor releases, and each one is listed in [CHANGELOG.md](https://github.com/jeansossmeier/modupy/blob/main/CHANGELOG.md).
The core, the transactional outbox, the tooling and the process-per-module runtime are code-complete and pass `pytest`, `mypy --strict` and `ruff`; more adapters follow after 1.0, as users ask for them ([ROADMAP.md](https://github.com/jeansossmeier/modupy/blob/main/ROADMAP.md)).
Every pull request and every push to `main` runs more than 5,000 hermetic tests on Python 3.11, 3.12, 3.13 and 3.14 (Linux, with the SHM broker also on macOS and Windows), plus more than 300 integration tests against real Postgres, MySQL and Redis containers, which include every example README run from the built wheel.
[STABILITY.md](https://github.com/jeansossmeier/modupy/blob/main/docs/STABILITY.md) states what stays stable across 0.x releases.

## Documentation

- [SPEC.md](https://github.com/jeansossmeier/modupy/blob/main/SPEC.md): the design document, with the reasoning behind modupy's design; where it and the code disagree, the code and docs/STABILITY.md are right
- [docs/ARCHITECTURE.md](https://github.com/jeansossmeier/modupy/blob/main/docs/ARCHITECTURE.md): how modupy works inside, from the runtime and plugins to the outbox, cross-process delivery and the verifier
- [docs/COOKBOOK.md](https://github.com/jeansossmeier/modupy/blob/main/docs/COOKBOOK.md): step-by-step recipes for common jobs
- [docs/DEPLOYMENT.md](https://github.com/jeansossmeier/modupy/blob/main/docs/DEPLOYMENT.md): Docker and Kubernetes, scaling, health probes and operations
- [docs/API_REFERENCE.md](https://github.com/jeansossmeier/modupy/blob/main/docs/API_REFERENCE.md): the public API, generated from docstrings
- [docs/STABILITY.md](https://github.com/jeansossmeier/modupy/blob/main/docs/STABILITY.md): what is guaranteed across 0.x releases
- [MIGRATION_GUIDE.md](https://github.com/jeansossmeier/modupy/blob/main/MIGRATION_GUIDE.md): adopting modupy in an existing codebase, and upgrading from an older modupy
- [ROADMAP.md](https://github.com/jeansossmeier/modupy/blob/main/ROADMAP.md): what comes next
- [CHANGELOG.md](https://github.com/jeansossmeier/modupy/blob/main/CHANGELOG.md): what changed in each release; to upgrade, start with its [Upgrade notes](https://github.com/jeansossmeier/modupy/blob/main/CHANGELOG.md#upgrade-notes)

## Contributing

The design is opinionated, so please read [SPEC.md](https://github.com/jeansossmeier/modupy/blob/main/SPEC.md) before opening a large PR.
The plugin contract (13 hookspecs, 5 protocols) is the most stable part of the project: additions are easy, and signature changes need strong justification.
Development setup and both test suites, the hermetic default and the Docker-backed integration suite, are in [CONTRIBUTING.md](https://github.com/jeansossmeier/modupy/blob/main/CONTRIBUTING.md).

## License

Copyright 2026 Jean Sossmeier. Apache-2.0, see [LICENSE](https://github.com/jeansossmeier/modupy/blob/main/LICENSE).
