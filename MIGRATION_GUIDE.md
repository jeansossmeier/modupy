# Migration Guide

> How to adopt modupy (which installs the `modulith` package) on an
> existing FastAPI application. The path matters because brownfield is
> where most adoption happens; greenfield is rare.

This guide assumes you have a FastAPI app of moderate size (50k-200k
lines), structured as folders without enforced boundaries, with at
least some database access via SQLAlchemy. Synchronous SQLAlchemy sessions and
`def` routes are fine: `publish_sync()` publishes from them, and the outbox
saves the event in the sync session's own transaction. Django projects are
outside the audience modupy is built for (SPEC.md, "Who This Is Not For");
[When modupy is the wrong choice](#when-modupy-is-the-wrong-choice) lists the
other reasons to skip it.

The migration has seven steps. Steps 1-3 are mandatory for any
modupy adoption. Steps 4-5 are optional but recommended — they are
where the payoff is (events, then the transactional outbox). Steps 6-7
are optional and gated on real need.

Already on modupy? Go to [Upgrading modupy](#upgrading-modupy).

- [Step 1 — Install and audit](#step-1--install-and-audit)
- [Step 2 — Restructure files](#step-2--restructure-files)
- [Step 3 — Generate baseline and add CI verification](#step-3--generate-baseline-and-add-ci-verification)
- [Step 4 — Migrate to events](#step-4--migrate-to-events-incremental-optional-but-recommended)
- [Step 5 — Enable the transactional outbox](#step-5--enable-the-transactional-outbox-durable-at-least-once-delivery)
- [Step 6 — Process-per-module](#step-6-optional--process-per-module-when-one-module-needs-more-cpu)
- [Step 7 — True microservice extraction](#step-7-optional--true-microservice-extraction)
- [Common pitfalls](#common-pitfalls) and [when modupy is the wrong choice](#when-modupy-is-the-wrong-choice)
- [Upgrading modupy](#upgrading-modupy) and [getting help](#getting-help)

---

## Step 1 — Install and audit

```bash
uv add 'modupy[fastapi,cli]'   # or: pip install 'modupy[fastapi,cli]'
```

The `cli` extra brings the `modulith` command, and `fastapi` what it needs to
serve one process per module later on; `modupy` alone is only the library. Then
name your package, the one you import, in `pyproject.toml`:

```toml
[tool.modulith]
package = "app"
```

Without it the commands look for a package named like `[project] name`, and in
a project called `shop-api` whose code lives in `app/` they stop with
`the application package 'shop_api' failed to import`. If you have no
`pyproject.toml`, create one that holds just this table.

```bash
modulith audit                 # writes MIGRATION.md (--output to change, --force to replace one)
modulith skill install         # optional: teaches your AI coding assistant modupy
```

Do not run `modulith init` here: it writes a new sample project, it does not
add modupy to the code you have.

`modulith audit` reads your codebase non-destructively, writes a Markdown
report and prints a short summary; `--output -` prints the report instead. It
never replaces a file that already exists: when
`MIGRATION.md` (or the `--output` file) is there, it exits with code 1
naming the file and leaves it unchanged, and `--force` replaces it. Run
without a path, it audits your application package: the one
`[tool.modulith] package` names, else `src/` holding one package, else the
one top-level package (`app/`). That package's subpackages are the module
candidates.
Loose-script directories without an `__init__.py` (`tools/`, `bin/`) beside
the package don't count, and tests, docs, scripts, examples, migrations,
virtualenvs, hidden, build and unreadable directories are ignored when it
decides. It prints the directory it chose. Pass a directory
(`modulith audit app`) to audit exactly that directory instead: its
subdirectories become the module candidates, and a file path is rejected
with exit code 1. The report names files relative to the audited directory,
so it can be committed and diffed. The report holds:
- A proposed module structure based on your folder layout
- A list of cross-module imports, and how many of them `modulith verify`
  flags: private names, and types that live outside `contracts`. An import
  of another module's public function is allowed; it is still a tie to cut
  before the two can run apart. Files at the root of the package, such as
  `main.py`, belong to no module and count for nothing
- A list of database tables that multiple parts of the code touch (these
  are your future ownership decisions)
- A "modupy-readiness score" (0-100) based on how much of your
  cross-module communication already goes through indirection. With only
  one module candidate there are no boundaries to measure, so the audit
  warns and reports the score as not applicable. A loose-script directory
  doesn't count as a candidate, and the score is also withheld when every
  import names a package below the audited directory that isn't a
  candidate, such as `modulith audit .` above `src/shopkit`.

Read the report with the team. Argue about the proposed module
boundaries. The audit is a starting point, not a verdict.

**Time-box:** the team should agree on a module structure within 2
hours. If you can't, the modulith pattern probably isn't the right
abstraction for your codebase, or the team isn't aligned on the
domain — neither of which modupy fixes.

## Step 2 — Restructure files

Move files into the proposed structure. **Don't change any logic yet.**

Before:
```
app/
├── views/
│   ├── orders.py
│   ├── inventory.py
│   └── payments.py
├── models/
│   ├── order.py
│   ├── inventory_item.py
│   └── payment.py
└── services/
    ├── order_service.py
    └── ...
```

After:
```
app/
├── contracts/                  # new — for shared event types (created in step 4)
│   ├── __init__.py
│   └── events.py
├── orders/
│   ├── __init__.py
│   ├── api.py                  # was views/orders.py
│   ├── _internal/
│   │   ├── models.py           # was models/order.py
│   │   └── service.py          # was services/order_service.py
│   └── handlers.py             # new — for @listener functions (step 4)
├── inventory/
│   └── ... (same pattern)
├── payments/
│   └── ... (same pattern)
└── main.py
```

Every directory in it needs an `__init__.py`. Imports change shape but the logic is identical. Run your existing test
suite to verify nothing broke. **At this point modupy is doing nothing
yet — you've just reorganized files.**

## Step 3 — Generate baseline and add CI verification

```bash
modulith verify --mode=ratchet --update-baseline
```

This generates `.modulith-baseline.json` containing every existing
boundary violation. The verifier passes them as grandfathered, also after
you move the import, rename its file or reorder its names. Add to your CI:

```yaml
# .github/workflows/ci.yml
- run: modulith verify --mode=ratchet
```

Version 3 of the baseline includes the path to each private import, so
`orders._payments.load` and `orders._customers.load` count separately.
Version 2 baselines still load. Review any new violations before updating
the baseline, and upgrade CI before committing a version 3 file.

Now boundaries are enforced **going forward**: any new error-level violation
fails the build (add `--fail-on-warnings` to fail on warnings too). Existing
violations are tracked but don't block you.

Violations enter the baseline once and leave it as you fix them:

```mermaid
flowchart LR
    A["modulith verify<br>--mode=ratchet<br>--update-baseline"] --> B[".modulith-baseline.json<br>every existing violation"]
    B --> C{"CI on every PR:<br>modulith verify<br>--mode=ratchet"}
    C -->|"a new error"| D["Build fails"]
    C -->|"only baselined ones"| E["Build passes"]
    F["A PR fixes<br>a violation"] --> G["modulith verify<br>--update-baseline<br>rewrites a smaller file"]
    G --> B
```

For one import you decide to keep, write `# modulith: ignore[<rule>]` on its
line instead: it silences that rule there and nowhere else.

This is where modupy starts being useful. The verifier prevents the
common pattern where someone "just imports something quickly" across
module boundaries and the codebase erodes over time. Existing problems
stay; new ones don't.

**Tighten over weeks.** Each PR that fixes a baseline violation
removes it via `--update-baseline` regenerating the file. The diff in
git review shows what got fixed.

## Step 4 — Migrate to events (incremental, optional but recommended)

Pick the first cross-module call that bothers you. Replace it with an
event.

Before, in `orders/_internal/service.py`:
```python
from app.inventory._internal.service import reserve_stock  # cross-module call


async def create_order(customer_id):
    order_id = await persist(...)
    await reserve_stock(order_id)  # tight coupling
    return order_id
```

After:
```python
# app/contracts/events.py
from dataclasses import dataclass

from modulith import event


@event
@dataclass(frozen=True)
class OrderCreated:
    order_id: str
    customer_id: str
```

Keep an empty `app/contracts/__init__.py` beside it, as the Step 2 tree shows.
A folder without an `__init__.py` is not a module, so the contracts rules would
not apply to it; `modulith verify` warns about such a folder (`missing-init`).

```python
# app/orders/_internal/service.py
from app.contracts.events import OrderCreated
from modulith import publish


async def create_order(customer_id):
    order_id = await persist(...)
    await publish(OrderCreated(order_id=order_id, customer_id=customer_id))
    return order_id
```

```python
# app/inventory/handlers.py
from app.contracts.events import OrderCreated
from app.inventory._internal.service import reserve_stock
from modulith import listener


@listener
async def on_order_created(event: OrderCreated) -> None:
    await reserve_stock(event.order_id)
```

```python
# app/inventory/__init__.py
from app.inventory import handlers  # noqa: F401 — registers the @listeners
```

That last import matters: module discovery imports each module *package*
(its `__init__.py`), not every submodule — a `@listener` in `handlers.py`
only registers if the package imports it (or a `_manifest.py` declares it).
`modulith verify` fails on a file with listeners that nothing imports, and
`modulith events` shows which listeners each event reaches.

Solid arrows are imports, dotted arrows are the event at runtime:

```mermaid
flowchart TB
    subgraph before["Before"]
        direction LR
        o1["orders"] -->|"imports reserve_stock<br>a private import"| i1["inventory._internal"]
    end
    subgraph after["After"]
        direction LR
        o2["orders"] -->|"imports OrderCreated"| c["contracts"]
        i2["inventory"] -->|"imports OrderCreated"| c
        o2 -.->|"publishes"| m(["modupy"])
        m -.->|"delivers OrderCreated"| i2
    end
    before ~~~ after
```

Same logic. Different coupling. The orders module no longer knows that
inventory exists; it just announces what happened. **Do this one
cross-module call at a time** — each PR is small and reversible.

After a few migrations:
```bash
modulith doctor
```
shows your "process-split readiness" score climbing. At 80%+ you could
start evaluating a process split, but the percentage is not a release gate:
table-only cross-module coupling produces a warning even when there are no
import or event interactions, and any shared-table dependency still blocks
safe extraction.

## Step 5 — Enable the transactional outbox (durable, at-least-once delivery)

![One commit saves the order and one event_publications row per listener; after the commit each listener runs in the background, and a failing one is retried, then dead-lettered](docs/images/outbox.svg)

When you have real users in production and event loss matters, five things
turn the outbox on:

1. Install the driver for your database.
2. Set `outbox = "postgres"` and `outbox_url` (or `MODULITH_OUTBOX_URL`) under
   `[tool.modulith]`.
3. Run `modulith migrate`.
4. Publish inside a `transaction()` block from `modulith.builtin.outbox`.
5. Call `outbox.start()` and `await outbox.shutdown()` in the app's lifespan,
   after `modulith.bootstrap()`.

The rest of this step shows each one in order. Tuning keys, the raw Alembic
command, Postgres schemas and binding your own store follow under
[More outbox options](#more-outbox-options).

```bash
uv add 'modupy[postgres]'      # MySQL or SQLite: 'modupy[database]'
```

```toml
[tool.modulith]
package = "app"
outbox = "postgres"                                           # the SQL outbox, whatever the database
outbox_url = "postgresql+asyncpg://user:pass@localhost/mydb"  # your business database, or MODULITH_OUTBOX_URL
```

`outbox_url` is the async SQLAlchemy URL of the database your business data
lives in, such as `mysql+aiomysql://...` or `sqlite+aiosqlite:///app.db` for the
other two. With it set, modupy binds the outbox store for you.

Run the packaged schema migration. `modulith migrate` applies it to
`outbox_url`, swapping the async driver for the sync one Alembic runs on, and
prints the target with its user name, password and query masked:

```bash
modulith migrate
```

Pass `--url <sqlalchemy url>` to migrate another database, and a revision
(`modulith migrate <revision>`) to stop short of `head`; it only upgrades, so a
database already past that revision is left as it is, with exit 1. The chain creates the
outbox tables and also the `broker_*` tables of the database broker. It
records its revision in its own `modulith_alembic_version` table, so it can
share a database with your application's Alembic history in `alembic_version`.
Tables that `Base.metadata.create_all` already made keep their rows.

`alembic revision --autogenerate` proposes to drop every table your metadata
does not list, and dropping modupy's tables destroys every undelivered event.
modupy registers an Alembic plugin that takes those drops out of the revision
and logs `Kept modupy's tables: ...`, so your `env.py` needs nothing. Plugins
came with Alembic 1.18, the oldest version the `postgres` and `database` extras
accept. A table of your own that only shares its name with one of modupy's is
still dropped.

`modulith migrate` and `modulith doctor` warn when an Alembic environment in
your project is not protected, and when one of its revisions already drops a
modupy table.

Run `modulith migrate` again after each upgrade of modupy. It does nothing
when the tables are up to date.

Run each transaction in a `transaction()` block, given your SQLAlchemy
sessionmaker. The end of the block commits, before the route returns, and an
exception rolls back the data and its events:

```python
# app/orders/_internal/service.py
from uuid import uuid4

from modulith import publish
from modulith.builtin.outbox import transaction

from app.contracts.events import OrderCreated
from app.database import async_session_maker  # your own sessionmaker
from app.orders._internal.models import Order  # and your own model


async def create_order(customer_id: str) -> str:
    order_id = str(uuid4())
    async with transaction(async_session_maker) as session:
        session.add(Order(id=order_id, customer_id=customer_id))
        await publish(OrderCreated(order_id=order_id, customer_id=customer_id))
    return order_id
```

Put the block in the function, not in a `yield` dependency: FastAPI runs that
teardown after the response is sent, so a commit that fails there still answers
200. Sync SQLAlchemy works the same way, with `with transaction(session_maker)`
and `publish_sync()`: your session writes the event, and it is delivered right
after the commit. Only `outbox_url` names an async driver
(`postgresql+asyncpg://`), which modupy reads the saved events with, beside the
sync one your sessions use. Code that already owns its commit can bind its session
itself with `bind_session`/`unbind_session`; see recipe 6 in
[docs/COOKBOOK.md](docs/COOKBOOK.md).

Start the outbox with your app. If it has a lifespan already, add these calls to it:

```python
# app/main.py
from contextlib import asynccontextmanager

from fastapi import FastAPI
from modulith import bootstrap
from modulith.builtin import outbox


@asynccontextmanager
async def lifespan(app: FastAPI):
    bootstrap()
    outbox.start()
    yield
    await outbox.shutdown()


app = FastAPI(lifespan=lifespan)
```

It belongs in the lifespan, in this order: module-scope
code runs before the server's event loop exists, so `configure()` there cannot
start the retry loop that redelivers rows a crashed process left behind, and
that loop skips every row until bootstrap has run. Keep the outbox table in the
same database as your business data, or the row and your data cannot commit in
one transaction. Under `--topology processes`, `main.py` does not run in
workers. Set `[tool.modulith].outbox_url` (env `MODULITH_OUTBOX_URL`) and
modupy binds the store in every process-topology worker and, while
`auto_discover` is on (the default), in the single-process server and the
`modulith outbox` CLI; without discovery, call `outbox.configure()` yourself. A
worker with a durable `outbox` and no store refuses to start.

From now on events wait in the database across deploys, so record their fields
once with `modulith events --update-schemas` and commit
`.modulith-event-schemas.json`: `modulith verify` then fails on a change to an event
that a saved one could not survive. `modulith outbox log <order id>` shows what
happened to one order, and `modulith doctor` says before a deploy whether the
outbox can work.

If you already record schemas, upgrade CI and your development environment
first. Keep the event definitions unchanged and run

```bash
modulith verify
modulith events --migrate-schemas
git diff -- .modulith-event-schemas.json
```

Migration leaves the file untouched if it detects a breaking change.
Review warnings before committing the version 3 record. Version 2 cannot
tell you the original order of untagged union members or distinguish a
set from a list. Check representative stored payloads for those cases.
Reserve `--update-schemas` for creating the first record or accepting
changes you have reviewed, including breaking ones.

Now `publish()` calls inside a transaction are atomically persisted.
A crash after the commit does not lose the event. Rolled-back transactions
don't leak ghost events. Listeners are called at-least-once after commit.

**This is the feature that justifies modupy over "FastAPI plus
folders."** Without it, you have a structural pattern. With it, you
have durable, at-least-once delivery.

### More outbox options

The tuning knobs live in `[tool.modulith.outbox_options]`, and the runtime
validates these keys and forwards them to `outbox.configure()` when it binds the
store from `outbox_url`: `claim_strategy`, `claim_lease_seconds`,
`claim_batch_size`, `dead_letter_after_attempts`, `retry_interval_seconds`,
`retry_stale_seconds`, `max_retry_backoff_seconds`, `completion_mode`
(`"update"` keeps history visible; `"delete"` and `"archive"` are the
alternatives) and `renamed_listeners`, which delivers the events saved for a
listener you have since
[renamed or moved](docs/DEPLOYMENT.md#renaming-or-moving-a-listener).
`pool_size`, `max_overflow`, and `pool_pre_ping` configure the connection pool
of the engine it builds. `sqlite_wal = true` switches a SQLite `outbox_url` database to
WAL journal mode, so readers no longer block a commit. It is off by default, is
ignored for other databases, persists in the database file, and cannot be used
on network filesystems. Any other key in the table is rejected at startup. An
application that binds its own store, as the manual wiring below does, passes
the settings of the first list to `outbox.configure()` as keyword arguments.

The raw Alembic command remains the alternative to `modulith migrate`. modupy
ships its alembic config *inside* the installed package (your project needs no
alembic.ini), so point alembic's `-c` at it and supply the database URL via the
`MODULITH_DB_URL` env var (alembic runs on a **sync** driver, e.g.
`postgresql+psycopg://`, even if your app connects with asyncpg):

```bash
MODULITH_DB_URL='postgresql+psycopg://user:pass@localhost/mydb' \
  alembic -c "$(python -c 'import modulith.adapters, pathlib; print(pathlib.Path(modulith.adapters.__file__).parent / "alembic.ini")')" \
  upgrade head
```

(`-x url=...` works instead of the env var; a bare `alembic upgrade head`
fails with "No 'script_location' key found" because there is no
alembic.ini in your project root.)

To put the outbox tables in a Postgres schema named after a module instead of
`public`, pass `modulith migrate --schema <name>`, or add `-x schema=<name>`
(or set `MODULITH_DB_SCHEMA`) to the raw command — Postgres only;
other dialects log a warning and ignore it. This is separate from, but usually
paired with, the database broker's own `broker_options.schema` /
`MODULITH_BROKER_SCHEMA` knob.

With the raw command, Alembic's `-x` is a global option and must precede the
command:

```bash
MODULITH_DB_URL='postgresql+psycopg://user:pass@localhost/mydb' \
  alembic -c "$(python -c 'import modulith.adapters, pathlib; print(pathlib.Path(modulith.adapters.__file__).parent / "alembic.ini")')" \
  -x schema=orders upgrade head
```

Schema names must be portable unquoted SQL identifiers. The same validation
applies to configuration, environment variables, Alembic `-x`, and direct
database-broker construction. Enabling a named schema does not move data: if
`public` already contains modupy tables or Alembic history and the target has
no history, migration stops until you back up, explicitly move and verify the
tables, then rerun it.

To bind your own store or serializer instead of `outbox_url`, call
`outbox.configure()` yourself, at startup:

```python
# app/main.py
from modulith.adapters.postgres_outbox import PostgresPublicationStore
from modulith.builtin import outbox
from modulith.serializers import JsonEventSerializer

from app.contracts.events import OrderCreated  # your event types

# allowed_event_types is JsonEventSerializer's deserialization
# allowlist — recommended in production wherever payloads can originate
# outside the trusted process boundary (a shared outbox table, a broker):
# deserialize() imports the module named in the record's event_type, so
# without an allowlist a forged record can trigger arbitrary-module import.
store = PostgresPublicationStore(engine=async_engine)
outbox.configure(
    store=store,
    serializer=JsonEventSerializer(allowed_event_types=[OrderCreated]),
    completion_mode="update",  # "update" (default) | "delete" | "archive"
)
```

The `transaction()` blocks above are the same either way.

---

## Step 6 (optional) — Process-per-module (when one module needs more CPU)

![modulith run starts a main process holding the proxy on port 8000 and the supervisor, plus one worker process per module, connected by the built-in SHM broker](docs/images/processes.svg)

When a single module starts saturating your one process — typically
reports/analytics modules that do heavy CPU work in Python — promote
it to its own process:

```toml
[tool.modulith]
topology = "processes"

[tool.modulith.workers]
default = 1
reports = 4                     # this module gets 4 worker processes
```

```bash
modulith run app.main:app --topology=processes
```

With no broker or URL/DSN configured, process topology selects the stdlib-only
`shm` broker. If a URL/DSN is present, it infers `database`. An explicit
in-memory broker is a loud `ConfigurationError`, and explicit SHM rejects
SQLAlchemy/network URLs.

The supervisor spawns workers. The reverse proxy routes requests by
URL prefix. Cross-module events flow through the configured broker: an event
whose consumer lives in another worker routes to the broker automatically,
whether or not the publishing module listens to it too. Mark an event
`@externalized(target="scheme:destination")` (from `modulith`) to pin its
destination, or plain `@externalized` to send it whoever listens:

```python
from modulith import event, externalized


@externalized(target="redis-streams:orders.placed")
@event
@dataclass(frozen=True)
class OrderPlaced:
    order_id: str
```

Your routes need a check too, because a worker serves one module package and
never your `main.py`:

- A module with routes re-exports its `router` from `__init__.py`, because a
  module running in its own process serves exactly that `router` under
  `/<module>`. A listener-only module needs none. Without the re-export the
  worker still starts, answers 404 on every `/<module>/...` path, and logs a
  warning.
- Declare each route without the `/<module>` prefix: the worker adds it.
- `main.py` does not run in a worker, so its middleware, its lifespan and
  anything else it sets up are absent there. `modulith run` prints a warning at
  startup for each difference it finds, including routes that become public and
  URLs that stop answering; read them before you send traffic.

A worker runs only the listeners owned by its own module package. Two
listener shapes behave differently:

- A listener registered outside any module import (a plugin or hook) is
  local in every worker. It runs in the worker that publishes its event, and
  not again in the others when that event also crosses the broker.
- A listener in a plain, non-package file such as `myapp/shared.py`, or in
  a namespace folder without `__init__.py` such as `myapp/common/`, belongs
  to the module package whose import first loads that file in each process:
  the innermost module package on the import stack at that moment. Each
  worker decides this on its own, so if two modules each import the file
  directly, both workers run the listener, once each per broker delivery
  (once in all when one of them published the event).
  If your module imports a sibling (`from myapp import orders`) whose import
  loads the file first, your module's own later import of the file does not
  make your worker run it. If your application package's `__init__.py` or
  the contracts package loads the file first, no module owns it and it
  behaves like a plugin listener: every worker runs it. To run such a
  listener in exactly one module's worker, define it inside that module
  package.

Keep listeners inside module packages.

Direct function calls between modules still run, but not where they did. A
worker imports the module it calls, so the function runs in the caller's
worker and sees that process's copy of the other module's in-memory state: a
cache or a counter that the other module's own worker changes never reaches
it. That is what `modulith doctor` measures as process-split readiness. Turn
such calls into events first, or keep the state in your database.

### Local SHM state and durability

The default `shm` adapter is local-host only. SQLite—not the mmap ring—is
authoritative for every publication, delivery, retry, and acknowledgement.
Every successful publish is committed before the ring receives its advisory
sequence hint. `synchronous=NORMAL` survives application, worker, supervisor,
and process restart on the same disk; set `sqlite_synchronous = "FULL"` when
the last commits must survive OS failure or power loss.

Delivery is at-least-once. A crash after a listener returns but before its ack
commits can deliver the event again, so make listeners idempotent. Every
publication, including one every group has acked, is retained for
`orphan_retention_seconds` (default one hour) and replayed to groups that
subscribe before expiry, while the store has room below its publish budget.

Set the paths and limits under `[tool.modulith.broker_options]`:

```toml
[tool.modulith.broker_options]
state_dir = "/private/app-state"
sqlite_path = "broker.db"
hint_path = "broker.hints"
max_payload_bytes = 16777216
max_store_bytes = 1073741824
```

Defaults are absolute, package-namespaced paths in the platform's per-user
state directory (`0700` directories and `0600` files on POSIX).
`max_payload_bytes` defaults to 16 MiB (maximum 1,000,000,000 bytes) and rejects oversized
messages before a publish transaction. `max_store_bytes` defaults to 1 GiB
(maximum 1 TiB) and bounds what publishes add to `broker.db`: publishes are
refused a small consumer reserve below it. Consumer writes can grow the file
past it while they drain work the store already holds, and the `-wal` file is
not counted. A subscribe replay stops short of the publish budget and logs a
WARNING with the group, the target, and the counts of publications it replayed
and skipped. Draining the replayed rows can still take the store past the
budget, as any consumer write can (error text, dead letters, and mark-mode
completions grow rows); publishes are then refused until prune frees pages or
`max_store_bytes` is raised. Environment overrides are
`MODULITH_BROKER_MAX_PAYLOAD_BYTES` and `MODULITH_BROKER_MAX_STORE_BYTES`.

For cross-host delivery, explicitly configure Redis Streams
(`modupy[redis]`) or a networked `database` URL.

---

## Step 7 (optional) — True microservice extraction

When organizational reasons (separate team, separate deployment
cadence, regulatory isolation) demand it, extract a module to its own
service:

1. The contracts module becomes a versioned shared library
2. The module gets its own repo, its own deploy pipeline
3. The remaining monolith publishes to a broker; the new service consumes
4. Database split happens here — usually the hardest part

`modulith extract <module>` scaffolds step 1-3's plumbing — it copies the
module, its contracts and the package-level helpers they import into a
standalone service tree with a generated wheel-buildable `pyproject.toml`,
`Dockerfile`, `.env.example` and `README.md` — but it refuses (exit 1,
overridable with `--force`) when the module still shares a table with
another module, since that's exactly the coupling a process split can't
paper over. It refuses on the same terms when the module itself still breaks
a boundary rule, when it imports another module, or when the shared-table
scan could not parse a file. A baselined violation counts: it would still
break the extracted service. If a `ForeignKey("table.col")` string literal
exists somewhere in your codebase pointing at a table another module owns,
`modulith verify` surfaces it as a `data-ownership` warning; run `modulith
verify --update-baseline` to grandfather existing findings the same way you
would any other ratcheted violation (Step 3). That silences CI only:
`modulith extract` still stops at them, so work through them before
extracting, or pass `--force` and fix them afterwards.

`modulith extract orders` runs these checks, in this order:

```mermaid
flowchart LR
    A["modulith extract orders"] --> B{"Blockers found<br>and no --force?"}
    B -->|"no"| C{"Output and source<br>paths safe?"}
    C -->|"yes"| D["Build in a<br>staging directory"]
    D --> E{"Staged module<br>imports cleanly?"}
    E -->|"yes"| F["Move staging<br>to the output"]
    B -->|"yes"| X["Exit 1"]
    C -->|"no, --force<br>cannot help"| X
    E -->|"no, --force<br>cannot help"| X
```

Extraction checks the listeners loaded by the application entry point as
well as the ones found by module discovery. If only `main.py` imports
`mail.handlers`, move that import into `mail/__init__.py` so the worker
registers the same listeners. Give the service its production broker URL
at deployment time. The generated template leaves it blank.

Extraction imports the configured application and module packages, so run it
only against trusted source. It stages output before publishing it and rejects
non-empty targets, output symlinks, output inside the source package, and
any symlink in the copied source; `--force` does not bypass these path safety
rules. Before publishing, it imports the staged module in a fresh interpreter
and fails if that import fails or loads code from the source tree outside the
extracted service; `--force` does not bypass that check either, so a
module-level import of another module fails even with `--force`. A package
beside the app, such as a sibling library in the same repository, passes that
check when its installed distribution is listed in the source project's
`[project].dependencies`: the extracted service installs it instead of copying it.

modupy doesn't do the database split for you (that's a real data
migration project) but the contracts module, the events, and now
`modulith extract` give you the API boundary and the scaffolding. You're
extracting infrastructure, not code.

---

## Common pitfalls

**"We restructured but the verifier shows hundreds of violations."**
That's expected for a real codebase. Don't try to fix them all in one
PR. Generate the baseline, ratchet, fix one or two per sprint.

**"The outbox is dispatching duplicates."** It's at-least-once
delivery — listeners must be idempotent. The fix is listener-side, not
outbox-side. Use deterministic IDs and `INSERT ... ON CONFLICT DO NOTHING`
patterns or check-then-act with an idempotency key.

**"Sync FastAPI views can't await publish()."** Use `publish_sync()`.
It dispatches on its own background loop, so it works from a sync view or a
script, but it raises `RuntimeError` when called on an event loop's own thread
(use `await publish()` there).
It blocks until dispatch completes, bounded by its `timeout` keyword
(seconds, default 30.0) — on expiry the dispatch is cancelled and the
call raises `TimeoutError`; pass `timeout=None` to disable the bound.
Sync `@listener` functions are also accepted — they run in the event
loop's executor.

**"Tests are flaky after adding modupy."** Request the `modulith_app` fixture
in the flaky tests: it gives each test a fresh modupy runtime and resets it
afterwards. Import your application inside those tests to also give each one a
fresh copy of its modules and their in-memory state; your existing tests can
keep importing it at the top of the file or in `conftest.py`. Any install of modupy registers the pytest plugin, but a fixture
only applies to a test that asks for it. `pip install 'modupy[test]'` adds
pytest and pytest-asyncio.

**"The audit tool's proposed structure looks wrong."** It's a
heuristic. Override it. The point is to start a conversation, not
prescribe a structure. Your team knows your domain.

---

## When modupy is the wrong choice

Skip modupy if:
- You're a solo developer on a small app — you don't have enough
  structural pain for the abstraction to pay off
- You're already on microservices — coming back to a monolith is rare
  and the migration cost would dwarf the benefit
- You cannot add an async database driver (`asyncpg`, `aiomysql`,
  `aiosqlite`) — the outbox reads its table through one, though your own
  sessions and routes may stay sync
- You have no events anywhere yet and aren't willing to introduce them
  — modupy is fundamentally event-driven; without that, you're just
  using folders and getting almost no benefit

If two or more of these apply, modupy is probably architecture for
its own sake. FastAPI plus folders plus discipline goes further than
people give it credit for.

---

## Upgrading modupy

The steps of every release are in the [CHANGELOG](CHANGELOG.md). Start with the
[upgrade checklist](CHANGELOG.md#upgrade-checklist) of the release you upgrade to.
This chapter holds what does not fit there.

### From 0.13.2: event values

Read this if you use the outbox or a broker. An event is written as JSON there,
and a listener gets an object that was built back from it. The JSON of most
events is unchanged, and 0.13.2 and this release read each other's. Three things
are different.

**1. Listeners get real objects in more places.** 0.13.2 rebuilt a `list` or a
`dict` from its annotation, and handed these over as plain JSON:

| Field | 0.13.2 delivered | This release delivers |
|---|---|---|
| `Sequence[Item]`, `Iterable[Item]`, `Mapping[str, Item]` with a dataclass `Item` | dicts, read as `event.lines[0]["price"]` | `Item` objects, read as `event.lines[0].price` |
| `Sequence[Refund \| Charge]` | dicts | `Refund` and `Charge` objects |
| `Mapping[str, Decimal]`, and the values of a `TypedDict` | `"1.50"` | `Decimal("1.50")` |
| `collections.abc.Set[int]` | a list | a `frozenset` |
| a `NamedTuple` | a list | the named tuple |
| `type Money = Annotated[Decimal, "EUR"]` | `"1.50"` | `Decimal("1.50")` |
| `list[int] \| list[str]` holding `["1", "2"]` | `[1, 2]` | `["1", "2"]` |
| `dict[int \| None, str]` with the key `None` | the key `"null"` | the key `None` |
| `int` holding `1.5` | `1` | `1.5` |

Find the listeners that read such a field and change them. To run one listener on
both releases while you deploy, let it accept both forms:

```python
line = event.lines[0]
price = line["price"] if isinstance(line, dict) else line.price
```

A single number, date or `Decimal` in a union below such a type, as in
`Sequence[Decimal | str]`, still arrives as text. Annotate a `list` to keep it.

**2. `publish()` refuses a value that no listener could get back.** It raises
`TypeError` in the code that published the event, and names the field:

```text
cannot JSON-serialize shop.contracts.OrderPaid.customer: it is annotated uuid.UUID | None and holds a value of type str, 'nope', which cannot be read back as uuid.UUID | None. Annotate the type it holds, or convert it before publishing (ValueError: badly formed hexadecimal UUID string)
```

It happens for:

- a value that does not fit its annotation, such as text that is no number in a
  `Decimal` field. On 0.13.2 most of these failed in the listener's process, but
  under `X | None` or in a `Sequence` they arrived as text, so you may not know you
  have them
- an object of a subclass that has no `@dataclass` of its own
  (`class Premium(Plan): pass` in a `Plan` field). Add `@dataclass(frozen=True)` to it
- a `dict` with two keys that become one, such as `"07"` and `"7"` in a `dict[int, X]`,
  or a `date` and its text
- an enum key that the reader would turn into a different member because
  both use the same JSON key, such as `1` and `"1"`
- an event class whose constructor does not take its stored fields, such as a
  pydantic model that only accepts aliases (set `populate_by_name=True`)
- an event that nests lists and dicts more than 200 deep

A value that arrives as another type than it was published, such as a `datetime`
under `Any`, is sent and logs one WARNING that names the field.

**3. A 0.13.2 process does not understand a few new forms.** While both releases
run, a listener that is still on 0.13.2 gets
`{"__modulith_union_type__": "shop.contracts.Charge", "value": {...}}` in place of
the plain dict for a dataclass in `Sequence[Refund | Charge]`, for an object of a
dataclass subclass in `Sequence[Item]`, and for a union behind a `type` alias. So
update the processes that listen before the ones that publish.

#### Check the events that are waiting

Rows and messages that 0.13.2 stored are read as before, except those that hold a
value from the list in point 2: these fail, and become dead letters. One more case
needs a look: 0.13.2 did not record the class of a dataclass in
`Sequence[Refund | Charge]`, so a stored `Charge` arrives as a `Refund` when its
fields fit one.

To check the outbox before you deploy, install this release in a second virtual
environment next to your application's dependencies, and run this script with it
from your project folder. The script reads the outbox without changing any rows.

```python
# check_stored_events.py
import asyncio
import sys

from modulith.serializers import JsonEventSerializer
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

sys.path.insert(0, ".")


async def main(url: str) -> int:
    engine = create_async_engine(url)
    query = text("SELECT id, event_type, payload FROM event_publications WHERE completed_at IS NULL")
    waiting = bad = 0
    try:
        async with engine.connect() as connection, connection.stream(query) as rows:
            async for row_id, event_type, payload in rows:
                waiting += 1
                try:
                    reader = JsonEventSerializer(allowed_event_types={event_type})
                    reader.deserialize(payload, event_type)
                except (Exception, SystemExit) as error:
                    bad += 1
                    print(f"CANNOT READ {row_id}: {error}")
    finally:
        await engine.dispose()
    print(f"{waiting} waiting, {bad} cannot be read")
    return 1 if bad else 0


sys.exit(asyncio.run(main(sys.argv[1])))
```

```bash
python check_stored_events.py postgresql+asyncpg://user:pass@localhost/mydb
```

The checker includes dead letters and exits with status 1 if any row is unreadable.
If it fails, pause publishers and let 0.13.2 finish pending deliveries.
`modulith outbox status` excludes dead letters from `incomplete`. Even at
`incomplete: 0`, inspect `modulith outbox dead-letter` and resolve incompatible
rows with the old version. Rerun the checker and confirm it exits successfully
before you deploy. Check broker backlogs and dead letters separately.

Passing `allowed_event_types={event_type}` lets the checker test field decoding
for each stored class. If your application calls `JsonEventSerializer()` without
`allowed_event_types`, stored classes must also be a `@dataclass` or marked
`@event` (remove `allowed_event_types={event_type}` above to check that too).

### Dictionaries containing union tags

An audit event may copy the exact JSON of a tagged union. When the copy
matches the tag of a parameterized dictionary such as `dict[str, Any]`,
new writers add an outer tag so the reader can preserve the copied one.
Upgrade readers first. For data already stored without that extra tag,
the original intent cannot be recovered. A parameterized dictionary
reads a matching tag as a union value. A bare `dict` preserves the raw
dictionary. Keep the original union annotation until old messages have
drained if you are narrowing a union to a bare dictionary.

### Enum keys in stored events

JSON object keys are strings. If an enum has both `TEXT = "1"` and
`ONE = 1`, older writers could store the same key for either member.
The reader keeps the selection made by release 0.13.2. A development
build that picked the first matching member could read the same row
differently. Compare affected rows with the original business records
before upgrading. A schema refresh cannot recover the missing distinction.
Use unique wire values for keys, including across enums in a union.

### Partials of shared functions

When workers run different versions, an old broker header can name
the helper without naming the file that registered its partial. If the
header omits this worker's package, its independent binding still runs.
This can repeat a shared registration during a rolling upgrade. Keep
listeners idempotent and drain old messages before relying on scoped ids.

If `shop.orders` calls `listener(partial(notify, ...))` for a function
defined in `shop.shared`, new outbox rows name
`shop.orders:shop.shared.notify`. The same applies to registering the
imported function directly, and to partials of a function in orders itself.
A worker with one matching binding can still deliver rows saved as
`shop.shared.notify` unless another current listener owns that id.

The same scoping applies when a plugin installs a partial for a module
in `modulith_after_module_load`. A partial registered by the application
root uses the application package as its prefix, as in
`shop:shop.orders.send`.

Older workers imported every hosted module before loading any manifests.
Workers now load each manifest alongside its module, in discovery order.
If a manifest imports a shared bound method, an old owner prefix may refer
to a different instance. Cohosted workers leave these uncertain rows pending
and may repeat a broker delivery. Check the old registration site before
mapping a row to its shared-file id, such as `shop.shared:shop.contracts.Service.send`.

If billing binds a function defined inside the orders module, its worker
may never load the orders manifest. The unprefixed name could still
identify a current orders listener. A worker without the sibling's
registration inventory leaves that name to its owner. Use an explicit
mapping to the scoped billing id only after confirming which rows belong
to billing and that no current listener uses the old id.

If several modules bind the same function, the old id cannot identify
the intended binding across workers. Drain those rows before upgrading.
If they all belong to one module, you can instead map the old id in
every worker while the rows drain.

```toml
[tool.modulith.outbox_options.renamed_listeners]
"shop.shared.notify" = "shop.orders:shop.shared.notify"
```

### From a release before 0.11.0: sync bound-method listener ids

A sync `def` method registered as a bound method (`listener(Service().on_order)`)
has the same stored outbox listener id as an `async def` method:
`<module package>:<class module>.<ClassName>.<method>`. Before 0.11.0, the
`<module package>:` prefix was missing. That change affected only bound methods.

An outbox row stored under the old, unprefixed id no longer matches any
listener after the upgrade. Deploy the new version with a line that maps each
old id to the new one, and the sweep delivers those rows:

```toml
[tool.modulith.outbox_options.renamed_listeners]
"app.orders.service.Service.on_order" = "app.orders:app.orders.service.Service.on_order"
```

[Renaming or moving a listener](docs/DEPLOYMENT.md#renaming-or-moving-a-listener)
says what happens to such rows without it.

---

## Getting help

- **SPEC.md** — the full design
- **examples/** — reference implementations of plugins and adapters
- **GitHub issues** — for bugs and adoption questions
