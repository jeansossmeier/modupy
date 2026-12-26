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

**Contents**

- [Step 1 — Install and audit](#step-1--install-and-audit)
- [Step 2 — Restructure files](#step-2--restructure-files)
- [Step 3 — Generate baseline and add CI verification](#step-3--generate-baseline-and-add-ci-verification)
- [Step 4 — Migrate to events](#step-4--migrate-to-events-incremental-optional-but-recommended)
- [Step 5 — Enable the transactional outbox](#step-5--enable-the-transactional-outbox-durable-at-least-once-delivery)
- [Step 6 — Process-per-module](#step-6-optional--process-per-module-when-one-module-needs-more-cpu)
- [Step 7 — True microservice extraction](#step-7-optional--true-microservice-extraction)
- [Common pitfalls](#common-pitfalls), [when modupy is the wrong choice](#when-modupy-is-the-wrong-choice), [getting help](#getting-help)
- [Upgrading modupy](#upgrading-modupy) from [0.13.2: event serializer](#upgrading-from-0132-json-event-serializer), [0.13.2: `tests` package](#upgrading-from-0132-a-tests-package-is-no-longer-a-module), [0.13.2: `use-contracts`](#upgrading-from-0132-shapes-use-contracts-no-longer-flags), [before 0.11.0](#upgrading-to-0110-sync-bound-method-listener-ids)

---

## Step 1 — Install and audit

```bash
uv add 'modupy[fastapi,cli]'   # or: pip install 'modupy[fastapi,cli]'
```

<<<<<<< HEAD
(The `cli` extra installs the `modulith` command's dependencies; the bare
<<<<<<< HEAD
`modupy` package is import-only. Don't shell-redirect stdout onto
`MIGRATION.md` — the command already writes the full report there and
echoes a short summary to stdout, so a redirect onto the same file
corrupts the report it just wrote.)
||||||| 4145127
`modulith` package is import-only. Don't shell-redirect stdout onto
`MIGRATION.md` — the command already writes the full report there and
echoes a short summary to stdout, so a redirect onto the same file
corrupts the report it just wrote.)
=======
`modulith` package is import-only. The command writes the report to the
file itself and prints a short summary; `--output -` prints the report
instead.)
>>>>>>> 26ac8f8
||||||| 26ac8f8
(The `cli` extra installs the `modulith` command's dependencies; the bare
`modulith` package is import-only. The command writes the report to the
file itself and prints a short summary; `--output -` prints the report
instead.)
=======
The `cli` extra brings the `modulith` command, and `fastapi` what it needs to
serve one process per module later on; `modupy` alone is only the library. Then
name your package, the one you import, in `pyproject.toml`:
>>>>>>> 081e4a9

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
<<<<<<< HEAD
from the project root without a path, it audits your
application package: the one `[tool.modulith] package` names, else `src/`
holding one package, otherwise the one top-level package (`app/`), and that
package's subpackages are the module candidates.
||||||| 4145127
from the project root without a path, it audits your
application package: `src/` holding one package, otherwise the one top-level
package (`app/`), and that package's subpackages are the module candidates.
=======
without a path, it audits your application package: the one
`[tool.modulith] package` names, else `src/` holding one package, else the
one top-level package (`app/`). That package's subpackages are the module
candidates.
>>>>>>> 26ac8f8
Loose-script directories without an `__init__.py` (`tools/`, `bin/`) beside
the package don't count, and tests, docs, scripts, examples, migrations,
virtualenvs, hidden, build and unreadable directories are ignored when it
decides. It prints the directory it chose. Pass a directory
(`modulith audit app`) to audit exactly that directory instead: its
subdirectories become the module candidates, and a file path is rejected
with exit code 1. As in `modulith verify`, files directly in the audited
directory (`main.py`) belong to no module, so their imports are not listed,
and a `tests/` directory inside a module is checked as part of it. A
`tests/` directory directly in the audited directory is skipped, a package
too: `myapp/tests/` is test code, not a module, for discovery and
`modulith verify` as well. The report
names files relative to the audited directory, so it can be committed and
diffed. The report holds:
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

If your package has another name than `[project] name`, tell modupy first:

```toml
# pyproject.toml
[tool.modulith]
package = "app"
```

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
<<<<<<< HEAD
(`modulith migrate <revision>`) to stop short of `head`. It only upgrades: on a
database already past that revision it changes nothing and says so. The chain
creates the outbox tables and also the `broker_*` tables of the database
broker. It records its revision in its own `modulith_alembic_version` table, so
it can share a database with your application's Alembic history in
`alembic_version`.
||||||| 4145127
(`modulith migrate <revision>`) to stop short of `head`. The chain creates the
outbox tables and also the `broker_*` tables of the database broker. The chain
records its revision in its own `modulith_alembic_version` table, so it can
share a database with your application's Alembic history in `alembic_version`.
=======
(`modulith migrate <revision>`) to stop short of `head`; it only upgrades, so a
database already past that revision is left as it is, with exit 1. The chain creates the
outbox tables and also the `broker_*` tables of the database broker. The chain
records its revision in its own `modulith_alembic_version` table, so it can
share a database with your application's Alembic history in `alembic_version`.
>>>>>>> 26ac8f8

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

On MySQL and MariaDB, run `modulith migrate` again after upgrading modupy if
you already have the outbox tables. Revision `0009` widens their timestamp
columns from `DATETIME` to `DATETIME(6)`; before it, those servers stored the
outbox timestamps in whole seconds and rounded a fraction up or down.
On SQLite, run `modulith migrate` too: revision `0010` adds two indexes over the
incomplete outbox rows, without which every page of `outbox failing` and
`outbox dead-letter` reads the completed rows too, and the last page the whole
table. A table `create_all` makes from this release on has them already; one
it made before needs `modulith migrate` as well. Postgres needs no change.
Going back to 0.13.2 after that takes one SQL statement if you run its
`modulith migrate`; see **Rolling back to 0.13.2** in
[docs/DEPLOYMENT.md](docs/DEPLOYMENT.md#durable-single-process-outbox-pattern).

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
`pool_size` and `max_overflow` size the connection pool of the engine it
builds. `sqlite_wal = true` switches a SQLite `outbox_url` database to
WAL journal mode, so readers no longer block a commit. It is off by default, is
ignored for other databases, persists in the database file, and cannot be used
<<<<<<< HEAD
on network filesystems. Any other key in the table is rejected at startup with
a `ConfigurationError` that lists the valid keys and suggests the closest one. An application that
binds its own store, as the manual wiring below does, passes these settings to
`outbox.configure()` as keyword arguments.
||||||| 4145127
on network filesystems. Any other key in the table is accepted and ignored. An
application that binds its own store, as the manual wiring below does, passes
these settings to `outbox.configure()` as keyword arguments.
=======
on network filesystems. Any other key in the table is rejected at startup. An
application that binds its own store, as the manual wiring below does, passes
the settings of the first list to `outbox.configure()` as keyword arguments.
>>>>>>> 26ac8f8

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

<<<<<<< HEAD
||||||| 26ac8f8
### Upgrading to 0.11.0: sync bound-method listener ids

A sync `def` method registered as a bound method (`listener(Service().on_order)`)
now gets the same stored outbox listener id an `async def` method already had:
`<module package>:<class module>.<ClassName>.<method>`. Before, the
`<module package>:` prefix was missing. Plain functions, callable instances and
`functools.partial` keep their ids.

An outbox row stored under the old, unprefixed id no longer matches any
listener after the upgrade. Drain the outbox first: stop publishing, then let
the retry sweep deliver (or clear) every pending and failed row for such
listeners before you deploy. A row left behind is never delivered to the
method. In a single-process app each sweep logs `no registered listener` and
counts a failed attempt until the row dead-letters (after 10 attempts by
default). In a process-per-module worker the sweep skips the row as belonging
to another worker, so it stays pending with no attempts and no error recorded.

=======
### Upgrading to 0.11.0: sync bound-method listener ids

A sync `def` method registered as a bound method (`listener(Service().on_order)`)
now gets the same stored outbox listener id an `async def` method already had:
`<module package>:<class module>.<ClassName>.<method>`. Before, the
`<module package>:` prefix was missing. Plain functions, callable instances and
`functools.partial` keep their ids.

An outbox row stored under the old, unprefixed id no longer matches any
listener after the upgrade. Deploy the new version with a line that maps each
old id to the new one, and the sweep delivers those rows:

```toml
[tool.modulith.outbox_options.renamed_listeners]
"app.orders.service.Service.on_order" = "app.orders:app.orders.service.Service.on_order"
```

[Renaming or moving a listener](docs/DEPLOYMENT.md#renaming-or-moving-a-listener)
says what happens to such rows without it.

>>>>>>> 081e4a9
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

Direct cross-module function calls you have left still run, but not where
they did. A worker imports the module it calls, so the callee runs inside the
caller's worker, not in the callee module's own worker, and it sees that
process's copy of the callee's in-memory state: a cache or a setting that the
callee's own routes change in its worker never reaches the caller. That is the
cliff `modulith doctor` was warning about. Migrate such calls to events first.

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

### Upgrading to 0.11.0: sync bound-method listener ids

A sync `def` method registered as a bound method (`listener(Service().on_order)`)
now gets the same stored outbox listener id an `async def` method already had:
`<module package>:<class module>.<ClassName>.<method>`. Before, the
`<module package>:` prefix was missing. Plain functions, callable instances and
`functools.partial` keep their ids.

An outbox row stored under the old, unprefixed id no longer matches any
listener after the upgrade. Drain the outbox first: stop publishing, then let
the retry sweep deliver (or clear) every pending and failed row for such
listeners before you deploy. A row left behind is never delivered to the
method. In a single-process app each sweep logs `no registered listener` and
counts a failed attempt until the row dead-letters (after 10 attempts by
default). In a process-per-module worker the sweep skips the row as belonging
to another worker, so it stays pending with no attempts and no error recorded.

### Upgrading from 0.13.2: JSON event serializer

**Find these before upgrading.** `serialize` now raises `TypeError`, naming
the event type and the field, for an event no consumer of this release could
decode, where 0.13.2 wrote it. The publish fails at the producer instead of
the row dead-lettering at every consumer. 0.13.2 consumers delivered these
events to the listener, with the value unchanged:

- In an `Optional[X]` field other than `Optional[int]` or `Optional[float]`,
  a value `X`'s decode rejects: a string that is not a UUID, an ISO
  `datetime` or an ISO `date`, a non-member of an Enum, a dataclass whose
  fields `X`'s dataclass does not take, or a string `int()` rejects in an
  `Optional[list[int]]`. This release decodes `Optional[X]` like `X` (see
  below), so its consumers raise on such a value.
- Inside an abstract collection that names no class but Enums and plain
  types (`Sequence[Status]`, `Sequence[int]`, `Mapping[str, Decimal]`), an
  item, or a `Mapping` key whose key type is no union, that its type's
  decode rejects: a non-member of the Enum, a string `int()` rejects (`1.5`
  or `True` as a `Mapping[int, X]` key), a string that is not a number.
  0.13.2 consumers delivered the parsed JSON; this release decodes such a
  collection like a `list` or `dict` (see below), so its consumers raise on
  it.
- Under a `type` alias of an `Annotated` type (`type Quantity =
  Annotated[int, "units"]`), a value that type's decode rejects. This release
  decodes such a field as the type (see below).
- A dict two of whose keys would arrive as one: two JSON writes as one
  string, such as a `UUID` and its string, an Enum member and its value or a
  `date` and its ISO string, anywhere but directly under `Any` or in a bare
  `dict` field, where 0.13.2 refused them already, and two float `NaN` keys
  (each written `"NaN"`) anywhere; or two the key type
  decodes as one key, such as `"07"` and `"7"` in a `dict[int, X]` (or
  `dict[Optional[int], X]`), `"1.0"` and `"1"` in a
  `dict[float, X]` or `dict[Decimal, X]`, a dashed and an undashed UUID
  string in a `dict[UUID, X]`, or `"01"` and `"1"` in a `dict[int | str, X]`,
  wherever decode reads the key type: in an abstract collection too,
  whatever class it names (a `Mapping[int, X]`, a `Mapping[int, Item]` or
  `Mapping[int, Item | int]` for a dataclass `Item`, a
  `Sequence[dict[int, Item]]`), and in a `TypedDict` (its `dict[int, int]`
  field). Such a dict is still sent only under `Any`, `object` or no
  annotation, or inside an annotated class that is neither a dataclass nor
  a `TypedDict`, where decode reads no key type.
  What 0.13.2 consumers delivered, and what this release's consumers do
  with such a stored row (see below):
  - Two keys JSON wrote as one string: the dict with one entry, the last.
    This release's consumers read the row the same way.
  - Two keys the key type decodes as one, in a concrete `dict` (also inside
    a `list`, a `tuple`, an `Optional`, a union, a dataclass or another
    `dict`): the dict with one of the two entries dropped. This release's
    consumers raise on the row, so it dead-letters: drain such rows before
    upgrading.
  - Two keys the key type decodes as one, inside an abstract collection,
    whatever it names, or a `TypedDict` (a `Mapping`, `MutableMapping`,
    `defaultdict` or `OrderedDict` field, an `Optional` one, a dict inside a
    `Sequence` or `Iterable`, a `Mapping` inside a `dict`, a dataclass or
    `TypedDict` inside a `Sequence`, a `TypedDict` field): both entries, with
    their string keys. This release's consumers deliver the row the same
    way, with a WARNING, also where a union in it holds the dict and its
    other members reject it (`Sequence[dict[int, X] | int]`). Where another
    member takes the dict as it is (`str` in a `Sequence[dict[int, X] | str]`,
    or a `dict[str, X]` member), they deliver it the same way without a
    WARNING, as that member takes any dict the other one rejects.
- In a field declared as a dataclass, or in an item, a value or a
  `TypedDict` key declared as one, a value of a subclass of it that
  `@dataclass` did not decorate itself and that is not marked `@event`,
  itself or through a base (`class Premium(Plan): pass`). 0.13.2 wrote its
  subclass tag and its consumers built it, running the subclass's own code;
  in an abstract collection (`Sequence[Plan]`, `Mapping[str, Plan]`) it wrote
  the dict of its fields and its consumers delivered that dict, and in a
  `TypedDict` its consumers delivered the tagged dict. This release's
  consumers refuse that tag (see below).
  Decorate such a subclass `@dataclass`, which changes neither its tag nor
  its fields, before upgrading consumers, so stored rows keep decoding.
- A string with hour 24 (`"2024-05-06T24:00:00"`) in a `datetime` or `date`
  field, item or key. 0.13.2 consumers on Python 3.14 delivered the next
  midnight and those on 3.11 to 3.13 raised; this release's consumers raise
  on every version (see below).
- An event that nests lists and dicts more than 200 deep, the event's own
  dict counted. `serialize` raises `TypeError` for it, naming the event type
  and the field, or `RecursionError` where encoding it runs out of stack
  first. For a class
  that nests itself, 200 is the event and 199 more below it through an
  `Optional[Node]` field (a dict a level), 99 more through a `list`,
  `Sequence`, `dict` or `Mapping` of it (a list or dict and the node's dict a
  level), and 66 more through a `list` or `Sequence` of `Node | int` (a list,
  the union tag's dict and the node's dict a level). 0.13.2 wrote events as
  deep as its stack went, up to 714
  levels on Python 3.11 (about 495 for most shapes) and 993 on 3.12 to 3.14,
  and its consumers decoded them while their stack lasted, or failed every
  attempt. Decode sets no limit, so a row 0.13.2 wrote deeper still decodes
  on this release while the stack lasts, but the event it decodes to cannot
  be published again. An event 200 deep takes at most 606 frames to encode,
  and 536 to decode on Python 3.11 (405 on 3.12 to 3.14), so a consumer
  decodes it with 350 of the default 1,000 frames used, on any Python
  version and in a process meeting its classes first. A worker hosting
  several modules does not fail the publish of such an event where it sends
  one only in case a module in another process listens (when it is not told
  which events those consume) or to retry a failed listener: it keeps the
  event for its own listeners and logs one WARNING per event type.

Every 0.13.2 consumer already failed to decode these, which are refused too:

- A non-dataclass event whose `__init__` does not accept its stored attributes
  by name. One whose `__init__` takes `**kwargs` is still sent, so pydantic
  events keep working, with field aliases (given `populate_by_name` or
  `validate_by_name`) and with a `cached_property` already read too. A pydantic
  event that only takes its aliases is sent and dead-letters, as in 0.13.2.
- A value its field's type would reject on decode: `Decimal("1.5")` or
  `"abc"` in an `int` field, a non-member in an Enum field, an unparseable
  string or a dict in a `datetime`, `date`, `UUID`, `Decimal`, `int` or
  `float` field, an int, list or bool in a `UUID` field, or a dataclass or
  dict whose fields its declared dataclass does not take.
- A dict key its key type would reject on decode, such as `"a"`, or `True`
  (which JSON writes as `"true"`), in a `dict[int, X]`. Under a union or
  `Optional` key type, a key none of its members decodes (`"abc"` in a
  `dict[Optional[int], X]`) is sent and reaches the listener as its string,
  as in 0.13.2.

Inside an abstract collection that names a class other than an Enum, a
`TypedDict`, an `Optional[int]` or `Optional[float]` field, under `Any`,
`object` or no annotation, or in a dict under an annotated class that is not
a dataclass, which deliver such a value unchanged, it is still sent. A worker
that several modules share fails the publish of such an event when a module
in another process consumes it; it no longer keeps the event for its own
listeners with a WARNING. A publish outside a transaction that the broker
route refuses, or whose payload exceeds the configured `max_payload_bytes`
(`broker_options` or `MODULITH_BROKER_MAX_PAYLOAD_BYTES`), now fails before
any local listener runs, as one inside a transaction did, so a retry does not
repeat a listener's side effects. Two copies still fail after the listeners,
as in 0.13.2: one a broker you build in code with a smaller cap of its own
refuses at the send, and the copy a worker hosting several modules sends only
to retry a failed listener. That copy is encoded before the listeners, but its
target, its size and any error encoding it raised (a `BaseException` such as
`CancelledError` included) are checked only once a listener has failed, so
they fail that publish after the listeners ran, in place of the listener's
error, and never a publish whose listeners all succeed; one the JSON wire
format refuses stays with the worker's listeners, with a WARNING. A
`KeyboardInterrupt` or `SystemExit` raised while encoding it stops the publish
at once, before any listener runs. The broker
copy of a publish outside a transaction is now the event as published: 0.13.2
encoded it after the local listeners ran, so a listener that changed a
mutable event changed what other processes received, in the copy a worker
hosting several modules sends to retry a failed listener too.

Every other event 0.13.2 delivered is still sent, and its bytes are unchanged
wherever 0.13.2 decoded the value back equal. Upgrade consumers before
producers: a few shapes that did not survive the round trip on 0.13.2 are
now written so the new consumer rebuilds them, and a consumer still on 0.13.2
reads them differently:

- A dataclass subclass instance inside an abstract collection (a
  `Sequence[Item]` holding a `SpecialItem`) or under a declared class that is
  not a dataclass (an ABC) now carries the subclass tag that a nested
  dataclass field already used,
  `{"__modulith_union_type__": "<module>.<qualname>", "value": {...}}`. A
  0.13.2 consumer hands its listener that tagged dict instead of the dict of
  fields. A subclass `@dataclass` did not decorate itself and no `@event`
  marks is refused under a declared dataclass (see "Find these before
  upgrading") and still sent untagged under a declared class that is not a
  dataclass, since no consumer builds it from its tag.
- A dataclass in a union inside an abstract collection (a `Charge` in a
  `Sequence[Refund | Charge]` or a `Mapping[str, Refund | Charge]`), and a dict
  in one whose union names a dataclass (`Sequence[Item | dict]`), now carries
  the tag of its member, as in a `list`:
  `{"__modulith_union_type__": "<module>.Charge", "value": {...}}`. A 0.13.2
  consumer hands its listener that tagged dict instead of the dict of fields.
- In a union of members of one class, such as `list[int] | list[str]`, the
  tag names the member the items match, so `["1", "2"]` is tagged
  `list[str]`. A 0.13.2 consumer then decodes it as `["1", "2"]` instead of
  `[1, 2]`, and `["a"]` instead of failing.
- A value under a `type` alias of an `Annotated` union (`type Reply =
  Annotated[Accepted | Refused, "reply"]`) now carries the tag of its member,
  as under the union itself, which 0.13.2 wrote without one. A 0.13.2 consumer
  hands its listener the tagged dict.

Rows already stored decode as before, except:

- A field declared through a `type` alias of an `Annotated` type
  (`type Money = Annotated[Decimal, "EUR"]`) decodes as that type, where 0.13.2
  delivered the parsed JSON (`"1.50"`).
- An abstract collection's elements decode by their annotation
  (`Sequence[Item]` or `Iterable[Item]` as `Item` instances, `Sequence[int]`
  holding `["7"]` as `[7]`, `Mapping[str, Decimal]` or
  `DefaultDict[str, Decimal]` values as `Decimal`, `Set[int]` as a
  `frozenset`), and a `TypedDict` field's values by
  its annotations, where 0.13.2 delivered the parsed JSON. Where the
  annotation names a class other than an Enum, a stored value whose elements
  do not decode that way, such as a subclass 0.13.2 wrote untagged into a
  `Sequence[Base]`, is still delivered as parsed JSON, with one WARNING per
  annotation; any other abstract collection raises on it, like a `list`,
  except on two keys its key type decodes as one (see below).
- A `date` field holding a `datetime`, and an Enum whose member values JSON
  lacks, now decode where 0.13.2 raised.
- A nested subclass tag that two imported subclasses carry now decodes where
  0.13.2 raised `ValueError` ("carried by 2 subclasses"), as the one its
  module binds under its qualname, or else as the only one left after one
  garbage collection. A class `@dataclass(slots=True)` replaced is never
  built, so a `@dataclass(slots=True)` subclass decodes with no gc cycle
  (0.13.2 raised until one ran), also one that something keeps the replaced
  class alive for, where 0.13.2 raised even after a gc cycle: a base that
  keeps a registry of its subclasses, or, on Python before 3.14, a method
  calling zero-arg `super()`. After a redefinition or
  `importlib.reload` the newest class decodes, even for a payload an older
  one wrote (0.13.2 raised even after a gc cycle). Several live classes,
  none bound there (a class a function defines, made twice and both kept),
  still raise.
- A `datetime` or `date` string with hour 24 raises `ValueError` on every
  Python version, so the consumer dead-letters the row, where a 0.13.2
  consumer on Python 3.14 delivered the next midnight (on 3.11 to 3.13 it
  raised too). In a key of a union key type such as `dict[datetime | str, X]`
  it stays its string on every version.
- An `int` field holding `1.5` decodes as `1.5`, where 0.13.2 truncated it to
  `1`, and a fixed-length tuple keeps items past its declared length, where
  0.13.2 dropped them.
- An untagged union value (a row stored before union tags) decodes as a
  member that takes it unchanged before one that would parse it: `int | str`
  keeps `"7"` a string and `list[int] | list[str]` keeps `["1"]`, where 0.13.2
  made them `7` and `[1]`. A `list[str]` value that 0.13.2 tagged `list[int]`
  (it always named the first member of one class) decodes as `["1", "2"]`
  instead of `[1, 2]`. An untagged value no member decodes raises instead of
  reaching the listener raw.
- An untagged union value is built once, as the member decode picks for it
  before it builds any object, though picking can run a class hook such as
  an Enum's `_missing_`. When that member's own `__post_init__` or
  `__init__` refuses it (raises `ValueError`, `TypeError` or
  `ArithmeticError`), no other member is tried, where 0.13.2 built the next
  one. Inside an abstract collection, whose union items 0.13.2 wrote with no
  tag, or a `TypedDict` in a row written without union tags, the
  collection reaches the listener as its parsed JSON, as 0.13.2 delivered
  it, with a WARNING logged once per annotation per process, naming the
  annotation. Anywhere else the consumer raises that error and dead-letters
  the row, whichever writer left the tags out: a row stored before 0.9.0,
  which wrote none (drain such rows on 0.13.2 before upgrading), or one
  written by hand or by another producer.
- A dataclass 0.13.2 wrote as an item of a union inside an abstract collection
  has no tag, so it decodes as the first member its fields fit: a stored
  `Charge(amount)` in a `Sequence[Refund | Charge]` arrives as a `Refund` when
  `Refund`'s other fields have defaults, where 0.13.2 delivered the dict of its
  fields. Declare the member with the fewest fields first, or drain such rows
  on 0.13.2 before upgrading consumers if two members have the same fields.
  Rows this release writes carry the class.
- A value under `Optional[A]` or `A | None`, `A` an alias of a union, in a
  dataclass field or a `list`, `tuple`, `dict` or `TypedDict`, decodes as the
  member its tag names, where 0.13.2 raised `ValueError` ("names no
  member"), so the row dead-lettered, and a `TypedDict` got the tagged dict.
  `serialize` writes the bytes 0.13.2 wrote, so once consumers run this
  release, `modulith outbox retry <event-id>` delivers such dead-lettered
  rows. A 0.13.2 consumer still reads these rows as it did.
- A value under an alias of a union that reaches itself with no container in
  between (`type Hole = Hole | None`) in an abstract collection or a
  `TypedDict`, which 0.13.2 delivered as parsed JSON, raises `RecursionError`
  naming the alias. `serialize` refuses such a value the same way, except a
  few it writes without reading the alias again (`5` under
  `type X = X | int` in a `TypedDict` item), which decode then refuses.
- The `"null"` key of a `dict[Optional[int], X]` (a `None` key, as JSON
  writes it) decodes as `None`, where 0.13.2 delivered the string `"null"`.
- A key a `Decimal` member of a union or `Optional` key type cannot parse
  decodes by the next member, or as `None` for `"null"`, where 0.13.2 raised:
  `"bogus"` in a `dict[Decimal | str, X]` as the string, the `None` key of a
  `dict[Optional[Decimal], X]` as `None`.
- An `Optional[X]` field decodes like an `X` field, and a `Sequence[Status]`
  like a `list[Status]`, so a value the consumer cannot decode, such as an
  Enum value or a nested field it does not know yet, fails to decode, so the
  consumer dead-letters it, instead of reaching the listener as a `str` or
  `dict`. Deploy consumers that know a new Enum member or field before
  producers that send it.
- A concrete `dict` whose keys its key type decodes as one key (`"07"` and
  `"7"` in a `dict[int, X]`, also inside a `list`, a `tuple`, an `Optional`,
  a union, a dataclass or another `dict`) raises `ValueError` naming both,
  so the consumer dead-letters the row, where 0.13.2 delivered the dict with
  one entry dropped. In any abstract collection (a `Mapping[int, X]`, a
  `Sequence[dict[int, X]]`, a `Sequence[dict[int, X] | int]`) or a
  `TypedDict`, such a row is delivered as its parsed JSON, both entries with
  their string keys, as 0.13.2 delivered it, with one WARNING per
  annotation; where a union member there takes the dict as it is (`str`, a
  `dict[str, X]`), the same way but with no WARNING.
- A nested subclass tag naming a class that `@dataclass` did not decorate
  itself and that is not marked `@event`, itself or through a base, raises
  `TypeError` before any of the class's code runs, with `allowed_event_types`
  or without, so the consumer dead-letters the row, where 0.13.2 built the
  subclass. Decorating the subclass `@dataclass` makes such rows decode.
  Inside an abstract collection that names a class other than an Enum, or a
  `TypedDict`, such a row is delivered as parsed JSON, with one WARNING per
  annotation, instead.

A `JsonEventSerializer` without `allowed_event_types` now refuses, with
`TypeError`, an `event_type` in a standard-library module before importing
it, a class the standard library defines that another module re-exports, and
a class that is neither a dataclass nor marked `@event`, before calling it.
A subclass of a dataclass that is not decorated `@dataclass` itself counts as
neither unless a base is marked `@event`. Mark a plain-class event `@event`,
as the README asks, or list it. A nested subclass tag passes the same check,
with `allowed_event_types` or without, since the allowlist names event types
only (see above). An event in
a top-level package named like a standard-library
module (see `sys.stdlib_module_names`) must be listed in
`allowed_event_types`, which production deployments should set anyway; the
framework's own outbox and process-per-module worker always set it.

### Upgrading from 0.13.2: a `tests` package is no longer a module

A `tests` or `test` package directly in the application package
(`myapp/tests/__init__.py`) is now test code, not a module. Discovery no
longer imports it at startup or gives it a worker under
`topology = "processes"`, `modulith verify` no longer checks its imports,
and `modulith audit`, `modulith docs` and `modulith extract` skip it. A
module that is really named `tests` or `test` stops being one: its
`@listener` functions no longer register, its `_manifest.py` is not read
and its routes are not served. Rename it before you upgrade. After the
upgrade, discovery logs one WARNING naming a `tests` or `test` package that
holds a `_manifest.py`, a `@listener` or an `APIRouter`. A `tests/`
directory inside a module is unchanged: it is part of that module.

### Upgrading from 0.13.2: shapes `use-contracts` no longer flags

`use-contracts` no longer flags a few rare shapes that 0.13.2 flagged, where
FastAPI calls nothing for the type or refuses the route, because verify
reads every name whatever the order of statements and does not run the
app's code. Check these by hand if you relied on 0.13.2 for them:

- On every Python version: a `@dataclass` with an
  `Annotated[Gadget, Depends()]` field that no route uses as a dependency; a
  model base that a class decorator replaces with a plain class; a model's
  field naming a marker (`Annotated[Gadget, S()]`) that the module, or the
  function defining the model, imports only after the `class` statement; in
  a `from __future__ import annotations` file, a marker rebound by a function
  that only another file calls (`global Depends`), or by the function around
  the one that defines the model; a marker appended to `__all__` after a
  module in an import cycle star-imported it.
- On Python 3.13 and older: a marker imported after the endpoint, `__init__`
  or model field that names it, at module level, in a class body or in the
  function defining the route; a stdlib dataclass's or `NamedTuple`'s field
  naming a marker imported after the class; with FastAPI before 0.163, a
  `field` that only `from fastapi.params import *` would bind.

## Getting help

- **SPEC.md** — the full design
- **examples/** — reference implementations of plugins and adapters
- **GitHub issues** — for bugs and adoption questions
