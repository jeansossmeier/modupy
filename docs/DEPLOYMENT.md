# Deployment Guide

This guide covers scaling modupy from a single-process monolith to a distributed topology of separate worker processes. modupy installs the `modulith` package, so you `import modulith` and run `modulith`.

**Which setup do I need?**

| You need | Use | Details |
|---|---|---|
| One process, nothing to install; losing an in-flight event in a crash is acceptable | In-memory monolith (the default) | [Single-Process Monolith](#single-process-monolith-default) |
| One process whose events survive a crash | Durable outbox in your application's database | [Durable Single-Process](#durable-single-process-outbox-pattern) |
| Modules that scale or fail independently, on one host | `modulith run --topology processes`, with the default `shm` broker | [Process-Per-Module Topology](#process-per-module-topology), [Default Broker: `shm`](#default-broker-shm) |
| Modules on several hosts or Kubernetes pods | Process-per-module with a Postgres or MySQL `database` broker, or Redis Streams | [C. Postgres Broker](#c-postgres-broker-advanced), [B. Redis Streams Broker](#b-redis-streams-broker), [Broker Comparison](#reference-broker-comparison) |
| One module as its own service | `modulith extract` | [Migration Path](#migration-path-monolith--processes--microservices) |

**I want to…**

| Task | Go to |
|---|---|
| put nginx or a load balancer in front | [Behind nginx or a load balancer](#behind-nginx-or-a-load-balancer) |
| pass the database URL and its password | [Durable Single-Process](#durable-single-process-outbox-pattern) (`MODULITH_OUTBOX_URL`) |
| run it in Docker | [Docker Deployment](#docker-deployment) |
| run one pod per module on Kubernetes | [Process-Per-Module: Generated Manifests](#process-per-module-generated-manifests) |
| give a busy module more processes | [Horizontal Scaling](#horizontal-scaling-add-more-workers) |
| add health probes | [Health Checks and Monitoring](#health-checks-and-monitoring) |
| find out why an event did not arrive | [Events Not Delivered](#events-not-delivered) |
| replay a dead letter | outbox: `modulith outbox dead-letter --retry-all`; broker: [Recovering from Broker Failure](#recovering-from-broker-failure) |
| remove or rename a module | [Retiring a Module](#retiring-a-module) |
| look up an error message | [Look up an error message](#look-up-an-error-message) |
| look up a setting | [every setting and its default](../modulith/skill/references/configuration.md) |
| upgrade modupy | [Upgrade notes](../CHANGELOG.md#upgrade-notes) |

**Contents**

- [Single-Process Monolith (Default)](#single-process-monolith-default)
- [Durable Single-Process (Outbox Pattern)](#durable-single-process-outbox-pattern), with [Renaming or moving a listener](#renaming-or-moving-a-listener), [Changing an event](#changing-an-event), [Reference: outbox details](#reference-outbox-details) and [Postgres and PgBouncer settings for `advisory_lock`](#postgres-and-pgbouncer-settings-for-advisory_lock)
- [Process-Per-Module Topology](#process-per-module-topology)
  - [Behind nginx or a load balancer](#behind-nginx-or-a-load-balancer)
  - [Default Broker: `shm`](#default-broker-shm)
  - [A. SQLite Database Broker (Zero Infrastructure)](#a-sqlite-database-broker-zero-infrastructure)
  - [B. Redis Streams Broker](#b-redis-streams-broker)
  - [C. Postgres Broker (Advanced)](#c-postgres-broker-advanced)
  - [Sizing the Default SHM Store](#sizing-the-default-shm-store)
- [Docker Deployment](#docker-deployment)
- [Kubernetes Deployment](#kubernetes-deployment)
- [Scaling Strategies](#scaling-strategies)
- [Actuator Access (`/_modulith/*`)](#actuator-access-_modulith)
- [API Documentation (`/<module>/docs`, `/<module>/openapi.json`)](#api-documentation-moduledocs-moduleopenapijson)
- [Health Checks and Monitoring](#health-checks-and-monitoring)
- [Operational Playbooks](#operational-playbooks)
- [Migration Path: Monolith → Processes → Microservices](#migration-path-monolith--processes--microservices), with [What `modulith extract` copies and checks](#what-modulith-extract-copies-and-checks)
- [Troubleshooting](#troubleshooting): [Look up an error message](#look-up-an-error-message), [Events Not Delivered](#events-not-delivered), [Worker Crash Loop](#worker-crash-loop), [URLs in error messages](#urls-in-error-messages)
- [Reference: Supervisor, Proxy, and Boundary Environment Variables](#reference-supervisor-proxy-and-boundary-environment-variables)
- [Reference: Broker Comparison](#reference-broker-comparison)
- [Next Steps](#next-steps)

---

## Single-Process Monolith (Default)

The simplest deployment: all modules run in one process with an in-memory event bus.

```bash
pip install 'modupy[fastapi,cli]'
MODULITH_BROKER=memory uvicorn myapp.main:app --workers 1
```

**Characteristics:**
- No infrastructure required
- Events are in-memory; lost on crash
- Listeners are `async def` or plain `def` (plain ones run in the event loop's thread pool), and all listeners of one event run concurrently
- Ideal for: development, testing, non-critical background work

**Trade-off:** No durability. A crash between publishing an event and dispatching it to listeners loses the event.

---

## Durable Single-Process (Outbox Pattern)

![One commit saves the order and one event_publications row per listener; after the commit each listener runs in the background, and a failing one is retried, then dead-lettered](images/outbox.svg)

Add persistence without splitting processes: publish events atomically with your domain transaction.

Three steps make it durable. Set `outbox_url` so modupy binds the store in
every process, the `modulith outbox` CLI included (see **Binding the store from
configuration** and **Outbox operations**). Create the outbox tables with
`modulith migrate`. Then run each business transaction in a `transaction()`
block, as shown below. `myapp/main.py` needs only a lifespan that starts
and stops the retry loop. Module-scope code runs before the server's event loop
exists, so a module-scope `outbox.configure()` cannot start the retry loop:
call `modulith.bootstrap()` and then `outbox.start()` in the lifespan's
startup half. Every sweep skips its rows until the runtime is bootstrapped,
and the second one to do so logs a WARNING (`saved event(s) wait for modulith
to start`). Bootstrap otherwise first runs at the first `publish()`, so without both
calls rows a crashed process left undelivered can wait until this process's
first transactional publish, which then logs one WARNING that starts
`the outbox retry loop starts only now`. A bare module-scope `outbox.configure()` with no
matching `outbox.shutdown()` leaves the retry loop and the DB engine's
connection pool running until the process is killed instead of draining
gracefully. The outbox table must live in the same database as your business
data: the row commits atomically with your data only inside one transaction.

`main.py` does not run in any worker under `--topology processes`: its lifespan,
middleware and this outbox wiring are absent from every worker. A login check kept in
`main.py` therefore stops guarding the module's routes. `modulith run` and
`modulith dev` import `main.py` once, in a short-lived process before any worker
starts, and log a startup warning naming the middleware, dependencies and
exception handlers the app adds (not its lifespan); an import still going after
5 seconds skips the warning. Put the login check on the module's own
`router`, as the README's layout rules show. Set `outbox_url` (below)
so each worker binds the store itself. A worker whose `outbox` is not
`"memory"` refuses to start with a `ConfigurationError` when neither
`outbox_url`, the module's import nor a `modulith_after_module_load` hook
bound a store. A deployment that exports `MODULITH_OUTBOX` without one of
those therefore stops booting its workers instead of silently publishing
without the outbox. Each worker starts the retry loop itself.

**Binding the store from configuration.** Instead of the module-scope
`outbox.configure()` below, set the outbox database's async SQLAlchemy URL:

```toml
[tool.modulith]
outbox = "postgres"
outbox_url = "postgresql+asyncpg://app@localhost/mydb"  # set MODULITH_OUTBOX_URL instead if it needs a password
```

A committed `pyproject.toml` should carry no password. Put the full URL in
`MODULITH_OUTBOX_URL`, which overrides the file. Write an `@` in the password
as `%40`: SQLAlchemy ends a password at its first `@` and takes the rest for
the host, which the driver's errors would print, so modupy refuses such a URL
at startup, naming the setting but not the URL. Write an `@` in the database
name or a query value as `%40` too: without a password, SQLAlchemy reads
`host:port/db?...` up to an `@` as the user name and password, and the rest
as the host. A URL that reads the same as such a misread one is refused too.
A `?` in the password works as written (`app:p?q@db`), unless the text after
it could be the URL's options: write it as `%3F` when an `=` comes after it,
before the URL's own `?` (`app:p?a=b@db`), or when it starts the password or
follows its leading digits (`8?x`). Write a `/` that starts the password or
follows its leading digits (`8/x`) as `%2F`, and a `?`, `#` or `[` in the
user name as `%3F`, `%23` or `%5B`. Any other `/`, `?`, `#` or space in the
password works as written. The same holds for the database broker's URL; a
Redis broker URL is refused for a raw `/`, `?` or `#` before its `@` (`%2F`,
`%3F`, `%23`), where redis-py ends the password. A URL whose port is not a
number is refused the same way, because the driver's error quotes it: that
is what a password written without `@host` after it becomes.

One misread passes the check: with no password, a port that is not a
number, such as an unexpanded `${DB_PORT}`, and an `@` in the path or in a
bare word after `?`. `postgresql+asyncpg://h:${DB_PORT}/d@b` reads as user
`h`, password `${DB_PORT}/d` and host `b`, just as `app:x/TOPSECRET@db`
reads as a password holding a `/`, and `h:${DB_PORT}?x@b` reads the same way
as `app:p?q@db`. Nothing in the URL tells them apart, so the driver reports
host `b` unreachable instead of modupy refusing the port. No part of a
password or of an option's value shows: a value needs an `=`, and an `=`
between that `?` and the host is refused.

modupy decodes `%xx` in a database name or SQLite path on SQLAlchemy 2.0 as
2.1 does, so on either version write a literal `%` there as `%25`: on 2.0,
modupy 0.13.2 opened `lit%40.db` as written, and now opens `lit@.db`. In URI
mode (`uri=true`), SQLite decodes a `file:` path once more, up to its first raw
`?` or `#`, so there write a literal `%` as `%2525`, a `?` as `%253F` and a
`#` as `%2523`, on either version: on 2.0, 0.13.2 opened `file:p%2540.db` as
`p%40.db`, and modupy now opens `p@.db`. A SQLite URL whose decoded path
names a file that does not exist, while the path as written names one, is
refused at startup rather than opened as a new, empty store; in URI mode both
are the file SQLite opens. When both files exist, modupy opens the decoded one
and logs a WARNING naming both, once per process. A `%00`, which decodes to a
null byte that no SQLite driver accepts in a file name, is refused naming
`%25`.

- modupy builds a `PostgresPublicationStore` on its own engine for that URL
  and binds it in every process: the single-process server, each
  process-topology worker, and the `modulith outbox ...` commands. On
  PostgreSQL and MySQL that engine tests a pooled connection each time it
  takes one and replaces one the server has closed, so the first sweep after
  a database restart does not fail. The test costs what it costs the database
  broker (see **Closed connections** in
  [A. SQLite Database Broker](#a-sqlite-database-broker-zero-infrastructure)).
- A store the application binds with `outbox.configure()` before bootstrap
  wins, and no second store is built.
- The settings in `[tool.modulith.outbox_options]` apply to that store:
  `claim_strategy`, `claim_lease_seconds`, `claim_batch_size`,
  `dead_letter_after_attempts`, `retry_interval_seconds`,
  `retry_stale_seconds`, `max_retry_backoff_seconds`, `completion_mode`
  (`update`, `delete` or `archive`) and `renamed_listeners` (see
  [Renaming or moving a listener](#renaming-or-moving-a-listener)). For `claim_strategy = "advisory_lock"`, see
  [Postgres and PgBouncer settings for `advisory_lock`](#postgres-and-pgbouncer-settings-for-advisory_lock).
- `pool_size` and `max_overflow` in the same table size that engine's
  connection pool; see
  [Database connections per process](#database-connections-per-process).
- `sqlite_wal = true` in the same table switches a SQLite `outbox_url` to WAL
  journal mode on every connection of that engine. It is off by default:
  modupy never changes a database file's journal mode unless asked. In the
  default rollback-journal mode a reader blocks a `COMMIT`, so an after-commit
  claim can wait out SQLite's 5 s busy timeout; WAL lets readers and the writer
  run together. WAL is persistent: once set it stays in the database file, and
  removing the key or setting `false` does not switch it back. It adds `-wal`
  and `-shm` files beside the database and cannot be used on network
  filesystems. The key applies to SQLite only and is ignored for other
  databases, so one pyproject can serve a SQLite development setup and a
  Postgres deployment. An application that builds its own engine for
  `outbox.configure()` gets the
  same effect with a `connect` listener running `PRAGMA journal_mode=WAL`
  (see the Cookbook), or by setting WAL once on the file with
  `sqlite3 app.db 'PRAGMA journal_mode=WAL'`.
- `pool_pre_ping = false` in the same table turns off the connection test of a
  PostgreSQL or MySQL `outbox_url` engine: the first sweep after a database
  restart then fails, as does the first lock attempt under
  `claim_strategy = "advisory_lock"`, and the ones after them reconnect. Like
  `sqlite_wal`, it is ignored for the databases it does not apply to.
- The deserialization allowlist is the event types of the process's own
  listeners.
- The binding needs module discovery (`auto_discover`, the default) outside a
  worker, because the allowlist comes from the discovered listeners. With
  `auto_discover = false`, call `outbox.configure()` yourself: without a
  bound store, a publish inside a bound session is dispatched in memory, not
  saved, and logs one WARNING per process (bootstrap does not refuse, because
  the store may be bound later). The
  `modulith outbox` commands then bind no store, because bootstrap itself
  imports none of your modules. Either run them with
  `MODULITH_AUTO_DISCOVER=true` when discovery can import the package, or bind
  the store from an entry-point plugin's import, which bootstrap loads in every
  process.
- The outbox table must already exist; the URL must name the database holding
  your business tables. `modulith migrate` creates it. It migrates `outbox_url`
  by default, also when the package's `__init__.py` sets it with `configure()`,
  swapping the async driver for the sync one Alembic runs on
  (`+asyncpg` becomes `+psycopg`, `+aiosqlite` plain `sqlite`, `+aiomysql`
  and `+asyncmy` `+pymysql`), and prints the target with its user name,
  password and query masked. A driver that is not installed, with the extra
  to install, or an unparsable URL fails in one line with exit 1. The same
  migration chain also creates the `broker_*` tables of the database broker,
  which stay unused unless you select that broker.

  ```bash
  modulith migrate                                    # to head, on outbox_url
  modulith migrate --url 'postgresql+psycopg://user:pass@localhost/mydb'
  ```

  The raw Alembic command is the alternative. `MODULITH_DB_URL` (a
  sync-driver URL) is the variable it reads:

  ```bash
  MODULITH_DB_URL='postgresql+psycopg://user:pass@localhost/mydb' \
    alembic -c "$(python -c 'import modulith.adapters, pathlib; print(pathlib.Path(modulith.adapters.__file__).parent / "alembic.ini")')" \
    upgrade head
  ```

  The chain records its revision in its own table, `modulith_alembic_version`
  (in the migration schema when one is set), so it can share a database with
<<<<<<< HEAD
  your application's Alembic history in `alembic_version`. Before that table
  existed, modupy kept its revision in `alembic_version`; the next migration
  run moves it over and leaves your revisions there. A revision of yours named
  like one of modupy's (`0001_initial`, `0002_broker_message`) counts as
  modupy's, and is moved, only if `event_publications` exists without one of
  the claim columns `0003` adds (`claim_owner`, `claim_token`, `claim_until`),
  the state modupy's own install at that revision is in, or one whose `0003`
  stopped halfway; enabling a named schema reads `public` the same way. After upgrading
  modupy, run `modulith migrate` again before the new version starts: the
  store maps each of its columns on every save, so against a table that lacks
  one each publish fails, and with a bound session that takes the business
  transaction down with it.

  **Rolling back to 0.13.2.** 0.13.2 runs on a database this release migrated,
  but its `modulith migrate` stops with `Can't locate revision identified by
  '0010_outbox_sqlite_pending'`, a revision it does not have. If your rollback
  runs `modulith migrate`, first set the stored revision back to its last one:

  ```sql
  UPDATE modulith_alembic_version SET version_num = '0009_outbox_ts_microseconds';
  ```

  With `--schema orders` the table is `orders.modulith_alembic_version`. The
  two indexes `0010` adds on SQLite can stay. When you upgrade again,
  `modulith migrate` finds them and stores `0010` again.

  Outbox tables created from the store's ORM metadata
  (`Base.metadata.create_all`) instead of the migrations can adopt them later:
  migrations `0001`, `0003`, `0005`, `0007`, `0008` and `0010` skip each
  table, column and index that is already there, so the rows stay. Offline
  `--sql` output has no connection to inspect and skips nothing but `0010`'s
  indexes (`CREATE INDEX IF NOT EXISTS`). On SQLite, `create_all` also makes
  `0010`'s indexes over the incomplete rows, but only with the table: a table
  it made before this release gets them from `modulith migrate`, and without
  them every page of `outbox failing` and `outbox dead-letter` reads the
  completed rows too, and the last page the whole table.
||||||| 4145127
  your application's Alembic history in `alembic_version`. After upgrading
  modupy, run `modulith migrate` again before the new version starts: the
  store maps each of its columns on every save, so against a table that lacks
  one each publish fails, and with a bound session that takes the business
  transaction down with it.
=======
  your application's Alembic history in `alembic_version`. Your own
  `alembic revision --autogenerate` leaves modupy's tables alone: modupy
  registers the Alembic plugin `alembic.autogenerate.modupy`, which takes their
  drops out of the revision and logs `Kept modupy's tables: ...`. An
  `autogenerate_plugins` list that your `env.py` passes to
  `context.configure()` must keep `alembic.autogenerate.*` or name the plugin.
  Without it, autogenerate proposes `op.drop_table('event_publications')`,
  which destroys every undelivered event; `modulith migrate` and
  `modulith doctor` warn about such a list, and about a revision that already
  drops one of the tables. To remove the tables on purpose, write the drops by
  hand.

  After upgrading modupy, run `modulith migrate` again before the new version
  starts: the store maps each of its columns on every save, so against a table
  that lacks one each publish fails, and with a bound session that takes the
  business transaction down with it.
>>>>>>> 26ac8f8
- In a single-process app, call `modulith.bootstrap()` and then
  `outbox.start()` in the lifespan's startup half. Bootstrap binds the store,
  and it is lazy: without the explicit call it first runs at the first
  `publish()`. `outbox.start()` starts nothing while no store is bound, so a
  lifespan that calls only `start()` runs no crash sweep and no retry loop
  until something publishes. After bootstrap it logs a WARNING when `outbox`
  names a store and none is bound, and says which setting is missing.
- In a single-process app, call `outbox.shutdown()` in the lifespan's
  teardown. It stops the retry loop, then drains in-flight after-commit
  deliveries and closes the connection pool of the engine modulith created
  from `outbox_url`. A delivery still running 10 s after the call is
  cancelled, with a WARNING; its row is released uncharged and delivered
  again. Give the platform's stop timeout a few seconds more than that. The
  cancellation reaches only an `async def` listener that lets it through. A
  plain `def` listener keeps running on its thread, and the process does not
  exit before it returns, unless the platform kills it. Its row is released
  all the same, so another process can run the listener again meanwhile. An
  `async def` listener that catches the cancellation and carries on holds up
  `shutdown()` itself. Give calls that can hang a timeout of their own. The
  runtime's own shutdown does the same in
  process-topology workers. `outbox.shutdown()` never disposes a store you
  bound with `outbox.configure()`, or its engine: dispose those yourself, in
  the teardown order of the lifespan below. `store.dispose(timeout=10.0)` puts
  the same limit on its deliveries. An after-commit delivery still
  running when the process exits without it is cancelled and delivered again
  later: under `"lease"` once its lease expires, under `"advisory_lock"` by a
  later sweep once its lock is released, at the latest when the dead
  process's lock connection closes, and under `"none"` by the next sweep.
  Run one lifespan per process. `outbox.shutdown()` is final until the next
  `outbox.configure()`: a publish after it does not restart the retry loop,
  and `outbox.start()` does nothing. The store it disposes stays bound, and
  `modulith.bootstrap()` does nothing the second time, so nothing rebinds one
  or calls `configure()` again. A second lifespan in the same process (a
  second `asyncio.run()` over the same app, say) therefore finds shutdown
  final and reuses the disposed store. Its after-commit hook is gone, no
  retry loop starts to sweep its rows, and nothing disposes the engine again
  at the second shutdown. Restart the process instead. Tests that need a
  second lifespan reset the runtime with `_reset_for_testing`, which the
  `modulith_app` fixture calls for every test.

**Wiring the store yourself.** Bind the store in code, with your own engine,
when `outbox_url` does not offer what you need: `connect_args` or a
`schema_translate_map` on the engine, a custom serializer, an application that
runs with `auto_discover = false`, or the graceful drain order below:

```python
from contextlib import asynccontextmanager

from fastapi import FastAPI
from modulith import bootstrap, configure
from modulith.builtin import outbox
from modulith.adapters.postgres_outbox import PostgresPublicationStore
from modulith.serializers import JsonEventSerializer
from sqlalchemy.ext.asyncio import create_async_engine

from myapp.contracts.events import OrderPlaced, StockReserved

async_engine = create_async_engine("postgresql+asyncpg://user:pass@localhost/mydb")
store = PostgresPublicationStore(engine=async_engine)
outbox.configure(
    store=store,
    # allowed_event_types is the deserialization allowlist — set it in
    # production wherever payloads can originate outside the trusted process
    # boundary (a shared outbox table, a broker). Without it, a forged
    # event_type could trigger an arbitrary-module import on deserialize, and
    # the first deserialize emits a RuntimeWarning saying so.
    serializer=JsonEventSerializer(allowed_event_types=[OrderPlaced, StockReserved]),
)
configure(outbox="postgres")


@asynccontextmanager
async def lifespan(app: FastAPI):
    bootstrap()  # the sweep dispatches nothing until the runtime is bootstrapped
    outbox.start()  # crash-recovery sweep + retry loop on the server's loop
    yield
    # Teardown order matters: drain the store's in-flight after-commit
    # dispatches BEFORE outbox.shutdown() stops the retry loop (both still
    # need the engine), close the engine's pool while the store still closes
    # each connection on the event loop that opened it, and dispose the store,
    # which unregisters its after-commit hook, last.
    await store.wait_for_dispatch()
    await outbox.shutdown()
    await async_engine.dispose()
    await store.dispose()


app = FastAPI(lifespan=lifespan)  # or your own ASGI app with an equivalent shutdown hook
```

Then create the tables and run. With a store you wire yourself, `outbox_url` is
unset, so pass the database to `modulith migrate` as `--url`:

```bash
pip install 'modupy[fastapi,cli,postgres]'
modulith migrate --url 'postgresql+asyncpg://user:pass@localhost/mydb'
MODULITH_OUTBOX=postgres uvicorn myapp.main:app --workers 1
```

With `outbox_url` set (`MODULITH_OUTBOX_URL` works too), `modulith migrate` needs
no `--url`.

**What changes:**
- Event publication is deferred until your domain transaction commits (the outbox pattern).
- The event row and your domain row are persisted in the same transaction.
- After commit, the outbox dispatches the event to listeners in a background loop.

**Characteristics:**
- Events persist in the database; recoverable after crash
- Listeners must be idempotent (at-least-once delivery)
- Single point of failure: the database
- Ideal for: critical transactional workflows where losing an event is unacceptable

**Listeners and durability:**
- The outbox persists only the **first hop** of events (e.g., `orders` → `inventory`).
- If `inventory` publishes a downstream event (e.g., `StockReserved` → `notifications`), that hop is **not durable by default**—it rides the in-memory bus.
- A listener takes exactly one argument — the event. No session is injected, and `publish()` takes no `session=` keyword. For a durable cascade, the listener opens its own `transaction()`, so `publish()` finds the session and enlists the outbox row in that transaction:
  ```python
  from modulith.builtin.outbox import transaction

  @listener
  async def on_order_placed(event: OrderPlaced) -> None:
      async with transaction(async_session_maker) as session:
          await session.execute(insert(Reservation).values(...))
          # Inside the block, publish() persists StockReserved into this
          # transaction instead of dispatching it in-memory.
          await publish(StockReserved(...))
  ```
  A route handler follows the same pattern: it calls a service function whose
  `transaction()` block commits before the route returns. Do not commit in a
  `yield` dependency's teardown: FastAPI runs it after the response is sent, so
  a commit that fails there still answers 200. `examples/demo_app` does this in
  `shop/orders/__init__.py::place_order` (called by the route in
  `shop/orders/api.py`) and in the `reserve_stock` listener of
  `shop/inventory/__init__.py`, which opens its own transaction for the durable
  cascade.
  `transaction` is built on `bind_session` and `unbind_session`, which live
  beside it in `modulith.builtin.outbox` for code whose commit happens
  elsewhere; the `modulith.adapters.postgres_outbox` import path of those two
  still works as aliases.

**Outbox operations:**

```bash
<<<<<<< HEAD
modulith outbox status              # pending events
modulith outbox retry <publication-id>  # retry a failed event, by the id `failing` prints
modulith outbox purge               # remove events delivered over 30 days ago (--older-than)
modulith outbox failing             # events still being retried: attempts, last error, next retry
modulith outbox dead-letter         # inspect stuck events
||||||| 4145127
modulith outbox status              # pending events
modulith outbox retry <event-id>    # retry a failed event
modulith outbox purge               # remove delivered events
modulith outbox failing             # events still being retried: attempts, last error, next retry
modulith outbox dead-letter         # inspect stuck events
=======
modulith outbox status                  # incomplete, completed and dead-lettered counts
modulith outbox log ord-1               # what happened to one order, listener by listener
modulith outbox failing                 # events still being retried: attempts, last error, next retry
modulith outbox dead-letter             # events whose listeners gave up
modulith outbox retry <publication-id>  # deliver one event now
modulith outbox dead-letter --retry-all --listener payments  # deliver a module's dead letters
modulith outbox purge --dry-run         # count the delivered events older than 30 days
modulith outbox purge                   # delete them
>>>>>>> 26ac8f8
```

`log` answers "what happened to this order?", as long as your events carry its
id. It searches the stored events, their names and the listeners in the
database, over the last 24 hours unless `--since 7d` says otherwise, and shows
the newest 100 unless `--limit` does:

```text
$ modulith outbox log ord-1
2026-11-14T02:56:32+00:00  2h ago  OrderCreated  myapp.payments.charge    delivered in 0.045s
2026-11-14T02:56:32+00:00  2h ago  OrderCreated  myapp.inventory.reserve  dead-lettered  attempts=10  id=e0dfa129-c145-4d62-b14b-7334612e192f  last_error=KeyError: 'sku'
2 publication(s): 1 delivered, 1 dead-lettered
`modulith outbox retry <id>` delivers one again
```

The time in `delivered in` runs from the publish to the listener's end, so it
includes the wait for a commit and any retries. The stored data is searched and
not shown, since it may be personal; `--payload` shows it. Delivered events are
there until a purge deletes them, and never under `completion_mode = "delete"`.
Under the process topology a row for the broker says `sent`: what the
listeners in the other workers made of it is in `modulith broker dead-letter`.

`retry` delivers the row at once, ignoring its backoff, under the same claim or
<<<<<<< HEAD
advisory lock the sweep takes. When the listener fails again it prints the
error and exits 1. A dead-lettered row first gets a fresh attempt
budget, also one the SQL store dead-lettered before `dead_letter_after_attempts`
was raised past its count (the store keeps the flag, and the sweep never takes
such a row) and one whose count is past a lowered value that no sweep has
flagged yet, and a claim left on it is released: the store releases a row's claim
whenever a claimed delivery dead-letters it, so one still there was left by a
delivery under another claim strategy or by another writer, and the command
delivers the row. A row another dispatcher holds is left to its holder: the
command prints that and exits 1, like an unknown id. Run it again once the
holder has finished. A row whose lease has lapsed, because the process that
was delivering it died, is taken over at once, and the delivery that was cut
off is not charged as an attempt.

`dead-letter --retry-all` does the same for every dead-lettered row. It prints
how many were delivered and how many failed again, lists the failed ones with
their errors, and exits 1 if there are any. Two runs at the same time share the
rows, so neither delivers a row the other has taken.

`purge` deletes 5,000 rows per transaction, so your application keeps
publishing while it runs. On SQLite, where one transaction writes at a time, it
also pauses after each batch for as long as the batch took: a million rows take
a minute or two there. A purge that is interrupted keeps what it deleted; run it
again for the rest.

`status` also prints `no listener:` with the SQL store and `auto_discover` on:
pending rows whose listener no module registers as it is imported, per listener
id. The command imports every module but never runs the app's lifespan, so a
listener registered there, or anywhere else after import, is listed too
although the app delivers its rows; the command then prints a note saying so. A
process-per-module worker's sweep asks only for its own listeners' rows, so a
listener renamed or removed leaves its rows undelivered, uncharged and never
dead-lettered. Each worker also logs a WARNING, at most once a minute, naming
such rows for a listener of a module it hosts whose code is gone: the function,
or an instance listener's class or method, is not in the module its id names,
or that module's file is gone. A module the worker imported is judged by its
attributes, and one it never imported by its source, without importing it. A
listener belongs to the module whose import
registered it, which can be another module that imported the function, and a
worker imports only its own modules, so it leaves a listener whose code still
exists to `status`, and also one whose code it cannot judge without running
it. Only the module the id names counts: a dotted path below a package names
a submodule's file or a class the package defines, and the code exists when
either has it, so nothing in a package hides its submodules' listeners and no
submodule file hides its package's classes. A namespace package (a directory
without `__init__.py`) binds nothing but its submodules.
Left to
`status` then: a nested function or lambda; a function or class directly in
a module that defines a module-level `__getattr__`; and, in a module read
from source, a function or class the module binds other than by `def` or
`class` (an import, a star import, an assignment, a loop, `with` or `except`
target, a `global` statement) or that a write can bind (through `globals()`,
through `vars()` or `locals()` at module level, or a `setattr`, attribute or
`__dict__` write on the module object itself, but not a `setattr` on another
object, `vars(obj)` or a copy such as `other.update(globals())`), a name a
class binds other than by `def` or `class`, anything in a module that names
`exec`, `eval` or `__builtins__`, imports the builtins module, or names
`globals`, `vars`, `locals`, `setattr`, `__import__` or `import_module`
other than to call it (`ns = globals`), a module that is not a `.py` source
file (an extension, bytecode only), a namespace package with no submodule of
the name that follows, a file it cannot read or parse, and a lookup that
fails, such as an import hook that raises.
During a rolling
deploy a worker still on the old code reports a new listener's rows this way
until the new worker delivers them. Rows of a listener that is gone stay until
removed by hand: before removing a listener's rows, check that no running
process delivers them, since nothing dead-letters them for you.
||||||| 4145127
advisory lock the sweep takes. A dead-lettered row first gets a fresh attempt
budget. A row another dispatcher holds is left to its holder: the command
prints that and exits 1, like an unknown id, and a row whose lease has lapsed
is left to the next sweep. Run it again once the holder has finished or the
sweep has taken the row.
=======
advisory lock the sweep takes. A dead-lettered row first gets a fresh attempt
budget. When the listener fails again, the command prints its error and exits 1.
A row another dispatcher holds is left to its holder: the command
<<<<<<< HEAD
prints that and exits 1, like an unknown id, and a row whose lease has lapsed
is left to the next sweep. Run it again once the holder has finished or the
sweep has taken the row.
>>>>>>> 26ac8f8
||||||| 26ac8f8
prints that and exits 1, like an unknown id, and a row whose lease has lapsed
is left to the next sweep. Run it again once the holder has finished or the
sweep has taken the row.
=======
prints that and exits 1, like an unknown id. Run it again once the holder has
finished. When the holder was a process that died, its lease ends within
`claim_lease_seconds` (60), and the command delivers the row from then on.
>>>>>>> 081e4a9

`dead-letter --retry-all` does the same for every dead letter, or for those
`--event OrderCreated` and `--listener myapp.payments.charge` select (a module's
name selects all its listeners). It prints one line per event, `delivered`,
`failed again` with the error, or `not attempted` for a row another process
holds or was faster to retry, and exits 1 when any failed again. Run both where the listeners have
their credentials and network: they run inside the command. Both, and `purge`,
begin with the name of the database they change.

For a script, `status`, `log`, `failing` and `dead-letter` take `--json`:
`status` prints its counts as one object, the others `{"publications": [...]}`.

`failing` lists undelivered rows that have failed at least once and are not yet
dead-lettered. Its next-retry time is the last attempt plus the retry backoff
(doubling per attempt, capped by `max_retry_backoff_seconds`); a time in the
past means the next sweep picks the row up. It prints `no failing publications`
when there are none, and exits 1 for a custom store without `find_failing`.

These run in the CLI's **own** process and operate on the store that process
binds. They cannot reach into a separately-running server: the store binds in
the calling process, and nothing is shared across process boundaries. With
`outbox_url` set (and `auto_discover` on, the default), bootstrap binds the
store from that URL in the CLI process too, so the commands work against the
same database the server writes to, as they do in the durable stages of
`examples/demo_app`. Without
`outbox_url` they work only when your bootstrap module — the one the CLI
imports via `[tool.modulith]` — calls `outbox.configure()` at import time. An
app that wires the outbox only inside a FastAPI lifespan gets "no outbox store"
from the CLI even while the server is up, and the message names the remedy;
inspect that outbox through the running app, or set `outbox_url`. With the
default `memory` outbox there is nothing to inspect, and the message names the
two settings that turn the outbox on.

### Renaming or moving a listener

An outbox row names its listener by its Python path. After a deploy that
renames a listener, or moves it to another module, the rows saved before it
still carry the old path, and so do the ones that old processes save during a
rolling deploy. Ship the new name together with a line that maps the old one to
it, both in quotes:

```toml
[tool.modulith.outbox_options.renamed_listeners]
"myapp.payments.charge" = "myapp.payments.charge_card"
```

Remove the line once no row carries the old name any more. If you deployed
without it, nothing is lost:

- **One process:** the rows fail with `no registered listener
  'myapp.payments.charge'` and become dead letters after ten attempts. Add the
  line, deploy, and run `modulith outbox dead-letter --retry-all`.
- **`topology = "processes"`:** a worker cannot tell such a row from one that a
  sibling owns, so none touches it. After ten minutes each worker logs one
  WARNING, `N saved event(s) for listener myapp.payments.charge have waited
  ...`. Add the line and deploy: the rows are delivered at the next start.

If you removed a listener on purpose, its rows stay in `event_publications`, as
dead letters or, with several processes, as incomplete rows, until you delete
them.

### Changing an event

Rows in the outbox and messages in a broker were written by the version before
the deploy, and during a rolling deploy both versions read each other's events.
Let CI check that they still can. Record the events once, and commit the file:

```bash
modulith events --update-schemas    # writes .modulith-event-schemas.json
```

`modulith verify` then fails on a change that stored events cannot survive, and
names the field and the safe way. Both commands import the files that define an
event, also those that only `main.py` or a worker imports; one that cannot be
imported is named with the reason, and its events stay recorded as they were:

```text
[ERROR] event-schema: OrderCreated gained `currency` without a default: events stored before it cannot be read. Give `currency` a default. ...
```

- **Add a field:** give it a default. A new field of a dataclass nested in an
  event, a new enum value and a new union member are read by the new version
  only, so replace every process that receives the event before one publishes
  the new form; `verify` warns about it.
- **Rename a field:** add the new name with a default, keep the old one, and
  fill both. Read the new one, and fall back to the old.
- **Remove a field, or change its type:** a new type is a new field. Keep the
  old field until no row or message written by the old version is left, dead
  letters included (`modulith outbox status`, `modulith outbox dead-letter`,
  `modulith broker dead-letter`).
- **Move or rename an event class:** its dotted name is what a stored event is
  looked up by, so keep the old class, and a listener for it, just as long.

Then accept the change with `modulith events --update-schemas` and commit the
file with it. The command prints each breaking change it accepts.

### Reference: outbox details

**Stored listener ids.** Each outbox row names its listener. A plain function
is stored as `module.function`. A callable instance registered from an
application module is stored as `<module package>:<class module>.<ClassName>`,
for example `myapp.orders:myapp.shared.Notifier`, and a bound method as
`<module package>:<class module>.<ClassName>.<method>`, so one class used by
two modules is delivered per module. A `functools.partial` is named by the
function it wraps (nested partials unwrapped), so the id is the same in every
process; two partials of one function share an id, and publishing to them is
refused with a `ConfigurationError`.

**How many deliveries run at once.** After a commit each event loop runs at
most two thirds as many deliveries at once as the engine's pool can open
connections: 10 with SQLAlchemy's default pool (`pool_size=5`,
`max_overflow=10`), 10 with a pool that sets no limit (`NullPool`,
`max_overflow=-1`), and at least 1. The rest wait their turn, so a transaction
that publishes thousands of events leaves connections for your requests. A
delivery keeps its place until its listener returns. Slow listeners therefore
hold the others up, and a listener must not wait for the delivery of an event
it published itself. A row that waits longer than `retry_stale_seconds` is
delivered by the next sweep, one row at a time. To run more at once, give the
store an engine with a larger pool
([Wiring the store yourself](#durable-single-process-outbox-pattern)); the
engine built from `outbox_url` has the default pool.

**Isolation level.** On Postgres the store's own transactions run at `READ
COMMITTED`, also on an engine set to `SERIALIZABLE` or `REPEATABLE READ`. Your
own sessions, and the publications they save, keep the engine's level.

**One event loop per engine.** Drive one `PostgresPublicationStore`/outbox
<<<<<<< HEAD
`AsyncEngine` from a single event loop. `await publish()` on the app loop and
`publish_sync()` (which runs on a daemon-thread loop — see below) share the
same engine across two loops. asyncpg, aiomysql and asyncmy connections only
work on the loop that opened them, and using one from another thread can crash
the process with asyncpg. With asyncpg, aiomysql or asyncmy, the pool never
hands a call a connection that another event loop opened: the call gets a new
connection, and the other loop's connection is closed on that loop the next
time that loop runs, or, if that loop is closed, dropped so that its socket
closes when Python frees it. With aiomysql, Python then prints `Exception
ignored in: <function Connection.__del__ ...>`, ending in `RuntimeError: Event
loop is closed`, on stderr, because aiomysql tries to close the socket through
its closed loop; the socket and the server session close all the same. This
holds for every
connection of the store's engine, the application's own sessions on it and
the connections it used before it created the store included, from the moment
the store is created until it is disposed (on a pool other than SQLAlchemy's
`AsyncAdaptedQueuePool`, `NullPool`, `StaticPool`, `AssertionPool` or
`SingletonThreadPool`, a WARNING says the store cannot see those earlier
connections: create the store first there), and it
costs a new connection each time a call would have taken one another loop
opened. The new connection takes the old one's place in the pool, so the pool
stays within `pool_size + max_overflow` and no call waits for a free
connection because of a switch. The database server keeps the old connection
until its loop runs again or is closed: two running loops that take turns
hold up to twice the pool's connections on the server, and each loop that
stops without being closed keeps the ones it opened that were still in the
pool, up to `pool_size + max_overflow`, until it is closed or freed, so many
such loops can reach the server's connection limit. `asyncio.run()` closes
its loop. A connection the application never gives back to the pool is
closed by SQLAlchemy when Python frees it, on whichever thread frees it, with
a SQLAlchemy warning. SQLAlchemy sets up an engine's first connection under
a lock that belongs to the loop opening it: a call from another loop that
opens a connection before that setup has finished can hang, so let the
engine's first call finish on one loop before other loops use it. With
`pool_pre_ping`, the store pings a connection once per checkout, after it
checks the connection's loop, in place of SQLAlchemy's own ping, also with
two stores on one engine, and hands the ping back to SQLAlchemy when it is
disposed. On a SQLAlchemy release whose pool lacks what this check reads,
the store logs a WARNING and leaves the ping to SQLAlchemy; a driver whose
connections do not say which loop opened them gets one WARNING and no
check. psycopg and SQLite connections work from any loop. On every driver, SQLite included,
the pool's wait queue belongs to the first loop that ever waited for a free
connection, and another loop that later has to wait raises `RuntimeError:
<Queue> is bound to a different event loop`, or stalls for up to
`pool_timeout` before the call goes ahead. So the store's own calls from a
second loop, while the first one is open, take connections from a pool of
that loop's own, with the engine's settings, event listeners and execution
options, and never wait on the engine's queue. With psycopg or SQLite, a
loop that starts after such a loop closed takes over the closed loop's pools
and their open connections, so a store call from a short-lived loop
(`asyncio.run()` per call) reuses the previous one's connection; it gets
pools of its own instead when a call on the closed loop had to wait for a
connection or the loop closed with one checked out. On a SQLAlchemy or Python
release that lacks the private internals these pools need, the store logs a
WARNING naming the release and the internal, and its calls from every loop
share the engine's pool, as in 0.13.2. Each loop other than the first can
hold up to `pool_size + max_overflow` more connections on the server, and
twice that with `claim_strategy="advisory_lock"`, whose lock connections
come from a lock pool of that loop's own, of the same size. The
store frees the idle connections of a closed loop's pools that no loop takes
over the next time it makes pools for a loop, and when it is disposed: their
asyncpg and aiomysql sessions end at once, and each socket's file descriptor
closes when Python frees it. Disposing the store also closes the idle
connections of each open loop's pools on that loop. A running loop does so
at once, but a loop that is stopped and not closed can still run again, so
its asyncpg, aiomysql and asyncmy connections stay open on the server until
it runs again or, once that loop is gone, until Python frees them, which
with aiomysql prints the `Exception ignored` lines above; psycopg and SQLite
ones close at once. `asyncio.run()` closes its loop. The application's own sessions on the
engine still share its pool, so a session that has to wait after another
loop did raises or stalls as above. Waiting happens only once every pooled
and overflow connection is checked out, so it depends on load. modupy logs
one warning the first time a store call comes from a loop other than the
first one that called the store. Keep the application's sessions on one
engine on one loop; a pool large enough that no session ever waits avoids
the error, and short of that a larger pool only makes it rarer. `outbox.shutdown()` closes the
pool of the engine built from `outbox_url` before it disposes the store, so
with asyncpg, aiomysql or asyncmy each connection, `publish_sync()`'s
included, is closed on its own loop; for a store you bind yourself, dispose
the engine before the store, as the lifespan under **Wiring the store
yourself** does. Unlike the outbox store,
||||||| 4145127
`AsyncEngine` from a single event loop. `await publish()` on the app loop and
`publish_sync()` (which runs on a daemon-thread loop — see below) share the
same engine across two loops. asyncpg and aiomysql connections only work on
the loop that opened them, so on Postgres and MySQL the first query a loop
runs on a pooled connection the other loop opened raises `RuntimeError: ...
attached to a different loop`, even when the pool has idle connections; an
asyncpg connection is then also unusable from its own loop (`InterfaceError:
cannot perform operation: another operation is in progress`). On SQLite,
connections work from any loop, but the pool's wait queue belongs to the first
loop that ever waited for a free connection. Another loop that later has to
wait raises `RuntimeError: <Queue> is bound to a different event loop`, and
waiting happens only once every pooled and overflow connection is checked
out, so the SQLite failure depends on load. modupy logs one warning the
first time a second loop uses the engine. Keep every publish for one outbox
engine on one loop; a larger pool only delays the SQLite failure and does not
help on Postgres or MySQL. Unlike the outbox store,
=======
`AsyncEngine` from a single event loop. The sweeps use it on the loop that
`outbox.start()` ran on, and a delivery uses it on the loop of the commit, or on
the sweeps' loop when the commit was made in a thread without one (a `def`
route with a sync session). Call `outbox.start()` in the server's lifespan and
all of them share the server's loop. Without the call, the first publish starts
the retry loop: on the server's loop when it comes from a route, `def` or
`async def`, and on `publish_sync()`'s daemon-thread loop when it comes from a
thread of your own. In the last case, async routes then use the same engine from
a second loop. asyncpg and aiomysql connections only work on the loop that
opened them, so on Postgres and MySQL the first query a loop runs on a pooled
connection the other loop opened raises `RuntimeError: ... attached to a
different loop`, even when the pool has idle connections; an
asyncpg connection is then also unusable from its own loop (`InterfaceError:
cannot perform operation: another operation is in progress`). On SQLite,
connections work from any loop, but the pool's wait queue belongs to the first
loop that ever waited for a free connection. Another loop that later has to
wait raises `RuntimeError: <Queue> is bound to a different event loop`, and
waiting happens only once every pooled and overflow connection is checked
out, so the SQLite failure depends on load. modupy logs one warning the
first time a second loop uses the engine. A larger pool only delays the SQLite
failure and does not help on Postgres or MySQL. Unlike the outbox store,
>>>>>>> 26ac8f8
the database broker hands a call from another loop to the loop that owns its
engine; see [A. SQLite Database Broker](#a-sqlite-database-broker-zero-infrastructure).
This also applies to the store bound from `outbox_url`. A forked child gets
pools of its own, see **After `os.fork()`** there.

**Replica clocks.** Replicas that share an outbox table must keep their clocks
within about a second of each other: run NTP or chrony on every host. Unlike
the database broker, the outbox does not use the database's clock. Each
replica stamps a claim's lease expiry (`claim_until`) and a failed row's
`last_attempt_at` from its own clock, and the other replicas compare those
stamps with theirs. With more skew, the replica whose clock runs ahead
re-dispatches early: it reads a peer's lease as expired, and a failed row's
retry backoff as elapsed, sooner by the skew. The first retry waits 1 s, so a
skew of 1 s makes it immediate. A clock that runs behind only delays recovery
and retries. See [ARCHITECTURE.md section 7.4](ARCHITECTURE.md#74-the-postgres-adapter).

**Values another writer stored.** The SQL store reads a stored timestamp it
cannot use as unset instead of failing every sweep and listing: on SQLite
anything but a real date and time written `YYYY-MM-DD HH:MM:SS` with up to
six fractional digits (the form the store and `CURRENT_TIMESTAMP` write), so
text in any other form, a number or a blob; on MySQL a date that is not a
real one (a zero date, a zero month or day, a day past the month's end)
stored under a relaxed `sql_mode`; on Postgres a value before
`0001-01-02 00:00 UTC` or after `9999-12-31 00:00 UTC`, `infinity` and
`-infinity` included (a Python datetime holds neither end's last day once
psycopg reads it in the session's time zone). It reads an attempt count that
is not a non-negative integer as 0. The sweep's age, backoff and lease
filters in SQL, and the claim `outbox retry` takes under `lease`, read these
values the same way, so a value that reads as unset never holds a row back:
a publish time that reads as unset passes the age filter; the backoff waits
from the publish time when the last attempt time reads as unset, and not at
all when both do or the count reads as 0; and a lease expiry (`claim_until`)
that reads as unset holds nothing, so the next sweep claims the row,
charging a delivery that claim cut off as it does for a lapsed lease.
`outbox retry` delivers such a row at once, uncharged. The row is then delivered,
charged and dead-lettered like any other. A real time far in the future still
holds the row until then. `outbox failing` and `outbox dead-letter` list the
rows whose
publish time reads as unset after the others, and `failing` leaves out a row
whose count reads as 0, as it does a row never attempted (`status` counts it
as incomplete). The `archive` completion mode gives the archived copy of a
record whose publish time reads as unset the completion time as its publish
time.

**Per-module Postgres schema.** To keep a module's outbox and broker tables in a DB schema named after the module (see [per-module DB schema ownership](COOKBOOK.md) in the Cookbook), pass `schema_translate_map` to the engine before handing it to `PostgresPublicationStore` — the store takes the app's engine and saves through the app's bound session, so the map applies to every statement it issues, no store-level code change needed:

```python
async_engine = create_async_engine(
    "postgresql+asyncpg://user:pass@localhost/mydb"
).execution_options(schema_translate_map={None: "orders"})
store = PostgresPublicationStore(engine=async_engine)
```

For the database broker, set the schema via
`[tool.modulith.broker_options].schema` or `MODULITH_BROKER_SCHEMA` (Postgres
only; other dialects warn and ignore it). When neither is set, the broker
falls back to `MODULITH_DB_SCHEMA` — the same variable the migrations
read — so the runtime tracks whatever schema was migrated by default; an
explicit `broker_options.schema`/`MODULITH_BROKER_SCHEMA` still wins over
that fallback. Migrations use `MODULITH_DB_SCHEMA` or `modulith migrate
--schema orders`. The raw alternative is the packaged command's global `-x`
option before `upgrade`:
`alembic -c <packaged-alembic.ini> -x schema=orders upgrade head`.
Schema identifiers receive the same validation through every entry point.
Enabling a named migration schema does not move data and refuses to abandon
existing modupy tables or Alembic history in `public`; see
[Migration Guide](../MIGRATION_GUIDE.md) Step 5.

### Postgres and PgBouncer settings for `advisory_lock`

`claim_strategy = "advisory_lock"` is Postgres only; the Cookbook's
[Coordinating concurrent sweepers](COOKBOOK.md#coordinating-concurrent-sweepers)
compares the three strategies. The strategy holds a session-level advisory lock
on a dedicated connection while a row is delivered, and every other sweep skips
a row whose lock is held. The lock lives as long as that Postgres session. When a
process dies on a live host, its kernel closes the socket and the lock is
released at once. After a host loss or a network partition nothing closes the
socket, and the row stays locked until Postgres drops the dead session through
TCP keepalive. With stock Linux defaults (7200 s idle, then 9 probes 75 s
apart) that takes about 2 h 11 min.

**Shorten the wait.** Lower the server's `tcp_keepalives_idle`,
`tcp_keepalives_interval` and `tcp_keepalives_count`; 60, 10 and 3 give about
90 s. Lock connections are opened with the outbox engine's connect arguments,
so a setting passed there reaches them. The engine modupy builds from
`outbox_url` takes no `connect_args`, so with a psycopg driver put the settings
in the URL's `options` query parameter:

```toml
[tool.modulith]
outbox_url = "postgresql+psycopg://app@db/mydb?options=-c%20tcp_keepalives_idle%3D60%20-c%20tcp_keepalives_interval%3D10%20-c%20tcp_keepalives_count%3D3"
```

Setting them on the database role (`ALTER ROLE app SET tcp_keepalives_idle = 60`
and likewise the other two) or in `postgresql.conf` works with any driver. An
`asyncpg` URL cannot carry them: the connection fails on the unknown query
parameter. For an engine you build yourself, pass them in `connect_args`; the
Cookbook shows the form for both drivers. Lock connections come from a second
pool that copies the engine pool's listeners when the first advisory delivery
builds it, so a pool listener (`connect`, `checkout`) registered afterwards
never runs for them, and a listener registered on the engine for statement
events such as `before_cursor_execute` never does. Set per-connection settings
in `connect_args`, or on the pool before the first advisory delivery.

- **Unix-domain sockets ignore them.** Postgres ignores these settings on a
  connection over a Unix-domain socket and reads them as 0, so they matter only
  where the URL names a host and the connection is TCP.
- **psycopg's `options` replaces the URL's.** An `options` entry in
  `connect_args` replaces any `options` in the URL, such as a `search_path`, so
  put every `-c` setting in one `options` value.
- **A hung process keeps its session.** A process that hangs without exiting
  keeps its session, and so its locks, until it resumes or exits. Its host's
  kernel still answers the keepalive probes, so no keepalive setting shortens
  that. A fork-started child that outlives the process keeps the session too;
  the Cookbook covers that case.
- **Under `"lease"`, a fork-started child can keep row locks.** A claim or
  completion transaction holds row locks until it commits. If the process dies
  inside one while a forked child still holds a copy of that connection's
  socket, the session stays idle in its open transaction, and every sweep skips
  those rows until the child exits or Postgres ends the session. Set
  `idle_in_transaction_session_timeout` on the outbox's role so that Postgres
  ends it: `ALTER ROLE app SET idle_in_transaction_session_timeout = '60s'` (it
  applies to sessions opened afterwards). Pick a value above the longest time
  any transaction on that role legitimately sits idle between two statements, a
  listener's included, because the setting ends those sessions too. Lock
  connections run in AUTOCOMMIT, so they are never idle inside a transaction
  and the setting does not end them.
- **Set `idle_session_timeout = 0` for the outbox's role.** A lock
  connection sits idle while its listener runs, so ending that session releases
  the lock mid-delivery and a peer's sweep can deliver the row again. A role
  that leaves the setting unset inherits the database's or the server's value,
  so set it: `ALTER ROLE app SET idle_session_timeout = 0` (it applies to
  sessions opened afterwards). Then run `SHOW idle_session_timeout` in a session
  that logs in as the role the lock sessions use; a setting for that role in one
  database (`ALTER ROLE app IN DATABASE mydb SET ...`) overrides the role-wide
  one.
- **Behind PgBouncer,** use session pooling (`pool_mode = session`, the
  default) and never transaction or statement pooling: advisory locks need a
  server session that stays with one client connection. The server's keepalive
  then watches PgBouncer, not your process, so shorten the wait with PgBouncer's
  own settings. `tcp_keepalive` is on by default but uses the operating system's
  timings, so set `tcp_keepidle`, `tcp_keepintvl` and `tcp_keepcnt`. Do not rely
  on the per-connection `options` or `server_settings` there: PgBouncer raises
  an error for a startup parameter it does not track, or ignores it when
  `ignore_startup_parameters` lists it. Two more PgBouncer settings decide
  whether the lock survives:
  - `client_idle_timeout` closes a client connection that has idled longer than
    it. A lock connection idles while its listener runs, so keep it at its
    default of `0` (disabled). A nonzero value must exceed your longest delivery
    and, as PgBouncer advises, the client's connection lifetime settings. A
    `[users]` entry for the outbox's user overrides the global value.
  - `server_reset_query` runs when PgBouncer releases a server connection, which
    under session pooling is after the client disconnects, never while it is
    connected. Keep the default `DISCARD ALL`: it includes
    `pg_advisory_unlock_all()`, so a lock on a closed connection is dropped,
    while a lighter query such as `DEALLOCATE ALL` leaves it on the pooled
    session. Leave `server_reset_query_always` at `0`: set to `1`, PgBouncer
    also runs the reset query in transaction-pooled pools, after each
    transaction.

---

## Process-Per-Module Topology

![modulith run starts a main process holding the proxy on port 8000 and the supervisor, plus one worker process per module, connected by the built-in SHM broker](images/processes.svg)

Split modules across separate worker processes for independent scaling, deployment, and lifecycle. Events flow through a broker: the built-in `shm` broker by default ([Default Broker: `shm`](#default-broker-shm)), a database (SQLite, Postgres or MySQL), Redis Streams, or other transports.

**Actuator note for every recipe in this section.** `modulith run` binds `--host 0.0.0.0` by default, and the default `actuator_mode="auto"` leaves `/_modulith/*` unmounted there unless a token is configured (a startup warning says so), so the health probes further down have nothing to call. Export a token if you want them; [Actuator Access](#actuator-access-_modulith) has the modes and the rules:

```bash
export MODULITH_ACTUATOR_TOKEN="$(openssl rand -hex 32)"
```

### Behind nginx or a load balancer

nginx on the same host, in front of `--topology processes`:

```bash
FORWARDED_ALLOW_IPS=127.0.0.1 modulith run myapp.main:app --topology processes --host 127.0.0.1
```

```nginx
server {
    listen 80;                             # 443 ssl in production
    client_max_body_size 10m;              # nginx's default is 1m; modupy's own cap is 10 MiB

    location / {
        proxy_pass http://127.0.0.1:8000;
        proxy_http_version 1.1;
        proxy_set_header Connection "";
        proxy_set_header Host $http_host;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;
        proxy_read_timeout 300s;           # longer than your slowest response or quiet stream
    }

    location /_modulith/ {
        return 404;                        # keep the health endpoints off the public port
    }
}
```

**Forwarding headers.** The reverse proxy overwrites `X-Forwarded-For`,
`X-Forwarded-Proto`, `X-Forwarded-Host`, and `X-Forwarded-Port` from the
connection it accepted, and strips any client-supplied `Forwarded` or
`X-Real-IP` — a client cannot spoof its own IP, scheme, host, or port to a
worker. Behind a TLS-terminating ingress or load balancer, this means the
proxy itself sees the ingress as the client unless you configure trust: set
uvicorn's `FORWARDED_ALLOW_IPS` (env var: the ingress's address or CIDR, such
as `10.0.0.0/8`) **on the proxy process only**
so `request.client`/scheme reflect the real client before this overwrite runs.
Unset, the proxy trusts these headers from no address, 127.0.0.1 included
(uvicorn's own default trusts it), so a client reaching the proxy through an
SSH tunnel or `kubectl port-forward` cannot spoof them either; an nginx on the
same host that sets them needs `FORWARDED_ALLOW_IPS=127.0.0.1`.
The first `X-Forwarded-For` or `X-Forwarded-Proto` that arrives from an address
it does not trust logs one WARNING, `ignored X-Forwarded-For/X-Forwarded-Proto
from <address>`, once per process: when that address is your ingress, add it.
Do not set it to `*`: that takes the first address in `X-Forwarded-For`, which
the client itself writes when the ingress appends to the header, as nginx's
`$proxy_add_x_forwarded_for` does.
Workers run with the default `FORWARDED_ALLOW_IPS` and trust forwarded headers
only from the local proxy at 127.0.0.1.
`X-Forwarded-Port` is the port the proxy's socket accepted the connection on,
never the one a `Host` header names (the scheme's default, 80 or 443, when the
proxy listens on a Unix socket), and `X-Forwarded-Host` is the `Host` header as
received. Behind an ingress, `X-Forwarded-Port` is therefore the proxy's own
port, not the public one the client used. A `Host` header whose port is not a number from 0 to 65535 gets `400`
on every path, the actuator included, and no worker sees the request.

<<<<<<< HEAD
**Links a module builds.** In a worker `request.url_for(...)`, `request.base_url` and `request.url` name the worker's own address, `http://127.0.0.1:9002/orders/ord-1`, not the public one as with one process. The proxy corrects a `Location` header, so redirects work; it leaves response bodies and other headers such as `Link` and `Content-Location` as the module wrote them. Send the path, which a client resolves against the address it called, in either topology:

```python
request.url_for("read_order", order_id=order_id).path  # "/orders/ord-1"
```

Where the link needs a host, in an email or a webhook, put your public base URL from your own settings in front of that path.

||||||| 4145127
=======
**Public URLs.** A worker receives the `Host` header the proxy received, so
`request.url`, `request.base_url` and `request.url_for(...)` give the public
address, as they do in one process. A client's own `X-Forwarded-Host` never
changes them. Two settings outside modupy matter:

- The ingress must pass the client's `Host` on, as it must for the application
  in one process. nginx sends its upstream's name unless you set
  `proxy_set_header Host $host;`.
- `Host` is whatever the client sent. If a module puts it into a link that
  leaves the request, such as a password-reset e-mail, let only your own host
  names through the ingress. `TrustedHostMiddleware` in `main.py` does not run
  in a worker.

A redirect to the address the client used, including FastAPI's own
trailing-slash redirect, reaches the client as a path (`Location: /orders/`). Any
other redirect target is passed on unchanged.

**Idle connections.** A server must keep an idle connection open longer than the load balancer in front of it does. If it closes one first, a request the balancer sends on it at that moment fails, and the client gets a 502 now and then. uvicorn's own default is 5 seconds, so `modulith run` sets 75, longer than the 60 of AWS and nginx, and a container from `modulith k8s-manifest` or `modulith extract` sets 620, longer than the 600 of Google Cloud. For a balancer with a longer idle timeout (Envoy and Istio: one hour) set `UVICORN_TIMEOUT_KEEP_ALIVE` to more seconds than that. A uvicorn you start yourself needs the variable or `--timeout-keep-alive` too.

>>>>>>> 26ac8f8
**Request targets.** The proxy forwards the path to the matched module's worker without decoding it, so an encoded `%2F` stays one segment. httpx percent-encodes a few characters on the way out (`"`, `<`, `>`, `` ` ``, `{`, `}`), which leaves the decoded path unchanged. The proxy answers `400` for a request-target, as the server's HTTP parser presented it, that does not start with `/` or that contains a `.` or `..` path segment, literal or percent-encoded, and contacts no worker for it. It connects to each worker's loopback port directly and ignores `HTTP_PROXY`, `ALL_PROXY` and related proxy variables in its environment.

<<<<<<< HEAD
**WebSockets.** The proxy forwards HTTP only: a WebSocket handshake gets `403`. A module with WebSocket routes needs the single-process setup.

**Query strings in logs.** The `modulith.proxy` logger never logs query strings, and neither do the other lines that name a request target. On the proxy and on every worker, each uvicorn access line (`INFO`) keeps the client, method, path, HTTP version and status and drops the request target from its first `?` on, so a token passed as a query parameter does not reach the logs. A WebSocket handshake line (`"WebSocket …" [accepted]`, `403` or a rejection status) loses its query string the same way. The proxy forwards through httpx, whose `HTTP Request: GET <url> "HTTP/1.1 200 OK"` line (one per forwarded request and per readiness probe, naming the worker that answered) shows only with `--log-level debug` and also loses its query string, in the process that runs the proxy. A worker the generated Kubernetes manifests or the Dockerfile from `modulith extract` start gets the same filters, because the worker app installs them itself. Without `--topology processes`, `modulith run` and `modulith dev` start plain uvicorn on your own application and leave its logs as they are. `modulith run --log-level warning` switches all of these lines off, together with every other `INFO` line.
||||||| 26ac8f8
**Query strings in logs.** The `modulith.proxy` logger never logs query strings, and neither do the other lines that name a request target. On the proxy and on every worker, each uvicorn access line (`INFO`) keeps the client, method, path, HTTP version and status and drops the request target from its first `?` on, so a token passed as a query parameter does not reach the logs. A WebSocket handshake line (`"WebSocket …" [accepted]`, `403` or a rejection status) loses its query string the same way. The proxy forwards through httpx, whose `HTTP Request: GET <url> "HTTP/1.1 200 OK"` line (`INFO`, one per forwarded request and per readiness probe) also loses its query string, in the process that runs the proxy. A worker the generated Kubernetes manifests or the Dockerfile from `modulith extract` start gets the same filters, because the worker app installs them itself. Without `--topology processes`, `modulith run` and `modulith dev` start plain uvicorn on your own application and leave its logs as they are. `modulith run --log-level warning` switches all of these lines off, together with every other `INFO` line.
=======
**While a worker starts.** The proxy listens before the workers answer. A request for a module whose worker is still starting waits for it, up to 10 seconds, and then gets `503` with `Retry-After: 2` and `{"detail": "module 'orders' is still starting; try again in a moment"}`. A worker that crashed once is waited for in the same way. One that crashes again without a healthy run of 60 seconds in between is not, so a crash loop never holds requests up: they get `502` `{"detail": "backend unreachable"}` at once, until the worker answers again. `modulith dev --topology processes` keeps the port open while it restarts the workers after a change (on Linux and macOS), so a request made at that moment waits too, and for longer than 10 seconds when the workers need long to stop and start: the 10 seconds count from the moment the new proxy takes the request.

**What the terminal shows.** At the default `--log-level info`, `modulith run --topology processes` prints one line for each thing that happens. All of them are `INFO` unless noted:

- `ready on http://127.0.0.1:8000 after 2.4s: every worker answers` ends the start. While it takes longer than 10 seconds, `still starting after 10s: orders` names the workers it waits for, and again after 20, 40 and so on. When some worker was given up, the line is a `WARNING`, `http://127.0.0.1:8000 is up without orders, which did not start`.
- One line per request, from the proxy: `127.0.0.1:40524 - "GET /orders/ord-1 HTTP/1.1" 200 OK (orders)`. The name at the end is the worker that answered (`orders-1` for a second replica), and `(orders is starting)` or `(orders did not answer)` goes with a 503 or 502 of the proxy's own.
- `worker orders exited with code 1; restarting in 1.0s` (`WARNING`), then `worker orders answers again, 3.1s after it exited`.
- `supervisor stopped` ends the stop. `still waiting for orders to stop, 30s at most` names a worker that takes longer than 5 seconds.

`--log-level debug` adds what each process does: the `spawned worker` line with its port and pid, uvicorn's start and stop lines and access lines of every worker, and httpx's `HTTP Request:` line for each forwarded request and readiness probe. A worker without a supervisor, in a generated pod or an extracted service, is the only one to log its requests, so it prints its access and lifecycle lines at `INFO`.

**Query strings in logs.** The `modulith.proxy` logger never logs query strings, and neither do the other lines that name a request target, at any level. On the proxy and on every worker, each uvicorn access line keeps the client, method, path, HTTP version and status and drops the request target from its first `?` on, so a token passed as a query parameter does not reach the logs. A WebSocket handshake line (`"WebSocket …" [accepted]`, `403` or a rejection status) loses its query string the same way, and so does httpx's `HTTP Request: GET <url> "HTTP/1.1 200 OK"` line in the process that runs the proxy. A worker the generated Kubernetes manifests or the Dockerfile from `modulith extract` start gets the same filters, because the worker app installs them itself. Without `--topology processes`, `modulith run` and `modulith dev` start plain uvicorn on your own application and leave its logs as they are. `modulith run --log-level warning` switches all of these lines off, together with every other `INFO` line.
>>>>>>> 081e4a9

**Connection pool.** The proxy holds one upstream connection per in-flight request until the response has finished streaming, so long-polls, server-sent events and slow downloads each occupy one for their whole duration. Each worker replica has a pool of its own, bounded by `MODULITH_PROXY_MAX_CONNECTIONS` (default `1000`), so a worker that stops answering fills only its own pool and requests to the other workers still go through. A client that disconnects before the response starts frees its connection at once, without waiting for the worker. A request that finds every connection to its worker busy for 5 seconds gets `503` `{"detail": "proxy connection pool exhausted"}`; the worker is not marked down, and `/_modulith/health` and identity probes use a separate pool, so a full request pool cannot fail readiness. That probe pool holds 100 connections, or one per worker replica when the deployment runs more than 100, so a readiness poll never queues behind it; polls that overlap share one probe per worker, so a stalled worker holds one probe connection however often the orchestrator polls. The warning it logs names the pool that ran out, `request` or `health-probe`. Raise the bound for many concurrent long-lived requests to one worker, keeping the proxy's open-file limit (`ulimit -n`) above it times the number of worker replicas. The proxy keeps up to 20 idle connections per worker replica for reuse and closes the rest as their responses end. `modulith run` starts each worker with a 30-second keep-alive, longer than the 5 seconds the proxy keeps an idle connection, so a worker does not close a connection the proxy is about to reuse.

### Default Broker: `shm`

`--topology processes` with no broker configured uses `shm` (shared memory), so there is nothing to install or run. Events are stored in a SQLite file on the local machine. A memory-mapped ring only tells consumers that new work was committed, and they always read the work itself from SQLite, so a missed hint only delays them. It serves one host: use a database or Redis broker to span machines.

```bash
pip install 'modupy[fastapi,cli]'
MODULITH_BROKER_STATE_DIR=/var/lib/myapp/modulith \
  modulith run myapp.main:app --topology processes
```

modupy creates a missing state directory with mode 0700. One that already exists must already be 0700 (`chmod 700 /var/lib/myapp/modulith`): modupy never changes an existing directory's permissions and stops with a `ConfigurationError` instead. The directory and the SQLite file must also be owned by the user that runs the service, and no ancestor directory of the state directory may let another user swap the private directory out: an ancestor owned by anyone but the service user or root is refused, sticky bit or not, since its owner can rename what it holds; an ancestor writable by others is refused unless it has the sticky bit (like `/tmp`), and a group-writable one is refused unless its group is the service user's own group (the umask 002 layout, where each user has a private group). On Linux, an ancestor with a POSIX ACL entry giving another user or group write access is refused too (`getfacl` lists the entries); other ACL systems are not read. Three details:

- A symlink on the way is followed only when root owns it and it sits in a directory of root's that nobody else can write, such as `/home` to `/var/home` or macOS's `/tmp`. The same rules then apply to the real directories behind it. Any other symlink is refused, your own included.
- Whoever owns `/` counts as root. In a user namespace that maps only your user (`bwrap`, `unshare`), that is how the host's root shows up. The kernel shows every other unmapped user the same way, so there the check cannot tell them from root.
- An ancestor owned by the user who also owns the working directory gets a `WARNING` instead of a refusal, because that user already controls the code being run: root in a development container, on a project mounted from the host. This applies only while neither directory is writable by a group or by others.

The refusal names the directory and what to change: its owner, its write access or ACL entry, or what moves the state below a directory the service user or root owns: `[tool.modulith.broker_options].state_dir` (`MODULITH_BROKER_STATE_DIR`), a `url` (`MODULITH_BROKER_URL`) in place of the database broker's embedded file, `hint_path` (`MODULITH_BROKER_HINT_PATH`) for an SHM hint file `hint_path` puts elsewhere, or, for an `ShmBroker` built in code, its `db_path` or `shm_name` argument. Windows has no such checks.

**Set `state_dir` for the SHM broker in production.** Without it, the `shm`
store lives in a per-user directory named after a digest of the package's
resolved install path (symlinks followed). The same code deployed to another
path — a new `releases/<ts>` behind a `current` symlink, a new venv, another
checkout — therefore opens a new, empty store, and the old store's undelivered
and retained events are never delivered. Pin the location:

```toml
[tool.modulith.broker_options]
state_dir = "/var/lib/myapp/modulith"   # or MODULITH_BROKER_STATE_DIR
```

An absolute `sqlite_path` (or a filesystem `url`) also pins the store. At
startup, the `modulith run` process logs the SQLite store path at INFO, marked
as explicit or as the default location. Worker processes log the same line only
when the application configures logging at INFO. `modulith run --topology
processes` also logs a warning while the store sits in the default state
directory.

### A. SQLite Database Broker (Zero Infrastructure)

```bash
pip install 'modupy[fastapi,cli,database]' aiosqlite
MODULITH_BROKER=database \
  MODULITH_BROKER_URL=sqlite+aiosqlite:////path/to/broker.db \
  modulith run myapp.main:app --topology processes
```

> **Single-host only.** All workers must access the same SQLite file, so this mode works only on a single machine: the broker runs the file in WAL mode, which does not work over a network filesystem. For multi-host deployments, use Postgres or Redis instead.

**In memory.** In a single process, such as a test, the broker also takes an in-memory SQLite URL: `sqlite+aiosqlite://`, `sqlite+aiosqlite:///:memory:`, or a SQLite URI with `mode=memory` and `uri=true` (or `uri=1`). Each gives the broker a database of its own that lasts as long as the broker, also when a cancelled call makes it replace its connection. Outside URI mode SQLite ignores `cache=shared`, so `?cache=shared` alone changes nothing. Only a shared-cache URI whose path starts with `file:`, such as `sqlite+aiosqlite:///file:events?mode=memory&cache=shared&uri=true`, is opened as given, so every broker in the process with that URL uses the same database. Any other shared-cache URI with `mode=memory`, `:memory:` or an empty path, such as `sqlite+aiosqlite:///events?mode=memory&cache=shared&uri=true` or `sqlite+aiosqlite:///:memory:?cache=shared&uri=true`, is refused with a `ConfigurationError`: in a URI SQLite opens a path that does not start with `file:` as a file. `--topology processes` refuses an in-memory URL, since each worker would get a database of its own.

Adopting the packaged Alembic migrations after the broker has already
self-bootstrapped its own tables is supported: `modulith migrate --url <broker
url>` (or the raw `alembic upgrade head`) stamps
cleanly over a database the broker created, since migrations `0002`, `0004`
and `0006` inspect the schema first and skip any table, index or column that
already exists rather than failing on a duplicate.

That inspection needs a connection, so offline output skips nothing. Only the
raw command has an offline mode (`alembic upgrade head --sql`); `modulith
migrate` always connects. The offline script creates every table and index of
`0002` and `0004` unconditionally, and `0006` adds `broker_message.dispatch_started`
with a plain `ALTER TABLE ... ADD COLUMN`. Apply that script only to a database
without those objects: a `broker_message` table the broker created already has
the `dispatch_started` column.

**What changes:**
- Each module runs in a worker process: its own by default, or, with `own_process`, the named modules alone and every other module in one worker they share.
- A reverse proxy (`modulith/proxy.py`) routes HTTP requests to the correct worker.
- Events published by one module are persisted to the broker database and fanned out to subscribed workers.
- Listeners in other modules run in their own processes and are invoked via async message dispatch.

**What answers differently over HTTP.** A worker serves its module's `router`
under `/<module>` and nothing else; `main.py` never runs there. `modulith run`
and `modulith dev` import `main.py` once at startup, in a short-lived process,
and print one warning for each kind of difference they find. `modulith k8s-manifest`
and `modulith extract` do the same, since pods and extracted services run workers
too; they look for the app in `myapp/main.py`, `myapp/app.py`, `main.py` and
`app.py`, under the name `app`:

| Startup warning | What it means | What to do |
|---|---|---|
| `sets up what no worker runs` | middleware, `dependencies=`, exception handlers and `configure()` options of `main.py` have no effect in a worker | put checks on the module's `router`, middleware in a proxy in front of modupy, options in `[tool.modulith]` or `MODULITH_*` variables |
| `does not serve these routes, but workers do` | a module's `router` that `main.py` leaves out, or API docs it turns off, become public | take the routes off that `router` or guard them there; block the docs URLs in the ingress |
| `serves URLs that answer 404 under the process topology` | routes on the app itself, mounts, and a router mounted under another prefix | mount each router at `/<module>`; move the app's own routes onto a module's `router` |
| `WebSocket routes answer 403` | the proxy forwards HTTP only | use server-sent events, or `--topology single` |
| `check of myapp.main:app skipped` | the app could not be read: no such module, its import failed or took over 5 seconds (30 for `k8s-manifest` and `extract`), or it is not a FastAPI or Starlette app | check by hand what the warning lists; nothing was verified |

The warnings never stop the start. The app may be a factory, may be wrapped in
ASGI middleware that keeps the app it wraps as `.app`, and may mount other
FastAPI apps; all three are looked through.

**Characteristics:**
- No Redis or other external infrastructure needed
- Single database (SQLite or Postgres) is the inter-process broker
- Each module is independently restartable
- Ideal for: single-host deployments where process isolation improves fault tolerance and independent restartability without requiring external infrastructure

**The database broker runs every call on the loop that owns its engine.** An
asyncpg or aiomysql connection only works on the event loop that opened it,
and the broker keeps one connection pool. The first event loop to use the
broker owns that pool. In a worker, that is the app loop, because the consumer
subscribes there at startup. A call from any other loop, such as
`publish_sync()`'s daemon-thread loop in a sync view, is submitted to the
owning loop and waits for it there. Pool sizing plays no part in this.

This has two consequences:

- The owning loop must stay running and unblocked. A marshalled call waits on
  it, so an owner blocked in synchronous code hangs every call from other
  loops until it unblocks. `publish_sync()` already refuses to run on a thread
  whose loop is running.
- When the owning loop has stopped or closed, the next calling loop takes
  ownership and replaces the connection pool. The old pool's connections
  belong to the stopped loop and cannot be reused, so its idle ones are
  terminated at once: a SQLite connection stops its thread and closes its
  database, and a PostgreSQL (asyncpg) connection ends its server session.
  aiomysql closes a connection only through its loop, so modupy shuts a MySQL
  connection's socket down, which ends its session. Each socket's file
  descriptor is still closed only by the garbage collector. A call submitted to a running owner that
  stops before serving it fails with a `RuntimeError`. A call to an owner that
  keeps running but does not start it within 30 seconds fails with a
  `TimeoutError`. Neither wait is configurable. Once the owner starts a call,
  it runs as long as it would there, so a publish under the `wait`
  no-subscriber policy keeps its full `no_subscriber_wait_timeout_seconds`.

modupy logs one warning the first time a call arrives from a second loop.

<<<<<<< HEAD
**After `os.fork()`.** A child forked after the parent used the broker or an
outbox store, such as a fork-started `multiprocessing` or
`ProcessPoolExecutor` child, starts as a new process would. The broker has
no owning loop there, so the child's first loop owns it, and the broker's
engine and each store's engine get a new connection pool, as do the store's
lock pools; the application's own sessions on such an engine use the new pool
too. The parent's loops never run in the child, and the child never uses,
ends or closes the connections it copied: that would take over or end the
parent's sessions. It keeps them unused, their sockets open, until it exits.
The SHM broker works in such a child too: a fork first waits for the broker's
SQLite call under way and closes its connection, and the parent and the child
each open one of their own on their next call.

**Closed connections.** On PostgreSQL and MySQL, the engine modupy builds from
the broker URL tests a pooled connection each time a call takes it and
replaces one the server has closed, so the first call after a database
restart does not fail. The test is one round trip to the database: on
asyncpg, a `SELECT 1` modupy sends outside a transaction (SQLAlchemy's own
test wraps its query in `BEGIN` and `ROLLBACK`, three round trips); on
psycopg, SQLAlchemy's own; on aiomysql and asyncmy, the driver's ping, called
as every SQLAlchemy 2 release accepts (SQLAlchemy's own test, before 2.0.50,
fails with `TypeError` once PyMySQL 1.2 is installed). Measured on SQLAlchemy
2.0 and 2.1 through a proxy that adds about 3 ms per round trip, the test sent
one more request per call on every driver and took 0.9 to 1.2 round trips:
about 1 ms per call over a network with a 1 ms round trip, and under 1 ms
with the database on the same host.
`broker_options.pool_pre_ping = false` (`MODULITH_BROKER_POOL_PRE_PING=false`)
turns the test off: the first call on a connection the server has closed then
fails, and the calls after it reconnect. A call cancelled during the test or
during a query, such as by a request timeout, gives its connection's pool slot
back at once, also when the cancel interrupts the close of that connection,
so the next call does not wait out `pool_timeout` and fail. The `postgres`
extra requires psycopg 3.3.9 or newer because older releases raise
`ProgrammingError` there in place of the cancel. This pool relies on
SQLAlchemy internals; on a release without them, or where one of them takes
other parameters, modupy logs a WARNING at startup and uses SQLAlchemy's own
pool. An engine you build yourself and pass
as `DatabaseBroker(engine=...)` is used as you built it:
`create_async_engine(..., pool_pre_ping=True)` runs SQLAlchemy's own test,
three round trips on asyncpg, and a call cancelled during it can hold its
pool slot until the garbage collector runs.

||||||| 4145127
=======
**SQLite writes one event at a time.** A burst of `publish()` calls in one
process queues, and each call waits up to 30 seconds for its turn. A longer queue
fails with `TimeoutError: the SQLite database broker is still busy with earlier
writes`. For a sustained load use the `shm` broker, Postgres or MySQL.

>>>>>>> 26ac8f8
The database broker needs `FOR UPDATE SKIP LOCKED` to claim messages: MySQL
8.0.1 or newer, or MariaDB 10.6 or newer. A consumer connected to an older
server fails at startup with a `ConfigurationError` that prints the server's
`SELECT VERSION()` string unchanged, with both minimums. The gate trusts
that string alone and has no override: a fork or vendor build whose string
the check cannot read as a supported release is refused even when the server
<<<<<<< HEAD
supports the clause. There is no unlocked fallback, because without the clause
two consumers would claim the same rows.

**MySQL transactions.** On MySQL and MariaDB, the engines modupy builds, from
the broker URL and from `outbox_url`, run at READ COMMITTED. At MySQL's default,
REPEATABLE READ, ordinary publishers and consumers deadlocked, and `publish()`
raised `1213 Deadlock found`. READ COMMITTED needs row-based binary logging
(`binlog_format` `ROW`, MySQL's default, or `MIXED`): with `STATEMENT`, writes
fail with error 1665. An engine you build yourself and pass as
`DatabaseBroker(engine=...)` keeps its level; give it
`isolation_level="READ COMMITTED"`. On either engine, a broker transaction that
ends in a deadlock (1213) or a lock wait timeout (1205) runs again, at most
three times in all, before the error reaches the caller.

The `database` extra keeps PyMySQL below 1.2.1, because aiomysql 0.3.2, its
latest release, imports a PyMySQL function that 1.2.1 removed. With PyMySQL
1.2.1 or 1.2.2 installed anyway, `import aiomysql` fails with `ImportError`;
from 1.2.3 on, the name is back as a string, so every query with a `bytes`
value fails with `TypeError: 'str' object is not callable`, which includes
every publish to the broker.
||||||| 4145127
supports the clause. There is no unlocked fallback, because under InnoDB's
REPEATABLE READ two consumers would claim the same rows.
=======
supports the clause. There is no unlocked fallback, because two consumers
would claim the same rows.
>>>>>>> 26ac8f8

**Configuration:**

In `pyproject.toml`:
```toml
[tool.modulith]
broker = "database"
topology = "processes"

[tool.modulith.broker_options]
url = "sqlite+aiosqlite:////path/to/broker.db"  # or postgresql+asyncpg://user:pass@host/db
```

Or via environment:
```bash
export MODULITH_BROKER=database
export MODULITH_BROKER_URL=sqlite+aiosqlite:////path/to/broker.db
modulith run myapp.main:app --topology processes
```

**Module assignment:**

By default, `modulith run --topology processes` detects subpackages and assigns one worker per submodule.

To customize worker counts per module, configure in `pyproject.toml`:
```toml
[tool.modulith.workers]
orders = 2         # 2 workers for orders module
inventory = 3      # 3 workers for inventory module
notifications = 1  # 1 worker for notifications (default)
```

Or override entirely via `--workers` JSON flag:
```bash
modulith run myapp.main:app --topology processes \
  --workers '{"orders": 2, "inventory": 3, "notifications": 1}'
```

### B. Redis Streams Broker

```bash
pip install 'modupy[fastapi,cli,redis]'
export REDIS_PASSWORD="$(openssl rand -hex 16)"   # any password; Redis and modupy must use the same one
docker run -d -p 127.0.0.1:6379:6379 redis:7-alpine redis-server --requirepass "$REDIS_PASSWORD"

MODULITH_BROKER=redis-streams \
  REDIS_URL="redis://:$REDIS_PASSWORD@localhost:6379" \
  modulith run myapp.main:app --topology processes
```

The Redis image sets no password, so the command above requires one and publishes the port on the loopback interface only. Never publish an unauthenticated Redis port. To span several hosts, run a Redis you secure yourself and point `REDIS_URL` at it.

**Characteristics:**
- Scales to high throughput
- Automatic consumer group management
- Built-in dead-letter handling
- Ideal for: high-volume deployments with Redis infrastructure already in place

**⚠️ Redis Durability Caveat:** XADD MAXLEN `~` (approximate trimming) is blind to consumer-group PEL state. An undersized `max_stream_len` can permanently drop unacked entries, violating at-least-once delivery. Size `max_stream_len` well above worst-case backlog: **publish_rate × (consumer_downtime + processing_latency + reclaim_min_idle_ms)**. Default SHM and database brokers are NOT affected.

A worker logs what the cap cost at `ERROR`: a trimmed pending entry by its id, and entries trimmed before the module read them by their number (`at least N event(s) on <stream> were trimmed from the stream before group modulith-<module> read them and are permanently lost`), at most once per stream every 10 s. The second line needs Redis 7: Redis 6.2 does not count what a group has read, so there such a loss stays silent.

**Supported Redis versions:** Redis 6.2 or newer, because the consumer recovers pending entries with `XAUTOCLAIM`. A pending entry that `MAXLEN` trimmed is acknowledged and logged at `ERROR` on both 6.2 and 7: Redis 7 reports its id in the `XAUTOCLAIM` reply, while 6.2 answers with a nil row and keeps the entry pending, so the consumer finds it in the group's pending list, confirms with `XRANGE` that it is gone, and acknowledges it. Avoid Redis 7.0.0 to 7.0.3: when the entry the consumer is about to claim was trimmed, their `XAUTOCLAIM` claims the next idle entry instead, which then runs without waiting out its failure backoff. Redis 6.2, and 7.0.4 and later, claim only the entry named.

**Redis persistence:** the events live in Redis streams, so they are only as durable as the Redis behind them. Redis ships with the append-only file off (`appendonly no`) and takes periodic snapshots, which can lose the latest writes in a crash. For events to survive a crash or restart, set `appendonly yes`, choose an `appendfsync` policy, and keep Redis's data directory on a persistent volume, or use a managed Redis with AOF enabled. `everysec` (Redis's default policy) can lose about the last second of writes in a crash, `always` syncs every write at a large cost in speed, and `no` leaves flushing to the operating system. The Docker command above does none of this, so it suits a first try only. See [Redis persistence](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/).

**Redis must not evict the streams.** Do not point `REDIS_URL` at a cache with an `allkeys-*` `maxmemory-policy`: when its memory fills, Redis deletes whole streams with every event and consumer group in them, and nothing logs it. Use `noeviction`, where a publish into a full Redis fails instead, or a `volatile-*` policy, which only evicts keys that have an expiry (the streams have none).

**Tuning:**

The Redis adapter reads these environment variables:

```bash
export REDIS_URL="redis://:<password>@localhost:6379"  # connection URL
export MODULITH_STREAM_PREFIX=myapp            # stream key prefix (default modulith.events)
export MODULITH_STREAM_MAXLEN=100000           # XADD MAXLEN ~ cap (see caveat above)
export MODULITH_BROKER_DLQ_MAX_STREAM_LEN=1000000  # dead-letter stream cap (default: 10x the stream cap)
export MODULITH_BROKER_MAX_PAYLOAD_BYTES=1048576   # producer-side payload cap (default 16 MiB)
export MODULITH_BROKER_DISPATCH_CONCURRENCY=20     # listeners one worker runs at once (default 10)
```

A `REDIS_URL` that is not a valid Redis URL stops every command and worker with a `ConfigurationError` that names the setting it came from and never shows the password. With no URL set, modupy uses `redis://localhost:6379`, and a worker that finds no Redis there says so.

The other consumer-loop settings have no environment variable — set them in `pyproject.toml`. The two backoff values are the exception: `MODULITH_BROKER_RETRY_BACKOFF_BASE_SECONDS` and `MODULITH_BROKER_RETRY_BACKOFF_CAP_SECONDS` override them, as on the `shm` and `database` brokers.

```toml
[tool.modulith.broker_options]
dispatch_concurrency = 10          # listeners one worker runs at once
poll_block_ms = 1000               # XREADGROUP block timeout
reclaim_min_idle_ms = 60000        # idle threshold before a pending entry is claimed
max_delivery_attempts = 5          # attempts before dead-lettering
retry_backoff_base_seconds = 0.05  # extra wait past the threshold after one delivery, doubling per delivery
retry_backoff_cap_seconds = 5      # longest extra wait
```

A worker reads every stream its module consumes with one `XREADGROUP`, which returns as soon as any of them has an entry, so `poll_block_ms` is how long an idle read waits, not how long an event waits. When that read fails, for example because one subscribed key is no longer a stream, the worker reads each stream on its own for that round, so only the broken stream stops delivering and `/health` reports it as `degraded`.

The Redis client gets `socket_timeout = poll_block_ms / 1000 + 5` seconds (6 s by default) and `socket_keepalive = true`. `XREADGROUP BLOCK` is only a server-side timeout, so without these a hung server or a half-open connection would stall reads forever. Query options in `REDIS_URL` win over these defaults, for example `redis://cache:6379?socket_timeout=30&socket_keepalive=false`. Keep any `socket_timeout` you set above the block time, or every idle poll times out. With the timeout, a slow direct `publish()` raises `TimeoutError` instead of hanging.

Each process opens up to 100 connections for publishes, acknowledgements and claims, and each worker one more per event type it consumes, for its blocking read. Past 100 calls in flight, a call waits up to 20 s for a free connection and then fails with `No connection available.` To change the 100, add `max_connections` to the URL (`redis://cache:6379?max_connections=300`; it then also caps the blocking reads, so keep it above the number of event types a worker consumes). Keep Redis's own `maxclients` above the sum over all processes.

A worker runs up to `dispatch_concurrency` listeners at once and reads no more events while all its slots are taken, which leaves them to the module's other workers. Set it to 1 for listeners that must not overlap within one worker. To handle more events, raise it for listeners that wait on I/O, and add workers (`[tool.modulith.workers]`) for listeners that use the CPU. The read batch size is not tunable.

### C. Postgres Broker (Advanced)

For deployments where Postgres is the primary data store and you want a single database:

```bash
pip install 'modupy[fastapi,cli,database]'
MODULITH_BROKER=database \
  MODULITH_BROKER_URL=postgresql+asyncpg://user:pass@localhost/mydb \
  modulith run myapp.main:app --topology processes
```

Uses the `broker_message` and `broker_subscription` tables with `FOR UPDATE SKIP LOCKED` claims for lock-free fan-out. Supports multi-host deployments.

As with the SQLite broker above, running `modulith migrate` (or the raw
`alembic upgrade head`) after the broker has already self-bootstrapped is
supported — migrations `0002`, `0004` and `0006` skip tables, indexes and
columns that already exist rather than failing. On a `postgresql+asyncpg://`
URL both commands connect through `psycopg`, which the `postgres` extra
installs (`pip install 'modupy[postgres]'`). Offline `--sql` output has no
connection to inspect and skips nothing, so apply it only to a database
without those objects, as described above.

**Transactions.** The broker's own connections run in READ COMMITTED, whatever
the server's default is, and a transaction the server rolls back for a deadlock is
run again, so neither needs any setting. A MySQL server that logs its binary log
as statements (`binlog_format=STATEMENT`) refuses writes under READ COMMITTED. The
broker then keeps REPEATABLE READ and logs a WARNING, because publishes and
consumers deadlock under load there and only the retry hides it. Set
`binlog_format=ROW`, the default since MySQL 5.7.7.

**A server that stops answering.** A frozen server or a dropped network path gives
no error by itself, so the broker limits each wait. A direct `publish()` raises
`TimeoutError: the database at ... did not answer within 60s`. The limit is
`reclaim_stale_seconds` when you set that above 60. Connections that the server or
a firewall closed while they were idle are replaced without an error.

**Role privileges.** On first use the broker creates any missing table and adds
a missing `broker_message.dispatch_started` column to a table an older build
created, so the application role needs the right to alter those tables. An
application role that only reads and writes rows cannot, and migrating first
avoids the need: run `modulith migrate` with the table owner's credentials
before the application starts, which applies migration
`0006_broker_dispatch_started`. A role that does not own a table lacking the
column fails at start-up with a `ConfigurationError` that names the column, the
command and the migration. A role the database refuses a table to makes the
`modulith outbox` and `modulith broker` commands exit 1 with one line quoting
the refusal.

**Tuning:**

The values below are examples; the defaults are shown beside each variable.

```bash
export MODULITH_BROKER_BATCH_SIZE=200             # rows claimed per poll (default 100)
export MODULITH_BROKER_DISPATCH_CONCURRENCY=20    # rows dispatched in parallel per batch (default 10)
export MODULITH_BROKER_POLL_INTERVAL_MS=50        # idle poll cadence in ms (default 20); higher polls less often
export MODULITH_BROKER_POOL_PRE_PING=false        # test a pooled connection at checkout (default true); see Closed connections
```

### Sizing the Default SHM Store

The local `shm` broker keeps a publication while any of these holds:

- a subscribed group has not consumed it yet: an undelivered backlog, which
  includes a retired group that never consumes again;
- it is younger than `orphan_retention_seconds` (default 3600), even after
  every group has acked it, so late subscribers can replay it;
- a delivery of it is kept as a terminal row: every acked delivery under
  `completion_mode = "mark"`, and every dead letter in either mode, holds it
  until `retention_age_seconds` (default 259200, 3 days) after completion.

Its store (`max_store_bytes`, default 1 GiB) therefore caps the sustained
publish rate, not only the backlog:

```
sustainable publications/s ≈ max_store_bytes / (bytes per publication × longest retention above)
```

A 1 KiB payload with two subscribed groups uses about 1.8 KB of store, so the
defaults (delete mode, no dead letters) sustain roughly 165 publications/s; under
`completion_mode = "mark"` the 3-day terminal retention cuts that below
2.3 publications/s. Above that rate, every publish fails with "SHM SQLite store
is full"; a send the outbox makes waits in the outbox without spending an
attempt (see [Recovering from Broker Failure](#recovering-from-broker-failure)). Size `max_store_bytes` (or `MODULITH_BROKER_MAX_STORE_BYTES`) for the
longest retention, or shorten `orphan_retention_seconds` before the store
fills: each publication keeps the orphan retention stamped when it was
written, so shortening it frees nothing in a store that is already full.

A backlog frees space only as consumers drain it, or when
`modulith broker drop-group` removes a retired group. Until then a retired or
stopped group pins every publication to its targets. Only the supervisor of
`modulith run --topology processes` checks for a retired group at startup, and
its warning names the group only 24 hours after its last consumer activity; a
single-process or Kubernetes deployment gets none. Size for that backlog, or
drop the group with `--force` as soon as no host runs it.

A new `max_store_bytes` or `retention_age_seconds` applies to a process only
after it restarts. Every process that shares a store must use the same
`max_store_bytes`; restart them all after changing it. Each process enforces its
own limit on its own publishes, so a process with a larger limit fills the pages
that a process with a smaller limit reserves for its consumers, and the
smaller-limit process then has its publishes refused as store full.
`orphan_retention_seconds` is capped at 100 years (3153600000). A group that
subscribes after a publication replays it only within that window.

That window also decides how long a re-dispatch is recognised. The outbox sends
each row with its id as the publication id, and the store ignores a repeat of an
id it still holds, so a row dispatched twice (for example after a crash before
the outbox marked it complete) reaches each group once. The store holds a
publication for at least `orphan_retention_seconds` after it was written, and
longer while it keeps a delivery of it (the list above). A re-dispatch after
that creates the deliveries again, for every group subscribed to the target,
including a group that already acked the first one. Listeners must stay
idempotent past the retention window: nothing deduplicates a re-dispatch later.

Publishes are refused once the pages in use (the page count minus the free
pages) pass `max_store_bytes` less a 32-page consumer reserve (128 KiB at 4 KiB
pages); a store of fewer than 256 pages (1 MiB at 4 KiB pages) reserves one
eighth of its pages, rounded down, instead. Strictly, the numerator above is
`max_store_bytes` minus that reserve; at the 1 GiB default that is 0.01% and
does not change the estimate. The empty schema takes 13 pages (52 KiB at 4 KiB
pages), so a store under 56 KiB refuses every publish, and a 64 KiB store holds
about 50 publications of a few bytes each for one subscribed group.

Consumers can always claim, ack, fail, dead-letter and prune the backlog they
see, and a group can always subscribe, while publishes are refused: a consumer
write or subscription record that `max_store_bytes` refuses is retried past it,
so the store file can grow past the limit by the growth of rows it already holds
(claims, error text, mark-mode completions, prune tombstones). A subscribe
replay itself never grows the store past its publish budget: it replays the
retained publications the group lacks, oldest first, and stops 8 pages below the
budget, so a small publish that fit before the replay still fits right after it.
Under `completion_mode="mark"` it uses at most half the room left, which covers
claiming and acking its own rows when one group drains them and its listeners
succeed. Draining can still take the store past the budget, as any consumer
write can: failed and dead-lettered rows keep their error text, and under
`completion_mode="mark"` claiming and acking grows every row, including rows
other groups replayed. Publishes are then refused until prune frees pages or
`max_store_bytes` is raised. Measured on a store filled to its publish budget
with small publications and then drained by one group, acking every delivery
left the file at 0.97x (delete mode) to 1.17x (mark mode) of `max_store_bytes`.
Dead-lettering every delivery with a 500-character error, the most the
dispatcher stores, left it at about 3x in either mode. Larger payloads lower
that ratio and more groups failing the same publications raise it. The file does
not shrink afterwards, so budget disk for that growth if a listener can fail
every delivery.

The replay's 8-page headroom has two limits. The empty schema already takes 13
pages, so a store whose publish budget is under 21 pages (84 KiB at 4 KiB pages,
a `max_store_bytes` under 92 KiB), such as the 64 KiB store above, replays
nothing to a group that subscribes late: the replay is cut before its first row,
and the group receives only what is published after it subscribes. And in delete
mode a claim widens each row it claims in place, by about 0.03 page per row
(about 0.02 with a short module name, because the row records the consumer's
name, the module name plus 33 characters), while the headroom stays 8 pages. A
`batch_size` (`MODULITH_BROKER_BATCH_SIZE`, default 100) above about 250 can
therefore push the first claim batch of a cut replay past the budget, so
publishes are refused until the batch is acked and its pages come back.

A replay cut short logs one WARNING naming the group and the target, with the
replayed and skipped counts. The skipped publications reach that group only
through another replay. To replay them without losing work, do this in order:

1. Let the group's workers drain its backlog on that target. The `drop-group` in
   step 3 deletes every pending and claimed delivery the group holds there,
   replayed ones included, and a replay restores only publications still within
   `orphan_retention_seconds` of being written.
2. Once that backlog is empty, stop the group's workers.
3. Run `modulith broker drop-group <group> --target <target>`. Its confirmation
   prompt shows how many deliveries it deletes on that target; answer `n` and go
   back to step 1 unless the count is 0 or you accept losing that many.
4. Raise `max_store_bytes`.
5. Restart every process, before the skipped publications expire
   (`orphan_retention_seconds` after they were written). The WARNING states how
   many minutes remain until the earliest skipped publication expires; with the
   default hour that is often little, so do steps 1 to 5 as soon as it appears.
   The rest expire after it, so restarting later replays only those still
   retained.

Size `max_store_bytes` for the retained backlog before adding a listener to a
busy store. Consumers drain a store that was opened with a lowered limit the
same way; publishes resume once the drained store is back under the limit, and
an existing larger file keeps its size. Budget disk for the store's `-wal` file
on top: it is not counted, grows to about 4 MiB (SQLite's 1000-page
autocheckpoint) before checkpoints reuse it, grows further while a long read
blocks a checkpoint, and keeps its largest size. A subscribe's replay commits
in batches of 5,000 publications, so checkpoints run between batches: the
`-wal` file measured 4.1 MiB after replaying 50,000 publications and 4.6 MiB
after 200,000. Other processes can publish between batches, so a large replay
no longer holds the store's write lock until it finishes.

---

## Docker Deployment

Your application's `pyproject.toml` declares modupy and its extras as a
dependency (`dependencies = ["modupy[fastapi,cli,postgres]"]`, or
`modupy[fastapi,cli,database]` for the database broker). The extras belong to
modupy, not to your project, so `pip install '.[fastapi,cli,postgres]'` finds
none. Copy the source before installing, because `pip install .` builds
your package. The Dockerfile `modulith extract` generates follows the same
order. These images run as root, and so does the generated one.
[Running as a Non-Root User](#running-as-a-non-root-user) adds the lines that
drop privileges.

Run `modulith` commands in the directory that holds `pyproject.toml`, the
`WORKDIR` below. From a subdirectory, the CLI uses a `pyproject.toml` above it
unless that file, or a symlink or directory on the way to it, is less protected
than the subdirectory itself: owned by a user who is neither the current user,
root nor the subdirectory's owner, or writable by someone who cannot write to
the subdirectory. A source tree bind-mounted from the host works in a root
container, because your host user owns the subdirectory too. It is refused in a
directory the container's root created inside that tree: run the container as
the tree's owner there (`--user 1000:1000`).

### Single-Process

```dockerfile
FROM python:3.11-slim
WORKDIR /app
COPY pyproject.toml ./
COPY myapp/ ./myapp/
RUN pip install --no-cache-dir .
EXPOSE 8000
ENV MODULITH_OUTBOX=postgres
# Pass MODULITH_OUTBOX_URL (the business database's async SQLAlchemy URL) in at
# run time and never bake it into the image; run `modulith migrate` once per
# release with the same variable set.
# Longer than your load balancer keeps an idle connection (60 s on AWS and nginx).
ENV UVICORN_TIMEOUT_KEEP_ALIVE=75
CMD ["uvicorn", "myapp.main:app", "--host", "0.0.0.0"]
```

### Process-Per-Module

```dockerfile
FROM python:3.11-slim
WORKDIR /app
COPY pyproject.toml ./
COPY myapp/ ./myapp/
RUN pip install --no-cache-dir .
EXPOSE 8000
ENV MODULITH_BROKER=database
# Pass MODULITH_BROKER_URL (the broker database's async SQLAlchemy URL) in at
# run time and never bake it into the image.
# The supervisor binds 0.0.0.0, where actuator_mode="auto" only mounts
# /_modulith/* if a bearer token is configured. Pass MODULITH_ACTUATOR_TOKEN in
# at run time (never bake a secret into an image); omit it and the app still
# starts, just without the actuator.
CMD ["modulith", "run", "myapp.main:app", "--topology", "processes"]
```

With `docker-compose.yml`:

```yaml
services:
  app:
    build: .
    ports:
      - "8000:8000"
    environment:
      MODULITH_BROKER: database
      # Throwaway demo credentials: they must match the postgres service below.
      MODULITH_BROKER_URL: postgresql+asyncpg://modulith:modulith@postgres/mydb
      # Mounts /_modulith/* on the proxy; drop this line to leave it unmounted.
      MODULITH_ACTUATOR_TOKEN: ${MODULITH_ACTUATOR_TOKEN:?set MODULITH_ACTUATOR_TOKEN}
    depends_on:
      - postgres
      - redis  # if using redis broker

  postgres:
    image: postgres:16-alpine
    environment:
      POSTGRES_USER: modulith
      POSTGRES_PASSWORD: modulith
      POSTGRES_DB: mydb
    volumes:
      - postgres_data:/var/lib/postgresql/data

  redis:  # optional; not durable as written, see "Redis persistence" above
    image: redis:7-alpine

volumes:
  postgres_data:
```

The Postgres credentials are throwaway demo values, and this file publishes no Postgres port. Anywhere else, use a secret of your own.

### Running as a Non-Root User

To run as a non-root user, add these lines to any of the three Dockerfiles
after `RUN pip install`. `COPY` leaves its files owned by root whatever `USER`
says, so the `chown` follows it and gives the application directory to the new
user:

```dockerfile
RUN useradd --create-home --uid 10001 app \
 && chown -R app:app /app
USER app
```

**SHM broker state directory.** The default `shm` broker keeps its SQLite store
in a state directory, and the new user must own that directory. modupy creates
a missing one with mode 0700 and refuses an existing one with wider
permissions, so only its owner can use it. Neither Dockerfile above runs the
broker: the first has none and the second selects the database broker. A
container running `--topology processes` with no `MODULITH_BROKER` does.

Unless `MODULITH_BROKER_STATE_DIR` (or `state_dir`) names it, the directory is
`$XDG_STATE_HOME/modulith/<package>-<digest>`, or
`~/.local/state/modulith/<package>-<digest>` when `XDG_STATE_HOME` is unset. A
user whose home directory is missing or unwritable therefore fails at startup
with a `ConfigurationError` ("could not create private broker state
directory"); `--create-home` above prevents that. To keep the store on a
volume, pin the directory and create it in the image, owned by the new user:

```dockerfile
RUN useradd --create-home --uid 10001 app \
 && mkdir -p /var/lib/myapp/modulith \
 && chown -R app:app /app /var/lib/myapp/modulith \
 && chmod 700 /var/lib/myapp/modulith
USER app
ENV MODULITH_BROKER_STATE_DIR=/var/lib/myapp/modulith
```

Whatever you mount at that path must arrive owned by uid 10001 with mode 0700.
A new named volume inherits both from the image's directory. A path the image
lacks arrives owned by root with mode 0755, which modupy refuses. A bind mount
keeps the host directory's owner and mode, and a volume that an earlier root
container filled keeps its root ownership until you `chown -R` it to 10001.
[Default Broker: `shm`](#default-broker-shm) has the rest of the state directory
rules.

---

## Kubernetes Deployment

### Single-Process Service

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: myapp
  labels:
    app: myapp
spec:
  replicas: 2
  selector:
    matchLabels:
      app: myapp
  template:
    metadata:
      labels:
        app: myapp
    spec:
      containers:
        - name: app
          image: myapp:1.0.0
          ports:
            - containerPort: 8000
          env:
            - name: MODULITH_OUTBOX
              value: "postgres"
            - name: MODULITH_OUTBOX_URL   # async SQLAlchemy URL of the business database
              valueFrom:
                secretKeyRef:
                  name: db-creds
                  key: url
---
apiVersion: v1
kind: Service
metadata:
  name: myapp
spec:
  selector:
    app: myapp
  ports:
    - port: 8000
      targetPort: 8000
```

The Deployment's `selector` must match its pod template's labels, and the
Service selects the same pods, so the two replicas answer on one cluster
address, port 8000. Put an Ingress in front of the Service for traffic from
outside the cluster.

`MODULITH_OUTBOX_URL` is the URL the running app binds its outbox store to;
`MODULITH_DB_URL` is only the sync-driver URL the Alembic migrations read. Run
`modulith migrate` as a release step (a Job or an init container) with
`MODULITH_OUTBOX_URL` set.

### Process-Per-Module: Generated Manifests

`modulith k8s-manifest` generates one Deployment + Service per module discovered under `--topology processes`, plus a single Ingress fanning out `/<module>` paths to each module's Service:

```bash
mkdir -p k8s   # k8s-manifest does not create the output directory
modulith k8s-manifest --output k8s/modulith.yaml --image myapp:1.0.0 --namespace prod
```

An existing `--output` file is not replaced: the command exits 1 without writing unless you pass `--force`, as `modulith audit` does. Regenerating into the same file therefore needs `--force`. The machine that runs the command needs no broker URL, even with `production = true`: the pods read it from a Secret.

Each pod runs one worker, so the Ingress and the Services do the routing that the proxy does under `modulith run`.

```mermaid
flowchart TD
    client["Client"] --> ing["Ingress<br>myapp-ingress"]
    ing -->|"/orders"| so["Service<br>myapp-orders"]
    ing -->|"/inventory"| si["Service<br>myapp-inventory"]
    subgraph deps["Deployment per module"]
        dor["myapp-orders"]
        din["myapp-inventory"]
    end
    so --> dor
    si --> din
    sb["Secret myapp-broker<br>created by you"] -.->|"MODULITH_BROKER_URL"| deps
    se["Secret myapp-env<br>created by you"] -.->|"envFrom, optional"| deps
    deps --> broker[("Shared broker<br>Redis / database / other")]
```

Options: `--output` (default `modulith-k8s.yaml`, `-` for stdout), `--image`
(default `<package>:latest`), `--namespace`, `--port` (default `8000`, valid
range 1–65535), and `--host` (Ingress host: a lower-case DNS name such as
`shop.example.com` or `*.example.com`, without a scheme, port or path; anything
else exits 1, since Kubernetes would refuse it). Deployment and Service object
names are normalized to RFC-1123 labels (`myapp-order-items`); long names
keep a readable prefix plus a stable hash, and invalid or colliding names
fail generation. The Ingress path is **not** normalized — it is the raw
module name (`/order_items`), matching the worker's own mount point. A
module name that is not a dotted Python identifier is rejected before any
manifest is generated, since the worker imports it as a module and serves it
under `/<module_name>`.

Each Deployment's `replicas` comes from that module's
`[tool.modulith.workers]` count. Containers run
`python -m uvicorn modulith._worker:create_app --factory --host 0.0.0.0
--port <port>`. `UVICORN_TIMEOUT_KEEP_ALIVE=620` keeps idle connections open
longer than the ingress does. When a pod stops, a `preStop` hook lets it serve
5 s longer, `UVICORN_TIMEOUT_GRACEFUL_SHUTDOWN=20` then ends the requests still
open after 20 s, and `terminationGracePeriodSeconds: 35` leaves the rest to the
consumer and the outbox (see [Graceful Shutdown](#graceful-shutdown)).
The manifest sets module, package, topology, broker, and
`MODULITH_CONTRACTS_MODULE` explicitly, and `MODULITH_OUTBOX`,
`MODULITH_SUBSCRIPTION_SOURCE`, `MODULITH_PRODUCTION`, `MODULITH_OBSERVABILITY`,
`MODULITH_VERIFY_MANIFESTS` and `MODULITH_STRICT_BOUNDARIES` when
`pyproject.toml` sets them to something other than their default. One that only
the environment you run the generator in sets is left out, and the command says
so. It emits only database broker options
with a supported `MODULITH_BROKER_*` contract and Redis options with their
established `MODULITH_STREAM_PREFIX` and `MODULITH_STREAM_MAXLEN` names, from
`pyproject.toml` or that environment. A setting with no environment variable (`outbox_options`,
`subscriptions`, any other broker option) cannot be carried: the command names it
on stderr and in the manifest's first comment, without its value, and the image
must hold the `pyproject.toml` that sets it.
The broker URL is never embedded: `MODULITH_BROKER_URL` (and `REDIS_URL` for
Redis) reads key `url` from the generated `<package>-broker` Secret reference:

```bash
kubectl create secret generic myapp-broker \
  --from-literal=url=<broker connection URL> --namespace prod
```

The manifest comments include the selected namespace in both Secret-creation
commands. Each container also references a `<package>-env` Secret via `envFrom`
for additional variables. The reference is `optional: true`, so applying the
manifest never requires the Secret, but whenever `outbox` is not `memory` it
must carry `MODULITH_OUTBOX_URL`, the business database's async SQLAlchemy URL
(unless the image's `[tool.modulith]` already sets `outbox_url`). In Kubernetes a
variable the manifest lists under `env` wins over the same one in this Secret,
and the Secret wins over the `pyproject.toml` in the image. So
`MODULITH_OUTBOX=postgres` in the Secret turns the outbox on for a project whose
`pyproject.toml` has `outbox = "memory"`, but it cannot change a setting that the
manifest carries: edit `pyproject.toml` and generate again. A pod with a
durable outbox and no store refuses to start:

```bash
kubectl create secret generic myapp-env \
  --from-literal=MODULITH_OUTBOX_URL=<async SQLAlchemy URL> --namespace prod
```

`MODULITH_DB_URL` is not a runtime variable; it feeds the migrations only.

A pod does not know which events other modules listen to, so it sends every
event it publishes to the broker, also one that only its own module takes.
While the broker is down such a publish fails too: outside a transaction,
`publish()` raises after the module's own listeners have run, and a caller that
tries again runs them again. To keep these events in the pod, set
`MODULITH_REMOTE_EVENT_TYPES` on its Deployment to the events that something
outside the pod listens to, fully qualified and comma-separated, or to an empty
string when there are none (`modulith events` shows who receives what):

```yaml
env:
  - name: MODULITH_REMOTE_EVENT_TYPES
    value: "myapp.contracts.OrderPlaced,myapp.contracts.OrderCancelled"
```

The pod also asks a built-in broker who subscribes, at its start and every 5
seconds, and sends an event you forgot to list once somebody does. What it
publishes before that reaches its own module only. All this is the same for an
extracted service and for a worker you start by hand.

Readiness uses
`httpGet /health`; liveness uses `tcpSocket` so a temporary broker outage does
not crash-loop a healthy pod. No `resources` or Secret objects are emitted,
and no `securityContext`: pods run as the image's user. Once the image runs as
a non-root user ([Running as a Non-Root User](#running-as-a-non-root-user)),
add `runAsNonRoot` and related fields with a patch or overlay.

`modulith k8s-manifest` refuses to generate manifests for a broker that cannot be shared across pods: `memory`, `shm`, or `database` pointed at a `sqlite://` URL. Configure `database` with a networked URL (`postgresql://`, `mysql://`) or `redis-streams` first.

The generator imports the configured application modules to derive workers, and
`main.py` in a short-lived process of its own to warn about what it sets up that
no pod runs, such as a login dependency: see the table under
[Process-Per-Module Topology](#process-per-module-topology). The warnings go to
stderr and never fail the command.
Run it only against trusted source in the build environment.

---

## Scaling Strategies

### Horizontal Scaling (Add More Workers)

For **single-process**, add replicas with a load balancer. Three copies on one host need three ports; on separate hosts or containers each copy can keep the default port 8000:

```bash
export UVICORN_TIMEOUT_KEEP_ALIVE=75  # longer than the load balancer's idle timeout
MODULITH_OUTBOX=postgres uvicorn myapp.main:app --workers 4 --port 8001 &
MODULITH_OUTBOX=postgres uvicorn myapp.main:app --workers 4 --port 8002 &
MODULITH_OUTBOX=postgres uvicorn myapp.main:app --workers 4 --port 8003 &
```

For **process-per-module**, increase worker counts via `--workers` JSON flag or `pyproject.toml` configuration. The two `--workers` differ: `uvicorn --workers 4` above is a process count, while `modulith run --workers` takes a JSON object of per-module counts. Under the single topology `modulith run` still rejects invalid `--workers` JSON, and warns that `--workers` and `--worker-port-base` are ignored:

```bash
# Run more inventory workers (the JSON replaces the pyproject table, so every other module gets one worker):
MODULITH_BROKER=database modulith run myapp.main:app --topology processes \
  --workers '{"inventory": 4}'
```

Or in `pyproject.toml`:
```toml
[tool.modulith.workers]
inventory = 4  # more workers for high-traffic module
```

More workers add capacity for the work done in the modules. Every request still
passes through the proxy, which is one Python process and spends a few
milliseconds of CPU on each, more than a small handler does. When that process
keeps one core busy, more workers change nothing: run several deployments behind
a load balancer, with a database or Redis broker they share.

The workers of one module share a consumer group (`modulith-<module>`), so each event reaches one of them, and every other module that consumes it gets its own copy. Here `notifications` also listens to `OrderPlaced`:

```mermaid
flowchart LR
    pub["orders publishes<br>OrderPlaced"] --> broker[("Broker<br>SHM / Redis / database / other")]
    broker -->|"one worker takes it"| inv
    broker -->|"its own copy"| ntf
    subgraph inv["modulith-inventory"]
        i1["inventory worker"]
        i2["inventory worker"]
    end
    subgraph ntf["modulith-notifications"]
        n1["notifications worker"]
    end
```

### Database connections per process

Each process opens its own connections, so the total grows with every worker
and replica. One process can hold at most:

| Pool | At most, by default | Set it with |
|---|---|---|
| Outbox (`outbox_url`) | 15 | `pool_size` and `max_overflow` in `[tool.modulith.outbox_options]` |
| Outbox under `claim_strategy = "advisory_lock"` | 15 more, for the locks | the same two keys |
| `database` broker | 15 | `pool_size` and `max_overflow` in `[tool.modulith.broker_options]` |
| Your application's own engine | 15 | `create_async_engine(..., pool_size=..., max_overflow=...)` |

15 is SQLAlchemy's default: 5 connections kept open (`pool_size`) plus 10 more
under load (`max_overflow`). Multiply by the number of processes and compare
with the database's limit, which is 100 on a default PostgreSQL. Eight workers
with an outbox, the `database` broker and an engine of their own can ask for
8 × 45 = 360 connections, and the server then refuses some with
`TooManyConnectionsError: sorry, too many clients already`. Events are kept and
retried, but they arrive late. Smaller pools fit:

```toml
[tool.modulith.outbox_options]
pool_size = 2
max_overflow = 2

[tool.modulith.broker_options]
pool_size = 2
max_overflow = 2
```

With the same numbers on the application's engine that is 8 × 12 = 96.

The outbox's `pool_size` is also how many events of one commit are delivered at
a time (5 by default, also with an engine of your own that has no queue pool).
A small one slows a burst down and loses nothing. Raise it when one commit
publishes many events whose listeners mostly wait, on an HTTP call say. The alternatives are a higher `max_connections` or
PgBouncer in front of the database.

### Vertical Scaling (Increase Worker Resources)

Adjust worker memory and CPU in Kubernetes/Docker:

```yaml
resources:
  requests:
    memory: "512Mi"
    cpu: "250m"
  limits:
    memory: "1Gi"
    cpu: "1000m"
```

Or scale the broker database (connection pooling, read replicas, etc.).

### Module Isolation (Fault Domain Separation)

Bias capacity toward fault-prone or high-load modules by giving them more workers on the nodes that serve them.

**Names must match a discovered module.** Every key of `[tool.modulith.workers]` or `--workers` (other than `default`) and the `--isolate` value must name a module the package contains; the contracts package is not one. A misspelling such as `{"ordrs": 4}` is rejected at boot with `ConfigurationError` (exit 1) naming the unknown module and listing the discovered ones, instead of leaving the intended module on one worker.

**Every discovered module gets at least one worker.** `[tool.modulith.workers]` counts must be `>= 1`; `notifications = 0` is rejected at boot with `ConfigurationError: workers must map string module names to positive integer counts`, and so is a `0` passed through `--workers` JSON. `modulith run` has no per-deployment module opt-out — "this module does not run here" means a separate application package, not a worker count of zero. To run one module by itself, see **Starting one module on its own** below.

**Approach 1: Separate deployments with different worker counts**

modupy reads `[tool.modulith.workers]` only from the nearest `pyproject.toml`, and that table has no environment variable. To give two deployments of the same code different counts, pass `--workers` to each. The JSON replaces the table entirely, so every module it does not name runs one worker, the minimum (unless the JSON has a `default` key):

```bash
# request-serving nodes
modulith run myapp.main:app --topology processes \
  --workers '{"orders": 4, "inventory": 4}'

# batch nodes
modulith run myapp.main:app --topology processes \
  --workers '{"notifications": 2, "reporting": 2}'
```

**Approach 2: All modules in one deployment with specific worker counts**

```toml
[tool.modulith.workers]
orders = 4      # high-load module
inventory = 4
notifications = 1
reporting = 1
```

Both approaches start every module on every deployment and differ only in worker counts.

**Approach 3: One fault-prone module apart, the rest in one process**

```toml
[tool.modulith]
topology = "processes"
own_process = ["agent"]
worker_liveness_timeout_seconds = 30
```

Only `agent` gets a worker of its own; every other module shares one worker, where they dispatch to each other in memory. A crash, hang or CPU spin in `agent` stays in its process, and the supervisor restarts it after a crash. The processes still share the container's CPU and memory limits, so a spin slows the others once the CPU limit runs out, and a leak ends when the out-of-memory killer ends a process, usually the largest. A worker whose event loop is blocked or spinning does not exit, so `worker_liveness_timeout_seconds` has the supervisor kill it once its `/health` has gone unanswered that long, and restart it as after a crash. No container probe can do that: the workers listen on 127.0.0.1, and a failed container liveness probe restarts every worker with the proxy. While only `agent` is down, readiness answers 200 with `"status": "degraded"`, so the rest of the API stays in rotation (see [Readiness Probe](#readiness-probe-are-the-workers-up)). Each module keeps its `modulith-<module>` consumer group, so moving a module in or out of `own_process` leaves its undelivered messages to its own group. The shared worker is named by its modules joined with commas (`billing,orders`) in logs, `/health` and readiness, runs as many replicas as the largest `[tool.modulith.workers]` count among them, and serves one OpenAPI schema for all of them under the first module's prefix. An unknown name in `own_process` is refused at startup like one in `[tool.modulith.workers]`. `modulith k8s-manifest` ignores `own_process` and still writes one Deployment per module. [COOKBOOK recipe 8](COOKBOOK.md#give-one-module-its-own-process-and-keep-the-rest-together) covers how events cross between the two workers.

**Starting one module on its own.** Two things start a single module without its siblings. `modulith dev myapp.main:app --isolate orders` is for development: the other modules are not started and their routes 404 through the proxy. The worker factory is what the generated Kubernetes manifests and extracted services run: `MODULITH_MODULE=orders MODULITH_APP_PACKAGE=myapp uvicorn modulith._worker:create_app --factory` serves that module's `router` under `/orders`; give it the same broker settings as the rest of the deployment, and `--timeout-keep-alive 620` behind a load balancer. A mistake in its settings ends it with one `ERROR:` line that names the setting, and a non-zero exit code.

---

## Actuator Access (`/_modulith/*`)

In `--topology processes` the reverse proxy exposes three actuator routes — `/_modulith/topology`, `/_modulith/live`, and `/_modulith/health`. `modulith run` binds `--host 0.0.0.0` by default, so `actuator_mode` decides who may reach them:

| `actuator_mode` | Behaviour |
|---|---|
| `auto` (default) | Open only on a loopback, non-production bind. On any other bind — including the default `0.0.0.0` — a token is required: with one the routes are token-guarded, without one they are not mounted at all and startup logs a warning. A proxy on the same host makes every request look local: with nginx in front of `--host 127.0.0.1`, block `/_modulith/` there or use `token`. |
| `token` | Token always mandatory, loopback included; the supervisor refuses to start without one. |
| `open` | No authentication. Anyone who can reach the port reads your topology and health. |
| `disabled` | Routes are not mounted at all — the right choice when you do not use `/_modulith/*`. Health probes then have nothing to call. |

Both settings come from the environment:

```bash
export MODULITH_ACTUATOR_MODE=auto                        # auto | token | open | disabled
export MODULITH_ACTUATOR_TOKEN="$(openssl rand -hex 32)"
```

When a token is configured, every actuator request must carry `Authorization: Bearer <token>` or it gets 401.

The `/_modulith/topology` endpoint returns the list of modules and their backend replicas:

```json
{
  "routes": [
    {
      "prefix": "/orders",
      "backend": "http://127.0.0.1:9001",
      "replicas": ["http://127.0.0.1:9001", "http://127.0.0.1:9002"]
    }
  ]
}
```

- `prefix`: URL prefix of the module (e.g., `/orders`)
- `backend`: the first replica's URL (kept for backwards compatibility with single-replica modules)
- `replicas`: list of all replica URLs in spawn order; for a single-replica module, this list contains one URL

---

## API Documentation (`/<module>/docs`, `/<module>/openapi.json`)

**Per-module API docs are served on the public port.** In `--topology processes` each worker publishes its schema and doc UIs *inside* its own module prefix — the prefix the reverse proxy already forwards verbatim — so they are reachable from outside with no proxy-side configuration:

| URL on the public port | Serves |
|---|---|
| `/<module>/openapi.json` | that module's OpenAPI schema, paths already carrying the prefix (`/orders/place`) |
| `/<module>/docs` | that module's Swagger UI |
| `/<module>/redoc` | that module's ReDoc page |

```bash
curl http://localhost:8000/orders/openapi.json    # the orders worker's schema
open http://localhost:8000/orders/docs            # the orders worker's Swagger UI
open http://localhost:8000/inventory/docs         # a different worker, same public port
```

A worker that several modules share (`own_process`) serves one schema covering all of them, under its first module's prefix only: `/billing/openapi.json` and `/billing/docs` for a worker hosting `billing` and `orders`, while `/orders/docs` answers 404.

The same URLs answer on each worker's **internal** port (9001+ by default; `--worker-port-base N` on `modulith run` or `modulith dev`, `[tool.modulith] worker_port_base = N` or `MODULITH_WORKER_PORT_BASE=N` moves the range, and each module takes one consecutive port per replica, so a base and replica counts that run past port 65535 are refused at startup, as is a port another program already listens on), which is where `kubectl port-forward` reaches them — note the module prefix is part of the path there too: `http://127.0.0.1:9001/orders/docs`, not `/docs`. Give each deployment sharing a host its own range: `modulith run` refuses a `--port` inside its worker range, and the proxy checks a worker's identity before its first request, again after the worker was marked down or foreign, and again after its worker process exits, whether or not the supervisor restarts it. A worker answering for another deployment is marked foreign and gets no requests; the proxy answers 503 when no worker of its own serves the module, and readiness reports the module as `foreign deployment`. Each identity probe is bounded (30 s in total and 64 KiB of body); past the deadline the request gets 504 and the worker is not marked down, so a slow but healthy worker is not turned away. With several replicas of a module, a request whose replica is down, foreign, or past that deadline moves to the next replica it has not tried, so the 502, 503 or 504 comes only once every replica was tried. A request is moved only when nothing of it was sent: a failure after the request went out (a read timeout, a dropped connection) answers 502 at once, so the request never reaches a second replica. Requests arriving while a worker's identity check is in flight wait on that one check instead of starting their own, so a stalled worker holds a single probe connection however many requests queue for it. The deployment token is a secret that no worker response contains. Each identity probe sends a fresh random nonce in an `x-modulith-nonce` header, and the worker answers `/health` with a `"proof"`: an HMAC-SHA256, keyed by the token, over the nonce, the module name and the port the probe arrived on (read from the connection, never from a header). The proxy accepts only the proof it computes itself for that worker's module and port, so a listener that echoes a token, relays the probe to another live worker, or replays an earlier answer is marked foreign. A process that cannot read the workers' environment cannot answer the challenge, which tells this deployment's workers from another deployment's and from a process that took over a dead worker's port. A verified port stays trusted until the worker exits, is marked down, or fails a later probe; the check does not authenticate each connection, and a process running as the same user as the workers can read the token from their environment. The proxy stores no upstream cookie: a `Set-Cookie` reaches only the client that made the request, and each client's own `Cookie` header is forwarded unchanged.

Three consequences worth knowing:

- The app-root paths belong to no module, so `/docs`, `/openapi.json` and `/redoc` return `404 {"detail": "no worker route for '/docs'"}`. Point client generators at a module URL.
- Inside a module's prefix, the module's own routes win: a module named `docs` keeps every path under `/docs/*`, and a module defining its own `/docs` route keeps serving it. What loses the collision is the generated doc UI for that one module, never the application's route. The one exception is the worker's own `GET /health`: in a module named `health` it answers before the module's root `GET` route, and startup logs a warning that the module route is unreachable. The proxy never forwards the public path `/health`: it answers 404 for it, with or without a query string or a percent-encoded spelling, so the worker's health JSON (which carries the consumer's error text) is not public. The module's other routes, including `/health/`, still reach it. In a module named `health`, the worker's `GET /health` also hides the index page of a `frontend()` mount at the module root (`router.frontend("/", ...)`), and startup logs no warning for that: through the proxy `/health` answers 404 and `/health/` redirects to it, while the mount's other paths, such as `/health/assets/app.js`, still reach it.
- Each schema also lists the worker's own unprefixed `/health`. The proxy answers 404 for `/health`, whatever the modules are named, so strip it (or ignore the 404) in anything generated against the public port.

**The supervisor serves no merged, cross-module schema.** Each worker publishes only the schema of the modules it hosts, and a merged one would have to pick a single answer where two modules define the same model name differently and for the `info` block and security schemes, which belong to each worker.

If you need one document, build it yourself:
`modulith openapi` imports every module, generates its document in isolation,
and prefixes each `components.schemas` key with `<module>_`. Exact duplicates
are deduplicated, but incompatible paths, components, top-level metadata,
schema-key collisions, and duplicate operation IDs fail generation rather than
discarding a definition. Install `modupy[fastapi]`; without FastAPI the command
exits with that actionable installation instruction. Options: `--output`
<<<<<<< HEAD
(default `openapi.json`, `-` for stdout), `--title` (default: the app package
name), `--api-version` (default: `[project].version`, else `0.0.0`), and
`--force`. An `--output` file that already holds an OpenAPI document is
regenerated in place; any other existing file is refused with exit 1 unless you
pass `--force`. Because generation
||||||| 4145127
(default `openapi.json`), `--title` (default: the app package name), and
`--api-version` (default: `[project].version`, else `0.0.0`). Because generation
=======
(default `openapi.json`, `-` for stdout), `--title` (default: the app package name), and
`--api-version` (default: `[project].version`, else `0.0.0`). Because generation
>>>>>>> 26ac8f8
imports application modules, run it only against trusted source. Alternatively,
keep a checked-in schema generated from the single-process app.

Single-process topology is unaffected — modupy adds no HTTP routes there, so `/docs` is whatever your own FastAPI app configures.

---

## Health Checks and Monitoring

Both probes are served by the reverse proxy on the port `modulith run` binds (8000 by default), and both need the actuator mounted — set `MODULITH_ACTUATOR_TOKEN` (see [Actuator Access](#actuator-access-_modulith)). Plain `/health` belongs to each worker's own internal port (9001+ by default, set by `--worker-port-base` / `worker_port_base` / `MODULITH_WORKER_PORT_BASE`). The proxy answers it with 404, also when a module is named `health`: the proxy never forwards `/health` to a worker, though that module's other paths, such as `/health/items`, still reach it. There is no `/ready` route. Each `modulith run` hands its workers a random deployment token and never returns it: a worker's `/health` answers the proxy's `x-modulith-nonce` challenge with a `"proof"` field, an HMAC over the nonce, the module and the port (a worker started without a token still serves `/health`, without a proof).

Liveness answers from the proxy alone, while readiness asks every replica of every module.

```mermaid
sequenceDiagram
    participant K as Probe
    participant P as Proxy :8000
    participant I as inventory :9001
    participant A as orders :9002
    participant B as orders :9003
    K->>P: GET /_modulith/live
    P-->>K: 200, no worker called
    K->>P: GET /_modulith/health
    par
        P->>I: GET /health
    and
        P->>A: GET /health
    and
        P->>B: GET /health
    end
    I-->>P: 503
    A--xP: no answer within 2 s
    B-->>P: 200
    P-->>K: 503, inventory unhealthy, orders ok
```

### Liveness Probe (Is the Proxy Running?)

```bash
curl -H "Authorization: Bearer $MODULITH_ACTUATOR_TOKEN" http://localhost:8000/_modulith/live
# Returns 200 while the proxy is serving. Deliberately independent of backend
# health, so a degraded worker never gets the healthy proxy restarted.
```

Under `modulith run`, the workers listen on 127.0.0.1 inside the container, so no probe reaches one of them, and a failed container liveness probe restarts all of them with the proxy. Set `worker_liveness_timeout_seconds` to have the supervisor restart a worker that stops answering its `/health`. The supervisor polls each worker every third of that timeout, 10 s apart at most, with a `GET /health?liveness` that the worker leaves out of its access log. Any HTTP answer, a 503 included, counts as alive. A worker that has answered nothing for that many seconds since it last answered, or since its port first accepted a connection, is killed with an ERROR log, within a third more than the timeout, and the crash backoff and crash-loop breaker then apply. A worker still starting is left alone, because uvicorn opens its port only once the app's startup has finished, and, on POSIX, so is every worker once `modulith run` has received SIGTERM or SIGINT (see [Graceful Shutdown](#graceful-shutdown)). It is off by default.

### Readiness Probe (Are the Workers Up?)

```bash
curl -H "Authorization: Bearer $MODULITH_ACTUATOR_TOKEN" http://localhost:8000/_modulith/health
# Fans out to every worker's /health. 200 when all are ok, 503 otherwise,
# except that a module named in own_process never fails it alone.
```

The body names each module's state, with `"status": "ok"` when all are `ok` and `"degraded"` otherwise. A module named in `own_process` that is down, or has not started yet, makes it `degraded` but leaves the answer 200, because the modules of the shared worker still serve, so traffic is admitted before that module is up; once a module of the shared worker is down too, it answers 503. Without `own_process`, every module that is down fails it.

Each module reports one of these states: `ok`, `unhealthy` (a replica
answered `/health` with a non-200 status), `foreign deployment` (the port
answered without this deployment's token: another deployment's worker, or an
unrelated process, holds it), `unreachable` (a replica is
mid-restart-backoff, or waiting, for up to 60 s, until a process the dead
worker started releases the worker's port), or `failed (given up)` (the crash-loop breaker has
given up on at least one replica). `failed (given up)` is only reported once every
replica of that module is unreachable — a module with even one healthy
replica reports `ok`.

In Kubernetes, probe headers are static strings, and a probe header cannot reference a Secret: a token templated in from the same secret the container reads becomes a literal in the Deployment spec, readable by anyone who can read Deployments. The probes in generated manifests need no token (see **Per-worker-pod probes** below). To probe the proxy, template the token in anyway, or set `MODULITH_ACTUATOR_MODE=open` if the port is only reachable inside the cluster and you accept unauthenticated topology/health:

```yaml
livenessProbe:
  httpGet:
    path: /_modulith/live
    port: 8000
    httpHeaders:
      - name: Authorization
        value: "Bearer <actuator token>"
readinessProbe:
  httpGet:
    path: /_modulith/health
    port: 8000
    httpHeaders:
      - name: Authorization
        value: "Bearer <actuator token>"
```

In single-process topology there is no proxy and no actuator: modupy adds no HTTP routes, so probe whatever endpoint your own app exposes.

**Per-worker-pod probes (generated manifests).** The manifests `modulith k8s-manifest` generates probe each worker pod directly rather than through the proxy: readiness is `httpGet /health` on the container port, and liveness is a `tcpSocket` check on the same port. `/health` returns 503 while that worker's broker consumer isn't ready, which readiness correctly treats as not-yet-serving; liveness intentionally does not use `httpGet`, since a worker whose broker connection is temporarily down would otherwise get killed and restarted for no reason.

**When a broker error degrades `/health`.** A failed broker call puts the consumer in `degraded` (503) until the same operation next succeeds for the same stream or target. Completion writes (ack, fail, dead-letter, claim renewal) can also clear in these ways:

- On every consumer, the failure expires after the redelivery window: `reclaim_min_idle_ms` for Redis, `reclaim_stale_seconds` for the database and SHM brokers. By then the affected message is eligible for reclaim, here or on a peer replica, on Redis once it has also sat out the failure backoff. A write that fails again on the retry records a fresh failure, so a persistent failure shows up again, but `/health` can report ready between the expiry and that retry.
- On Redis only, the failure clears as soon as its message is no longer pending in the consumer group, for example because a peer replica reclaimed and acknowledged it.
- On every consumer, a write that fails after a later write of the same kind has succeeded for the same target is never recorded if it started first. A consumer completes up to `dispatch_concurrency` deliveries at once, so a slow failure can arrive after the broker has already proved healthy again.

A failure on one target never clears because another target succeeded. The exceptions are the database and SHM consumers' claim and claim-renewal heartbeat, which are tracked per consumer group.

**When a stalled consumer degrades `/health`.** A consumer that stops making progress reports `degraded` (503) even when no broker call has failed:

- **A listener that never returns** (every broker; on Redis read `reclaim_min_idle_ms` for `reclaim_stale_seconds` below, and `<message id>@<target>` for the row id). The stuck listener holds one of the consumer's `dispatch_concurrency` slots, and the consumer keeps claiming and delivering other messages with the rest. A message's claim is renewed until `reclaim_stale_seconds * 10` (default 600 s) after its own listener started. Past that, health reports `degraded` with the detail `listener has not returned after Ns for <event type> on <target> (row <id>); its claim is no longer renewed and it holds a dispatch slot until it returns`, naming the first five stuck rows and then `and N more`. The consumer also logs an ERROR line starting `claim renewal for group ... stopped after` that names the same rows. Once the claim has been idle for `reclaim_stale_seconds`, a peer's next claim charges the message one attempt and delivers it again after the failure backoff while the first listener may still be running, and the first listener's result is discarded when it returns (on Redis its success acknowledges the message for both). This consumer's own claims leave the message to its listener, so without a peer it waits for the listener or a restart. Each reclaim, a peer's or a restarted consumer's, charges the message one attempt, so a listener that hangs on every delivery ends dead-lettered after `max_delivery_attempts` reclaims, each hung call holding its slot. Without restarts the reclaims stop once every consumer of the group runs a hung copy, so with one consumer the message stays with its first listener. A listener that is only slow is treated the same way, so keep `reclaim_stale_seconds * 10` above your slowest listener's run. While the worker runs, modupy never cancels a listener without a budget, so this one keeps running; a stop of the worker cancels it after a 1 s grace, unless it is a plain `def` listener (see [Graceful Shutdown](#graceful-shutdown)). The consumer's health recovers only when the listener returns. Give an async listener that calls something slow `@listener(timeout=seconds)`: past it the listener is cancelled, the delivery fails and is redelivered, and its slot is free again. Only an `async def` listener takes a timeout, and the cancellation lands at its next `await`. A plain `def` listener, or blocking work an async one hands to a thread, cannot be stopped, so give blocking code a worker process of its own (`own_process`) that can be restarted.
- **A Postgres or MySQL server that stops answering.** Health reports `degraded` with the detail `no database broker claim completed in 30s` once a claim has waited that long. The claim itself fails only after ten times the call limit (600 s by default), so that a slow claim on a very large table is not cut off. Health recovers with the next claim that completes.
- **A Redis server that stops answering.** Health reports `degraded` with the detail `no broker read completed in Ns` once a read has waited `5 * poll_block_ms + 1 s`. The consumer logs one WARNING per stall. The Redis client's socket timeout (see [Redis Streams Broker](#b-redis-streams-broker)) then fails the hung read. The consumer logs `broker read failed`, backs off and retries, and health stays `degraded` until a read succeeds.

**How long a `detail` can be.** `/health` carries the consumer's `detail` text: the strings above, and the error text of a failed consumer or broker call, which can be arbitrarily long. A text of up to 1,024 characters is returned unchanged. A longer one is cut to its first 1,021 characters followed by `...`, so the answer stays far below the 64 KiB of body the proxy reads when it checks a worker's identity; an answer over that limit would get the deployment's own worker marked foreign. The worker logs the full text once at WARNING (`worker 'orders' /health cut the consumer's detail from N to 1024 characters; full text: ...`) and again whenever a different long text replaces it, so read the full error from the worker's log.

Restart a worker whose health stays `degraded` longer than you can tolerate; a restart is the only way to free a stuck listener's slot. The restarted consumer reclaims the stuck rows and charges each one a delivery attempt, so a listener that hangs on every delivery ends in the dead-letter state after `max_delivery_attempts`. The generated Kubernetes manifests do not do this for you: liveness is a `tcpSocket` check, so a degraded worker is only taken out of readiness. Add a liveness `httpGet /health` (with a generous `failureThreshold`) or an external watchdog if you want automatic restarts. Under `modulith run` no probe reaches a worker, and `worker_liveness_timeout_seconds` counts a `degraded` 503 as alive, so a worker that is degraded but answering is restarted only by an operator.

### Tracing

modupy emits spans and no metrics. If OpenTelemetry is enabled (`modupy[otel]`), spans are emitted for:
- `modulith.event.publish` — an event was published
- `modulith.event.dispatch` — an event was dispatched to a listener

The `listener.name` attribute of a dispatch span is the same for a listener
whether the event arrived in memory, through the outbox or through a broker:
`module.qualname` (for example `myapp.inventory.reserve_stock`). A bound method
or callable instance gets an `owner:` prefix naming the dotted package of the
application module that registered it
(`myapp.inventory:myapp.inventory.Reserver.reserve`). It is the id the outbox
stores for the listener.

The `observability` setting (`[tool.modulith] observability`, the
`MODULITH_OBSERVABILITY` environment variable, or `configure(observability=...)`)
controls tracing. Unset, tracing turns on when OpenTelemetry is installed and is
a silent no-op otherwise. `false` creates no spans. `true` makes bootstrap raise
`ConfigurationError` when OpenTelemetry is missing, so a deployment that relies
on traces fails at startup; install it with `pip install 'modupy[otel]'`.

There is no outbox span. On the durable path the publish span brackets writing
the outbox row. Each outbox row stores that span's W3C trace context, so the
dispatch span of an outbox-delivered event, whether delivered after commit or on
a retry, is a child of the publish span that created it, in the same trace. A
row with no stored trace context (tracing was off when it was written) gets a
dispatch span with no parent.

Broker messages carry the same context in `traceparent` and `tracestate` headers
(`tracestate` only when non-empty), on the outbox route and on the inline route
alike. A `BrokerConsumer` or shm/database consumer hands them to its dispatch
hooks, so a consumer's dispatch spans join the publisher's trace as children of
the publish span. A third-party broker adapter that drops message headers loses
that link: its consumers' dispatch spans have no parent. A message without the
headers behaves the same way.

While a listener runs, its dispatch span is the current span. A span your listener starts (a database or HTTP client span, or your own) is therefore a child of the dispatch span, in the same trace.

A failure inside OpenTelemetry never fails `publish()`. If a span processor, exporter or sampler raises while modupy starts or ends the publish span, modupy logs a WARNING on the `modulith.observability` logger, drops the span and carries on, so the listeners still run and the event is still delivered.

modupy configures no exporter. Set up an OpenTelemetry tracer provider in your application and send the spans to a tracing backend, such as Jaeger, Tempo or any OTLP collector.

---

## Operational Playbooks

### Adding a New Module

<<<<<<< HEAD
1. Run `modulith add module my_module`: it writes the package, a router and a test, and mounts the router in `main.py`. By hand, create `myapp/my_module/__init__.py`; a module with routes re-exports its `router` there
||||||| 26ac8f8
1. Create the subpackage: `myapp/my_module/__init__.py`
=======
1. Run `modulith add module my_module`. It writes the package `myapp/my_module/` with a router, a test for it, and the line in `main.py` that mounts the router:

   ```python
   app.include_router(my_module_router, prefix="/my_module")
   ```

   By hand, the package needs an `__init__.py` that re-exports `router`, and `main.py` needs that line: without it the routes answer 404 in one process and work with one process per module, which never runs `main.py`.
>>>>>>> 081e4a9
2. Optionally add a manifest: `myapp/my_module/_manifest.py`
3. Restart: in single-process, restart the app; in topology mode, restart `modulith run`, because it derives its workers and proxy routes once at startup, so a module added later has no worker to restart (under Kubernetes, regenerate the manifests with `modulith k8s-manifest --force`, which replaces the earlier file, and roll them out)

With one process per module, the broker decides whether the new module's listeners also run for events published before its first start:

- **`database`**: no. They get what is published once the module's worker has subscribed (`no_subscriber_policy = "store"` can keep older ones).
- **`shm`**: yes, for the last hour (`orphan_retention_seconds`).
- **`redis-streams`**: yes, for everything still in the stream, up to about `max_stream_len` events (10,000) per event type, however old. A new `notifications` module could mail every customer again. To start with new events only, create the module's group at the end of each stream it consumes before its first start: `redis-cli XGROUP CREATE <stream_prefix>.<target> modulith-<module> '$' MKSTREAM`, for example `XGROUP CREATE modulith.events.myapp.contracts.events.OrderPlaced modulith-notifications '$' MKSTREAM`.

### Retiring a Module

<<<<<<< HEAD
1. While the module still runs, let its events finish: `modulith outbox failing`, `modulith outbox dead-letter` and `modulith broker dead-letter` must list none of its listeners. Fix the cause, then replay with `modulith outbox retry <publication-id>` or `--retry-all`
2. Remove the publishes that only this module listens to
3. Delete the subpackage, its router mount in `main.py`, and its name in `[tool.modulith]` (`workers`, `own_process`)
4. Restart
5. Check `modulith outbox status`: rows under `no listener:` are left over from this module and are never delivered. Bring its listener back to deliver them
||||||| 4145127
1. Remove listeners via `@listener` markers (existing events are no-longer-delivered)
2. Stop publishing events to that module
3. Run outstanding events via `modulith outbox retry` if needed
4. Delete the subpackage
5. Restart
=======
The steps below retire `myapp.receipts`. Its listeners go only after its events:
a saved event whose listener is gone cannot be delivered.

1. Stop publishing the events that only this module listens to, and deploy that.
2. With the outbox on, wait until everything saved for the module is delivered.
   The last lines of this command count its events by state:

   ```bash
   modulith outbox log myapp.receipts --since 30d --limit 100000 | tail -n 2
   ```

   Pending events are on their way. For failing and dead-lettered ones, fix the
   cause that `modulith outbox failing` or `modulith outbox dead-letter --listener
   receipts` shows. A failing event is then retried by itself; `modulith outbox
   dead-letter --retry-all --listener receipts` replays the others.
3. Delete the subpackage, and its name in `[tool.modulith]` (`own_process`,
   `workers`).
4. Restart, or deploy.
5. Run the command of step 2 again. An event that other modules listen to as well
   may have been saved for this one until the restart, and nothing can deliver
   it now. Hand it to another listener
   ([Renaming or moving a listener](#renaming-or-moving-a-listener)), or delete
   it from your database:

   ```sql
   DELETE FROM event_publications
   WHERE completed_at IS NULL AND listener LIKE 'myapp.receipts.%';
   ```
>>>>>>> 26ac8f8
6. Drop the retired module's broker consumer group (`modulith-<module>`; a
   renamed module leaves its old name's group behind the same way). Its
   consumer served the group until step 4, so for 24 hours after that the
   group still counts as live: `drop-group` refuses it unless you pass
   `--force`; it checks again after you answer the confirmation prompt, so a
   consumer that started meanwhile still stops the drop. Pass `--force` once
   you have checked that no service or host still runs the group, or wait 24
   hours. On the SHM broker, do not wait:
   the group pins every publication to its targets until it is dropped, and
   a store sized for the one-hour default retention can fill within those 24
   hours. The startup warning for a
   forgotten group likewise appears only when `modulith run --topology
   processes` restarts at least 24 hours after the group's last consumer
   activity; the restart in step 4 does not report it.

On the SHM and database brokers, the retired group moves through these states.

```mermaid
stateDiagram-v2
    [*] --> Served
    Served --> RecentlyServed: module deleted, workers restarted
    RecentlyServed --> Idle: 24 h without consumer activity
    RecentlyServed --> Dropped: drop-group with --force
    Idle --> Dropped: drop-group
    Dropped --> [*]
    RecentlyServed : Recently served
    note right of RecentlyServed
        drop-group refuses without --force
    end note
    note right of Idle
        modulith run --topology processes warns at startup
    end note
```

Step 6 depends on the broker:

- **SHM and database brokers:** every publication fans out one delivery per
  subscribed group, and prune never removes undelivered work, so a group
  that never consumes again gets a queued row for every later publication
  to its targets, for as long as it still holds a subscription. On SHM those
  rows also keep prune from reclaiming the publications; on the database
  broker they pile up in `broker_message`. A group with rows but no
  subscription receives no new publication: only the backlog it already
  holds remains.

  `modulith run --topology processes` logs a warning at startup for each
  group that no current module derives and no consumer served in the last
  24 hours, naming its backlog. For a group with no subscription the warning
  says that no new publication reaches it and only its leftover backlog
  remains. The check waits at most 10 seconds for the broker store; past
  that it logs a warning and starts the workers without the check.
  A running consumer re-stamps its
  subscriptions every hour even when idle, and every claim counts too, so
  a group that an extracted service or another host still consumes is not
  reported.

  Only the process-topology supervisor runs that check. A single-process
  deployment and Kubernetes (the single-process Deployment, or the manifests
  from `modulith k8s-manifest`, whose pods each run one worker with no
  supervisor) get no startup warning for a retired group, and no command
  lists the groups a store holds. There you must know the group yourself:
  `modulith-<module>` for the module you deleted or renamed.

  Once the module is gone for good, run
  `modulith broker drop-group modulith-<module>` with the same broker
  configuration and environment as the service. It first prints the store
  it acts on (the SHM SQLite path, or the database URL with its user name,
  password and query masked) and exits non-zero without creating anything when that store or
  its broker tables do not exist. It removes the group's subscriptions and
  deletes its pending and claimed messages (they are not delivered); the
  next prune reclaims the publications they held. On the SHM broker, a
  group that subscribes again within `orphan_retention_seconds` is replayed
  the retained ones.

  It asks for confirmation unless `--yes` is given; the prompt states how many
  pending and claimed deliveries the drop deletes (per target with `--target`),
  on the shm and database brokers. It exits non-zero when the
  store holds nothing for the group, and refuses a group that a current module
  derives or a consumer served in the last 24 hours unless `--force` is given.
  Before asking, it lists the targets the group is the only subscriber of and
  says what happens to later publishes to them, which step 1 stops first:
  - database broker, `error` policy (the default): each raises
    `NoSubscribersError`;
  - database broker, `wait` policy: each waits up to
    `no_subscriber_wait_timeout_seconds` (30 s by default), succeeds if a
    group subscribes meanwhile, and raises `NoSubscribersError` otherwise;
  - database broker, `store` policy: each is kept for
    `orphan_retention_seconds` (86400 s by default) and replayed to a group
    that subscribes before then (`ttl_all_groups`; only the first such group
    under `first_groups`), then pruned (the replay commits every 500
    messages, so a publish to the target waits for one page, not the whole
    replay); under `expected_groups` it goes
    at once to the groups `expected_consumer_groups` lists for its target and
    nothing is kept for a later subscriber, and a publish to a target with no
    entry there raises `ConfigurationError`;
  - SHM broker: each is kept for `orphan_retention_seconds` (3600 s by
    default) and replayed to a group that subscribes within it while the
    store has room below its publish budget.

  On the database broker with `no_subscriber_policy = "store"` and
  `orphan_replay_policy = "expected_groups"`, a group named in
  `expected_consumer_groups` gets a pending message for every later publish
  to those targets whether or not it subscribes, so dropping it has no
  lasting effect. `drop-group` says so. Keys of `expected_consumer_groups`
  are normalized like consumer targets (surrounding whitespace stripped, a
  leading `database:` dropped). Delete the target's key from
  `expected_consumer_groups` when the group is the only one listed for it (an
  empty list is rejected), and otherwise remove the group from that key's
  list. The `modulith run --topology processes` startup warning for a retired
  group returns only while no module derives the group and no consumer served
  it in the last 24 hours; no other topology runs that check.

  Nothing is dropped automatically: a module that is only disabled for a
  deploy gets its backlog when it returns.
- **Redis Streams broker:** no storage cleanup is needed. Streams are
  trimmed by `MAXLEN` regardless of consumer groups, so a stale group holds
  no memory beyond its pending-entries list. To stop it from showing up
  with a growing lag in `XINFO GROUPS`, remove it from each stream it read
  with `XGROUP DESTROY <stream> modulith-<module>`.

### Stale Targets After a Listener Moves or an Upgrade

A module that still exists can stop consuming a target: its last listener
for an event moved to another module, or an upgrade changed which event
types a worker consumes. A worker consumes only its own module's listeners,
so it does not subscribe to event types that only a sibling module it imports
listens to.

On the SHM and database brokers, the pending or claimed messages queued for
the target are never removed automatically, so a rollback to a release that
still consumes the target finds them intact. The database broker also keeps
the group's subscription, so every publish to the target still adds a
message for the group. The SHM broker drops the group's subscription rows for
targets it no longer consumes when the worker starts: later publishes add
nothing for the group, and a rollback that subscribes again replays only the
publications still inside `orphan_retention_seconds` (one hour by default),
so older ones written in between never reach the group. Until you clean up:

- the group's consumer claims only the targets it currently consumes, so
  those messages stay pending, are never dead-lettered, and log no error;
- each time the worker's consumer starts, it logs one WARNING per stale
  target, naming the group, the target, its undelivered count, and the
  cleanup command. A module left with no targets at all still starts an
  empty consumer on these brokers, so it warns too.

Once no release that consumes the target will run again, remove it:

```bash
modulith broker drop-group modulith-<module> --target <target> [--target <other>] [--yes]
```

This removes only those subscriptions and deletes their pending and
claimed messages (they are not delivered). Later publishes to the target no
longer reach the group, unless `expected_consumer_groups` still lists the
group for that target (database broker, `store` policy with
`orphan_replay_policy = "expected_groups"`): the group then keeps receiving a
pending message for every publish, and the command warns about it. Remove the
group from that target's list in `expected_consumer_groups` too, or delete the
target's key when the group is the only one listed, since an empty list is
rejected at start-up. The command asks for confirmation
unless `--yes` is given. Unlike the whole-group form, it needs no `--force`
for a current module's group.

### Recovering from Broker Failure

**Publishing (every broker):**
- A direct `publish()` raises the broker's error to its caller, after the listeners in its own process have run. modupy keeps no in-memory buffer of events it could not send
- A worker of `modulith run` sends only the events that somebody outside it listens to, so its other publishes work while the broker is down. A Kubernetes pod, an extracted service and a worker you start by hand send every event unless `MODULITH_REMOTE_EVENT_TYPES` says what others listen to (see [Generated Manifests](#process-per-module-generated-manifests))
- Inside a bound outbox session, the broker send is saved as an outbox row in your transaction and made after the commit. While the broker is down the row stays in the outbox and the retry loop sends it again, until `dead_letter_after_attempts` (10 by default) failed attempts dead-letter it. `modulith outbox dead-letter --retry-all` resubmits dead-lettered rows once the broker is back
- A full SHM store (`max_store_bytes`) is backpressure, not a failed attempt: the outbox row stays pending with its attempts untouched and is sent again on a later sweep, once consumers have drained the store. Each such send moves the row behind newer rows in the sweep order, so held-back sends never keep the sweep from the rest of the outbox. The outbox logs a WARNING about it at most once a minute, counting the sends it did not log

**Retry policy by topology.** A failed delivery is retried with a backoff that doubles per attempt, until the attempt cap dead-letters it:

| Where the listener runs | Attempts before dead letter | Wait before attempt n+1 | Set with |
|---|---|---|---|
| In the publishing process, through the outbox | `dead_letter_after_attempts` (10) | 2^(n-1) s, capped by `max_retry_backoff_seconds` (300), checked by the sweep every `retry_interval_seconds` | `outbox_options` |
| In a worker, `shm` or `database` broker | `max_delivery_attempts` (5) | `retry_backoff_base_seconds` (0.05) × 2^(n-1), capped by `retry_backoff_cap_seconds` (5) | `broker_options`, or `MODULITH_BROKER_RETRY_BACKOFF_BASE_SECONDS` / `_CAP_SECONDS` |
| In a worker, `redis-streams` broker | `max_delivery_attempts` (5) | `reclaim_min_idle_ms` (60 s) plus the same backoff as `shm` and `database` | `broker_options`; the backoff also through `MODULITH_BROKER_RETRY_BACKOFF_BASE_SECONDS` / `_CAP_SECONDS` |

The `shm` and `database` defaults retry five times within about a second, which suits a transient error but not an outage of something the listener calls. To ride one out, raise `retry_backoff_cap_seconds` (at most 86400) and `max_delivery_attempts`. Both backoff values must be positive, and the base must not exceed the cap. The same backoff applies before a reclaim redelivers a message whose consumer died or wedged in its listener (see below). On Redis every redelivery is a reclaim, so a message waits `reclaim_min_idle_ms` and then the backoff for the deliveries it has had.

**Dead-lettered deliveries (database, shm and redis-streams brokers):**

```bash
modulith broker dead-letter               # list them, with attempts and last error (--list is the default)
modulith broker dead-letter --retry-all   # resubmit every one, with attempts reset
modulith broker dead-letter --json        # the list for a script: {"dead_letters": [...]}
```

A delivery is dead-lettered after `max_delivery_attempts` failed dispatches or
reclaims, or at once when its payload cannot be read. On Redis the count is
Redis's own delivery count for the entry, which is 1 once the consumer starts
the entry and which every reclaim raises by one. A message delivered `max_delivery_attempts` times without
completing is dead-lettered when it is next reclaimed, before its listener
runs again, so a listener that kills the worker on every delivery stops after
`max_delivery_attempts` deliveries instead of crash-looping. The dead letter of
such a message lists one more attempt than that, because it records the reclaim
that dead-lettered it. On the database and SHM brokers a reclaim charges a
message only when its listener had started. The charged message waits out the
failure backoff, then runs alone: the consumer starts it only when no other
listener of its own is running and starts nothing beside it. So when a message
kills the worker, the healthy messages that were running beside it are charged
once, and each later crash charges only the message that caused it. The Redis
consumer keeps the same rules with Redis's own count. A read counts a delivery
for every entry it returns, so the consumer sets that count back to 0 and
raises it to 1 just before the entry's listener starts; a crash in the moment
between the read and that reset still charges the batch once. The consumer
claims one entry at a time, just before running it, once a charged entry has
also sat out the failure backoff, and it runs alone only an entry whose
consumer died, not one whose listener raised. A charged reclaim logs a WARNING,
and a dead letter, by reclaim or by a failed last attempt, logs an ERROR, both
naming the message, event type, target and group.
Under `modulith run --topology processes` it prints as
`ERROR:  [inventory] ERROR:    modulith.adapters.shm: delivery … dead-lettered after 5 attempt(s): …`:
the supervisor repeats the level each worker line starts with. A package that
configures logging itself (`logging.basicConfig()` in `myapp/__init__.py`)
keeps its own format, so start that format with `%(levelname)s:`; the
supervisor prints a line that starts with no level as WARNING from stderr and
as INFO from stdout.
Messages of another module hosted in the
same worker are not covered: a crash charges whatever that worker was running,
so give a module whose events can kill the process `own_process`. Several event types can
share one target (an explicit `@externalized(target=...)`), so a module can
receive messages for types it has no listener for. Its consumer compares the
class the message's `event_type` header names with the types the module listens
to before deserializing, and acks (Redis Streams) or completes (database and SHM) such a
message without dead-lettering it, logging it at DEBUG. A header that names a
listened class by another path (an old module that re-exports it, which the
worker has imported) is not such a type: every consumer delivers that message
as the class, decoding it under the class's own name, the only one the worker's
serializer accepts. A message whose header
is missing, empty, undecodable or names a class the process has not loaded
(including a class renamed or removed since publishing), or whose payload cannot
be read, is still dead-lettered. In process-per-module topology this includes a
sibling module's event type on a shared target when this worker never imports
the module that defines it: the worker cannot tell that type from a renamed one,
so it dead-letters the message in its own group rather than dropping it. Import
the defining module (the contracts module, for example) in the worker to have it
acked instead. Each dead-lettered delivery belongs to one
consumer group, so `--retry-all` hands it back only to that group; a group that
already completed the same message does not receive it again. `--list` and
`--retry-all` are mutually exclusive. The command runs against the broker store
the service is configured with, and exits 1 with `no database broker tables` (or
`no shm broker store`) if that store has none. A local store (`shm`, or
`database` without a URL) is private to the user the service runs as; as another
user the command exits 1 with `cannot read the shm broker store`. On the shm
broker the resubmitted delivery is claimed from the SQLite store, so a running consumer receives it on
its next poll. A broker without dead-letter support, such as a custom one, exits
1 saying so. For the outbox, use `modulith outbox dead-letter`.

On the Redis broker the command reads the `<stream_prefix>.<target>.dead`
streams. Each dead letter records the stream prefix that wrote it, so a
deployment whose prefix another one extends with a dot (`modulith.events` beside
`modulith.events.staging`) skips the other's dead letters: every one in a dead
stream whose newest dead letter records the other prefix, and in the other dead
streams each one that does. A dead letter written by a modupy release before
this record existed has none, and a deployment lists and resubmits it unless the
newest dead letter of its stream records another prefix. Redis stores no error text for a dead letter, so `last_error` is
`None`. `attempts` is how many times the consumer group delivered the message
before it was dead-lettered. The creation time is the entry id's timestamp.
Two deployments can share one Redis under different prefixes, even when one
prefix extends the other (`shop` and `shop.staging`): each dead letter records
its prefix, and the command leaves those of another prefix alone. Dead letters
written before modupy recorded it do not say, so with such a pair, clear the
longer prefix's dead letters first. `--retry-all` re-adds each entry to
its target's stream and deletes it from the dead stream. Redis cannot address
one consumer group, so a re-added message reaches every group on that stream:
a target is resubmitted only when its stream has **one** consumer group. For a
target with several groups nothing is resubmitted; the command resubmits the
other targets, then names the target and its groups in an error and exits 1.
A re-add trims nothing, but the events published after the run trim the stream
to the workers' `MODULITH_STREAM_MAXLEN` entries, oldest first, so a run
re-adds entries, oldest first, only while the group's backlog stays at most
half of that cap, and at most 1000 entries: the oldest entry the group has
not yet read and acknowledged, and every entry after it. Entries a stopped
worker has not read, a pending entry, and the run's own re-adds all count; on a
stream with no group every entry counts. When the backlog reaches that limit,
the rest stay in the dead stream, and the command names the target in the same
error and exits 1. Run it again once the consumers have caught up. With
`MODULITH_STREAM_MAXLEN=1` half the cap is 0, so nothing fits: the command
resubmits nothing to that stream, says to set it to at least 2, and exits 1. The rest of
the stream is left for the events published after the run: once they fill it,
they trim the oldest entries, unread re-adds included, as for any backlog (see
the Redis durability caveat above). So run it while the consumers are running,
and with the workers' `MODULITH_STREAM_MAXLEN`: a larger value here lets the
run leave more than half of the workers' cap unread, and Redis stores no cap,
so the command cannot tell. A smaller value only re-adds fewer per run: since
the run trims nothing, it keeps the history the workers keep. Redis copies every entry
the command counts or re-adds, so each of its Redis scripts stops copying a few
entries past 4 MiB (the entry that passes 4 MiB, then at most one more from each
other place it reads), and how long a script blocks Redis does not
grow with the stream's length or its payload sizes (measured with 100 KB and
500 KB payloads on Redis 7.4 and 6.2: tens of milliseconds per script, up to
about 50 ms on a busy machine). Redis 7 usually reports the entries a group has
not read as its lag, so it copies only the entries from the oldest pending one on
to count them; when it cannot tell, as after an `XDEL` in the stream, it copies
them all, as Redis 6.2 always does. A backlog it
would have to copy more than 4 MiB of to count counts as full, so with large
payloads a run stops sooner: on Redis 6.2 with no consumer reading, about 40
re-adds of 100 KB. If Redis does not answer within the client's socket timeout, the
command prints `error: the broker did not answer in time` and exits 1; the
batch it was waiting on may have finished anyway, so list the dead letters to
see what is left.

**Consuming (every broker):**
<<<<<<< HEAD
- A failed broker call is logged and retried under capped exponential backoff, 0.05 s doubling up to 5 s. `/health` reports `degraded` until that call succeeds again. On redis-streams each stream backs off on its own, so one broken stream (a key that holds something other than a stream, say) does not slow the others. A reclaim fails when listing or claiming the stream's idle entries fails, and while a stream's reclaim fails, that stream is not read either. A read or reclaim that keeps failing on a stream logs its traceback once (`broker read failed for <target>`, `reclaim failed for <target>`), then one summary line at most once a minute (`... failed for <target> N times in a row, the last time with ...`), and, once it has failed twice or more in a row, one INFO line when it succeeds again (`read for <target> succeeded after N failures in a row`, `reclaim for ...`). `<target>` is the stream's key without the `MODULITH_STREAM_PREFIX` and its dot, so match alerts on it, not on the full key
||||||| 4145127
- A failed broker call is logged and retried under capped exponential backoff, 0.05 s doubling up to 5 s. `/health` reports `degraded` until that call succeeds again
=======
- Events arrive in no fixed order, and listeners overlap: see [Event order](ARCHITECTURE.md#event-order)
- A listener that fails logs one ERROR per attempt, with the traceback on the first: `listener myapp.inventory.reserve failed for OrderPlaced (attempt 1 of 5, next try in 50 ms): KeyError: 'sku'`. The last attempt says `the last one`, and a second ERROR names the dead letter
- A failed broker call is logged and retried under capped exponential backoff, 0.05 s doubling up to 5 s. `/health` reports `degraded` until that call succeeds again
- A consumer logs an outage of its broker once in full: an ERROR with the traceback when the first call fails, one WARNING line when another call starts failing for a different reason, then one line a minute with the error and the number of failures, and one line at the end (`the broker answers again after 42s (17 calls failed)`)
- A worker that cannot reach its broker when it starts exits with one line naming the broker's address, and the supervisor restarts it as after a crash. Set `--log-level debug` to see the traceback
>>>>>>> 26ac8f8
- A message that a stopped or crashed consumer left claimed or pending is delivered again once it has sat idle for `reclaim_stale_seconds` (database and SHM) or `reclaim_min_idle_ms` plus the failure backoff (Redis). Consumers reclaim it themselves: the supervisor takes no part, and nothing rebalances
- A consumer that stops gracefully hands back the messages it claimed but never started delivering, uncharged, so a peer takes them on its next poll. If a listener is still running when the stop's 1 s grace ends, the stop cancels it (except a plain `def` listener; see [Graceful Shutdown](#graceful-shutdown)) and still hands back the messages queued behind it. It hands back the message whose listener the stop cancelled at once as well, without charging a delivery attempt, so restarts of a healthy worker never dead-letter it. That holds while the listener has run for less than `reclaim_stale_seconds * 10` (`reclaim_min_idle_ms * 10` on Redis; 600 s by default), the point where `/health` reports it stuck. A listener past that keeps its message claimed, and the reclaim charges the message one attempt, so a listener that hangs on every delivery still ends dead-lettered after `max_delivery_attempts`

**Redis broker:**
- A consumer creates its group when it starts, from the beginning of the stream, and creates it again if Redis reports `NOGROUP`. Entries published while every consumer is down wait in the stream, until the `MODULITH_STREAM_MAXLEN` cap (10000 by default) trims the oldest, unacknowledged ones included (see the Redis durability caveat above)
- Every worker start names its consumer afresh, and Redis lists a consumer in `XINFO CONSUMERS` until it is deleted. The entries that failed listeners and stopped workers handed back belong to a consumer named `modulith:released`, which stands for no worker: leave it in place. A consumer that stops gracefully deletes itself from the group with `XGROUP DELCONSUMER`, but only when it has no pending entries, because that command also discards them; a failure to delete is logged and does not fail the stop. So a worker that was killed, or stopped while a listener was already reported stuck, stays listed with a `pending` count and an ever-growing `idle`. Peers reclaim its entries after `reclaim_min_idle_ms` as usual; once `XPENDING <stream> <group> - + 10 <consumer>` shows none, `XGROUP DELCONSUMER <stream> <group> <consumer>` removes the name

### Graceful Shutdown

In Kubernetes, a pod that is told to stop keeps getting new requests for a few
seconds, until the ingress and every node have taken it off their lists. Let it
go on serving for that long before the signal reaches it, or those requests
fail:

```yaml
spec:
  terminationGracePeriodSeconds: 35  # 5 to go on serving, 20 for open requests, 10 to stop
  containers:
    - name: app
      lifecycle:
        preStop:
          exec:
            command: ["python", "-c", "import time; time.sleep(5)"]
```

The manifests from `modulith k8s-manifest` contain this; add it to a Deployment
you write yourself. The hook runs in the container, and `python` is the one
program every image that runs modupy has on its `PATH`, the `python:*-slim`
images above and the one `modulith extract` writes included. An image that has
it elsewhere, in a virtual environment say, needs the full path there: a hook
that cannot run is skipped with a `FailedPreStopHook` event, and the pod stops at
once as it did without one. From Kubernetes 1.30 on, `preStop: {sleep: {seconds:
5}}` does the same without a program.

Consumer shutdown is bounded: a poll task whose cancellation is absorbed (a
driver that never finishes closing a cancelled connection) is cancelled again
after 10 s and, if it still ignores that, abandoned with an error log after
another 10 s, so a Redis consumer's `stop()` returns within 20 s in the worst
case. Every consumer first gives a dispatch already under way (and on the
database and SHM brokers a claim) up to 1 s to finish. The database and SHM
consumers then stop the poll task and a prune task, each under that bound, so
theirs can take up to 41 s. A consumer with nothing under way skips that
second. A consumer whose stop cancels a running listener releases that message
uncharged when the listener has run for less than `reclaim_stale_seconds * 10`
(`reclaim_min_idle_ms * 10` on Redis), and leaves it to the reclaim, which
charges an attempt, when it ran longer.

On POSIX, `modulith run` shuts down in this order:

```mermaid
sequenceDiagram
    participant O as Orchestrator
    participant S as Supervisor and proxy
    participant W as Worker
    O->>S: SIGTERM
    Note over S: proxy stops accepting,<br>in-flight requests finish<br>or are cancelled after 30 s
    S->>W: SIGTERM to every worker
    Note over W: in-flight requests finish, then<br>1 broker consumer stops<br>2 outbox retry loop stops<br>3 outbox deliveries finish<br>4 store and engine disposed<br>5 brokers closed
    alt worker exits within 30 s
        W-->>S: exit
    else still alive after 30 s
        S->>W: SIGKILL
    end
    S-->>O: exit
```

The proxy gives its in-flight requests 30 s to finish and then cancels the rest, so a request waiting on a worker that never answers cannot hold up the stop. The supervisor then sends SIGTERM to every worker at once, and SIGKILL to any still running 30 s later.
<<<<<<< HEAD
<<<<<<< HEAD
From the moment the signal arrives, the supervisor restarts no worker and its liveness watchdog kills none, so when the signal reaches the workers too (a terminal's Ctrl+C, systemd's default `KillMode=control-group`), they finish their requests and exit while the proxy drains.
Within that window, in-flight requests and after-commit outbox deliveries run to completion, but a listener that a broker consumer is running when its worker stops is cancelled, and its message is delivered again later. A plain `def` listener is the exception: it runs on an executor thread, so the stop cancels only the wait for it, the thread keeps running until the listener returns, and the worker does not exit before then unless SIGKILL ends it. Its message is delivered again later as well.
A pod from the generated Kubernetes manifests runs a worker alone, so it gets SIGTERM directly and skips the supervisor's steps.
||||||| 4145127
Within that window, in-flight requests and after-commit outbox deliveries run to completion, but a listener that a broker consumer is running when its worker stops is cancelled, and its message is delivered again later. A plain `def` listener is the exception: it runs on an executor thread, so the stop cancels only the wait for it, the thread keeps running until the listener returns, and the worker does not exit before then unless SIGKILL ends it. Its message is delivered again later as well.
A pod from the generated Kubernetes manifests runs a worker alone, so it gets SIGTERM directly and skips the supervisor's steps.
=======
||||||| 26ac8f8
=======
On Linux and macOS, processes a worker started and did not stop itself end after it: they get SIGTERM once the worker is gone, and SIGKILL a second later. Start one that must outlive its worker in a session of its own (`subprocess.Popen(..., start_new_session=True)`).
>>>>>>> 081e4a9
Within that window, in-flight requests and after-commit outbox deliveries run to completion, but a listener that a broker consumer is still running 1 s after its worker began to stop is cancelled, and its message is delivered again later. A plain `def` listener is the exception: it runs on an executor thread, so the stop cancels only the wait for it, the thread keeps running until the listener returns, and the worker does not exit before then unless SIGKILL ends it. Its message is delivered again later as well.
Ctrl-C (SIGINT) runs the same sequence as SIGTERM: on POSIX the workers are in process groups of their own, so the terminal's Ctrl-C reaches only the supervisor, and they stay up until the proxy has finished. A second Ctrl-C ends everything at once, with SIGKILL to every worker and to the processes it started.
Whatever signals the workers as well, such as systemd's default `KillMode=control-group`, makes them leave while the proxy still drains, and requests in flight then fail. The supervisor does not start them again during a shutdown. Set `KillMode=mixed` in the unit so that only the supervisor gets the SIGTERM. A Windows console sends Ctrl-C to every process, so there the workers stop at once.
A pod from the generated Kubernetes manifests runs a worker alone, so it gets SIGTERM directly and skips the supervisor's steps. It ends the requests still open after 20 s, so that a stream that never ends leaves the consumer and the outbox time to stop.
<<<<<<< HEAD
A single process started with `modulith run` or `modulith dev` is uvicorn: after Ctrl-C or SIGTERM, `run` gives open requests 30 s to finish, and `dev` 3 s, on every reload too. `UVICORN_TIMEOUT_GRACEFUL_SHUTDOWN` sets another number of seconds. On Python 3.11 a second Ctrl-C ends it at once; from 3.12 on, uvicorn waits out those seconds while a connection is open.
>>>>>>> 26ac8f8
||||||| 26ac8f8
A single process started with `modulith run` or `modulith dev` is uvicorn: after Ctrl-C or SIGTERM, `run` gives open requests 30 s to finish, and `dev` 3 s, on every reload too. `UVICORN_TIMEOUT_GRACEFUL_SHUTDOWN` sets another number of seconds. On Python 3.11 a second Ctrl-C ends it at once; from 3.12 on, uvicorn waits out those seconds while a connection is open.
=======
A single process started with `modulith run` or `modulith dev` is uvicorn: after Ctrl-C or SIGTERM, `run` gives open requests 30 s to finish, and `dev` 3 s, on every reload too. `UVICORN_TIMEOUT_GRACEFUL_SHUTDOWN` sets another number of seconds. On Python 3.11 a second Ctrl-C ends it at once; from 3.12 on, uvicorn waits out those seconds while a connection is open, although it says `CTRL+C to force quit`. On Linux and macOS `Ctrl-\` ends it at once on every version; like a crash, that skips the shutdown half of the lifespan.
>>>>>>> 081e4a9

A database or SHM consumer's worst-case stop (41 s) is longer than that 30 s window, so SIGKILL can cut a slow stop short. The messages the consumer still held then come back through the reclaim described under [Recovering from Broker Failure](#recovering-from-broker-failure): after `reclaim_stale_seconds` on the database and SHM brokers, after `reclaim_min_idle_ms` on Redis.

In Kubernetes the pod's `terminationGracePeriodSeconds` takes the place of the supervisor's 30 s window. It starts with the `preStop` hook, so the 35 s of the generated manifests are 5 s of the hook, up to 20 s for open requests and 10 s for the consumer and the outbox, and Kubernetes's own default of 30 s leaves 5 s less. Raise it above the `preStop` sleep plus the longest your in-flight requests, after-commit deliveries and consumer stop (up to 20 s on Redis, 41 s on the database broker) need, if you want stops to finish instead of relying on that reclaim. For requests longer than 20 s, raise `UVICORN_TIMEOUT_GRACEFUL_SHUTDOWN` in the manifest by the same number of seconds.

Windows has no signal delivery on `subprocess.Popen` (`terminate()`
is an immediate `TerminateProcess`, with no softer step for a worker's
lifespan to trap), and the `PDEATHSIG` orphan protection that stops a
hard-killed supervisor from leaving workers behind is Linux-only. On macOS each
worker notices within a second that its supervisor is gone and shuts itself
down. On both, a worker that still runs 30 s later, its event loop blocked,
exits without a shutdown. On Windows it keeps running until it is killed.

---

## Migration Path: Monolith → Processes → Microservices

![The same three modules in three shapes: one process on day one, one process per module when a feature gets busy, and payments split off into its own service](images/growth.svg)

1. **Start monolithic** — `MODULITH_BROKER=memory` (default)
   - Fast to iterate
   - All modules in one process

2. **Add durability** — `MODULITH_OUTBOX=postgres` plus `MODULITH_OUTBOX_URL` (or `[tool.modulith].outbox_url`)
   - Each variable alone persists nothing: the store binds only from `outbox_url` (or an explicit `outbox.configure()`), and only a `transaction()` around each write lets `publish()` save its event with it. A WARNING names the missing one
   - Run `modulith migrate` to create the outbox tables, and add `bootstrap()`, `outbox.start()` and `outbox.shutdown()` to the lifespan
   - Same single-process deployment
   - Events now persist; listeners are at-least-once

3. **Split processes** — `MODULITH_BROKER=database --topology processes`
   - Modules now run in separate workers
   - Module code doesn't change; listeners stay `@listener` decorated
   - `main.py` does not run in workers, so set `MODULITH_OUTBOX_URL` (or `[tool.modulith].outbox_url`) to let every worker bind the outbox store itself (see [Durable Single-Process](#durable-single-process-outbox-pattern))
   - A worker with `MODULITH_OUTBOX` set and no store bound refuses to start with a `ConfigurationError`, so a deployment that exported `MODULITH_OUTBOX` for step 2 must add the URL before this step
   - Each worker starts the outbox retry loop itself at startup

4. **Extract microservice** — `modulith extract <module>` scaffolds a standalone service
   - Copies the module, its contracts and every package-level helper module they import, transitively, into `--output` (default `<module>-service/`) and generates a `pyproject.toml`, `Dockerfile`, `README.md`, and `.env.example` to run it against `modulith._worker:create_app`
   - Blocked (exit 1) by the module's own outbound boundary violations, tables it shares with another module, or a runtime import of another declared module from any copied file — `--force` overrides only these three and records what it overrode in the generated README; a non-empty `--output` directory is never overridable
   - Before publishing, imports the extracted module, its contracts module and its `_manifest` (as a worker does, tolerating only an absent contracts module or manifest) in a subprocess from the staged tree, and exits 1 naming the failing import if that fails, or if the import loads first-party code from the source tree outside the extracted copy (reachable through `PYTHONPATH` or an editable install), so the service's third-party dependencies must be installed where you run `extract`
   - Warns on stderr, and lists under "Extraction notes" in the generated README, each third-party distribution that import loaded but the generated dependencies and chosen extras do not cover; what a covered distribution's own code imports, such as an optional import inside it, is left out. The warning never fails the extraction
   - Warns the same way about each installed modupy plugin (an entry point in the `modulith` group) those dependencies do not install, such as one your application registers itself: its hooks, event routing and tracing included, do not run in the service until you add it there
   - Warns about what `main.py` sets up for this module that the service does not run, such as `dependencies=[Depends(require_login)]` on `include_router(...)`: put it on the module's own `router` first
   - Warns when the application's broker works on one host only (`memory`, `shm`, or `database` on SQLite), because no event then passes between the application and the service. The generated README says so first, and `.env.example` leaves `MODULITH_BROKER` empty for `memory` and `shm`. Set the same `database` or `redis-streams` broker on both sides. Unless the configuration sets `topology = "processes"`, both files also say that the application must run with it: in one process it exchanges no event with the service
   - Other modules keep sending events via the broker; the extracted service subscribes and acts. An event the application's own modules also listen to reaches it too: each worker of `modulith run` asks the broker for subscribers outside the application before it serves and every 5 seconds after, so start the service before you remove the module, and no event falls in between. As in a worker, the service binds its outbox store from `MODULITH_OUTBOX_URL` (`[tool.modulith].outbox_url`) and refuses to start without a store when `MODULITH_OUTBOX` is not `memory`, because the app's `main.py` is not copied (see [Durable Single-Process](#durable-single-process-outbox-pattern)). The generated `.env.example` and README list `MODULITH_OUTBOX` and `MODULITH_OUTBOX_URL`, and the README's `MODULITH_OUTBOX_URL=... modulith migrate` creates the tables there
   - How contracts, helpers, symlinks, namespace folders and first-party code are handled, and which dependencies the generated `pyproject.toml` declares: [What `modulith extract` copies and checks](#what-modulith-extract-copies-and-checks)

This path is why modupy exists: **every module is a potential microservice, but you pay that cost only when it's profitable.**

### What `modulith extract` copies and checks

- **Contracts.** Contracts resolve as Python imports them: a `contracts.py` wins over a same-named directory without `__init__.py`. Only the file is copied, so data files in that directory (such as `contracts/order.avsc`) stay out of the service. A contracts directory without `__init__.py` and with no `contracts.py` beside it is copied whole, and its files are scanned for helper imports like any contracts package.
- **Helpers.** A helper package is copied whole, not just the modules imported from it: every file under its directory goes into the service, imported or not (bytecode caches aside). A helper module file is copied alone, like `contracts.py`: a same-named directory without `__init__.py` beside `emails.py` stays out. A top-level helper may also be a compiled extension module or a sourceless `.pyc`; either is copied as is, but a `.pyc` inside a helper package is still dropped with the bytecode caches.
- **The import scan.** The scan reads source and never runs it, so it is static and conservative: it follows what the text names and over-reports rather than guessing. It follows `import x`, `from x import y` (absolute or relative, where `y` may itself be a module), and `importlib.import_module("x")` or `__import__("x")` with a string literal, including the relative form `import_module(".x", package="<literal>")`, wherever they sit, deferred ones inside functions included. The body of an `if TYPE_CHECKING:` or constant-false `if` (`if False:`, `if 0:`) is type-only: it never runs, so it raises no blocker for another declared module. Any other guard, such as a `sys.version_info` check, still counts. A dynamic import whose target the source does not spell out (a variable, a computed string, a relative name with no literal `package`) cannot be followed: `extract` lists each one under "Extraction notes" in the generated `README.md`, and whatever it loads is not copied. A name computed at import time is caught by the import check below; one inside a function never runs there, so check the listed targets yourself.
- **Symlinks.** `extract` exits 1 with `source symlink <path> is not supported` on any symlink in the module, the contracts or a helper package. A helper package is checked whole, as it is copied whole, so a link nothing imports blocks extraction too. `--force` does not override this refusal. Replace the link with a real file, or move it out of the package.
- **Namespace folders.** A package ancestor with no `__init__.py` in the source (a PEP 420 namespace root such as `company/` for `package = "company.shop"`) gets none in the output either, so other portions of that namespace stay importable. The same holds for a helper's parent folder: one without `__init__.py` in the source (such as `shop/common/` holding `money.py`) stays a namespace folder in the output, so the service discovers no extra module; one with an `__init__.py` gets an empty initializer. A package that spans several directories, a namespace package with two portions on `sys.path`, is refused with `ValueError` naming every directory: `extract` copies one directory, so it would publish a service without what the others hold (such as the contracts).
- **Package initializers.** The output's initializers are empty, so `extract` refuses an `__init__.py` it would rewrite (the app's root, its dotted ancestors, a helper's parents) when it holds anything but a docstring, `pass` or a `from __future__ import ...` line, which is inert once the file is empty. Any other statement (`__version__ = ...`, logging setup, an import) exits 1 naming the file, and `--force` does not override it; move that behavior into the module or an explicit startup hook.
- **First-party code in the import check.** First-party code is anything under the directory that holds the app's top-level package. Modules under the interpreter's prefixes, standard library, site-packages, `DLLs` (Windows extension modules) and `src` (pip VCS checkouts) directories are exempt, except that a directory containing that source tree exempts nothing: a virtualenv inside the project stays exempt, and a project inside a virtualenv is still checked (on Windows, `site.getsitepackages()` lists the virtualenv root itself). A package beside the app, such as a sibling library of the same repository, is exempt when its installed distribution is named in the source project's `[project].dependencies`: the extracted service installs it instead of copying it. Otherwise the refusal tells you to move that code into the module or a helper, or declare it as a dependency. On Windows, paths compare case-insensitively.
- **Installed copies.** `extract` prints `source package: <directory>` first, so you see which copy it reads, and warns on stderr when that directory lies in the interpreter's site-packages or user site: it then copies the installed version, not your working tree. When the app resolves to an installed copy in the interpreter's site-packages or user site (a plain or `--user` `pip install`), only the app's own top-level package counts as first-party there, and other installed distributions stay exempt. A directory the app was installed into with `pip install --target` or `--prefix` and reached through `PYTHONPATH`, a `.pth` file or any other `sys.path` entry is not one of the interpreter's library directories, so everything in it counts as first-party: `extract` reports the app's dependencies installed there and exits 1.
- **The generated `pyproject.toml`.** Dependencies come from the source project's `[project].dependencies` only. Every requirement except `modupy` is copied; a requirement counts as `modupy` by its normalized name, so `Modupy[otel]>=0.10` is replaced by one pinned `modupy[...]` requirement that keeps its extras, while `modupy-extras` and `modupy_tools` are copied. When the source's `[project].dynamic` lists `dependencies`, or it has a `[tool.poetry]` table, nothing from there is read: `extract` says so under "Extraction notes" in the generated README, and you add those dependencies by hand. `verify_disabled_rules` is carried: when the source sets `[tool.modulith.verify] disabled_rules` to a non-empty list, the generated file has the same table; when it is unset or empty, the file has none. `requires-python` is copied from the source's `[project]`, and the generated `Dockerfile` uses its lower bound (3.11 at least); without one, both name the Python version `extract` runs on.
- **`--force`.** `--force` never overrides the import check, so a module-level import of another declared module fails even when forced; only a deferred one (inside a function) can be forced through.

---

## Troubleshooting

### Look up an error message

Search this page for the words you see, without names and numbers.

| Message | What it means | What to do |
|---|---|---|
| `could not determine the application package`, `the application package '…' failed to import` | modupy took another name for your package, or runs outside the project | set `package = "myapp"` under `[tool.modulith]` and run from the project root |
| `module discovery recorded import failure(s)` | a module raised while it was imported | fix the import the message names |
| `boundary violations detected with strict_boundaries=True` | a violation or warning, with `strict_boundaries` on | `modulith verify --fail-on-warnings` lists them |
| `Unknown config keys`, `Unknown broker_options keys`, `Unknown broker environment variables` | a typo | use the name the message suggests, or remove the key |
| `broker='…' ignores these broker_options` | a key that only another built-in broker reads | nothing if another environment runs that broker; otherwise remove the key |
| `… cannot be read as written` | a raw `@`, `/`, `?`, `#` or `[` in a connection URL | [percent-encode it](#durable-single-process-outbox-pattern) |
| `Cannot start in production mode with the default in-memory outbox` | `production = true` without a durable outbox | [set `outbox`](#durable-single-process-outbox-pattern) |
| `outbox_url is set, but SQLAlchemy is not installed` | the image lacks the database extra | install `modupy[postgres]`, or `modupy[database]` for MySQL and SQLite |
| `no broker adapter is registered for broker='…'` | `broker` names none modupy ships and no installed plugin registers it | use the name the message suggests, or install the plugin |
| `no outbox store`, `no outbox store is bound` | `outbox` is set, but this process has no store | [set `outbox_url`](#durable-single-process-outbox-pattern) |
| `was published with no session bound` | the outbox is on, but this publish was not saved to it | bind the session around the publish, or ignore it where direct delivery is what you want |
| `no such table: event_publications`, `the database is missing a table` | modupy's tables do not exist yet | `modulith migrate` |
| `Can't locate revision identified by '0010_…'` | an older modupy runs `modulith migrate` on a database a newer one migrated | [Rolling back to 0.13.2](#durable-single-process-outbox-pattern) |
| `discarded N outbox publication(s)` | `publish()` ran after the commit, or the transaction rolled back | publish before you commit |
| `no registered listener '…'` | an outbox row belongs to a listener that was renamed, moved or removed | bring the listener back, or see [Retiring a Module](#retiring-a-module) |
| `database is locked` | on SQLite, a write waited too long for another one | [publish before you flush](COOKBOOK.md#3-publish-from-async-code) |
| `is bound to a different event loop` | two event loops share one engine | [One event loop per engine](#reference-outbox-details) |
| `cannot JSON-serialize …` | an event field has no JSON form | put plain data in events: the id, not the ORM object |
| `did not finish within Ns` | a listener passed its `@listener(timeout=…)` | raise the timeout or split the work |
| `database broker target '…' has no subscribers` | no module listens to the event | remove the publish, or [choose another policy](COOKBOOK.md#no-subscriber-and-orphan-replay-policies) |
| `SHM SQLite store is full` | the default broker reached its size cap | [Sizing the Default SHM Store](#sizing-the-default-shm-store) |
| `could not create private … directory` | the service user cannot write its state directory | [Running as a Non-Root User](#running-as-a-non-root-user) |
| `SHM broker state_dir is not set` | undelivered events sit in a default directory | [set `state_dir`](#default-broker-shm) |
| `an event stays in the worker of the module that publishes it` | the publishing module also listens to the event, so the modules named never receive it | mark it [`@externalized`](COOKBOOK.md#8-go-process-per-module-and-externalize-an-event) |
| `404` `no worker route for '/…'` | no module has that name, or `/_modulith/*` is not mounted | check `modulith info`; for `/_modulith/*` set [a token](#actuator-access-_modulith) |
| `404` `Not Found`, `exposes no 'router' attribute` | the module's package does not re-export its router | add `from myapp.orders.api import router as router` to its `__init__.py` |
| `sets up what no worker runs` | `main.py` holds middleware or checks that workers skip | move the check to [the module's `router`](#durable-single-process-outbox-pattern) |
| `502` `backend unreachable`, `crashed N times in a row` | a worker is down | [Worker Crash Loop](#worker-crash-loop) |
| `503` `proxy connection pool exhausted` | too many open requests to one worker | [raise `MODULITH_PROXY_MAX_CONNECTIONS`](#process-per-module-topology) |
| `413` `request body too large` | the body is above the proxy's cap (10 MiB) | [raise `MODULITH_PROXY_MAX_BODY_BYTES`](#reference-supervisor-proxy-and-boundary-environment-variables); nginx has a cap of its own, 1 MB |
| `ignored X-Forwarded-For/X-Forwarded-Proto from …` | the proxy does not trust that address, so workers see it as every client, and `http` | if it is your ingress, [set `FORWARDED_ALLOW_IPS`](#process-per-module-topology) |
| `403` on a WebSocket | the proxy forwards HTTP only | [WebSockets](#process-per-module-topology) |
| `broker group '…' is not derived by any module` | a removed or renamed module left its group behind | [Retiring a Module](#retiring-a-module) |
| `port … is already in use` | another process holds the port | `--port` |
| `worker port … is already in use` | another program, often a second modupy app, holds a worker's port | `--worker-port-base` |

### Events Not Delivered

<<<<<<< HEAD
1. Check that the listener's module was discovered: `modulith info` lists it under `modules`, and the INFO-level startup log names it in the `discovered N module(s)` line. A module without a `_manifest.py` shows `[no manifest]`, which is normal: manifests are optional. (`info` prints modules, configuration, plugins, and registered broker schemes — there is no per-listener listing. A module whose import fails stops the boot with a `ConfigurationError` that names it, and for a module that has a manifest, a declared listener that never registered is a boot failure too.)
2. Rule out the usual causes:
   - The file that holds the `@listener` is not imported from the module's `__init__.py`. Add `from . import handlers`. `modulith doctor` names such a file, and so does single-process `modulith dev` at startup.
   - The listener is annotated with another class. Events match by exact class, so import the same class from `contracts` on both sides.
   - With the outbox on, the log says `discarded N outbox publication(s)`: publish before the commit.
   - The listener fails: `modulith outbox failing`, `modulith outbox dead-letter` and `modulith broker dead-letter` print its last error.
   - With one process per module, the publishing module also listens to the event, which keeps it in that process: mark it [`@externalized`](COOKBOOK.md#8-go-process-per-module-and-externalize-an-event). Startup logs the WARNING `an event stays in the worker of the module that publishes it`, with the event and the modules that miss it, when it can see the publish: a `publish(OrderCreated(...))` in the module, an event the module defines, or one its manifest lists under `publishes`.
   - With one process per module, the listener ran in its own process while you read in-memory state in another. Read it through that module's routes, or store it in a database.
||||||| 4145127
1. Check that the listener's module was discovered: `modulith info` lists it under `modules`, and the INFO-level startup log names it in the `discovered N module(s)` line. A module without a `_manifest.py` shows `[no manifest]`, which is normal: manifests are optional. (`info` prints modules, configuration, plugins, and registered broker schemes — there is no per-listener listing. A module whose import fails stops the boot with a `ConfigurationError` that names it, and for a module that has a manifest, a declared listener that never registered is a boot failure too.)
2. If the module has a manifest, verify that it declares the event: `_manifest.py` → check `consumes`
=======
1. Check that the listener's module was discovered: `modulith info` lists it under `modules`, and the INFO-level startup log names it in the `discovered N module(s)` line. A module without a `_manifest.py` shows `[no manifest]`, which is normal: manifests are optional. (`info` prints modules, configuration, plugins, and registered broker schemes; `modulith events` lists the listeners of each event and marks one that never runs because nothing imports its file. A module whose import fails stops the boot with a `ConfigurationError` that names it, and for a module that has a manifest, a declared listener that never registered is a boot failure too.)
2. If the module has a manifest, verify that it declares the event: `_manifest.py` → check `consumes`
>>>>>>> 26ac8f8
3. Inspect broker state:
   - Database: `SELECT * FROM broker_message WHERE status IN ('pending','claimed')` for work still in flight, and `WHERE status = 'dead'` for the dead-letter view. The column only ever holds `pending`, `claimed`, `done`, or `dead`.
   - Redis: `xinfo groups modulith.events.<target>`, where `<target>` is the event's destination, by default its module and class name (for example `myapp.contracts.events.OrderPlaced`), and `modulith.events` is the default stream prefix (`MODULITH_STREAM_PREFIX` replaces it). List the streams with `SCAN 0 MATCH 'modulith.events.*'`, repeating with the returned cursor until it is `0`.
   - SHM (the default broker of `--topology processes`): `modulith broker dead-letter` lists the dead letters (see [Recovering from Broker Failure](#recovering-from-broker-failure)). For the queue, count the deliveries per group and status with a read-only `sqlite3` on the store, `<state_dir>/.modulith-shm-broker.db` (the path `modulith run` logs at startup), as the user that runs the service, since the state directory is mode 0700: `sqlite3 -readonly <state_dir>/.modulith-shm-broker.db "SELECT consumer_group, status, COUNT(*) FROM shm_delivery GROUP BY consumer_group, status"`. `pending` and `claimed` are work in flight and `dead` the dead letters; `done` rows exist only under `completion_mode = "mark"`. The tables are internal: read them, never write to them.

### Worker Crash Loop

The supervisor respawns a crashed worker after a doubling delay, and stops respawning it after more than five crashes in a row.

```mermaid
stateDiagram-v2
    [*] --> Running: spawn
    Running --> Waiting: crash 1 to 5
    Waiting --> Running: respawn
    Running --> GivenUp: crash 6 in a row
    Waiting : Waiting to respawn
    GivenUp : Given up
    note right of Waiting
        waits 1, 2, 4, 8, 16 s;
        then up to 60 s while
        the port is still held
    end note
    note left of Running
        a run of 60 s or more resets
        the delay and the count
    end note
    note right of GivenUp
        no respawn until the
        supervisor restarts
    end note
```

<<<<<<< HEAD
<<<<<<< HEAD
A process a dead worker started (a fork-started pool child, say) can outlive it and keep the worker's port, and another program can take the port while no worker holds it. The supervisor waits for the port and names it in a WARNING. It never kills the holder: it kills no process group, so a dead worker's descendants keep running. If the port is still held after the wait, the respawn fails to bind and the give-up message says that port was still held by another process instead of telling you to fix the module. Stop that process, or move the workers with `--worker-port-base`, then restart the supervisor.
||||||| 4145127
A process a dead worker started (a fork-started pool child, say) can outlive it and keep the worker's port. The supervisor never kills it: it kills no process group, so a dead worker's descendants keep running. If the port is still held after the wait, the respawn fails to bind and the give-up message says that port was still held by another process instead of telling you to fix the module. Stop that process, or move the workers with `--worker-port-base`, then restart the supervisor.
=======
A process a dead worker started (a fork-started pool child, say) can outlive it and keep the worker's port. The supervisor never kills it: it kills no process group, so a dead worker's descendants keep running. If the port is still held after the wait, the respawn fails to bind and the give-up message says that port was still held by another process instead of telling you to fix the module. Stop that process, or move the workers with `--worker-port-base`, then restart the supervisor.
||||||| 26ac8f8
A process a dead worker started (a fork-started pool child, say) can outlive it and keep the worker's port. The supervisor never kills it: it kills no process group, so a dead worker's descendants keep running. If the port is still held after the wait, the respawn fails to bind and the give-up message says that port was still held by another process instead of telling you to fix the module. Stop that process, or move the workers with `--worker-port-base`, then restart the supervisor.
=======
On Linux and macOS, what a dead worker started ends with it, a fork-started pool child for instance: the supervisor sends SIGTERM to the worker's process group, and SIGKILL a second later. A process the worker started in a session of its own (`start_new_session=True`) is left alone, and can keep the worker's port. If the port is still held after the wait, the respawn fails to bind and the give-up message says that port was still held by another process instead of telling you to fix the module. Stop that process, or move the workers with `--worker-port-base`, then restart the supervisor.
>>>>>>> 081e4a9
A port that is already taken when the supervisor starts gets a WARNING at once, `worker orders: port 9002 is already in use, by another program or by a worker of an earlier run that is still stopping`. The other modules start normally, and this one answers when the port is free, or never if the program keeps it: `--worker-port-base` moves the whole range.
<<<<<<< HEAD
>>>>>>> 26ac8f8
||||||| 26ac8f8
=======
A mistake in the configuration that would stop every worker never gets as far as a crash loop. `modulith run` prints `error: ...` with the fix and exits 1 before it starts one, for the same mistakes `modulith doctor` reports: an outbox other than `memory` without `outbox_url`, a broker that nothing installed delivers, or a subscription written for another broker.
>>>>>>> 081e4a9

1. Read the supervisor's output (the terminal running `modulith run`, or the container logs): it prefixes every worker line with the worker's name, such as `[orders]`
2. Test the broker itself: run `modulith doctor` with the environment of the deployment and read its `broker connection` line, which names the URL it tried and what it answered. A worker's `/health` answers 503 while its broker consumer is not ready
3. Check disk space (SQLite needs it)

### High Latency

1. Database broker — tune batch size: `MODULITH_BROKER_BATCH_SIZE=200` (default 100)
2. Every broker — run more listeners at once in each worker, when they wait on I/O: `MODULITH_BROKER_DISPATCH_CONCURRENCY=20` (default 10)
3. Every broker — add workers (`[tool.modulith.workers]`), when they use the CPU
4. Profile with `modupy[otel]` and check span duration

### URLs in error messages

modupy masks a connection URL wherever it prints one, so an alert that
matches error text holding a URL may need updating.

The broker store line and `modulith migrate`'s success line mask the user
name, the password and the whole query and fragment. For a URL that names a
host, they keep the scheme, host, port and database:
`migrated postgresql+psycopg://***@db.example.com:5432/app%40x?*** to head`.
The database is percent-encoded as SQLAlchemy 2.1 writes it, on 2.0 too. A
URL with a user name or password but no host prints as
`<redacted broker URL>`, such as one with a socket path in its query
(`postgresql+psycopg://app@/mydb?host=/run/pg`).

Any other message that quotes a URL (`scheme://…`) prints it by these rules.
The URL's first word runs to a space or quote; its `:` is the first `:` on
its line. Where an `@` is looked for: the rest of the message when no `/`
comes before that `:`, else the rest of the line.

- No `:`, no `@` after the `:`, or a `/` in the first word before the `:`:
  the first word alone is the URL. It prints as the store line prints a URL,
  so `redis://alice@cache:6379` prints as `redis://***@cache:6379`. (When that
  word holds another `scheme://` and an `@` follows, the third rule applies
  instead.)
- The user name and password print as `***` and the host stays
  (`redis://***@cache:6379/0`) when all of these hold:
  - the `:` is in the first word;
  - the text before it holds no `?`, `#` or `[`;
  - exactly one `@` follows the scheme where an `@` is looked for;
  - the text between the `:` and that `@` can't be a port followed by words
    (`cache:6379. Ask ops@example.com`);
  - nor can it be a port that isn't a number, followed by a query or
    fragment (`h:x?k=me@SECb`: no space or quote before its first `/`, `?` or
    `#`, and a `?` or `#` from there on).
- Otherwise the URL prints as `<redacted broker URL>`, and everything
  through the word after the last `@` (where an `@` is looked for) is
  dropped. So `url (redis://cache:6379) refused; contact ops@example.com`
  prints as `url (<redacted broker URL>`.
- The rest of the message is hidden from the first `?` or `#` after a `***@`
  host, or after the `scheme://` of any other URL. The text up to that `?`
  or `#` prints, then `***`.
  - When that `?` or `#` lies inside the URL's own span, nothing after the
    URL prints: `redis://us?er:SECa@cache:6379 failed` prints as
    `<redacted broker URL>`.
  - This doesn't apply when that `?` or `#` is the message's last character,
    or comes after a later URL's scheme. So
    `redis://cache:6379/0 refused. Is it up? Retry later` prints as
    `redis://cache:6379/0 refused. Is it up?***`.

---

## Reference: Supervisor, Proxy, and Boundary Environment Variables

Broker and outbox settings are covered in the topology sections above
(`MODULITH_BROKER`, `MODULITH_BROKER_<KEY>`, `MODULITH_OUTBOX`,
`MODULITH_OUTBOX_URL`). While a built-in broker runs, a `MODULITH_BROKER_<KEY>`
spelled close to an option that broker reads from the environment, such as
`MODULITH_BROKER_URLL`, stops startup, under `modulith run` before any worker
starts, with a "did you mean" hint instead of leaving the broker on its
default, and `MODULITH_BROKER_CONSUMER_GROUP`, removed in 0.11.0, stops it naming what replaced it; any other name is left alone. `MODULITH_DB_URL` is not a runtime variable: it is the
sync-driver URL the raw Alembic command reads, and `modulith migrate` reads
`outbox_url` instead. These are the remaining process-level knobs:

| Variable | Default | Effect |
|---|---|---|
| `MODULITH_ACTUATOR_MODE` | `auto` | `auto` \| `token` \| `open` \| `disabled` — see [Actuator Access](#actuator-access-_modulith). |
| `MODULITH_ACTUATOR_TOKEN` | unset | Bearer token for `/_modulith/*`. Required to mount the actuator under `auto` on a non-loopback bind or in production. |
| `MODULITH_PRODUCTION` | unset (false) | `1`/`true`/`yes`, case-insensitive. Treats the deployment as production: the actuator's `auto` mode requires a token even on loopback, and the boundary gate below is never disarmed. |
| `MODULITH_PROXY_MAX_BODY_BYTES` | `10485760` (10 MiB) | Per-request body cap for the reverse proxy in `--topology processes`. The proxy buffers each request body in memory, which is why the cap exists; raise it for large uploads. A larger body gets `413`, and the proxy logs a warning that names the limit and this variable. Must be a positive integer — anything else fails startup with a `ConfigurationError`, rather than silently reverting to the default. |
| `MODULITH_PROXY_MAX_CONNECTIONS` | `1000` | Most upstream connections the reverse proxy in `--topology processes` holds open at once to each worker replica. Each in-flight request, including a long-poll or streaming response, uses one until it finishes or its client disconnects; a request that finds none free to its worker for 5 seconds gets `503`. Must be a positive integer — anything else fails startup with a `ConfigurationError`. See [Connection pool](#process-per-module-topology). |
| `MODULITH_WORKER_LIVENESS_TIMEOUT_SECONDS` | unset (off) | `[tool.modulith] worker_liveness_timeout_seconds`. Seconds a worker under `modulith run` may leave its `/health` unanswered, once its port accepts connections, before the supervisor kills it and restarts it as after a crash. Any HTTP answer, a 503 included, counts. Must be a finite number greater than 0. See [Liveness Probe](#liveness-probe-is-the-proxy-running). |
| `MODULITH_REMOTE_EVENT_TYPES` | unset (send every event) | For a worker that `modulith run` does not start: the event types that something outside it listens to, fully qualified and comma-separated. It then keeps every other event it listens to itself in memory. See [Generated Manifests](#process-per-module-generated-manifests). `modulith run` clears it. |
| `UVICORN_TIMEOUT_KEEP_ALIVE` | `75`; `620` in generated manifests and extracted images | uvicorn's own variable. Seconds an idle connection from a client or load balancer stays open: `modulith run`, `modulith dev` in one process, and the proxy read it. Must be longer than the load balancer's idle timeout. |
| `UVICORN_TIMEOUT_GRACEFUL_SHUTDOWN` | `30` for `modulith run` in one process, `3` for `modulith dev` in one process; `20` in generated manifests and extracted images | uvicorn's own variable. Seconds open requests get to finish after the signal to stop. The proxy always gives them 30. |
| `MODULITH_CONTAINER_RUNTIME` | detected | `kubernetes` (or `k8s`), or `docker` (or `podman`, `containerd`). Read by `modulith doctor` only: tells its `single-host broker` check where the application runs when it detects nothing (rootless and cgroup-v2 containers can leave no trace) or detects the wrong one. |
| `MODULITH_DEV_BANNER` | unset | Set by single-process `modulith dev` only: the startup banner it printed, which the process that serves then logs at `DEBUG`, not a second time. `modulith run` clears it. Do not set it in a deployment. |
| `MODULITH_DEV_EVENTS` | unset | Set by `modulith dev` only, for the process that serves and for each worker: one line per published event is then printed (`color` or `plain`). `modulith run` clears it and `production = true` ignores it. Do not set it in a deployment. |
| `MODULITH_DEV_WARN_ONLY` | unset | Set to `1` by single-process `modulith dev` only. Under `strict_boundaries = true`, boundary violations then log a warning instead of aborting the boot, keeping interactive development usable. Process topology and `modulith run` ignore the marker. It is an environment variable rather than an in-process flag because it has to survive uvicorn's `--reload` fork. Do not set it in a deployment. |

---

## Reference: Broker Comparison

| Broker | Setup | Durability | Scale | Ideal For |
|---|---|---|---|---|
| `memory` | None | No | Single-process | Dev/test |
| `shm` (the default for `--topology processes`) | None (a SQLite file in `state_dir`) | Yes | Single-host process-per-module | Single host, nothing extra to run |
| `database` (SQLite) | Local file | Yes | Single-host process-per-module | Dev, single-host staging |
| `database` (Postgres) | Existing DB | Yes | Multi-host process-per-module | Production monolith and distributed |
| `database` (MySQL or MariaDB) | Existing DB (MySQL 8.0.1+ or MariaDB 10.6+) | Yes | Multi-host process-per-module | Production on MySQL or MariaDB |
| `redis-streams` | Docker/Cloud | Yes, with AOF¹ | High throughput, multi-host | High-load production |

¹ Redis streams are only as durable as Redis's own persistence: set `appendonly yes` with an `appendfsync` policy and keep Redis's data directory on a persistent volume, or use a managed Redis with AOF enabled. See [B. Redis Streams Broker](#b-redis-streams-broker).

---

## Next Steps

- For **detailed internal architecture**, see [docs/ARCHITECTURE.md](ARCHITECTURE.md)
- For **API reference**, see [docs/API_REFERENCE.md](API_REFERENCE.md)
- For **working examples**, see [examples/demo_app](../examples/demo_app): three modules whose stages (in-memory, durable outbox, process-per-module, Postgres, Redis) are switched by configuration, with the outbox bound from `outbox_url` and service functions that bind, publish, commit and unbind. [examples/README.md](../examples/README.md) lists the smaller and larger projects
- For **testing**, see [Cookbook §9](COOKBOOK.md#9-test-an-event-flow-with-the-pytest-plugin)
