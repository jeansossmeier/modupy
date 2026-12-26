# modupy Architecture Guide

How modupy works internally — the runtime, the plugin contract, the
transactional outbox, cross-process delivery, and the boundary verifier. This
is the "how it fits together" companion to the reference material:

- **[SPEC.md](../SPEC.md)** is the design document: the reasoning behind
  modupy's design. Where it and the code disagree, the code and
  [STABILITY.md](STABILITY.md) are right. Every section here points back to the
  relevant SPEC part for the reasoning.
- **[API_REFERENCE.md](API_REFERENCE.md)** is the generated reference for the
  public surface (`modulith.__all__`).
- **[COOKBOOK.md](COOKBOOK.md)** is task-oriented recipes.

If you only want to *use* modupy, start with the [README](../README.md) and
the [demo app](../examples/demo_app). Read this guide when you want to know why
the framework behaves the way it does, or you're writing a plugin/adapter.
modupy installs the `modulith` package, so you `import modulith` and run
`modulith`.

---

## 1. The core idea: one codebase, three deployment tiers

modupy is built around a single promise (SPEC §1.2): your module code —
`@event`, `@listener`, `publish()` — does not change as you move through three
runtime tiers. Only configuration does.

| Tier | `topology` / `outbox` | What runs | When |
|---|---|---|---|
| **In-process** | `single`, `outbox=memory` | one process, in-memory event bus | dev, small apps |
| **Durable in-process** | `single`, `outbox=postgres` | one process, events survive crashes via the outbox | production single-process |
| **Process-per-module** | `processes` (defaults to `shm`) | one subprocess per module behind a reverse proxy, or, with `own_process`, one per named module and one shared by the rest; events routed through the broker | when a module needs its own resource budget |

The whole architecture exists to make that promise true: the same `publish()`
call dispatches in-memory, or writes to a durable outbox, or fans out across
processes through a broker — decided entirely by configuration at bootstrap.

![The same three modules in three shapes: one process on day one, one process per module when a feature gets busy, and payments split off into its own service](images/growth.svg)

---

## 2. The runtime singleton and lazy bootstrap

**SPEC §6.1–6.2.** There is exactly one runtime per process: the module-global
`_runtime` in `modulith/runtime.py`. The public API in `modulith/decorators.py`
(`event`, `listener`, `publish`, `configure`) and `modulith/sync.py`
(`publish_sync`) are thin wrappers over it.

The runtime **bootstraps lazily** — it initializes on first use (the first
`publish()` or `publish_sync()`), not at import or process start. This is why
the startup banner in a uvicorn app appears after uvicorn's own lines, on the
first request that publishes an event, rather than at process launch (README
"30-second pitch").

Bootstrap builds everything in local variables first, so a failure while building leaves the runtime untouched and the next call tries again:

```mermaid
flowchart TD
    A["any publish() or bootstrap()"] --> B{"already bootstrapped?"}
    B -->|yes| R["return at once"]
    B -->|no| C{"called from inside<br>bootstrap itself?"}
    C -->|yes| E["ConfigurationError"]
    C -->|no| S["build config, plugins, bus<br>in local variables"]
    S --> F{"did the build raise?"}
    F -->|yes| U["roll back, re-raise,<br>next call retries"]
    F -->|no| I["install state,<br>mark bootstrapped"]
```

Bootstrap assembles the whole system in one shot:

1. `load_configuration()` resolves the effective config (§3).
2. `detect_application_package()` finds the app's root package (§4).
3. `create_plugin_manager()` wires pluggy and loads built-in + entry-point
   plugins (§5).
4. The `modulith_discover_modules` hook walks the package for modules; each
   module package (and its `_manifest.py`) is imported.
5. Queued listeners are flushed onto the new `InMemoryEventBus`.
6. If `verify_manifests` is on, `verify_manifest()` checks each declared
   manifest against reality (§9).

### Registration timing

`listener` registration works **before, during, and after** bootstrap. Before
bootstrap the runtime queues the listener and flushes it when the bus is
created; after bootstrap it registers directly. In a single process the
listener is wired correctly either way — the decorator never has to care
whether bootstrap has happened yet. The outbox bound from `outbox_url` delivers
to it as well. After a restart, though, a publication saved for it fails its
attempts until the listener's file is imported again, so import that file with
its module.

A process-per-module worker is stricter. It builds its broker consumer once at
startup, and that subscription list and the serializer's allowed event types
come from the listeners registered by then. A listener registered after that
runs locally but is **local-only**: it receives only events published in its
own process, never broker deliveries, and the worker logs a WARNING naming it.
Register such a listener while its module is imported.

`configure()`, by contrast, is only legal **before** the configuration is
resolved. Bootstrap imports the application package first and resolves the
configuration after it, so a `configure()` call at the top of the package's
`__init__.py` counts in every process that starts modupy: the app, a CLI
command, a worker. What the process configured itself before wins over it. The
modules are imported later; a call in one of them, or after bootstrap, raises
`ConfigurationError`, because the `Configuration` is frozen (`frozen=True`) and
mutating it after start would create inconsistent state.

---

## 3. Configuration resolution

**SPEC §6.3; `modulith/config.py`.** `load_configuration()` layers four sources,
highest priority first:

1. explicit keyword arguments to `configure()` / `load_configuration()`
2. `MODULITH_*` environment variables
3. the `[tool.modulith]` table in `pyproject.toml`
4. hard-coded defaults on the `Configuration` dataclass

Every setting has a sensible default, so an app with no `[tool.modulith]` and no
env vars runs. The design bias is *fail loud on misconfiguration* rather than
silently guess:

- **Unknown scalar keys raise**, listing the valid keys — a typo can't silently
<<<<<<< HEAD
  no-op. So does a `broker_options` key the built-in broker it was written for
  does not read: the broker `pyproject.toml` or `configure()` names, not one an
  environment variable switches to at deploy time. With no broker named there,
  only a key no built-in broker reads raises. A third-party broker's options
  are not checked.
- **Only scalar fields have env vars.** The table-valued fields
  (`outbox_options`, `broker_options`, `workers`) come from
  `[tool.modulith.*]` subtables only. An empty-string env var is treated as
  *unset* (templated deploys commonly render `MODULITH_X=""`), and booleans are
||||||| 4145127
  no-op.
- **Only scalar fields have env vars.** The table-valued fields
  (`outbox_options`, `broker_options`, `workers`) come from
  `[tool.modulith.*]` subtables only. An empty-string env var is treated as
  *unset* (templated deploys commonly render `MODULITH_X=""`), and booleans are
=======
  no-op. Every refusal ends with the place the value came from: the path of the
  `pyproject.toml`, the variable, or `configure()`.
- **A name nothing reads warns.** A misspelled `broker_options` key, an option
  that belongs to another built-in broker, another key of
  `[tool.modulith.verify]`, or a `MODULITH_*` variable one typo away from a real
  one (or named after a setting that has no variable) logs one WARNING per
  process with the nearest valid name, and `modulith doctor` lists it. It does
  not raise: an application with such a name runs today, on the default.
  The options of a broker modupy does not ship are the plugin's own and are
  never reported, and `doctor` alone mentions a table or variable that resembles
  nothing modupy reads.
- **Only single-value fields have env vars.** The list and table-valued fields
  (`own_process`, `outbox_options`, `broker_options`, `workers`,
  `subscriptions`) come from `pyproject.toml` only. An empty-string env var is treated as
  *unset* (templated deploys commonly render `MODULITH_X=""`), whitespace around
  a value is dropped, and booleans are
>>>>>>> 26ac8f8
  parsed strictly (`1/true/yes` · `0/false/no`) — any other value raises rather
  than coercing garbage to `False`. Broker adapters additionally layer their
  own `MODULITH_BROKER_<KEY>` environment contract over `broker_options`.
  While a built-in broker runs, such a name spelled close to an option it
  reads there (`MODULITH_BROKER_URLL`) raises with a "did you mean" hint, and
  `MODULITH_BROKER_CONSUMER_GROUP`, removed in 0.11.0, raises naming what replaced
  it; any other name is left alone, as an unknown subtable is.
- **Subtable spellings are policed.** `[tool.modulith.outbox_options]` is the
  *only* outbox-options subtable; a `[tool.modulith.outbox]` subtable raises,
  pointing at `outbox_options` (`outbox` is the scalar adapter name).
  `broker`/`broker_options` are aliases but colliding subtables raise; a typo of
  a real subtable raises with a "did you mean" hint. `[tool.modulith.verify]`
  supports `disabled_rules`, a list of boundary-rule names to turn off (a
  malformed value raises); genuinely-unknown subtables are dropped, since a
  plugin or a later version may own them.
- **A `pyproject.toml` that fails to parse raises** — including the
  duplicate-key collision TOML throws when a key is written as both a scalar and
  a table. Silently skipping it would revert every setting (including
  `production = true`) to defaults with no warning.

**`[tool.modulith.outbox_options]`.** Config load validates these keys whenever
they are present. When the store is bound from `outbox_url` (a
durable outbox and no store bound yet), `Runtime.bind_configured_outbox`
forwards them to `outbox.configure()` in the same call that binds the store.
Bootstrap makes that call only while `auto_discover` is on (the default);
every process-topology worker makes it after importing its module.
The table gives each key's default, which is `configure()`'s own, and its
check:

| Key | Default | Accepted |
|---|---|---|
| `claim_strategy` | `"lease"` | `"lease"`, `"advisory_lock"`, `"none"` (§7.4) |
| `claim_lease_seconds` | `60` | finite number > 0, at most 86400 (one day) |
| `claim_batch_size` | `100` | integer > 0 |
| `dead_letter_after_attempts` | `10` | integer > 0 |
| `retry_interval_seconds` | `30` | finite number > 0 |
| `retry_stale_seconds` | `30` | finite number > 0 |
| `max_retry_backoff_seconds` | `300` | finite number > 0 |
| `completion_mode` | `"update"` | `"update"`, `"delete"`, `"archive"` (§7.3) |
| `renamed_listeners` | none | table of old listener id to new listener id (§7.2) |

Three more keys are validated too but are not `configure()` settings:
`bind_configured_outbox` applies them to the engine it builds. `pool_size`
(integer > 0) and `max_overflow` (integer of 0 or more) are SQLAlchemy's
settings of the same names and default to its 5 and 10; DEPLOYMENT.md does the
arithmetic for a whole deployment. `sqlite_wal` runs
`PRAGMA journal_mode=WAL` on every new connection. It accepts `true` or `false`
(off by default, so a database file's journal mode is never changed unless
asked). It applies to SQLite only and is ignored for other databases, so one
pyproject can serve a SQLite development setup and a Postgres deployment.
DEPLOYMENT.md covers what WAL changes on disk. A tenth key, `pool_pre_ping`,
is not a `configure()` setting either: on a PostgreSQL or MySQL `outbox_url`
the engine `bind_configured_outbox` builds tests a pooled connection each time
it takes one and replaces one the server has closed. It accepts `true` (the
default) or `false`, and is ignored for SQLite.

Any other key in the table is rejected with a `ConfigurationError` that lists
the valid keys and suggests the closest one, so a misspelled or obsolete key
fails at startup instead of being dropped silently. An application that calls
`outbox.configure()` before bootstrap keeps its own store and settings:
`outbox_url` and these keys are then not applied, and bootstrap logs a WARNING
naming the keys it ignored.

A URL the engine cannot be built from is a `ConfigurationError` that names the
setting and the fix (the URL to use, or the extra to install) and repeats the
URL's scheme only, never its password. Two incomplete setups log a WARNING
instead, because the application may still complete them: `outbox_url` without
`outbox` at bootstrap, and a durable `outbox` without a store at
`outbox.start()` or the first publish with a session bound.

Two cross-field safety checks run in `_validate()`:

- **`production` + defaulted memory outbox → error.** Starting production on the
  in-memory outbox would lose events on restart; you must set a durable outbox
  or explicitly opt into `outbox = "memory"`.
- **`topology = "processes"` chooses a durable broker.** With no broker or
  URL/DSN it defaults to local `shm`; a configured URL/DSN instead infers
  `database`. An explicit memory broker raises because it cannot carry events
  between processes. (`topology = "subinterpreters"` remains reserved.)

`Configuration.explicit_keys` records which keys the user set versus which took
a default; the safety checks key on it (e.g. "defaulted memory outbox" is
different from "explicitly chose memory").

---

## 4. Auto-discovery

**SPEC §6.4; `modulith/builtin/discovery.py`.** Discovery is itself a plugin —
the `modulith_discover_modules` hook (`firstresult=True`: the first plugin to
return a non-`None` list wins). The built-in implementation:

- takes the application package the runtime resolved from the configuration, or
  detected (SPEC §6.4),
- walks its immediate subpackages, treating each **non-underscore-prefixed**
  subpackage as a module (`_internal/` and friends are private), except a
  `tests` or `test` package, which is test code and is never imported (the
  names live in `modulith/discovery.py`, which `modulith audit` reads too),
- imports each module package so its `@listener`s register, and imports the
  module's optional `_manifest.py`.

Because discovery *imports* module packages, `@listener` functions must be
reachable from the module's `__init__.py` (e.g. `from . import handlers`) to be
registered at startup. `modulith verify` reports a file with listeners that
nothing imports. Override the hook for custom layouts — namespace
packages, multi-root projects, filesystem manifests.

---

## 5. The plugin contract

**SPEC Part IV.** Everything modupy does beyond the bare event bus is a
plugin. There are three distinct extension mechanisms, chosen by shape (SPEC
§3.3):

### 5.1 Hookspecs (many plugins, results combined)

`modulith/hooks.py` declares **13 hookspecs** — the stable, versioned contract.
Adding a hook is fine; changing an existing signature breaks every published
plugin. Three shapes:

- **Aggregating** (default): every plugin runs, results concatenate into a list
  — `modulith_verify_module`, `modulith_render_documentation`.
- **`firstresult=True`**: plugins run until one returns non-`None`; that wins —
  `modulith_discover_modules`, `modulith_resolve_event_target`.
- **Side-effect** (return `None`): every plugin runs for effect —
  `modulith_after_module_load`, `modulith_before_event_published`,
  `modulith_after_event_published`, `modulith_on_publish_error`,
  `modulith_on_listener_dispatch`, `modulith_on_listener_complete`,
  `modulith_on_listener_error`, `modulith_register_brokers`,
  `modulith_register_consumers`.

Plugins implement a hook with `@hookimpl` (from `modulith.markers`) and are
discovered via the `modulith` entry-point group in their `pyproject.toml`.

### 5.2 Driver protocols (exactly one wins)

`modulith/protocols.py` defines the `runtime_checkable` driver contracts —
`PublicationStore`, `EventSerializer`, `Broker`, `Consumer` — plus
`HealthAwareConsumer`, the optional capability a consumer may add so worker
readiness checks can query it. Stores and
serializers are "one wins" drivers: exactly one is active per app, wired
**explicitly** at startup, in one of two ways:

- **Config binding.** With a durable `outbox` and an `outbox_url`, modupy
  builds a `PostgresPublicationStore` and the plain `JsonEventSerializer` and
  passes them, with the `outbox_options` tuning keys (§3), to
  `outbox.configure()` unless the application already bound a store. Bootstrap
  does this only while `auto_discover` is on; every process-topology worker
  does it after importing its module.
- **Explicit wiring.** The application calls
  `modulith.builtin.outbox.configure(store, serializer)` itself, with
  `PostgresPublicationStore` from `modulith.adapters.postgres_outbox` or its
  own store, before bootstrap. This is the path for a custom serializer or a
  custom store.

Either way a server calls `outbox.start()` from its ASGI startup, after
`modulith.bootstrap()`, because `configure()` at import time runs before the
event loop exists and the retry loop and crash sweep need it; it publishes
inside `outbox.transaction()`, which binds the session with
`outbox.bind_session()`, commits, and ends the bind with
`outbox.unbind_session()`; and it calls `outbox.shutdown()` on the way out.
All of those, and `PostgresPublicationStore`, are the documented wiring surface
in [STABILITY.md](STABILITY.md), even though the module holding the store is
otherwise an adapter internal. There is no
entry-point auto-discovery for drivers — only hook plugins are discovered.
Adapters implement a protocol by **duck typing**; they don't need to subclass
it (`runtime_checkable` is there so apps can `isinstance`-check for
diagnostics).

Brokers are the exception: many can be active at once, routed by scheme (§8.2).
`Consumer` is the broker's cross-process consumer half — the process-per-module
worker runs one per module, built by a factory registered via
`modulith_register_consumers`. Like brokers, exactly one consumer adapter wins
per scheme; the redis-streams adapter registers both halves (§8.3), as does the
database adapter (§8.4), and the local durable SHM adapter (§8.5).

### 5.3 The plugin manager and the observe-shield

**`modulith/manager.py`.** `create_plugin_manager()` builds the pluggy
`PluginManager`, registers the hookspecs, loads the built-in plugins (honoring
the `disable` list) and entry-point plugins, and calls `pm.check_pending()` so a
misspelled hook *name* fails at startup rather than silently never firing.

The critical safety property here is the **observe-contract shield**. The
per-listener observe hooks (`on_listener_dispatch` / `_complete` / `_error`),
`modulith_after_event_published` and `modulith_on_publish_error` are
documented as observers that *never gate* dispatch. The manager enforces this:
exceptions raised by those hook implementations, a plugin's own `wrapper=True`
hookimpls included, are logged and swallowed. The shield is the outermost
wrapper: its wrappers are `tryfirst` and it registers after every plugin the
manager loads.
A failing span exporter or a broken alerting plugin can therefore never mask a
listener's own outcome, and — crucially — can never kill the outbox retry loop:
an unshielded observer exception propagating out of the retry task would stall
delivery for every pending publication in the table, not just the one it hit.

---

## 6. Event dispatch: the paths a `publish()` takes

**`modulith/event_bus.py`, `modulith/runtime.py`, `modulith/sync.py`.** The
`InMemoryEventBus` is the default single-process bus: an async bus that keys
listeners by `type(event)` and dispatches to **all** listeners for that type
**concurrently**. One listener raising does not block the others.

Every entry point ends in `Runtime.publish()`, which picks the durable path only inside a bound session:

```mermaid
flowchart TD
    A["await publish(event)"] --> R["Runtime.publish()"]
    S["publish_sync(event)"] --> Q{"loop running<br>on this thread?"}
    Q -->|yes| E["RuntimeError:<br>use await publish()"]
    Q -->|no| N{"called from inside<br>a dispatch?"}
    N -->|no| D["block on the persistent<br>daemon-thread loop"]
    N -->|yes| F["block on a fresh<br>short-lived loop"]
    D --> R
    F --> R
    R --> O{"outbox store set<br>and session bound?"}
    O -->|yes| P["save rows now,<br>listeners after commit"]
    O -->|no| M["listeners run now,<br>concurrently"]
    P --> X["sync listeners run on<br>executor threads"]
    M --> X
```

`Runtime.publish()` is the single funnel. Its sequence:

1. Fire `modulith_before_event_published` (validation/enrichment/audit at the
   boundary; raising here aborts the publish and rolls back an enclosing
   transaction).
2. Decide the path:
   - **Durable (outbox) path** — when the outbox plugin is active *and* a
     transaction session is bound to the current context: the event is
     persisted as `EventPublication` rows inside the business transaction and
     dispatched after commit (§7).
   - **In-memory path** — otherwise: dispatch directly to the bus now.
3. On success fire `modulith_after_event_published`. On a failure between the
   two publish hooks (outbox persist, event serialization, an inline broker
   route) fire `modulith_on_publish_error` instead and re-raise — the after
   hook is scoped to a successful publish, so the error hook is where a plugin
   closes the span it opened in step 1.
4. Wrap each listener invocation in the lifecycle hooks
   (`on_listener_dispatch` → listener → `on_listener_error` if it raised →
   `on_listener_complete` either way).
   On the in-memory path the listeners run inside step 2, so these hooks fire
   before the after hook, which fires even when a listener raised;
   `publish()` then re-raises the first listener error. A `CancelledError` the
   listener raised itself (it awaited something that was cancelled) becomes a
   `RuntimeError` naming the listener; only a cancel of the publishing task
   leaves `publish()` as a cancellation.
   On the durable path they fire after commit (§7.1).

On the in-memory path, which is every publish under the memory outbox, the
listeners run inside `publish()`, so they run while the publisher's transaction
is still open. On a SQLite file, a publisher that has already flushed a write
holds the file's write lock, and a listener that writes in its own transaction
waits on that lock until SQLite's busy timeout runs out. The listener then
fails with `database is locked`, and `publish()` re-raises the failure. Publish
before you flush, as `place_order` in the
[demo app](../examples/demo_app/shop/orders/__init__.py) does.

### Event order

Events have no order, in any topology and on any broker:

- The listeners of one event run concurrently, and so do those of different
  events. A listener that publishes a second event starts that event's
  listeners before the first event's other listeners have finished.
- A worker runs up to `dispatch_concurrency` deliveries at once, and replicas
  of a module share its deliveries.
- A failed delivery runs again after later ones.

So a listener for `PaymentReceived` can run while the same module's listener
for `OrderCreated` is still writing its copy of that order. If a listener needs
data from an earlier event, put the data on the event that triggers it.
Otherwise raise while the data is missing, so that the outbox or the broker
delivers the event again; the in-memory path has no second delivery.
`dispatch_concurrency = 1` with one worker makes a module start one broker
delivery at a time, which keeps listeners from overlapping but still reorders
retries.

### The four contexts, one API

- **Async, no transaction** → in-memory concurrent dispatch.
- **Async, inside a bound session** → durable outbox path.
- **Sync code** → `publish_sync()` detects its context (SPEC §5.2): it refuses
  to run on a thread that already has a running loop (use `await publish`), runs
  a publish made from inside a sync listener on a fresh short-lived loop to avoid
  exhausting the shared executor, and otherwise dispatches on a persistent daemon-thread
  loop and blocks. A budget timeout (default 30s) protects against listener
  deadlocks and raises `PublishSyncTimeout` — a subclass of `TimeoutError` that
  is deliberately distinct from a `TimeoutError` raised *by* a listener, so the
  framework never swallows a genuine application failure as a budget overrun.
  That persistent daemon-thread loop is a second event loop.
  - **Bootstrap:** the first `publish_sync()` bootstraps the runtime on the
    calling thread, before it hands the event to that loop and outside its
    timeout, so package auto-detection sees the caller's module and a failing
    bootstrap raises from the call. Sync code has no running loop to start the
    durable outbox's retry loop on: with an outbox bound from `outbox_url`, the
    retry loop and its crash sweep start at the first publish made inside a
    bound session, as after `modulith.bootstrap()` from sync code. They start on
    the server's loop when that publish comes from a `def` route, whose thread
    can reach it, and on the daemon-thread loop otherwise.
  - **Outbox:** an outbox `AsyncEngine` also driven by `await publish()` on the
    app loop is shared across both loops. With asyncpg, aiomysql or asyncmy,
    the pool never hands a call a connection that another event loop opened:
    the call gets a new connection, and the other loop's connection is closed
    on that loop the next time that loop runs, or, if that loop is closed,
    dropped so that its socket closes when Python frees it. psycopg and
    SQLite connections work from any loop. The store's own calls from the
    daemon loop take connections from a pool of that loop's own, and with
    `claim_strategy="advisory_lock"` its lock connections from a lock pool
    of its own. The
    application's own sessions on the engine still share its pool: on every
    driver, once every pooled connection is checked out, a session that
    waits for one after another loop already has raises `RuntimeError:
    <Queue> is bound to a different event loop` or stalls for up to
    `pool_timeout`.
  - **Database broker:** the broker never shares its pool across loops. It
    submits a call from another loop to the loop that first used it and runs
    the call there, so that loop must stay running and unblocked.

  See [DEPLOYMENT.md](DEPLOYMENT.md): "Durable Single-Process (Outbox Pattern)"
  for the outbox and "A. SQLite Database Broker (Zero Infrastructure)" for the
  database broker.
- **Sync listeners** run in the event loop's default executor
  (`wrap_sync_listener`). Two sharp edges: only *synchronous* SQLAlchemy
  sessions work in an executor thread (an `AsyncSession` needs the greenlet
  bridge), and multiple sync listeners for one event run concurrently on
  separate threads with copies of the same context — share only thread-safe
  resources.

---

## 7. The transactional outbox

**SPEC Part VII; `modulith/builtin/outbox.py`,
`modulith/adapters/postgres_outbox.py`.** The outbox solves the dual-write
problem: an event published inside a DB transaction must be delivered **if and
only if** that transaction commits.

### 7.1 Save, then dispatch after commit

The calls for one publish inside a bound session, under the default `"lease"` claim strategy:

```mermaid
sequenceDiagram
    participant App as Request handler
    participant RT as Runtime
    participant OB as outbox plugin
    participant ST as PostgresPublicationStore
    participant DB as SQLAlchemy session
    participant L as Listener
    App->>OB: bind_session(session)
    App->>RT: await publish(event)
    RT->>RT: modulith_before_event_published
    RT->>OB: persist(event)
    OB->>ST: save(pub), once per listener
    ST->>DB: add row, queue id in session.info
    RT->>RT: modulith_after_event_published
    App->>DB: await session.commit()
    alt transaction committed
        DB->>ST: after_commit event
        ST-)ST: create task _dispatch_after_commit
        ST->>ST: claim_publication takes a lease
        ST->>OB: _dispatch_with_lease_renewal
        OB->>L: await listener(event)
        OB->>ST: complete_claim, or fail_claim
    else rolled back or closed
        DB->>ST: after_transaction_end event
        ST->>ST: drop queued ids, log WARNING
    end
```

- `PublicationStore.save()` is called *inside* the business transaction, using
  the **same** session/connection. So the publication row commits atomically
  with the data that produced it — a rollback discards the event too (no ghost
  events), and a commit guarantees the event is durably recorded (no lost
  events).
- Dispatch happens **after commit**. The Postgres adapter registers a single
  SQLAlchemy `after_commit` listener that schedules delivery of the rows queued
  during that transaction, `pool_size` of them at a time. The deliveries run on
  the committing event loop; a sync session that commits in a thread without one
  hands them to the retry loop's. The listener also notes a session whose
  database or schema is named differently from the store's: when a row is then
  not found where the store reads, one ERROR names both places. Broker routing is **commit-gated** for the same
  reason: inside a transaction `publish()` must not touch the broker, because a
  rollback can't un-send a message.
- An event loop runs at most two thirds as many after-commit deliveries at
  once as its engine's pool can open connections (10 with SQLAlchemy's default
  of 5 + 10, and on a pool without a limit), so one large transaction cannot
  take every connection from the application. The others wait their turn, and
  a sweep delivers those older than `retry_stale_seconds`.

### 7.2 Retry loop, backoff, dead-lettering

**SPEC §7.4.** A publication row moves through these states under the default `"lease"` strategy.
The numbers are the defaults of `dead_letter_after_attempts` (10) and `max_retry_backoff_seconds` (300):

```mermaid
stateDiagram-v2
    direction LR
    state "dead-lettered" as Dead
    [*] --> Pending: business transaction commits
    Pending --> Delivering: after-commit task or sweep
    Delivering --> Completed: delivered
    Delivering --> Waiting: failed, attempt_count below 10
    Waiting --> Delivering: sweep after backoff
    Delivering --> Dead: failed, attempt_count reaches 10
    Dead --> Delivering: --retry-all, attempt_count reset
    Delivering --> Pending: lease expired, dispatch never started, no attempt charged
    Delivering --> Waiting: lease expired after dispatch started, one attempt charged
    Delivering --> Dead: lease expired after dispatch started, attempt_count reaches 10
    Completed --> [*]
    note right of Waiting
        backoff after the n-th failure
        min(2^(n-1), 300) seconds
    end note
```

A background retry loop drives redelivery:

- Each sweep takes pending publications published at least `older_than` ago:
  through `claim_batch` under the default `"lease"` strategy, and through
  `find_incomplete` otherwise. On startup the sweep uses `older_than=0`
  (recover everything a crash left behind); steady-state it runs every
  `retry_interval_seconds` (30) and takes only rows at least
  `retry_stale_seconds` (30) old, so it doesn't thrash on freshly-published
<<<<<<< HEAD
<<<<<<< HEAD
  events. Each sweep takes up to `claim_batch_size` rows, and one that took a
  full batch and delivered at least one of its rows is followed at once by the
  next, so a backlog drains without waiting an interval per batch. A batch
  whose rows all failed, or still wait on their backoff or a full broker store,
  waits for the interval, so failing rows are not retried in a tight loop.
||||||| 4145127
  events.
=======
  events.
||||||| 26ac8f8
  events.
=======
  events. Rows still waiting for their backoff are left out of the query, so
  however many there are, they never take the place of a row that is due.
>>>>>>> 081e4a9
- A full batch means that more rows are probably waiting, so the loop does not
  wait for the interval then: it sweeps again at once, until a batch comes back
  short or a whole batch moves nothing on. A row counts as moved on when it was
  delivered, dead-lettered or tried for the first time, so a table full of rows
  that only fail is still retried at the interval's pace. One sweep delivers
  its rows one after the other, so a backlog uses at most a few connections of
  the pool while live events are delivered beside it.
>>>>>>> 26ac8f8
- Start-up recovery is immediate: no grace period holds fresh rows back, so a
  new publication can wait behind a crashed process's backlog. Under the
  default `"lease"` strategy, `claim_batch` takes up to `claim_batch_size`
  rows with `older_than=0`, a row committed moments ago among them, and
  orders them by `coalesce(last_attempt_at, published_at)`, oldest first. It
  claims the whole batch before the sweep delivers its first row, and the
  sweep delivers the rows in that order. A publication committed just before
  the claim therefore sits behind the older rows of its batch, and its own
  after-commit delivery finds the row claimed and leaves it to the sweep. The
  cost is delay, not loss: the row waits for the delivery of the rows ahead of
  it. A row committed after the claim is claimed and delivered by its own
  after-commit task as usual.
- A row the crashed process was delivering under a lease (`claim_strategy=
  "lease"`, the default, which after-commit dispatch also takes) stays claimed
  until that lease expires: the startup sweep skips it, and the first sweep
  after expiry recovers it. In the normal case that is within
  `claim_lease_seconds` plus `retry_interval_seconds` of the crash. It takes
  longer when `retry_stale_seconds` exceeds the lease, because a periodic
  sweep only takes rows at least that old. It also takes longer while the
  previous sweep is still dispatching a slow batch, because the interval
  counts from the end of that sweep. And no sweep recovers anything while
  the runtime is not bootstrapped. A crash leaves leased the row being
  delivered and every row of its claimed batch the sweep had not reached
  yet, and those rows wait out the lease the same way. A graceful stop that
  cancels a sweep releases the row being delivered at once, and leaves only
  the unreached rows leased. Rows the sweep had already delivered, failed or
  released are not leased.
- A row belongs to the process that registers its listener, under the id the
  row carries or the one `renamed_listeners` replaces it with. What happens to
  a row nobody registers depends on what the process can know. A single process
  has every listener, so it charges the row and dead-letters it, and the
  message lists the event's listeners and the setting to write. A
  process-per-module worker cannot see what its siblings register: it leaves
  the row untouched, and logs one WARNING per listener once the row has waited
  for `max_retry_backoff_seconds` plus ten intervals (600 s) and no process
  has claimed any row of that listener meanwhile. The row is delivered once
  the setting names its new listener.
- A delivery cut off mid-listener counts as a failed attempt. The claim
  marks a row's dispatch as started (`dispatch_started`, migration `0007`)
  just before its listener runs, and the next claim of a lapsed row with
  that mark charges it one attempt, as if the listener had raised. A
  listener that keeps killing its process therefore backs off and
  dead-letters instead of being redelivered on every restart. Rows that
  only waited in a claimed batch, and rows a graceful stop released, come
  back uncharged. Under `"advisory_lock"` and `"none"` nothing records that
  a delivery started, so such a row is redelivered without limit there.
- Rows committed but not yet claimed, and rows under `"none"`, are recovered
  by the startup sweep.
- Under `"lease"`, a descendant forked from the process, such as a
  fork-started `multiprocessing` or `ProcessPoolExecutor` child, can also keep
  the dead process's row locks. A claim or completion transaction holds row
  locks until it commits. When the process dies inside one while a descendant
  still holds a copy of that connection's socket, the session stays idle in
  its open transaction, and every sweep skips those rows until the descendant
  exits or Postgres ends the session. `idle_in_transaction_session_timeout` on
  the outbox's role makes Postgres end it; DEPLOYMENT.md's
  [Postgres and PgBouncer settings for `advisory_lock`](DEPLOYMENT.md#postgres-and-pgbouncer-settings-for-advisory_lock)
  covers it.
- Under `"advisory_lock"` the row's lock lives as long as the dead process's
  Postgres session. When the process dies on a live host, its kernel closes
  the socket, the session ends, and the startup sweep recovers the row at
  once. Three cases keep the lock longer, and every sweep skips the row
  meanwhile:
  - A descendant forked from the process, such as a fork-started
    `multiprocessing` or `ProcessPoolExecutor` child: it keeps a copy of the
    lock connection's socket, so the session and its locks outlive the process
    for as long as that descendant lives. An orphaned `ProcessPoolExecutor`
    worker does not exit on its own, so it must be killed to free the locks;
    under `--topology processes` the supervisor does that.
    Start such children with the `spawn` or `forkserver` method
    (`multiprocessing.get_context("spawn")`, passed as `ProcessPoolExecutor`'s
    `mp_context`), which does not inherit the connection.
  - A host loss or a network partition: nothing closes the socket, so the row
    stays locked until Postgres drops the dead session through TCP keepalive.
    With stock Linux defaults that takes about 2 h 11 min: 7200 s idle, then 9
    probes 75 s apart.
  - A process that hangs without exiting keeps its session, and so its locks,
    until it resumes, or until it and every descendant forked from it have
    exited.
- Backoff is exponential, measured from `last_attempt_at` (not `published_at`),
  and **capped at 5 minutes** — a persistently-failing listener actually backs
  off instead of being retried every sweep. The SQL store leaves rows still
  waiting on their backoff out of the sweep's query, so they never fill the
  `claim_batch_size` batch and hold back a row that is due.
- After **10 attempts** a publication is **dead-lettered** (surfaced via
  `modulith outbox status` and the doctor command) instead of retrying forever.
  Rows already over a lowered `dead_letter_after_attempts` are dead-lettered at
  the next sweep.
- Each failed attempt logs a WARNING naming the listener, the event, the
  attempt, when the next one is at the latest and the error, with the traceback
  on the first one. `last_error` keeps
  the error's type and message, with characters a text column cannot store
  written as escapes, so any failure can be recorded and counts.
- The retry loop is exception-shielded end to end: an ack/observe/error-hook
  failure is logged, never allowed to kill the loop. A listener that raises
  `asyncio.CancelledError` while nothing is stopping the outbox has failed like
  any other.

**Postgres session settings for `"advisory_lock"`.** Shortening the wait after a
host loss or a partition takes server keepalive settings, and running behind
PgBouncer takes session pooling and PgBouncer's own keepalive settings.
DEPLOYMENT.md's
[Postgres and PgBouncer settings for `advisory_lock`](DEPLOYMENT.md#postgres-and-pgbouncer-settings-for-advisory_lock)
lists them, with the URL, `connect_args` and `ALTER ROLE` forms.

### 7.3 Completion modes

**SPEC §7.3.** When a listener succeeds, `mark_complete()` runs. The
completion mode (set via `outbox.configure(completion_mode=...)` or
`outbox_options.completion_mode`) decides the
physical effect:

- `update` — flip `completed_at` in place (default; keeps an audit trail),
- `delete` — hard-delete the row (smallest table),
- `archive` — move it to `event_publications_archive` (audit trail without
  bloating the hot table; `purge` trims the archive past its retention).

### 7.4 The Postgres adapter

**SPEC §10.1.** `PostgresPublicationStore` is built on portable SQLAlchemy 2.0
Core/ORM with asyncpg, shipped in `modupy[postgres]` with packaged Alembic
revisions. Always migrate to `head` (`alembic upgrade head` against the
packaged `alembic.ini` — see [MIGRATION_GUIDE.md](../MIGRATION_GUIDE.md), the
outbox migration step): `0001_initial` alone is **not** enough for the shipped
default, because the lease columns (`claim_owner`, `claim_token`,
`claim_until`) arrive in `0003_outbox_claim_leases`, the claim/scan indexes
in `0005_outbox_scan_indexes`, `dispatch_started` in
`0007_outbox_dispatch_started`, and `trace_context` in
`0008_outbox_trace_context`; `0009_outbox_ts_microseconds` then stores the
timestamps to the microsecond on MySQL and MariaDB, and
`0010_outbox_sqlite_pending` indexes the incomplete rows on SQLite. Against a
schema missing any of those columns
the blast radius is not confined to delivery: `EventPublicationRow` maps
every one of them unconditionally, so `save()`'s
bound-session path enlists a row naming those columns in the caller's own
session, and the caller's business `commit()` — not just the sweep — fails
outright on the missing column. The sweep's own claim query fails the same
way and is exception-shielded (a transient store error must cost one sweep,
not the whole retry loop), so a process that only reads the outbox delivers
nothing and logs one ERROR, `outbox sweep failed: the outbox tables in ... are
missing or from an older version`, with the `modulith migrate` command to run;
but any publish inside a bound transaction aborts that write. The error the
application gets then carries the same line as a note, which Python prints
under it in the traceback.

Timestamps are normalized to UTC-aware on write because SQLite (used by the
fast test suite against the same code path) loses tz. The default suite runs
this adapter against in-memory SQLite; the integration suite runs it against a
real `postgres:16` via testcontainers.

**Concurrent sweepers.** Two processes running the retry loop against one
outbox table are coordinated by `outbox.configure(claim_strategy=...)` or
`outbox_options.claim_strategy` (`modulith/_claims.py`); the shipped default
is `"lease"`:

| `claim_strategy` | How it coordinates | Cost |
|---|---|---|
| `"lease"` (default) | `claim_batch()` selects `FOR UPDATE SKIP LOCKED` on Postgres, writes `claim_owner`/`claim_token`/`claim_until` and **commits before dispatch**. On MySQL and SQLite it claims each selected row with a conditional `UPDATE` that re-checks `completed_at IS NULL AND (claim_until IS NULL OR claim_until <= now)`, and drops a row a concurrent sweeper claimed first. The lease renews at one third of `claim_lease_seconds` while dispatch is in flight, and completion/failure writes are fenced on `claim_token` so an expired claimant cannot clobber a newer one | Postgres: one extra write per claimed batch. MySQL/SQLite: one `UPDATE` statement per candidate row |
| `"advisory_lock"` | a per-publication `pg_try_advisory_lock` held for the duration of the dispatch. Postgres-only — a non-Postgres store, a store without `find_by_id`, or an engine on `StaticPool` or `SingletonThreadPool` (one shared connection) is rejected at `configure()` | no extra write, but a held AUTOCOMMIT connection (no open transaction) per in-flight row. Lock connections come from a separate pool sized like the engine's, so held locks never starve the listener or the store's own reads of the engine pool. With a `QueuePool` (the async engine default) a process can therefore hold up to 2×(`pool_size` + `max_overflow`) Postgres connections during a burst, and keeps up to `pool_size` idle lock connections open after it. The after-commit path holds one lock connection for each delivery it runs, so at most two thirds of the lock pool (§7.1). An after-commit dispatch that waits past `pool_timeout` for a lock connection logs a WARNING and leaves its row, untouched and uncharged, to the sweep, which delivers one row at a time. A sweep that itself waits past `pool_timeout` logs a WARNING and leaves the rest of its batch to the next sweep. A lock connection returns to its pool when the lock attempt found the row taken or the unlock confirmed the release; after a failed lock query or unlock it is invalidated, so a lock never outlives its dispatch |
| `"none"` | no coordination; two sweepers CAN dispatch the same row. Logged as a warning at `configure()` so the tradeoff is visible | none |

Tuning knobs: `claim_lease_seconds` (default 60 — the lease renews every
third of it while a listener runs, so it must exceed the longest event-loop
stall, not your slowest listener; a lease that lapses lets a peer legitimately
reclaim the row; it also bounds how long a crashed process's in-flight rows
wait for recovery, see §7.2) and `claim_batch_size` (default 100 rows per sweep, under every strategy). A
renewal that raises (a database blip) is logged and retried until the lease
expires; it never fails the delivery. Renewal stops 10 leases after dispatch
began (600 s by default, the bound the brokers put on claim renewal), with an
ERROR naming the publication and listener, so the lease of a listener that never
returns lapses and another process's sweep reclaims the row, charged as an
interrupted delivery, while the first call may still be running. A listener that
is only slow is treated the same way: once a peer has reclaimed its row, the
completion write of the first call is fenced off and its result discarded, so
keep `claim_lease_seconds * 10` above the longest listener run. This process's
own sweep dispatches serially, so it waits for the listener. `outbox.configure()` and
`outbox_options` reject a `claim_lease_seconds` above 86400 (one day): no
delivery needs a longer lease, and an enormous one overflows the clock
arithmetic of every claim. Any positive value up to that is accepted.

**Replica clocks.** The outbox keeps time with each replica's own clock, where
the database broker uses the database server's (§8.4). `claim_batch()`,
`claim_publication()` and `renew_claim()` stamp `claim_until` from the claiming
process's `datetime.now(UTC)`, and the next claimant compares it with its own
clock. `last_attempt_at` is stamped by the process whose delivery failed, and
the sweeping process compares it with its own clock to apply the backoff. Keep
the clocks of replicas that share an outbox table within about a second of each
other, by running NTP or chrony on every host. With more skew, the replica
whose clock runs ahead re-dispatches early: it reads a peer's lease as expired,
and a failed row's backoff as elapsed, sooner by the skew, so with 1 s of skew
the first retry's 1 s backoff is over at once. A clock that runs behind only
delays a recovery or a retry.

Note what `FOR UPDATE SKIP LOCKED` does and does not buy on its own: under
`"none"` and `"advisory_lock"` the row locks taken by the sweep query are
released when that query's transaction ends, *before* dispatch begins, so they
do not partition work across processes. Only `claim_batch()` — which locks (or,
off Postgres, conditionally updates) and writes the claim in one transaction —
does. Either way delivery stays
at-least-once and **listeners must be idempotent**.

### 7.5 Serialization

`EventSerializer` governs **storage** of publication records; the default is
`JsonEventSerializer`. Note the deliberate asymmetry (SPEC §4.2): the **broker
wire format is fixed JSON**, spoken identically by the direct publish
path, the durable broker-route path, and the worker consumer — a pluggable
*storage* serializer does not change what goes on the wire. Because
`event_type` drives `importlib`-based class resolution on deserialize, records
that can originate outside the trusted boundary (a shared outbox table, a
broker) are untrusted input: `JsonEventSerializer` takes an
`allowed_event_types` allowlist and rejects anything else before resolving a
class. The allowlist names event types only; a nested subclass tag builds only
a class `@dataclass` decorated itself or one marked `@event`, with the
allowlist or without.

The annotations of an event class are its schema: they say what each JSON value
is read back as. `JsonEventSerializer.serialize` reads its own bytes back before
it returns them, and refuses a class defined inside a function, which no import
can find again, so an event no listener could ever receive raises `TypeError`
in the publisher, inside the transaction that would have stored it, instead of
becoming a dead letter. An event that reads back as something else (a `datetime`
under `Any` comes back as a `str`) is published, with one WARNING per field. In
one process without the outbox nothing is serialized, so neither check runs
there; a test that calls `serialize` runs both.

The writer and the reader of an event can be different versions of the
application, during a rolling deploy or after a rollback. A stored field the
event class does not declare is therefore left out with a WARNING, and a missing
one takes its default. SPEC §4.2 has the complete rules. `modulith verify`
compares the classes with a committed record of their fields and fails on a
change this cannot absorb (SPEC §8.6).

---

## 8. Cross-process delivery

**SPEC Part IX–X.** When you move to `topology = "processes"`, cross-module
events have to leave the process. The mechanism:

### 8.1 Externalization and target resolution

Mark an event `@externalized` so it is routed to the configured broker **in
addition to** any local listeners (fan-out across processes). In single-process
topology it's an inert marker.
The publishing module's own listeners run once, in the publishing process. A
module worker stamps its module package in a `publisher_module` broker header
(also on an outbox-routed send), or every package it hosts, comma-separated,
when several modules share it, less any whose listener failed during a
`publish()` outside a transaction, so that module's consumer retries it from
the copy. The header also names, by id, each listener that ran there and that
other workers may hold as well: a plugin's, which no module owns, or one from a
file outside its owner's package. A consumer skips the listeners the header
names and those its modules
own, so the broker copy reaching the publisher's own worker, or a second
replica of it, does not run them again. Listeners of other modules run from the
broker copy, as do all listeners for a message without the header (a publisher
that hosts no module, or one sent before the header existed). So a process that
hosts no module stamps nothing, and a listener registered both in its own bus
and in a worker runs in each; listeners must be idempotent under at-least-once
delivery anyway.
<<<<<<< HEAD
In process topology an event with no local listener is routed too, without `@externalized`, because its listeners live in other workers.
An unmarked event that its publisher also listens to stays in the publisher's worker, and `modulith run` warns before it starts any worker, naming the event and the modules that miss it. It finds the publishers in the manifests and by reading each module's `publish(...)` calls, as `modulith docs` does, so it can miss one.
A worker that several modules share (`own_process`, §10) cannot tell which of its modules published an event, so a local listener may belong to another module, and the publisher's peers in other workers would miss the event. `modulith run` therefore reads, in the subprocess that inspects the application before any worker starts, which modules consume each event type, and hands every worker the types a module outside that shared worker consumes (`MODULITH_REMOTE_EVENT_TYPES`). The shared worker routes those, local listener or not; any other event with a local listener stays in memory, as in a single process, so the broker plays no part in its publish. A listener registered outside any module import counts for no module, since it runs wherever its event is published; one in a file outside its owner's package, such as `app/shared.py`, counts for every module, since its owner can differ between workers. The worker also routes an event whose own listener failed during a `publish()` outside a transaction, for that module's consumer to retry, and, started without the list (by hand, or from a manifest you wrote), it routes every event it publishes. An event that cannot be JSON-serialized fails the publish with the serializer's `TypeError`, which names the event type and field, when a module in another process consumes it, when it is `@externalized`, or when it has no local listener; that publish, like one whose payload exceeds the configured `max_payload_bytes`, fails before any local listener runs, in a transaction or not, so a retried publish repeats no listener's side effects. The event is encoded once, before its listeners run, so every copy the worker sends, the retry of a failed listener included, is the event as published. That retry copy is checked only once a listener has failed: its target, its size and any other error encoding it raised (an unset `field(init=False)`, nesting past the recursion limit, a `BaseException` such as `CancelledError` that code run while encoding raises) then fail the publish after the listeners, never one whose listeners all succeed; only a `KeyboardInterrupt` or `SystemExit` raised while encoding it stops the publish at once, before any listener runs. One the worker routes only because it was started without the list, or to retry a failed listener, stays with the worker's own listeners instead, with a WARNING once per event type, as it would in a worker hosting only its publisher. The JSON serializer refuses a value no consumer of this release could decode, including a few 0.13.2 sent and delivered (MIGRATION_GUIDE.md lists them, to find before upgrading), so such an event fails its publish after the upgrade rather than reaching consumers that would dead-letter it. The list is built once, when `modulith run` starts, so a worker hosting one module that restarts with code listening to an event the list lacks logs an ERROR naming it: the shared worker may keep that event in memory until `modulith run` restarts.
||||||| 4145127
In process topology an event with no local listener is routed too, without `@externalized`, because its listeners live in other workers.
A worker that several modules share (`own_process`, §10) cannot tell which of its modules published an event, so a local listener may belong to another module, and the publisher's peers in other workers would miss the event. `modulith run` therefore reads, in the subprocess that inspects the application before any worker starts, which modules consume each event type, and hands every worker the types a module outside that shared worker consumes (`MODULITH_REMOTE_EVENT_TYPES`). The shared worker routes those, local listener or not; any other event with a local listener stays in memory, as in a single process, so the broker plays no part in its publish. A listener registered outside any module import counts for no module, since it runs wherever its event is published; one in a file outside its owner's package, such as `app/shared.py`, counts for every module, since its owner can differ between workers. The worker also routes an event whose own listener failed during a `publish()` outside a transaction, for that module's consumer to retry, and, started without the list (by hand, or from a manifest you wrote), it routes every event it publishes. An event it routes despite a local listener that cannot be JSON-serialized stays with the worker's own listeners, with a WARNING once per event type, as it would in a worker hosting only its publisher; an `@externalized` event, or one with no local listener, still fails the publish. The list is built once, when `modulith run` starts, so a worker hosting one module that restarts with code listening to an event the list lacks logs an ERROR naming it: the shared worker may keep that event in memory until `modulith run` restarts.
=======

In process topology an event needs no `@externalized` to reach the other
workers. One with no local listener always goes to the broker. One with a local
listener goes there too, so that a module elsewhere that listens to it as well
receives it, unless the worker knows that nothing outside it does:

- `modulith run` reads, in the subprocess that inspects the application before
  any worker starts, which modules consume each event type, and hands every
  worker the answer (`MODULITH_EVENT_CONSUMERS`). An event consumed only by
  modules the worker hosts stays in memory, as in a single process, so the
  broker plays no part in its publish. A listener registered outside any module
  import counts for no module, since it runs wherever its event is published;
  one in a file outside its owner's package, such as `app/shared.py`, counts for
  every module, since its owner can differ between workers.
- That list covers the modules `modulith run` can see. A service extracted from
  the application, or one written apart from it, shows only in the broker, so
  before it serves and every 5 seconds after that, the worker asks the broker
  who subscribes to the events it keeps in memory. Once a consumer group does
  that is not the one of a module here listening to the event, the worker sends
  that event too, and logs it at INFO. A service with the name of a module that
  listens to other events counts, and so does a subscription that a module left
  behind when it stopped listening, until you remove it. The built-in brokers
  answer through `subscriber_groups(targets)`. With one that refuses the first
  look (a WARNING), the worker sends every event.
- A broker from a plugin may have no `subscriber_groups`. Its consumer may then
  not skip the copy either, and each event would run the publisher's listeners
  twice. So a worker that hosts one module keeps every event it listens to
  itself in memory, unless it is `@externalized`, and names those events in a
  WARNING. [COOKBOOK §11](COOKBOOK.md#11-extend-modupy-with-a-plugin) has the two
  things such a plugin needs.
- A worker started any other way, by hand, from a Kubernetes manifest or in an
  extracted service, has no such list and sends every event it publishes. Its
  own consumer skips the copy, so an event nobody else listens to costs one
  message on the broker, and its publish fails when the broker is down, after
  the listeners in the worker have run. When you do know what is consumed
  elsewhere, set `MODULITH_REMOTE_EVENT_TYPES` on that worker to those event
  types, fully qualified and comma-separated, or to an empty string when there
  are none: every other event it listens to then stays in memory until the
  broker names a subscriber to it, as above.

The list is built once, when `modulith run` starts, so a worker that restarts
with code listening to an event it did not listen to then logs an ERROR naming
it: another worker may keep that event in memory until `modulith run` restarts.
A worker that several modules share (`own_process`, §10) also routes an event
whose own listener failed during a `publish()` outside a transaction, for that
module's consumer to retry. An event routed despite a local listener that
cannot be JSON-serialized stays with the worker's own listeners, with a WARNING
once per event type; an `@externalized` event, or one with no local listener,
still fails the publish.

>>>>>>> 26ac8f8
The runtime resolves an event's broker target in
priority order:

1. the `modulith_resolve_event_target` hook (dynamic / tenant-aware routing),
2. the `@externalized(target="scheme:destination")` static override,
3. the default scheme `{broker}:{fully-qualified-event-name}`.

In process topology the whole decision runs on every publish, and a bound session defers the send until commit:

```mermaid
flowchart TD
    P["publish(event)"] --> H{"hook or explicit<br>target found?"}
    H -->|no| X{"bare externalized, no local<br>listener, or consumers<br>elsewhere not ruled out?"}
    X -->|no| N["no broker send"]
    X -->|yes| D["default target<br>{broker}:<br>{module}.{qualname}"]
    H -->|yes| G["broker target"]
    D --> G
    G --> B{"outbox store set<br>and session bound?"}
    B -->|yes| O["outbox row,<br>sent after commit"]
    B -->|no| I["sent now, a failure<br>reaches the caller"]
```

`@externalized` strips whitespace around the target's scheme and destination
and raises `ConfigurationError` at decoration time when either is empty.

### 8.2 The broker registry

**`modulith/brokers.py`.** `BrokerRegistry` routes outbound events by URI
scheme (mirroring `urllib`/SQLAlchemy dialects). `register(scheme, broker)`
raises `DuplicateBrokerError` on a collision (silent overwrites would mask
plugin conflicts); `publish(target, ...)` splits the target on the **first**
colon (destinations may contain more, e.g. AMQP `exchange:routing.key`),
strips whitespace around both parts exactly as consumers do when they
subscribe (so a hook-resolved or already-persisted padded target reaches the
same stream), and raises `UnknownBrokerError` for an unregistered scheme; `close_all()` closes
every broker on shutdown even if some raise (including `CancelledError`) —
partial cleanup beats aborting on the first failure.

### 8.3 The Redis Streams broker and consumer

**SPEC §10.2; `modulith/adapters/redis_broker.py`, `modulith/_consumer.py`.**
An explicit networked broker. Producing side: `XADD` to the target stream
with a bounded `MAXLEN`. Consuming side (`BrokerConsumer`, one per worker):
creates the consumer group (`XGROUP CREATE`, idempotent), reads new messages
with one `XREADGROUP` over all its streams, which returns as soon as any of them
has an entry (when that read fails, say because one key is no longer a stream,
the round reads each stream on its own, so only the broken one stops),
`XACK`s on success, and reclaims messages a crashed consumer
left pending via `XAUTOCLAIM` past an idle threshold — the at-least-once
<<<<<<< HEAD
recovery path. A reclaim lists the idle entries with `XPENDING ... IDLE` and
claims them one at a time, each just before its dispatch, with one Lua script
that checks that entry's idle time and runs `XAUTOCLAIM ... COUNT 1` from its
id. An entry is claimed only once it has been idle for `reclaim_min_idle_ms`
plus the failure backoff for its delivery count (`retry_backoff_base_seconds`
× 2^(n-1), capped by `retry_backoff_cap_seconds`, as on the polling brokers).
A claim raises only the claimed entry's count. `XREADGROUP` counts a delivery
for every entry it returns, but the consumer reads all its streams at once and
runs one listener at a time, so the read sets the count of every entry back to 0 (`XCLAIM ...
RETRYCOUNT 0 JUSTID`, in a Lua script that skips an entry a peer has claimed),
and `renew_claim`, just before the entry runs, raises a 0 to 1. So when an
entry kills the worker, the entries read with it are reclaimed as their first
delivery, uncharged and unlogged, and each crash charges only the entry that
caused it. Each charged claim logs a WARNING and a dead letter by reclaim
an ERROR, worded like the polling brokers' `log_charged_reclaim`. As there,
this holds per consumer: another module's consumer in the same worker is
still charged by its crashes. Messages lacking an `event_type` header, or that exhaust
handling, go to a bounded dead-letter stream. Exhaustion is counted on Redis's
own delivery count for the entry (`XPENDING`'s times-delivered: 1 once the
consumer starts the entry, raised by each `XAUTOCLAIM`). The consumer checks it before it
dispatches a reclaimed entry and dead-letters one that has already had
`max_delivery_attempts` deliveries (a count above the cap, since it includes
the reclaim in hand) without running its listener, since a listener that
kills the worker never reports a failure. A listener that raises is still
judged by the failure path after its `max_delivery_attempts`-th run. The ownership renewal before each
later entry of a read batch (`XCLAIM ... JUSTID`) leaves the count alone, so
waiting behind slower siblings spends none of the budget. Three details carry the
at-least-once guarantee here. A message is never `XACK`ed without a successful
dispatch. `XAUTOCLAIM`'s third reply element lists pending ids a `MAXLEN` trim
removed from under the PEL — those *are* permanently lost, so the consumer logs
them at ERROR rather than discarding the element silently (this is the failure
mode an undersized `max_stream_len` produces). And a `NOGROUP` error — a Redis
that restarted without its snapshot — re-issues `ensure_group` instead of
stalling consumption forever, since the group is otherwise created exactly once
at `start()`.
||||||| 4145127
recovery path. A reclaim lists the idle entries with `XPENDING ... IDLE` and
claims them one at a time, each just before its dispatch, with one Lua script
that checks that entry's idle time and runs `XAUTOCLAIM ... COUNT 1` from its
id. An entry is claimed only once it has been idle for `reclaim_min_idle_ms`
plus the failure backoff for its delivery count (`retry_backoff_base_seconds`
× 2^(n-1), capped by `retry_backoff_cap_seconds`, as on the polling brokers).
A claim raises only the claimed entry's count. `XREADGROUP` counts a delivery
for every entry it returns, but the consumer reads all its streams at once and
runs one listener at a time, so `read` sets the count of every entry back to 0 (`XCLAIM ...
RETRYCOUNT 0 JUSTID`, in a Lua script that skips an entry a peer has claimed),
and `renew_claim`, just before the entry runs, raises a 0 to 1. So when an
entry kills the worker, the entries read with it are reclaimed as their first
delivery, uncharged and unlogged, and each crash charges only the entry that
caused it. Each charged claim logs a WARNING and a dead letter by reclaim
an ERROR, worded like the polling brokers' `log_charged_reclaim`. As there,
this holds per consumer: another module's consumer in the same worker is
still charged by its crashes. Messages lacking an `event_type` header, or that exhaust
handling, go to a bounded dead-letter stream. Exhaustion is counted on Redis's
own delivery count for the entry (`XPENDING`'s times-delivered: 1 once the
consumer starts the entry, raised by each `XAUTOCLAIM`). The consumer checks it before it
dispatches a reclaimed entry and dead-letters one that has already had
`max_delivery_attempts` deliveries (a count above the cap, since it includes
the reclaim in hand) without running its listener, since a listener that
kills the worker never reports a failure. A listener that raises is still
judged by the failure path after its `max_delivery_attempts`-th run. The ownership renewal before each
later entry of a read batch (`XCLAIM ... JUSTID`) leaves the count alone, so
waiting behind slower siblings spends none of the budget. Three details carry the
at-least-once guarantee here. A message is never `XACK`ed without a successful
dispatch. `XAUTOCLAIM`'s third reply element lists pending ids a `MAXLEN` trim
removed from under the PEL — those *are* permanently lost, so the consumer logs
them at ERROR rather than discarding the element silently (this is the failure
mode an undersized `max_stream_len` produces). And a `NOGROUP` error — a Redis
that restarted without its snapshot — re-issues `ensure_group` instead of
stalling consumption forever, since the group is otherwise created exactly once
at `start()`.
=======
recovery path. Every stream has its own poll loop and blocking read. The loops
hand their entries to the polling brokers' dispatch
(`adapters/_delivery_dispatch.py`, through `adapters/_stream_dispatch.py`), so
Redis shares their rules: up to `dispatch_concurrency` listeners at once, claims
renewed while a listener runs (`XCLAIM ... JUSTID` every third of
`reclaim_min_idle_ms`) for at most ten times that window, `degraded` health once
one is stuck, and an entry whose consumer died running alone. A stop gives
running listeners 1 s, then hands what is pending back uncharged and due at
once; a crash hands nothing back.

A reclaim lists the idle entries with `XPENDING ... IDLE` and claims them one at
a time, each just before its dispatch, with one Lua script that checks that
entry's idle time and runs `XAUTOCLAIM ... COUNT 1` from its id. An entry is
claimed only once it has been idle for `reclaim_min_idle_ms` plus the failure
backoff for its delivery count (`retry_backoff_base_seconds` × 2^(n-1), capped
by `retry_backoff_cap_seconds`, as on the polling brokers). A claim raises only
the claimed entry's count. `XREADGROUP` counts a delivery for every entry it
returns, but an entry can wait for a dispatch slot, so `read` sets the count of
every entry back to 0 (`XCLAIM ... RETRYCOUNT 0 JUSTID`, in a Lua script that
skips an entry a peer has claimed), and `renew_claim`, just before the entry
runs, raises a 0 to 1. So when an entry kills the worker, the entries that never
started are reclaimed as their first delivery, uncharged and unlogged. The ones
that ran beside it are charged once, and then run alone, so each later crash
charges only the entry that caused it. A listener that raised is not a crash:
the consumer hands its entry over to a consumer named `modulith:released`, which
no worker reads as, so an idle entry with any other owner is one whose consumer
died. Each charged claim of such an entry logs a WARNING and a dead letter by
reclaim an ERROR, worded like the polling brokers' `log_charged_reclaim`. As
there, this holds per consumer: another module's consumer in the same worker is
still charged by its crashes. Messages lacking an `event_type` header, or that
exhaust handling, go to a bounded dead-letter stream. Exhaustion is counted on
Redis's own delivery count for the entry (`XPENDING`'s times-delivered: 1 once
the consumer starts the entry, raised by each `XAUTOCLAIM`). The consumer checks
it before it dispatches a reclaimed entry and dead-letters one that has already
had `max_delivery_attempts` deliveries (a count above the cap, since it includes
the reclaim in hand) without running its listener, since a listener that kills
the worker never reports a failure. A listener that raises is still judged by
the failure path after its `max_delivery_attempts`-th run. The claim renewals
leave the count alone, so waiting behind slower siblings spends none of the
budget. Four details carry the at-least-once guarantee here. A message is never
`XACK`ed without a successful dispatch. `XAUTOCLAIM`'s third reply element lists
pending ids a `MAXLEN` trim removed from under the PEL — those *are* permanently
lost, so the consumer logs them at ERROR rather than discarding the element
silently (this is the failure mode an undersized `max_stream_len` produces).
Entries trimmed before the group read them never enter the PEL, so before each
read the broker compares how many entries left the stream with how many the
group has read (`XINFO`, Redis 7 only) and logs the difference at ERROR. And a
`NOGROUP` error — a Redis that restarted without its snapshot — re-issues
`ensure_group` instead of stalling consumption forever, since the group is
otherwise created exactly once at `start()`.
>>>>>>> 26ac8f8

### 8.4 The database broker and consumer

**`modulith/adapters/db_broker.py`, migration `0002_broker_message`.** A
Redis-free cross-process transport that uses a relational database as the
message queue — one `database` scheme whose dialect (Postgres / MySQL / SQLite)
is inferred from the SQLAlchemy URL, mirroring how the "postgres" outbox adapter
is itself dialect-aware. Distributed via `modupy[database]` (async SQLAlchemy +
`asyncpg`/`aiomysql`/`aiosqlite`); SQLAlchemy is lazy-imported so an app that
never selects it pays nothing. SQLite doubles as a zero-infrastructure bootstrap
broker — an embedded file (or `:memory:`) that needs no server at all.

One publish of an event that `payments` and `inventory` both consume, with `payments` running two workers:

```mermaid
flowchart LR
    P["DatabaseBroker.publish()"] -->|"one row per<br>subscribed group"| A["row for<br>modulith-payments"]
    P --> B["row for<br>modulith-inventory"]
    subgraph G1 ["group modulith-payments"]
        W1["worker 1"]
        W2["worker 2"]
    end
    subgraph G2 ["group modulith-inventory"]
        W3["worker 1"]
    end
    A -->|"SKIP LOCKED,<br>one worker claims it"| G1
    B --> G2
```

*Fan-out on write.* Each `DatabaseConsumer` self-registers its `(target, group)`
subscriptions in a
persistent `broker_subscription` table at `start()` (an idempotent,
concurrency-safe dialect-native upsert). `DatabaseBroker.publish()` looks up
every group subscribed to the target and inserts one `broker_message` row per
group in a single transaction. With no group it fails by default, waits when
configured, or stores a retained source for replay; it never silently reports
success after writing zero delivery rows.

*Competing consumers.* `DatabaseConsumer` polls, claiming a batch of due rows
with `FOR UPDATE SKIP LOCKED` (Postgres / MySQL 8.0.1+ / MariaDB 10.6+) so
concurrent workers of a replicated module partition the backlog instead of
blocking or double-claiming. An older MySQL or MariaDB server is rejected with a
`ConfigurationError` when a consumer subscribes. It gets no unlocked claim,
<<<<<<< HEAD
because without the clause two consumers would claim the same rows.
||||||| 4145127
because InnoDB's REPEATABLE READ would let two consumers claim the same rows.
=======
because two consumers' plain reads would return, and claim, the same rows.
>>>>>>> 26ac8f8
It deserializes each row by its `event_type` header, dispatches to the local
listeners, then removes the row (`completion_mode="delete"`, the default) or
marks it `done` (`"mark"`, leaving it for the prune job). Poison rows (missing
`event_type` / undeserializable payload) are dead-lettered immediately, but a
row of an event type the module has no listener for, which a target shared by
several event types carries, is completed unread and logged at DEBUG;
dispatch failures increment `attempts` with capped backoff
(`retry_backoff_base_seconds` × 2^(n-1), default 0.05 s, capped by
`retry_backoff_cap_seconds`, default 5 s) and dead-letter after
`max_delivery_attempts` (default 5). Idle polling backoff never narrows below
the configured `poll_interval_ms`: it grows exponentially while the queue is
empty but is capped at `max(poll_interval, 0.5s)`.

*Isolation, deadlocks and lost connections.* An engine the broker builds from a
URL runs in READ COMMITTED on Postgres and MySQL. Under InnoDB's default
REPEATABLE READ, a claim or an ack also locks the index gaps that publishes
insert into, so ordinary concurrent traffic deadlocks. READ COMMITTED does not
end every deadlock: a prune, a dead-letter replay or a group drop locks many
rows, in another order than the claims do. Every broker transaction that the
server rolls back for a deadlock or a serialization failure is therefore run
again (`DatabaseBroker._retry_rolled_back`, up to 8 attempts), as is one whose
connection was lost before its last statement finished, which is what a pooled
connection the server closed while it was idle looks like. A connection lost
during COMMIT is not retried, because the commit may have happened: a direct
`publish()` raises, and an outbox row is sent again under the same id. A MySQL
server with `binlog_format=STATEMENT` refuses writes under READ COMMITTED, so
there the broker stays on REPEATABLE READ, logs one WARNING and relies on the
retry.

*A server that does not answer.* Neither driver limits how long it waits, so the
broker does: a publish or a completion write fails with `TimeoutError` after 60 s
(`reclaim_stale_seconds` when that is longer), a claim after ten times that, and
a prune after 6 h, since the last two may have large tables to scan. The
consumer's health does not wait for the claim's limit: it reports `degraded` once
a claim has gone unanswered for 30 s.

*Crash recovery.* A worker that crashes between claim and ack leaves its row
`claimed`; the next claim reclaims it once `claimed_at` is older than
`reclaim_stale_seconds` (default 60) — the DB analogue of the Redis `XAUTOCLAIM`
recovery, and what keeps delivery at-least-once across a crash. That same
claim-time reclaim enforces `max_delivery_attempts` too — a row reclaimed past
the cap is dead-lettered directly instead of redelivered forever, since a
crashed/wedged consumer never reaches `fail()` to run the cap itself.

The reclaim charges an attempt only to a row whose dispatch had started: the
consumer marks `dispatch_started` in the owner-guarded renewal it already makes
just before handing a row to its listener. Rows claimed in the same batch but
still queued behind the concurrency gate when the consumer died are reclaimed
without losing an attempt. A consumer that stops gracefully hands such rows back
itself (`release_claims`, owner-guarded and limited to rows whose dispatch never
started), so a peer claims them on its next poll instead of after
`reclaim_stale_seconds`. A stop that cancels a running listener also hands that
row back uncharged (`release_interrupted_claims`, database and SHM brokers) when
the listener ran for less than `reclaim_stale_seconds * 10`; past that the row
stays claimed and the reclaim charges it. A stop that lands during the renewal
marking a row's dispatch started, or during the ack or dead-letter of a row no
listener runs for (an event type the module has no listener for, or a poison
row), hands it back the same way, since no listener ran. So does a stop that
lands during the ack of a row whose listener returned; a consumer then delivers
that row again.

A charged reclaim does not hand the row out at once. Like `fail()`, it puts the
row back to `pending` for the failure backoff, with the `last_error`
`RECLAIMED_MID_DISPATCH` (`modulith/adapters/_consumer_protocol.py`), and logs a
WARNING; the charge that reaches the cap dead-letters the row and logs an
ERROR. The consumer runs a row claimed with that `last_error` alone: its
dispatch gate (`_DispatchGate` in `modulith/adapters/_delivery_dispatch.py`)
starts it only when no other listener of the consumer is live and starts
nothing while it is. Rows dispatching beside a row that kills the process are
charged with it once, and from then on each crash charges only the row that
caused it, so a crash loop dead-letters the killer alone. A listener counts as
live for `reclaim_stale_seconds * 10` after it starts; a hung one past that no
longer holds a suspect row back. The gate is per consumer: rows of another
module's consumer in the same process can still be charged by its crashes, and
`own_process` isolates them.

*Completions are owner-guarded.* `ack` / `fail` / `dead_letter` are each a
compare-and-swap on `status='claimed' AND claimed_by=<this consumer>`: a late
write from a healthy-but-slow consumer whose row a peer has already reclaimed
(and possibly dead-lettered) is a no-op, never resurrecting a terminal row or
clobbering the row the peer now owns. `fail` also reads the attempt count from
the row inside the same transaction rather than trusting a caller snapshot.

*A listener that never returns.* The consumer claims again whenever a row it
claimed now would start at once: no claimed row is waiting and a dispatch slot
is free. At most `dispatch_concurrency` listeners run, so one listener call
that never returns (an HTTP call with no timeout, say) holds one slot and the
consumer keeps delivering with the rest. The consumer renews each claim every
`reclaim_stale_seconds / 3` until `reclaim_stale_seconds * 10` after that row's
listener started; a row still waiting for a slot is renewed while the consumer
keeps starting rows. Past the deadline the claim lapses, so a peer's claim
reclaims the stuck row, charges it and, after the failure backoff, delivers it
again while the first call may still be running; the first call's completion is
then fenced off and its result discarded. The consumer's own claims skip the rows
its listeners still run, whether their claim lapsed or a peer's charge put them
back to `pending` (`exclude_ids` on `claim_batch`), so it never runs a listener
twice beside itself, and without a peer the row waits for its listener or a
restart.
The consumer's health reports `degraded`, naming the stuck event type, target
and row, and it logs one ERROR line per stuck row. While the worker runs, modupy cancels a listener only when it declares a
budget with `@listener(timeout=...)`: past it an async listener gets
`CancelledError`, the delivery fails with `ListenerTimeoutError` like any
listener error, its slot frees, and the broker redelivers the row. Only an
async listener takes a budget, since a plain `def` one runs on a thread nothing
can interrupt, and the cancellation is cooperative: blocking work the listener
handed to a thread runs on there, so only a process restart frees it. Without a
timeout modupy never cancels the listener, because it cannot know whether its
side effects are safe to interrupt. A worker stop does
cancel the delivery: `stop()` waits `PollingConsumer._stop_drain_grace_s` (1 s,
in `modulith/adapters/_polling_consumer.py`) for the running batch to finish,
then cancels it. An async listener gets `CancelledError`; a sync listener's
thread cannot be interrupted and keeps running. A stuck row past the deadline
stays claimed either way. Only a restart frees the slot: an orchestrator that
restarts a worker on degraded health (see DEPLOYMENT "Health Checks and
Monitoring") does, and the restarted consumer reclaims the stuck rows. The SHM consumer (§8.5) shares
this dispatch code and behaves the same way.

*Cross-host clock skew.* Every timing-sensitive value — a message's claim
visibility (`available_at`), the reclaim cutoff (`claimed_at`), the retry
backoff, and the prune age — is both stamped and compared against the **database
server clock** (`now()` on Postgres, `UTC_TIMESTAMP(6)` on MySQL), so producers
and competing consumers on different hosts can't skew each other's reclaim or
visibility windows. SQLite is on the database clock too — every timestamp is a
`SELECT strftime('%Y-%m-%d %H:%M:%f','now')` round-trip, using `strftime`
rather than `CURRENT_TIMESTAMP` to keep millisecond instead of second
resolution. That keeps one authoritative clock on every dialect (retained-
message TTL and reclaim windows do not depend on the application clock), at the
cost of a query per timestamp.

*Retention.* Terminal rows (`done`/`dead`) accumulate, so the consumer runs a
background prune. By default it deletes terminal rows, `done` and
dead-lettered, 3 days after they became terminal: `retention_age_seconds`
defaults to 259200 and is measured from the row's last claim or renewal
(`claimed_at`, or `available_at` where the write that ended the row cleared
it), so a dead letter is kept that long however old its event was.
`prune_interval_seconds` (default 300) sets
how often it runs, and `prune_interval_seconds = 0` disables pruning. Raise
`retention_age_seconds` to keep terminal rows longer. `retention_count`
(the last N per `(target, consumer_group)`) adds a count cap on top of the age
cutoff, which stays in force when only the count is set. Pending/claimed rows
are never touched, so prune can't drop undelivered work. A permanently-defunct
consumer group's pending rows are, by that same rule, never pruned — remove the
group with `modulith broker drop-group` when retiring a module.

*Stale targets.* Subscriptions are never removed automatically, so a group
keeps a target its module no longer consumes (a listener moved to another
module, or an upgrade narrowed the worker's event types) and keeps receiving
rows for it. A consumer claims only the targets it currently consumes, so
those rows stay pending instead of being dead-lettered, and a rollback finds
them. At start the consumer logs one WARNING per such target with its
backlog; `modulith broker drop-group <group> --target <t>` removes it. The
SHM broker behaves the same way for queued deliveries.

*Schema & config.* The tables are auto-created on first use, tolerant of the
cross-process race where two workers `CREATE` the same fresh schema at once (the
loser's "already exists" is swallowed). `completion_mode` is validated at
construction (anything but `delete`/`mark` raises `ConfigurationError`), and the
numeric `broker_options` (pool sizing, cadence, retention, reclaim/attempts) are
coerced with a `ConfigurationError` on a non-numeric value rather than an opaque
traceback. Policy knobs: `no_subscriber_policy` (`error`/`wait`/`store`, default
`error`) and `orphan_replay_policy` (`ttl_all_groups`/`first_groups`/
`expected_groups`) control publish-before-subscribe behavior; see COOKBOOK.

*SQLite specifics.* SQLite has no row locking and rejects `SKIP LOCKED`, so a
claim opens with `BEGIN IMMEDIATE`, taking the database write lock before it
reads. Two consumers of one group on one file never claim the same row, but
their claims run one after another instead of partitioning the backlog in
parallel as on Postgres/MySQL. Every connection uses WAL journaling and
`busy_timeout`, plus a bounded application-level retry on a transient
"database is locked". The writes of one process take turns: each waits up to
30 s for the ones before it, so a burst of publishes is slowed down rather than
refused, and only a longer queue fails, with a `TimeoutError` that says so.
Postgres `LISTEN`/`NOTIFY` (a low-latency alternative to polling) is a
planned opt-in; today the transport polls on every dialect.

### 8.5 The durable local SHM broker

**`modulith/adapters/shm_broker.py` and `_shm_*.py`.** This stdlib-only broker
is the process-topology default when no broker URL/DSN is configured. Despite
the scheme name, SQLite is authoritative: each successful publish commits the
publication and current delivery rows before a best-effort mmap sequence hint
is written. The mmap ring contains no payload, subscription, claim, retry, or
completion state. Torn, missing, stale, wrapped, or incompatible hints only
delay consumers until their periodic SQLite safety poll. The hint file is
preallocated where the platform and filesystem allow it, so a full disk
disables the ring at attach instead of raising `SIGBUS` on a later write;
copy-on-write filesystems (btrfs, ZFS) can still raise it on a full disk.

Subscriptions are persisted. Every publication is retained for
`orphan_retention_seconds` (default one hour), so
groups that register after publication receive one replay before expiry, while
the store has room below its publish budget, instead of losing the startup race. The store ignores a repeat of a publication id it still
holds, so an outbox re-dispatch inside that window creates no second delivery;
a later one delivers again to every group, so listeners must be idempotent past
it. Claims use owner and generation fencing. Delivery
is at-least-once: a process crash after listener completion but before the
fenced ack commits can cause the listener to run again. A stale-claim reclaim
enforces `max_delivery_attempts` too — a row reclaimed past the cap is
dead-lettered directly instead of redelivered forever, since a crashed
consumer never reaches `fail()` to run the cap itself. As with the database
broker, only a row whose dispatch had started is charged; rows claimed
alongside it that never reached a listener are reclaimed with their attempts
intact.

The broker is local-host only. Its canonical `state_dir`, `sqlite_path`, and
`hint_path` resolve to absolute, package-namespaced paths under a private
per-user state directory (`0700` directories and `0600` files on POSIX).
The default directory name digests the package's resolved install path, so a
redeploy to another path opens a new, empty store; production deploys set
`state_dir` (see DEPLOYMENT.md). Explicit SHM rejects DSNs and SQLAlchemy/network URLs. SQLite uses WAL with
`synchronous=NORMAL` by default, which survives application/process restart on
the same disk; set `sqlite_synchronous="FULL"` for the last commits to survive
OS failure or power loss (on macOS it also turns on SQLite's `fullfsync` and
`checkpoint_fullfsync`, which flush through the drive cache and slow each commit).

Resource limits are enforced before and inside the authoritative store.
`max_payload_bytes` defaults to 16 MiB (maximum 1,000,000,000 bytes, the largest
blob SQLite stores) and `max_store_bytes` to 1 GiB (maximum 1 TiB); both accept
`MODULITH_BROKER_*` environment overrides.

`max_payload_bytes` rejects oversized payloads at publish, before anything is
saved: the broker before opening a publish transaction, and the transactional
outbox (`outbox.persist` and the broker-route row) with `ConfigurationError`
raised inside the business transaction, so that transaction fails instead of
committing a row dispatch could never deserialize. A payload exactly at the cap
is accepted. A custom storage serializer passed to `outbox.configure` is not
checked; it owns its own limits.
`JsonEventSerializer.deserialize` re-checks the same cap on every consume,
since it is the sole chokepoint where broker/outbox bytes become a Python
object; an oversized row is dead-lettered instead of parsed. The consumer
resolves its cap lazily on first deserialize, from the same env/`broker_options`
precedence the broker uses. `load_configuration` checks the value for every
broker at start-up (a blank value counts as unset), so a bad cap fails there
instead of on the first consume.

`max_store_bytes` sets SQLite `max_page_count` on the SQLite file
(`.modulith-shm-broker.db` by default; the `-wal` file is separate and
unbounded). Publishes stop earlier: one that would leave
`page_count - freelist_count` above the configured page count minus a consumer
reserve rolls back with a store-full `ShmStoreFullError` (a
`ConfigurationError` subclass, in `modulith/adapters/_shm_types.py`), applying
backpressure without corrupting existing rows. The outbox treats it as
backpressure too: a broker-route row it hits stays pending without spending an
attempt, its claim is handed back, and its `last_attempt_at` moves it behind newer rows
in the sweep order, and a rate-limited WARNING reports it. The reserve is 32 pages
(128 KiB at 4 KiB pages), or one eighth of the pages for stores under 256
pages.

A full store still lets consumers finish. Consumer writes (claims, renewals,
claim releases, acks, fails, dead-letters, dead-letter retries, prunes,
heartbeat touches, group drops) only change rows the store already holds,
but claims, error text, mark-mode completions and prune tombstones still grow
them, and no fixed reserve covers a whole backlog. So a consumer write, or a
subscribe too big for even its subscription row, that hits `max_page_count` is
retried with the limit lifted; if SQLite does not raise the limit, the write
fails with the store-full error and a note naming the SQLite version.
Consumers always finish the backlog they can see, a group's subscribe never
fails on the store limit, and the file can grow past `max_store_bytes` by that
growth while publishes stay refused. The same retry drains a store opened above
its limit, such as one whose `max_store_bytes` was lowered.

A subscribe replay is bounded by the publish budget instead: it replays the
retained publications the group holds no delivery or completion record for,
oldest first, and stops 8 pages below the budget, so a small publish that fit
before the replay still fits right after it. A replay cut short logs one
WARNING naming the group, the target and the replayed and skipped counts; the
target then counts as subscribed, so the skipped publications reach that group
only through another replay. Draining can still take the store past the budget,
as any consumer write can, and publishes are then refused until prune frees
pages or `max_store_bytes` is raised. The page accounting, including the
mark-mode headroom, the recovery steps and the disk to budget for the `-wal`
file, is in
[DEPLOYMENT.md, "Sizing the Default SHM Store"](DEPLOYMENT.md#sizing-the-default-shm-store).

---

## 9. Boundary verification

**SPEC Part VIII.** Boundary enforcement is deliberately split across two
surfaces by cost (`modulith/manifest.py` module docstring):

- **Bootstrap manifest verification** (`verify_manifest`, every startup when
  `verify_manifests` is on — cheap, in-process, no AST): every declared
  function in `listeners` actually registered (catches one that lost its
  `@listener`, which drops events silently), and every
  declared `publishes` name is defined in the package namespace (catches dead
  code and renamed events). A failure aborts boot with a `file:line`.
- **The AST boundary verifier** (`modulith/builtin/verifier.py`, run via
  `modulith verify` in CI / pre-commit, and at bootstrap when
  `strict_boundaries = true`): the rules that need static analysis — no
  cross-module use of internals, no dependency cycles, cross-module imports
  match `declared_dependencies`, the contracts module is a sink, best-effort
  data-ownership (`owns_tables`), a warning when a module imports an
  `own_process` module, a file with listeners that nothing imports, and event
  classes that no longer match the committed record of their fields. One scan
  feeds them all (`modulith/builtin/_source.py`):
  `scan_module()` picks a module's files, parses each once and records its
  imports, uses of a module object, tables and ignore comments, and a file it
  cannot read is a finding. `shared_scan()` makes several checks share the
  result; `parsed_sources()` yields the trees for a check that needs more.
  It supports a **ratcheting baseline**: grandfather existing violations by what
  they couple, so you can adopt modupy on a messy codebase and enforce "no new
  violations" while paying down the old ones. `strict_boundaries` is off by
  default, because the scan parses every source file under every module. With it
  on, bootstrap runs the same checks after manifest verification and raises
  `ConfigurationError` on any violation, warnings included, so a violating app
  cannot start; findings that 0.13.2 did not make are logged instead, so that an
  upgrade does not stop an app. The baseline does not apply to this check, and
  single-process `modulith dev` only warns.

`consumes` is descriptive only (drives docs/audit) — no single process knows
every publisher, so it isn't cross-validated at bootstrap.

The `modulith audit` and `modulith doctor` commands read the same model:
`audit` analyzes an existing codebase for migration readiness; `doctor` runs
operational + architectural health checks: whether `modulith run` could start with
the resolved configuration (through the supervisor's and the consumers' own code),
whether the broker and the outbox database answer, outbox and boundary health, and
split-readiness with 80%/95% thresholds.

---

## 10. Process-per-module topology

![modulith run starts a main process holding the proxy on port 8000 and the supervisor, plus one worker process per module, connected by the built-in SHM broker](images/processes.svg)

**SPEC Part IX.** The three moving parts:

- **The worker** (`modulith/_worker.py`): `create_app()` builds a FastAPI app
  exposing exactly **one** module's HTTP surface (and importing the contracts
  module if present), or, when `MODULITH_MODULE` lists several modules, each of
  theirs under its own prefix. Such a shared worker hosts all of them
  (`Runtime.host_module`), dispatches between them in memory, and runs one
  consumer per module in that module's own group, each seeing only its module's
  listeners (`Runtime.module_bus`).
- **The supervisor** (`modulith/supervisor.py`): `derive_specs_from_config()`
  reads the config and the module names and produces one `WorkerSpec` per module
  (honoring per-module `[tool.modulith.workers]` counts and port assignment).
  `modulith run` discovers the names in a short-lived subprocess
  (`modulith._inspect`), so the supervisor itself imports no application
  module. The subprocess bootstraps the application, runs the boundary checks,
<<<<<<< HEAD
  reports which modules serve HTTP and warns about the middleware,
  dependencies and exception handlers the named app adds, which no worker runs,
  and about events that stay in their publisher's worker (§8.1).
  It imports that app for the warning, skips the warning when the import takes
  over 5 seconds, and exits without waiting for threads the import started.
||||||| 4145127
  reports which modules serve HTTP and warns about the middleware,
  dependencies and exception handlers the named app adds, which no worker runs.
  It imports that app for the warning, skips the warning when the import takes
  over 5 seconds, and exits without waiting for threads the import started.
=======
  reports which modules serve HTTP and what the package set with `configure()`,
  and warns about what changes for the named app: what it sets up that no worker runs, the routes only workers make public,
  the URLs that stop answering and the WebSocket routes the proxy does not
  forward. It imports that app for the warnings and exits without waiting for
  threads the import started. When it cannot read the app, or the import takes
  over 5 seconds, it says so and names what to check by hand.
>>>>>>> 26ac8f8
  With `own_process`, only the named modules get a spec each; the others share
  one spec named by their modules joined with commas, whose proxy rules route
  each module's prefix to it and check its identity under that joined name.
  The supervisor spawns one uvicorn subprocess per worker spec, forwards each
  worker's logs, and monitors them. Crash recovery restarts a dead worker with
  **exponential backoff (1 s doubling to 16 s)** plus a crash-loop breaker that
  gives up after six consecutive crashes. On POSIX each worker leads a process
  group of its own, so a terminal's Ctrl-C reaches the supervisor only and the
  workers outlive the proxy's drain. Once a worker is gone, crashed or
  stopped, the supervisor ends what is left in its group (`SIGTERM`, a second
  later `SIGKILL`), because a forked child would hold the worker's port and
  database connections. On shutdown: POSIX `SIGTERM`s all
  workers, waits, then `SIGKILL`s stragglers; Windows has no signal delivery on
  `subprocess.Popen` — `terminate()`/`kill()` both call `TerminateProcess`, an
  immediate, unmaskable hard kill with no graceful pass, so the SIGKILL step
  there is skipped as a no-op rather than run twice. `PDEATHSIG` (so orphaned
  workers die with a SIGKILL'd/crashed supervisor) is Linux-only; on any other
  platform a hard-killed supervisor can orphan workers holding their
  statically-assigned ports, and the supervisor logs a warning once at startup
  when that protection is unavailable. Wherever orphans are reparented (Linux
  and macOS, not Windows) a worker whose supervisor is gone sends itself
  `SIGTERM`, and exits without a shutdown if it still runs 30 s later, which
  covers one whose blocked event loop cannot act on a signal. With `worker_liveness_timeout_seconds` set, the
  supervisor polls each worker's `/health` and kills a worker that stops
  answering, which the crash recovery then restarts.
- **The reverse proxy** (`modulith/proxy.py`): a FastAPI ASGI app that routes
  each request to the right worker by **URL prefix** (longest prefix wins),
  strips hop-by-hop headers before forwarding, passes the `Host` it received on
  so a module builds public URLs, keeps query strings out of its
  own logger, of uvicorn's access and WebSocket handshake lines and of httpx's
  request lines (each worker filters its uvicorn lines the same way) so
  credentials aren't persisted, bounds request bodies
  (no response-body cap exists — the response streams through unbounded),
  aggregates worker `/health` into a single readiness signal (a module named in
  `own_process` that is down reports `degraded` without failing it), keeps one
  connection pool per worker replica so a stalled worker cannot starve the
  others, and supports an optional bearer token on its actuator surface.

Cross-module events between workers travel through the broker (§8); local
listeners within a worker still dispatch in-process. Event code — `@event`,
`@listener`, `publish()` — is identical to single-process mode; that's the
point. HTTP routes are the one thing to arrange. A module with routes
re-exports its `router` from `__init__.py`, because a module running in its own
process serves exactly that `router` under `/<module>`. Declare its routes
without the `/<module>` prefix, since the worker adds it. The application's
`main.py`, with its middleware and lifespan, is not served in a worker.

**No merged OpenAPI document at runtime.** Each worker serves its own schema at
`/<module>/openapi.json` (a worker several modules share serves one, under its
first module's prefix), and the proxy publishes none of its own
(`create_proxy_app` sets `openapi_url=None`). A merged schema is out of scope
for the supervisor, and not for want of plumbing: the proxy already fans out to
every worker to aggregate readiness. Four problems keep it out:

- **The pieces do not merge cleanly.** Two modules that both define an `Order`
  publish two different definitions under the same `components.schemas` key. A
  merge either keeps one, which mistypes the other module's API, or renames
  them, which rewrites identifiers your generated clients already use.
- **Nothing owns the envelope.** In every worker `info.title` is
  `modulith-<module>` and `info.version` is FastAPI's default, and each module
  declares its own security schemes. A merged document needs one of each, and
  nothing at runtime supplies them.
- **It cannot be both fresh and cheap.** Fanning out to every worker per request
  puts an N-worker round trip on a public endpoint; caching serves a schema that
  silently lags a rolling deploy.
- **Rollouts have no good answer.** While a worker is respawning, its schema is
  unavailable. A per-module URL returns 503 for that one module, while a merged
  document must either omit a whole module's API without saying so or fail as a
  whole.

For one document, `modulith openapi` merges the modules' schemas offline,
prefixing each schema name with its module and failing on a conflict; see
[DEPLOYMENT.md](DEPLOYMENT.md), "API Documentation".

---

## 11. Observability and testing (in brief)

- **Observability** (`modulith/builtin/observability.py`, SPEC §10.4): built-in
  OpenTelemetry auto-instrumentation. When OTel is installed it emits a publish
  span (both in-memory and durable paths) and per-listener dispatch spans; when
  OTel is absent the plugin is inert. It rides the observe hooks, so it is
  shielded — a failing exporter can't affect delivery.
- **Testing** (`modulith/testing.py`, SPEC Part XI): a pytest plugin whose
  fixtures are opt-in, so a test gets one only by naming it as an argument.
  `modulith_app` resets the runtime singleton around the test and hands back a
  capture handle for asserting published events. A test that imports the
  application itself gets a fresh copy of its modules
  (`modulith/_test_modules.py`); one whose file already imported it keeps the
  loaded copy, whose listeners the fixture registers again. `modulith_module("myapp.orders", mock_modules=[...])`
  isolates one module from its siblings, with dotted module names. A
  `modulith_isolated` marker runs a test in its own subprocess, and a fluent
  `Scenario` API publishes a trigger and polls for the expected downstream
  events without `sleep`.

See the [COOKBOOK.md](COOKBOOK.md) for how to use these; see SPEC Parts X–XI
for the full contract.

---

## Module map

| Concern | Module(s) |
|---|---|
| Public API | `modulith/__init__.py`, `decorators.py`, `sync.py` |
| Runtime & config | `runtime.py`, `config.py`, `manifest.py`, `_error_text.py` (how an error, and the store URL in it, is written for a person) |
| Discovery | `discovery.py` (which package is the app), `builtin/discovery.py` (which subpackages are modules) |
| Plugin system | `hooks.py`, `markers.py`, `manager.py`, `protocols.py`, `types.py` |
| Event bus | `event_bus.py`, `_dev_events.py` (the event lines of `modulith dev`) |
| Outbox | `builtin/outbox.py`, `adapters/postgres_outbox.py`, `_claims.py`, `serializers.py`, `_outbox_cli.py` (the `modulith outbox` commands), `_alembic.py` (keeps an application's own Alembic away from modupy's tables) |
| Schema migrations | `adapters/migrations/` and `adapters/alembic.ini` (the packaged Alembic revisions for the outbox and broker tables, applied by `modulith migrate`) |
| Brokers | `brokers.py`, `adapters/redis_broker.py`, `adapters/db_broker.py`, `adapters/shm_broker.py`, `adapters/_shm_*.py`, `_consumer.py`, `adapters/_state_path.py` (private per-user paths for local broker state), `adapters/_dead_letter.py` (the shape `modulith broker dead-letter` reads) |
| Consumer internals | `adapters/_polling_consumer.py`, `adapters/_delivery_dispatch.py` and `adapters/_consumer_protocol.py` (the lifecycle, delivery and contract the database and SHM consumers share), `adapters/_stream_dispatch.py` (the same delivery for the Redis consumer), `_health_failures.py` and `_shutdown.py` (consumer health and bounded shutdown, shared with the Redis consumer) |
| Process topology | `_worker.py`, `supervisor.py`, `proxy.py`, `_inspect.py` (bootstraps the application in a throwaway process to learn its modules), `_uvicorn.py` (server timeouts) |
| Verification & tooling | `builtin/verifier.py`, `builtin/_source.py`, `builtin/docs.py`, `_events.py` and `_schemas.py` (`modulith events` and the record of event schemas), `audit.py`, `doctor.py`, `cli.py`, `_terminal.py`, `__main__.py` (`python -m modulith`) |
| Starting & teaching | `_starter.py` (`modulith init` and `add module`), `_skill.py` and `skill/` (`modulith skill install`) |
| Extraction & deployment output | `extract.py` (`modulith extract`), `k8s.py` (`modulith k8s-manifest`), `openapi.py` (`modulith openapi`) |
| Observability & testing | `builtin/observability.py`, `testing.py`, `_test_modules.py` |

For the design rationale behind any of these, see the corresponding SPEC part.
