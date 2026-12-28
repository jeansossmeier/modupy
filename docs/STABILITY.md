# modupy Stability & Versioning

This guide explains API stability guarantees for modupy 0.x and what to expect as we move toward 1.0. modupy installs the `modulith` package.

---

## Pre-1.0 SemVer: 0.x releases

modupy follows [Semantic Versioning](https://semver.org/). Until 1.0, **breaking changes may occur in minor releases** (0.11 → 0.12) and **are always documented in CHANGELOG.md**. On the stable surfaces below, a breaking change first goes through the [deprecation policy](#deprecation-policy): the old form keeps working, with a warning, for at least one minor release before a later minor removes it. Patch releases (0.11.0 → 0.11.1) never break the public API.

| Release | Breaking changes allowed? | Documented in | Upgrade effort |
|---------|--------------------------|---------------|----------------|
| 0.11.0 → 0.12.0 | **Yes**, after a deprecation period on the stable surfaces | CHANGELOG.md | Check for migrations |
| 0.11.0 → 0.11.1 | No | CHANGELOG.md (bugfixes) | Safe |
| 0.x → 1.0 | Final, then no | CHANGELOG.md | Follow the upgrade checklist |

---

## Stable surface: public API

The public API is defined by exports in `modulith/__init__.py`:

**Application authors** (most users):
- `event`, `listener`, `publish`, `publish_sync` — event-driven decorators and dispatch
- `externalized` — marks an event as routed to the broker; the one extra name the process-per-module topology needs
- `bootstrap`, `configure` — initialization and runtime config
- `Configuration`, `ConfigurationError` — config contract and errors
- `PublishSyncTimeout` — raised by `publish_sync()` when its timeout elapses
- `ListenerTimeoutError` — the failure of a listener that ran past its `@listener(timeout=...)`

**Plugin authors** (extending modupy):
- `hookimpl` — hook-implementation marker (plugins implement hookspecs in `modulith.hooks`)
- Protocols: `Broker`, `Consumer`, `EventSerializer`, `PublicationStore` — driver contracts
- `Manifest`, `declare_module`, `get_manifest` — module registration and introspection
- `create_plugin_manager` — build a pluggy manager pre-registered with modupy's hookspecs

**Registry** (advanced, rarely needed):
- `BrokerRegistry`, `ConsumerRegistry`, `ConsumerSpec` — broker and consumer management
- Exception types: `DuplicateBrokerError`, `UnknownBrokerError`, `DuplicateConsumerError`, `UnknownConsumerError`

**Contract types** (plugin/extension data):
- `EventPublication`, `ModuleInfo`, `Violation`, `ViolationSeverity` — event and manifest types. `EventPublication.is_dead_lettered` says whether the store has stopped retrying the row, and stays false for a store that keeps no such flag

**Stability**: These exports are considered stable. **Before 1.0, a signature change or removal goes through the [deprecation policy](#deprecation-policy); from 1.0 on, it requires a major version bump.** 0.x minors may add optional parameters or new overloads if backward-compatible. The list above is `modulith.__all__` minus `__version__`; anything reachable only by a deeper import path is covered by one of the weaker tiers below.

---

## Stable surface: hookspec signatures and the types in them

`modulith.hooks` declares the 13 hookspecs a plugin implements, and
`modulith.protocols` declares the driver contracts. Both carry the same
guarantee as the public API above: a hookspec's name or parameter list changes
only through the deprecation policy before 1.0, and only on a major bump after
it.

That guarantee extends to types a hookspec's signature names but
`modulith/__init__.py` deliberately does **not** re-export — import them from
the module that defines them:

- `modulith.types.EventPublishReceipt` — what `modulith_after_event_published` receives on the durable outbox path (an `EventPublication` on the in-memory path). Kept out of the top-level package on purpose: application authors never construct one, and plugin authors reach it with `isinstance(publication, EventPublishReceipt)`. `modulith/builtin/observability.py` is the working example.
- `modulith.protocols.HealthAwareConsumer` — the optional `health()` capability a consumer may implement; worker readiness checks use it when present.
- `modulith.protocols.ConsumerHealth` / `ConsumerStatus` — the frozen readiness snapshot `health()` returns, and the literal status set (`starting`, `ready`, `degraded`, `failed`, `stopped`, `unknown`).

**Stability**: same as the public API. Note that `docs/API_REFERENCE.md` is generated strictly from `modulith.__all__`, so these names are documented here rather than there.

---

## Stable surface: the pytest plugin (`modulith.testing`)

`modulith.testing` is registered through the `pytest11` entry point, so its
fixtures and markers load in any pytest run where modupy is installed — the
`modupy[test]` extra adds pytest and pytest-asyncio, and does not gate
registration.

- Fixtures: `modulith_app`, `modulith_database`, `modulith_module`, `scenario`. A `scenario` runs any number of steps, each ending in `.within()`, and one that never reaches `.within()` fails its test
- Classes: `ModulithTestApp`, `Scenario` (what those fixtures hand you)
- Functions: `eventually`
- Markers: `modulith_isolated`, `modulith_no_outbox`
- Ini option: `modulith_isolated_timeout` (seconds an isolated test's subprocess may run; default 300)

**Stability**: same as the public API — a rename or signature change goes through the deprecation policy before 1.0 and needs a major bump after it, because test suites depend on these by name in every test function's arguments. The text of a failure is written for people and may change in any release. The plugin is expected to move into a standalone `pytest-modupy` distribution in a future release; that split will keep the fixture, marker, and ini-option names identical, and will be documented in CHANGELOG.md.

---

## Documented wiring surface: `modulith.builtin.*` and `modulith.serializers`

Drivers are wired **explicitly** at startup — there is no entry-point auto-discovery for them — so any durable deployment imports these directly (see [ARCHITECTURE.md §5.2](ARCHITECTURE.md#52-driver-protocols-exactly-one-wins)):

- `modulith.builtin.outbox` — `configure()`, `start()`, `shutdown()`, `transaction()`, `bind_session()`, `unbind_session()`, `status()`, `force_retry()`, `list_failing()`, `list_dead_lettered()`, `retry_all_dead_lettered()`, `purge_completed()`
- `modulith.serializers` — `JsonEventSerializer`
- `modulith.adapters.postgres_outbox.PostgresPublicationStore` — the outbox store the wiring above hands to `configure()`. Only this class and the two aliases named under the adapter modules below carry the wiring guarantee; the rest of that module does not
- `[tool.modulith] outbox_url` with `[tool.modulith.outbox_options]` — configuration binding: with a durable (non-`memory`) outbox, modupy builds a `PostgresPublicationStore` on the URL and forwards the tuning keys to `configure()`, among them `renamed_listeners`, whose keys and values are listener ids as `modulith outbox` prints them; `pool_size`, `max_overflow`, `pool_pre_ping` and `sqlite_wal` apply to the engine it builds. None of this happens when the application already called `configure()`. In the single-process server and the CLI this happens only while `auto_discover` is on (the default); every process-topology worker binds regardless
- `modulith._worker:create_app` — the per-module worker factory, started as `uvicorn modulith._worker:create_app --factory` with `MODULITH_MODULE` (one module, or several separated by commas for a worker they share) and `MODULITH_APP_PACKAGE` set. It is the supported deployment entry point for the manifests and Dockerfiles that `modulith k8s-manifest` and `modulith extract` generate, so the underscore exclusion below does not apply to this one name and its two environment variables

**A store of your own.** The five methods of `PublicationStore` are the contract, and the outbox delivers, retries and dead-letters with those alone. A store may add these, which modupy uses when they are there:

| Method | Used by | Without it |
|---|---|---|
| `record_attempt(publication)` | recording a failed attempt, on a row that is still waiting | it uses `save()`. With `claim_strategy = "none"` and the completion mode `delete` or `archive`, that can bring back a row another process has delivered and removed |
| `reopen(publication_id)` | retrying a dead letter only while it still is one | it uses `save()` |
| `find_by_id(publication_id)` | `modulith outbox retry` | it looks through `find_incomplete` |
| `find_dead_lettered(*, after=None, limit=100)` | `modulith outbox dead-letter` | it looks through `find_incomplete` |
| `find_failing(*, after=None, limit=100)` | `modulith outbox failing` | the command exits 1 |
| `find_recent(since, *, text=None, limit=100)` | `modulith outbox log` | the command exits 1 |
| `purge_completed(older_than)` | `modulith outbox purge` | nothing is deleted |
| `count_purgeable(older_than)` | `modulith outbox purge --dry-run` | the command exits 1 |
| `count_unknown_listeners(known)` | the `no listener:` line of `modulith outbox status` | the line is left out |
| `find_untaken_listeners(idle)` | the WARNING about events that no process takes | nothing is logged |
| `listeners=` on `find_incomplete` | the retry loop of a process-per-module worker, which passes the listener ids it hosts | a full page of another worker's rows can hide its own |
| `backoff_seconds=` and `limit=` on `find_incomplete` | the retry loop, to leave out events that still wait for their retry, and to set the size of a page | a full page of waiting events can hold up one that is due |

The docstring of `PublicationStore` describes each one. Any other method that `PostgresPublicationStore` has, such as those for claims, is internal.

**Stability**: weaker than the public API above, stronger than the adapter internals below. Signatures may change in a 0.x minor, but every change is documented in CHANGELOG.md with an upgrade note. Other underscore-prefixed names are excluded — in particular `modulith.builtin.outbox._current_session`, which exists so adapters can bind to it (it may hold a binding holder, so read the bound session through `_bound_session()` in the same module); applications use `transaction()`, or `bind_session()`/`unbind_session()`, from `modulith.builtin.outbox`.

---

## Stable surface: the command line, the configuration and the files you commit

Scripts, CI jobs and deploys depend on these, so they carry the same guarantee as the public API: a removal or a change of meaning goes through the deprecation policy before 1.0 and needs a major bump after it. What a minor release may add at any time is said for each.

- **Commands**: every command and option that `modulith --help` and `modulith <command> --help` list, and their defaults. A minor may add commands and options.
- **Exit codes**: 0 for success, 1 for a negative result (a violation, an unhealthy check, a listener that failed again) or a mistake in the input, 2 for a mistyped option or a crash. A minor may turn a 0 into a 1 for a problem the command missed before; the changelog then says so.
- **JSON output**: with `--json`, `verify`, `doctor`, `info`, `events`, `broker dead-letter` and `outbox status`, `log`, `failing` and `dead-letter` print one document on stdout and everything else on stderr. Its keys keep their names, types and meaning. A minor may add keys, entries to a list, and values such as a new `rule`, `state` or check name, so ignore what you do not know. A `message`, `summary` or `fix` is written for people.
- **Text output is not covered**: the lines a command prints without `--json`, the event lines of `modulith dev` and log messages may change in any release. Match JSON, exit codes and logger names instead.
- **Configuration**: every key under `[tool.modulith]` and its tables, and every `MODULITH_*` variable that [DEPLOYMENT.md](DEPLOYMENT.md) and [API_REFERENCE.md](API_REFERENCE.md#configuration) list, with its default. A minor may add keys, and may refuse a value that never worked.
- **Verifier rules**: the names `parse-error`, `no-internal-imports`, `use-contracts`, `undeclared-dependency`, `data-ownership`, `contracts-is-sink`, `no-cyclic-dependency`, `own-process-import`, `missing-init`, `listener-not-imported`, `event-schema`, `publish-not-awaited` and `unused-ignore`, as `disabled_rules`, `# modulith: ignore[<rule>]` and the JSON output use them. A minor may add rules and let a rule find more, so `modulith verify` can turn red on unchanged code. It never stops an application that starts under `strict_boundaries` for that reason alone.
- **`.modulith-baseline.json` and `.modulith-event-schemas.json`**: a release reads the files that earlier 0.x releases wrote, and says when to rewrite one. The reverse does not hold: an older release may refuse a newer file, so rewrite them once everyone on the project has upgraded. Let the commands write them; the content is not an interface.

What is stored for you, the outbox and broker tables, messages already sent and events already saved, stays readable: a release reads what the release before it wrote, and `modulith migrate` upgrades the tables without losing rows. When a release can no longer read some event value, the changelog says which, and how to find it.

---

## Experimental surface: broker adapter internals

Modules under `modulith/adapters/*` are **implementation details** and may change without a major bump:

- `modulith.adapters.postgres_outbox` — outbox store for Postgres, MySQL, and SQLite (one adapter; the URL picks the dialect). Its `bind_session` and `unbind_session` are aliases of the `modulith.builtin.outbox` functions and carry the wiring guarantee above, as does `PostgresPublicationStore`
- `modulith.adapters.db_broker` — relational-database broker internals
- `modulith.adapters.redis_broker` — Redis Streams broker internals
- `modulith.adapters.shm_broker` — local durable shared-memory broker internals
- `modulith.adapters._*` — private helpers shared between the above

**What's stable**: The `PublicationStore`, `Broker`, and `Consumer` protocols these adapters implement. If you implement a custom store or broker, your code depends on the protocol, not the adapter internals.

**What's experimental**: Adapter configuration classes, internal helper functions, and schema details are not part of the public API and may shift between 0.x minors.

---

## Deprecation policy

**One minor-release warning window**: If we deprecate a public API item (e.g., a function parameter), it will:

1. Raise `DeprecationWarning` at runtime (where feasible)
2. Be marked `@deprecated` in docstrings
3. Appear in CHANGELOG.md under "Deprecated"
4. Remain functional for **at least one minor release** (e.g., deprecated in 0.12, removed no earlier than 0.14)

Example timeline:
- **0.12.0**: `publish_sync(timeout=...)` parameter works, `DeprecationWarning` issued, CHANGELOG notes deprecation
- **0.12.1 – 0.13.x**: Parameter still works, warning continues
- **0.14.0** (or later): Parameter removed, breaking change documented in CHANGELOG.md with an upgrade note

(Illustration only — `publish_sync(timeout=...)` is not deprecated.)

This gives users a clear upgrade path without surprise breakage in patch releases.

---

## Getting help

- **API questions**: See [API_REFERENCE.md](API_REFERENCE.md)
- **Design & architecture**: See [ARCHITECTURE.md](ARCHITECTURE.md) and [SPEC.md](../SPEC.md)
- **How-to guides**: See [COOKBOOK.md](COOKBOOK.md)
- **Release notes**: See [CHANGELOG.md](../CHANGELOG.md)
