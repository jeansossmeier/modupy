# modupy Stability & Versioning

This guide explains API stability guarantees for modupy 0.x and what to expect as we move toward 1.0. modupy installs the `modulith` package.

---

## Pre-1.0 SemVer: 0.x releases

modupy follows [Semantic Versioning](https://semver.org/). Until 1.0, **breaking changes may occur in minor releases** (0.11 → 0.12) and **are always documented in CHANGELOG.md**. On the stable surfaces below, a breaking change first goes through the [deprecation policy](#deprecation-policy): the old form keeps working, with a warning, for at least one minor release before a later minor removes it. Patch releases (0.11.0 → 0.11.1) never break the public API.

| Release | Breaking changes allowed? | Documented in | Upgrade effort |
|---------|--------------------------|---------------|----------------|
| 0.11.0 → 0.12.0 | **Yes**, after a deprecation period on the stable surfaces | CHANGELOG.md | Check for migrations |
| 0.11.0 → 0.11.1 | No | CHANGELOG.md (bugfixes) | Safe |
| 0.x → 1.0 | Final, then no | CHANGELOG.md | Read the upgrade notes |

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
- `EventPublication`, `ModuleInfo`, `Violation`, `ViolationSeverity` — event and manifest types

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

- Fixtures: `modulith_app`, `modulith_module`, `scenario`
- Classes: `ModulithTestApp`, `Scenario` (what those fixtures hand you)
- Markers: `modulith_isolated`, `modulith_no_outbox`
- Ini option: `modulith_isolated_timeout` (seconds an isolated test's subprocess may run; default 300)

**Stability**: same as the public API — a rename or signature change goes through the deprecation policy before 1.0 and needs a major bump after it, because test suites depend on these by name in every test function's arguments. The plugin is expected to move into a standalone `pytest-modupy` distribution in a future release; that split will keep the fixture, marker, and ini-option names identical, and will be documented in CHANGELOG.md.

---

## Documented wiring surface: `modulith.builtin.*` and `modulith.serializers`

Drivers are wired **explicitly** at startup — there is no entry-point auto-discovery for them — so any durable deployment imports these directly (see [ARCHITECTURE.md §5.2](ARCHITECTURE.md#52-driver-protocols-exactly-one-wins)):

- `modulith.builtin.outbox` — `configure()`, `start()`, `shutdown()`, `transaction()`, `bind_session()`, `unbind_session()`, `status()`, `force_retry()`, `list_dead_lettered()`, `retry_all_dead_lettered()`, `purge_completed()`
- `modulith.serializers` — `JsonEventSerializer`
- `modulith.adapters.postgres_outbox.PostgresPublicationStore` — the outbox store the wiring above hands to `configure()`. Only this class and the two aliases named under the adapter modules below carry the wiring guarantee; the rest of that module does not
- `[tool.modulith] outbox_url` with `[tool.modulith.outbox_options]` — configuration binding: with a durable (non-`memory`) outbox, modupy builds a `PostgresPublicationStore` on the URL and forwards the tuning keys to `configure()`, unless the application already called `configure()`. In the single-process server and the CLI this happens only while `auto_discover` is on (the default); every process-topology worker binds regardless
- `modulith._worker:create_app` — the per-module worker factory, started as `uvicorn modulith._worker:create_app --factory` with `MODULITH_MODULE` (one module, or several separated by commas for a worker they share) and `MODULITH_APP_PACKAGE` set. It is the supported deployment entry point for the manifests and Dockerfiles that `modulith k8s-manifest` and `modulith extract` generate, so the underscore exclusion below does not apply to this one name and its two environment variables

**Stability**: weaker than the public API above, stronger than the adapter internals below. Signatures may change in a 0.x minor, but every change is documented in CHANGELOG.md with an upgrade note. Other underscore-prefixed names are excluded — in particular `modulith.builtin.outbox._current_session`, which exists so adapters can bind to it (it may hold a binding holder, so read the bound session through `_bound_session()` in the same module); applications use `transaction()`, or `bind_session()`/`unbind_session()`, from `modulith.builtin.outbox`.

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
