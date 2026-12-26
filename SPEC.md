# modupy — Design Document

> A Spring Modulith-inspired modular monolith framework for Python. This is the design document: the reasoning behind modupy's design. Where it and the code disagree, the code and [docs/STABILITY.md](docs/STABILITY.md) are right.

**Where to start.** Install and quick start are in [README.md](README.md), and what is built and what comes next is in [ROADMAP.md](ROADMAP.md). This document is for readers who want the reasoning behind the design: Parts I to III give the vision and philosophy, Parts IV, V and XII cover the plugin contract, the user-facing API and the CLI, and Parts VI to X explain how the runtime, the outbox, boundary verification, the process-per-module runtime and the adapters work.

---

## Table of Contents

- [Part I — Vision and Scope](#part-i--vision-and-scope)
- [Part II — Audience and Non-Goals](#part-ii--audience-and-non-goals)
- [Part III — Design Philosophy](#part-iii--design-philosophy)
- [Part IV — The Plugin Contract](#part-iv--the-plugin-contract)
- [Part V — User-Facing API](#part-v--user-facing-api)
- [Part VI — Runtime Architecture](#part-vi--runtime-architecture)
- [Part VII — The Transactional Outbox](#part-vii--the-transactional-outbox)
- [Part VIII — Boundary Verification](#part-viii--boundary-verification)
- [Part IX — Process-Per-Module Runtime](#part-ix--process-per-module-runtime)
- [Part X — Built-in Adapters](#part-x--built-in-adapters)
- [Part XI — Testing](#part-xi--testing)
- [Part XII — The CLI](#part-xii--the-cli)
- [Part XIII — Migration Strategy](#part-xiii--migration-strategy)
- [Part XIV — The Seven Gap Mitigations](#part-xiv--the-seven-gap-mitigations)
- [Part XV — Implementation Roadmap](#part-xv--implementation-roadmap)
- [Part XVI — File Inventory](#part-xvi--file-inventory)
- [Appendices](#appendices)

**Terms used throughout**

- **Outbox** — a database table that records each published event in the same transaction as your data, so delivery survives a crash ([Part VII](#part-vii--the-transactional-outbox)).
- **Hookspec** — a pluggy hook definition: a function signature that plugins implement to extend modupy ([§4.1](#41-the-thirteen-hookspecs)).
- **Contracts module** — the shared package that holds the events modules exchange; every module may import it and it imports no module ([§5.3](#53-the-contracts-module-pattern)).
- **Ratchet** — a verification mode that records today's boundary violations in a baseline file and fails only on new ones ([§8.3](#83-ratcheting-mode)).
- **SHM** — short for shared memory: the built-in local broker for process-per-module. It keeps messages in SQLite and uses a memory-mapped file only as a wake-up hint ([§10.2a](#102a-durable-local-shm-broker)).

---

## Part I — Vision and Scope

### 1.1 What This Is

modupy (which installs the `modulith` package) is a Python library that supports the modular monolith architectural pattern. It provides:

- **Module structure with enforced boundaries** — packages within an application that have public APIs and private internals, with violations caught at verification time.
- **Event-driven inter-module communication** — modules talk to each other through events, not direct calls, keeping coupling low.
- **Transactional outbox** — events published inside a database transaction are durably stored and delivered at-least-once, surviving crashes.
- **Optional process-per-module runtime** — when a module needs its own CPU/memory budget, promote it to its own process without rewriting code.
- **Auto-discovery and zero-config setup** — install, define modules as subpackages, run with uvicorn as you always have. The framework configures itself.

It is inspired by Spring Modulith, which provides similar capabilities for Spring Boot. Where Java idioms don't translate cleanly to Python, we choose the most pythonic equivalent rather than porting verbatim.

### 1.2 The Three-Tier Promise

The project's value proposition is a single sentence with three escape valves:

> **`modulith dev` for development, `modulith dev --topology=processes` when one module needs its own CPU, `modulith extract` when one module needs its own container — same code, no rewrites for the messaging layer.**

![The same three modules in three shapes: one process on day one, one process per module when a feature gets busy, and payments split off into its own service](docs/images/growth.svg)

The phrase "no rewrites for the messaging layer" is doing important work. We promise zero-rewrite for events, listeners, and module structure. We do not promise zero-rewrite for shared databases, shared transactions, or shared in-memory state. Those are separate decisions a user makes consciously, ideally early.

### 1.3 The One-Sentence Pitch

> A modular monolith for Python that grows with you: in-process today, multi-process tomorrow, microservices when you actually need them.

### 1.4 What Success Looks Like

A team installs modupy, restructures their FastAPI app into subpackages, sprinkles `@event` and `@listener` decorators, and ships to production. Six months later, one module needs more CPU; they flip a flag and that module runs in its own process. Two years later, one module needs to be its own service for organizational reasons; they extract it with the contracts module already documenting the API surface. At every step, the code that didn't need to change didn't change.

---

## Part II — Audience and Non-Goals

### 2.1 Who This Is For

The realistic addressable market: **teams of 3-15 engineers building B2B SaaS in Python who are scaling a single application past one team's worth of code and want to delay microservices for as long as possible.** That's the segment where modupy is materially better than "FastAPI plus folders."

Specifically:
- Teams on Python 3.11+: events and boundary verification work in any Python application, and the process-per-module runtime builds FastAPI workers, so it needs FastAPI
- Teams with a Postgres, MySQL or SQLite database, async-friendly stack
- Teams that have started feeling pain from cross-cutting changes touching multiple folders
- Teams that have considered microservices and decided the operational cost isn't worth it yet
- Teams in DDD-adjacent territory who already think in bounded contexts

### 2.2 Who This Is Not For

Equally important to be honest about:
- **Solo developers on small apps** — you don't have the structural pain modupy solves
- **Teams already on microservices** — you've paid the cost; coming back to a monolith is rare
- **Teams using Django** — different conventions, different ORM, different ecosystem, and the process runtime builds FastAPI workers. A separate Django integration is listed under Phase 4 in [ROADMAP.md](ROADMAP.md); it does not exist yet
- **Codebases that cannot add an async database driver** — the outbox runs on an async SQLAlchemy engine of its own. The application's sessions and routes may stay synchronous ([§5.2](#52-sync-vs-async))
- **Teams that need in-process parallelism** — modupy parallelises by giving each module its own process, not by running threads in one interpreter

### 2.3 The Adoption Calculus

For modupy to succeed:
- The benefit must clear the bar of "what FastAPI plus folders gives you for free"
- The migration cost on existing codebases must be small enough to try without a rewrite, which is what the ratcheting verifier and the audit tool are for ([§8.3](#83-ratcheting-mode), [§8.4](#84-the-audit-tool))
- The transactional outbox specifically must deliver at least once and recover from crashes, because it is the piece teams cannot easily build themselves

If those three things hold, modupy is genuinely useful. If any one fails, modupy is architecture for its own sake.

---

## Part III — Design Philosophy

### 3.1 Convention Over Configuration

Spring needs `@ApplicationModule` because Java packages are flat. Python already has the convention: top-level subpackages are modules, underscore-prefixed names are private. We use what's already there.

Every default decision has a corresponding escape hatch, **and the escape hatch is discoverable from the default behavior.** The startup banner shows active config and names the config key to change. Error messages name the config keys that would have prevented the error.

### 3.2 Defaults So Good You Don't Change Them

The defaults stack:
- **Discovery**: subpackages of the root package, ignoring underscore-prefixed
  ones and a `tests` or `test` package (test code)
- **Event bus**: in-memory async bus, no broker required
- **Outbox**: disabled by default; turning it on takes several steps, listed in [§7.2](#72-sqlalchemy-integration)
- **Topology**: single-process; flip to processes with one flag
- **Broker**: in-memory for `single`; durable local `shm` for `processes` unless
  a configured URL/DSN selects `database`
- **Observability**: auto-enabled if OpenTelemetry is installed, silent no-op if not; `observability = false` turns it off, `true` requires OpenTelemetry
- **Verification**: warnings in dev, hard checks via `modulith verify` in CI
- **Logging**: standard library `logging`, inherits app's config

A first-time user with no `[tool.modulith]` section at all has a fully-working app.

### 3.3 Three Plugin Shapes, Three Mechanisms

Plugins fall into three shapes; forcing all three into one mechanism makes the wrong one awkward:

| Shape | Examples | Mechanism |
|---|---|---|
| **Driver** (one wins) | `PublicationStore`, `EventSerializer` | `typing.Protocol` + explicit wiring at startup |
| **Dispatch** (route by key) | Brokers (Kafka, SQS, RabbitMQ, …) | `BrokerRegistry` + scheme prefix |
| **Hook** (everyone runs) | Lifecycle, verification, observability | `pluggy` hookspecs |

### 3.4 The Architectural Test

> Built-in plugins are not privileged, just first-party.

Users must be able to disable any built-in feature and replace it with their own implementation using the same hookspec contract. The shipped mechanism is `configure(disable_plugins=["modulith.builtin.verifier", ...])` at application startup (or `create_plugin_manager(disable=[...])` when embedding) — there is no `[tool.modulith].disable` pyproject key; the configuration loader rejects unknown keys loudly. If this isn't true, we've built two-tier architecture (privileged core + second-class plugins) and people will route around it.

### 3.5 Async-Native, Sync-Compatible

Modern Python is async; SQLAlchemy 2.0 is async-first. The framework assumes `asyncio` internally. But we ship `publish_sync()` and accept sync `@listener` functions because most real Python apps are mixed sync/async, and forcing async-only refactors is hostile to adoption.

### 3.6 Honest About What We Don't Do

The single most important framing principle: **we don't lie about our limitations.** The "modupy now, microservices later" pitch has a hidden cliff (shared databases, shared transactions). We document the cliff, give users tools to measure their proximity to it, and let them make informed decisions. The first time we oversell and a user hits the cliff in production, we lose them and they tell their network. Honest framing is risk management.

---

## Part IV — The Plugin Contract

The plugin contract is the most stable part of modupy. Once published, every plugin ever written depends on it. Additions are fine; a signature change goes through the [deprecation policy](docs/STABILITY.md#deprecation-policy) before 1.0 and is a major-version event after it.

### 4.1 The Thirteen Hookspecs

Defined in `modulith/hooks.py`. Each is a stable, versioned contract.

**Module lifecycle (2):**

1. `modulith_discover_modules(app_package: str) -> list[ModuleInfo] | None` — `firstresult=True`. Override module discovery; the default walks subpackages.

2. `modulith_after_module_load(module: ModuleInfo) -> None` — react to module load completion. Plugins use this for startup metrics, registration, etc.

**Verification (1):**

3. `modulith_verify_module(module: ModuleInfo, all_modules: list[ModuleInfo]) -> list[Violation]` — aggregate. Plugins return violations; results combine into the full report.

**Event lifecycle (6):**

4. `modulith_before_event_published(event: Any) -> None` — pre-publish validation/enrichment. Raising aborts publication.

5. `modulith_after_event_published(event: Any, publication: EventPublication | EventPublishReceipt) -> None` — post-publish observability. `EventPublication` on the in-memory path, `EventPublishReceipt` wrapping the persisted rows on the durable path. Observe-only: implementations that raise are logged and swallowed, never failing the publish or hiding a listener's error; raise in `modulith_before_event_published` to refuse one.

6. `modulith_on_publish_error(event: Any, exception: BaseException) -> None` — fires when a publish fails between the two hooks above (outbox persist, event serialization, an inline broker route). `modulith_after_event_published` is scoped to a successful publish, so this is the paired hook for closing whatever `modulith_before_event_published` opened — a publish span, most notably. Observe-only: implementations that raise are logged and swallowed, never masking the original failure. The payload the in-memory path's publications carry, including those for an event a worker receives from another process, is best-effort, encoded only when a hookimpl outside modulith takes publications: whatever encoding it raises, a `BaseException` or a `CancelledError` user code raises included, empties that payload (`b""`), logged at DEBUG on the `modulith` logger with the event's qualified class name (`module.qualname`) and the error, and fails no publish or delivery, so this hook does not fire for it; only a `KeyboardInterrupt` or `SystemExit` raised there stops the publish, before any listener runs, and fires this hook.

7. `modulith_on_listener_dispatch(event: Any, listener_name: str, publication: EventPublication) -> None` — per-listener tracing/correlation.

8. `modulith_on_listener_complete(event: Any, listener_name: str, publication: EventPublication, exception: BaseException | None) -> None` — fires after every listener invocation, success or failure (`exception` is None on success). Pairs with `modulith_on_listener_dispatch` so observability plugins can close the spans they open there.

9. `modulith_on_listener_error(event: Any, listener_name: str, publication: EventPublication, exception: BaseException) -> None` — listener failure handling.

**Externalization (3):**

10. `modulith_resolve_event_target(event: Any) -> str | None` — `firstresult=True`. Dynamic routing override; first non-None wins.

11. `modulith_register_brokers(registry: BrokerRegistry) -> None` — broker (producer) adapters register at startup.

12. `modulith_register_consumers(registry: ConsumerRegistry) -> None` — cross-process consumer factories register at startup, right after brokers. The consumer-side mirror of `modulith_register_brokers`; the process-per-module worker builds one `Consumer` per module from the registered factory.

**Documentation (1):**

13. `modulith_render_documentation(modules: list[ModuleInfo], output_dir: str) -> list[str]` — aggregate. Plugins write artifacts and return paths.

### 4.2 The Five Driver Protocols

Defined in `modulith/protocols.py`. Marked `runtime_checkable` for diagnostics; adapters use duck typing, no inheritance required.

**`PublicationStore`** — outbox storage:
```
async save(publication: EventPublication) -> None
async mark_complete(publication_id: UUID) -> None
async find_incomplete(older_than: timedelta) -> list[EventPublication]
async archive(publication_id: UUID) -> None
async delete(publication_id: UUID) -> None
```

`save` inserts or updates by id. It saves a new record inside the business transaction. The outbox calls it again, outside that transaction, to reopen a dead-lettered record when the store has no optional `reopen`, and to record a failed attempt (`attempt_count`, `last_error`, `last_attempt_at`) when it has no optional `record_attempt`. A re-save never reopens a completed record.

The outbox checks for optional store methods and keywords and works without them. `record_attempt(publication) -> bool` writes a failed attempt only to a stored, incomplete record and never inserts one. Without it, under `claim_strategy = "none"` with the `delete` or `archive` completion mode, a failed duplicate delivery inserts again a record a peer already delivered and removed, and `outbox.configure()` logs a WARNING for that setup. `reopen(publication_id) -> bool` gives a stored, dead-lettered record a fresh attempt budget and never inserts one; without it, two `--retry-all` runs at once under the `delete` or `archive` completion mode can deliver a record twice. `claim_publication` may take `take_lapsed`, with which a retry takes over a claim whose lease has lapsed. `find_incomplete` may take `listeners`, `limit` and `backoff_seconds`, and `claim_batch` may take `backoff_seconds`; the outbox passes each only to a store whose method names it as a parameter. The docstrings in `modulith/protocols.py` and `modulith/_claims.py` say what each one gives.

**`EventSerializer`** — event encoding:
```
serialize(event: Any) -> bytes
deserialize(data: bytes, event_type: str) -> Any
```

The configured serializer governs outbox **storage** only. Broker
**transport** is not pluggable: the wire format is fixed JSON
(`JsonEventSerializer`), spoken identically by the direct publish path, the
durable broker-route path, and the cross-process worker consumer — so a
binary storage serializer (Avro, Protobuf) never leaks onto the wire. A
publish whose broker route the wire format refuses, or whose payload exceeds
the configured `max_payload_bytes`, fails before any local listener runs,
outside a transaction as inside one. Each publish is encoded once, before its
listeners run, so every copy the broker gets is the event as published,
whatever a listener changes in it. That includes the copy a worker hosting
several modules sends only to retry one of its listeners that failed. That
copy is checked only once a listener has failed: its target, its size and any
error encoding it raised other than the wire format's refusal (an unset
`field(init=False)`, nesting past the recursion limit, any `BaseException`
code run while encoding raises, `CancelledError` included) then fail the
publish after the listeners ran, in place of the listener's error, and never a
publish whose listeners all succeed. Only a `KeyboardInterrupt` or
`SystemExit` raised while encoding it stops the publish at once, before any
listener runs. Encoding never awaits, so a cancel of the publishing task still
lands at its next await. One the wire format refuses stays with the worker's
listeners, with a WARNING.

`event_type` is the fully-qualified class name recorded on the publication.
Treat it as untrusted input whenever payloads can originate outside the
trusted process boundary (a shared outbox table, a broker): the default
`JsonEventSerializer` resolves the class via `importlib`, so it accepts an
`allowed_event_types` allowlist (classes or fully-qualified names) and
rejects any other `event_type` with `ValueError` before resolving the
class. The cross-process worker applies this automatically, allowlisting
exactly the event types its listeners consume. Without the allowlist, an
`event_type` in a standard-library module (`subprocess.Popen`, `io.FileIO`)
raises `TypeError` before anything is imported (an application package
named like a standard-library module must therefore be listed), and one that
resolves to anything but a class (a function), to a class the standard
library defines that another module re-exports, or to a class that is
neither a dataclass nor marked `@event` (a template engine, a file handler),
raises `TypeError` before any of its code runs, a metaclass's included. A
subclass of a dataclass counts as a dataclass only when `@dataclass`
decorated it too, since it can add construction code (an `__init__`, a
`__post_init__`, a `__setattr__`); a subclass of an `@event` class counts as
marked. Any other module named by
`event_type` is still imported, running its import-time code, and any
dataclass or `@event` class in it is instantiated with the payload's keys:
the allowlist is the guard for the event types of untrusted payloads. It names
event types only, so a nested subclass tag passes the check above whether or
not it is set (see the subclass tags below).

Fields decode by their annotations, and `serialize` checks that they do: it
reads its own bytes back before it returns them, which runs the event's
`__init__` and `__post_init__` once more. It raises `TypeError` for a class
defined inside a function, whose `event_type` no import can resolve.

- An event that cannot be read back raises `TypeError` in the publisher. The
  message names the event class, the path to the value, its type and what to
  use instead: `cannot JSON-serialize OrderCreated.lines[0].price: a timedelta
  has no JSON form. Publish str, int, ...`.
- An event that reads back as something else is published, and one WARNING per
  process and field on the `modulith.serializers` logger names it. That
  happens to a `datetime` or a `tuple` under `Any` or in a bare `dict`, to a
  field whose type is imported only under `TYPE_CHECKING`, to a value that does
  not fit its annotation (`1.5` in an `int` field), and to a field that
  `__post_init__` computes again.

What an event may hold:

- `str`, `int`, `float`, `bool`, `None`, `datetime`, `date`, `UUID`, `Decimal`,
  enums, `Literal`s, dataclasses, `NamedTuple`s, `TypedDict`s, and `list`,
  `tuple`, `set`, `frozenset` or `dict` of these. Dict keys may be any of the
  scalars or an enum. A `datetime` in a named time zone arrives with that
  zone's UTC offset, and the keys of a mapping arrive sorted, numbers by value.
- An abstract container annotation decodes as the builtin one: `Sequence`,
  `MutableSequence`, `Iterable` and `Collection` as a `list`, `Set` and
  `MutableSet` as a `set`, `Mapping` and `MutableMapping` as a `dict`. An
  `OrderedDict` stays one; a `defaultdict` arrives as a `dict`. Contents that do
  not fit such an annotation arrive as plain JSON, with the WARNING above.
- A `NewType` and a non-generic `type` alias (a `TypeAliasType`, including
  chains of them) decode as the type they name, and `Annotated[X, ...]`
  decodes as `X`, behind an alias (`type Money = Annotated[Decimal, "EUR"]`)
  as in a field.
- A parameterized generic alias such as `Pair[datetime]` is not unwrapped, and
  an alias whose value cannot be evaluated at runtime (a `TYPE_CHECKING`-only
  name) or that refers back to itself is left opaque: those fields pass
  through as their JSON values.
- An alias of a union that reaches itself with no container in between
  (`type Hole = Hole | None`, `type X = Y | None` with `type Y = X | None`)
  makes `serialize` and `deserialize` raise `RecursionError` naming the alias
  as soon as a value comes back to it (as a dict key, `serialize` refuses it
  with its usual `TypeError`, which names the alias): no member before that
  point took the value, so reading it again could only go round once more.
  `serialize` still writes some such values without reading the alias again
  (`5` under `type X = X | int`, which the `int` member takes, and `None`
  under `type X = int | X`), and decode refuses those rows where it checks
  the value against the alias: in a `TypedDict` item, and `None` in an
  abstract collection too. An alias with a container in between
  (`type Tree = Sequence[Tree | None] | Leaf`) decodes as usual.
- A parameterized generic dataclass, such as `Box[int]` for a
  `@dataclass class Box(Generic[T])`, is not reconstructed, even from a value
  of exactly that class: the listener receives the plain `dict` of its stored
  fields (`{"v": 3}`), every value still in its JSON form (a `datetime`,
  `Decimal` or `UUID` is a string, a nested dataclass a `dict`). This holds
  wherever the hint appears, for example as a `list` element, a `dict` value
  or an `Optional` member. Annotate the field with a non-generic dataclass to
  receive an instance; `serialize` logs the WARNING above.
- A dataclass field declared `field(init=False)` is stored, and decode sets it
  on the instance after `__init__` ran, coerced by its annotation (assigned
  with `object.__setattr__`, so a frozen dataclass works too). An `InitVar`
  is not a field and its value is not stored: `serialize` raises `TypeError`
  naming the event type, the `InitVar` and its class for one without a default, so the
  failure surfaces at publish time rather than in the consuming process. An
  `InitVar` with a default is accepted and takes that default on decode. This
  applies to nested dataclasses too.
- An abstract collection decodes as a concrete one, each element coerced by
  its own annotation: `Sequence`, `MutableSequence`, `Iterable` and
  `Collection` as `list`, `Set` (`AbstractSet`) as `frozenset`, `MutableSet`
  as `set`, and `Mapping`, `MutableMapping`, `defaultdict` and `OrderedDict`
  as `dict`. A dataclass in a union inside an abstract collection carries the
  tag of its member (below), and so does a dict in a union that names a
  dataclass. Any other union value there carries no tag, as in 0.13.2, and
  decodes like an untagged union value (below): an Enum member or a `date`
  arrives as an earlier member that takes its string.
  A container of another kind than its field decodes as the field's: a
  `tuple` in a `Sequence` field (such as the default `()`) or a `list` field
  decodes as a `list`, a `list` in a `tuple` field as a `tuple`. Where the
  annotation names a class other than an Enum (one a dataclass, or a
  dataclass subclass, can fill), a stored value whose elements do not decode
  by their annotation, such as a dataclass subclass modulith 0.13.2 wrote
  untagged into a `Sequence[Base]`, reaches the listener as its parsed JSON,
  as in 0.13.2, with one WARNING per annotation. Any other abstract
  collection decodes like its concrete form, so a value it cannot decode,
  such as an Enum value the consumer does not know in a `Sequence[Status]`,
  raises, as in a `list[Status]`, except a dict two of whose keys its key
  annotation decodes as one key (`"07"` and `"7"` in a `Mapping[int, X]` or
  a `Sequence[dict[int, X]]`): such a stored value reaches the listener as
  its parsed JSON, both entries with their string keys, as in 0.13.2, with
  one WARNING per annotation.
- Under `Any`, `object` or an unparameterized container (`list`, `dict`,
  `tuple`, `set`), decode has no type to coerce by: a value is sent in its
  JSON form and reaches the listener in that form, as in 0.13.2. A
  `datetime` or `UUID` becomes its string, a `Decimal` its string, a
  dataclass the dict of its fields, a tuple or set a list, and a non-`str`
  dict key its string.
- A `TypedDict` field decodes its values by the `TypedDict`'s annotations.
- Two field shapes carry a type tag,
  `{"__modulith_union_type__": "<module>.<qualname>", "value": ...}`: a
  multi-member union, and a field declared as a class holding a dataclass
  instance of a subclass of it. A value of exactly the declared class stays
  untagged. Under a declared class that is not itself a dataclass (an ABC, a
  plain base class), the tag is the only way to rebuild the value: decoding
  raises `ValueError` when it names no imported dataclass subclass. A
  dataclass under a declared type it does not inherit from (a `Protocol` it
  satisfies, a `str` field) is sent untagged, as the dict of its fields, and
  reaches the listener as that dict, as in 0.13.2.
- A subclass tag is matched only against subclasses of the declared class
  already imported in the consuming process, never imported by name. A tag
  that matches no imported subclass decodes as the declared class when its
  fields fit that class, logging one WARNING per tag; import the module
  defining the subclass in the consumer (a process worker imports only the
  contracts package and its own module) to keep the subclass type. When the
  fields do not fit, decoding raises `TypeError`. A tag that more than one
  imported subclass carries decodes as the one its module binds under its
  qualname, as a top-level `event_type` resolves: after a redefinition or an
  `importlib.reload`, the newest class, even for a payload an older one
  wrote. A class `@dataclass(slots=True)` replaced is never built:
  `@dataclass(slots=True)` returns a new class and leaves the one it replaced
  among the subclasses, until a gc cycle runs or, on Python before 3.14,
  while a method's zero-arg `super()` keeps it alive, and decode tells the
  two apart by the fields dict they share, with no gc. With none of the
  others bound there, decode runs one garbage collection, which frees any
  that only lingers (a class made again and dropped),
  at most once per set of live classes, so a repeated tag cannot make every
  decode collect; several still alive raise `ValueError` naming the
  candidates, since decoding one could hand back the wrong class. The
  subclass a tag names must pass the check an unlisted `event_type` does,
  with `allowed_event_types` or without: `@dataclass` decorated it itself, or
  it or a base is marked `@event`. Any other raises `TypeError` before any of
  its code runs. `serialize` refuses such a value under a declared dataclass
  with `TypeError` in every container, an abstract collection and a
  `TypedDict` included, where decode would otherwise hand the listener the
  tagged dict (the upgrade notes list it; decorate the subclass
  `@dataclass`), and sends one under a
  declared class that is not a dataclass untagged, as 0.13.2 did, so it
  reaches the listener as the dict of its fields.
  Serializing a value that is only a virtual subclass of the declared class
  (registered with an ABC, or accepted by an `__instancecheck__` override)
  raises `TypeError`, since no consumer could decode its tag.
- In a union field, a tag that matches no member and no member's imported
  subclass decodes against the union's single dataclass member the same way;
  with no dataclass member, or more than one, it raises `ValueError`. A tagged
  value in a union never reaches the listener as the raw tagged dict: its
  reconstruction errors propagate.
<<<<<<< HEAD
- An `Optional[X]` field decodes exactly like an `X` field, `X` an alias of a
  union too, whose value carries the tag of the union member holding it, as
  under the union written out: a value that does
  not decode, such as an Enum value or a nested field the consumer's version
  of the class does not know, raises instead of reaching the listener in its
  JSON form. The one exception, kept from 0.13.2, is a string an
  `Optional[int]` or `Optional[float]` field cannot parse: it reaches the
  listener unchanged. An untagged value in a multi-member union (a scalar in
  an abstract collection, any item of one that 0.13.2 wrote, or any value in a
  row written without union tags) decodes as the first member it decodes to
  with no string parsed into a number or `bool` (so `int | str` keeps `"7"` a
  string), else as the first member that decodes it, and raises when none
  does. Decode finds that member before it builds any object (picking can
  still run a class hook such as an Enum's `_missing_`), then builds the
  value once, as that member, so each object is built once and the class's
  `__init__` and `__post_init__` get values no other object got. When that
  member's own code refuses the value (raises `ValueError`, `TypeError` or
  `ArithmeticError`), that is the value's error, and no other member is
  tried, where 0.13.2 built the next one: an abstract collection or
  `TypedDict` holding the value reaches the listener as its parsed JSON, with
  a WARNING logged once per annotation per process, naming the annotation,
  and anywhere else (a row stored before 0.9.0, which wrote no union tags, or
  one any other writer left them out of) the error propagates and the
  consumer dead-letters the row. A dataclass this release wrote is told apart
  from another with the same fields by its tag, in every container.
- A `date` field holding a `datetime` (a `datetime` is a `date`) decodes as
  that `datetime`. An Enum member whose value JSON lacks (a tuple, a
  `Decimal`) is stored in that value's JSON form and decodes back to the
  member.
- A `datetime` or `date` string with hour 24 (`"2024-05-06T24:00:00"`) is no
  time of day on any Python version: decode raises `ValueError` on it, where
  Python 3.14's `fromisoformat` alone would read the next midnight, as the
  outbox reads its own timestamps. So `serialize` refuses one in a
  `datetime` or `date` field, and a key of a `dict[datetime | str, X]` keeps
  it as its string. A `datetime` value is never written with hour 24.
- A payload that does not decode raises an error naming the event type and the
  field (`cannot decode field 'total' of myapp.contracts.OrderPaid as Decimal:
  ...`), which an outbox row or a database dead letter keeps as its last error.
- An event that is not a dataclass is stored as its instance attributes and
  rebuilt as `cls(**attributes)`, so `serialize` raises `TypeError` when its
  `__init__` would not accept them by name: an attribute `__init__` does not
  take, or a required parameter it does not store. An event whose `__init__`
  takes `**kwargs`, such as a pydantic model, is sent without that check, as is
  one whose class defines `__new__`. A pydantic model with field aliases
  therefore needs `populate_by_name` or `validate_by_name`: without either it is
  sent, and decoding it raises.
- Scalar fields decode as in 0.13.2: an `int`, `float` or `bool` field
  parses a string (`"7"`, `"1.5"`, `"true"`), an `int` field takes a float or
  decimal string equal to an int (`2.0`, `"5.00"`, from a `Decimal`
  published into it), and an int-valued Enum field parses its member's value
  from a string. A `Decimal` in a `float` field therefore decodes as that
  `float`, and one equal to an int in an `int` field as that `int`.
- A value of another type than its annotation is sent in its JSON form and
  decodes as that annotation's type where decode can convert it (`"paid"` in
  an Enum field as the member, a `date` in a `datetime` field as midnight).
  Where the annotation's decode would reject it and so fail every consumer
  (`Decimal("1.5")` or `"abc"` in an `int` field, a non-member in an Enum
  field, an unparseable string or a dict in a `datetime`, `date`, `UUID`,
  `Decimal`, `int` or `float` field, an int, list or bool in a `UUID` field,
  a dataclass or dict whose fields its declared dataclass does not take, a
  dict key a key type that is no union would not parse back), `serialize` raises
  `TypeError` instead, whatever error the decode would raise, naming the
  event type and the nearest field. That holds in an `Optional[X]` field and
  in an abstract collection that names no class but Enums and plain types
  too, where 0.13.2 sent such a value and its consumers delivered it (the
  upgrade notes list these). Inside any other abstract collection or a
  `TypedDict`, which deliver such a value as parsed JSON, in an `Optional[int]` or
  `Optional[float]` field, and under `Any`, `object` or no annotation (at any
  depth) or in a dict under an annotated class that is not a dataclass, which
  decode hands over as is, it is sent as before.
- An event that nests lists and dicts more than 200 deep, the event's own
  dict counted, makes `serialize` raise `TypeError` naming the event type and
  the field. One 200 deep takes at most about 610 frames to encode or decode,
  so a consumer decodes the deepest event `serialize` writes with 350 of the
  default 1,000 frames used already, on any Python version and in a process
  meeting its classes first. Decode sets no such limit: a row an older
  release wrote deeper decodes while the stack lasts, and raises
  `RecursionError` past it.
- A `serialize` or `deserialize` that a class's own code calls while a
  `deserialize` runs (from a `__post_init__`, say) shares that decode's
  state: it can refuse a value it writes anywhere else or write one it
  refuses anywhere else, give a list changed since an earlier call there a
  union tag it no longer fits, or leave `"7"` a string under `int`. Call them
  from listeners, not from an event's own code.
- A dict key, which JSON always writes as a string, decodes by the key
  annotation: `int`, `float` and `bool` keys parse back, a union key takes
  the first member that decodes it (so a key changes type where an earlier
  member takes its string: the `str` key `"1"` of a `dict[int | str, X]`
  decodes as the `int` `1`, and the `int` key `1` of a `dict[str | int, X]`
  as the `str` `"1"`, as in 0.13.2), and the `"null"` a `None` key becomes
  decodes back to `None` when the key type is optional and no other member
  takes it. An `Optional[str]` key cannot tell the two apart and keeps the
  string `"null"`. A key no member of a union or `Optional` key type decodes
  is sent and reaches the listener as its string, as in 0.13.2 (`"abc"` or
  `1.5` in a `dict[Optional[int], X]`, `"bogus"` in a `dict[UUID | int, X]`).
- Two dict keys that would arrive as one make `serialize` raise `TypeError`
  naming both, the event type and the nearest field: two JSON writes as one
  string (a `UUID` and its string, an Enum member and its value, a `date` and
  its ISO string, two float `NaN` keys, each written `"NaN"`), at any depth
  and under any annotation, and two the key annotation decodes as one key
  (`"07"` and `"7"` in a `dict[int, X]`, a dashed and an undashed UUID
  string in a `dict[UUID, X]`, `"01"` and `"1"` in a `dict[int | str, X]`)
  wherever decode reads the key annotation: in any abstract collection,
  whatever class it names, and in a `TypedDict` too, though decode delivers
  such a stored value there as parsed JSON (above), as it does where a
  union holds the dict and no member decodes it. Only under `Any`,
  `object` or no annotation, or in a dict under an annotated class that is
  neither a dataclass nor a `TypedDict`, which decode hands over as is, is
  it sent. 0.13.2 sent
  such a dict, except one with a `UUID`, Enum, `date` or `Decimal` key
  directly under `Any` or in a bare `dict` field, which it refused. Two keys
  JSON wrote as one string arrived as one entry, the last. Two the key
  annotation decodes as one arrived as one entry in a concrete `dict` and as
  both, with their string keys, in an abstract collection or a `TypedDict`
  (above).
- Decode never truncates or drops a value: an `int` field holding `1.5`
  decodes as `1.5`, a fixed-length tuple keeps items past its declared
  length, in their JSON form like `Any`, and a concrete `dict` whose keys its
  key annotation decodes as one key raises `ValueError` naming both instead
  of keeping one. Only a stored row that repeats a key in one JSON object,
  which 0.13.2 wrote for two keys JSON writes as one string, loses an entry:
  JSON parsing keeps the last, as in 0.13.2. In a union of members of one class,
  such as `list[int] | list[str]`, the tag names the first member whose items
  the value matches, and a stored value 0.13.2 tagged with another member of
  that class (it always named the first) decodes as the member whose items
  it has without parsing them.
||||||| 4145127
=======
- A tag for a parameterized member holds its `repr`, which Python 3.14 spells
  differently (`Decimal | None` for `Optional[Decimal]`). Each version reads
  the other's spelling, so stored events survive a Python upgrade.
- A stored field the event class does not declare is left out, with one
  WARNING naming it, so a version that is rolled back, or still running during
  a rolling deploy, delivers what the newer one stored. This covers the event's
  own fields only: in a nested value an unknown field raises `TypeError`, since
  it can mean that the value belongs to another member of a union. An event
  class whose `__init__` takes `**kwargs` receives the field.
- An event that cannot be decoded raises `TypeError` or `ValueError` naming the
  event type and the path to the field. Payloads stored by 0.11 and later stay
  readable.
>>>>>>> 26ac8f8

**`Broker`** — external message broker (producer side):
```
async publish(target: str, payload: bytes, headers: dict[str, str] | None) -> None
async close() -> None
```
A broker may add `async subscriber_groups(targets: list[str]) -> dict[str, set[str]]`,
the consumer groups subscribed to each target. A worker then sends an event it
listens to itself as soon as somebody else subscribes to it. Without the method
a worker that hosts one module keeps every such event in memory and logs a
WARNING, because the plugin's consumer may not skip copies (see `Consumer`).

**`Consumer`** — cross-process consumer (the broker's consumer half):
```
async start() -> None
async stop() -> None
```
One `Consumer` wins per scheme, mirroring `Broker`. In process-per-module
topology each worker builds one from a `ConsumerSpec` (via the factory
registered by `modulith_register_consumers`) and only start()/stop()s it — the
consumer owns its own poll/claim/ack loop and dispatches to the local bus.
Delivery is at-least-once, so the listeners it feeds must be idempotent.
An event sent to the broker also reaches the group of the module that published
it, whose listeners already ran in the publishing process. So a consumer
acknowledges, without delivering it, a message whose `publisher_module` header,
a comma-separated list, holds its own module package
(`<MODULITH_APP_PACKAGE>.<spec.module_name>`). It delivers one without the header.

**`HealthAwareConsumer`** — optional capability layered on `Consumer`:
```
health() -> ConsumerHealth   # ready: bool, status, detail
```
A consumer that implements `health()` drives the worker's `/health` endpoint,
which answers 503 while the consumer reports not ready. For one that does not,
the endpoint answers 200 with `status: "unknown"` and a warning, so a readiness
probe cannot see that consumer's failures.

### 4.3 The Broker Dispatch Registry

`BrokerRegistry` in `modulith/brokers.py`. URI-scheme dispatch:

- `register(scheme: str, broker: Broker)` — fails loudly on duplicate
- `unregister(scheme: str)` — no-op if absent
- `get(scheme: str) -> Broker` — raises `UnknownBrokerError` with helpful message
- `publish(target: str, payload: bytes, headers)` — splits on first colon, routes by scheme
- `close_all()` — shutdown cleanup, swallows individual failures
- `schemes()` — diagnostics

Targets follow `scheme:destination` format. Destination may contain colons (e.g. AMQP `exchange:routing.key` works because we split on the first colon only).

### 4.4 The Plugin Manager

`create_plugin_manager()` in `modulith/manager.py`. Built around pluggy:

- Registers hookspecs from `modulith.hooks`
- Loads built-in plugins from `BUILTIN_PLUGINS` tuple
- Discovers third-party plugins via `modulith` entry point group
- Accepts `extra_plugins`, `disable`, `load_entrypoints`, `load_builtins` for test control

Built-ins load through the same path as third-party plugins. Disabling and replacing a built-in is one line:

```python
pm = create_plugin_manager(
    disable=["modulith.builtin.verifier"],
    extra_plugins=[my_custom_verifier],
)
```

---

## Part V — User-Facing API

### 5.1 The Four Names That Matter

```python
from modulith import event, listener, publish, configure
```

**`@event`** — marks a class as a domain event. Sets `__modulith_event__ = True`. Beyond that, an event is a regular class (typically a frozen dataclass).

<<<<<<< HEAD
**`@listener`** — registers an async function as an event listener. Event type inferred from the first argument's annotation. Sync functions accepted with a wrapper (see [§5.2](#52-sync-vs-async)). Registration raises `TypeError` for what could never handle an event: an event class or other non-function (`@listener(OrderCreated)`), a generator function (calling it runs none of its body), and a function with a required parameter besides the event, which is all a listener is called with.
||||||| 4145127
**`@listener`** — registers an async function as an event listener. Event type inferred from the first argument's annotation. Sync functions accepted with a wrapper (see [§5.2](#52-sync-vs-async)).
=======
**`@listener`** — registers an async function as an event listener. Event type inferred from the first argument's annotation. Sync functions accepted with a wrapper (see [§5.2](#52-sync-vs-async)). A handler no publish could run is refused with a `TypeError` where it is decorated: an event class passed to the decorator, a method decorated in its class body, a `yield`, a second required parameter, or an annotation that names no single event class (`Any`, `object`, a union, a name imported only under `if TYPE_CHECKING:`).
>>>>>>> 26ac8f8

**`publish(event)`** — async. Dispatches to all registered listeners. A class, `None`, or a builtin value such as a dict that no listener takes raises `TypeError` in place of an event instance; an object of another class that is no dataclass, carries no `@event` and has no listener logs one warning per class.

**`configure(**kwargs)`** — overrides defaults before bootstrap. A key modupy does not know raises `ConfigurationError` at the call. Most users never call it.

Applications adopting the process-per-module topology (Part IX) use a fifth name:

**`@externalized`** — marks an event as *externalized*: always routed to the
configured broker, even when nothing outside the publishing process is known to
consume it. The publishing module's own listeners run once, in the
publishing process: the broker copy names that module in a `publisher_module`
header, and consumers skip its listeners.
`@externalized(target="scheme:destination")` overrides the destination per event; a subclass inherits it unless it names its own. Single-process applications never need it — the four
names above are the complete single-process API. See [§9.2](#92-the-worker-pattern).

### 5.2 Sync vs Async

The `decorators.py` module exposes both:

```python
# Async (default, preferred for new code)
async def create_order():
    await publish(OrderCreated(...))

# Sync (for existing FastAPI sync views, scripts, sync DB code)
def create_order():
    publish_sync(OrderCreated(...))
```

`publish_sync(event, *, timeout=30.0)` blocks until dispatch completes.
The `timeout` (seconds) protects against listener deadlocks: on expiry the
dispatch is cancelled (best-effort) and the call raises `TimeoutError`;
`timeout=None` disables the bound. Calling it from *inside* async code on
the loop's own thread raises `RuntimeError` — use `await publish(event)`
there.

`publish_sync()` detects context:
- **No event loop running on the calling thread** (a plain script, a sync FastAPI view in Starlette's threadpool while the app's loop runs on another thread, or sync code an async listener runs with `asyncio.to_thread`) → dispatches on modupy's own persistent daemon-thread loop and blocks until done. All async listeners reached this way share that loop, so they can share an async client. It never runs on the app's loop, so an async resource tied to the app's loop, such as an `AsyncEngine` the app also uses, raises "attached to a different loop"; recipe 4 in [docs/COOKBOOK.md](docs/COOKBOOK.md) covers the caveat
- **Called from inside a sync listener** → dispatches on a fresh thread with its own loop, so a nested publish does not compete for the executor that is running its caller. The thread ends when the last task the listeners started there does

Sync listeners are accepted:
```python
@listener
def reserve_stock(event: OrderCreated) -> None:  # sync def, not async def
    ...
```
<<<<<<< HEAD
Sync listeners run in the event loop's executor; async listeners run directly.
An awaitable a sync listener returns (a decorator without `functools.wraps`
over an async function) is awaited on the loop.
||||||| 26ac8f8
Sync listeners run in the event loop's executor; async listeners run directly.
=======
Sync listeners run in the event loop's executor, or in one of their own on the persistent loop of `publish_sync()`, where `asyncio.to_thread` calls cannot take their threads; async listeners run directly.
>>>>>>> 081e4a9

Whatever a listener raises is that listener's failure and nothing else's. `SystemExit` (a `sys.exit()`, or a command-line parser that rejects its arguments) becomes a `RuntimeError` naming the listener, because asyncio would let it end the event loop, and with it the server, the worker or the thread behind `publish_sync()`. A sync listener's `StopIteration`, which a future cannot carry on Python 3.11, becomes one too.

The transactional outbox does not pick up a session on its own: a publish is recorded in it only inside a `transaction()` block, or a session bound with `bind_session()`, and dispatch happens after commit via SQLAlchemy's `after_commit` event, for sync sessions as for async ones. [§7.2](#72-sqlalchemy-integration) lists every step to turn the outbox on.

### 5.3 The Contracts Module Pattern

Cross-module event imports create implicit dependencies. The convention solves this:

```
myapp/
├── contracts/                  # ← shared event definitions
│   ├── __init__.py
│   └── events.py              # OrderCreated, InventoryReserved, etc.
├── orders/
│   └── __init__.py            # imports from myapp.contracts
└── inventory/
    └── __init__.py            # imports from myapp.contracts
```

The verifier treats `myapp.contracts` (or whatever name `[tool.modulith].contracts_module` points at) as a sink: everyone may import from it; it may not import from any module. That holds, cycle detection included, when contracts is a single `contracts.py` or a directory without `__init__.py`, shapes discovery does not list as modules. Schema changes there are intentional and visible.

For the distributed case, `contracts` becomes versioned. Today the broker carries an `event_type` header (the fully-qualified class name) that consumers use to resolve and deserialize each message; arbitrary additional headers pass through the generic `headers` dict. A dedicated `schema_version` header is **planned, not yet provided** — until it lands, consumers that need version checks build them on the headers passthrough (and `modulith verify` compares the event classes with a committed record of their fields and fails on a change that stored events cannot survive, see [§8.6](#86-event-schemas)).

### 5.4 The Manifest File

Optional but recommended for production:

```python
# myapp/orders/_manifest.py
from modulith import declare_module
from . import handlers

declare_module(
    publishes=["OrderCreated", "OrderShipped"],
    consumes=["PaymentReceived"],
    listeners=[handlers.on_payment_received],
    owns_tables=["orders", "order_items"],
    declared_dependencies=["payments"],
)
```

The framework reads manifests at startup. If a declared listener wasn't registered (because it lost its `@listener`), startup fails with a clear error and file:line. A field that takes names reads a lone string or an event class as that one name, with a WARNING.

The manifest also drives:
- The documentation generator (canvas content)
- The verifier (declared vs observed dependencies)
- The audit tool (manifest coverage as a readiness signal)

### 5.5 Module Conventions

Default module structure:

```
myapp/
├── __init__.py           # the application package
├── contracts/            # shared event definitions (special)
├── orders/               # a module
│   ├── __init__.py       # public API surface; re-exports `router`
│   ├── _manifest.py      # optional declarative manifest
│   ├── _internal/        # private — not importable by other modules
│   │   ├── persistence.py
│   │   └── domain.py
│   ├── handlers.py       # @listener functions
│   └── api.py            # defines the FastAPI `router`
└── main.py               # FastAPI app; includes each module's router
```

Discovery imports each module *package* (its `__init__.py`), not every submodule: `@listener` functions in `handlers.py` register only if the package imports them (`from . import handlers`) or a `_manifest.py` declares them. `modulith verify` reports a file with listeners that nothing imports ([§8.1](#81-the-default-rules)).

A `tests` or `test` package directly in the application package (`myapp/tests/`) is test code, not a module: discovery neither imports it nor gives it a worker, `modulith verify` does not check it, so it may import any module's API as a `tests/` beside the package may, and `modulith audit`, `modulith docs` and `modulith extract` skip it. One that holds a `_manifest.py` or uses `@listener` or `APIRouter` looks like a module under a name discovery skips, so discovery logs one WARNING for it. A `tests/` directory inside a module is part of that module and is checked with it.

A module with routes re-exports its `router` from `__init__.py`, because a module running in its own process serves exactly that `router` under `/<module>`. Nothing mounts `api.py` by itself: in a single process `main.py` includes each router.

Conventions enforced by the verifier:
- Only `myapp.orders.__init__` and explicitly-named submodules are importable from outside
- `myapp.orders._internal.*` is never importable from outside `myapp.orders.*`
- `myapp.orders` may not import from `myapp.inventory._internal.*`
- Cross-module imports of events go through `myapp.contracts.*`

---

## Part VI — Runtime Architecture

### 6.1 Lazy Bootstrap

The runtime does no work on `import modulith`. The first `publish()`, or an explicit `bootstrap()`, triggers bootstrap, which runs once. `@listener` registration only queues the listener until then, and `configure()` must run before bootstrap resolves the configuration: afterwards it raises `ConfigurationError`. The application package is imported just before that, so a `configure()` call at the top of its `__init__.py` counts in every process; what the process configured itself wins over it. With `auto_discover` off the package is not imported.

Bootstrap sequence (in `Runtime._bootstrap()`):
1. Find the application package (configured, or auto-detected) and import it when `auto_discover` is on
2. Load configuration (pyproject + env + overrides)
3. Create plugin manager, load built-ins and entry points, skipping plugins disabled with `configure(disable_plugins=[...])`
4. Create event bus (in-memory by default), kept local until bootstrap succeeds
5. Create the broker and consumer registries and run the `modulith_register_brokers` and `modulith_register_consumers` hooks
6. Run module discovery hook (default: walk subpackages) when `auto_discover` is on; importing the modules queues their `@listener` functions
7. Flush the queued listeners into the bus
8. Verify manifests when `verify_manifests` is on
9. Run the boundary scan when `strict_boundaries` is on, failing on any violation
10. Fire `modulith_after_module_load` for each module
11. Bind the outbox store built from `outbox_url`, when one is configured and `auto_discover` is on
12. Commit point: install the bus, registries and modules on the runtime, log the friendly startup banner, mark complete; subsequent calls take the fast path

### 6.2 The Singleton Pattern

A module-level `_runtime: Runtime` instance lives in `modulith/runtime.py`. Decorators and `publish()` reach through it. Double-checked locking guards bootstrap against concurrent first-uses. After bootstrap, the bootstrapped flag is read without locking.

**Critical correctness rule:** `register_listener()` gates on whether the event bus has been **published**, not on whether bootstrap is **complete**. During discovery, modules are imported, which fires their `@listener` decorators. The bus is built locally and published only at the commit point, so listeners registered until then queue and are flushed into it in registration order. Registration and the commit point, which drains the queue one last time, run under one small lock, so no listener lands in a queue that was already flushed. That lock is never held while application code or a hook runs, and a bootstrap holds a separate one: another thread importing a module can always register its listeners, even while the bootstrap waits for that import. The one call that cannot be served, a `publish()` or `bootstrap()` made by a module whose import another thread's bootstrap is waiting for, raises `ConfigurationError` naming the module. A failed bootstrap leaves the runtime as it was before the attempt, so it can be retried. The queue keeps every listener except those of a module whose import failed, which the retry registers again when it re-imports the module.

### 6.3 Configuration Resolution

In `modulith/config.py`. Resolution order (highest priority first):

1. Explicit kwargs to `load_configuration()` / `configure()`
2. `MODULITH_*` environment variables
3. `[tool.modulith]` section in pyproject.toml
4. Hardcoded defaults

<<<<<<< HEAD
The pyproject.toml read is the nearest one walking up from the working directory; the CLI also puts its directory on `sys.path`. Because that file names the package to import, one found above the working directory is refused with `ConfigurationError` (on POSIX) when it is less protected than the working directory itself. Whoever owns the working directory, or can write to it by its mode bits, already controls the code being run, so the same user owning or writing the file above adds nothing. The rule: the file, every symlink on the way to it, and the directory holding each of those must be owned by the current user, root or the working directory's owner; and no other user may write to the file or to those directories, whether through the mode bits or a Linux POSIX ACL entry, except through the current user's own group or a group the working directory is writable by. A directory with the sticky bit (like `/tmp`) passes. When every user can write to the working directory itself, nothing is refused. So a project bind-mounted into a container from another user (run as root, in a subdirectory), a CI clone and a mounted drive whose every directory is `0777` load, while another user's file above a directory the current user owns, a symlink a third user made, and other users' files above a working directory whose sticky bit protects its entries, such as `/tmp`, are refused. Whether the owner of a file belongs to the working directory's group is not looked up, and other ACL systems (NFSv4 ACLs, macOS ACLs) are not read. The bytes parsed are those of the file checked. A root process gets no exemption, since the file's owner would otherwise choose the code root runs: in a directory of root's own inside a project another user owns, the message says to run modulith as that owner (`--user <uid>:<gid>` in a container), or, when the directories and files belong to several users, as the owner of the first such directory once that user owns the rest. It offers making root own the symlinks and file only when none of the directories belongs to another user, so root is never told to own another user's directory. The message names every change the checks need at once (each symlink, file or directory to take over, and each file or directory to `chmod go-w`, judged as the checks will judge it for the user the message says to run modulith as, whose group is the one a group-writable entry may have), so following it meets no second refusal. The working directory's own file is always trusted. `--help` and `--version` work under an untrusted file, whose directory never goes on `sys.path`.

Every *scalar* `Configuration` field has a `MODULITH_<KEY>` env var equivalent: `MODULITH_PACKAGE`, `MODULITH_CONTRACTS_MODULE`, `MODULITH_OUTBOX`, `MODULITH_OUTBOX_URL`, `MODULITH_TOPOLOGY`, `MODULITH_BROKER`, `MODULITH_SUBSCRIPTION_SOURCE`, `MODULITH_ACTUATOR_MODE`, `MODULITH_WORKER_PORT_BASE` (an integer), `MODULITH_WORKER_LIVENESS_TIMEOUT_SECONDS` (a number of seconds), `MODULITH_PRODUCTION`, `MODULITH_AUTO_DISCOVER`, `MODULITH_OBSERVABILITY`, `MODULITH_VERIFY_MANIFESTS`, `MODULITH_STRICT_BOUNDARIES`. Booleans accept `1`/`true`/`yes` and `0`/`false`/`no` (case-insensitive); any other non-empty value raises `ConfigurationError`. The dict-typed fields (`outbox_options`, `broker_options`, `workers`, `subscriptions`) have **no generic** env var — they come from the `[tool.modulith.*]` subtables in pyproject.toml, listed below. Adapter-specific env vars are separate contracts: SHM and database options use `MODULITH_BROKER_<KEY>`, Redis Streams reads `REDIS_URL`, `MODULITH_STREAM_PREFIX` and `MODULITH_STREAM_MAXLEN` (falling back to `MODULITH_BROKER_URL`, `MODULITH_BROKER_STREAM_PREFIX` and `MODULITH_BROKER_MAX_STREAM_LEN`), `MODULITH_BROKER_DLQ_MAX_STREAM_LEN`, `MODULITH_BROKER_MAX_PAYLOAD_BYTES`, `MODULITH_BROKER_RETRY_BACKOFF_BASE_SECONDS` and `MODULITH_BROKER_RETRY_BACKOFF_CAP_SECONDS`, and the packaged alembic runner reads `MODULITH_DB_URL`.
||||||| 4145127
Every *scalar* `Configuration` field has a `MODULITH_<KEY>` env var equivalent: `MODULITH_PACKAGE`, `MODULITH_CONTRACTS_MODULE`, `MODULITH_OUTBOX`, `MODULITH_OUTBOX_URL`, `MODULITH_TOPOLOGY`, `MODULITH_BROKER`, `MODULITH_SUBSCRIPTION_SOURCE`, `MODULITH_ACTUATOR_MODE`, `MODULITH_WORKER_PORT_BASE` (an integer), `MODULITH_WORKER_LIVENESS_TIMEOUT_SECONDS` (a number of seconds), `MODULITH_PRODUCTION`, `MODULITH_AUTO_DISCOVER`, `MODULITH_OBSERVABILITY`, `MODULITH_VERIFY_MANIFESTS`, `MODULITH_STRICT_BOUNDARIES`. Booleans accept `1`/`true`/`yes` and `0`/`false`/`no` (case-insensitive); any other non-empty value raises `ConfigurationError`. The dict-typed fields (`outbox_options`, `broker_options`, `workers`, `subscriptions`) have **no generic** env var — they come from the `[tool.modulith.*]` subtables in pyproject.toml, listed below. Adapter-specific env vars are separate contracts: SHM and database options use `MODULITH_BROKER_<KEY>`, Redis Streams reads `REDIS_URL`, `MODULITH_STREAM_PREFIX`, `MODULITH_STREAM_MAXLEN`, `MODULITH_BROKER_DLQ_MAX_STREAM_LEN`, and `MODULITH_BROKER_MAX_PAYLOAD_BYTES`, and the packaged alembic runner reads `MODULITH_DB_URL`.
=======
Every *scalar* `Configuration` field has a `MODULITH_<KEY>` env var equivalent: `MODULITH_PACKAGE`, `MODULITH_CONTRACTS_MODULE`, `MODULITH_OUTBOX`, `MODULITH_OUTBOX_URL`, `MODULITH_TOPOLOGY`, `MODULITH_BROKER`, `MODULITH_SUBSCRIPTION_SOURCE`, `MODULITH_ACTUATOR_MODE`, `MODULITH_WORKER_PORT_BASE` (an integer), `MODULITH_WORKER_LIVENESS_TIMEOUT_SECONDS` (a number of seconds), `MODULITH_PRODUCTION`, `MODULITH_AUTO_DISCOVER`, `MODULITH_OBSERVABILITY`, `MODULITH_VERIFY_MANIFESTS`, `MODULITH_STRICT_BOUNDARIES`. Booleans accept `1`/`true`/`yes` and `0`/`false`/`no` (case-insensitive); any other non-empty value raises `ConfigurationError`. The list and dict-typed fields (`own_process`, `outbox_options`, `broker_options`, `workers`, `subscriptions`) have **no generic** env var — they come from pyproject.toml, the tables from the `[tool.modulith.*]` subtables listed below. Adapter-specific env vars are separate contracts: SHM and database options use `MODULITH_BROKER_<KEY>`, Redis Streams reads `REDIS_URL`, `MODULITH_STREAM_PREFIX`, `MODULITH_STREAM_MAXLEN`, `MODULITH_BROKER_DLQ_MAX_STREAM_LEN`, and `MODULITH_BROKER_MAX_PAYLOAD_BYTES`, and the packaged alembic runner reads `MODULITH_DB_URL`.
>>>>>>> 26ac8f8

Each subtable fills one `Configuration` field:

| Subtable | Field | Holds |
|---|---|---|
| `[tool.modulith.outbox_options]` | `outbox_options` | outbox tuning ([§7.3](#73-completion-modes)); the legacy spelling `[tool.modulith.outbox]` is rejected |
| `[tool.modulith.broker_options]`, or its alias `[tool.modulith.broker]` | `broker_options` | broker connection settings ([§10.2](#102-redis-streams-broker), [§10.2a](#102a-durable-local-shm-broker)); writing both spellings raises `ConfigurationError` |
| `[tool.modulith.workers]` | `workers` | worker count per module ([§9.5](#95-topology-configuration)) |
| `[tool.modulith.subscriptions]` | `subscriptions` | broker targets per module, read when `subscription_source = "config"` |
| `[tool.modulith.verify]` | `verify_disabled_rules` | only `disabled_rules` is read ([§8.3](#83-ratcheting-mode)); any other key is ignored, with a WARNING |

A subtable spelled close to a real one (`worker` for `workers`) raises with a suggestion, and any other unrecognised subtable is ignored.

<<<<<<< HEAD
Validation happens before construction. Unknown keys raise `ConfigurationError` with the list of valid keys (catches typos). The same holds for `broker_options` keys written for a built-in broker (`database`, `shm`, `redis-streams`): a key none of the three reads raises. A key that only another of them reads is ignored, with one WARNING per process naming the brokers that read it, so one table can hold the options of the broker a laptop runs and of the one production runs; an option of the running broker, or of the one `pyproject.toml` or `configure()` arguments name (the options' own source first), is not reported. The suggestion for a misspelled key names only an option the named broker reads; when neither source names a broker, for instance because `MODULITH_BROKER` names it or the topology and URL infer it, it may name any built-in broker's option and says which brokers read it. A third-party broker's options are passed through unchecked. While a built-in broker runs, a non-blank `MODULITH_BROKER_<NAME>` environment variable spelled close to an option that broker reads from the environment (Redis reads only `url`, `stream_prefix`, `max_stream_len`, `dlq_max_stream_len`, `max_payload_bytes` and the two `retry_backoff_*` options there), and not closer to another built-in broker's, raises with a suggestion. The name of any built-in broker's option is accepted, because `modulith run` forwards the resolved options to workers under these names, and any other name is ignored. `consumer_group`, as a `broker_options` key or `MODULITH_BROKER_CONSUMER_GROUP`, raises saying 0.11.0 removed it. `modulith run` checks before it starts any worker, and its workers do not check again: they inherit the environment it checked, plus a `MODULITH_BROKER_<KEY>` it made from every `broker_options` key, a third-party broker's included. Production mode + default memory outbox raises (forces explicit opt-in for unsafe defaults). Process topology defaults to local `shm`; an URL/DSN without an explicit broker selects `database`. Explicit `shm` accepts filesystem paths only and rejects DSNs and SQLAlchemy/network URLs. SQL schema names must be portable unquoted identifiers at every entry point: loaded configuration, broker environment overrides, direct `DatabaseBroker` construction, `MODULITH_DB_SCHEMA`, and Alembic `-x schema=...`.

Connection URLs are checked as their driver reads them, because the driver's errors quote what it took for the host, port or path. `outbox_url` (or `MODULITH_OUTBOX_URL`), the database broker's URL or DSN (`MODULITH_BROKER_URL`, `MODULITH_BROKER_DSN`, `broker_options.url` or `.dsn`) and `modulith migrate --url` are split by SQLAlchemy's own parser and raise `ConfigurationError` when it reads a host or a password and an `@` follows the user name and password it reads, which end at a `:` or `/` and at the first `@`, or follows the scheme when it reads no user name. A user name with neither a password nor a host, as in a socket URL (`app@/db?host=/run/pg&application_name=me@box`), passes with an `@` in its database name or query: no reading puts a secret in a host SQLAlchemy does not read. Without a password, SQLAlchemy reads the host's port, path or query up to a later `@` as one, and the host with its query or fragment as the user name, so these also raise: a raw `?` in a database password with an `=` after it, in the password or in the host or database name read after it; a password whose text before its first `/` or `?` is digits or empty; and a raw `?`, `#` or `[` in a user name. A Redis Streams broker URL (`REDIS_URL`, `MODULITH_BROKER_URL` or `broker_options.url`) is split by urllib, as redis-py splits it, and raises for an `@` after the first `/`, `?` or `#`, where urllib ends them. Either kind also raises when the text its driver reads as the port is not a number, as a password written without `@host` after it is; SQLAlchemy cannot read an empty port either. The message names the setting, never the URL, and says what to change. Any other raw `/`, `?`, `#` or space in a database password and a raw `@` in a user name, or in a Redis password, pass: their driver reads them whole. So one misread passes: with no password, a port that is not a number followed by a path, or by a bare word after `?`, holding an `@` (`h:${DB_PORT}/d@b`, `h:${DB_PORT}?x@b`) reads as user `h`, a password and host `b`, as a password holding a `/` or `?` does (`app:x/TOPSECRET@db`, `app:p?q@db`), and nothing in the URL tells the two apart; its driver then names host `b`, and no part of a password or of an option's value shows, since an `=` between that `?` and the host raises. Write an `@` after the host, in a database name or a query value, as `%40`, and a `?` in a database password that raises as `%3F`; modupy decodes a database name on SQLAlchemy 2.0 as 2.1 does, so `%40` there is an `@` on both, and a literal `%` in a database name or SQLite path is written `%25` on both. In URI mode SQLite decodes a `file:` path once more, up to its first raw `?` or `#`, so a literal `%` there is written `%2525`, a `?` `%253F` and a `#` `%2523`. Every engine modupy builds from a SQLite URL raises `ConfigurationError` when the decoded path names no file while the path as written names one, since SQLite would create the decoded one empty, and logs a WARNING naming both files, once per process, when both exist, and raises it for a `%00`, which decodes to a null byte no SQLite driver accepts in a file name; in URI mode, as SQLAlchemy reads the `uri` value, both are the file SQLite opens. A `DatabaseBroker` or `RedisStreamsBroker` built in code checks its URL the same way, naming the class. A third-party broker's URL is not checked.
||||||| 4145127
Validation happens before construction. Unknown keys raise `ConfigurationError` with the list of valid keys (catches typos). Production mode + default memory outbox raises (forces explicit opt-in for unsafe defaults). Process topology defaults to local `shm`; an URL/DSN without an explicit broker selects `database`. Explicit `shm` accepts filesystem paths only and rejects DSNs and SQLAlchemy/network URLs. SQL schema names must be portable unquoted identifiers at every entry point: loaded configuration, broker environment overrides, direct `DatabaseBroker` construction, `MODULITH_DB_SCHEMA`, and Alembic `-x schema=...`.
=======
A name that changes nothing is reported, never fatal, so an application that starts keeps starting: one WARNING per process, with the nearest valid name, for a `broker_options` key the selected built-in broker does not read, for another key of `[tool.modulith.verify]`, and for a `MODULITH_*` variable that is a near miss of a real one or named after a setting without one. A broker modupy does not ship owns its options, so they are not checked.

Validation happens before construction, and every message ends with the place the value was set (the `pyproject.toml` path, the variable, or `configure()`). Unknown keys raise `ConfigurationError` with the list of valid keys (catches typos). Production mode + default memory outbox raises (forces explicit opt-in for unsafe defaults). Process topology defaults to local `shm`; an URL/DSN without an explicit broker selects `database`. Explicit `shm` accepts filesystem paths only and rejects DSNs and SQLAlchemy/network URLs. SQL schema names must be portable unquoted identifiers at every entry point: loaded configuration, broker environment overrides, direct `DatabaseBroker` construction, `MODULITH_DB_SCHEMA`, and Alembic `-x schema=...`.
>>>>>>> 26ac8f8

The `explicit_keys: frozenset[str]` field tracks which values were set vs defaulted. Used by the production safety check.

### 6.4 Auto-Discovery

In `modulith/discovery.py`. Used only when no source names the package. The first of these that answers wins:

1. **The nearest caller** (`_detect_from_caller_stack`): use `sys._getframe()` to walk back from the modupy bootstrap call, skipping frames inside the `modulith` package, the stdlib and `__main__`. The first frame left names the application, by its top-level package, when it is in a package of the project: not a single file, not a test file (`test_*.py`, `*_test.py`, `conftest.py`, or anything under a top-level `tests` or `*_tests`), and not installed in site-packages. A framework that runs the publish itself, such as starlette for a background task, is therefore never taken for the application.

<<<<<<< HEAD
<<<<<<< HEAD
2. **pyproject.toml** (`_detect_from_pyproject_name`): walk up from cwd looking for `pyproject.toml`, read `[project].name`, and replace hyphens with underscores — the conventional distribution-name → import-package mapping. (This is *not* PEP 503, which governs package-index name normalization and collapses hyphens/dots/underscores to `-`, the opposite direction.) A file without that name is skipped; one above the cwd must be as protected as the cwd, by the same checks as configuration loading ([§6.3](#63-configuration-resolution)), or detection raises `ConfigurationError`.
||||||| 4145127
2. **pyproject.toml** (`_detect_from_pyproject_name`): walk up from cwd looking for `pyproject.toml`, read `[project].name`, and replace hyphens with underscores — the conventional distribution-name → import-package mapping. (This is *not* PEP 503, which governs package-index name normalization and collapses hyphens/dots/underscores to `-`, the opposite direction.)
=======
2. **pyproject.toml** (`_detect_from_pyproject_name`): walk up from cwd looking for `pyproject.toml`, read `[project].name`, and replace hyphens with underscores — the conventional distribution-name → import-package mapping. (This is *not* PEP 503, which governs package-index name normalization and collapses hyphens/dots/underscores to `-`, the opposite direction.) It counts here only when a package of that name can be imported. While tests run, the pytest plugin makes this lookup, and the one for `[tool.modulith]`, start at the test file instead when pytest was started above the project, as in a monorepo.
>>>>>>> 26ac8f8
||||||| 26ac8f8
2. **pyproject.toml** (`_detect_from_pyproject_name`): walk up from cwd looking for `pyproject.toml`, read `[project].name`, and replace hyphens with underscores — the conventional distribution-name → import-package mapping. (This is *not* PEP 503, which governs package-index name normalization and collapses hyphens/dots/underscores to `-`, the opposite direction.) It counts here only when a package of that name can be imported. While tests run, the pytest plugin makes this lookup, and the one for `[tool.modulith]`, start at the test file instead when pytest was started above the project, as in a monorepo.
=======
2. **The nearest caller, installed** in site-packages, when its module, or the function running in it, imports modulith. No web framework does, so it is the application or a library the application publishes through. Its source tells them apart: when no file of it imports `listener`, the first of the next two packages that has one goes before it.
>>>>>>> 081e4a9

3. **pyproject.toml** (`_detect_from_pyproject_name`): walk up from cwd looking for `pyproject.toml`, read `[project].name`, and replace hyphens with underscores — the conventional distribution-name → import-package mapping. (This is *not* PEP 503, which governs package-index name normalization and collapses hyphens/dots/underscores to `-`, the opposite direction.) It counts here only when a package of that name can be imported. While tests run, the pytest plugin makes this lookup, and the one for `[tool.modulith]`, start at the test file instead when pytest was started above the project, as in a monorepo.

4. **The code already seen**: the module that registered the first queued listener, then the one defining the event being published, with the same conditions as the caller.

5. **What is left**: a single-file application, an installed one, a test file, and last the `[project].name` for which no package was found, so the import error names it.

If nothing is found at all, raise `ConfigurationError` with all three escape hatches in the message. A detected package in which no listener was found is logged at WARNING under `topology = "single"`, because every event would then reach nobody. The publish that starts modupy raises the same `ConfigurationError` instead when nothing but its event led to that package: no code of the project made the call, and the project has another name. That is a package of shared event classes, with the modules somewhere else.

### 6.5 The Friendly Banner

Logged at INFO via the `modulith` logger:

```
<<<<<<< HEAD
modulith: detected application package 'myapp'
modulith: discovered 3 module(s): orders, inventory, reports
modulith: outbox=memory, broker=memory, topology=single
modulith: outbox disabled — for durable delivery, set [tool.modulith].outbox = 'postgres' and outbox_url (or MODULITH_OUTBOX_URL), run `modulith migrate`, and wire the session and lifespan as modupy's README section "Never lose an event" shows
modulith: bootstrapped
||||||| 26ac8f8
modulith: detected application package 'myapp'
modulith: discovered 3 module(s): orders, inventory, reports
modulith: outbox=memory, broker=memory, topology=single
modulith: outbox disabled — for durable delivery, set [tool.modulith].outbox = 'postgres' and outbox_url (or MODULITH_OUTBOX_URL), run `modulith migrate`, and wire the session and lifespan as modupy's README section "Never lose an event" shows
modulith: ready
=======
modulith: discovered 3 module(s): inventory, orders, reports
modulith: package=myapp, outbox=memory, broker=memory, topology=single
modulith: outbox disabled: an event published just before a crash is lost. To store events, set outbox = 'postgres' and outbox_url, run `modulith migrate` and wire the session as the README's "Never lose an event" shows
>>>>>>> 081e4a9
```

(The contracts subpackage, when present, is discovered and listed as a module too. [§7.2](#72-sqlalchemy-integration) details each step the outbox line names.)

Three log lines that tell the user exactly what's active and how to change it. A process that `modulith dev` or the supervisor started logs them at DEBUG instead, because the command has printed them already.

The banner goes through the standard `modulith` logger at INFO level — it inherits the application's logging config and is **not** printed directly. Python's root logger surfaces only WARNING+ by default (and uvicorn configures only its own loggers), so the hosting application must enable INFO logging — e.g. `logging.basicConfig(level=logging.INFO)` at startup — for the banner to appear.

---

## Part VII — The Transactional Outbox

This is the technically hardest piece and the one feature users can't easily build themselves. Spring Modulith's Event Publication Registry is the reference implementation; we provide its Python equivalent.

### 7.1 The Problem It Solves

Without an outbox: publish an event inside a DB transaction. Transaction commits. Process crashes before the event reaches its listener. Event is lost. Or: transaction rolls back, but the event was already dispatched. Inconsistent state.

With an outbox: publish writes to a database table in the same transaction as the business work. After commit, a dispatcher picks up the row and delivers to the listener. If the dispatcher crashes mid-delivery, the row stays incomplete, and the first sweep that runs after the dead process's lease expires or its advisory lock's session ends retries it.

![One commit saves the order and one event_publications row per listener; after the commit each listener runs in the background, and a failing one is retried, then dead-lettered](docs/images/outbox.svg)

**Guarantee: at-least-once delivery, transaction-aligned.** Listeners must be idempotent.

### 7.2 SQLAlchemy Integration

**Turning the outbox on.** The outbox is off by default, and `outbox = "postgres"` alone does not make events durable:

1. Install the extra for the store, `modupy[postgres]` (`modupy[database]` for MySQL or SQLite), and `modupy[cli]` for the `modulith` command.
2. Set `outbox = "postgres"` and `outbox_url` (or `MODULITH_OUTBOX_URL`) under `[tool.modulith]`.
3. Run `modulith migrate` to create the tables.
<<<<<<< HEAD
4. Publish inside a session bound with `bind_session`/`unbind_session`, both from `modulith.builtin.outbox`. A `publish()` outside a bound session is delivered directly and saves nothing; the first one in a process logs a WARNING that names its event type.
||||||| 4145127
4. Publish inside a session bound with `bind_session`/`unbind_session`, both from `modulith.builtin.outbox`. A `publish()` outside a bound session is delivered directly and saves nothing.
=======
4. Publish inside `async with transaction(session_maker) as session:`, from `modulith.builtin.outbox` (`with` for a sync sessionmaker). It opens the session, binds it with `bind_session()`, commits at the end of the block and unbinds it. A `publish()` outside a bound session is delivered directly and saves nothing; outside a listener, the first one of each event type logs a WARNING.
>>>>>>> 26ac8f8
5. In the app's lifespan, call `bootstrap()` and `outbox.start()` on startup and `await outbox.shutdown()` on exit.

[README.md](README.md#2-never-lose-an-event), "2. Never lose an event", shows each step in code, and recipe 6 in [docs/COOKBOOK.md](docs/COOKBOOK.md) covers the options.

The Postgres adapter (`modulith/adapters/postgres_outbox.py`) integrates with SQLAlchemy via session events:

```python
# Pseudocode for the integration
@event.listens_for(AsyncSession.sync_session_class, "after_commit")
def _after_commit(session: Session) -> None:
    pending = session.info.pop("_modulith_pending", [])
    for record in pending:
        asyncio.create_task(_dispatch_and_complete(record))
```

When `publish()` is called:
- If a session is bound (by `transaction()` or `bind_session()`), the event is serialized and added as a record in the same session, queued in `session.info["_modulith_pending"]`.
- After commit, the queued records are dispatched.
- If commit fails (rollback), the session pops the pending list and nothing is dispatched. A session that is dropped with publications nobody committed logs a WARNING naming their event types.
- `session.expunge_all()` before a flush also evicts the records. They are added back at the commit, unless changes of the application left the session together with them and are still out of it: then neither is saved, and a WARNING names the event types.

When `publish()` is called outside a transaction context, the bus dispatches directly without persistence (the outbox doesn't apply). On this direct path, an event that routes to a cross-process broker is sent inline (awaited), and a broker publish failure **propagates to the caller** — fail-loud by design: with no outbox row persisted, a swallowed send would lose the event for every remote consumer with zero trace. Callers that need `publish()` decoupled from broker availability use the transactional outbox path (`transaction()` + durable store), where the send happens after commit with retry/dead-letter handling.

### 7.3 Completion Modes

Three modes, selected with `completion_mode`, either as the argument to `outbox.configure()` (`modulith/builtin/outbox.py`) when the application wires the store at startup, or in pyproject.toml when the runtime binds the store from `outbox_url`:

- **`update`** (default) — set `completed_at`. Old records remain for inspection until a maintenance job purges them.
- **`delete`** — remove the row on success. Lower overhead, no historical visibility.
- **`archive`** — copy to `event_publications_archive` table, delete from primary. Best for high-volume systems where you want history without performance impact.

In pyproject.toml, `[tool.modulith.outbox_options]` is the home for outbox tuning. It is `outbox_options` and not `outbox` because `outbox = "postgres"` already uses that key as a scalar, and TOML forbids one key being both a scalar and a table. A legacy `[tool.modulith.outbox]` subtable is rejected with a `ConfigurationError` pointing at the correct spelling, and so is a pyproject.toml that fails to parse.

<<<<<<< HEAD
When the runtime binds the store from `outbox_url`, it validates these keys, applies `sqlite_wal` and `pool_pre_ping` to the engine it builds for that URL, and passes the others to `outbox.configure()`:
||||||| 4145127
When the runtime binds the store from `outbox_url`, it validates these keys and passes them to `outbox.configure()`:
=======
When the runtime binds the store from `outbox_url`, it validates these keys and applies them to the outbox and its engine:
>>>>>>> 26ac8f8

| Key | Default | Meaning |
|---|---|---|
| `completion_mode` | `"update"` | `"update"`, `"delete"` or `"archive"`, as above |
| `claim_strategy` | `"lease"` | how concurrent sweepers coordinate: `"lease"`, `"advisory_lock"` (Postgres only) or `"none"` ([§7.4](#74-the-retry-loop)) |
| `claim_lease_seconds` | 60 | how long a claimed batch belongs to one sweeper; at most 86400 (one day) |
| `claim_batch_size` | 100 | records one sweep takes: claimed under `lease`, read under `advisory_lock` and `none` |
| `dead_letter_after_attempts` | store's own setting, else 10 | attempts before a record is dead-lettered |
| `retry_interval_seconds` | 30 | pause between sweeps |
| `retry_stale_seconds` | 30 | minimum age of a record before the retry loop picks it up |
| `max_retry_backoff_seconds` | 300 | cap on the backoff between attempts at one record |
| `renamed_listeners` | none | table of old listener id to new listener id: records saved for a listener that was since renamed or moved go to the new one ([§7.4](#74-the-retry-loop)) |
| `pool_size`, `max_overflow` | SQLAlchemy's 5 and 10 | connections the engine built from `outbox_url` keeps open, and may add under load |
| `sqlite_wal` | unset | `true` puts a SQLite `outbox_url` database in WAL journal mode; any other database ignores it |
| `pool_pre_ping` | `true` | a PostgreSQL or MySQL `outbox_url` engine tests a pooled connection at checkout and replaces one the server has closed; `false` turns that off; SQLite ignores it |

<<<<<<< HEAD
Any other key in the table is rejected at startup with a `ConfigurationError` that lists the valid keys and suggests the closest one. An application that binds its own store passes the settings other than `sqlite_wal` and `pool_pre_ping` to `outbox.configure(...)` as keyword arguments; those two are not `configure()` parameters but settings of the engine it builds for the store (a `connect` listener running `PRAGMA journal_mode=WAL`, and `create_async_engine(..., pool_pre_ping=...)`).
||||||| 4145127
Any other key in the table is accepted and ignored. An application that binds its own store passes the same settings to `outbox.configure(...)` as keyword arguments.
=======
Any other key in the table is rejected with a `ConfigurationError` that suggests the closest valid one. An application that binds its own store passes the same settings, except the last three, to `outbox.configure(...)` as keyword arguments.
>>>>>>> 26ac8f8

### 7.4 The Retry Loop

A background task started by the outbox plugin sweeps for incomplete publications:

- On startup: one sweep with `older_than=timedelta(0)` over the records a previous process left incomplete. A record the dead process still holds, under a lease or an advisory lock, waits: the first sweep that runs after the lease expires or the lock's session ends retries it. Recovery is immediate, with no grace period for fresh records: under `lease`, a record published just before the sweep claims its batch is delivered behind the older records of that batch, because its own after-commit delivery finds it claimed and leaves it to the sweep. The cost is delay, not loss
<<<<<<< HEAD
- During normal operation: a sweep every `retry_interval_seconds` (30 by default) over records at least `retry_stale_seconds` (30 by default) old, to avoid thrashing fresh events. A sweep that took a full batch of `claim_batch_size` records and delivered at least one of them is followed at once by the next, so a backlog drains without waiting an interval per batch; a batch whose records all failed, or are still waiting on their backoff or a full broker store, waits for the interval
||||||| 4145127
- During normal operation: a sweep every `retry_interval_seconds` (30 by default) over records at least `retry_stale_seconds` (30 by default) old, to avoid thrashing fresh events
=======
- During normal operation: a sweep every `retry_interval_seconds` (30 by default) over records at least `retry_stale_seconds` (30 by default) old, to avoid thrashing fresh events
- After a sweep that found a full batch and delivered, dead-lettered or first tried at least one of its records: another sweep at once, so that a backlog drains at the speed of its listeners instead of one batch per interval
>>>>>>> 26ac8f8

How a sweep finds its records depends on `claim_strategy`:

- **`lease`** (default) — the store claims up to `claim_batch_size` records with `claim_batch`, marking each with the claimant and a lease of `claim_lease_seconds`. The sweeper renews the lease while it dispatches, for at most 10 leases so that a listener that never returns does not hold its record forever, and fences its completion write with the claim token, so a sweeper whose lease has lapsed cannot overwrite a newer claimant's work.
- **`advisory_lock`** — the sweeper reads candidates with `find_incomplete(older_than=...)` and holds a Postgres advisory lock for each dispatch. The store must implement `find_by_id`, which re-reads the row under the lock, and its engine must not use `StaticPool` or `SingletonThreadPool`; `configure()` raises `ConfigurationError` otherwise.
- **`none`** — the sweeper reads candidates with `find_incomplete(older_than=...)` and dispatches them with no coordination. Two sweepers can dispatch the same record, which is why listeners must be idempotent; `outbox.configure()` logs a warning when it is chosen.

A store without the matching capability falls back to the `find_incomplete` path.

<<<<<<< HEAD
<<<<<<< HEAD
Failed dispatches stay incomplete with `attempt_count` incremented and `last_error` set. Retries use exponential backoff capped at the configured max (`max_retry_backoff_seconds`, default 5 minutes); the SQL store leaves records still waiting on their backoff out of the sweep's batch, so they never hold back a record that is due. Once `attempt_count` reaches `dead_letter_after_attempts` (unset by default, which resolves to the store's own setting if it has one, else 10), the record is moved to a dead-letter status (column flag). Rows already at or over a lowered value are dead-lettered at the next sweep. Dead letters are listed by `modulith outbox dead-letter` and `modulith outbox failing`, and `modulith doctor` counts them. The actuator routes (`/_modulith/topology`, `/_modulith/live`, `/_modulith/health`) do not report them.
||||||| 4145127
Failed dispatches stay incomplete with `attempt_count` incremented and `last_error` set. Retries use exponential backoff capped at the configured max (`max_retry_backoff_seconds`, default 5 minutes). Once `attempt_count` reaches `dead_letter_after_attempts` (unset by default, which resolves to the store's own setting if it has one, else 10), the record is moved to a dead-letter status (column flag). Rows already at or over a lowered value are dead-lettered at the next sweep. Dead letters are listed by `modulith outbox dead-letter` and `modulith outbox failing`, and `modulith doctor` counts them. The actuator routes (`/_modulith/topology`, `/_modulith/live`, `/_modulith/health`) do not report them.
=======
Under every strategy a process-per-module worker asks the store only for the records of its own listeners, through the `listeners` keyword of `claim_batch` and `find_incomplete`, so that the backlog of a stopped sibling cannot fill its batches. A store whose method does not name that keyword is not passed it, and may return a page of records the worker has to skip.
||||||| 26ac8f8
Under every strategy a process-per-module worker asks the store only for the records of its own listeners, through the `listeners` keyword of `claim_batch` and `find_incomplete`, so that the backlog of a stopped sibling cannot fill its batches. A store whose method does not name that keyword is not passed it, and may return a page of records the worker has to skip.
=======
Under every strategy a process-per-module worker asks the store only for the records of its own listeners, through the `listeners` keyword of `claim_batch` and `find_incomplete`, so that the backlog of a stopped sibling cannot fill its batches. In the same way every sweep passes `retry_cutoffs`, the latest last attempt that is due again for each attempt count, so that records waiting for their backoff cannot fill a batch while others are due. A store whose method does not name one of these keywords is not passed it, and may return a page of records the sweep has to skip.
>>>>>>> 081e4a9

A record belongs to the process that registers its listener, under the record's own listener id or the one `renamed_listeners` maps it to. A record whose listener nobody registers is charged and dead-lettered like a failure when one process hosts every module. A process-per-module worker cannot tell it from a sibling's, so it never charges it: it leaves the record incomplete, and logs one WARNING per listener when such records have waited `max_retry_backoff_seconds` plus ten retry intervals with no process claiming any.

<<<<<<< HEAD
Failed dispatches stay incomplete with `attempt_count` incremented and `last_error` set to the error's type and message (at most 500 characters), and each logs a WARNING. Retries use exponential backoff capped at the configured max (`max_retry_backoff_seconds`, default 5 minutes). Once `attempt_count` reaches `dead_letter_after_attempts` (unset by default, which resolves to the store's own setting if it has one, else 10), the record is moved to a dead-letter status (column flag). Rows already at or over a lowered value are dead-lettered at the next sweep. Dead letters are listed by `modulith outbox dead-letter` (`modulith outbox failing` lists the records still being retried), and `modulith doctor` counts them. The actuator routes (`/_modulith/topology`, `/_modulith/live`, `/_modulith/health`) do not report them.
>>>>>>> 26ac8f8
||||||| 26ac8f8
Failed dispatches stay incomplete with `attempt_count` incremented and `last_error` set to the error's type and message (at most 500 characters), and each logs a WARNING. Retries use exponential backoff capped at the configured max (`max_retry_backoff_seconds`, default 5 minutes). Once `attempt_count` reaches `dead_letter_after_attempts` (unset by default, which resolves to the store's own setting if it has one, else 10), the record is moved to a dead-letter status (column flag). Rows already at or over a lowered value are dead-lettered at the next sweep. Dead letters are listed by `modulith outbox dead-letter` (`modulith outbox failing` lists the records still being retried), and `modulith doctor` counts them. The actuator routes (`/_modulith/topology`, `/_modulith/live`, `/_modulith/health`) do not report them.
=======
Failed dispatches stay incomplete with `attempt_count` incremented and `last_error` set to the error's type and message (at most 500 characters), and each logs a WARNING that says when the next attempt is at the latest. Retries use exponential backoff capped at the configured max (`max_retry_backoff_seconds`, default 5 minutes). Once `attempt_count` reaches `dead_letter_after_attempts` (unset by default, which resolves to the store's own setting if it has one, else 10), the record is moved to a dead-letter status (column flag). Rows already at or over a lowered value are dead-lettered at the next sweep. Dead letters are listed by `modulith outbox dead-letter` (`modulith outbox failing` lists the records still being retried), and `modulith doctor` counts them. The actuator routes (`/_modulith/topology`, `/_modulith/live`, `/_modulith/health`) do not report them.
>>>>>>> 081e4a9

### 7.5 Maintenance Operations

Exposed via the CLI and as plugin-callable APIs:

<<<<<<< HEAD
- `modulith outbox status` — counts of incomplete, completed, dead-lettered; with the SQL store and `auto_discover` on, also the incomplete records whose listener no module registers as it is imported (`no listener`, per listener id; the command never runs the app's lifespan, so a listener registered there is listed too, with a note). A process-per-module worker never delivers, charges or dead-letters those, and logs a WARNING (at most once a minute) for the ones naming a listener of a module it hosts whose code is gone: the function, or an instance listener's class or method, is not in the module its id names (read from source, without importing it, when the worker never imported that module), or that module's file is gone. A listener whose code still exists may be registered by another module, which then delivers it, so only `status` counts that one, and likewise one whose code cannot be judged without running it, judged in the module its id names only (a dotted path below a package names a submodule's file or a class the package defines, and the code exists when either has it; a namespace package binds nothing but its submodules): a nested function or lambda; a function or class directly in a module with a module-level `__getattr__`; and, in a module read from source, a function or class bound other than by `def` or `class` or that a write can bind (through `globals()`, through `vars()` or `locals()` at module level, or a `setattr`, attribute or `__dict__` write on the module object itself), a name a class binds other than by `def` or `class`, anything in a module that names `exec`, `eval` or `__builtins__`, imports the builtins module, or names `globals`, `vars`, `locals`, `setattr`, `__import__` or `import_module` other than to call it, a module that is not a `.py` source file (a namespace package only when it has no submodule of the name that follows), a file that cannot be read or parsed, a lookup that fails
- `modulith outbox retry <id>` — force retry of a specific publication, ignoring its backoff, under the same claim or advisory lock the sweep takes; a dead-lettered row (by its count against `dead_letter_after_attempts`, or by the SQL store's flag, which outlives a raised one) gets a fresh attempt budget and loses a claim left on it (the store releases the claim of every row a claimed delivery dead-letters), a claim whose lease lapsed or reads as unset is taken over without charging the delivery it cut off, and a row another dispatcher holds is left to it; exit code 1 when the listener fails again, with its error, or when nothing was delivered
- `modulith outbox purge --older-than=30d` — clean up completed records
- `modulith outbox dead-letter` — list dead-lettered events for manual inspection; `--retry-all` resubmits them, counts the delivered and the failed, and exits 1 when any failed again
||||||| 4145127
- `modulith outbox status` — counts of incomplete, completed, dead-lettered
- `modulith outbox retry <id>` — force retry of a specific publication, ignoring its backoff, under the same claim or advisory lock the sweep takes; a dead-lettered row gets a fresh attempt budget, and a row a live peer holds is left to it (exit code 1)
- `modulith outbox purge --older-than=30d` — clean up completed records
- `modulith outbox dead-letter` — list dead-lettered events for manual inspection; `--retry-all` resubmits them
=======
- `modulith outbox status` — counts of incomplete, completed, dead-lettered
- `modulith outbox log [TEXT]` — what happened to the publications of the last 24 hours (`--since`), one line each, the archived ones included: state, listener, attempts and last error. `TEXT` keeps those whose payload, event type or listener contains it, or whose id it is; the database does the search. The payload itself is printed only with `--payload`
- `modulith outbox retry <id>` — force retry of a specific publication, ignoring its backoff, under the same claim or advisory lock the sweep takes; a dead-lettered row gets a fresh attempt budget, and a row a live peer holds is left to it. A lapsed lease holds nothing, so the row of a process that died is delivered. Exit code 1 when the listener failed again or the row was left to its holder
- `modulith outbox purge --older-than=30d` — clean up completed records; `--dry-run` counts them
<<<<<<< HEAD
- `modulith outbox dead-letter` — list dead-lettered events for manual inspection; `--retry-all` resubmits them, prints each one's outcome (delivered, failed again with its error, or not attempted because a peer holds it) and exits 1 when any failed again. `--event` and `--listener` narrow both to a class or dotted name; a module's name selects all its listeners
>>>>>>> 26ac8f8
||||||| 26ac8f8
- `modulith outbox dead-letter` — list dead-lettered events for manual inspection; `--retry-all` resubmits them, prints each one's outcome (delivered, failed again with its error, or not attempted because a peer holds it) and exits 1 when any failed again. `--event` and `--listener` narrow both to a class or dotted name; a module's name selects all its listeners
=======
- `modulith outbox dead-letter` — list dead-lettered events for manual inspection; `--retry-all` resubmits them, prints each one's outcome (delivered, failed again with its error, or not attempted because a peer holds it or retried it first) and exits 1 when any failed again. `--event` and `--listener` narrow both to a class or dotted name; a module's name selects all its listeners
>>>>>>> 081e4a9
- `modulith outbox failing` — list publications that are failing but not yet dead-lettered, with attempts, last error and next retry time

A list prints one line per publication whatever its error holds. `status`, `log`, `dead-letter` and `failing` take `--json`: the counts as one object, the others as `{"publications": [...]}`, whose objects hold `id`, `event_type`, `listener`, `state`, `attempt_count`, `last_error`, `published_at`, `last_attempt_at`, `next_retry_at` and `completed_at`, plus `outcome` for `--retry-all` and `payload` for `log --payload`. `retry`, `purge` and `--retry-all` first name the database they change. A database that cannot be used, or that lacks the tables, ends any of them with one `error:` line and exit code 1.

---

## Part VIII — Boundary Verification

### 8.1 The Default Rules

The built-in verifier in `modulith/builtin/verifier.py` ships these rules:

<<<<<<< HEAD
1. **No cross-module internal imports** — `myapp.orders` cannot import from `myapp.inventory._internal.*`, nor any other `_`-prefixed name of another module; a `__dunder__` name such as `__version__` is not private
2. **No cyclic dependencies** — the module dependency graph must be a DAG
3. **Declared dependencies match observed** — if a manifest declares `declared_dependencies=["payments"]`, only those modules may be imported (when manifest is present)
4. **Events flow through contracts module** — cross-module type imports must come from `myapp.contracts.*`, not from another module's package. A capitalized name the file uses only in annotations is a type import; one it uses at runtime is not, and neither is the class FastAPI calls for a parameter whose dependency is a `Depends()` or `Security()` without a dependency (or with `None`). A parameter is a function's, or a field FastAPI reads as a parameter of a dependency class's `__init__`: a field of a class decorated `@dataclass` (pydantic's, or `dataclasses`' without `init=False`) or with a base that is `NamedTuple`, pydantic's `BaseModel` or a model (the class the base's name holds when the subclass's `class` statement runs, which in a function body is after the module ran, one another file of the app defines too, and a generic model parametrized as `Page[int]`; a base built any other way, such as by a call, is read as no model, and a class decorator as returning the class it decorates, as most do, so a type whose model base a decorator replaces with a plain class is missed), but not a model's private `_name` field nor a dataclass's `field(init=False)`. The field's default there is the one its class's own field helper gives, `dataclasses.field(default=...)` for a `dataclasses` dataclass, `Field(...)` for a model and either for a pydantic dataclass; any other value is the default itself, a pydantic `Field()` on a `dataclasses` dataclass or a `NamedTuple` too. Such a class counts whether or not anything uses it as a dependency, as a function counts whether or not a route registers it. Its dependency is the last of FastAPI's markers, `Depends`, `Security`, `Query`, `Path`, `Header`, `Cookie`, `Body`, `Form`, `File` or `params.Param`, called in place or held by a module-level name (`q = Query()`, `q: object = Query()` or `p = q = Query()`, read as `q` or as `module.q`, in another file of the app too), in the metadata of the parameter's own `Annotated[...]` when that last one is a `Depends` or `Security` (an `Annotated` in its first argument merges into it and a `Union` or `|` of one type, repeated, nested or not, collapses, as Python does; one nested in another type is not the parameter's), or else a `Depends` or `Security` default; a name the module's own code binds more than once (in `try` and `except` too, since which one runs is known only at runtime) may hold a marker but is no class shortcut. FastAPI refuses a route with a marker in the metadata and a `Depends()` or `Security()` default, or a `Query()`-like or pydantic 2 `Field()` default while the metadata's last marker is no `Depends` or `Security` (pydantic.v1's `Field()` is another class, which it ignores), so it calls no class of that parameter, not even the metadata's `Depends(...)`. Beside a `Query()`-like or `Field()` default it accepts, FastAPI also builds a field of the annotated type, so of a class shortcut it calls only a type pydantic takes: verify reads that as a model, so a `dataclasses` or pydantic dataclass or a `NamedTuple` there, which FastAPI calls beside a `Field()` default, is flagged. FastAPI then calls the annotated type, in an annotation quoted as a whole too, and of a subscripted type only a generic model (`Page` in `Page[Item]`): for any other (`Repo[Item]`, `List[Tool]`) it reads the signature `(*args, **kwargs)` as two required query parameters and calls the class only when a request gives both, which verify reads as no call. It calls no `Optional` or union, nor a class quoted inside the annotation, which FastAPI never resolves; a return, module-level or other class-body annotation is never called. Names resolve by scope, as Python's do, whatever the order of statements (on Python 3.14 a model field's annotation that names a marker the scope around the class binds only after the `class` statement finds it unbound when pydantic builds the model, so FastAPI calls no class for it, but verify reads the marker; older Pythons fail at import there): a name a function, class body or comprehension binds is that scope's own, a function's `global` rebinding counts in that function, and elsewhere once the file names the function (by its name, a method by an attribute of that name, any other function by an attribute of that name read on something other than a plain name, which may be the module itself, as in `sys.modules[__name__].reset()`), which may then call it before a route is registered (a call from another file of the app is not seen), and a postponed (`from __future__ import annotations`) or quoted annotation resolves where FastAPI's class reads it: a function parameter's in the function's module globals, as FastAPI reads it, a `dataclasses` dataclass field's there too, a model field's as pydantic reads it, in its class body, then in the names the scope its `class` statement runs in binds itself, then in the module's globals (a name that scope's code reads from a function around it, which pydantic sees too, is read in the module), and a `NamedTuple`'s or pydantic dataclass's never, so FastAPI calls no class for it. FastAPI's markers count imported from `fastapi`, `fastapi.params` or `fastapi.param_functions`, and `dataclass`, `field`, `Field`, `BaseModel` and `NamedTuple` from `dataclasses`, `pydantic`, `pydantic.dataclasses`, `pydantic.fields`, `pydantic.main`, the same modules of `pydantic.v1`, `typing` or `typing_extensions`, a star import or an alias included (`from fastapi.params import *` binds `dataclass` and, from FastAPI 0.163 on, `field`), or re-exported by the app's own code: an import from the file's top-level package, relative or not and star imports included, is followed into the file that binds the name, as Python reads it once that file ran: `from pkg import name` takes what the package holds as `name` (the submodule when it holds none): its own binding unless the first load of its submodule `pkg.name` came after that binding, in the package's code or, when that code never loads the submodule, in the importing file's before the `from`. A load is an import, an `importlib.import_module` or `__import__` of a literal name, or a `from M import x` that finds no other `x` in `M` (this module as its code left it so far, another as its own statements leave it) and so loads the submodule `M.x`; it counts where the module's code runs it, at the top level or in a function that code calls by its name, never in an `if TYPE_CHECKING:` block, with what the code of each module of the app it loads first runs then, before going on, once (a cycle of imports does not run the module again); a load in any other file is not counted, even one whose code surely ran before. A star import takes the names a literal `__all__` lists (a list or tuple of strings assigned, `+=`, `.append` or `.extend` at the top level, a list sorted or reversed there in place too, and read anywhere, as `__all__[0]`, `.count` or `.index`; a submodule too) or else every name the module holds when the star runs without a leading `_` (not one its top-level `del` removes last, and for a package a submodule it or the importing file, as above, loaded before the star too), and rebinds an import before it, though a name that leads only back into the importing module, through a cycle of imports, keeps what that module held; a name a `del` of the module may or may not remove (one in an `if`, a `try` or a loop) it binds or not, which verify reads only where both ways lead to the same binding, and as unknown elsewhere. Which names an `__all__` built or changed any other way lists, by any other statement of the module's code (in an `if`, a `try`, a loop or a class body too) or of a function the file names (as for `global` above), only running it tells, so verify keeps the binding before such a star, and takes the module's only when nothing is bound before it. An import that leads back, through a cycle of imports, to the name it binds (`class Base(BaseModel)` or `from fastapi import Depends`, then `from .b import Base` or `Depends` where `b` imports it back) binds what the name held before it when Python imports that file first, and fails with an `ImportError` when it imports `b` first; verify reads such a name as no model or marker, which flags the type. A lookup's answer is the same whichever module or route verify reads first. Lookups follow up to 100 of the app's files one inside another, besides the file being checked, through imports, model bases and marker variables alike, however they mix (a model base, or a marker variable's call, read in a file that re-exports led to is as deep as those re-exports took it); past that, verify logs a warning and reads the name as no marker, helper or model, which flags the type. The loads a module's code runs count through any number of files. A name one scope binds both by an import and otherwise (a `def`, a class, an assignment or bare annotation, a `for` or `with` target, `del`, a `:=`, an `except ... as` or a `match` capture, even one that may never run, since whether it runs is known only at runtime) is not the import's (save in a star of a module whose `del` may not run, as above), and a re-export by another library is not recognized.
5. **Module data ownership** — when manifests declare `owns_tables=[...]`, a `Table(...)` definition, a `__tablename__` assignment or a `ForeignKey("table.col")` string literal that names a table another module owns is flagged, as is a table that two manifests both claim; a module with a non-empty `owns_tables` also gets a warning for any table it defines but omits from that list, so the manifest stays a complete inventory. The check is best-effort and reports warnings only ([§8.2](#82-the-ast-based-verifier))
6. **Contracts is a sink** — every module may import from the contracts module, and the contracts module may not import any application module
||||||| 4145127
1. **No cross-module internal imports** — `myapp.orders` cannot import from `myapp.inventory._internal.*`
2. **No cyclic dependencies** — the module dependency graph must be a DAG
3. **Declared dependencies match observed** — if a manifest declares `declared_dependencies=["payments"]`, only those modules may be imported (when manifest is present)
4. **Events flow through contracts module** — cross-module type imports must come from `myapp.contracts.*`, not from another module's package
5. **Module data ownership** — when manifests declare `owns_tables=[...]`, a `Table(...)` definition, a `__tablename__` assignment or a `ForeignKey("table.col")` string literal that names a table another module owns is flagged, as is a table that two manifests both claim; a module with a non-empty `owns_tables` also gets a warning for any table it defines but omits from that list, so the manifest stays a complete inventory. The check is best-effort and reports warnings only ([§8.2](#82-the-ast-based-verifier))
6. **Contracts is a sink** — every module may import from the contracts module, and the contracts module may not import any application module
=======
1. **No cross-module internal imports** (`no-internal-imports`) — `myapp.orders` cannot import from `myapp.inventory._internal.*`, nor import a `_name` from any file of `myapp.inventory`, nor read one off a module object (`from myapp import inventory`, then `inventory._rows`). Gettext's `_` and names such as `__version__` are not private
2. **No cyclic dependencies** (`no-cyclic-dependency`) — the module dependency graph must be a DAG. The report lists every import inside the cycle with its file and line. An import that never runs, under `if TYPE_CHECKING:` or in the `else` of its negation, closes no cycle
3. **Declared dependencies match observed** (`undeclared-dependency`) — if a manifest declares `declared_dependencies=["payments"]`, only those modules may be imported (when manifest is present). A declared name that is no module is a warning
4. **Events flow through contracts module** (`use-contracts`) — cross-module type imports must come from `myapp.contracts.*`, not from another module's package
5. **Module data ownership** (`data-ownership`) — when manifests declare `owns_tables=[...]`, a `Table(...)` definition, a `__tablename__` assignment or a `ForeignKey("table.col")` string literal that names a table another module owns is flagged, as is a table that two manifests both claim; a module with a non-empty `owns_tables` also gets a warning for any table it defines but omits from that list, so the manifest stays a complete inventory. The check is best-effort and reports warnings only ([§8.2](#82-the-ast-based-verifier))
6. **Contracts is a sink** (`contracts-is-sink`) — every module may import from the contracts module, and the contracts module may not import any application module
>>>>>>> 26ac8f8
7. **No import of an `own_process` module** (`own-process-import`, a warning) — a module that imports, outside `if TYPE_CHECKING:`, a module `[tool.modulith] own_process` names loads that module's code into its own process too, which is what `own_process` keeps apart
8. **Every file with a listener is imported** (`listener-not-imported`) — a `@listener` in a file that nothing imports never registers, and its events are dropped in silence. The message names the file, its listeners with their events, and the import line to add. Only a file that nothing can load is reported. Any import of it in the project counts, inside a function, under a condition or in `main.py` too; so does its dotted name in a string, in a Python file, `pyproject.toml`, `setup.cfg` or `setup.py`, and so does a file that runs by itself: one with a `__main__` guard, or one that builds an application such as `FastAPI()`. The project is the Git repository or, outside one, the directory with those files. Imports by tests do not count. When something whose target only a run can tell may load it, it is a warning: `import_module(name)`, a module loader, installed entry points or the task autodiscovery of a queue such as Celery
9. **Stored events stay readable** (`event-schema`) — in a project that keeps a record of its event schemas, a change to an event class that stored events or a process still running cannot survive ([§8.6](#86-event-schemas)). Without a record it reports nothing

Three more findings are about the check itself. `parse-error` (an error, never disabled) names a file or directory that could not be read, because no other rule saw it. `missing-init` (a warning) names a directory beside the modules that holds Python files and no `__init__.py`: Python imports it, but it is no module, so nothing checks it. `unused-ignore` (a warning) names an ignore comment that silences nothing ([§8.3](#83-ratcheting-mode)).

![payments may import the public API of orders and the events in contracts, but modulith verify refuses an import of a private name such as _orders](docs/images/boundaries.svg)

### 8.2 The AST-Based Verifier

<<<<<<< HEAD
Implementation: walk every `.py` file under the application package with `ast.parse()`. Collect all `Import` and `ImportFrom` nodes, and each attribute chain on a name an import binds to a module, as the import it amounts to (`import myapp` then `myapp.inventory._internal.x()` reaches what `from myapp.inventory import _internal` does). A use counts only what the file's own imports do not already name (a runtime use, what its runtime imports do not: an `if TYPE_CHECKING:` import never stands in for it), and once per file however often it repeats, so `models.Item` used three times is one import of `Item`, as `from ... models import Item` would be. Names are resolved by scope, as Python resolves them, but regardless of statement order: a parameter, loop or comprehension variable, assignment, `:=` or `as` target or `match` capture that reuses an imported module's name in another scope (a function, lambda, comprehension or class body) is not the module, nor is a loop, `with`, `except` or `case` target inside its own block, while a name the same scope binds both by an import and otherwise (an `except ImportError: inventory = None` fallback, a module-level loop, a `global` import in a function) may still be the module and is read as it. A name assigned a chain that names a module (`stock = myapp.inventory`) is that module, and the built-in `getattr(myapp, "inventory")` with a literal name reads as `myapp.inventory` (a `getattr` the file defines, assigns or imports is not the built-in). A name assigned more than one way, or a module reached through a call result, is not followed. A chain on a name that only `if TYPE_CHECKING:` imports bind is type-only, as those imports are (in a class body, which reads such a name from the module at runtime, never from an enclosing function, only when the module does not bind it at runtime), so it adds no edge to cycle detection, and so is a chain in a quoted annotation (`item: "models.Item"`), which is read like the unquoted form; `Literal[...]` values and `Annotated[...]` metadata are not read as types. For each, check:
||||||| 4145127
Implementation: walk every `.py` file under the application package with `ast.parse()`. Collect all `Import` and `ImportFrom` nodes. For each, check:
=======
Implementation: one scan (`modulith/builtin/_source.py`), shared by `verify`, `doctor`, `events`, `docs`, `audit`, `extract` and the strict start, decides which files belong to a module, parses each once with `ast.parse()` and records its imports, the uses of names read off a module object, the table names and the ignore comments, each with its line. The rules (`modulith/builtin/verifier.py`) compare those records and emit a `Violation` for each failure. The verifier hookspec is aggregating, so multiple plugins (built-in + custom) all contribute.
>>>>>>> 26ac8f8

The scan leaves out hidden files and directories, caches, virtualenvs and test suites (a `tests/` or `test/` directory that holds test files): reaching across boundaries is what tests may do. It follows a name only while it is certainly bound to an application module, so a local variable that shares a module's name is never taken for it. What only a run can tell stays unseen: a target computed for `importlib.import_module()`, which `verify` lists on stderr, and `getattr(orders, "_rows")`. Files directly under the application package, such as `main.py`, belong to no module and are not checked.

<<<<<<< HEAD
Emit `Violation` for each rule failure. The verifier hookspec is aggregating, so multiple plugins (built-in + custom) all contribute. A `.py` file the scan cannot read, parse or walk (a broken symlink, a file without read permission, an expression nested past the recursion limit, generated source too complex for the parser) is a `parse-error` violation, since its imports go unchecked.
||||||| 4145127
Emit `Violation` for each rule failure. The verifier hookspec is aggregating, so multiple plugins (built-in + custom) all contribute.
=======
`verify` prints how many modules and files it read, and what it left out: `✓ no boundary violations (4 modules, 12 files)`. A package in which it finds no module is an error, not a clean result.
>>>>>>> 26ac8f8

The data-ownership rule does not analyse queries. It collects the table names written as string literals in `Table(...)` calls, `__tablename__` assignments and `ForeignKey(...)` or `ForeignKeyConstraint(...)` arguments, and compares them with the manifests' `owns_tables`. An entry is a table name (`items`) or carries its database schema (`orders.items`); two modules may own a table of the same name in different schemas, stated by `schema=` or a literal `__table_args__`. It is best-effort and reports warnings, not errors: a table named in raw SQL or computed at runtime is not seen, and nothing checks the SQL a module runs. `modulith verify --fail-on-warnings` makes the warnings fail the build.

### 8.3 Ratcheting Mode

For brownfield adoption, run:

```bash
modulith verify --update-baseline    # accept what is there; commit .modulith-baseline.json
modulith verify --mode=ratchet       # fail on anything new
```

`[tool.modulith.verify]` is otherwise reserved for future config-backed defaults;
use the CLI flags above today. Its one live key is `disabled_rules`, a list of
rule names that turns those rules off by name, plugin-contributed rules
included, everywhere verification runs (`modulith verify`, `modulith doctor` and
the `strict_boundaries` startup check). `parse-error` cannot be disabled.

The baseline file records existing violations. The verifier:
- Passes any violation listed in the baseline (grandfathered), also when the same import now breaks the rule for fewer of its names
- Fails any new violation
- `modulith verify --update-baseline` regenerates the file after refactoring

An entry says what is coupled to what, by which rule, and in how many files: `payments`, `orders._orders`, `no-internal-imports`. For a cycle it is each import direction inside it. Moving the import, renaming its file, reordering names or fixing one of several therefore passes, and another name, another module, one more file or a new direction in a cycle fails. A plugin's violation is recognized by its message instead. Baselines written by 0.13.2 and earlier, a JSON list that holds a hash of each message, are still read; what those versions could not detect is accepted until the file is rewritten, and the command says so. The default file is looked for in the working directory, then beside `pyproject.toml`.

A single justified exception needs no baseline: `# modulith: ignore[no-internal-imports]` at the end of a line drops that rule's violation on that line, and `ignore[rule-a, rule-b]` several. It works for every rule, plugin-contributed ones and `parse-error` included, wherever verification runs, the strict start too. On an import it also takes the import out of a cycle when it names `no-cyclic-dependency`. There is no form without a rule name and none for whole files.

`strict_boundaries` ignores the baseline. It stops the start on any violation, warnings included, except for what 0.13.2 did not detect (such as uses through a module object, `missing-init`, `unused-ignore`, `listener-not-imported`, `event-schema` and a declared dependency that is no module), which it logs in one warning: upgrading must not stop an app that starts.

Same pattern as `mypy --strict` rolling out gradually. The baseline diff in git review shows what got fixed and what got worse. This is the single biggest adoption lever — without it, modupy is "for new projects only."

### 8.4 The Audit Tool

`modulith audit` analyzes an existing codebase non-destructively:

<<<<<<< HEAD
- Proposed module structure based on folder layout: each top-level subdirectory of the audited root is a module candidate. As for the verifier, files directly in the audited root belong to no module and their imports are not counted, and a `tests`/`test` directory inside a candidate is part of it. One directly in the audited root is skipped, a package too: like discovery, the audit reads `myapp/tests/` as test code, not a module. Without a path, the audited root is the package `[tool.modulith] package` names, when the project holds it. Otherwise, at a project root whose only application directory is one package, or `src/` holding one package, the audited root is that package; tests, docs, scripts, examples, migrations, virtualenvs, hidden and build directories are ignored when deciding. The command prints the root it chose.
- List of cross-module imports that would become violations
||||||| 4145127
- Proposed module structure based on folder layout: each top-level subdirectory of the audited root is a module candidate. At a project root whose only application directory is one package, or `src/` holding one package, the audited root is that package; tests, docs, scripts, examples, migrations, virtualenvs, hidden and build directories are ignored when deciding. The command prints the root it chose.
- List of cross-module imports that would become violations
=======
- Proposed module structure based on folder layout: each top-level subdirectory of the audited root is a module candidate. Without a `PATH` the audited root is the configured `[tool.modulith] package`. When none is configured, and the only application directory is one package, or `src/` holds one package, it is that package; tests, docs, scripts, examples, migrations, virtualenvs, hidden and build directories are ignored when deciding. The command prints the root it chose.
- List of cross-module imports, and how many of each pair `modulith verify` flags (an import of another module's public function is allowed, and still couples the two). Files directly under the application package, such as `main.py`, are no module and count for nothing
>>>>>>> 26ac8f8
- List of shared database tables that need ownership decisions
- modupy-readiness score (0-100): percentage of cross-module interactions that go through events vs direct calls. With one module candidate the score is reported as not applicable, with a warning; without any, the command exits 1 and writes nothing. It is also not applicable, with a warning naming the packages, when no import crosses candidates but some imports name packages below the audited folder that are not module candidates.

Output is Markdown, written to `MIGRATION.md` or the file `--output` names (`-` for stdout, with the summary on stderr). An existing output file is never replaced silently: the command exits 1 naming the file and leaves it unchanged unless `--force` is passed. Teams can run it on Friday afternoon, generate a baseline, have green CI on Monday, then tighten over weeks; [MIGRATION_GUIDE.md](MIGRATION_GUIDE.md) walks through the whole path.

### 8.5 The Doctor Command

`modulith doctor` reports operational and architectural health, problems first, each with what to do about it. A check with nothing to look at in this configuration is listed as not applying. `--json` prints `{status, application, checks}` instead, each check with its name, status, summary, details, fix and whether it applies.

- **Configuration**: where the settings were read from, and every `[tool.modulith]` name and `MODULITH_*` variable modupy does not read
- **Modules**: the modules found, and what modupy warned about while it imported them
- **Workers**: under `topology = "processes"`, whether `modulith run` accepts the configuration and each worker can start with it, checked with the code that starts them: names in `workers` and `own_process`, ports, broker targets, and that `fastapi`, `uvicorn` and `httpx` are installed. A name in `subscriptions` that is no module is a warning, as it is for `run`. In one process, a `workers` or `own_process` name that `run --topology processes` would refuse is a warning
- **Broker connection**: whether an adapter is installed for `broker` and its server answers within 5 seconds; an error under `topology = "processes"`, a warning in one process, which sends nothing to it
- **Boundary health**: violation count, and drift from the ratchet baseline file that `--baseline=PATH` names (default `.modulith-baseline.json`, the same option and default as `modulith verify`): violations the baseline lists only warn, a violation it does not list is an error, and a missing file counts as an empty baseline. Under `strict_boundaries`, whatever stops the application from starting is an error: warnings too, in the baseline or not
- **Process-split readiness**: percentage of cross-module interactions that are events vs direct calls (the "are you ready to split this module?" metric), plus per-module counts of cross-module table references and of tables not prefixed with the module's name — table-only coupling reports a warning even when there are no import/event interactions, and the "microservice-ready" tier requires zero cross-module table references
<<<<<<< HEAD
- **Schema drift**: events whose field definitions (name, annotation, default — fingerprinted via AST) changed since the last doctor run. The check is an unconditional fingerprint diff against a cache file (`.modulith-schemas.json`): it flags *every* definition change as the cue to version consciously — it does not read or compare any `schema_version` attribute
- **Outbox health**: incomplete, completed, and dead-lettered counts
- **Listener registration coverage**: declared listeners vs actually-registered listeners, and a warning for each file of a module with a top-level `@listener` that no file of the application imports, manifest or not: such a listener never registers. `modulith verify` does not report it, since a warning there would stop an application with `strict_boundaries`
- **SHM notifier**: whether each SHM broker's hint ring actually attached (a `shm_capacity` change on an existing hint file, or a disk too full to allocate it, leaves the notifier dead — delivery still works, only slower; the warning names the reason)
||||||| 4145127
- **Schema drift**: events whose field definitions (name, annotation, default — fingerprinted via AST) changed since the last doctor run. The check is an unconditional fingerprint diff against a cache file (`.modulith-schemas.json`): it flags *every* definition change as the cue to version consciously — it does not read or compare any `schema_version` attribute
- **Outbox health**: incomplete, completed, and dead-lettered counts
- **Listener registration coverage**: declared listeners vs actually-registered listeners
- **SHM notifier**: whether each SHM broker's hint ring actually attached (a `shm_capacity` change on an existing hint file leaves the notifier dead — delivery still works, only slower)
=======
- **Schema drift**: what `verify` reports as `event-schema`, an error for a change that stored events cannot survive and a warning for one that is only not recorded yet. A project without a record gets one line that says how to start one
- **Outbox health**: incomplete, completed, and dead-lettered counts, and whether the application's own Alembic would drop modupy's tables ([§10.1](#101-postgres-outbox-store)). No answer within 5 seconds, missing tables, and a durable outbox no worker could start with are errors; an `outbox_url` that nothing uses is a warning
- **Listener registration**: how many listeners registered and how many of them a manifest declares, listeners in a file that nothing imports (`listener-not-imported`), and listeners a manifest declares that did not register
- **SHM notifier**: whether each SHM broker's hint ring actually attached (a `shm_capacity` change on an existing hint file leaves the notifier dead — delivery still works, only slower)
>>>>>>> 26ac8f8
- **Actuator token**: under `topology = "processes"`, whether the actuator would start unmounted (`auto` mode, no `MODULITH_ACTUATOR_TOKEN`, non-loopback bind) or refuse to start (`token` mode, no token, reported as an error)
- **Single-host broker**: a per-host broker (`shm`, or `database` on embedded SQLite) configured under a detected container runtime — a warning under Docker, an error under Kubernetes when `production = true`
- **Redis retention**: a `redis-streams` `max_stream_len` below the safe minimum, tightened by a live pending+lag backlog query when a client is reachable

It records nothing, so it runs in a read-only directory and reports the same thing twice in a row.

### 8.6 Event Schemas

An event outlives the code that published it: rows wait in the outbox, messages wait in a broker, and during a rolling deploy two versions of the application read each other's events. `modulith events --update-schemas` records the fields of every event class the application defines in `.modulith-event-schemas.json`, in the working directory or beside `pyproject.toml`. Commit the file. From then on `verify` and `doctor` compare the event classes with it, nested dataclasses and their subclasses, lists, unions, enums and typed dicts included:

| Change | Result |
|---|---|
| a field removed or renamed; a new field without a default; a default removed; a changed type; `None`, an enum value or a union member no longer accepted; an event class removed or moved | error, with the field and the safe way to do it |
| a new field with a default; `None`, an enum value or a union member newly accepted; a new event | warning until it is recorded. It adds which new forms a process still running the old version cannot read: a new enum value, union member or subclass, or a new field of a nested value |
| field order, another default, a method, another name for the same type | nothing |

Running `modulith events --update-schemas` again accepts the change, and prints each breaking one it accepts. The rule has the usual ways out: an ignore comment on the `class` line, the baseline and `disabled_rules`. The record is the opt-in: without the file nothing is compared. An event class that another distribution defines is not recorded; that project keeps its own.

An event may be defined in a file that startup does not import, such as one only `main.py` loads. Once there is a record, `verify` and `doctor` import such a file to compare its events, as `modulith events --update-schemas` does to record them, and leave out any listener it registers. When that import fails, `verify` warns with the file and the reason, and the events keep their recorded fields. A starting application imports nothing for this check.

---

## Part IX — Process-Per-Module Runtime

The feature that makes "modupy now, microservices later" credible.

![modulith run starts a main process holding the proxy on port 8000 and the supervisor, plus one worker process per module, connected by the built-in SHM broker](docs/images/processes.svg)

### 9.1 The Topology Decision

Three options, ranked by setup ease:

- **A. One process per module, local broker for IPC** ✅ **chosen.** Each module runs as its own uvicorn worker. Communication defaults to the durable local SHM/SQLite broker; configured URL/DSN options select the database broker, while Redis Streams remains explicit. Reuses outbox + externalization machinery. Latency is workload- and host-dependent and must be measured, not assumed.
- **B. Unix domain sockets** — lower latency, no broker dependency, but you lose durability without keeping Postgres in the loop. Net complexity gain is small.
- **C. Subinterpreters (PEP 734, Python 3.14)** — a separate GIL per module inside one process, no IPC. Ecosystem support is still thin. Worth designing toward; not worth shipping on. Free-threaded Python builds, which remove the GIL altogether, are a separate feature and a separate condition.

### 9.2 The Worker Pattern

`modulith/_worker.py` is invoked by uvicorn:

```bash
MODULITH_MODULE=orders MODULITH_APP_PACKAGE=myapp \
    uvicorn modulith._worker:create_app --factory --host 127.0.0.1 --port 9001
```

The supervisor ([§9.3](#93-the-supervisor)) sets both variables for every worker it starts; set them by hand only to run one worker on its own.

`create_app()`:
- Reads `MODULITH_MODULE` and `MODULITH_APP_PACKAGE` from env, and raises if either is missing
- Loads the configuration before it imports any plugin or module. A
  configuration that does not load (a connection URL its driver would
  misread, say) is one line on stderr and exit 1, as under `modulith run`.
  So is a durable outbox it cannot bind once the modules are imported: an
  `outbox_url` its engine cannot use (an unknown dialect, a SQLite path that
  would open a new, empty file) or no store bound at all. So is a broker URL
  bootstrap cannot use: an unknown dialect or a driver that is not installed,
  a Redis URL redis-py cannot parse, or a database broker SQLite file that
  fails its check. So is any `ConfigurationError` bootstrap raises, a
  plugin's included. Every other error, the application's and its plugins'
  included, keeps its traceback
- Imports that module's package. Sibling module packages it imports are
  loaded too, but a listener runs only in the worker of the module whose
  import registered it, including a module package an entry-point plugin
  imports during bootstrap. Two shapes are not owned by a single module:
  - Listeners registered outside any module import (plugins, hooks) are
    untagged. They are local in every worker, and run in the one that
    publishes their event: the broker copy names them, so no other worker
    runs them again. A worker that several modules share (`own_process`)
    counts an untagged listener as its first module's, so only that
    module's consumer group subscribes to the event. An untagged listener
    does not make `modulith run` count its event as consumed in another
    worker.
  - A listener in a plain, non-package file (`app/shared.py`) or in a
    namespace folder without `__init__.py` (`app/common/audit.py`) belongs
    to the module package whose import first loads that file in each
    process: the innermost module package on the import stack at that
    moment. Each worker decides this on its own. If two modules each import
    the file directly, both workers own it, so an event delivered through
    the broker runs it once in each, or not at all once the publishing
    worker ran it. A worker whose own module imports the
    file after a sibling's import loaded it (`from app import orders` first)
    does not run it. If the application package's own `__init__.py` or the
    contracts package loads the file first, no module owns it: it is
    untagged like a plugin listener. Because a module's ownership of it can
    differ between workers, `modulith run` lists the event of a module-owned
    one as consumed in every worker, so a worker routes it. To run such a
    listener in exactly one module's worker, define it inside that module
    package.

  Keep listeners inside module packages
- Routes this module's cross-module *publishes* out through the broker, and
  (via the lifespan) starts a `BrokerConsumer` that subscribes to the streams
  for the events this module's listeners consume, deserializes each via its
  `event_type` header, and dispatches it to the local listeners
- Returns a FastAPI app exposing only that module's router

Standard uvicorn machinery from there — workers, reload, signals, graceful shutdown.

**Externalized events.** An event crosses to the broker under the default scheme
when a consumer outside the publishing worker may listen to it: always when it
has no local listener, and with one unless `modulith run` told the worker that
only modules it hosts consume the event and the broker shows no subscriber
outside the application. It also crosses when it carries an explicit
externalization signal:

```python
from dataclasses import dataclass
from modulith import event, externalized

@externalized                       # sent whoever listens
@event
@dataclass(frozen=True)
class OrderPlaced:
    order_id: str

@externalized(target="redis-streams:orders.priority")  # explicit destination
@event
@dataclass(frozen=True)
class PriorityOrderPlaced:
    order_id: str
```

Dynamic routing (tenant-aware topics, A/B channels) goes through the
`modulith_resolve_event_target` hook, which takes precedence over the static
annotation. When the transactional outbox is enabled, broker routing is
commit-gated like local dispatch: the route is persisted as its own outbox
row inside the business transaction and delivered to the broker after commit
— a rollback discards it, so remote consumers never see an un-committed event.
Publishing a cross-process event whose target scheme has no registered broker
adapter raises `ConfigurationError` (uniformly for the default scheme and
explicit targets). So does a target from the `modulith_resolve_event_target`
hook whose scheme or destination is empty.

### 9.3 The Supervisor

`modulith/supervisor.py` orchestrates workers in process-per-module mode:

- Spawns one subprocess per module via `asyncio.create_subprocess_exec`
- Each is a uvicorn invocation pointing at `modulith._worker:create_app`
<<<<<<< HEAD
- Refuses to start when another program holds a worker's port or the proxy's
- Stdout/stderr stream back with module-name prefixes, each line at the level
  the worker gave it; `--log-level` applies to the application's loggers in
  every worker, unless the application configures logging itself
- SIGTERM cascades; crashed workers restart with exponential backoff
  (crash detection is process exit; with `worker_liveness_timeout_seconds` set,
  the supervisor also polls each worker's `/health` and kills one that stops
  answering, which then restarts like a crashed one)
||||||| 4145127
- Stdout/stderr stream back with module-name prefixes
- SIGTERM cascades; crashed workers restart with exponential backoff
  (crash detection is process exit — there is no periodic health-check polling)
=======
- Stdout/stderr stream back with module-name prefixes
- The proxy keeps an idle client connection open for 75 s (`UVICORN_TIMEOUT_KEEP_ALIVE`), longer than a load balancer does
- SIGTERM and Ctrl-C stop the proxy first and the workers after it, and a second Ctrl-C kills them; crashed workers restart with exponential backoff
<<<<<<< HEAD
  (crash detection is process exit — there is no periodic health-check polling)
>>>>>>> 26ac8f8
||||||| 26ac8f8
  (crash detection is process exit — there is no periodic health-check polling)
=======
- On POSIX, what a worker started in its process group ends once the worker is gone, before any restart
- A crash is a process that exits. A worker that hangs without exiting is detected only with `worker_liveness_timeout_seconds` set (off by default): the supervisor then polls each worker's `/health` and kills one that has not answered for that long, which restarts it like a crash
>>>>>>> 081e4a9
- Topology changes (worker count, module isolation) without app code changes

Usage:
```bash
modulith run app.main:app --topology=processes
modulith run app.main:app --topology=processes --workers='{"reports": 4, "default": 1}'
modulith dev app.main:app --isolate=reports  # only reports runs; every other module is not started (its routes 404 through the proxy)
```

### 9.4 The Reverse Proxy

`modulith/proxy.py` is a Starlette ASGI app that routes requests to workers by URL prefix:

```
/orders/*    → http://127.0.0.1:9001
/inventory/* → http://127.0.0.1:9002
/reports/*   → http://127.0.0.1:9003
/_modulith/* → supervisor's own actuator
```

Implementation: `httpx.AsyncClient` for streaming proxy. The proxy bounds
buffered request bodies, logs upstream URLs without query strings, and can
guard `/_modulith/*` actuator metadata with an optional bearer token. The
proxy also aggregates worker health: the `/_modulith/health` actuator route
queries each worker's `/health` endpoint on demand. A worker receives the
`Host` header the proxy received, so `url_for` and redirects carry the public
address; `X-Forwarded-*` headers are the proxy's own, never a client's.
WebSocket requests are not proxied: the proxy speaks HTTP only, and startup
names the module routes this affects.

### 9.5 Topology Configuration

```toml
[tool.modulith]
topology = "processes"       # or "single" ("subinterpreters" is reserved, not yet implemented)
# broker omitted             # defaults to local durable "shm"

[tool.modulith.workers]
default = 1
reports = 4
```

<<<<<<< HEAD
There is no `[tool.modulith.supervisor]` subtable; the subtables configuration resolution reads are listed in [§6.3](#63-configuration-resolution). The supervisor's restart policy is built in, not configurable via pyproject (`modulith/supervisor.py`): per-instance exponential backoff starting at 1s, doubling to a 60s cap, with a crash-loop circuit breaker that stops respawning an instance after more than 5 crashes in a row with no healthy run in between, and a backoff reset once an instance has stayed up past the healthy-uptime threshold (defaults to the 60s cap), which also clears the crash streak — so a module that crashes after every run of a few minutes is respawned every time and never trips the breaker. Crash detection is process-exit-based — the supervisor awaits each worker process; with `worker_liveness_timeout_seconds` set it also polls each worker's `/health` and kills a worker that stops answering, which then goes through the same restart policy.
||||||| 26ac8f8
There is no `[tool.modulith.supervisor]` subtable; the subtables configuration resolution reads are listed in [§6.3](#63-configuration-resolution). The supervisor's restart policy is built in, not configurable via pyproject (`modulith/supervisor.py`): per-instance exponential backoff starting at 1s, doubling to a 60s cap, with a crash-loop circuit breaker that stops respawning an instance after more than 5 crashes in a row with no healthy run in between (the spacing between crashes is irrelevant — a module crashing every few minutes trips it just the same), and a backoff reset once an instance has stayed up past the healthy-uptime threshold (defaults to the 60s cap), which also clears the crash streak. Crash detection is process-exit-based — the supervisor awaits each worker process; there is no periodic health-check polling.
=======
There is no `[tool.modulith.supervisor]` subtable; the subtables configuration resolution reads are listed in [§6.3](#63-configuration-resolution). The supervisor's restart policy is built in, not configurable via pyproject (`modulith/supervisor.py`): per-instance exponential backoff starting at 1s, doubling to a 60s cap, with a crash-loop circuit breaker that stops respawning an instance after more than 5 crashes in a row with no healthy run in between (the spacing between crashes is irrelevant — a module crashing every few minutes trips it just the same), and a backoff reset once an instance has stayed up past the healthy-uptime threshold (defaults to the 60s cap), which also clears the crash streak. The supervisor awaits each worker process, so a crash is an exit; `worker_liveness_timeout_seconds` under `[tool.modulith]` (unset by default) adds the health polling of [§9.3](#93-the-supervisor).
>>>>>>> 081e4a9

Startup failure modes for the cross-process broker are deliberately loud:

- `topology = "processes"` with no broker or URL/DSN selects local `shm`; a
  URL/DSN instead selects `database`, except that a `redis://` or `rediss://`
  URL raises and asks for `broker = "redis-streams"`. A database URL naming an
  unknown dialect or a driver that is not installed raises at bootstrap; the
  CLI reports it in one line with exit 1. So do the commands that open a
  broker or outbox store when they cannot connect to its database or Redis
  server (a refused or failed connection, or a URL query option the driver
  rejects, such as libpq's `sslmode`, which asyncpg spells `ssl`), and when a
  table they read does not exist, which points at `modulith migrate`.
  Explicit `broker = "memory"` raises
  because an in-memory broker cannot carry events between processes.
- Explicit `broker = "shm"` rejects DSNs and SQLAlchemy/network URLs; use its
  canonical filesystem options or select `database`.
- `topology = "subinterpreters"` parses as a known topology but is rejected
  with "not yet implemented" (reserved for a future release; ROADMAP Phase 4).
- A cross-process topology whose configured broker *scheme* has no registered
  adapter (typo, missing plugin, missing extra) logs a WARNING in the startup
  banner, and any cross-process publish in that state raises
  `ConfigurationError` rather than dropping the event. `modulith run` and
  `modulith dev` stop with that error before they start a worker when any
  module has a listener. Each message lists the brokers modupy ships and
  suggests a close name (`redis` → `redis-streams`).

---

## Part X — Built-in Adapters

Each adapter ships as an optional *extra* of the single `modupy` distribution so dependencies stay optional. `pip install 'modupy[postgres]'` pulls in the SQLAlchemy adapter; without it, the outbox can't use Postgres but everything else works, and a durable `outbox` with an `outbox_url` fails at startup with a `ConfigurationError` that names the extra to install. (Splitting adapters into separately-published packages remains a possible later move — see [Part XVI](#part-xvi--file-inventory) — but is not the shipped model.)

### 10.1 Postgres Outbox Store

Extra: `modupy[postgres]` (`modulith/adapters/postgres_outbox.py`). Implements `PublicationStore` against a SQLAlchemy async engine. Ships:

- Schema migrations (alembic, packaged under `modulith/adapters/migrations/`) for `event_publications` and `event_publications_archive`
- The session-event integration described in [§7.2](#72-sqlalchemy-integration)

The alembic migrations are the source of truth for the schema, including the
claim columns and sweep indexes that lease claiming needs; the integration
suite asserts that the ORM metadata and the migrations at `head` are
identical against a real Postgres. Do not recreate the tables by hand. Apply
the migrations with `modulith migrate`, which reads only configuration, so it
runs before any table exists. Without `--url` it migrates `outbox_url` (or
`MODULITH_OUTBOX_URL`, or the one the application package sets with
`configure()`), swapping the async driver for the sync one Alembic
connects with; `--schema` selects a Postgres schema:

```bash
modulith migrate --url 'postgresql+psycopg://user:pass@localhost/mydb'
```

The chain tracks its revision in `modulith_alembic_version`, not Alembic's
default `alembic_version`, so it runs in a database that has its own Alembic
history.

An application's own `alembic revision --autogenerate` would propose to drop
modupy's tables, since its metadata does not list them. The entry point
`alembic.autogenerate.modupy` (group `alembic.plugins`) takes the drops of the
outbox tables, the `broker_*` tables and `modulith_alembic_version` out of the
revision, in any schema, and logs one INFO line. A table with one of these
names but without modupy's columns is the application's own, and its drop
stays. The extras require Alembic 1.18, the first version that loads plugins.
`modulith migrate` and the outbox-health check of `modulith doctor` warn when
the project's Alembic environment runs without the rule, and when one of its
revisions already drops a modupy table. The check reads files and imports
nothing of the application; an environment it cannot read gets no warning.

### 10.2 Redis Streams Broker

Extra: `modupy[redis]` (`modulith/adapters/redis_broker.py`). Implements `Broker` against `redis.asyncio`. It is an explicit networked choice for process-per-module deployments.

Select the broker by name, and supply connection options under the
`[tool.modulith.broker_options]` subtable (see [§6.3](#63-configuration-resolution)):

```toml
[tool.modulith]
broker = "redis-streams"

[tool.modulith.broker_options]
url = "redis://localhost:6379"
```

Each option also has an environment variable that takes precedence at deploy
time: `REDIS_URL`, `MODULITH_STREAM_PREFIX`, `MODULITH_STREAM_MAXLEN`,
`MODULITH_BROKER_DISPATCH_CONCURRENCY`. An empty
or whitespace-only value counts as unset, so the TOML option or the default
applies. (Values are literal — there is no `${VAR}` interpolation inside the
TOML.)

Retention caveat: `max_stream_len` / `MODULITH_STREAM_MAXLEN` is enforced via
`XADD MAXLEN ~`, which trims by stream length alone and is blind to
consumer-group pending state — an undersized cap lets a publish burst silently
trim entries that were delivered but never ACK'd (permanently losing them
despite the XAUTOCLAIM recovery path) or never delivered at all. Both losses are
logged at ERROR level. The consumer reports a trimmed pending entry by its id (via
XAUTOCLAIM's deleted-ids element on Redis 7; on Redis 6.2, which answers with a
nil row and no id, it finds the entry through the pending list, confirms with
XRANGE that it is gone, and acknowledges it before logging). An entry trimmed
before a consumer group read it is not in that group's pending list; the broker
reports how many there were when the group next reads. That needs Redis 7, which
counts the entries a group has read: on Redis 6.2 this loss is not reported.
Size `max_stream_len` well above the worst-case backlog (publish rate ×
consumer downtime/latency). The dead-letter stream is likewise bounded
(`dlq_max_stream_len`, default 10× `max_stream_len`) and best-effort, not a
durable audit log — size it to the forensic retention window you need.

A worker runs up to `dispatch_concurrency` (default 10) listeners at once, with
the claim-renewal, stuck-listener and stop rules of the database and SHM
consumers. On no broker do events have an order
([Architecture §6](docs/ARCHITECTURE.md#event-order)).

### 10.2a Durable Local SHM Broker

Extra: none; `modulith/adapters/shm_broker.py` and `_shm_*.py` use only the
standard library. This is the implicit broker for `topology = "processes"` when
no URL/DSN is configured, and it is local-host only.

The scheme name does not define the durability boundary. SQLite is
authoritative for publications, subscriptions, claims, retries, and completion.
Every successful publish commits SQLite before writing a best-effort sequence
hint to the file-backed mmap ring. The ring never contains payload or delivery
state; missing, torn, stale, wrapped, or incompatible hints fall back to a
periodic SQLite safety poll. The hint file is preallocated with
`posix_fallocate`, so a disk too full to hold it leaves the notifier
unavailable (consumers poll) instead of killing a process with `SIGBUS` on a
later write. A filesystem that cannot preallocate keeps the file sparse, as do
platforms without `posix_fallocate`. Copy-on-write filesystems (btrfs, ZFS)
allocate new blocks on every write even after preallocation, so on a full disk
they can still raise `SIGBUS`; keep the state directory off a full volume.

Publications are retained for `orphan_retention_seconds` (default one hour),
even after every group has acknowledged them. A consumer group that subscribes
after publication receives one replay before expiry while the store has room
below its publish budget (see `max_store_bytes` below), preventing silent loss
during worker startup. Delivery is at-least-once: a crash after listener completion
but before the fenced acknowledgement commits can cause a duplicate.

Canonical `state_dir`, `sqlite_path`, and `hint_path` resolve to absolute,
package-namespaced paths under a private per-user directory (`0700` directories
and `0600` files on POSIX, owned by the effective user; an ancestor directory owned by anyone but the effective user, root or the owner of `/` is rejected, or only logged as a `WARNING` when its owner also owns the working directory and nobody else can write to either; one writable by other users without the sticky bit, through its mode bits or a Linux POSIX ACL entry, is rejected; a group-writable ancestor passes only when its group is the effective user's own; a symlink on the way is followed only when it and its directory belong to root and nobody else can write to that directory). Explicit SHM rejects DSNs and SQLAlchemy/network
URLs. WAL with `synchronous=NORMAL` survives application/process restart on the
same disk; `FULL` is the explicit opt-in for OS-failure and power-loss
durability.

Two byte limits bound the authoritative store. Each has an environment
override, `MODULITH_BROKER_MAX_PAYLOAD_BYTES` and `MODULITH_BROKER_MAX_STORE_BYTES`:

- **`max_payload_bytes`** defaults to 16 MiB and cannot exceed 1,000,000,000
  bytes, the largest blob SQLite stores. Payload validation occurs before the
  publish transaction. `load_configuration` rejects a bool, a float, a value
  below 1 or a value above that limit at start-up; a blank value counts as
  unset.
- **`max_store_bytes`** defaults to 1 GiB and cannot exceed 1 TiB. It is
  translated to SQLite `max_page_count` on the `sqlite_path` store
  (`.modulith-shm-broker.db` by default; the `-wal` file is not counted). It bounds what publishes add: a publish that would leave
  `page_count - freelist_count` above the configured page count minus a
  consumer reserve (32 pages, or one eighth of the pages below 256 pages)
  rolls back and is rejected as backpressure.

Consumers are not held to that budget:

- Consumer writes (claims, renewals, claim releases, acks, fails, dead-letters,
  dead-letter retries, prunes, heartbeat touches and group drops) and
  recording a subscription are never refused this way. One that hits
  `max_page_count` is retried with the limit lifted, so consumers drain a
  backlog that filled the store, including a store opened above its limit, a
  group always subscribes, and the file can grow past `max_store_bytes` while
  they do. If SQLite does not raise the limit, the write fails with the
  store-full error and a note naming the SQLite version.
- A subscribe replay is bounded instead. It replays the retained publications
  the group lacks (no delivery or completion tombstone), oldest first, and
  stops 8 pages below the publish budget, so a small publish that fit before
  the replay still fits right after it. Under `completion_mode="mark"` it uses
  at most half the room left, which covers claiming and acking its own rows
  when one group drains them and its listeners succeed.
- Draining can still take the store past the budget, as any consumer write
  can: failed and dead-lettered rows keep their error text, and under
  `completion_mode="mark"` claiming and acking grows every row, including
  rows other groups replayed. Publishes are then refused until prune frees
  pages or `max_store_bytes` is raised.
- A replay cut short logs one WARNING naming the group, the target and the
  replayed and skipped counts; the target then counts as subscribed, so the
  skipped publications reach that group only through another replay. The
  WARNING's recovery drains the group's backlog on the target before
  `modulith broker drop-group --target`, which deletes the group's pending and
  claimed deliveries there, replayed ones included.

### 10.3 Kafka Broker (planned — not shipped)

**Roadmap item (Phase 4), not a shipped adapter.** Will implement `Broker` against `aiokafka` for teams already running Kafka. No `kafka_broker.py` exists and there is intentionally no `kafka` extra in pyproject.toml — we don't advertise a dependency for a feature that does not exist.

### 10.4 OpenTelemetry Observability

Extra: `modupy[otel]` (built-in plugin `modulith/builtin/observability.py`; a silent no-op when OTel isn't installed, or installed without a configured tracer provider). `Configuration.observability` switches it: `None` (default) auto-detects as above; `False` skips loading the plugin, so no spans are created; `True` makes bootstrap raise `ConfigurationError` (naming `pip install 'modupy[otel]'`) when OTel is not importable. Auto-instrumentation emits two span types via the paired event-lifecycle hooks:

- `modulith.event.publish` — one per publication, attributes `event.type`, `event.module`, `modulith.duration_ms`. On the durable (outbox) path the span brackets the persistence step; a persist/serialize/broker-route failure still ends the span, with the exception recorded and status ERROR (the span never leaks). The plugin catches `Exception` around its OTel calls in the publish hooks and logs a WARNING (`modulith.observability`), so a raising span processor or sampler never fails `publish()`.
- `modulith.event.dispatch` — one per listener invocation, attributes `event.type`, `listener.name`, `publication.id`. `listener.name` is the outbox's stored listener id on every delivery path (in-memory, outbox, broker): `module.qualname`, with an `owner:` prefix for a bound method or callable instance. Status ERROR (with recorded exception) when the listener raises. Parenting depends on the delivery path:
  - **In-memory path** — the dispatch span is a child of the live publish span.
  - **Inside the listener** — on every path, `modulith_on_listener_dispatch` makes the dispatch span the current OTel span (`opentelemetry.context.attach`, token kept in a ContextVar) and `modulith_on_listener_complete` detaches it, also when the listener raised. A span the listener starts is a child of the dispatch span.
  - **Durable (outbox) path** — dispatch runs after the business transaction commits, or on a retry, in a different context. Each outbox row therefore stores the W3C trace context (`traceparent`, plus `tracestate` when set) of the publish span that created it, in `EventPublication.trace_context`, and the dispatch span of every such delivery, after commit and on retry, is a child of that publish span in the same trace. A row without a stored context (tracing was off, or a malformed value) gives a dispatch span with no parent; correlate those via `publication.id`.
  - **Broker hop** — every message carries the publish span's context in `traceparent` and `tracestate` headers (`tracestate` only when non-empty): the outbox broker-route sender takes them from the row's stored `trace_context`, so a retried send repeats identical headers, and the inline route takes them from the live publish span. A consumer passes the received headers to `Runtime.dispatch_local`, which sets them as the `trace_context` of the `EventPublication` its dispatch hooks receive, so the consumer's dispatch spans are children of the producer's publish span in the same trace. A message without usable headers gives a dispatch span with no parent, as does a third-party broker adapter that drops headers.

### 10.5 Documentation Generator

`modulith/builtin/docs.py`. Generates:

- `docs/modulith/architecture.mmd` — Mermaid flowchart of the modules, with an arrow for each event from its publisher to each listener and one for each import between modules. Imports of the contracts module are left out: every module has them
- `docs/modulith/modules/<name>.md` — Application Module Canvas (public API, events published, events consumed, dependencies, owned tables, internal files)
- `docs/modulith/events.mmd` — Sequence diagram of event flows, in the order one event leads to the next

<<<<<<< HEAD
A module with a `_manifest.py` gets the canvas's events, dependencies and owned tables from it. Without one, the canvas reads the source instead: the module's `@event` classes, and each `@event` class of the module or of the contracts module (a package or a single `contracts.py`) that it constructs as the event of a `publish(...)` or `publish_sync(...)` call (`publish(OrderCreated(...))`, `modulith.publish(OrderCreated(...))`, `publish(event=OrderCreated(...))`, `event = OrderCreated(...)` and then `publish(event)` in the same function, or `publish(OrderCreated.from_order(order))` through a classmethod, also under a name the file imports the class `as`), are listed under `## Events Published`, the event type annotated on the first parameter of each `@listener` under `## Events Consumed`, and dependencies and owned tables are left out. Files under a `tests/` or `test/` directory inside the module, or in a virtualenv there (a directory holding `pyvenv.cfg`), are not read; a subpackage named `build`, `dist` or `venv` is read like any other. A file that cannot be read or parsed is skipped with one warning per run. The configured contracts module (`[tool.modulith].contracts_module`) defines the shared event types and publishes none itself, so without a manifest its `@event` classes are listed under `## Events Defined` instead. `events.mmd` draws its flows from the same lists, a module's manifest where it has one and its canvas's otherwise, so an application without manifests still shows which module's events reach which listeners. `architecture.mmd` reads manifests only, and draws cross-module imports when they give no event edge.
||||||| 4145127
A module with a `_manifest.py` gets the canvas's events, dependencies and owned tables from it. Without one, the canvas reads the source instead: the module's `@event` classes are listed under `## Events Published`, the event type annotated on the first parameter of each `@listener` under `## Events Consumed`, and dependencies and owned tables are left out. The configured contracts module (`[tool.modulith].contracts_module`) defines the shared event types and publishes none itself, so without a manifest its `@event` classes are listed under `## Events Defined` instead.
=======
The connections are those `modulith events` shows: found in the code, together with what a `_manifest.py` declares. A listener that never runs is not drawn. The public API is what the module's `__init__.py` exports. Dependencies and owned tables come from the manifest and are left out without one. The contracts module (`[tool.modulith].contracts_module`) lists its classes under `## Events Defined`.

Each page ends with a comment that names the module and holds a hash of the page. When a module is gone, the next run removes its page, but only one whose hash still matches: a page that was edited, or that modupy did not write, stays, and the command names it on stderr.
>>>>>>> 26ac8f8

The default output directory is `docs/modulith`; `modulith docs --output-dir=DIR` (or `--output=DIR`) redirects it.

Mermaid over PlantUML because it renders natively on GitHub/GitLab. Canvas is markdown so it diffs cleanly in PRs.

---

## Part XI — Testing

### 11.1 The pytest Plugin

Ships bundled in the main distribution as `modulith/testing.py`, installed via the `modupy[test]` extra (registered under pytest's `pytest11` entry point, so the fixtures are available automatically). A standalone `pytest-modupy` package is a planned later split, not current reality. Provides:

```python
# Per-test isolation (opt-in: request the fixture by name)
def test_orders_publishes_correctly(modulith_app):
    # Fresh runtime singleton; an import in the test body gets a fresh copy of the module
    from myapp.orders import create_order
    asyncio.run(create_order("123"))
    assert modulith_app.published_events_of_type(OrderCreated) == [...]

# Module-isolated tests
def test_orders_in_isolation(modulith_module):
    with modulith_module("myapp.orders", mock_modules=["myapp.inventory", "myapp.payments"]):
        ...

# Scenario API for event-driven flows
def test_order_lifecycle(scenario):
    scenario.publish(OrderPlaced(...)) \
            .expect_event(OrderConfirmed) \
            .within(seconds=2)
```

### 11.2 The Scenario API

Spring's Scenario abstraction. Builder pattern:

```python
class Scenario:
    def publish(event) -> Self: ...
    def call(callable, *args, **kwargs) -> Self: ...
    def expect_event(type) -> Self: ...     # typed: within() returns that type
    def matching(predicate) -> Self: ...
    def within(seconds: float) -> Any: ...  # terminal: returns the matched event;
                                            # raises AssertionError when it never arrives
```

<<<<<<< HEAD
`within()` is the terminal operation: it fires the trigger and polls for the expected event, with the trigger and the poll sharing one `seconds` budget. Handles the eventual-consistency dance — async listeners need awaiting in tests. Internally polls the published events list with timeout, no `asyncio.sleep` in user code. On a miss, the `AssertionError` lists what was published instead, and names each application module that was imported before the test, whose listeners the fixture's reset dropped.
||||||| 4145127
`within()` is the terminal operation: it fires the trigger and polls for the expected event, with the trigger and the poll sharing one `seconds` budget. Handles the eventual-consistency dance — async listeners need awaiting in tests. Internally polls the published events list with timeout, no `asyncio.sleep` in user code.
=======
`within()` is the terminal operation: it fires the trigger and polls for the expected event, with the trigger and the poll sharing one `seconds` budget, which does not run while modulith bootstraps. A call after `within()` begins a new step that takes nothing over from the last; without a trigger of its own it looks at the events published since the last trigger. The `AssertionError` of a miss names the likely cause, the events published and the outcome of each delivery. A test that sets up a step and never runs it with `within()` fails. Handles the eventual-consistency dance — async listeners need awaiting in tests. Internally polls the published events list with timeout, no `asyncio.sleep` in user code.
>>>>>>> 26ac8f8

### 11.3 Module-Isolated Tests

Module isolation means a test runs against one module while the rest of the application is stubbed out, and the import state it changed is reset afterwards. The fixtures below do this in the test's own process; for the strictest isolation a test runs in a child process of its own ([§11.4](#114-subprocess-per-test-mode)).

<<<<<<< HEAD
<<<<<<< HEAD
For non-isolated tests, the fixtures handle state reset, but only for the tests that request them. `modulith_app` resets the runtime singleton before and after the test and, on teardown, drops every module of the application package first imported during it: the package the test configured or bootstrapped, or else the one `[tool.modulith] package`, `MODULITH_PACKAGE` or `[project] name` names. Third-party, stdlib and `modulith` modules stay loaded, and so do application modules imported before the fixture started. When one of those holds the SQLAlchemy `MetaData` on which the dropped modules declared tables, as when a `conftest.py` imports the application's `Base`, the next test that imports them fails with "Table '...' is already defined", so `modulith_app` then gives a `RuntimeWarning` naming the module to import inside the tests. `modulith_module` removes the application package's modules from `sys.modules` for the duration of the `with` block, installs `MagicMock` stand-ins for `mock_modules`, and restores `sys.modules` and the manifest registry on exit. Names are dotted module paths: `"myapp.orders"`, not `"orders"`.
||||||| 4145127
For non-isolated tests, the fixtures handle state reset, but only for the tests that request them. `modulith_app` resets the runtime singleton before and after the test and, on teardown, drops every module of the application package first imported during it: the package the test configured or bootstrapped, or else the one `[tool.modulith] package`, `MODULITH_PACKAGE` or `[project] name` names. Third-party, stdlib and `modulith` modules stay loaded. `modulith_module` removes the application package's modules from `sys.modules` for the duration of the `with` block, installs `MagicMock` stand-ins for `mock_modules`, and restores `sys.modules` and the manifest registry on exit. Names are dotted module paths: `"myapp.orders"`, not `"orders"`.
=======
For non-isolated tests, the fixtures handle state reset, but only for the tests that request them. `modulith_app` resets the runtime singleton before and after the test. It also sets the loaded copy of the application aside, so that an import in the test body makes a fresh one, and puts it back afterwards. It keeps the loaded copy, and registers its listeners again, when the test already has objects of it: when the test's file or the file of one of its fixtures imports the application at the top, or a fixture that ran earlier did. It also keeps an application that cannot be imported twice in one process, such as one with SQLModel tables. The application is the package the test configured or bootstrapped, or else the one `[tool.modulith] package`, `MODULITH_PACKAGE` or `[project] name` names, plus the project's modules that import it, such as a root-level `main.py`. Other modules stay loaded. The engine modulith builds from `outbox_url` does not pool its connections in such a test: a pooled connection can only be closed on the event loop that opened it, which is gone when the fixture ends. `modulith_module` removes the application package's modules from `sys.modules` for the duration of the `with` block, installs `MagicMock` stand-ins for `mock_modules`, and restores the project's modules and the manifest registry on exit. Libraries that the block imported first stay loaded, because some, such as SQLAlchemy, cannot be imported twice. Names are dotted module paths: `"myapp.orders"`, not `"orders"`. A name of `mock_modules` that is no module raises `ValueError`, unless the target's import uses it: a library that is not installed and a generated module can be mocked.
>>>>>>> 26ac8f8
||||||| 26ac8f8
For non-isolated tests, the fixtures handle state reset, but only for the tests that request them. `modulith_app` resets the runtime singleton before and after the test. It also sets the loaded copy of the application aside, so that an import in the test body makes a fresh one, and puts it back afterwards. It keeps the loaded copy, and registers its listeners again, when the test already has objects of it: when the test's file or the file of one of its fixtures imports the application at the top, or a fixture that ran earlier did. It also keeps an application that cannot be imported twice in one process, such as one with SQLModel tables. The application is the package the test configured or bootstrapped, or else the one `[tool.modulith] package`, `MODULITH_PACKAGE` or `[project] name` names, plus the project's modules that import it, such as a root-level `main.py`. Other modules stay loaded. The engine modulith builds from `outbox_url` does not pool its connections in such a test: a pooled connection can only be closed on the event loop that opened it, which is gone when the fixture ends. `modulith_module` removes the application package's modules from `sys.modules` for the duration of the `with` block, installs `MagicMock` stand-ins for `mock_modules`, and restores the project's modules and the manifest registry on exit. Libraries that the block imported first stay loaded, because some, such as SQLAlchemy, cannot be imported twice. Names are dotted module paths: `"myapp.orders"`, not `"orders"`. A name of `mock_modules` that is no module raises `ValueError`, unless the target's import uses it: a library that is not installed and a generated module can be mocked.
=======
For non-isolated tests, the fixtures handle state reset, but only for the tests that request them. `modulith_app` resets the runtime singleton before and after the test. It also sets the loaded copy of the application aside, so that an import in the test body makes a fresh one, and puts it back afterwards. It keeps the loaded copy, and registers its listeners again, when the test already has objects of it: when the test's file or the file of one of its fixtures imports the application at the top, or a fixture that ran earlier did. The modules that a `conftest.py` imported at its top, in `pytest_configure` or in `pytest_sessionstart`, such as settings it changed for the tests, stay loaded unless their import leads to a listener. It also keeps an application that cannot be imported twice in one process, such as one with SQLModel tables. The application is the package the test configured or bootstrapped, or else the one `[tool.modulith] package`, `MODULITH_PACKAGE` or `[project] name` names, plus the project's modules that import it, such as a root-level `main.py`. Other modules stay loaded. The engine modulith builds from `outbox_url` does not pool its connections in such a test: a pooled connection can only be closed on the event loop that opened it, which is gone when the fixture ends. `modulith_module` removes the application package's modules from `sys.modules` for the duration of the `with` block, installs `MagicMock` stand-ins for `mock_modules`, and restores the project's modules and the manifest registry on exit. Libraries that the block imported first stay loaded, because some, such as SQLAlchemy, cannot be imported twice. Names are dotted module paths: `"myapp.orders"`, not `"orders"`. A name of `mock_modules` that is no module raises `ValueError`, unless the target's import uses it: a library that is not installed and a generated module can be mocked.
>>>>>>> 081e4a9

### 11.4 Subprocess-Per-Test Mode

<<<<<<< HEAD
Activated via `@pytest.mark.modulith_isolated`. The plugin re-invokes pytest on that single test in a child process (an env-var guard prevents recursion) and synthesizes the test report from the child's exit code and the outcome the child records: a skipped or xfailed child stays skipped or xfailed, and a child that runs no test fails. The test's fixtures, its body and its skip and xfail marks run in the child only; other plugins' and conftests' setup, call and teardown hooks also run for it in the parent, as for an inline test, so the parent's reports of it are complete, and a plugin that reads the report as it is made (allure-pytest, or any `pytest_runtest_makereport` wrapper registered before modulith's own `pytest_collection_finish` hook runs) gets the child's outcome. Those hooks run in the child too, so each runs twice for an isolated test: a hook with an effect outside its process, such as appending to a file or counting in a database, has it twice. Under pytest-rerunfailures the retries run inside the child, and the child's last attempt decides the outcome. A test in its own process shares no in-process state with the others (the runtime singleton, `sys.modules`, the manifest registry); state outside the interpreter, such as a database, files and ports, is still shared. Cost: a full interpreter + pytest startup per test — fine for integration tests, not for unit tests on save.

The child runs in the directory pytest was started in, as an inline test does, so a relative path, in an option such as `-c` or `--rootdir` or in the test itself, resolves as in the parent. It also gets the parent's rootdir, conftest cut-off (`--confcutdir`) and ini file, so a `setup.py` or a pytest table in the test's own folder, such as a monorepo member's, does not replace the ones the rest of the run uses. The child inherits the parent's options from the ini `addopts`, `PYTEST_ADDOPTS` and the command line, those in an `@file` of arguments included (which pytest reads since 8.2), except those that select tests from the cache (`--lf`, `--ff`, `--nf`, `--sw` and their variants), share the parent's `--basetemp`, or write the run's reports and results (`--junitxml`, `--report-log`, `--html`, `--alluredir`, `--clean-alluredir`, `--json-report`, and pytest-benchmark's `--benchmark-json`, `--benchmark-save`, `--benchmark-autosave`, `--benchmark-histogram`, `--benchmark-cprofile-dump`), or trace or paste the session (`--debug`, `--pastebin`): the parent's reports record the child's outcome, but an isolated test's pytest-benchmark figures stay in the child: they never reach the parent's `--benchmark-json` report, saved run or comparison table. The child writes its log to the null device whatever `--log-file` or `log_file` says, so an isolated test's log records show in its captured output when it fails, never in the parent's log file. Under pytest-xdist the child runs its test in-process (`-n 0`) and once (`-f`/`--looponfail` is off in the child, also in a cluster such as `-vf`), and in looponfail's worker it still gets the command line's options. Under pytest-cov the child runs with `--no-cov`, so it writes no coverage report or data file and applies no `--cov-fail-under`; its lines still reach the parent's coverage when coverage measures the run's subprocesses, which pytest-cov 6 does on its own and pytest-cov 7 leaves to coverage's `[run] patch = subprocess`.
||||||| 4145127
Activated via `@pytest.mark.modulith_isolated`. The plugin re-invokes pytest on that single test in a child process (an env-var guard prevents recursion) and synthesizes the test report from the child's exit code and the outcome the child records: a skipped or xfailed child stays skipped or xfailed, and a child that runs no test fails. Under pytest-rerunfailures the retries run inside the child, and the child's last attempt decides the outcome. A test in its own process shares no in-process state with the others (the runtime singleton, `sys.modules`, the manifest registry); state outside the interpreter, such as a database, files and ports, is still shared. Cost: a full interpreter + pytest startup per test — fine for integration tests, not for unit tests on save.
=======
Activated via `@pytest.mark.modulith_isolated`. The plugin re-invokes pytest on that single test in a child process (an env-var guard prevents recursion) and synthesizes the test report from the child's exit code and the outcome the child records: a skipped or xfailed child stays skipped or xfailed, and a child that runs no test fails. Under pytest-rerunfailures the retries run inside the child, and the child's last attempt decides the outcome. A test in its own process shares no in-process state with the others (the runtime singleton, `sys.modules`, the manifest registry); state outside the interpreter, such as a database, files and ports, is still shared. The child gets the options of the run, from ini `addopts`, `PYTEST_ADDOPTS` and the command line, except those that belong to the run as a whole: the cache-backed ones, `--strict-config`, report and log files, `--basetemp`, coverage and pytest-xdist's workers. Coverage does not measure it, so code that only isolated tests reach counts as not covered. With `-s`, `--pdb` or `--trace` the child has pytest's own terminal, and no time limit when that is interactive. Cost: a full interpreter + pytest startup per test — fine for integration tests, not for unit tests on save.
>>>>>>> 26ac8f8

Each isolated subprocess is bounded by the `modulith_isolated_timeout` ini option (seconds, default `300`): a hung child is killed and reported as a failure of that one test — with its captured stdout/stderr — instead of blocking the suite forever. Tune it in pytest configuration, e.g.:

```toml
[tool.pytest.ini_options]
modulith_isolated_timeout = "120"
```

---

## Part XII — The CLI

`modulith` is a typer-based CLI. Distributed via `[project.scripts]` in pyproject.toml.

### Commands

```
modulith init NAME [DIR] [--empty] [--skill/--no-skill] [--install] [--ci=github]
modulith add module NAME
modulith skill install [--user] [--dir=PATH]
modulith dev APP_MODULE [--topology=single|processes] [--isolate=MODULE] [--reload/--no-reload] [--host=HOST] [--port=PORT] [--log-level=LEVEL] [--worker-port-base=PORT] [--events/--no-events]
modulith run APP_MODULE [--topology=single|processes] [--workers=JSON] [--host=HOST] [--port=PORT] [--log-level=LEVEL] [--worker-port-base=PORT]
modulith verify [--mode=strict|ratchet] [--baseline=PATH] [--update-baseline] [--fail-on-warnings] [--json]
modulith events [NAME] [--json] [--update-schemas]
modulith docs [--output-dir=DIR]
modulith audit [PATH] [--output=FILE] [--force]
modulith extract MODULE [--output=DIR] [--force]
<<<<<<< HEAD
modulith k8s-manifest [--output=FILE] [--image=IMAGE] [--namespace=NAME] [--port=PORT] [--host=HOST] [--force]
modulith openapi [--output=FILE] [--title=TITLE] [--api-version=VERSION] [--force]
modulith doctor [--baseline=PATH] [--log-level=LEVEL]
||||||| 4145127
modulith k8s-manifest [--output=FILE] [--image=IMAGE] [--namespace=NAME] [--port=PORT] [--host=HOST]
modulith openapi [--output=FILE] [--title=TITLE] [--api-version=VERSION]
modulith doctor [--baseline=PATH]
=======
modulith k8s-manifest [--output=FILE] [--image=IMAGE] [--namespace=NAME] [--port=PORT] [--host=HOST]
modulith openapi [--output=FILE] [--title=TITLE] [--api-version=VERSION]
modulith doctor [--baseline=PATH] [--json]
>>>>>>> 26ac8f8
modulith migrate [REVISION] [--url=URL] [--schema=SCHEMA]
modulith outbox status [--json]
modulith outbox log [TEXT] [--since=DURATION] [--limit=N] [--payload] [--json]
modulith outbox retry <id>
modulith outbox purge --older-than=DURATION [--dry-run]
modulith outbox dead-letter [--list|--retry-all] [--event=NAME] [--listener=NAME] [--json]
modulith outbox failing [--json]
modulith broker dead-letter [--list|--retry-all] [--json]
modulith broker drop-group GROUP [--target=TARGET] [--force] [--yes]
modulith info [--json]  # show detected config, modules, plugins
```

<<<<<<< HEAD
`init` takes a required positional `NAME`, a lowercase package name, and writes the quickstart project (`examples/quickstart`, file for file, under that name) into a new `./NAME`, or into the optional `DIR` (`.` for the current directory, such as a fresh repository), then prints the commands that install, test and run it, as uv commands when uv runs `init` (`uvx`, `uv run`). `--empty` writes its `pyproject.toml` with an app that mounts no router, an empty `contracts/events.py` and one test instead. A `.gitignore` is written unless `DIR` holds one, and the skill is installed as `skill install` does into the project root, unless `--no-skill` or `DIR` holds an earlier install of it, which is kept. `--install` then creates `.venv` with the project's dependencies, through `uv sync --extra test` when `uv` is on `PATH`, else `python -m venv` and pip, and exits 1 when that fails, keeping the files and printing the commands still to run. `--ci=github` adds `.github/workflows/ci.yml`, which runs `modulith verify`, pytest and ruff through uv. It imports no application code, refuses `tests`, a name that is already importable (`modulith`, `json`) and the name of one of the starter's dependencies (`modupy`), and never overwrites: before writing anything it refuses an existing `./NAME`, a `DIR` that already holds a `pyproject.toml`, `NAME`, `tests` or, with `--ci`, the workflow, a file where one of the project's directories goes, and a `modupy` in a skills directory that is not the skill. Refusing a `pyproject.toml`, it also says how to start the new project elsewhere and how to use modupy in the one that is there.
||||||| 4145127
`init` takes a required positional `NAME`, a lowercase package name, and writes the quickstart project (`examples/quickstart`, file for file, under that name) into a new `./NAME`, or into the optional `DIR` (`.` for the current directory, such as a fresh repository), then prints the commands that install, test and run it. `--empty` writes its `pyproject.toml` with an app that mounts no router, an empty `contracts/events.py` and one test instead. A `.gitignore` is written unless `DIR` holds one, and the skill is installed as `skill install` does into the project root, unless `--no-skill` or `DIR` holds an earlier install of it, which is kept. `--install` then creates `.venv` with the project's dependencies, through `uv sync --extra test` when `uv` is on `PATH`, else `python -m venv` and pip, and exits 1 when that fails, keeping the files and printing the commands still to run. `--ci=github` adds `.github/workflows/ci.yml`, which runs `modulith verify`, pytest and ruff through uv. It imports no application code, refuses `tests`, a name that is already importable (`modulith`, `json`) and the name of one of the starter's dependencies (`modupy`), and never overwrites: before writing anything it refuses an existing `./NAME`, a `DIR` that already holds a `pyproject.toml`, `NAME`, `tests` or, with `--ci`, the workflow, a file where one of the project's directories goes, and a `modupy` in a skills directory that is not the skill.
=======
`init` takes a required positional `NAME`, a lowercase package name, and writes the quickstart project (`examples/quickstart`, file for file, under that name) into `./NAME`, new or empty, or into the optional `DIR` (`.` for the current directory, such as a fresh repository), then prints the commands that install, test and run it: with `uv` when it is on `PATH` and the running environment has no pip, as under `uvx`, else with pip. `--empty` writes its `pyproject.toml` with an app that mounts no router, an empty `contracts/events.py` and one test instead. A `.gitignore` is written unless `DIR` holds one, and the skill is installed as `skill install` does into the project root, unless `--no-skill` or `DIR` holds an earlier install of it, which is kept. `--install` then creates `.venv` with the project's dependencies, through `uv sync` (pytest and `httpx2` are in the `dev` dependency group, which it installs by default) when `uv` is on `PATH`, else `python -m venv` and pip; when that fails or is interrupted, the files stay and the commands still to run are printed. `--ci=github` adds `.github/workflows/ci.yml`, which runs `modulith verify`, pytest and ruff through uv; when the project is a directory of an existing repository, the workflow is `.github/workflows/NAME.yml` at the top of that repository, the only place GitHub runs it from, with the project as its working directory. It imports no application code, refuses `tests`, a name that is already importable (`modulith`, `json`) and the name of one of the starter's dependencies (`modupy`), and never overwrites: before writing anything it refuses a `./NAME` that is not empty, a `DIR` that already holds a `pyproject.toml`, `NAME`, `NAME.py` or `tests`, with `--ci` an existing workflow, a file where one of the project's directories goes, and a `modupy` in a skills directory that is not the skill. A refusal says how to start the project anyway. When a file cannot be written, such as on a full disk, it removes what it wrote, names the file and exits 1; when only the skill cannot, the project stays and the exit code is 1.
>>>>>>> 26ac8f8

<<<<<<< HEAD
`add module` takes a required positional `NAME`, a lowercase module name other than the contracts package's, `test` and `tests`, and writes `NAME/__init__.py` and `NAME/api.py`, a router with one route, into the application package of the nearest `pyproject.toml` (`PACKAGE/` or `src/PACKAGE/` beside it, `acme/shop/` for the package `acme.shop`, with an `__init__.py` or not), and `tests/test_NAME.py`. When the package's `main.py` is writable and builds `app = FastAPI(...)` at top level, it adds the router's import where ruff's isort puts it and its `app.include_router(..., prefix="/NAME")`, splitting either past 88 characters, and replaces the file through a rename, keeping its line endings; the test then requests `main.py`'s app. Otherwise, an app from a factory included, it prints those two lines and exits 0, and the test serves the router on an app of its own. It imports no application code and never overwrites: an existing `NAME` package or file, or test file, or a file where one of their directories goes, is refused with exit 1 before anything is written.
||||||| 4145127
`add module` takes a required positional `NAME`, a lowercase module name other than the contracts package's, and writes `NAME/__init__.py` and `NAME/api.py`, a router with one route, into the application package of the nearest `pyproject.toml` (`PACKAGE/` or `src/PACKAGE/` beside it), and `tests/test_NAME.py`. When the package's `main.py` is writable and builds `app = FastAPI(...)` at top level, it adds the router's import where ruff's isort puts it and its `app.include_router(..., prefix="/NAME")`, splitting either past 88 characters, and replaces the file through a rename, keeping its line endings; the test then requests `main.py`'s app. Otherwise, an app from a factory included, it prints those two lines and exits 0, and the test serves the router on an app of its own. It imports no application code and never overwrites: an existing `NAME` package or file, or test file, or a file where one of their directories goes, is refused with exit 1 before anything is written.
=======
`add module` takes a required positional `NAME`, a lowercase module name other than the contracts package's, `docs`, `redoc` and `health`, whose URLs FastAPI and the worker processes answer, and writes `NAME/__init__.py` and `NAME/api.py`, a router with one route, into the application package of the nearest `pyproject.toml` (`PACKAGE/` or `src/PACKAGE/` beside it), and `tests/test_NAME.py`. When the package's `main.py` is writable and builds `app = FastAPI(...)` at top level, it adds the router's import where ruff's isort puts it and its `app.include_router(..., prefix="/NAME")`, splitting either past 88 characters, and replaces the file through a rename, keeping its encoding and line endings; the test then requests `main.py`'s app. The router is imported as `NAME_router`, or as `NAME_module_router` when `main.py` uses that name already, so a router of the same name keeps its routes. Otherwise it leaves `main.py` alone, says why, prints those two lines and exits 0, and the test serves the router on an app of its own: for an app from a factory, for a `main.py` that is read-only, a symlink or missing, and for one that uses the path `/NAME` already. A `main.py` that does not parse is refused with the line of the error. It imports no application code and never overwrites: an existing `NAME` package or file, or test file, or a file where one of their directories goes, is refused with exit 1 before anything is written, and when a file cannot be written the project is left as it was.
>>>>>>> 26ac8f8

`skill install` copies the packaged Agent Skill (`modulith/skill`: a `SKILL.md` and the reference files it links to) to a `modupy` directory inside each skills directory: `.claude/skills` and `.agents/skills` next to the nearest `pyproject.toml` (else in the current directory), the same two under the home directory with `--user`, or only the directories given with `--dir` (repeatable; not with `--user`). It imports no application code and needs no `pyproject.toml`. Running it again replaces the files of an earlier install, removes those the new version no longer ships, and keeps and names any other file in it; the new directory is complete before it takes the old one's place, so a failed update leaves the old one as it was. A `modupy` that is anything else (a symlink, a file, a directory whose `SKILL.md` does not declare `name: modupy`), or a file or dangling symlink where a skills directory has to be created, is refused with exit 1 before any location is written.

<<<<<<< HEAD
`dev` and `run` take a required positional `APP_MODULE` (the ASGI app, e.g. `myapp.main:app`), a `--port` from 0 to 65535 (0 lets uvicorn pick a free port and log it) and a `--worker-port-base` from 1 to 65535, exiting 1 on any other value; `audit` takes an optional positional `PATH` (the codebase root, default `.`; a project root resolves to its single application package, see [§8.4](#84-the-audit-tool)).
||||||| 4145127
`dev` and `run` take a required positional `APP_MODULE` (the ASGI app, e.g. `myapp.main:app`); `audit` takes an optional positional `PATH` (the codebase root, default `.`; a project root resolves to its single application package, see [§8.4](#84-the-audit-tool)).
=======
`dev` and `run` take a required positional `APP_MODULE` (the ASGI app, e.g. `myapp.main:app`), import it from the project root of the nearest `pyproject.toml`, also when started in a directory inside the project, and exit 1 when started in the directory above it, where the project directory would pass for the package. `--workers` and `--worker-port-base` apply to the process topology; the single one ignores them with a warning. `--isolate` with an explicit `--topology single` exits 1; `audit` takes an optional positional `PATH` (the directory whose subdirectories are the module candidates; by default the application package of the project in the current directory, see [§8.4](#84-the-audit-tool)).
>>>>>>> 26ac8f8

`migrate` applies the packaged outbox and broker migrations and `REVISION` defaults to `head` ([§10.1](#101-postgres-outbox-store)). It only upgrades: a database already past `REVISION` stays as it is, exit 1, and the message names the revision it is at. An error names the setting that holds an unusable URL and never shows the password. `outbox failing` lists publications that are failing but not yet dead-lettered ([§7.5](#75-maintenance-operations)). `broker dead-letter` lists dead-lettered broker deliveries, or resubmits them with `--retry-all`, on the database, shm and redis-streams brokers. `broker drop-group` removes a retired module's consumer group, with its subscriptions and undelivered work, from the shm or database broker; `--target` limits it to one target (repeatable), it refuses a group a current module or a recent consumer still uses unless `--force`, and it asks for confirmation unless `--yes`, checking again after the answer that the group did not become live while the prompt waited.

`extract`, `k8s-manifest`, and `openapi` bootstrap and import configured
application modules to derive artifacts; they are build-time tools for trusted
source. Extraction writes a wheel-buildable project through a staging
directory and rejects output symlinks, output inside the source package,
non-empty targets, and any symlink in the copied source. `extract` and
`k8s-manifest` also read the app in `<package>/main.py`, or in a `main.py` beside
`pyproject.toml` that builds one, in a process of its own,
and warn on stderr about what it sets up that no worker runs. Kubernetes
names are RFC-1123 labels with stable hashes for long inputs, ports must be
1–65535, only supported broker environment contracts are emitted, the outbox and
the other settings a pod reads from its environment are passed when
`pyproject.toml` sets them to something other than their default,
settings without an environment variable are named for the image to carry, and the
contracts module is passed explicitly. OpenAPI generation requires the
`fastapi` extra and rejects incompatible collisions or duplicate operation IDs
instead of silently discarding definitions; the methods of one route, which
FastAPI gives one ID, each get their own (`..._get`, `..._post`). Like `audit`,
`k8s-manifest` exits 1 without writing when its `--output` file already exists,
unless `--force` is passed; `openapi` does so only when that file holds no
OpenAPI document. With `--output -` both write the document, and nothing else,
to stdout: what the application prints while it is imported goes to stderr.
`k8s-manifest` needs no broker URL, in production either, since the pods read it
from a Secret.

### Exit codes

Uniform across every command:

<<<<<<< HEAD
- **0** — success. Warnings may still have been reported (verify's WARNING-severity violations without `--fail-on-warnings`, `dev`'s startup boundary warnings, doctor's warn-tier checks, verify's and doctor's warning that no module was discovered).
- **1** — violations or user error *within a recognized command line*: failed verification, invalid flag **values**/arguments (typo'd `--mode`/`--topology` values are rejected loudly, never silently defaulted), configuration errors, unknown ids, missing uvicorn, unwritable `--baseline` paths.
||||||| 4145127
- **0** — success. Warnings may still have been reported (verify's WARNING-severity violations without `--fail-on-warnings`, `dev`'s startup boundary warnings, doctor's warn-tier checks).
- **1** — violations or user error *within a recognized command line*: failed verification, invalid flag **values**/arguments (typo'd `--mode`/`--topology` values are rejected loudly, never silently defaulted), configuration errors, unknown ids, missing uvicorn, unwritable `--baseline` paths.
=======
- **0** — success. Warnings may still have been reported (verify's WARNING-severity violations without `--fail-on-warnings`, `dev`'s startup boundary warnings, doctor's warn-tier checks).
- **1** — violations or user error *within a recognized command line*: failed verification, invalid flag **values**/arguments (typo'd `--mode`/`--topology` values are rejected loudly, never silently defaulted), configuration errors, a database that cannot be used, an event whose replay failed again, unknown ids, missing uvicorn, unwritable `--baseline` paths.
>>>>>>> 26ac8f8
- **2** — unexpected internal errors (a modupy bug; traceback printed to stderr) **and CLI usage errors** (a missing required argument, an unknown option): the CLI is built on click, whose convention exits 2 for usage errors — modupy follows it rather than fighting the framework.

<<<<<<< HEAD
`modulith verify` exits 0 when no ERROR-severity violations are reported (strict) or none are new relative to the baseline (ratchet); `--fail-on-warnings` opts in to failing on WARNING-severity findings too. `modulith doctor` exits 1 only when a check reports an error, so both drop into CI as a single line. When bootstrap discovers no module (`auto_discover` off, or a package with no module subpackages), both warn on stderr that the boundary checks had nothing to inspect, since every rule passes vacuously over zero modules.
||||||| 4145127
`modulith verify` exits 0 when no ERROR-severity violations are reported (strict) or none are new relative to the baseline (ratchet); `--fail-on-warnings` opts in to failing on WARNING-severity findings too. `modulith doctor` exits 1 only when a check reports an error, so both drop into CI as a single line.
=======
`modulith verify` exits 0 when no ERROR-severity violations are reported (strict) or none are new relative to the baseline (ratchet), and 1 when the package holds no module to check; `--fail-on-warnings` opts in to failing on WARNING-severity findings too. `modulith doctor` exits 1 only when a check reports an error, so both drop into CI as a single line.

With `--json`, stdout holds exactly one JSON document, or nothing when the command could not run; notes, warnings and what the application prints while it is imported go to stderr, and the exit code is the same as without it. `--help` of each command shows the document's keys. A later version may add keys.
>>>>>>> 26ac8f8

### `modulith dev` semantics

`modulith dev` is *almost* `uvicorn --reload` with quality-of-life additions:
- Runs the boundary verifier at startup and echoes violations as **non-fatal warnings** on stderr — the "warnings in dev, hard checks via `modulith verify` in CI" promise of [§3.2](#32-defaults-so-good-you-dont-change-them). A dev server must start even when the project is half-configured, so a failing check downgrades to a note; it never blocks the launch
<<<<<<< HEAD
- Names, also on stderr, each file with a `@listener` that no file of the application imports, as `modulith doctor` does (single process only)
- Shows a friendly banner with topology and detected adapters
- Prints one line per published event once its last listener is done, with the events published meanwhile indented below it: the publishing module, each listener with its duration, and for a failed one the exception's type and the application's line that raised it. An event saved in the outbox or sent to a broker says so, and its delivery has a line of its own. The lines hold names only, never an event's content or an exception's text. They need `--log-level` info or debug; `--no-events`, `production = true` and `modulith run` print none
||||||| 26ac8f8
- Shows a friendly banner with topology and detected adapters
- Prints one line per published event once its last listener is done, with the events published meanwhile indented below it: the publishing module, each listener with its duration, and for a failed one the exception's type and the application's line that raised it. An event saved in the outbox or sent to a broker says so, and its delivery has a line of its own. The lines hold names only, never an event's content or an exception's text. They need `--log-level` info or debug; `--no-events`, `production = true` and `modulith run` print none
=======
- Prints the banner of [§6.5](#65-the-friendly-banner) once at startup, and not again on a reload
- Prints one line per published event once its last listener is done, with the events published meanwhile indented below it: the publishing module, each listener with its duration, and for a failed one the exception's type and the application's line that raised it. An event saved in the outbox or sent to a broker says so, and its delivery has a line of its own, unless it fails: the log line of the failed attempt says what the next one is. The lines hold names only, never an event's content or an exception's text. They need `--log-level` info or debug; `--no-events`, `production = true` and `modulith run` print none
>>>>>>> 081e4a9
- Under `--topology=processes`, restarts every worker when a Python file of the project changes (uvicorn's reloader watches one process only). Code that does not import stops the workers, prints the error, and waits for the next change

**It is not a different way to run the app; it's a nicer way.** Users with muscle memory for `uvicorn` keep using `uvicorn`. The CLI is a progressive enhancement.

### `modulith run` semantics

`modulith run` is `modulith dev` minus reload, plus production-mode toggles. In `--topology=processes`, it spawns the supervisor. Designed to be the actual production entrypoint for users who want modupy to manage their topology, but optional — running each worker as a vanilla uvicorn process is also supported.

---

## Part XIII — Migration Strategy

### 13.1 Greenfield Adoption

```bash
uvx --from 'modupy[cli]' modulith init myapp --install   # the quickstart project, with its tests
cd myapp
uv run modulith dev myapp.main:app
uv run modulith add module billing                       # a module, its router and its test
```

By hand, a module is a subpackage of the application package, with no configuration.
Each needs an `__init__.py`: a directory without one is not a package, and discovery skips it.
A first event, listener and publish look like this:

```python
# myapp/contracts/__init__.py
from dataclasses import dataclass

from modulith import event


@event
@dataclass(frozen=True)
class OrderCreated:
    order_id: str


# myapp/inventory/__init__.py
from modulith import listener

from myapp.contracts import OrderCreated


@listener
async def reserve_stock(event: OrderCreated) -> None:
    print(f"reserving stock for {event.order_id}")


# myapp/orders/__init__.py
from modulith import publish

from myapp.contracts import OrderCreated


async def create_order(order_id: str) -> None:
    await publish(OrderCreated(order_id=order_id))
```

The first `publish()` bootstraps modupy ([§6.1](#61-lazy-bootstrap)): it discovers `contracts`, `inventory` and `orders`, registers `reserve_stock`, and calls it. Neither module imports the other, only the event in `contracts`.

### 13.2 Brownfield Adoption (the path that matters)

```bash
# 1. Install (the CLI needs the cli extra)
uv add 'modupy[fastapi,cli]'

# 2. Audit existing structure (writes MIGRATION.md by default; --output to change;
#    --force to replace a file that already exists.
#    Don't shell-redirect stdout onto the same file — the command already writes
#    the report there and echoes a short summary to stdout.)
modulith audit
# Review the proposed structure with the team

# 3. Restructure files into subpackages (no code changes yet)
mv app/views/orders.py myapp/orders/api.py
# ... etc

# 4. Generate baseline of existing violations
modulith verify --mode=ratchet --update-baseline

# 5. Add to CI
# verify: modulith verify --mode=ratchet
# Existing violations grandfathered; new ones blocked

# 6. Tighten gradually over weeks
# Each PR that fixes a baseline violation removes it via --update-baseline
```

### 13.3 The Three-Phase Migration

[MIGRATION_GUIDE.md](MIGRATION_GUIDE.md) has the full seven steps. In three phases:

1. **Install + audit + ratchet** (guide Steps 1–3). Boundaries enforced going forward; existing violations grandfathered, as in [§13.2](#132-brownfield-adoption-the-path-that-matters).
2. **Add events incrementally** (guide Step 4). Pick one cross-module call at a time; replace direct call with `publish` + `@listener`. Each migration is a single PR.
3. **Enable outbox** (guide Step 5). The steps are in [§7.2](#72-sqlalchemy-integration); verify outbox readiness with `modulith doctor`. Delivery is at least once, so listeners must be safe to run twice.

Process-per-module (guide Step 6) and true microservices extraction (guide Step 7) are optional later moves justified by data, not architecture.

---

## Part XIV — The Seven Gap Mitigations

Seven weak points in the design, each with a concrete mitigation.

### Gap 1: Cross-module event imports leak the source module

**Mitigation:** the contracts module pattern ([§5.3](#53-the-contracts-module-pattern)). Events live in `myapp.contracts.*`, a sink in the dependency graph. Verifier treats it specially. For distributed deployments, `contracts` becomes versioned (a dedicated `schema_version` broker header is planned — see [§5.3](#53-the-contracts-module-pattern) for what ships today).

### Gap 2: The "modupy now, microservices later" promise has a hidden cliff

**Mitigation:** module-level data ownership rules ([§8.1](#81-the-default-rules)) + `modulith doctor` ([§8.5](#85-the-doctor-command)). Users see their split-readiness as a number. We document the cliff explicitly: "no rewrites for the messaging layer; database boundaries are a separate decision." The tooling covers part of the data half:

- `doctor`'s process-split readiness check counts cross-module table references (not just imports) and reports tables not prefixed with their owning module's name
- the verifier's `data-ownership` rule detects `ForeignKey("table.col")` string literals pointing at another module's table, not just `Table()`/`__tablename__` declarations
- a per-module Postgres schema setting (`broker_options.schema`/`MODULITH_BROKER_SCHEMA` for the broker, `modulith migrate --schema`/`MODULITH_DB_SCHEMA` for migrations) gives modules physically separate storage
- `modulith extract` refuses (without `--force`) to scaffold a module that still shares a table with another module

What remains manual: actually moving a shared table's data to its owning module, and choosing the schema-vs-prefix convention per table. The tooling detects and reports the coupling; it does not resolve it.

Enabling a named migration schema does not move existing data. If the target
has no Alembic history while `public` contains modupy tables or history, the
migration refuses to create a second history until operators back up,
explicitly move and verify the data, and rerun it.

### Gap 3: The async assumption is hostile to existing FastAPI codebases

**Mitigation:** `publish_sync()` and sync `@listener` support ([§5.2](#52-sync-vs-async)). The framework detects the calling context (running loop or not) and does the right thing. Sync listeners run in the executor, async run directly.

### Gap 4: Decorator-based listener registration creates import-order dependencies

**Mitigation:** the manifest file ([§5.4](#54-the-manifest-file)) and a startup verification check that compares declared listeners to actually-registered listeners. Mismatches fail loudly with file:line.

### Gap 5: Testing is genuinely harder than the docs admit

**Mitigation:** the bundled pytest plugin, installed via `modupy[test]` ([Part XI](#part-xi--testing)). Auto-reset between tests, subprocess-per-test for isolation, Scenario API for event-driven flows.

### Gap 6: No story for adopting modupy on existing codebases

**Mitigation:** ratcheting verifier ([§8.3](#83-ratcheting-mode)) + `modulith audit` ([§8.4](#84-the-audit-tool)). The adoption path is in [§13.2](#132-brownfield-adoption-the-path-that-matters) and [MIGRATION_GUIDE.md](MIGRATION_GUIDE.md).

### Gap 7: The plugin ecosystem might never form

**Mitigation:** reframe the positioning. Plugin system is for internal modularity, not for community ecosystem. First-party adapters cover the Postgres outbox, durable local SHM, Redis Streams, relational-database brokering, and OpenTelemetry; Kafka and RabbitMQ remain Phase 4. Community plugins are nice-to-have, not required for success.

---

## Part XV — Implementation Roadmap

The phases and their live status are in [ROADMAP.md](ROADMAP.md). Phase 0 (Foundation), Phase 1 (Core), Phase 2 (Tooling and observability) and Phase 3 (Process-per-module runtime) are code complete. Phase 4 (Ecosystem adapters) is built when users ask for it.

---

## Part XVI — File Inventory

What each file is. [ROADMAP.md](ROADMAP.md) holds the live delivery status, and the Status column below matches it.

### Status legend
- ✅ — Built and tested
- ⏳ — Planned, not yet started

### Core package: `modulith/`

| File | Status | Notes |
|---|---|---|
| `__init__.py` | ✅ | Public API exports |
| `types.py` | ✅ | Public dataclasses and enums for module metadata, event publications and boundary violations |
| `protocols.py` | ✅ | `PublicationStore`, `EventSerializer`, `Broker`, `Consumer`, `HealthAwareConsumer` |
| `hooks.py` | ✅ | The 13 hookspecs |
| `markers.py` | ✅ | hookimpl re-export |
| `brokers.py` | ✅ | BrokerRegistry |
| `manager.py` | ✅ | create_plugin_manager |
| `config.py` | ✅ | Configuration + load_configuration |
| `discovery.py` | ✅ | detect_application_package |
| `event_bus.py` | ✅ | InMemoryEventBus |
| `runtime.py` | ✅ | Runtime singleton |
| `decorators.py` | ✅ | @event, @listener, publish, configure |
| `serializers.py` | ✅ | JsonEventSerializer (default EventSerializer, `allowed_event_types` allowlist) |
| `sync.py` | ✅ | publish_sync, sync listener support (Phase 1) |
| `manifest.py` | ✅ | declare_module API (Phase 1) |
| `audit.py` | ✅ | Codebase analysis (Phase 2) |
| `doctor.py` | ✅ | Health diagnostics (Phase 2) |
| `cli.py` | ✅ | Typer-based CLI (Phase 1) |
| `_uvicorn.py` | ✅ | The timeouts of the uvicorn servers `modulith run`, `modulith dev`, the generated manifests and extracted images start |
| `_worker.py` | ✅ | Per-module FastAPI app generator (Phase 3) |
| `_bootstrap_failure.py` | ✅ | One-line messages for the bootstrap errors a configured URL causes, shared by the CLI and the worker |
| `_consumer.py` | ✅ | BrokerConsumer: per-worker stream subscription + dispatch (Phase 3) |
| `supervisor.py` | ✅ | Process orchestration (Phase 3) |
| `_inspect.py` | ✅ | The subprocess `modulith run` bootstraps the application in under the process topology, so the supervisor imports no application module; `k8s-manifest` and `extract` check the application's `main.py` in it |
| `proxy.py` | ✅ | Reverse proxy (Phase 3) |
| `testing.py` | ✅ | pytest plugin entry points (Phase 2) |
| `_test_modules.py` | ✅ | Internal: which copy of the application's modules a `modulith_app` test gets |
| `__main__.py` | ✅ | `python -m modulith`, the same entry point as the `modulith` command |
| `_claims.py` | ✅ | Claim strategies (`lease`, `advisory_lock`, `none`) and the store capabilities the outbox sweep checks for |
| `_errors.py` | ✅ | The text of an application's exception for logs, spans and stored errors, even when its `__str__` raises |
| `_health_failures.py` | ✅ | Broker-operation failures that hold a consumer's health at `degraded` |
| `_dev_events.py` | ✅ | The event log of `modulith dev`: one line per published event |
| `_terminal.py` | ✅ | Prints marks such as ✓ where the output is not UTF-8 |
| `_error_text.py` | ✅ | Listener and store errors as one line: safe to store in any database, without secrets |
| `_shutdown.py` | ✅ | Bounded cancellation for consumer shutdown |
| `_starter.py` | ✅ | `modulith init`: the starter project, the quickstart example file for file; `modulith add module`: a new module |
| `_skill.py` | ✅ | `modulith skill install`: copy the packaged skill into a skills directory |
| `skill/` | ✅ | The Agent Skill that teaches AI coding assistants modupy: `SKILL.md` and its `references/` |
| `_events.py` | ✅ | `modulith events`: who publishes each event, who listens, and which listeners never run |
| `_schemas.py` | ✅ | The committed record of event schemas, and what a change to an event class breaks |
| `extract.py` | ✅ | `modulith extract`: scaffold a standalone service from one module |
| `k8s.py` | ✅ | `modulith k8s-manifest`: a Deployment and Service per module plus one Ingress |
| `openapi.py` | ✅ | `modulith openapi`: build each module's OpenAPI document and merge them |
| `py.typed` | ✅ | PEP 561 marker: type checkers read the package's inline annotations |
| `_alembic.py` | ✅ | Internal: the `alembic.plugins` entry point that keeps the application's `--autogenerate` from dropping modupy's tables, and the check behind the warnings about it |
| `_outbox_cli.py` | ✅ | Internal: what the `modulith outbox` commands do and print, as lines and as JSON, and the one line for a database they cannot use |

### Built-in plugins: `modulith/builtin/`

| File | Status | Notes |
|---|---|---|
| `__init__.py` | ✅ | Regular package: its docstring says the built-ins are ordinary first-party plugins with no special privileges |
| `discovery.py` | ✅ | Default subpackage walker |
| `verifier.py` | ✅ | AST-based boundary verification (Phase 1) |
| `_source.py` | ✅ | Internal: the one source scan behind verify, doctor, events, docs, audit and extract |
| `outbox.py` | ✅ | Outbox plugin core, calls store adapter (Phase 1) |
| `observability.py` | ✅ | OTel auto-instrumentation (Phase 2) |
| `docs.py` | ✅ | Mermaid + canvas generation (Phase 1) |

### Storage adapters: `modulith/adapters/`

| File | Status | Notes |
|---|---|---|
| `__init__.py` | ✅ | Regular package: its docstring lists the shipped adapters and the extra each needs |
| `postgres_outbox.py` | ✅ | SQLAlchemy + Postgres PublicationStore, alembic migrations (Phase 1) |
| `redis_broker.py` | ✅ | Redis Streams Broker (Phase 2) |
| `db_broker.py` | ✅ | Postgres/MySQL/SQLite database broker |
| `shm_broker.py` + `_shm_*.py` | ✅ | SQLite-authoritative local broker + advisory mmap hints |
| `_state_path.py` | ✅ | Private package-namespaced broker state paths |
| `_polling_consumer.py` | ✅ | Shared lifecycle of the durable polling consumers behind the SHM and database brokers |
| `_consumer_protocol.py` | ✅ | `PollingBroker`: the store operations a polling consumer needs |
| `_delivery_dispatch.py` | ✅ | Concurrent delivery and fenced completion for polling consumers |
| `_stream_dispatch.py` | ✅ | The same concurrent delivery for the Redis Streams consumer |
| `_dead_letter.py` | ✅ | The dead-letter shape `modulith broker dead-letter` reads from any adapter |
| `alembic.ini` | ✅ | Alembic configuration for the packaged migrations; its `sqlalchemy.url` is empty because `migrations/env.py` takes the URL from `-x url=` or `MODULITH_DB_URL` |
| `migrations/` | ✅ | The packaged Alembic environment and revision chain for the outbox and broker schemas: `env.py`, `script.py.mako`, `version_table.py` (keeps the revision in `modulith_alembic_version`) and `versions/` |
| `kafka_broker.py` | ⏳ | Kafka Broker (Phase 4 — not shipped, see §10.3) |

### Tests: `tests/`

One `test_*.py` module per area, including testcontainers-backed integration
suites (see Appendix B). The directory is the inventory.

### Examples: `examples/`

Three runnable examples of growing scale, two for AI products, then three single-file extension references.

| Example | Status | Notes |
|---|---|---|
| `quickstart/` (package `myapp`) | ✅ | Small: three modules plus contracts, wired purely through events; the same code runs single-process and under `--topology=processes`. No infrastructure |
| `demo_app/` (package `shop`) | ✅ | Mid: three modules plus contracts with per-module persistence, idempotent listeners, the durable outbox through `outbox_url`, `modulith migrate` and the outbox CLI, and process-per-module on the default SHM broker. A SQLite file; Docker only to swap in Postgres and Redis |
| `marketplace/` (packages `marketplace`, `marketplace_platform`) | ✅ | Large: seven modules plus contracts, with a separate platform package registered as a plugin. Docker Postgres |
| `agent_desk/` (package `desk`) | ✅ | Mid: a help desk whose LangGraph agent runs in a process of its own, with a benchmark of the API while the agent hangs, blocks or crashes |
| `ai_studio/` (package `studio`) | ✅ | Mid: a shop's reviews with three AI modules of different shapes, one of them in a process of its own |
| `naming_convention_verifier.py` | ✅ | Reference: a custom verification rule |
| `redis_streams_broker.py` | ✅ | Reference: a producer-side broker adapter (example scheme `redis-streams-example`); cross-process delivery also needs a consumer for the same scheme |
| `versioned_json_serializer.py` | ✅ | Reference: a custom outbox storage serializer |

### Top-level

| File | Status | Notes |
|---|---|---|
| `pyproject.toml` | ✅ | Project metadata, dependencies, entry points, CLI script |
| `README.md` | ✅ | The first thing users read |
| `SPEC.md` | ✅ | This document |
| `ROADMAP.md` | ✅ | Phase plan with checkboxes (live status source) |
| `MIGRATION_GUIDE.md` | ✅ | How to adopt on existing codebases |
| `LICENSE` | ✅ | Apache 2.0 |

### Packaging

modupy is one distribution, and its optional parts are **extras** (see
[Part X](#part-x--built-in-adapters)): the test plugin is `modupy[test]`, the
Postgres outbox is `modupy[postgres]`, the Redis broker is `modupy[redis]`. A
standalone `pytest-modupy` package remains a possible later split, and a Kafka
adapter (whether extra or package) is Phase 4.

---

## Appendices

### Appendix A — pyproject.toml

[`pyproject.toml`](pyproject.toml) holds the version, the dependencies, every extra and the entry points. This document does not copy them, so they cannot drift.

### Appendix B — Test Strategy

Three layers:

1. **Unit tests** (`tests/test_*.py`) — fast, isolated, no I/O. Cover individual modules. The Postgres outbox adapter is exercised here against in-memory SQLite so the bootstrap/retry/dead-letter logic is covered with zero external services.
2. **Integration tests** — exercise the full bootstrap + dispatch flow. Use the fake-app fixture in `test_zero_config.py` as the template.
3. **End-to-end tests** (`tests/test_*_e2e.py`, `test_*_integration.py`, `test_migration_postgres.py`) — real Postgres, MySQL and Redis, and real `uvicorn` subprocess workers, provisioned on demand by [testcontainers](https://testcontainers.com) (`postgres:16`, `mysql:8.0` and `redis:7`). They cover the outbox against real Postgres (including the Alembic migration and `FOR UPDATE SKIP LOCKED`), Redis Streams consumer-group delivery / `XAUTOCLAIM` reclaim / dead-lettering, cross-process event delivery, and the process-per-module supervisor + proxy. Marked `@pytest.mark.integration` and gated behind Docker — they auto-skip when no daemon is reachable, so the default `pytest` run stays hermetic.

Running them:

```bash
pip install -e '.[integration]'   # the `integration` extra in pyproject.toml: testcontainers and the database drivers
pytest -m integration             # spins up Postgres, MySQL and Redis containers
```

Set `MODULITH_TEST_POSTGRES_URL` / `MODULITH_TEST_MYSQL_URL` / `MODULITH_TEST_REDIS_URL` to run against pre-existing services instead of containers (e.g. a CI service container).

Coverage floors enforced in CI: 90% line coverage on the core package and 100% on the outbox plugin (the hardest piece), alongside crash-recovery tests with random kill timing.

### Appendix C — Documentation

Documentation makes or breaks adoption. The set that ships in the repository:

- **[README.md](README.md)** — the 5-minute pitch + zero-config example + link to deeper docs
- **[Architecture guide](docs/ARCHITECTURE.md)** — for users who want to understand how it works
- **[Migration guide](MIGRATION_GUIDE.md)** — for brownfield adoption
- **[API reference](docs/API_REFERENCE.md)** — generated from docstrings by `scripts/gen_api_reference.py`
- **[Cookbook](docs/COOKBOOK.md)** — short recipes for common patterns (publish-then-listen, outbox with FastAPI, process-per-module deployment)
- **[Deployment guide](docs/DEPLOYMENT.md)** — single-process, process-per-module and distributed topologies
- **[Stability guide](docs/STABILITY.md)** — API stability and versioning
- **[Agent Skill](modulith/skill/SKILL.md)** — the same knowledge for AI coding assistants, shipped in the wheel and copied into a project by `modulith skill install`
- **[Contributing](CONTRIBUTING.md)** — development setup, tests and the pull request checklist

### Appendix D — Versioning Policy

The versioning policy, and which parts of the API are stable, are in [docs/STABILITY.md](docs/STABILITY.md).

### Appendix E — Decision Log

Major decisions and their rationale.

- **Why pluggy?** Most pythonic plugin system, used by pytest for a decade. Rebuilding it badly is real risk; rebuilding it well is just rebuilding pluggy.
- **Why three plugin shapes?** Drivers, dispatch, hooks have genuinely different shapes. Forcing all into one mechanism makes the wrong one awkward.
- **Why lazy bootstrap?** "Just import and use" is the adoption-critical UX. Eager bootstrap requires explicit setup which adds learning curve.
- **Why contracts module?** Spring uses module-public events; we add a separate contracts package because it's cleaner for distributed deployment versioning.
- **Why ratcheting verifier?** Brownfield is where adoption happens. Without ratcheting, modupy is for new projects only.
- **Why subprocess-per-test in pytest plugin?** Python's import system is global and side-effectful. Subprocess is the only correct isolation; cost is acceptable for integration tests.
- **Why Mermaid over PlantUML?** Renders natively on GitHub/GitLab. PlantUML needs a separate server.

---

*End of the design document. The source tree contains the code referenced throughout.*
