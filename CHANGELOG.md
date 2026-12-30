# Changelog

All notable changes to modupy are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/),
and this project adheres to [Semantic Versioning](https://semver.org/).

---

## [Unreleased]

**Upgrading from 0.13.2?** This is what most projects need. The [upgrade checklist](#upgrade-checklist) at the end of this section has every step, and the way back.

1. Install it in a branch and run `modulith doctor`. It exits 1 and names the fix when your app would not start.
2. Run `modulith verify` without `--mode=ratchet`. It finds more than before, above all listeners that never run because nothing imports their file, and events that are never published because an `await` is missing.
3. Run your tests. A `@listener` that could never run, and a `publish()` of something that is no event, now raise.
4. If you use the outbox or a broker, look for event fields annotated `Sequence`, `Mapping`, `Set` or `TypedDict`: listeners get `Line` objects where they got dicts.
5. If you use the outbox, run `modulith migrate`. On SQLite it adds two indexes.
6. Update the processes that listen to events before the ones that publish them, and add no field to an event in the same deploy.
7. If nginx runs on the same host as `modulith run --topology processes`, start modupy with `FORWARDED_ALLOW_IPS=127.0.0.1`.
8. If multiple modules register the same helper or partials of it, [drain or map old listener ids](MIGRATION_GUIDE.md#partials-of-shared-functions) before upgrading.

### Added

#### Start and learn

- `modulith init NAME [DIR]` writes a runnable starter project: three modules, two events, a FastAPI app and its tests, with no database or broker to set up. `--install` creates `.venv` with the dependencies, `--empty` leaves out the sample modules, `--ci github` adds a workflow that runs `modulith verify`, pytest and ruff, and `uvx --from 'modupy[cli]' modulith init myapp --install` needs nothing installed first. It never overwrites
- `modulith add module NAME` adds a module with a router and a test, and mounts the router in `main.py`. When it cannot mount it, as with an app from a factory, it says why and prints the lines to add
- `modulith skill install` gives AI coding assistants a working knowledge of modupy: it copies the Agent Skill that now ships in the wheel to `.claude/skills/modupy` and `.agents/skills/modupy`, where Claude Code, Codex, Cursor, Gemini CLI, GitHub Copilot and OpenCode read it. Run it again after an upgrade

#### See what your events do

- `modulith events` shows, for every event, who publishes it and who receives it, with a `file:line` for each, and what is not connected. It needs no manifests, database or broker, and `modulith events OrderCreated` or `modulith events payments` shows only that
- `modulith dev` prints one line per published event: who handled it, how long each listener took, and what failed at which line of your code. It marks a listener that `blocked the event loop`, as `time.sleep` or a sync HTTP client in an `async def` does, with what to do about it. It never prints an event's content, and `--no-events` turns it off
- `modulith outbox log [TEXT]` shows what happened to recent events, listener by listener, and `modulith outbox log o-123` follows one order through all of them, as long as the events carry its id
- `modulith dev --topology processes` reloads: a changed file restarts every worker, and code that does not import prints its error and waits for the next change

#### Never lose an event

- `transaction()` from `modulith.builtin.outbox` opens a session, binds it to the outbox, commits and unbinds in one block: `async with transaction(sessionmaker) as session:`, or `with` for sync SQLAlchemy. `bind_session` and `unbind_session` keep working
- `modulith events --update-schemas` records the fields of every event, a published or received class without `@event` included, in `.modulith-event-schemas.json`. Commit it, and `modulith verify` fails on a change that events already stored cannot survive, and names the safe way (`event-schema`)
- `renamed_listeners` under `[tool.modulith.outbox_options]` delivers the events saved for a listener you have since renamed or moved: `"myapp.payments.charge" = "myapp.payments.charge_card"`
- `modulith outbox status` counts the waiting events whose listener no module registers any more (`no listener:`)
- `modulith outbox dead-letter --event OrderCreated` and `--listener payments` narrow the list and `--retry-all`, and name what is dead-lettered when nothing matches. `modulith outbox purge --dry-run` counts what a purge would delete
- `pool_size`, `max_overflow` and `pool_pre_ping` under `[tool.modulith.outbox_options]` set up the outbox's connection pool. `pool_pre_ping` also works in `broker_options` of the `database` broker
- `EventPublication.is_dead_lettered`, and optional methods and keywords that a store of your own can add. [STABILITY.md](docs/STABILITY.md) lists them

#### Run and deploy

- `modulith run` and `dev` with one process per module say when the application is up, `ready on http://127.0.0.1:8000 after 2.4s: every worker answers`, which workers a slow start or stop still waits for, and when a restarted worker answers again
- A request for a module whose worker is still starting waits for it, up to 10 seconds, and then gets `503` with `Retry-After: 2`. It got `502 backend unreachable` within a second
- Kubernetes manifests let a stopping pod serve for 5 more seconds, through a `preStop` hook, until the ingress and the nodes have taken it off their lists. Requests that arrived in those seconds failed on every deploy. The hook runs `python`, so an image of your own needs it on its `PATH`
- A `redis-streams` worker logs an ERROR with the number of events that `max_stream_len` trimmed before the module read them (Redis 7)
- A broker from a plugin can implement `subscriber_groups(targets)`, so that an event reaches other processes also when its publisher listens to it. Without it a worker logs one WARNING that names the events it keeps in memory. The [cookbook](docs/COOKBOOK.md) has the code in section 11

#### Check and automate

- `# modulith: ignore[<rule>]` at the end of a line accepts one violation of that rule on that line, in `verify` and in the strict start. One that silences nothing is a warning (`unused-ignore`)
- `modulith verify` fails on a file with listeners that nothing imports (`listener-not-imported`), whose events were dropped while every check passed, and names the import to add. It warns about a directory with Python files and no `__init__.py` (`missing-init`), which is no module, so its imports passed unseen
- `modulith verify` fails on a `publish(...)` without `await` (`publish-not-awaited`), also in `main.py`, and says what to write. The event was never published, and only Python's `RuntimeWarning` showed it
- `--json` on `verify`, `doctor`, `info`, `events`, `broker dead-letter` and `outbox status`, `log`, `failing` and `dead-letter` prints one JSON document on stdout, with the same exit code
- `modulith doctor` also connects to the configured broker, and exits 1 when it does not answer within five seconds or when a worker could not start. It exited 0 with a broker that was down
- A misspelled `broker_options` key, an option of another broker, an unknown `[tool.modulith.verify]` key, a near miss of a `MODULITH_*` variable and a `[tool.modulith.subscriptions]` key that names no module are logged as a WARNING that says which one you meant. They were ignored without a word
- `modulith run`, `dev`, `k8s-manifest` and `extract` warn about what one process per module changes: a login check, middleware, exception handler or startup call, such as `create_tables()`, in `main.py` that no worker runs, routes that become public, URLs that answer 404 there, and WebSocket routes, which the proxy does not forward
- `modulith openapi --output -` and `modulith audit --output -` write to stdout, and `modulith docs` takes `--output`

#### Tests and editors

- The `modulith_database` fixture gives a test a real outbox in a SQLite file of its own, migrated and with no connection left open, and `await eventually(check)` from `modulith.testing` waits for what a listener does. They replace the fixture and the polling loop of the cookbook, which every project had to copy
- A `scenario` that misses its event says why: the likely cause, then each published event, who received it and what became of it. One `scenario` can run several steps, each ending in `.within()`
- `modulith_app`, `scenario` and `configure()` are typed: `expect_event(PaymentReceived).within(2)` is a `PaymentReceived` for a type checker. An `@externalized` class keeps its type, where Pyright saw `Any`

### Changed

#### Events and listeners

- Listeners behind the outbox or a broker get real objects in fields annotated `Sequence`, `Mapping`, `Iterable`, `Set`, `TypedDict`, `NamedTuple` or a `type` alias, where they got plain JSON. An `int` field keeps `1.5`, where it became `1`. The table is in [MIGRATION_GUIDE.md](MIGRATION_GUIDE.md#from-0132-event-values)
- With the outbox or a broker, `publish()` raises `TypeError` for an event that no listener could read back, and names the field: a value that does not fit its annotation, an object of a subclass without its own `@dataclass`, two `dict` keys that become one, an event nested more than 200 deep, or a constructor that does not take the stored fields. It was sent, and failed or changed where nobody looked. A value that arrives as another type, such as a `datetime` under `Any`, logs one WARNING
- `publish()` also raises `TypeError` for what is no event: a class in place of an object, `None`, and a dict or another builtin value that no listener takes
- `@listener` refuses a function that no event could ever run: a `yield` in the body, a second required parameter, `event: object`, or `@listener(OrderCreated)`
- `configure()` raises for a name it does not know, at the call
- A `publish()` outside a transaction that the broker would refuse, such as one over `max_payload_bytes`, fails before any listener runs, so a retry repeats nothing. What is sent is the event as you published it, also when a listener changes it
- `sys.exit()` in a listener is a failure of that listener: `publish()` raises `RuntimeError`, and an outbox or broker delivery is retried and then dead-lettered. It used to stop the server or worker, which met the same event again at every restart. A listener's own `CancelledError` is a failure of the same kind
- An exception that a plugin raises in `modulith_after_event_published` is logged. It failed a publish whose listeners had already run. To refuse an event, raise in `modulith_before_event_published`
- A listener that fails logs one line per attempt, `listener myapp.inventory.reserve failed for OrderCreated (attempt 1 of 5, next try in 50 ms): KeyError: 'sku'`, with the traceback on the first. It is an ERROR with a broker, and a WARNING with the outbox. An outbox event used to fail ten times without a log line
- With the outbox on, the first event of each type published outside a transaction logs a WARNING: it is delivered at once and not saved
- After a commit at most 10 events are delivered at a time (two thirds of `pool_size` + `max_overflow`), so the outbox leaves your application a third of its connections. A burst used to open a connection for each event until the pool was empty, and some listeners then ran twice
- The startup banner is three lines: the modules, then `package=myapp, outbox=memory, broker=memory, topology=single`, and a line about the outbox when it is off. `ready` is no longer logged
- A test suite inside the application package (`myapp/tests/`) is no longer imported at startup or given a worker. A module that is only named `tests` stays one
- Storing an event that holds a list of 20 dataclasses takes a twentieth of the CPU time it did, and reading it back about a thirteenth (Python 3.13)

#### Verifier and tools

- `modulith verify` also follows a use through a module object (`from myapp import orders`, then `orders._orders`), an alias, a quoted annotation and a single-file `contracts.py`, and it reads a type that FastAPI builds (`Depends(X)`) as used at run time. `strict_boundaries` only logs what 0.13.2 did not see, so an app that starts keeps starting
- `verify` says what it read (`✓ no boundary violations (4 modules, 12 files)`), reports one violation per imported name, each at its own line, and says what to write instead. Test suites inside the package, hidden directories and virtualenvs are no longer checked. A file that cannot be read or parsed is a violation (`parse-error`), no longer a crash
- The ratchet compares what is coupled to what instead of the text of the message. Moving an import, renaming its file, reordering names or fixing one of several no longer turns `verify --mode=ratchet` red; one more name, or the same name in one more file, does
- `modulith doctor` prints the problems first, each with its next step, then one line per check that passed
- A refused setting names the file, variable or call that set it and suggests the nearest accepted value. A wrong package name, a malformed URL, a missing driver, an unreachable server and a missing table are one line that says what to do, instead of up to 240 lines of traceback
- `modulith k8s-manifest` needs `--force` to replace a file. `modulith openapi` replaces its own document without it, and refuses to replace anything else
- `modulith outbox retry`, `purge` and `dead-letter --retry-all` first print which database they are about to change, and the retry commands exit 1 when a listener failed again
- `modulith docs` draws the events and imports it finds in the code, with or without manifests, and deletes the page of a removed module unless you edited it
- `modulith audit` audits `[tool.modulith] package`, no longer counts `main.py` as a module, and says how many imports `verify` flags. A finished modupy project scores 100 instead of 60 or less
- `modulith dev` and `run` refuse an app without its attribute (`modulith dev shop`) and show a full one, and `--topology single` wins over `pyproject.toml`

#### Processes and brokers

- The proxy of the process topology believes `X-Forwarded-For` and `X-Forwarded-Proto` only from the addresses in `FORWARDED_ALLOW_IPS`, and from nobody when it is unset. 0.13.2 believed every client on the same host. It logs one WARNING when it ignores such a header
- A worker receives the `Host` the client sent, so `request.base_url` is the public address
- `redis-streams`: a worker runs up to `dispatch_concurrency` listeners at once (10 unless set) instead of one, reads each stream on its own and renews its claim while a listener runs. `XINFO CONSUMERS` lists a consumer named `modulith:released`, which holds failed and handed-back events until a worker takes them; leave it in place
- Every broker logs an outage the same way: one traceback when it starts, one line a minute while it lasts and one when the broker answers again. Before, every retry logged a traceback, thousands of lines a minute
- With one process per module, a request is one log line, the proxy's, and it ends with the worker that answered: `"GET /orders/ord-1 HTTP/1.1" 200 OK (orders)`. An ERROR in a worker is an ERROR in the output of `modulith run`, and `--log-level` also sets the loggers of your own modules
- `modulith run` and `dev` with one process per module refuse to start when another program holds a worker's port, with the port, the module and `--worker-port-base` in the message. They restarted the workers in a loop
- `modulith run` keeps an idle client connection open for 75 seconds instead of 5, and generated containers for 620, so a load balancer in front no longer reuses a connection that was just closed. `UVICORN_TIMEOUT_KEEP_ALIVE` sets another value
- Ctrl-C and SIGTERM end `modulith run` after at most 30 seconds and `modulith dev` after at most 3 while a stream or another request is still open. On Linux and macOS, a process that a worker started ends with it
- The `database` broker runs its transactions in READ COMMITTED on PostgreSQL and MySQL. On a MySQL server with `binlog_format=STATEMENT`, which refuses that level, it logs a WARNING and stays on REPEATABLE READ
- `retention_age_seconds` on the `database` broker counts from when a delivery was handled or dead-lettered, not from when its event was published
- `modulith k8s-manifest` writes the outbox, observability and strictness settings that your `pyproject.toml` changes from their default, every option of the broker that has a variable, and names each setting that only the image's `pyproject.toml` can carry
- The engines that modupy builds for the outbox and the `database` broker test a pooled connection before each use, one more round trip, so the first call after a database restart no longer fails. `pool_pre_ping = false` turns it off

#### Dependencies

- The `postgres` and `database` extras need Alembic 1.18 (it was 1.13), `postgres` needs psycopg 3.3.9 (3.1), modupy itself pluggy 1.4 (1.3), and `test` pytest-asyncio 0.23.4 (0.23). `database` accepts cryptography 51

### Fixed

#### Events that were lost or stuck

- Workers recognize failed partials in older mixed broker headers and keep shared listener bindings distinct. A worker importing a helper from a sibling no longer treats the sibling's own outbox row as its legacy alias
- Database claims cancelled at commit return unstarted rows. SQLite lease renewals wait for readers that would otherwise block commit
- Orders and billing can each register a partial of the same shared function. Delivering to orders no longer silently acknowledges billing's copy. Consumers also recognize older module-only headers when replaying stored events
- A savepoint opened before the outbox was configured can roll back without its events resurfacing at the next commit. A worker whose claim was taken over can no longer complete the new owner's delivery
- Database and shared-memory workers keep taking fresh deliveries when retries pile up. Lease renewal accounts for time spent waiting on a SQLite writer, and stopping a shared-memory worker releases claims still being acquired
- JSON round trips preserve empty dataclasses with class constants, dictionaries that resemble union tags and optional type aliases. Publishing refuses an enum key that would arrive as a different member
- A bootstrap retry keeps package settings and avoids registering a hook's listener twice. An observer's cancellation no longer hides the original listener failure, and a vetoed event no longer silences subsequent development logs
- Nested `publish_sync()` calls from `asyncio.to_thread` can make progress with a single default worker. The daemon loop releases its first event, and shutdown reports a store's own timeout
- **Your own `alembic revision --autogenerate` no longer drops modupy's tables.** It proposed `op.drop_table('event_publications')`, and applying that destroyed every undelivered event. modupy now registers an Alembic plugin that leaves its tables out of the revision, and `modulith migrate` and `modulith doctor` warn when the protection is missing or a revision already drops one
- **`modulith migrate` leaves your application's own `alembic_version` table alone.** When your revision had the name of one of modupy's, such as `0001_initial`, 0.13.2 moved it to `modulith_alembic_version` and dropped your table
- Under the process topology, an event whose publisher listens to it as well no longer stops reaching other modules, and a listener in a shared file runs once per event instead of once per worker that imports the file
- On MySQL and MariaDB, the `database` broker failed about 4 % of publishes with a deadlock while events were consumed at the same time, and without an outbox those events were lost
- `modulith k8s-manifest` says so when the outbox is configured only in the shell you run it in. The pods ran with the in-memory outbox and nothing told you
- Without a configured package, a first `publish()` from a background task, a test, or a `bootstrap()` in a `main.py` beside the package made modupy take `starlette` or `main` for the application, and every event was dropped
- An event whose listener was registered after the first publish, for example by a file a route imports, was saved and then dead-lettered as "not in the allowed event types"
- A session that went away without `unbind_session()` kept taking the events published after it, and `session.expunge_all()` before the commit removed the events but kept the rows
- Events saved through a synchronous SQLAlchemy session are delivered right after the commit, instead of up to a minute later
- The outbox retry loop no longer stops at an error text, a timestamp or a trace context it cannot store or read, nor when a listener raises `asyncio.CancelledError`. It works off a backlog without a pause, where it delivered at most 100 events per 30 seconds, and neither older events that wait for their retry nor another module's events hold up one that is due
- An event with a field the running version does not declare is delivered without that field and with a WARNING, instead of failing during a rolling deploy or after a rollback. A new field in a class inside the event still fails, so update the processes that listen first
- Stored values that could never be read back now arrive: a `Literal` beside another type, an enum with values of different types, a `datetime` in a `date` field, a union behind a `type` alias. Retry such dead letters with `modulith outbox retry`
- `modulith outbox retry` and `dead-letter --retry-all` reach an event that died under a lower `dead_letter_after_attempts` than today's, and one whose process died, as soon as its claim has ended (60 seconds). They never deliver an event a second time because another process has just retried it
- `modulith outbox purge` deletes 5,000 rows at a time. Publishers waited for as long as one large delete took, up to 28 seconds on MySQL, and failed on SQLite
- On a Postgres engine set to `SERIALIZABLE`, the outbox's own transactions run at `READ COMMITTED`, so most deliveries no longer fail once and wait for a retry
- On `redis-streams`, `modulith broker dead-letter --retry-all` no longer trims events that nobody has read. It stops at half of `max_stream_len`, exits 1 and says so: run it again once the workers have caught up
- `outbox_url` without `outbox`, `outbox` without `outbox_url`, a misspelled `outbox`, a retry loop that nothing started, missing outbox tables, a session on another database than `outbox_url`, and events saved for a listener that no longer exists each log one line that says what to do

#### Hangs and crashes

- A listener cancelling itself no longer stops the outbox sweep. Shutdown requests cancellation on each delivery's own loop and reports work still running
- Nested `publish_sync()` calls use a separate pool for thread work and respect one timeout across thread startup and dispatch
- An event that keeps killing a worker that several modules share no longer uses up the attempts of the other modules' events. When it has killed the worker twice, it runs with nothing beside it: the other modules wait up to 10 seconds, and a WARNING names the event and its listener
- The first `publish()` could freeze the whole process when another thread was importing one of the application's modules at that moment
- `publish_sync()` calls no longer block one another under load, and one listener that called `sys.exit()` no longer breaks every later call. On Python 3.11, a `def` listener whose `next()` found nothing made `publish()` wait for ever
- Two event loops can share an outbox, as `publish_sync()` beside `await publish()` does. On asyncpg and the MySQL drivers that failed with `attached to a different loop` or crashed the process
- A child of `os.fork()`, such as a fork-started `multiprocessing` worker, no longer uses its parent's database connections, which broke the next call of both
- A PostgreSQL or MySQL server that stops answering no longer blocks a `publish()` on the `database` broker, or the outbox's retry loop, for ever: the call fails with `TimeoutError` after 60 seconds, and a worker's `/health` reports `degraded` after 30
- A `redis-streams` worker opens its port at once and works off its backlog afterwards, and stopping it hands unfinished events back without counting a delivery, so repeated deploys no longer dead-letter a healthy event
- The `redis-streams` broker accepts a `unix://` URL, which it passed an option that redis-py refuses for a socket
- With redis-py 8, more than 100 publishes at the same time no longer fail with `Too many connections`, and a URL with `?protocol=3` delivers events at once instead of a minute later
- An `async def` listener stuck in a call without a timeout no longer keeps the server from stopping: it is cancelled after 10 seconds, and its event is delivered again after the restart. Python cannot stop a plain `def` listener, so give calls that can hang a timeout of their own
- Several workers starting together on an empty database, or on a new state directory of the `shm` broker, no longer make one of them exit
- A burst of publishes on a SQLite `database` broker waits up to 30 seconds for its turn instead of failing after 2. The `shm` broker keeps working after a publish that its full store refused, and prunes everything that is due

#### Proxy and commands

- `modulith events --migrate-schemas` upgrades existing records without accepting known breaking changes. Verification now checks nested union members, enum key selection and recursive references
- Extraction checks listeners imported by the application entry point and accounts for dependency markers and multiple declarations of modupy extras
- `modulith verify` checks key precedence, collection semantics, required constructor arguments and the JSON values of enums. Recursive named tuples and aliases can be recorded
- Ratchet baselines distinguish private imports by their full path. Verification and audit follow three-argument `getattr`, production packages named `tests` and FastAPI dependency aliases
- `modulith extract` checks that the staged worker registers the module's listeners, applies its manifest settings and has a compatible Python image. The module's verification errors block extraction unless explicitly overridden
- Requests no longer fail now and then with a 502 from a healthy worker: after a few seconds without traffic, when another request to the module raised, or while the proxy was under heavy load
- `modulith run` and `dev` with one process per module refuse a configuration that no worker can start with, with the message and the fix `modulith doctor` gives. Every worker crashed six times instead, behind a proxy that answered 502
- A request that is cut off in the middle, because its worker died or because a reload or a shutdown did not wait any longer, is one WARNING that names the request and the module, instead of up to 120 lines of traceback. The client's connection still breaks off, so it cannot take the part it has for the whole
- A WebSocket request to the process topology gets `403`, as the startup warning says, also when no WebSocket library is installed. It got `404` there
- `WEB_CONCURRENCY` no longer multiplies the servers inside each worker, and the proxy forwards every HTTP method, where it answered some with 405
- `modulith run` and `dev` no longer wait for ever at startup when importing the application starts a process or thread that keeps running, or when a signal arrives during the import
- `modulith run` and `dev` with one process per module print what an application printed before its import took over 5 s, which often says what it was waiting for. Loading FastAPI no longer counts towards the 5 s
- Behind a proxy that terminates TLS, redirects from a module keep the public address instead of the worker's private one
- `modulith k8s-manifest --output -` writes the manifest and nothing else to stdout. What the application printed while it was imported came first, and `kubectl apply -f -` refused the result
- `configure()` at the top of the package's `__init__.py`, as the documentation shows it, broke every `modulith` command and the process topology
- A module that calls `sys.exit()` when it is imported ended every `modulith` command with exit code 0 and no output, so CI passed
- `modulith` commands no longer end in a `UnicodeEncodeError` on a Windows code page or with `LC_ALL=C`, and `run` and `dev` work from any directory inside the project
- `modulith extract`: the generated Dockerfile and `pyproject.toml` follow your `requires-python`, and the README creates the tables where the service reads them
- `owns_tables` tells tables of the same name in two schemas apart (write `orders.items` when the schema is set on the `MetaData`), and `declared_dependencies` warns about a name that is no module
- `declare_module(owns_tables=("orders"))`, with the comma missing, now names the table `orders`, with a WARNING. It was read letter by letter, so the ownership check found nothing to check

#### Tests

- `from shop.main import app` at the top of a test file or `conftest.py` works beside `modulith_app` and `scenario` tests, in any order, and so do applications whose tables cannot be defined twice, such as every SQLModel application
- `@pytest.mark.modulith_isolated` tests get the options, the ini file and the working directory of the run, `breakpoint()` works in them, and Ctrl-C ends the session
- A test no longer leaves its outbox store, its database connections or an unloaded library behind for the next one, and the time modupy needs to start no longer counts against `.within()`
- `docker compose up -d --wait postgres` in `examples/demo_app` and `examples/marketplace` waits until clients can connect. On the first start it could return a second too early, and `modulith migrate` then failed with `server closed the connection unexpectedly`

### Security

- The process-topology proxy no longer lets any client on the same host choose the client address and scheme that workers see (`FORWARDED_ALLOW_IPS`, under Changed)
- A worker's redirect to `//evil.example/` no longer leaves your host: the proxy sent it to the client as it was
- modupy refuses a `pyproject.toml` above the working directory that somebody else could have put there: one that belongs to, or can be written by, a user who has no such right on the working directory. It decides which package is imported. The working directory's own file is always trusted
- modupy refuses a state directory for the `shm` broker when another user owns a directory above it or may write there through an ACL
- The image that `modulith extract` describes runs as a user of its own, uid 10001, where it ran as root. A directory you mount for the service to write to must belong to that uid
- A stored event or a broker message can no longer make a worker build a class that is neither a dataclass nor marked `@event`, whatever type name it carries, with or without `allowed_event_types`
- Errors and warnings about a stored event or a broker message quote at most 200 characters of a name or value in it. One message could write a log line as long as the largest payload, 16 MiB
- User names, passwords and the whole query of a database or broker URL are masked in every message, `postgresql+psycopg://***@db.example.com:5432/app?***`. 0.13.2 showed the user name, most query values, and the end of a password that holds an `@`

### Upgrade checklist

From 0.13.2. Steps 1 to 5 run in a branch and change no data.

**1. Install.** Raise your own pins of `alembic` (1.18), `psycopg` (3.3.9), `pluggy` (1.4), `typer` (0.16), `uvicorn` (0.31) and `pytest-asyncio` (0.23.4) if they are lower.

```bash
pip install -U 'modupy[fastapi,cli]'   # with the extras you use; uv: uv sync --upgrade-package modupy
```

**2. Check that it starts:**

```bash
modulith doctor
```

`overall: error` names what stops the app and what to type. New reasons are:

- a connection URL that its driver would misread. Write `@` as `%40`, `/` as `%2F`, `?` as `%3F`, `#` as `%23` and `[` as `%5B` in user names and passwords, and a `%` in a database or file name as `%25`
- a `@listener` that could never run
- a `pyproject.toml` or state directory that another user controls
- `dispatch_concurrency` with `redis-streams` that is not a whole number of 1 or more, such as `0` or `"3"`. 0.13.2 did not read it there

A WARNING about an unknown option or variable means that it never did anything. Correct the name, or delete it. An option of the broker shows up only with that broker configured, so run this with the settings of production, not of your laptop.

**3. Check the boundaries**, first without the baseline:

```bash
modulith verify
```

Read `listener-not-imported` and `publish-not-awaited` first: those listeners never ran and those events were never published, and the fix starts them. Do not leave this to `--mode=ratchet`. It stays green with a baseline that 0.13.2 wrote, and only a note says how many violations are new. For a line you want to keep, end it with `# modulith: ignore[<rule>]`. With `auto_discover = false`, or a package in which it found no module, 0.13.2 checked nothing and passed; both are checked now.

**4. Check your event fields**, if you use the outbox or a broker:

```bash
grep -rnE 'Sequence\[|Mapping\[|Iterable\[|Set\[|TypedDict|NamedTuple|^type ' myapp/contracts*
```

Change each listener that reads such a field as JSON: `line["price"]` becomes `line.price`. [MIGRATION_GUIDE.md](MIGRATION_GUIDE.md#from-0132-event-values) has the full table, and a script that finds stored events which this release cannot read. Let 0.13.2 deliver those before you deploy.

**5. Run your tests.**

```bash
pytest
```

**6. Deploy.** Run the migration first. 0.13.2 keeps working on the migrated database, so nothing has to stop.

```bash
modulith migrate
```

If your 0.13.2 processes run `modulith migrate` themselves when they start, as in a container's start command, take that out of their start before you migrate. One that restarts afterwards ends with `Can't locate revision identified by '0010_outbox_sqlite_pending'` and does not come back.

Then update the processes that listen to events, and after them the ones that publish. Until all of them run this release, add no field to an event: 0.13.2 cannot read an event with a field it does not know.

**7. When everybody on the project has upgraded:**

```bash
modulith verify --update-baseline   # only if you have a baseline; commit it. 0.13.2 cannot read the new format
modulith events --update-schemas    # first record only, for the outbox or a broker
rm -f .modulith-schemas.json        # the cache of the old doctor
```

If you already have `.modulith-event-schemas.json`, keep the definitions unchanged and use `modulith events --migrate-schemas` instead. Review warnings and commit the record.

**Going back to 0.13.2.** It runs on the migrated tables and delivers the events that wait there, except those that hold one of the [new forms](MIGRATION_GUIDE.md#from-0132-event-values). Restore `.modulith-baseline.json` and the listeners you changed in step 4 from git. Only its `modulith migrate` fails, with `Can't locate revision identified by '0010_outbox_sqlite_pending'`. If your deploy runs it, run this SQL first (after `modulith migrate --schema orders`, the table is `orders.modulith_alembic_version`):

```sql
UPDATE modulith_alembic_version SET version_num = '0009_outbox_ts_microseconds';
```

When you upgrade again, `modulith migrate` is all it takes.

#### Check these only if they apply to you

Scripts and pipelines

- These exit 1 where they exited 0: `modulith doctor` when the app would not start or its broker does not answer, `modulith outbox retry` and `dead-letter --retry-all` when a listener failed again, `modulith migrate <revision>` on a database already past it, and `modulith verify` for a package without modules. `modulith broker` commands that cannot reach the broker exit 1 instead of 2
- Add `--force` to scripts that write `modulith k8s-manifest --output` over a file
- `outbox.force_retry()` returns `"failed"` instead of `"retried"` for a listener that failed again

Logs and alerts

- The startup line `ready` is gone. Wait for `ready on http://...` with one process per module, and for uvicorn's `Application startup complete` otherwise
- The lines for a failed listener, a delivery's `last_error` and the serializer's errors start with the exception's type or name the event. A failed broker delivery is logged by `modulith.adapters.shm`, `modulith.adapters.db` or `modulith.consumer`, no longer by `modulith.runtime`
- The supervisor relays a worker's line at its own level, `ERROR:  [orders] myapp.orders: ...`, where it was a WARNING. Most lines about each start, stop and request are at DEBUG

Outbox and database

- `bind_session()` raises in a `def` dependency with `yield`, where it never worked, and for an object that cannot take a row, such as a connection or a sessionmaker. Use `transaction()` in the route, or an `async def` dependency
- Your own Alembic: look for `op.drop_table('event_publications')` in revisions you already generated, and delete it before they run on another database. If you ran `modulith migrate` of 0.13.2 in that database, check that your `alembic_version` table still holds your revision
- `publish_sync()` and `await publish()` in one process use a connection pool each. Allow for twice the connections on the server
- A slow listener takes a burst of events 10 at a time, and holds up the events of other listeners meanwhile. Raise `pool_size` to run more at once
- `JsonEventSerializer()` without `allowed_event_types` builds only dataclasses and classes marked `@event`. Mark the others, or list them

Processes and brokers

- `redis-streams`: if a module's listeners must not overlap, set `dispatch_concurrency = 1` under `[tool.modulith.broker_options]` and run one worker for it
- `FORWARDED_ALLOW_IPS` takes the addresses or networks of your ingress. Without it workers see the proxy as the client and `http` as the scheme
- If you build links from `request.base_url`, let only your own host names through your ingress
- A process that must outlive the worker that started it needs `subprocess.Popen(..., start_new_session=True)`
- Two modupy apps on one machine need their own `--worker-port-base`
- Kubernetes and extracted services: run `modulith k8s-manifest --force` and `modulith extract` again. The new files carry the timeouts that stop occasional 502s behind a load balancer, and the outbox settings of your `pyproject.toml`. The extracted image no longer runs as root, so `chown -R 10001` what a volume of the old one holds. In a pod the settings win over the same variable in the Secret, so change them in `pyproject.toml` and generate again
- Kubernetes pods, extracted services and workers you start by hand send every event they publish to the broker, also one that only their own module listens to, because somebody else may listen to it. While the broker is down, such a `publish()` outside a transaction raises after the module's own listeners have run. Set `MODULITH_REMOTE_EVENT_TYPES` on them to the events that others listen to, or to an empty string, and every other event stays in the process

Tests

- A `scenario` that never calls `.within()` fails instead of passing unseen, `modulith_module(mock_modules=[...])` refuses a name like `inventory` or `myapp.inventry` when the module is `myapp.inventory`, and `@pytest.mark.modulith_isolated` tests get the options in `addopts`, such as `-W error`
- A test that lists every published event can see more of them, because listeners of modules imported before the fixture are no longer dropped
- If the top of `conftest.py` changes the FastAPI app itself, as with `app.dependency_overrides[...] = ...`, move that into a fixture: a `modulith_app` test that imports the application gets a new `app`

## [0.13.2] — 2026-10-22

### Added

- `examples/ai_studio` keeps three AI modules of different shapes beside a shop's `reviews` module in one codebase: `moderation` runs a local model on each new review in a process of its own (`own_process = ["moderation"]`), `replies` drafts a reply with a LangGraph agent under `@listener(timeout=30)`, and `summaries` answers `GET /summaries/{product}` within an `asyncio.timeout`, with a 504 past it. Each stand-in model fails on demand through `STUDIO_<MODULE>_FAULT`. Its README hangs the summarizer in one process, then crashes moderation under `--topology processes` while reviews, replies and summaries keep answering. CI type-checks it against LangGraph and runs its README from the built wheel only, as for `agent_desk`.
- Under the process topology `modulith run` and `modulith dev` warn at startup about what the app they name sets up that no worker runs: its middleware, its app-level dependencies, the dependencies it adds to a module's routes through `include_router`, and its exception handlers, each by name. A worker mounts only the module's `router`, so a login check kept in `main.py` silently stopped guarding the module's routes. The warning says to put such a check on the module's own router, `APIRouter(dependencies=[...])`, and app-wide middleware such as CORS in a proxy in front of modupy. To check, they import `main.py` once in a short-lived process before any worker starts. It never stops or hangs the command: an app whose import raises, or is still going after 5 seconds, is skipped with a note. The app's lifespan is not reported, since the usual one only bootstraps and starts the outbox, which a worker does itself.

### Fixed

- Under `own_process`, a worker that hosts several modules no longer sends every event it publishes to the broker. While the broker was unreachable, or for an event over its `max_payload_bytes`, a `publish()` outside a transaction raised after the worker's own listeners had run, so the request failed and a client's retry ran them again, even for an event no module in another process listens to. `modulith run` now works out, in the subprocess that inspects the application, which event types a module outside that worker consumes and hands it the list as `MODULITH_REMOTE_EVENT_TYPES`; the worker sends only those to the broker, plus the copy that retries one of its own listeners that failed during a `publish()` outside a transaction. Any other event its modules listen to stays in memory, as in one process. A listener in a file outside its module's package, such as `app/shared.py`, counts as consumed everywhere, since the module that owns it can differ between workers. A worker started without the list, by hand or from a manifest you wrote, still sends every event. The list is built when `modulith run` starts, so a worker of its own that restarts with code listening to an event the list lacks logs an ERROR saying to restart `modulith run`.

## [0.13.1] — 2026-10-22

### Added

- `examples/agent_desk` measures a slow model whose waiting calls pile up. `DESK_AGENT_FAULT=slow` delays every model answer by `DESK_AGENT_SLOW_SECONDS` (15), `DESK_AGENT_HOLD_SESSION=1` keeps the agent's session open across its model calls, and `benchmark.py` gains `--postgres URL`, which serves each row from a fresh Postgres database and records the most connections it had open, `--hold-session`, `--client-timeout` and `--agent-timeout`. `docs/posts/when-model-calls-pile-up.md` reports a run.

### Fixed

- Under `own_process`, a worker that hosts several modules stops their consumers together instead of one after another. With a hung broker, stopping them in turn could outlast the supervisor's 30 s kill deadline, so the worker was killed before its runtime shutdown ran.
- On the `redis-streams` broker, a module that consumes several event types no longer charges a delivery to the first entry of each of its other streams when a message kills its process. Those entries waited behind another stream's batch without having started. Every entry a read returns now has its count set to 0, and each one, the first included, is checked for a peer's claim and marked started just before it runs.

## [0.13.0] — 2026-10-21

### Added

- `@listener(timeout=seconds)` bounds each invocation of an `async def` listener. Past the budget the listener is cancelled and fails with the new `ListenerTimeoutError` (a `TimeoutError`), which every dispatch path handles as a listener failure: an in-memory `publish()` raises it, the outbox records a failed attempt and retries it with backoff, and a cross-process consumer fails the delivery for redelivery. Cancellation is cooperative: a listener that catches it and returns completes, with a warning that it ran past its budget, and work it handed to a thread keeps running there. A plain `def` listener refuses a timeout with `TypeError`, because Python cannot stop the thread it runs on; hung blocking code needs a process of its own (`own_process`). Without `timeout` nothing changes: a listener is never interrupted
- `[tool.modulith] own_process = ["agent"]` gives only the named modules a worker process of their own under the process topology; every other module shares one worker, where they dispatch to each other in memory. Each module keeps its `modulith-<module>` consumer group wherever it runs, the shared worker runs one consumer per module, and the proxy routes every module's prefix to the worker hosting it. A shared worker sends every event it publishes to the broker, even one its own modules listen to, so a module in another process receives it; one that cannot be JSON-serialized stays with the shared worker's listeners, with a WARNING once per event type, instead of failing the publish, as it would in a worker of its own; its `publisher_module` header lists every module it hosts, comma-separated, so its own consumers skip the copy, except a module whose listener failed during the publish, whose consumer then retries it from the copy. It serves one OpenAPI schema for its modules under the first one's prefix and runs the largest replica count among them, and its `/health` reports its worst consumer, naming that module in `detail`. Readiness (`/_modulith/health`) stays 200 while only modules named in `own_process` are down, with `"status": "degraded"` and each module's state in the body, and answers 503 once a module of the shared worker is down. `modulith verify` warns (rule `own-process-import`) when a module imports an `own_process` module, which loads that module's code into the importer's process too. `modulith k8s-manifest` ignores the setting
- `examples/agent_desk` runs a LangGraph agent as one module of a help desk, with its work arriving through the outbox and `own_process = ["agent"]` giving it a process of its own. Its README crashes the agent in its own process while the API answers, then in one process, where the crash takes the API down. `benchmark.py` measures the API's latency while the agent hangs, blocks or crashes, and `docs/posts/an-ai-agent-in-its-own-process.md` reports a run. CI type-checks it against LangGraph, but runs its README from the built wheel only, because modupy's test environments do not install LangGraph
- `[tool.modulith] worker_liveness_timeout_seconds` (`MODULITH_WORKER_LIVENESS_TIMEOUT_SECONDS`), off by default, has the supervisor under `modulith run` poll each worker's `/health` and kill, with an ERROR log, a worker that has answered nothing for that many seconds since it last answered or, if it never has, since its port first accepted a connection, which uvicorn does only after the app's startup; the crash backoff and crash-loop breaker then restart it. Any HTTP answer, a 503 included, counts as alive. It catches a worker whose event loop is blocked, which never exits and which no container probe can reach, since the workers listen on 127.0.0.1
- `broker_options.retry_backoff_base_seconds` and `retry_backoff_cap_seconds` (`MODULITH_BROKER_RETRY_BACKOFF_BASE_SECONDS`, `..._CAP_SECONDS`) set the `shm`, `database` and `redis-streams` brokers' failure backoff, `base * 2^(attempts-1)` capped, which defaults to 0.05 s and 5 s, the values the `shm` and `database` brokers had fixed. Each must be a positive number of seconds up to one day, and the base must not exceed the cap. DEPLOYMENT.md now tabulates the retry policy of each topology. `modulith k8s-manifest` forwards both

### Changed

- Under the process topology `modulith run` and `modulith dev` no longer import any application module into the supervisor, the process that serves the proxy and outlives every worker. A short-lived subprocess bootstraps the application instead, runs the boundary checks and reports which modules serve HTTP, and a failed bootstrap still stops the command before any worker starts. Its banner now reads `modulith → process topology:`
- A plain `def` listener registered as a `functools.partial` is named by the function it wraps, as an async one already was. Its outbox id changes from `functools.partial` (`<module>:functools.partial` when a module registered it), which every such listener in a module shared, to that function's `module.qualname`, so an incomplete outbox row 0.12.0 saved for one no longer resolves; let the outbox drain before upgrading
- The process-topology proxy keeps one upstream connection pool per worker replica, each bounded by `MODULITH_PROXY_MAX_CONNECTIONS`, instead of one pool for every worker. A worker that stops answering used to fill the shared pool with requests that waited on it for good, until requests to every other module got `503` `proxy connection pool exhausted`. The proxy can now hold that many connections to each replica, so keep its open-file limit above the bound times the number of replicas
- On the `shm` and `database` brokers, a reclaim that charges a delivery whose listener had started puts it back to pending for the failure backoff, as a failed delivery waits, instead of handing it out at once, so a message that blocks or kills its consumer no longer wedges each replica in turn. Each charge logs a WARNING and a dead letter by reclaim an ERROR, where it used to be silent. The charged delivery's `last_error` reads `reclaimed without completing (consumer crashed or wedged mid-dispatch)` until it next fails
- The `shm` and `database` consumers claim more messages as dispatch slots free up instead of waiting for their whole batch, so a listener that never returns holds one of `dispatch_concurrency` slots rather than the consumer. Its `/health` detail now ends `its claim is no longer renewed and it holds a dispatch slot until it returns`, and its ERROR line starts `claim renewal for group ... stopped after`. Past the renew deadline a peer may reclaim the hung delivery and run it again, as before; its own consumer never does, so it never runs a listener twice beside itself

### Fixed

- The `shm` and `database` consumers log an ERROR when a listener's failure on its last attempt dead-letters the delivery, naming the message, event type, target and group, as a dead letter by reclaim does. Until now only that attempt's `dispatch failed ... (attempt N)` WARNING showed it
- On the `shm` and `database` brokers, a message that kills its consumer's process no longer dead-letters the healthy messages that were running beside it. A delivery a reclaim charged runs alone, with no other listener of that consumer beside it, so later crashes charge only the message that causes them. Messages of another module sharing the worker are not covered; `own_process` isolates them
- On the `redis-streams` broker, a message that kills its consumer's process no longer dead-letters the entries that process had read with it. A reclaim used to claim every idle pending entry at once, and `XAUTOCLAIM` raised the delivery count of each, so `max_delivery_attempts` crashes dead-lettered them all. The consumer now claims one entry at a time, just before running it, so each crash charges only the entry that was running. The entries read with it are no longer charged either: `XREADGROUP` counts a delivery for each entry it returns, so the consumer sets the count of every entry after the first back to 0 and raises it to 1 just before the entry runs, and the reclaim of an entry that never started is its first delivery, without a WARNING. A reclaimed entry also waits out the failure backoff for its delivery count on top of `reclaim_min_idle_ms`, instead of being redelivered as soon as that threshold passes; `broker_options.retry_backoff_base_seconds` and `retry_backoff_cap_seconds` (`MODULITH_BROKER_RETRY_BACKOFF_BASE_SECONDS`, `..._CAP_SECONDS`) set it as on the `shm` and `database` brokers, with the same defaults, and `modulith k8s-manifest` forwards both. Each charged reclaim logs a WARNING and each dead letter by reclaim an ERROR, naming the message, event type, target and group; the ERROR used to read `message ... was delivered N times without completing`
- The `shm` and `database` consumers time the claim renewal deadline and the stuck-listener health check from each message's own start, not from its batch's, so messages that waited for a dispatch slot no longer turn `/health` `degraded` or get re-delivered by a peer while their listener runs within budget
- The `shm` and `database` consumers' graceful stop also hands back, uncharged, the messages still queued behind a listener that outlasts the stop's 1 s grace, so a peer takes them on its next poll. They used to stay claimed for `reclaim_stale_seconds` (60 s by default)
- A full SHM store no longer dead-letters the outbox's broker sends. The send is backpressure: the outbox row stays pending without spending an attempt, its claim is handed back and it moves behind newer rows in the sweep order, so held-back sends cannot fill every sweep, and a WARNING is logged at most once a minute. The store-full error is now `ShmStoreFullError`, a `ConfigurationError` subclass
- The outbox stops renewing a dispatch's lease 10 leases after the dispatch began (600 s by default), with an ERROR, as the brokers bound their claim renewal. A listener that never returned used to hold its row for good; now another process's sweep reclaims it, charged as an interrupted delivery. A listener that is only slow is treated the same way, and its own completion is then discarded, so keep `claim_lease_seconds * 10` above the longest listener run
- A request to the process-topology proxy whose client disconnects before the response starts no longer keeps its upstream connection until the worker answers; the proxy cancels it at once
- The process-topology proxy's shutdown waits at most 30 s for in-flight requests and then cancels them, so a request waiting on a worker that never answers no longer keeps `modulith run` from stopping
- A worker whose supervisor has been gone for 30 s exits on its own, outside Windows. On Linux a worker whose event loop was blocked could not act on the parent-death SIGTERM and kept running, with its port bound, after its supervisor was SIGKILLed; on macOS, which has no parent-death signal, every worker could
- `modulith extract` no longer lists under "Extraction notes" a distribution that only a dependency the generated `pyproject.toml` installs imported, such as `sniffio`, which `anyio` imports when it is installed, or `orjson`, which FastAPI imports the same way. The import check now records which package each import came from, and reports what the module's own code loads, or loads through a distribution the service does not install

## [0.12.0] — 2026-10-06

### Changed

- `[tool.modulith.outbox_options]` now rejects a key outside the nine it validates (`claim_strategy`, `claim_lease_seconds`, `claim_batch_size`, `dead_letter_after_attempts`, `retry_interval_seconds`, `retry_stale_seconds`, `max_retry_backoff_seconds`, `completion_mode`, `sqlite_wal`) with a `ConfigurationError` that lists the valid keys and suggests the closest one, as an unknown `[tool.modulith]` key already did. A `pyproject.toml` with a misspelled or obsolete `outbox_options` key, such as `claim_lease_secnds`, used to load with the key ignored and now fails at startup; the same holds for `modulith.configure(outbox_options=...)`. To upgrade, correct or remove each key the error names

## [0.11.0] — 2026-10-05

The first release published to PyPI. The 0.10.0 and 0.9.0 entries below record builds that were never published.

### Added

- `bind_session()` and `unbind_session()` join the stable wiring API in `modulith.builtin.outbox`. `modulith.adapters.postgres_outbox` keeps both names as aliases of the same functions, so existing imports keep working
- `[tool.modulith.outbox_options]` now also tunes the store bound from `outbox_url`: `dead_letter_after_attempts`, `retry_interval_seconds`, `retry_stale_seconds`, `max_retry_backoff_seconds` and `completion_mode` are validated at config load and forwarded to `outbox.configure()` with the claim keys. Unknown keys stay accepted, and omitted keys keep `configure()`'s defaults
- `modulith migrate [REVISION] [--url URL] [--schema NAME]` runs the packaged Alembic migrations, which create the outbox and broker tables. Without `--url` it targets the configured `outbox_url` with the async driver swapped for a sync one (`asyncpg` to `psycopg`, `aiosqlite` to plain `sqlite`, `aiomysql` to `pymysql`). It reads configuration only, so it runs before any table exists, and it prints the target with the password masked
- Three runnable example projects form a growth ladder, indexed in `examples/README.md`. `examples/quickstart` is the README pitch as a project. `examples/demo_app` is reworked around per-module persistence, the durable outbox through `outbox_url`, `modulith migrate`, process-per-module on the default broker, and a Docker stage on Postgres and Redis. `examples/marketplace` has seven modules: a saga with compensation, dead-letter recovery, a boundary rule and tracing shipped as a plugin, Kubernetes manifests and OpenAPI, and a module extracted into its own service. CI runs every command in each example's README as written, in the repository environment and again from the built wheel in a fresh virtual environment
- `examples/versioned_json_serializer.py` joins the single-file extension references; it was `examples/demo_app/shop/serialization.py`
- `modulith broker dead-letter` lists the broker deliveries that exhausted their attempts, with each one's consumer group, attempts and last error, and `--retry-all` resubmits them so that only the consumer group whose delivery died receives them again. It works on the database, shm and redis-streams brokers. Redis records no error for a dead letter, so a redis-streams listing shows no error; its attempts are the delivery count Redis held when the message was dead-lettered. A message re-added to a Redis stream reaches every consumer group on it, so `--retry-all` resubmits a redis-streams target only when its stream has one consumer group; it resubmits the other targets, then names the refused ones and exits 1
- `modulith outbox failing` lists the outbox publications that have failed at least once but are not dead-lettered yet, one line each with its listener, attempts, last error and when the retry loop next considers it due (`now` when it is due already). It needs a store with `find_failing`, which the built-in SQL store has; with another store it exits 1
- `/_modulith/topology` gives each module a `replicas` list with every backend URL in spawn order. `prefix` and `backend` are unchanged, and `backend` still names the first replica
- `modulith dev` takes `--worker-port-base`, like `modulith run`
- `[tool.modulith.outbox_options] sqlite_wal = true` switches a SQLite `outbox_url` database to WAL journal mode, so readers no longer block a commit. It is off by default, persists in the database file and cannot be used on network filesystems. Other databases ignore it, so one pyproject can serve a SQLite development setup and a Postgres deployment

### Changed

- STABILITY.md now lists `outbox.start()`, `bind_session()`/`unbind_session()`, `PostgresPublicationStore`, the `outbox_url` configuration binding and the `modulith._worker:create_app` worker factory as wiring surface. The worker factory is covered because the manifests and Dockerfiles that `k8s-manifest` and `extract` generate start it
- Generated output: `modulith extract`'s `.env.example` and README configure the runtime outbox with `MODULITH_OUTBOX` and `MODULITH_OUTBOX_URL`, name `MODULITH_DB_URL` as the URL only the Alembic migrations read, say the worker binds its store from `outbox_url`, and show `modulith run <pkg>:app --topology processes` for a local run. `modulith k8s-manifest`'s header says the `<package>-env` Secret must carry `MODULITH_OUTBOX_URL` when the outbox is durable
- The Redis Streams broker drops its `consumer_group` option and no longer reads `MODULITH_CONSUMER_GROUP`; a configured value is ignored like any other unknown Redis option. No module worker used it, because each one joins `modulith-<module>`. It only named the group for broker calls that pass none and labelled dead letters that recorded none, and both now use `modulith`. `modulith run` and `modulith dev` no longer pass it to workers as `MODULITH_CONSUMER_GROUP`, and `modulith k8s-manifest` no longer writes it into the manifests. `MODULITH_STREAM_PREFIX` still separates deployments that share one Redis
- DEPLOYMENT, COOKBOOK, README, MIGRATION_GUIDE, ARCHITECTURE and SPEC were corrected where they contradicted the code: outbox wiring through `outbox_url`, `MODULITH_OUTBOX_URL` versus the Alembic-only `MODULITH_DB_URL`, committing before a route returns, span names, when boundaries are checked, the Redis environment variables, and package auto-detection, which never skips site-packages frames
- `examples/demo_app` drops its environment-toggled modes A–I, its `.env.example` and the demo-only `MODULITH_DEMO_*` variables. Its README now runs the same code through stages that differ only in configuration
- The documentation calls the project modupy, the name of its repository and PyPI distribution. The README and each guide say that modupy installs the `modulith` package and command, and the README adds that `pip install modulith` installs an unrelated project. Code names are unchanged
- `modulith verify` checks a package-level import of a sibling module, `from <app package> import <sibling>` or the relative `from .. import <sibling>`, like `import <app package>.<sibling>`, with the same rules and severities. Importing a plain name, a shared helper module or your own module's submodules is unaffected. An app that relied on the gap now fails `modulith verify`, and fails to start under `strict_boundaries`. `modulith doctor`'s process-split readiness counts such an import as a direct cross-module import, so an app that has one reports a lower percentage than before
- Dispatch spans and the `modulith_on_listener_dispatch`, `modulith_on_listener_complete` and `modulith_on_listener_error` hooks name a listener the way the outbox stores it: module-qualified, such as `myapp.inventory.reserve_stock`, and prefixed with the registering module's package for a bound method or callable instance, such as `orders:shared.Notifier.on_order`. In-memory and broker dispatch used the bare name (`reserve_stock`), so trace queries, dashboards, alerts and plugins that match on `listener.name` need updating. Outbox rows are unaffected
- Dispatch spans join the trace of the publish that produced the event, wherever the event is delivered. Each durable outbox row stores the W3C trace context of the publish span that wrote it, and broker messages carry that context in `traceparent` and `tracestate` headers on the shm, database and redis-streams brokers. The `modulith.event.dispatch` span of a delivery after commit, on a retry or in a consuming process is therefore a child of the producer's `modulith.event.publish` span. Before, those deliveries started a new trace, and a retried delivery could be parented on whichever publish had started the retry loop. Rows written with tracing off or by an earlier version, and messages through a broker adapter that drops headers, still dispatch without a parent
- The packaged migrations record their revision in their own `modulith_alembic_version` table, so they can share a database with your application's Alembic history in `alembic_version`
- The `test-suite` extra and each example's test dependencies install `httpx2`, which Starlette 1.7's test client imports in preference to `httpx`. Without it, the client warns with `StarletteDeprecationWarning`. The `fastapi` extra keeps `httpx` for the reverse proxy
- `modupy[test]` installs only pytest and pytest-asyncio, which is what the pytest plugin needs. Everything else modupy's own test suite imports moved to a new `test-suite` extra, which `integration` and `dev` include. `modupy[all]` still includes `test`, so it no longer installs build, hatchling, httpx2, pytest-timeout or PyYAML. With `test-suite` alone, the default suite passes and skips the tests that need asyncpg, aiomysql or psycopg, naming the extra that provides each
- COOKBOOK and ARCHITECTURE explain that under the memory outbox `publish()` runs listeners while the publisher's transaction is still open, so on SQLite a publisher that has flushed a write makes a writing listener fail with `database is locked`. They also explain that the first `publish_sync()` bootstraps modupy lazily inside its timeout. The planned standalone test plugin and Django integration are named `pytest-modupy` and `django-modupy`
- STABILITY.md states one rule for breaking changes before 1.0. A change to a stable surface (the top-level `modulith` exports, the hookspecs and driver protocols, and the pytest plugin) first goes through a deprecation period of at least one minor release, after which a later 0.x minor may make it. Before, the page said both that any 0.x minor may break the API and that only a major release may
- The guides were corrected again where they disagreed with the code. A process-per-module worker serves only the `router` its module re-exports from `__init__.py`, delivery is at-least-once, and the database broker prunes dead-lettered rows after 3 days by default (`prune_interval_seconds = 0` turns pruning off). SPEC.md now calls itself the design document: where it and the code disagree, the code and STABILITY.md are right
- Dependencies: the `database` and `integration` extras allow cryptography 50 (`<51.0`, was `<50.0`), the `redis` extra allows redis-py 8 (`<9.0`, was `<8.0`), and the `cli` extra allows rich 15 (`<16.0`, was `<15.0`). The old cryptography bound kept `modupy[database]` below 50.0.0, the release that fixes CVE-2026-69247 in PKCS#7 decryption, an API that neither modupy nor the MySQL drivers call
- `modulith audit` no longer replaces an existing report. When `MIGRATION.md`, or the file `--output` names, already exists, it exits 1 naming the file and leaves it unchanged; the new `--force` replaces it. An `--output` that is not a regular file, such as `/dev/null`, needs no `--force`

### Fixed

- Reverse proxy: with a module scaled to several replicas, a redirect from any replica but the first no longer leaks that replica's internal address in `Location`, and request errors are logged against the replica that served the request
- Durable outbox, default `"lease"` strategy: a listener that kills its process (out of memory, a crash in native code) is no longer redelivered on every restart without ever dead-lettering. Its interrupted delivery now counts as a failed attempt when the row is claimed again, so the row backs off and dead-letters like one whose listener raised. Rows claimed in the same batch that had not reached their listener are reclaimed without a charge, and a graceful stop releases the delivery it cancels instead of leaving it leased. A listener that raises `CancelledError` while nothing is stopping the outbox is charged like an interrupted delivery. The outbox gains `event_publications.dispatch_started` through migration `0007_outbox_dispatch_started`
- Database broker on SQLAlchemy 2.1: MariaDB Enterprise servers 10.6 and newer were refused at consumer start, because SQLAlchemy 2.1 reads `10.6.12-8-MariaDB-enterprise` as 6.12.8. The broker now reads the server's `VERSION()` once and judges `FOR UPDATE SKIP LOCKED` support from it, on SQLAlchemy 2.0 and 2.1 alike. SQLAlchemy 2.1.1 itself still cannot connect to MariaDB Enterprise 11, whose `11.4.2-1-MariaDB-enterprise` it reads as 4.2.1, below its 5.0.2 minimum
- Durable outbox: `Runtime.shutdown()` and `PostgresPublicationStore.dispose()` could hang forever while draining after-commit dispatches. A dispatch task that finished in the step its event loop stopped never left the in-flight set, and one left on a closed loop never finished. A finished task now counts as drained, and a task stranded on a closed loop is dropped with a WARNING, so the retry sweep delivers its publication
- Bootstrap: when binding the store from `outbox_url` fails, the bootstrap now rolls back like any other failed step. Before, the configuration stayed installed, and a retry in the same process came up with no listeners for the modules the first attempt had imported
- `outbox.shutdown()` no longer cancels the retry loop in the middle of a database call or a listener delivery. A sleeping loop stops at once. A working one finishes its current database call or delivery and stops before its next row, releasing the rows it had claimed without charging an attempt. After 10 s it is cancelled anyway. On rollback-journal SQLite the cancelled read used to leave a lock behind, and the next after-commit dispatch waited 5 s and failed with `database is locked`
- `modulith verify`, `docs`, `doctor` and `extract` run under `strict_boundaries = true` and report boundary findings through their own output and exit codes, instead of exiting during startup. An application with a violation still refuses to start
- `[tool.modulith.verify] disabled_rules` also turns off rules contributed by plugins, by their rule name, in `modulith verify`, `modulith doctor` and the `strict_boundaries` startup check, and it now disables `no-cyclic-dependency` too. `parse-error` still cannot be disabled. The unknown-name warning fires only for a near miss of a built-in rule's name or a shortened one, such as `no-cycle` for `no-cyclic-dependency`, so a plugin's rule name no longer reads as a typo
- A process-per-module worker's `/<module>/openapi.json`, `/<module>/docs` and `/<module>/redoc` stay reachable when the module defines a top-level path-parameter route such as `GET /{order_id}`. Before, that route captured those paths. A module that defines one of those paths itself still serves its own handler there
- `modulith extract` keeps the extras of the source project's modupy requirement, such as `otel`, merged with the extras the configuration implies
- `modulith migrate` masks secret query parameters in the URL it prints, such as `password`, `sslpassword`, `token`, `secret` and `apikey`, not only the user-info password
- `modulith_app` teardown purges only the modules of the application package: the one the test configured or bootstrapped, or else the one `[tool.modulith] package`, `MODULITH_PACKAGE` or `[project] name` names. It used to delete every module first imported during the test, so the next test re-imported third-party libraries, and SQLAlchemy failed that with `TypeError: 'InternalTraversal' object is not callable`. `modulith_module` keeps a mocked sibling mocked when the code under test reads it with `from package import sibling`
- `[tool.modulith] observability` (`MODULITH_OBSERVABILITY`) takes effect. `false` turns span creation off, and `true` without OpenTelemetry installed fails at startup with a `ConfigurationError` naming `pip install 'modupy[otel]'`. Unset, tracing still turns on whenever OpenTelemetry is importable. Before, only `modulith info` read the setting
- `await outbox.shutdown()` in a single-process app also closes the database engine modupy created from `outbox_url`, so its pooled connections no longer stay open until the process exits. A store or engine the application configured itself is left alone. When the retry loop ran on another event loop, such as the one `publish_sync()` starts, the engine is closed on that loop; only if that loop has closed or stopped running is the engine left open, with a warning
- `await outbox.shutdown()` no longer waits forever when the retry loop's event loop has stopped without closing, as the loop `publish_sync()` starts does once the interpreter begins to exit. It clears the retry task with a warning, and the task stops if that loop ever runs again
- Database and SHM consumers: `stop()` gives a claim or dispatch already under way up to 1 s to finish before cancelling it, so a cancel no longer lands while SQLAlchemy is setting up a connection it just opened and leaves that connection unclosed. A listener that returns within that second has its message acknowledged instead of delivered again. A consumer sleeping between polls still stops at once
- Database and SHM consumers: a graceful `stop()` hands the messages it claimed but never started delivering back to the group, uncharged, so another consumer takes them on its next poll. Before, every restart could leave up to a whole batch (100 by default) claimed for `reclaim_stale_seconds` (60 s by default). Messages whose listener is still running when the stop's grace ends still wait for that reclaim
- `modulith outbox status`, `retry`, `purge`, `dead-letter` and `failing` close the database engine built from `outbox_url` before they exit, instead of leaving its connections to be dropped unclosed when the process ends
- `modulith outbox dead-letter --retry-all` delivers each resubmitted publication under the claim or advisory lock a retry sweep takes, so a process sweeping at the same time can no longer deliver it as well. The command also waits until the events its listeners publish are delivered before it exits. Before, those events stayed claimed until the lease expired and another process's sweep delivered them
- CLI help no longer shows raw double backticks or drops `[tool.modulith]` as markup. `modulith migrate --help`, and the `--topology` and `--worker-port-base` help of `modulith run` and `modulith dev`, name the key they default to
- The startup log line under the memory outbox no longer suggests that `outbox = 'postgres'` alone turns on durable delivery. It also names `outbox_url`, `modulith migrate`, and the README section "Never lose an event" for the session and lifespan wiring
- `modulith run` and `modulith dev` without `--topology` use `[tool.modulith] topology` or `MODULITH_TOPOLOGY` instead of always starting one process. The flag still wins, and an invalid configured value exits 1 with the error
- Process-per-module workers no longer inherit `FORWARDED_ALLOW_IPS` from the supervisor. Set for an ingress in front of the proxy, it made every worker ignore the client address and scheme the proxy forwards from 127.0.0.1, so `request.client` named the proxy and `request.url` used `http` behind an HTTPS ingress. Workers keep uvicorn's default and trust only the local proxy
- The reverse proxy answers `400` to a request whose `Host` header has a non-numeric or out-of-range port, on every path including the actuator. An out-of-range port such as `Host: example.com:99999` used to answer `500` on every routed path. `X-Forwarded-Port` is now the port the proxy accepted the connection on instead of one taken from the client's `Host` header, so behind an ingress it is the proxy's own port
- `publish_sync()` works in a child created with `os.fork()` after the parent has used it. The child starts its own event-loop thread; it used to queue the event on the parent's loop, which nothing runs in the child, so the call raised `PublishSyncTimeout` or, with `timeout=None`, blocked forever
- The SQLAlchemy outbox store's claims keep the failures other workers record: on MySQL and SQLite a claim carries the attempt count and last error the row holds when the claim's UPDATE matches it, not the ones the sweep read before, so a later failure write no longer rolls a peer's attempts back. `fail_claim` no longer marks a row that was already delivered, and under the default `"lease"` strategy after-commit delivery leaves a row that is still inside its retry backoff to the sweep
- The Redis Streams broker rejects `MODULITH_BROKER_MAX_STREAM_LEN` set to zero, a negative number or a non-number with a `ConfigurationError` naming the variable when the application starts; the workers used to crash-loop on it. A whitespace-only `REDIS_URL`, `MODULITH_STREAM_PREFIX`, `MODULITH_STREAM_MAXLEN` or `MODULITH_BROKER_DLQ_MAX_STREAM_LEN` counts as unset, like an empty one
- `modulith verify`, `extract`, `docs`, `doctor` and `audit` read a module that starts with a UTF-8 byte-order mark or declares a PEP 263 coding line the way Python does. `verify` used to report such a file as a `parse-error`, and the table scan and `extract`'s import scan skipped it, so `extract` could leave out the helpers it imports. `docs` left the module's events and public API out, `doctor` left its events out of the schema-drift check and its publish calls out of the split-readiness count, and `audit` listed it as unparseable, which made `extract` refuse the module. A `parse-error`'s baseline entry names the file by its path relative to the source root instead of its absolute path, so a ratchet baseline written in one checkout grandfathers it in another
- SHM broker: a publish that waits for the store's write lock behind a subscribe is no longer claimed ahead of the backlog that subscribe replays, and a subscribe that waits for the lock replays only what is still retained once it holds it. Under `completion_mode="mark"` a subscribe's replay uses at most half the room left after expired publications are removed, across all of its targets; it used to fix its limit before that removal and could fill more than half
- `@pytest.mark.modulith_isolated` tests no longer abort the pytest session with an INTERNALERROR when pytest-rerunfailures 14 or later is installed, and a test that passes on a retry reports as passed instead of rerun. A module- or session-scoped fixture finalizer that fails when an isolated test ends is reported as that test's teardown error instead of aborting the session
- Database and SHM consumers: a graceful stop that cancels a running listener hands its message back uncharged when the listener had run for less than `reclaim_stale_seconds * 10`, so repeated restarts of a healthy worker no longer use up the message's attempts and dead-letter it. A listener that ran longer still has its message charged on reclaim, so one that hangs on every delivery still dead-letters
- Durable outbox, `claim_strategy = "advisory_lock"`: a sweep logs at DEBUG each row it skips because another dispatcher holds its lock, and ends with one INFO line counting them. A lock release that fails after a delivery is logged at WARNING instead of stopping the sweep's batch, failing the after-commit dispatch or replacing the delivery's own error
- SHM broker: a consumer write that already committed no longer fails when SQLite refuses to restore the `max_store_bytes` page cap after the write grew a full store past it. The write returns its result, the failure is logged at ERROR, and the next consumer write retries the restore first. A consumer's heartbeat refresh and `modulith broker drop-group` grow a full store the way claims and acks do, instead of failing with `database or disk is full`
- `max_payload_bytes` is checked at start-up for every broker: `load_configuration` validates `MODULITH_BROKER_MAX_PAYLOAD_BYTES` and `broker_options.max_payload_bytes`, so a bad value fails there instead of when a consumer or the outbox first reads it. A bool or a float is rejected instead of being truncated to an integer, and a blank value counts as unset. On the shm broker the maximum is now 1,000,000,000 bytes, the largest blob SQLite stores, instead of 1 GiB
- Broker consumers: a module that shares a target with other event types acks (Redis Streams) or completes (database and SHM) a message whose event type it has no listener for and logs it at DEBUG, instead of dead-lettering it at ERROR. A message whose `event_type` header is missing, empty, undecodable or names a class the process has not loaded, or whose payload cannot be read, is still dead-lettered
- `modulith broker drop-group` and `modulith broker dead-letter` no longer create the embedded SQLite file of a database broker that has no URL. When the file is missing they exit 1 naming it, as they do for a missing shm store, so a command run with the wrong environment leaves nothing behind. Both also mask credentials passed as URL query parameters in the database URL they print
- Database and SHM consumers: `/health` no longer degrades when a completion write (ack, fail, dead-letter or claim renewal) fails after a later write of the same kind for that target has already succeeded. Deliveries complete concurrently, so a slow failure used to re-degrade a consumer that had already recovered. A write that starts after the recovery and fails still degrades `/health`
- `@listener` accepts an `async def` bound method, as in `listener(service.on_order)`, where it raised `AttributeError`. Its listener id carries the owning module package as a prefix, like other bound methods. `@externalized(target=...)` raises `ConfigurationError` naming the value when the target is not a `str`, instead of `AttributeError` or `TypeError`
- `modulith openapi` prefixes `$ref`s under a schema or property named `example`, `examples` or `x-*`, so the merged document no longer has dangling references there. Only an actual `example`, `examples` or `x-*` keyword value is left as it is
- A `@pytest.mark.modulith_isolated` test that monkeypatches `builtins.open` reports its real outcome instead of failing with a misleading "exited 0 before the test finished". A `--junitxml` or `--junit-xml` given to pytest no longer makes the isolated child write a second report under the rootdir
- A bootstrap retried after a module's import failed registers that module's listeners once instead of twice, so each of them no longer runs twice per event. A `modulith_resolve_event_target` hook that returns a target with an empty scheme or destination raises `ConfigurationError` at publish, instead of a bare `ValueError` or a message about an unregistered scheme `''`
- `modulith docs`: the canvas of the configured contracts module lists its events under `## Events Defined` instead of `## Events Published` when the module has no manifest, because it defines the shared event types and publishes none. Modules named `end` and `m_end` no longer share one Mermaid node in `architecture.mmd` and `events.mmd`; a name that is a Mermaid reserved word after any `m_` prefixes gets one more `m_`, so the node id of a module named `m_` plus a reserved word changes
- `modulith doctor` takes `--baseline`, with the same default as `modulith verify`, and judges boundary health against that file. It used to read only `./.modulith-baseline.json`, so a project that keeps its ratchet baseline elsewhere saw every baselined violation reported as an error and `doctor` exited 1. Its Redis check names the exception, such as `TimeoutError`, when the live backlog query fails with an empty message, instead of printing a blank reason
- `modulith verify`, `docs`, `doctor` and `extract` log one WARNING per module or application package whose source directory they cannot find on `sys.path`, so a clean `verify` no longer hides that a package was never scanned. When a package name has several portions on `sys.path`, they read the portion holding `__init__.py`, the one Python imports, instead of an earlier directory without one
- A worker's `/health` answer cuts a consumer `detail` longer than 1,024 characters and logs the full text once at WARNING. A consumer that failed with a very large error used to push the answer past the 64 KiB the proxy reads when it checks a worker's identity, so the proxy marked the deployment's own worker foreign and stopped routing to it
- `outbox.configure()` and `[tool.modulith.outbox_options]` reject a `claim_lease_seconds` above 86400 seconds (one day) with a `ConfigurationError`. A value such as `1e12` used to pass validation and then made every sweep raise `OverflowError`, so nothing was delivered
- Redis Streams consumers on Redis 6.2 acknowledge a pending message that the stream already trimmed and log it at ERROR, as on Redis 7, instead of leaving it pending forever with an INFO line. A message that left the group's pending list before its retry is logged as acknowledged or dead-lettered, not as vanished delivery metadata
- `load_configuration` rejects a URL given as the SHM broker's `sqlite_path` or `hint_path`, naming `state_dir` and the database broker's `url` instead, where it created a directory named like `sqlite+aiosqlite:`. A broker name with surrounding whitespace is stripped before validation, so `" memory "` is refused for `--topology processes` like `"memory"`
- In a module with `from __future__ import annotations`, `@listener` resolves the event type of a `functools.partial` over an async function and of a sync callable instance, where it raised `AttributeError` on `__qualname__`. A listener object without `__qualname__` whose annotation cannot be resolved gets the intended `TypeError`
- Durable outbox: an async `functools.partial` listener is named by the function it wraps instead of by its `repr`, which embeds a memory address, so its stored listener id no longer changes on every restart. Two partials of one function share an id, and publishing to them raises `ConfigurationError`
- `JsonEventSerializer` encodes each element of a fixed-length tuple field, such as `tuple[datetime, Decimal, UUID]`, with its own type instead of the first element's, and an unparameterized `tuple`, `set` or `frozenset` field decodes back to that type instead of `list`
- A plain module with a module-level `__getattr__` no longer breaks bootstrap when it raises, and is no longer taken for a package when it answers `__path__`. A regular package loaded without `__file__` keeps ownership of its listeners
- Supervisor: when a worker's descendant keeps its stdout or stderr pipe open after the worker exits, each restart drains the previous spawn's log forwarders and closes its subprocess transport, and `stop()` closes it too, so forwarder tasks, file descriptors and transports no longer build up across restarts
- `publish_sync()` bootstraps modupy on the calling thread instead of on its background event-loop thread, so as the first runtime call it detects the application package from the caller's module, a failing bootstrap raises its own error from the call, and startup no longer counts against `timeout`
- `modulith extract` no longer blocks on a sibling import under `if False:` or `if 0:`, follows `importlib.import_module(".x", package="<literal>")` like the matching relative import, and lists every dynamic import it cannot resolve under "Extraction notes" in the extracted README
- OpenTelemetry: a span processor, exporter or sampler that raises no longer fails `publish()`; modupy logs a WARNING and drops the span. A span started inside a listener is a child of that listener's dispatch span
- Postgres outbox store: a sweep that outlives `dispose()` fails with `ConfigurationError("store is disposed")` instead of opening an advisory-lock pool nothing disposes. The cross-loop warning still fires after the first event loop has been garbage-collected, and an advisory unlock that finds the lock already gone logs a WARNING naming the publication, which a peer may have delivered too
- SHM broker: a delivery dead-lettered when it is reclaimed past `max_delivery_attempts` is pruned once its retention passes, like other dead letters; it used to stay in the store forever
- `modulith run --topology processes`: the start-up warning about a retired consumer group says, for a database or SHM group that no longer has a subscription, that no new publication reaches it and only its leftover backlog remains. The check gives up after 10 seconds on a broker store that does not answer and starts the workers, instead of waiting forever
- Reverse proxy: a request to a module with several replicas is served by a healthy replica when the one it picked first is down, answers for another deployment, or misses its identity-check deadline; it answers 502, 503 or 504 only after every replica was tried. A request that may already have reached a replica is never sent to another
- Python 3.14: `@listener` registers a listener with deferred annotations when another of its parameters is annotated with a name imported only under `TYPE_CHECKING`, instead of raising `NameError`
- Python 3.14: an event with one annotation that cannot be resolved, such as a name imported only under `TYPE_CHECKING`, keeps the type hints of its other fields, so they decode as `datetime`, `Decimal`, `UUID` and so on instead of staying strings
- `modulith broker drop-group` checks again, after the confirmation prompt is answered, that the group did not become live while the prompt waited, and aborts if it did. The first Ctrl-C at the prompt aborts the command; it used to be swallowed, so a later `y` still dropped the group
- A listener registered after a process-per-module worker has built its broker consumer logs a WARNING that it receives only events published in that process, not broker deliveries; it used to be silently local-only
- CI tests Python 3.14 too, fails when `uv.lock` is out of date, and runs weekly, so an upstream release that breaks the suite shows up without a push
- `outbox.shutdown()` is final until the next `outbox.configure()`: a listener that publishes during `Runtime.shutdown`'s drain no longer restarts the outbox retry loop after shutdown stopped it, and `outbox.start()` after shutdown does nothing
- `JsonEventSerializer` restores `field(init=False)` dataclass fields after construction, including on frozen and nested dataclasses, instead of failing to decode them, and `serialize` rejects an `InitVar` without a default with a `TypeError` naming the class and field instead of accepting an event the consumer cannot decode
- On the SHM broker, the stale-target warning at consumer start no longer claims that new publishes keep adding to the stale subscription, which SHM has already dropped
- A consumer restart under `no_subscriber_policy="store"` writes the replay ledger with one query per page of retained messages instead of one per message
- Redis Streams replicas no longer run a message's listeners twice when a peer's reclaim fires while a replica is still working through a read or reclaimed batch: each entry's claim is renewed before it is dispatched, and an entry a peer took is skipped. `reclaim_min_idle_ms` now only has to exceed one listener call, not a whole batch
- A worker's last output line without a trailing newline reaches the supervisor log, also when `modulith run --topology processes` stops a worker whose child still holds its pipe, and a worker still writing no longer keeps the other workers' quiet log pipes open at stop or respawn
- The proxy forwards a request carrying both `Transfer-Encoding` and `Content-Length` instead of answering 500, routes a path containing `%0A` to its worker instead of answering 404, and hands backend redirects to the client instead of following them, so an injected redirect-following client no longer drops `Cookie` and `Set-Cookie`
- The SHM store-full and cut-replay messages say what to do: the subscribe error names freeing disk space, lowering `max_store_bytes` to what the SQLite build can hold, or `modulith broker drop-group`; the publish error says when the retired-group warning appears and that groups are named `modulith-<module>`; the cut-replay warning states in minutes when the earliest skipped publication expires
- `modulith extract` fails when the extracted service's contracts module or `_manifest` cannot be imported, copies top-level helpers that are compiled extension modules or sourceless `.pyc` files, and warns, on stderr and under "Extraction notes" in the generated README, about third-party distributions the import check loaded that the generated dependencies do not cover
- Outbox on MySQL at SERIALIZABLE: concurrent sweepers no longer lose a sweep to a deadlock (error 1213), because the claim transaction is retried up to twice
- With `auto_discover` off, the `modulith outbox` no-store message says bootstrap itself imports none of your modules and names both routes: `MODULITH_AUTO_DISCOVER=true`, or binding the store from an entry-point plugin's import, which bootstrap loads
- Packaging: the sdist no longer ships a local `.worktreeinclude`, the `test-suite` extra declares `typing-extensions`, which the tests import, and the classifiers list Python 3.14
- Redis stream-length options above 2**63-1 are rejected with a `ConfigurationError` naming the option, and the default dead-letter cap (`max_stream_len * 10`) is clamped to 2**63-1, so a large `max_stream_len` no longer makes the dead-letter `XADD MAXLEN` fail
- `JsonEventSerializer` refuses at serialize time a value that is only a virtual subclass (ABC `register` or an `__instancecheck__` override) of its field's type, instead of writing a tag no consumer can decode; decoding a subclass tag that more than one class carries raises `ValueError`; and a payload repeating an unknown tag no longer walks the subclass tree once per value (6.2 s down to 1.1 s for 50,000 values over 200 subclasses)
- `modulith run` refuses at start-up a module whose replica ports run past 65535 and two replicas assigned the same port, and `WorkerSpec` rejects a non-integer port when it is built
- The proxy's worker identity check no longer trusts a port again when a probe sent before a respawn answers late, asks for an uncompressed `/health` and treats a compressed one as foreign instead of decoding it past its 64 KiB cap, and treats a deeply nested JSON `/health` body as foreign instead of failing the request with a 500
- Pushing a release tag creates a GitHub Release once the PyPI upload succeeds, with generated notes, a link to the changelog and the built wheel and sdist attached; only that job is granted `contents: write`
- Under `sqlite_synchronous="FULL"` the SHM store also turns on SQLite's `fullfsync` and `checkpoint_fullfsync`, which flush the drive cache on macOS, and opening a store no longer fails when another process grows the file during start-up
- `outbox.unbind_session` ends only the binding its own `bind_session` call created, so a later binding that is still open stays bound when binds overlap
- SHM broker: a hint read after a small gap touches only the slots between the consumer's cursor and the ring's peak instead of the whole ring (about 200 ms to under 0.1 ms per hint at `shm_capacity` 1,000,000), and a hint file that outlived a store reset is reset at open, so hint wake-ups work again
- Database broker: a consumer restart under `no_subscriber_policy="store"` commits the subscription first and then replays retained messages one committed page at a time, so a publish to that target waits for at most one page instead of the whole replay, and a crash between pages keeps the committed pages
- `modulith extract` no longer stalls when the import check leaves a background process holding its pipes, keeps files the import check writes out of `--output`, and removes its hidden staging directory on Ctrl-C; isolated tests (`modulith_isolated`) likewise no longer wait for such a process after the test child exits
- `JsonEventSerializer`: a union field whose matching member is a `NewType`, a type alias or a parameterized generic (such as `list[date]`) round-trips to that member instead of being decoded as the first member, and a non-dataclass event is encoded and decoded from the same annotations
- `modulith broker drop-group` describes what actually happens: a publish to an `expected_consumer_groups` target with no entry raises `ConfigurationError`, the start-up warning comes only from `modulith run --topology processes`, it says to delete a target's key when the dropped group is its only entry, it prints retention in plain seconds instead of `2.592e+06`, and on SHM it says a group that subscribes again within `orphan_retention_seconds` is replayed the retained messages
- Outbox: a publish rolled back with a SAVEPOINT (`session.begin_nested()`) is no longer dispatched after the outer commit, so the "found no row (deleted before delivery?)" warning no longer fires for it, and releasing a SAVEPOINT no longer dispatches its publishes before the outer transaction commits
- A Redis Streams message whose listener kills the worker on every delivery is dead-lettered once its listener has had `max_delivery_attempts` deliveries, instead of being redelivered forever: the next reclaim dead-letters it before the listener runs again
- The proxy's `/_modulith/health` readiness polls share one probe per worker, so a stalled worker holds one probe connection however often it is polled, and the worker probe pool grows to one connection per replica above 100, so a large fleet no longer reads `unreachable` behind a stalled worker
- The `modulith extract` import check no longer refuses a first-party-looking package whose installed distribution the source `[project].dependencies` declares, and its refusal suggests declaring it; extension modules under `<prefix>/DLLs` and pip VCS checkouts under `<prefix>/src` no longer count as first-party when the environment is the project root, and the path comparison ignores case on Windows
- The database broker raises a `ConfigurationError` naming `dispatch_started`, `modulith migrate` and migration `0006_broker_dispatch_started` when the application role cannot add that column, instead of the raw driver privilege error, and a SQLite file still locked when the schema deadline passes raises `TimeoutError` instead of `OperationalError`
- `modulith run --workers`, `modulith dev --isolate` and the `[tool.modulith.workers]` table reject a name that is not a discovered module, exiting 1 with the unknown name and the list of modules, instead of silently ignoring a typo
- A Redis Streams consumer that stops gracefully deletes its own name from the consumer group with `XGROUP DELCONSUMER` when it has no pending entries, so worker restarts no longer pile up in `XINFO CONSUMERS`, and entries it still owns stay reclaimable; a failed delete is logged and does not fail the stop
- The default SHM broker refuses a state directory or state file that another user owns, and a parent directory that other users can write to without the sticky bit (a group-writable parent passes when it belongs to your own group, as with umask 002), and it no longer reads your home directory when `state_dir`, `MODULITH_BROKER_STATE_DIR` or an absolute `sqlite_path` is set
- Outbox rows already at or over a lowered `dead_letter_after_attempts` are dead-lettered at the next sweep instead of being claimed again on every sweep
- MySQL and MariaDB outbox timestamps keep microseconds: migration `0009_outbox_ts_microseconds` widens the outbox's timestamp columns to `DATETIME(6)`, so run `modulith migrate` after upgrading when the outbox tables already exist
- A late consumer group's replay of a large retained SHM backlog no longer holds the SQLite write lock for the whole replay: it commits in batches of 5,000 publications with a short pause between them, so other processes sharing the store can publish during it, and the subscription is recorded only after the last batch
- A busy `--port` stops `modulith run --topology processes` before any worker starts, with exit 1 and "port N is already in use; choose another --port", instead of exit 3 after the workers spawned; when a dead worker's descendant still holds its port, the crash-loop give-up message says so instead of blaming the module, and a port probe that cannot run is logged as a warning
- An `@externalized` event published in a module's worker runs that module's own listeners once: the broker copy carries a `publisher_module` header naming the module (also on an outbox-routed send), and consumers skip that module's listeners, including on its other replicas; other modules' listeners still run from the broker copy, as do all listeners for a message without the header
- `modulith extract` drops only the source's `modupy` requirement, matched by normalized name (so `Modupy[otel]>=0.10` is replaced and `modupy-extras` is kept), carries `[tool.modulith.verify] disabled_rules` into the generated `pyproject.toml`, and says in the README's extraction notes when the source keeps its dependencies outside `[project].dependencies`
- `modulith extract` accepts a root `__init__.py` holding only a docstring and `from __future__` imports, and refuses, naming every directory, an application package that is a namespace package spread over several directories instead of silently copying one of them
- `outbox.configure(claim_strategy="advisory_lock")` raises `ConfigurationError` for a store without `find_by_id` and for an engine on `StaticPool` or `SingletonThreadPool`, instead of redelivering from a stale snapshot or sharing one Postgres session between dispatches; the lock-connection timeout is now `modulith._claims.LockConnectionTimeout`, part of the advisory-lock store protocol
- Two consumers of one group on a SQLite database broker no longer claim the same row, and on MySQL and MariaDB overlapping claims split a backlog as on Postgres instead of the second claim getting nothing (there, pending rows are claimed before stale reclaims; Postgres and SQLite still reclaim the oldest rows first)
- Outbox binding no longer fails quietly: bootstrap logs a WARNING naming the `outbox_options` tuning keys it ignored because a store was bound with `outbox.configure()`, a failed bind disposes the store and engine it created instead of leaking one per retry, and a publish inside a bound session that finds no outbox store bound (for example with `auto_discover = false`) logs one WARNING per process
- The transactional outbox refuses an event whose JSON payload exceeds `max_payload_bytes` at publish, raising `ConfigurationError` before the row is saved, so the business transaction fails instead of committing a row dispatch can never deserialize; a payload exactly at the cap is accepted
- A SHM broker publish refused because the store is full keeps the headroom its due prune freed, and one prune examines at most 1,000 expired publications, resuming where the last one stopped, so a large set of expired publications still held by pending deliveries no longer makes every 100th publish walk all of them
- `modulith extract` prints the source package directory first and warns when it is an installed copy in site-packages; the import-check error and the sibling-import blocker name the file and line to fix, and an application package spread over several directories is refused before the blocker list instead of after `--force`
- The outbox lease sweep no longer abandons the rest of a claimed batch when re-arming or releasing one row's lease fails (it logs a WARNING naming the publication and leaves that row to its lease), and a lease renewal that lands just after the row was completed no longer logs a spurious "lost lease" warning
- A database broker used from a second event loop drops the stopped owner loop's connection pool when it takes over, so later calls succeed; owner election is thread-safe, and a cross-loop call fails with `RuntimeError` when the owner loop has stopped and with `TimeoutError` after 30 seconds when a running owner never serves it
- `modulith extract` no longer lists every distribution sharing a namespace package under "Extraction notes" (for example `opentelemetry-sdk` and `opentelemetry-semantic-conventions` when only `opentelemetry-api` was loaded): it lists only the distributions whose files the import check actually loaded
- `modulith broker drop-group` states in its confirmation prompt how many pending and claimed deliveries the drop deletes, per target with `--target`, on the SHM and database brokers; `--yes` output is unchanged, and a broker without a backlog count still prompts without one
- An outbox lease sweep no longer re-claims, or charges an interrupted attempt to, a publication this process is still delivering after its lease lapsed; a custom store whose `claim_batch` does not declare the new optional `exclude_ids` keyword is called as before
- The database broker's hourly subscription touch no longer waits on rows a replica's subscribe holds locked: it skips them and stamps the rest; a group now counts as live by its recent subscription touch only, not by a recent claim, so the liveness query no longer scans `broker_message`
- In a process-per-module deployment, a worker's outbox lease sweep claims only publications for listeners it hosts, plus broker-route rows, so it no longer claims and releases a sibling worker's rows or lets them crowd out its own batch; a custom store whose `claim_batch` does not declare the new optional `listeners` keyword is called as before
- The database broker's SKIP LOCKED refusal prints the server's own `VERSION()` string and both minimums (MySQL 8.0.1, MariaDB 10.6) instead of a mis-parsed version; an out-of-range or non-numeric option names the option, its `MODULITH_BROKER_*` variable and the value you gave; `expected_consumer_groups` keys are stripped and a leading `database:` is dropped, as consumer targets are; and a whitespace-only `MODULITH_BROKER_*` value counts as unset
- `modulith outbox retry <id>` and `outbox.force_retry()` deliver under the same claim or advisory lock the sweep takes: a row a live peer holds is left to that peer (the command says so and exits 1), and a dead-lettered row gets a fresh attempt budget; `force_retry()` now returns `"retried"`, `"held"` or `"not_found"` instead of `None`
- A SQLite database broker whose schema setup times out no longer leaves a connection-setup statement running in the background that could lock the database file after the error was raised
- `modulith doctor` names the exception type when a check fails with an exception that carries no message, instead of an empty `check raised:` summary
- `modulith audit` no longer overwrites a report file that appears while the audit runs unless `--force` is passed, and relative sqlite URLs keep their `///` form when the CLI prints them masked; a `#` in a sqlite file name no longer leaves the URL's query secrets unmasked
- The Redis Streams broker in the parent process reads `MODULITH_BROKER_URL`, `MODULITH_BROKER_STREAM_PREFIX` and `MODULITH_BROKER_MAX_STREAM_LEN` when `REDIS_URL`, `MODULITH_STREAM_PREFIX` and `MODULITH_STREAM_MAXLEN` are not set, as the supervisor's workers do; the parent used to connect to localhost with the default prefix and keep the 10000 stream cap
- `@listener` accepts a bound method whose function carries a `functools.wraps` decorator, sync or async, instead of raising "must annotate its event parameter"; and a sync bound-method listener's stored outbox id gets the owning module prefix an async one already had (`orders:orders.Notifier.on_placed`), see Upgrade notes. An `async` `functools.wraps` wrapper around a sync function or method now runs it; such a listener used to register and then never run its body
- The proxy answers 404 for the public path `/health`, with or without a query string or a percent-encoded spelling, so a module named `health` no longer exposes its worker's health JSON and the consumer error text in it; the module's other paths, such as `/health/items`, still reach it

### Security

- Process-per-module: a worker's `/health` no longer returns the deployment token. Any local process could read the token from a live worker, listen on a stopped worker's port, and pass the proxy's identity check to receive that module's traffic, credentials included. The proxy now sends a fresh random nonce with each identity check and accepts only an HMAC-SHA256 of the nonce, the module name and the port, keyed by the token. A listener without the token cannot answer, and an answer relayed from another worker or replayed from an earlier check does not match
- The release workflow's publish job pins both of its actions to a commit, the PyPI publish action to v1.14.2 and `actions/download-artifact` to v8.0.1, instead of movable refs such as `release/v1`. Every step of that job can request the PyPI publishing token
- Process-per-module logs no longer carry query strings, so a token passed as a query parameter stays out of them. The proxy and every worker, including workers that the generated Kubernetes manifests and the `modulith extract` Dockerfile start, log uvicorn's access lines and WebSocket handshake lines without the `?…` part. The proxy's process does the same for the `HTTP Request:` line that httpx logs for each forwarded request and readiness probe. Single-process `modulith run` and `modulith dev` leave your application's uvicorn logging as it is

### Upgrade notes

- Durable outbox: run `modulith migrate` (migration `0008_outbox_trace_context`) before starting this version. On an outbox table without the new `trace_context` column every durable publish, claim and delivery fails, while `modulith outbox status` still prints counts. Tables created from the ORM metadata already have the column, and the migration skips it there. Rows written by an earlier version deliver as before, without a trace context
- Durable outbox: run `modulith migrate` (migration `0007_outbox_dispatch_started`) before starting this version. On an outbox table without the new column every durable publish, claim and delivery fails, while `modulith outbox status` and `modulith doctor` still print counts and can report the outbox healthy. Tables created from the ORM metadata already have the column, and the migration skips it there
- Migrations: the first `modulith migrate`, or raw `alembic upgrade`, after upgrading moves modupy's revision from `alembic_version` into the new `modulith_alembic_version` table before it migrates. It runs no migration again, leaves any other revision in `alembic_version` alone, and drops that table only if it is then empty
- Boundary verification: package-level imports of a sibling module are now checked (see Changed). Run `modulith verify` before upgrading a project that sets `strict_boundaries = true`, because such an import now stops the app from starting
- Broker configuration: `max_payload_bytes` is checked when the app starts, for every broker (see Fixed). On the shm broker a value above 1,000,000,000 bytes, including the 1 GiB the documentation gave as the maximum, now stops the app from starting, as do a bool or a float under any broker and an invalid `MODULITH_BROKER_MAX_PAYLOAD_BYTES` under the in-memory broker. Lower an shm value to 1,000,000,000 or less
- Durable outbox: a sync `def` method registered as a bound method stores a new listener id (see Fixed). Drain pending and failed outbox rows for such listeners before upgrading: a row left under the old id is never delivered, and either dead-letters (single process) or stays pending (process-per-module). MIGRATION_GUIDE.md "Upgrading to 0.11.0" has the details

## [0.10.0] — 2026-09-29

The `v0.10.0` tag first marked an unpublished build of 2026-09-02 and now marks this release. Where an entry below describes earlier behavior, that behavior may exist only in that unpublished build.

### Upgrade notes

- Durable outbox with callable-instance or bound-method listeners: drain the outbox before upgrading. Their stored listener ids change, so incomplete rows stored under the old ids match no listener after the upgrade and dead-letter, and replaying them fails the same way
- Rolling deploys whose events carry a subclass instance in a field declared as its base class: upgrade consumers before producers, because a consumer from before the upgrade cannot decode the new subclass envelope
- Process-per-module topology with an `outbox` other than `memory`: set `outbox_url` (`MODULITH_OUTBOX_URL`) or bind a store with `outbox.configure()` in every worker, because a worker without a bound store now refuses to start
- Database broker with Alembic-managed tables: run migration `0006_broker_dispatch_started`; self-bootstrapped tables gain the column automatically
- SHM broker in production: set `state_dir`, or pin `sqlite_path`/`url` to an absolute path. The default store location is keyed on the package's install path, so a redeploy to a new path starts an empty store
- SHM broker with consumer groups that can subscribe more than an hour after a publication (a first start, a rollback to a release that consumes a target again, or a group re-added after `drop-group`): set `orphan_retention_seconds` (`MODULITH_BROKER_ORPHAN_RETENTION_SECONDS`) to `86400` to keep the old 24-hour replay window, and size `max_store_bytes` for it. Publications already stored keep the expiry they were written with. Drop a retired module's group with `modulith broker drop-group --force` as soon as no host runs it: it pins every publication to its targets, and the startup warning names it only 24 hours after its last consumer activity
- Process-per-module topology with a module named `health`: that module's root GET route no longer answers `GET /health`, because the worker's own `/health` answers that path first. Serve it from another path, such as `/health/`; startup logs a WARNING naming the hidden route
- Durable outbox with `claim_strategy="advisory_lock"`: advisory locks now take connections from a second pool sized like the store engine's. With a `QueuePool` (the async engine default), budget up to twice `pool_size` + `max_overflow` Postgres connections per process; `NullPool` and `max_overflow=-1` bound neither pool, so a burst opens one lock connection per in-flight row

### Added

- `modulith extract <module>` — scaffold a wheel-buildable standalone service (`pyproject.toml`, `Dockerfile`, `README.md`, `.env.example`) from one module; boundary/shared-table blockers require `--force`, while unsafe output paths and escaping source symlinks are always rejected
- `modulith k8s-manifest` — generate RFC-1123-safe Deployment, Service, and Ingress names; validate ports; pass the contracts module and supported broker settings; reference connection secrets without embedding credentials
- `modulith openapi` — merge module OpenAPI documents into one build-time spec, prefix schema names, and reject incompatible collisions or duplicate operation IDs
- `modulith doctor` — three new checks: **actuator token** (including an error when token mode lacks a token), **single-host broker**, and **redis retention**; process-split readiness also reports table-only cross-module coupling
- Per-module Postgres schema — `broker_options.schema` / `MODULITH_BROKER_SCHEMA` for the database broker, and alembic `-x schema=` / `MODULITH_DB_SCHEMA` for migrations, applied via `schema_translate_map` so `Table`/`MetaData` definitions stay unchanged
- `modulith broker drop-group <group>` removes a consumer group's subscriptions and pending deliveries on the SHM and database brokers after confirmation, and `--target <target>` removes only that target's subscription and deliveries. It names the store it acts on (the SHM file, or the database URL with its password masked), never creates a missing store or schema, warns when the group is the only subscriber of a target, stating what later publishes to it will do under the broker's policy in effect, warns when the database broker's `expected_consumer_groups` still lists the group and will keep queuing messages for it, and exits 1 when nothing matched. Without `--force` it refuses a group the current deployment still derives or that a consumer served in the last 24 hours. Running consumers re-stamp their subscriptions hourly, but consumers from earlier releases do not, so upgrade them first. `modulith run` warns about consumer groups that no current module derives and no consumer has served in 24 hours, because a retired module's group keeps every publication pinned. Nothing is removed automatically
- Durable outbox: `outbox = "postgres"` plus the new `outbox_url` (`MODULITH_OUTBOX_URL`) builds and binds the store in every process, including process-topology workers and, with `auto_discover` on, the `modulith outbox` CLI, and applies the claim keys of `[tool.modulith.outbox_options]` (`claim_strategy`, `claim_lease_seconds`, `claim_batch_size`) to it; an explicit `outbox.configure()` still wins. The new `outbox.start()` starts the retry loop from an ASGI lifespan, and workers call it at startup. A single-process app calls `modulith.bootstrap()` before it, because bootstrap binds the store, and only with `auto_discover` on; without discovery, bind the store with `outbox.configure()`

### Changed

- **Breaking:** a process-topology worker whose `outbox` is not `memory` refuses to start without a bound store (see Upgrade notes)
- **Breaking:** SHM broker: publications are retained for one hour instead of 24 hours by default, so a consumer group that subscribes more than an hour after a publication, for the first time or again after a rollback, no longer receives it (see Upgrade notes). In delete mode without dead letters, the default 1 GiB store now sustains about 24 times the publish rate: roughly 165 instead of 7 publications/s for 1 KiB payloads and two groups. Mark mode stays bound by its 3-day terminal retention
- SHM broker: startup logs the resolved store path at INFO, naming the SQLite file and whether its location is the default or explicit. `modulith run --topology processes` warns when `state_dir` is not set and no absolute `sqlite_path`/`url` pins the store. README, DEPLOYMENT and COOKBOOK say to set `state_dir` in production
- Database broker, process topology: a worker whose module has no listeners now builds an empty consumer, without a poll task, so startup can warn about subscriptions its group still holds, as SHM workers already did. Its `/health` therefore reports that consumer's readiness (`{"status": "ready", "ready": true}`) instead of `{"status": "ok"}`
- Database and SHM consumers store at most the first 500 characters of a failing listener's error, as the outbox does; the full text is still logged
- `modulith doctor`'s process-split readiness check now also counts cross-module table references (a coupling direct imports can't see) and reports, per module, tables not prefixed with the module's own name; the "microservice-ready" tier now additionally requires zero cross-module table references, otherwise the headline reads "process-split ready (shared tables block extraction)" instead
- The verifier's `data-ownership` rule now detects `ForeignKey("table.col")` string literals referencing another module's table, not just `Table()`/`__tablename__` declarations, and warns when a module with a non-empty `owns_tables` defines a table it doesn't declare there
- `modulith audit`'s shared-table detection now also follows `ForeignKey` string literals, mirroring the verifier
- SQL schema identifiers are validated consistently through configuration, environment variables, Alembic `-x`, and direct database-broker construction
- Enabling a named migration schema now refuses to abandon existing Modulith tables or Alembic history in `public`; data movement remains an explicit operator migration
- Artifact generators import application modules and therefore require trusted source; `openapi` reports an actionable `modupy[fastapi]` installation error when FastAPI is unavailable
- `MODULITH_DEV_WARN_ONLY` is limited to single-process `modulith dev`; process topology and `modulith run` continue enforcing strict boundaries
- `JsonEventSerializer.deserialize` now enforces a payload cap — `MODULITH_BROKER_MAX_PAYLOAD_BYTES`, else `broker_options["max_payload_bytes"]`, else 16 MiB — and raises `ConfigurationError` for an oversized payload where it previously decoded unconditionally; the cap resolves lazily from the loaded broker config at first deserialize (or from the new `max_payload_bytes` constructor argument) instead of freezing a default before configuration is available

### Fixed

- Database broker: schema-aware alembic revisions skip tables/indexes the broker already bootstrapped instead of erroring; a stale claim past `max_attempts` is now reclaimed, retried, and dead-lettered instead of stuck forever; the broker schema falls back to `MODULITH_DB_SCHEMA` when unset; a database broker or store used from a second event loop now warns once instead of deadlocking on schema/session setup
- Outbox: the retry loop recreates itself if its event loop closes instead of dying silently; `shutdown()` no longer raises on an already-closed loop; lease renewal re-raises a real shutdown cancellation instead of swallowing it and hanging shutdown forever; `claim_lease_seconds` must be finite and positive; `status()` and the doctor outbox check now include archived-row counts (`count_archived`)
- SHM broker: the ring file's temporary descriptor is closed before it is linked into place, so a racing peer on Windows no longer sees `st_nlink == 2` and rejects the hint file; completion pruning under retention 0 also removes rows completed in the same clock tick as the prune call; per-event-loop store locks evict closed loops instead of leaking; `claim_batch` respects `max_attempts` end-to-end so a reclaimed row is retried and eventually dead-lettered instead of looping forever; pruning runs every 100 publishes instead of every publish; added a backfilled expiry index and a deterministic claim-cost test
- Redis broker/consumer: `MODULITH_BROKER_MAX_PAYLOAD_BYTES` and the dead-letter max-stream-len env var are read ahead of `broker_options`; the dead-letter script checks for an existing dedup entry before appending, so a replayed acknowledgment can no longer duplicate a dead-letter record
- Polling consumer: idle backoff never drops below the configured poll interval, so raising `poll_interval_ms` above the previous 0.5s floor actually reduces poll frequency
- Reverse proxy: requests round-robin across a module's healthy replica instances instead of always hitting the first one, and a replica marked down is retried after a cooldown instead of staying excluded forever
- Supervisor: failed worker instances are now reported through `/_modulith/health`; `stop()` no longer sends a second, functionally-identical kill signal on Windows, where `terminate()` and `kill()` are the same hard stop
- Config: a whitespace-only `MODULITH_*` env var is treated as unset, matching the empty-string contract; `[tool.modulith.verify].disabled_rules` is honored by the verifier itself (previously ignored), and an unknown rule name in it now warns
- `sync.publish_sync`'s nested-loop dispatch bounds its `loop_ready` wait so a failure before the nested loop starts raises the documented timeout instead of hanging forever
- `@listener` recognizes an async-callable class instance (not just a plain async function) as an async handler
- Observability hooks now match module boundaries the same way the verifier does
- Generated docs and canvases are written as UTF-8 explicitly
- k8s manifest generation: the Ingress path is the raw module name (YAML-quoted) instead of a hyphenated one that could mismatch the worker's actual route prefix, and a non-identifier module name is now rejected instead of producing a broken manifest
- `modulith extract`: a parse failure during extraction is now a blocker (`--force`-overridable) instead of silently skipped; the contracts module is exempt from the shared-table scan; a module/helper name that doesn't resolve to a real importable package is now an error instead of writing an empty extraction tree
- Verifier: `importlib.import_module()`/`__import__()` string-literal imports now count as cross-module imports like a normal `import` statement
- Testing plugin: the manifest registry is snapshotted and restored alongside `sys.modules` between tests, and `modulith.testing` no longer leaks helper imports (`Any`, `MagicMock`, `dataclass`, …) into its public namespace — a guard test now enforces that, like the top-level package's
- `modulith dev --isolate` now states, in `--help` and on stderr, that every other discovered module is not started and its routes 404
- Packaging: dropped a `py.typed` include that pointed at a directory the wheel doesn't ship; `.opencode/` is excluded from the sdist; CI and release inspection now require `alembic.ini` and `py.typed` to be present in the built distribution
- Raised the `redis` extra's floor to `redis>=5.0.1` (the actual tested minimum)
- The issue template's "Question or usage help" contact link now points at a working `issues/new?labels=question` URL instead of the disabled Discussions tab
- Consumer `stop()` (database, SHM and Redis Streams consumers) can no longer hang forever on a poll task whose cancellation is absorbed — SQLAlchemy shields a cancelled connection's graceful close, and a driver that never finishes it swallowed the only cancel. `stop()` now re-cancels after 10 s and, if the task still ignores that, logs an error and abandons it after another 10 s; cancelling the stopping task itself still reaches the poll task first
- Durable outbox: one publication is no longer delivered twice when after-commit dispatch races a sweep. Under `claim_strategy="lease"`, after-commit dispatch claims its row with the sweep's lease, and a sweep's lease renewal fails on a completed row; a row a crashed process was delivering is recovered once its lease expires, normally within `claim_lease_seconds` plus `retry_interval_seconds`. Under `claim_strategy="advisory_lock"`, the sweep re-reads each row after locking and skips one a peer already completed, dead-lettered or deleted, or that is still backing off, and after-commit dispatch holds the row's advisory lock and skips a row a peer's sweep holds. Advisory locks use a second connection pool (see Upgrade notes); an after-commit dispatch or a sweep that waits past `pool_timeout` for a lock connection logs one WARNING and leaves the row, uncharged, to a later sweep
- Durable outbox (`"lease"` claim strategy): a lease renewal that raises, for example on a dropped database connection, no longer stops renewals or surfaces as an error after a successful delivery; it is logged and retried until the lease runs out
- Durable outbox (SQLAlchemy store, `"lease"` claim strategy): on MySQL and SQLite, concurrent sweepers could claim and deliver the same publications. Off Postgres, `claim_batch` now takes each row with a conditional `UPDATE` that re-checks the lease and keeps only the rows it won. Postgres keeps `FOR UPDATE SKIP LOCKED`
- Durable outbox: callable-instance listeners (objects defining `__call__`) now get distinct, restart-stable stored ids; before, two of them for one event shared an id, so one ran twice and the other never ran. Callable-instance and bound-method listeners are stored as `<class module>.<ClassName>`, prefixed with the registering module package (`orders:shared.X`) when registered from a module, so one class instantiated in two modules keeps separate rows; plain-function ids are unchanged. Two listeners that would still share an id raise `ConfigurationError` on the first durable publish (see Upgrade notes)
- Durable outbox: a publish that reaches a bound session after its last commit, which includes every FastAPI `BackgroundTasks` publish under the old COOKBOOK `get_db`, is no longer discarded silently. A rollback or close that discards outbox publications logs a WARNING naming the event types, and the COOKBOOK's `get_db` now commits after `yield`, so such publishes are delivered
- Durable outbox: a task started with `asyncio.create_task` inside a request bound with `bind_session` no longer loses events it publishes after `unbind_session`; those publishes now dispatch directly, like any unbound publish. Before, they were added to the finished request's session and silently dropped. Internal: `modulith.builtin.outbox._current_session` now holds a binding holder; adapters that read it directly should call `outbox._bound_session()`
- Durable outbox: a worker sharing an outbox table with other workers never charges attempts on rows for listeners it does not run
- A broker target with whitespace around its scheme or destination, such as `@externalized(target="redis-streams: orders.placed")`, published to a destination no consumer read, silently losing the event on the Redis, SHM and database brokers. Publishing, consuming, runtime routing and outbox dispatch now strip both parts and split on the first colon only; `@externalized` stores the normalized target and raises `ConfigurationError` at decoration time when the scheme or destination is empty
- Database and SHM brokers: a consumer claims only deliveries for targets it currently consumes. After a listener moves or is removed, including on the upgrade past the sibling-listener fix below, the group's consumer no longer dead-letters every publish to the old target with an ERROR. It warns once at start with the pending count, and `modulith broker drop-group <group> --target <target>` removes that target's subscription and deliveries. Nothing is removed automatically
- Database and SHM brokers: a consumer that crash-looped or kept restarting on one poison message no longer dead-letters the other messages claimed in the same batch that had not started dispatching; an attempt is charged only when a message's dispatch has started. The database broker gains `broker_message.dispatch_started` through migration `0006_broker_dispatch_started` (self-bootstrapped tables gain it automatically); SHM stores gain the column when opened
- Database broker: `publish_sync()` against Postgres or MySQL no longer fails with "attached to a different loop" when a worker's consumer shares the broker; calls from another event loop now run on the loop that owns the engine's connection pool, which must stay running and unblocked
- Database broker: MySQL servers older than 8.0.1 and MariaDB servers older than 10.6 are rejected with a `ConfigurationError` at consumer start naming the server version and the minimum; before, every claim failed with a `SKIP LOCKED` syntax error. The release is read from the leading numbers of the server's `VERSION()`, after MariaDB's `5.5.5-` prefix, so distribution-suffixed and MariaDB Enterprise (`10.6.12-8-MariaDB-enterprise`) version strings are recognized
- Database broker: in-memory SQLite URLs select `StaticPool` explicitly instead of relying on SQLAlchemy 2.1's deprecated inference from `mode=memory`
- SHM broker: a full store no longer blocks its consumers. Publishes are refused a small consumer reserve (32 pages, or one eighth of a store under 256 pages) below `max_store_bytes`, while claims, acks, fails, dead-letters and prunes always commit, past `max_store_bytes` if they must. Consumers therefore drain the backlog in either completion mode, including a store filled by an earlier release or reopened with a lower limit; before, every claim failed with "database or disk is full". `max_store_bytes` bounds what publishes add, not the file: consumer writes can grow `broker.db` past it, and the WAL file is not counted. A subscribe into a full store no longer fails and stops the worker: the group's subscription is always recorded, and the replay of a newly subscribed target's retained publications adds only those the group lacks, oldest first, and stops 8 pages below the publish budget, so a small publish that fit before the replay still fits right after it. Under `completion_mode="mark"` the replay uses at most half the room left below that limit, because claiming and acking its rows grows them in place. Draining the replayed rows can still take the store past the budget, as any consumer write can: failed and dead-lettered rows keep their error text, and under mark mode claiming and acking grows every row, including rows other groups replayed. Publishes are then refused until prune frees pages or `max_store_bytes` is raised. A replay cut short logs one WARNING per target naming the group, the target, the replayed and skipped counts, and how to recover the skipped publications without losing work. When SQLite will not raise its page limit, the store-full error names the SQLite version
- SHM broker: `orphan_retention_seconds` is now an SHM broker option (`MODULITH_BROKER_ORPHAN_RETENTION_SECONDS`), with a one-hour default (see Changed). The store-full error and the docs state the sizing rule, sustainable publish rate ≈ `max_store_bytes / (bytes per publication × orphan_retention_seconds)`, cover backlog, retired groups, and mark-mode and dead-letter retention, and point to `modulith broker drop-group`; they no longer suggest pruning, which cannot free retained publications. `orphan_retention_seconds` above 100 years is rejected at construction on both brokers; on the database broker it used to raise `OverflowError` at publish
- Redis Streams broker: `max_stream_len` / `MODULITH_STREAM_MAXLEN` and `dlq_max_stream_len` / `MODULITH_BROKER_DLQ_MAX_STREAM_LEN` must now be positive integers. Zero, negative or non-numeric values raise `ConfigurationError` at broker construction; before, 0 made every XADD trim the stream to empty, so published events were silently lost
- Redis Streams broker: a non-numeric `MODULITH_BROKER_MAX_PAYLOAD_BYTES` now raises `ConfigurationError` at startup instead of a bare `ValueError`
- Consumers (database, SHM, Redis Streams): a transient failure to ack, fail, dead-letter or renew no longer leaves `/health` degraded forever. The failure clears when the same operation next succeeds on that target, or expires after the redelivery window (`reclaim_stale_seconds`; Redis `reclaim_min_idle_ms`); on Redis it also clears once the message is no longer pending. An operation that keeps failing keeps the consumer degraded
- Consumers: a listener that never returns, or a Redis server that stops answering, no longer leaves a consumer silently stalled while `/health` reports ready. The database and SHM consumers report `degraded` once a batch outlives the renew deadline and log the stuck event type and row. The Redis consumer reports `degraded` when no read completes for five block intervals. The Redis client now defaults `socket_timeout` to the block time plus 5 s and enables `socket_keepalive`; values in the URL win
- Process-per-module topology: a worker now runs only the listeners of its own module, including a module package that an entry-point plugin imports during bootstrap. Before, a sibling module the worker's package imported had its listeners run in that worker too, so one event could run a listener twice, once in the wrong process; transactional (outbox) publishes also persisted rows for those sibling listeners. Each worker's consumer now accepts only its own modules' event types. SPEC and the migration guide now say that plugin and hook listeners suppress broker routing of the non-externalized events they handle, and that a listener in a plain, non-package file or in a namespace folder without `__init__.py` belongs, in each process, to the module package whose import first loads that file: a worker whose module imports the file after a sibling's import loaded it does not run it, two modules that each import it directly both run it, and a file first loaded by the application package's `__init__.py` or by the contracts package runs in every worker. Define such a listener inside the module package whose worker must run it
- Process-per-module topology: the worker port base is configurable (`worker_port_base`, `MODULITH_WORKER_PORT_BASE`, `modulith run --worker-port-base`, default 9001), and `modulith run` refuses a proxy port that collides with a worker port before spawning anything. The proxy checks each worker's per-deployment identity before forwarding to it, again after the worker is marked down or foreign, and as soon as its worker process exits, whether or not the supervisor restarts it, and answers 503 "foreign deployment" for another deployment's worker. The check catches an accidental port collision; its token is not a secret and does not defend against a hostile local process. The check never fails a slow worker: it is bounded at 30 s and 64 KiB, and past the deadline the request gets 504 without the worker being marked down. Requests that arrive while a worker's identity check is in flight wait on that one check, so a stalled worker ties up a single probe connection. A module named `health` can no longer shadow the worker's own `/health`: the worker answers `GET /health` itself, and startup logs a WARNING naming the module route that path hides; the module's other routes, including `/health/`, are unaffected
- Process-per-module supervisor: a worker's exit is noticed at once even when a helper process the worker started still holds its output pipes. Before, the restart, the crash-loop breaker and `stop()` all waited for that helper to exit, possibly forever. When such a helper still holds the worker's port, the restart waits up to the maximum restart backoff (60 s) for the port to be released and logs one WARNING; the wait does not count as a crash, and past it the respawn goes ahead
- Process-per-module proxy: the deployment is no longer capped at 100 in-flight requests. The upstream pool is bounded by `MODULITH_PROXY_MAX_CONNECTIONS` (default 1000). A full pool answers 503 without marking the worker down and logs a WARNING naming the pool (request or health-probe) and its limit; health probes use their own pool
- Serializers: a nested dataclass field declared as a base class now round-trips a subclass instance; the concrete class is resolved only among the declared class's already-imported subclasses, never imported from the payload. `NewType` fields (plain, Optional, list) and type aliases decode as the type they name. Values of exactly the declared class keep their untagged encoding, so stored rows still decode. A consumer that has not imported the subclass decodes the value as the declared class when its fields fit, logging one WARNING per unknown tag. A tagged value in an Optional or union field that fails to reconstruct raises; it never reaches the listener as a raw dict. An alias that cannot be evaluated, or a cyclic one, is treated as opaque (see Upgrade notes)
- `modulith audit` without a PATH now audits the application package, `src/<pkg>` or the single top-level package (even beside script folders such as `tools/`), and prints the root it chose; a PATH you pass is audited as given. Before, run from a project root it proposed the whole application as one module and scored any codebase 100/100. With fewer than two module candidates, or when no import crosses module candidates but some reach folders below the audited root that are not candidates, it warns and reports the readiness score as not applicable. Unreadable directories are skipped, a file PATH exits 1, and the report names the audited folder without a machine-specific absolute path
- `modulith verify` and `modulith extract` now find an application package under a PEP 420 namespace root when another installed portion of that root comes earlier on `sys.path`, the order an editable install's `.pth` file produces. Before, `verify` silently checked no imports in that layout, so it passed apps that broke the boundary rules, and `extract` exited 1 with "could not resolve package directory". In this layout `verify` reports violation locations relative to the project's source root, so a ratchet baseline written in one checkout still grandfathers its violations in another
- `modulith extract` now copies every package-level helper the extracted module, its contracts and its helpers import, transitively, including helpers imported as `from <pkg> import <submodule>`, which it used to drop silently. An import of another declared module now blocks extraction unless `--force` is passed; the contracts package is copied, not blocked. Before publishing, extract imports the extracted copy, never the monolith, in a subprocess and exits 1 naming the failing import, so the service's third-party dependencies must be installed where it runs. `--force` never skips this check. The check works when the project and Python sit on different Windows drives, and it still catches first-party code imported from the source tree when the project lies inside the virtualenv or interpreter prefix, including on Windows, where `site.getsitepackages()` lists the virtualenv root. When the application resolves to an installed, non-editable copy in site-packages, only its own top-level package counts as first-party, so other installed distributions are not reported. Contracts are resolved the way Python imports them, and a contracts directory without `__init__.py` has its files scanned for helper imports. The package path and every helper's parent folder get an `__init__.py` only where the source has one, so a PEP 420 namespace root stays a namespace, its other installed portions stay importable, and a namespace helper folder does not become an extra module in the service
- Tests marked `@pytest.mark.modulith_isolated` that skip or xfail now report SKIPPED / XFAIL / XPASS instead of PASSED, and an isolated child that exits 0 without running or finishing the test, including through `os._exit(0)` or `pytest.exit(returncode=0)` in its body, fails it. The child's outcome travels over a private result file, so a user's `--junitxml` is unaffected
- Demo app: in durable mode `POST /orders` commits inside the route before responding, so a failed commit returns an error instead of 200 for an order that was rolled back. The inventory listener records an order as handled only after `StockReserved` is published, so a redelivery after a failed publish publishes again
- Dependencies: the `postgres`, `database` and `test` extras require `sqlalchemy[asyncio]`, because SQLAlchemy 2.1 installs `greenlet` only through that extra and the async adapters cannot import without it; the `database` and `integration` extras cap PyMySQL below 1.2.1, whose releases break aiomysql 0.3.2 on every MySQL write

### Security

- The process-per-module reverse proxy now builds each upstream URL from the matched backend's scheme, host and port, and matches routing rules on the same bytes it forwards. A request-target that does not start with `/`, or that contains a `.`/`..` path segment (literal or percent-encoded), now gets 400 and reaches no worker. Before, such a target could send the request, client headers included, to another host, or reach a worker's internal `/health`
- The process-per-module proxy no longer stores upstream cookies. Before, its shared HTTP client kept every `Set-Cookie` a worker sent and replayed it on later requests from other clients and on health probes, so one user's session cookie could reach requests made for another user. A client's own `Cookie` header and upstream `Set-Cookie` responses still pass through unchanged
- The proxy's upstream clients ignore `HTTP_PROXY`/`ALL_PROXY` from the environment. Before, with the common `NO_PROXY=localhost` (which does not match `127.0.0.1`), every proxied request and its credential headers went to the environment's proxy

## [0.9.0] — 2026-07-22

**Pre-1.0 feature-complete alpha release.** All Phase 0–3 features are implemented and tested; the core API is stable enough for early adopters, though the public API may still shift before 1.0. See [STABILITY.md](docs/STABILITY.md) for pre-1.0 SemVer guarantees.

### Added

#### Core Framework
- **Module system** — Auto-discovery of subpackages as modules with configurable naming
- **Event-driven boundaries** — `@event`, `@listener`, `publish()` API with async/sync support
- **Boundary verifier** — Six default rules for cross-module dependency compliance
  - `no-internal-imports` — no reaching into another module's private packages or `_`-prefixed names
  - `use-contracts` — shared types come from the contracts module; no wildcard cross-module imports
  - `undeclared-dependency` — every cross-module import must appear in the manifest's `declared_dependencies`
  - `data-ownership` — exactly one module owns a table; others reach it through events or its public API
  - `contracts-is-sink` — the contracts module may not import application modules
  - `no-cyclic-dependency` — the module dependency graph stays acyclic
  - Manual baseline ratcheting for gradual remediation
- **Module manifests** — `declare_module()` with startup verification of contract satisfaction
- **Plugin system** — Pluggy-based hooks for custom brokers, verifiers, serializers, and lifecycle

#### Durability & Outbox
- **Transactional outbox pattern** — Atomic publish-with-transaction for at-least-once delivery
- **Postgres adapter** — SQLAlchemy + async driver for production outbox store
- **SQLite outbox** — The same adapter pointed at a `sqlite+aiosqlite://` URL, for zero-infrastructure deployments; there is no separate SQLite module
- **Crash recovery** — Automatic replay of uncommitted events on restart
- **Retry loop** — Exponential backoff with configurable max attempts and dead-letter store

#### Brokers
- **In-memory broker** — Fast, non-durable, for development and testing
- **Database broker** — Generic SQL broker with `FOR UPDATE SKIP LOCKED` lock-free fan-out
  - Supports Postgres, MySQL, SQLite (embedded or networked)
  - Consumer group semantics via claim leases
  - Automatic rebalancing on consumer crash
  - Built-in dead-letter and age-based pruning
- **Redis Streams broker** — High-throughput, distributed
  - Consumer group management with automatic pending-entry recovery
  - Dead-letter handling for failed listeners
  - Soft import (optional dependency)

#### Process Topology
- **Single-process (default)** — All modules in one FastAPI app
- **Process-per-module** — Modules as separate worker processes behind a reverse proxy
  - Worker supervisor with crash recovery and graceful shutdown
  - Configurable module-to-worker assignment
  - Cross-process event delivery via broker
  - Health check propagation
- **Topology CLI** — `modulith run --topology {single,processes}`

#### CLI
- `modulith dev` — Development server with auto-reload banner
- `modulith run` — Production mode with optional process topology
- `modulith verify` — Boundary compliance checks with ratchet baseline
- `modulith docs` — Auto-generate Mermaid architecture diagrams + event flow
- `modulith info` — Introspect detected package, modules, manifests, plugins
- `modulith doctor` — Health checks on brokers, stores, and driver wiring
- `modulith audit` — AST-based codebase scan for brownfield migration insights
- `modulith outbox {status,retry,purge,dead-letter}` — Operational commands for event management

#### Testing
- **pytest plugin** — Auto-discovery and fixture injection
- **Fixtures**
  - `modulith_app` — Fresh runtime per test
  - `modulith_module` — Module-isolated runtime with manifests cleared
  - `scenario` — Fluent event-driven test API with `publish().expect_event().within()`
- **Subprocess isolation** — `@pytest.mark.modulith_isolated` for testing topology in CI
- **Captured state** — `ModulithTestApp.published_events`, `.listener_calls`, and `.published_events_of_type()` for assertions

#### Observability
- **OpenTelemetry integration** — Spans for publish, listen, and outbox dispatch
- **Soft OTel import** — Silent no-op if not installed
- **Instrumentation** — Events and listeners emit to configured exporters (console, Jaeger, Prometheus)

#### Documentation
- **Architecture guide** — Internal design, plugin contracts, broker comparison
- **Migration guide** — Strategies for adopting modulith in existing FastAPI applications
- **API reference** — Auto-generated from docstrings for all public APIs
- **Cookbook** — 11 recipes covering common patterns
- **Deployment guide** — Scaling from monolith to process-per-module, Docker, Kubernetes, operational playbooks
- **Examples** — Runnable demo app (`examples/demo_app/shop`) demonstrating all modes

### Fixed

- Verifier false positives from aliased imports (now correctly traces through `__all__` and re-exports)
- `modulith outbox purge` left `event_publications_archive` untouched — under `completion_mode="archive"` the primary table holds no completed rows, so the purge reported a truthful-looking zero every night while the archive grew without bound. It now deletes from both tables and returns the combined row count
- Outbox claim-lease handling under concurrent claims
- Broker consumer group rebalancing on member timeout
- Health check propagation in multi-worker topology
- Graceful shutdown cascade in supervisor (waits for in-flight listeners)

### Security

- Input validation for configuration strings and broker URLs
- SQL injection prevention via SQLAlchemy ORM (parameterized queries)
- Event payload size limits to prevent unbounded memory use

### Documentation

- Full restructuring to separate concerns (internal architecture, operational guides, API)
- Deployment patterns with scaling strategies
- Troubleshooting guide for common production scenarios
- Version constraints and supported Python versions (3.11+)

### Performance

- Outbox scan indexes (migration `0005_outbox_scan_indexes`) — a partial expression index on the sweep's claim ordering, so a sweep no longer reads and sorts every pending row on each pass (Postgres only: it needs both functional and partial index support), plus a `completed_at` index on the archive table for the purge scan on every dialect
- Batch event dispatch for database and Redis brokers (configurable batch size)
- Connection pooling for database brokers
- Claim-lease-based lock-free fan-out (Postgres broker)
- Concurrent listener invocation within a worker (configurable concurrency)
