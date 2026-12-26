# The `modulith` command

Read this when:

- you need the exact command, flag, default or exit code;
- a command failed and you have to tell a violation from a usage error from a configuration error;
- you are deciding which command to run next, or whether a command is safe to run here.

## Contents

- [Run these, in this order](#run-these-in-this-order)
- [Install and invoke](#install-and-invoke)
- [How the CLI finds the project and the package](#how-the-cli-finds-the-project-and-the-package)
- [Which commands import your code](#which-commands-import-your-code)
- [Exit codes](#exit-codes)
- [Commands](#commands): [`init`](#modulith-init), [`add module`](#modulith-add-module), [`skill install`](#modulith-skill-install), [`info`](#modulith-info), [`verify`](#modulith-verify), [`events`](#modulith-events), [`doctor`](#modulith-doctor), [`dev`](#modulith-dev), [`run`](#modulith-run), [`docs`](#modulith-docs), [`audit`](#modulith-audit), [`migrate`](#modulith-migrate), [`outbox`](#modulith-outbox), [`broker`](#modulith-broker), [`extract`](#modulith-extract), [`k8s-manifest`](#modulith-k8s-manifest), [`openapi`](#modulith-openapi)
- [Mistakes that look right](#mistakes-that-look-right)

## Run these, in this order

| When | Run | What you need from it |
|---|---|---|
| First, in any project you did not just create | `modulith info` | the package, its modules, and `outbox` / `broker` / `topology`. Exit 1 means no package was found or it does not import: fix that first |
| There is no project yet | `modulith init myapp .` in the directory you were given, or `modulith init myapp`, then `cd myapp`; add `--empty` when the user's domain is not orders and payments | a runnable project with tests; every later command runs from the project root, the directory with its `pyproject.toml` |
| Before you change an event or a listener | `modulith events OrderCreated`, or `modulith events payments` for one module | who publishes it, who listens, and the file and line of each |
| A new module | `modulith add module shipping` | the module with a router and its test, mounted in `main.py` |
| After every change, before you call the work done | `modulith verify` | exit 0 and `✓ no boundary violations` |
| At the same moment | `pytest` | exit 0 and the number of tests that ran, which must not be 0 |
| After a change to `[tool.modulith]`, the outbox wiring, the topology, a broker, a manifest, a listener or an event's fields | `modulith doctor` | exit 0; read every `⚠` line, they pass but they are findings |
| To watch it serve requests | `modulith dev myapp.main:app` | a server that does not return: run it in the background and stop it |

## Install and invoke

```bash
pip install 'modupy[fastapi,cli]'   # cli: the command; fastapi: FastAPI and uvicorn, which dev and run start
```

- `modulith ...` and `python -m modulith ...` are the same program. Use the second when the script is not on `PATH`, for example with a virtualenv that is not activated: `.venv/bin/python -m modulith verify`.
- `modulith --version` prints `modulith <version>`. `modulith --help` and `modulith <command> --help` print the options below.
- Where the output is not UTF-8 (`LC_ALL=C`, a Windows code page), the marks `✓ ⚠ ✗ →` print as `[ok] [!] [x] ->`.
- The distribution is `modupy`. `pip install modulith` installs an unrelated project.

## How the CLI finds the project and the package

1. **The project** is the directory of the nearest `pyproject.toml`, looking in the current directory and then each parent. The CLI reads `[tool.modulith]` from that file only, and puts that directory first on the import path, so a package that sits beside `pyproject.toml` imports without `PYTHONPATH` and without being installed. So does a package in `src/` there, except for `dev` and `run`, which start other processes: install the project for those (`pip install -e .`). Run commands from the project root or below it.
2. **The package** is `MODULITH_PACKAGE`, else `[tool.modulith] package`, else `[project] name` with `-` turned into `_`. For `[project] name` the search continues upward past a `pyproject.toml` that has none.
3. With none of the three, every command that needs the package exits 1. The first message means you are not in the project's folder, the second that its `pyproject.toml` has no name:

```text
error: no pyproject.toml in /work or above. Run this from your project folder, or start a project with `modulith init myapp`.
error: could not determine the application package. Set [tool.modulith].package or [project].name in pyproject.toml, or the MODULITH_PACKAGE environment variable.
```

`dev` and `run` are the exception: with no package configured they take it from `APP_MODULE` (`myapp.main:app` gives `myapp`).
Settings, their environment variables and their precedence are in [configuration.md](configuration.md).

## Which commands import your code

| Import your modules (run them where the app's dependencies are installed, on code you trust) | Do not |
|---|---|
| `info`, `verify`, `events`, `docs`, `doctor`, `extract`, `openapi`, `k8s-manifest`, every `outbox` and `broker` command, `dev`, `run` | `init`, `add module`, `skill install`, `audit` (parses files, never imports them), `migrate` (reads configuration only, and imports the package just when `outbox_url` is set nowhere else) |

<<<<<<< HEAD
- A module that fails to import stops every command in the left column with exit 1, the traceback from your first file on, and `<exception>: <message> (<file>:<line>)`. A module that calls `sys.exit()` when imported does too. Fix the import before anything else.
- With `strict_boundaries = true`, a boundary violation (warnings included) stops `info`, `openapi`, `k8s-manifest`, the `outbox` and `broker` commands, and `run` / `dev` under the process topology, with exit 1 and `error: boundary violations detected with strict_boundaries=True:`. `verify`, `docs`, `doctor` and `extract` still run and report the violations themselves. Single-process `dev` only warns.
||||||| 4145127
- A module that fails to import stops every command in the left column with exit 1 and the exception. Fix the import before anything else.
- With `strict_boundaries = true`, a boundary violation (warnings included) stops `info`, `openapi`, `k8s-manifest`, the `outbox` and `broker` commands, and `run` / `dev` under the process topology, with exit 1 and `error: boundary violations detected with strict_boundaries=True:`. `verify`, `docs`, `doctor` and `extract` still run and report the violations themselves. Single-process `dev` only warns.
=======
- A module that fails to import stops every command in the left column with exit 1 and the exception. Fix the import before anything else.
- With `strict_boundaries = true`, a boundary violation (warnings included) stops `info`, `openapi`, `k8s-manifest`, the `outbox` and `broker` commands, and `run` / `dev` under the process topology, with exit 1 and `error: boundary violations detected with strict_boundaries=True:`. `verify`, `events`, `docs`, `doctor` and `extract` still run. Single-process `dev` only warns.
>>>>>>> 26ac8f8

## Exit codes

| Code | Meaning | What to do |
|---|---|---|
| 0 | success; warnings may have been printed | read the output for `[WARNING]` and `⚠` lines |
| 1 | a violation, an invalid value for an option, a configuration error, or nothing to act on | read the message; it names the key, file or module |
| 2 | a usage error (missing argument, unknown option), or an internal error with a traceback | fix the command line; a traceback is a bug to report, not a boundary violation |

With `--json` (`verify`, `doctor`, `info`, `events`, `broker dead-letter` and `outbox status`, `log`, `failing` and `dead-letter`), stdout holds one JSON document, or nothing when the command could not run. Notes and warnings go to stderr, and the exit code is the same.

`modulith dev` and single-process `modulith run` replace themselves with uvicorn, so after a successful start their exit code is uvicorn's.

## Commands

### `modulith init`

```text
modulith init NAME [DIR] [--empty] [--no-skill] [--install] [--ci github]
```

Writes the starter project into `./NAME`, new or empty, or into `DIR` (`.` for the current directory): three modules (`orders`, `payments`, `inventory`), a `contracts` package with `OrderCreated` and `PaymentReceived`, a FastAPI app and five tests, with no database or broker to set up. It adds a `.gitignore`, unless one exists, and installs this skill as `skill install` does.

| Option | Effect |
|---|---|
| `--empty` | no sample modules: `main.py` with an app and no routers, an empty `contracts/events.py` and `tests/test_app.py`, one test |
| `--no-skill` | does not install this skill |
| `--install` | creates `.venv` and installs the dependencies: `uv sync` when `uv` is on `PATH`, else `python -m venv .venv` and pip; the `next:` steps then use `uv run`, or activate `.venv` |
| `--ci github` | adds `.github/workflows/ci.yml`, which runs `uv sync`, `uv run modulith verify`, `uv run pytest`, `uvx ruff check NAME tests` and `uvx ruff format --check NAME tests`. When the project is a directory of an existing repository, it writes `.github/workflows/NAME.yml` at the top of that repository instead, since GitHub runs workflows from nowhere else, and says so |

```text
$ modulith init myapp
created myapp (11 file(s)):
  .gitignore
  pyproject.toml
  myapp/__init__.py
  myapp/main.py
  myapp/contracts/__init__.py
  myapp/contracts/events.py
  myapp/orders/__init__.py
  myapp/orders/api.py
  myapp/payments/__init__.py
  myapp/inventory/__init__.py
  tests/test_quickstart_flow.py
installed the modupy skill in myapp/.claude/skills/modupy
installed the modupy skill in myapp/.agents/skills/modupy
next:
  cd myapp
  pip install 'modupy[fastapi,cli]' pytest httpx2
  pytest
<<<<<<< HEAD
  modulith dev myapp.main:app
    then open http://127.0.0.1:8000/docs
||||||| 4145127
  modulith dev myapp.main:app
=======
  modulith dev myapp.main:app  # then open http://127.0.0.1:8000/docs
>>>>>>> 26ac8f8
  modulith add module NAME  # a new module with its routes and a test
```

- Run through uv (`uvx --from 'modupy[cli]' modulith init myapp`, `uv run modulith init ...`), the `next:` list has `uv sync --extra test` in place of `pip install ...`, and `uv run` before the other commands.
- `NAME` is the import package: lowercase letters, digits and `_`, starting with a letter. Without `DIR` the project root is `./NAME` and the package is `./NAME/NAME`.
<<<<<<< HEAD
- `DIR` may exist, such as a fresh repository holding `.git` and a README; it becomes the project root. When it is the current directory, the `next:` list has no `cd` line. A `.gitignore` already there is kept, and `init` says so: have it ignore `.venv/` and `.modulith-schemas.json`. An earlier install of this skill is kept too (``kept the existing modupy skill in .claude/skills/modupy; `modulith skill install` updates it``).
- Exit 1, with nothing written: `./NAME` exists (`error: myapp already exists; init never overwrites it`); `DIR` holds a `pyproject.toml`, `NAME`, `tests` or, with `--ci github`, `.github/workflows/ci.yml`, or a file stands where one of the project's directories goes, such as `.github` (`error: <path> already exists; init never overwrites it`, naming the first of them, such as `error: tests already exists; ...`; for a `pyproject.toml` a second line says how to start the project elsewhere and how to use modupy in the one that is there); a `modupy` in a skills directory is not this skill; the name is not a lowercase package name (`My-App`); the name is `tests` (`error: 'tests' is the project's test directory; pick another package name`), one of the starter's dependencies (`modupy`), or already importable, such as `json` or an installed package (`error: 'json' is already an importable module, which the project would hide`).
- Exit 1 after writing the project: the `--install` command failed (`error: ...; the project is written, so install its dependencies yourself:`, then the `cd` and the commands still to run).
||||||| 4145127
- `DIR` may exist, such as a fresh repository holding `.git` and a README; it becomes the project root. When it is the current directory, the `next:` list has no `cd` line. A `.gitignore` already there is kept, and `init` says so: have it ignore `.venv/` and `.modulith-schemas.json`. An earlier install of this skill is kept too (``kept the existing modupy skill in .claude/skills/modupy; `modulith skill install` updates it``).
- Exit 1, with nothing written: `./NAME` exists (`error: myapp already exists; init never overwrites it`); `DIR` holds a `pyproject.toml`, `NAME`, `tests` or, with `--ci github`, `.github/workflows/ci.yml`, or a file stands where one of the project's directories goes, such as `.github` (`error: <path> already exists; init never overwrites it`, naming the first of them, such as `error: tests already exists; ...`); a `modupy` in a skills directory is not this skill; the name is not a lowercase package name (`My-App`); the name is `tests` (`error: 'tests' is the project's test directory; pick another package name`), one of the starter's dependencies (`modupy`), or already importable, such as `json` or an installed package (`error: 'json' is already an importable module, which the project would hide`).
- Exit 1 after writing the project: the `--install` command failed (`error: ...; the project is written, so install its dependencies yourself:`, then the `cd` and the commands still to run).
=======
- pytest and `httpx2` are in the `dev` group under `[dependency-groups]`: a plain `uv sync` installs them, and `uv sync --no-dev` leaves them out of a production image. Without `--install`, the install step under `next:` is `uv sync`, and the others start with `uv run`, when `modulith` runs where there is no pip, as under `uvx`.
- `DIR` may exist, such as a fresh repository holding `.git` and a README; it becomes the project root. When it is the current directory, the `next:` list has no `cd` line. A `.gitignore` already there is kept, and `init` says so: have it ignore `.venv/`. An earlier install of this skill is kept too (``kept the existing modupy skill in .claude/skills/modupy; `modulith skill install` updates it``).
- Exit 1, with nothing written: `./NAME` exists and is not empty (`error: myapp already exists; init never overwrites it.`, then the command that starts the project in it, or elsewhere when it holds code); `DIR` holds a `pyproject.toml`, `NAME`, `NAME.py`, `tests` or, with `--ci github`, the workflow, or a file stands where one of the project's directories goes, such as `.github` (`error: <path> already exists; init never overwrites it`, naming the first of them, such as `error: tests already exists; ...`); a `modupy` in a skills directory is not this skill; the name is not a lowercase package name (`error: 'my-app' is not a lowercase Python package name, such as 'my_app'`); the name is `tests` (`error: 'tests' is the project's test directory; pick another package name`), one of the starter's dependencies (`modupy`), or already importable, such as `json` or an installed package (`error: 'json' is already an importable module, which the project would hide`).
- A file that cannot be written, such as on a full disk: exit 1 with `error: cannot write <path>: <reason>; no part of the project was kept`.
- Exit 1 after writing the project: the `--install` command failed (`error: ...; the project is written, so install its dependencies yourself:`, then the `cd` and the commands still to run, also printed on Ctrl-C), or this skill could not be written (`error: ...; the project is written, without this skill`).
>>>>>>> 26ac8f8
- Run it when the user wants a new project. It never touches an existing one.

### `modulith add module`

```text
modulith add module NAME
```

<<<<<<< HEAD
Adds a module to the project of the nearest `pyproject.toml`: `NAME/__init__.py`, whose public function `status()` its router calls, and `NAME/api.py` with `router` and one route, `GET /NAME`, in the application package (`./PACKAGE` or `./src/PACKAGE`; `./acme/shop` for the package `acme.shop`), and `tests/test_NAME.py`, which requests that route. When the package's `main.py` builds `app = FastAPI(...)` at top level, it mounts the router there, at `/NAME`, with the import where ruff's isort puts it; a line past 88 characters is split, with a trailing comma.
||||||| 4145127
Adds a module to the project of the nearest `pyproject.toml`: `NAME/__init__.py`, whose public function `status()` its router calls, and `NAME/api.py` with `router` and one route, `GET /NAME`, in the application package (`./PACKAGE` or `./src/PACKAGE`), and `tests/test_NAME.py`, which requests that route. When the package's `main.py` builds `app = FastAPI(...)` at top level, it mounts the router there, at `/NAME`, with the import where ruff's isort puts it; a line past 88 characters is split, with a trailing comma.
=======
Adds a module to the project of the nearest `pyproject.toml`: `NAME/__init__.py`, whose public function `status()` its router calls, and `NAME/api.py` with `router` and one route, `GET /NAME`, in the application package (`./PACKAGE` or `./src/PACKAGE`), and `tests/test_NAME.py`, which requests that route. When the package's `main.py` builds `app = FastAPI(...)` at top level, it mounts the router there, at `/NAME`, with the import where ruff's isort puts it; a line past 88 characters is split, with a trailing comma. The routes `main.py` already serves stay: the router is imported as `NAME_router`, or as `NAME_module_router` when `main.py` uses that name.
>>>>>>> 26ac8f8

```text
$ modulith add module shipping
created module shipping:
  myapp/shipping/__init__.py
  myapp/shipping/api.py
  tests/test_shipping.py
mounted its router at /shipping in myapp/main.py
next:
  pytest
  modulith verify
```

- Replace `status()` and the route with the module's real code. Keep the router import as the last line of `__init__.py`: `api.py` imports from the package.
- With a `uv.lock` beside the `pyproject.toml`, the `next:` steps are `uv run pytest` and `uv run modulith verify`.
<<<<<<< HEAD
- When no `main.py` builds `app = FastAPI(...)` at top level (an app a factory builds included), or it is read-only, it still writes the module, exits 0, and prints on stderr the two lines to add where the app is built. `tests/test_NAME.py` then serves the router on an app of its own, so it passes before they are added.
- Exit 1, with nothing written: no `pyproject.toml` (``error: no pyproject.toml here or above; start a project with `modulith init` ``), no package found, a name that is not a lowercase module name, the contracts package's name (`error: 'contracts' is the contracts package; pick another module name`), `test` or `tests` (`error: 'tests' is a name modupy takes for test code, not a module; pick another`), or a module or test file that exists, or a file where its directory goes (`error: myapp/shipping already exists; add never overwrites it`).
||||||| 4145127
- When no `main.py` builds `app = FastAPI(...)` at top level (an app a factory builds included), or it is read-only, it still writes the module, exits 0, and prints on stderr the two lines to add where the app is built. `tests/test_NAME.py` then serves the router on an app of its own, so it passes before they are added.
- Exit 1, with nothing written: no `pyproject.toml` (``error: no pyproject.toml here or above; start a project with `modulith init` ``), no package found, a name that is not a lowercase module name, the contracts package's name (`error: 'contracts' is the contracts package; pick another module name`), or a module or test file that exists, or a file where its directory goes (`error: myapp/shipping already exists; add never overwrites it`).
=======
- It leaves `main.py` alone when that does not build `app = FastAPI(...)` at top level (an app a factory builds included), does not exist, is read-only or a symlink, or uses the path `/NAME` already, such as for routes you are about to move into the module. It then still writes the module, exits 0, and prints on stderr the reason and the two lines to add. `tests/test_NAME.py` then serves the router on an app of its own, so it passes before they are added.
<<<<<<< HEAD
- Exit 1, with nothing written: no `pyproject.toml` (``error: no pyproject.toml here or above; start a project with `modulith init` ``), no package found, a name that is not a lowercase module name, the contracts package's name (`error: 'contracts' is the contracts package; pick another module name`), `docs`, `redoc` or `health`, whose URLs FastAPI and the worker processes answer, a `main.py` that does not parse (`error: myapp/main.py does not parse (line 3: ...); fix it and run this again`), a file that cannot be written, or a module or test file that exists, or a file where its directory goes (`error: myapp/shipping already exists; add never overwrites it`).
>>>>>>> 26ac8f8
||||||| 26ac8f8
- Exit 1, with nothing written: no `pyproject.toml` (``error: no pyproject.toml here or above; start a project with `modulith init` ``), no package found, a name that is not a lowercase module name, the contracts package's name (`error: 'contracts' is the contracts package; pick another module name`), `docs`, `redoc` or `health`, whose URLs FastAPI and the worker processes answer, a `main.py` that does not parse (`error: myapp/main.py does not parse (line 3: ...); fix it and run this again`), a file that cannot be written, or a module or test file that exists, or a file where its directory goes (`error: myapp/shipping already exists; add never overwrites it`).
=======
- Exit 1, with nothing written: no `pyproject.toml` (``error: no pyproject.toml here or above; start a project with `modulith init` ``), no package found (`[tool.modulith] package` or `MODULITH_PACKAGE` names it), a name that is not a lowercase module name, the contracts package's name (`error: 'contracts' is the contracts package; pick another module name`), `docs`, `redoc` or `health`, whose URLs FastAPI and the worker processes answer, a `main.py` that does not parse (`error: myapp/main.py does not parse (line 3: ...); fix it and run this again`), a file that cannot be written, or a module or test file that exists, or a file where its directory goes (`error: myapp/shipping already exists; add never overwrites it`).
>>>>>>> 081e4a9
- For a module that only listens and serves no routes, create the package by hand ([recipes.md](recipes.md#6-add-a-module-that-only-listens)).

### `modulith skill install`

```text
modulith skill install [--user] [--dir PATH]...
```

Copies this skill to `<skills directory>/modupy`.

| Option | Default | Effect |
|---|---|---|
| (none) | | writes `.claude/skills/modupy` and `.agents/skills/modupy` beside the nearest `pyproject.toml`, else in the current directory |
| `--user` | off | writes the same two under the home directory, for every project |
| `--dir PATH` | none | writes `PATH/modupy` only; repeatable; not with `--user` |

It prints `installed <path>` or, when it replaced an earlier install, `updated <path>`, one line per directory. An update replaces the skill's own files, edits included, and keeps any other file in the directory, with a line `kept <file>, which is not part of the skill`. One that fails leaves the earlier install as it was.
Exit 1, with nothing written anywhere: a `modupy` path that is not this skill is in the way, or `--user` and `--dir` are both given.

### `modulith info`

```text
modulith info [--json]
```

Prints the package, each module with `[manifest]` or `[no manifest]`, the resolved `outbox`, `broker`, `topology`, `observability` and `production`, the loaded plugins and the registered broker schemes. `--json` prints `{"package", "modules": [{"name", "package", "manifest"}], "configuration": {...}, "plugins": [...], "brokers": [...]}`.

```text
$ modulith info
modulith
  package: myapp

  modules (4):
    - contracts  (myapp.contracts)  [no manifest]
    - inventory  (myapp.inventory)  [no manifest]
    - orders  (myapp.orders)  [no manifest]
    - payments  (myapp.payments)  [no manifest]

  configuration:
    outbox:        memory
    broker:        memory
    topology:      single
    observability: auto
    production:    False
```

A module you expected and do not see is not a package directly under the application package, its name starts with `_`, or it has no `__init__.py` (`modulith verify` names it as `missing-init`).

### `modulith verify`

```text
modulith verify [--mode strict|ratchet] [--baseline PATH] [--update-baseline] [--fail-on-warnings] [--json]
```

| Option | Default | Effect |
|---|---|---|
| `--mode` | `strict` | `strict` reports every violation; `ratchet` reports only those beyond the baseline file |
| `--baseline` | `.modulith-baseline.json`, here or beside `pyproject.toml` | the baseline file `ratchet` reads and `--update-baseline` writes |
| `--update-baseline` | off | records every current violation as accepted and exits 0, whatever was found |
| `--fail-on-warnings` | off | also exit 1 when only `[WARNING]` violations are reported |
| `--json` | off | prints `{"status": "ok\|warn\|error", "modules", "files", "not_checked": [...], "errors", "warnings", "baselined", "violations": [{"rule", "severity", "module", "message", "file", "line"}]}` with the same exit code |

```text
$ modulith verify

payments:
  [ERROR] no-internal-imports: payments imports _orders from orders, reaching into orders's private package. Cross-module access must go through orders's public API. orders exposes create_order, is_fulfilled, router. If that is not enough, add a public function to myapp/orders/__init__.py.  (myapp/payments/__init__.py:4)

1 error(s), 0 warning(s) (4 modules, 6 files)
```

- Exit 0: no `[ERROR]` was reported. Warnings print and pass unless `--fail-on-warnings`.
<<<<<<< HEAD
- Exit 1: an `[ERROR]`; an invalid `--mode`; a corrupt baseline; an unwritable `--baseline` path.
- A listener file that nothing imports is not a violation: `modulith doctor` reports it.
- `--mode ratchet` with no baseline file reports everything, like `strict`.
||||||| 4145127
- Exit 1: an `[ERROR]`; an invalid `--mode`; a corrupt baseline; an unwritable `--baseline` path.
- `--mode ratchet` with no baseline file reports everything, like `strict`.
=======
- Exit 1: an `[ERROR]`; a package without modules; an invalid `--mode`; a corrupt baseline; an unwritable `--baseline` path.
- The last line counts what was read. `not checked: myapp/orders/tests` after it names what was left out: test suites, symlinked directories and files that could not be read. Hidden directories, caches and virtualenvs are skipped without a word.
- Paths open from the directory you run it in.
- `--mode ratchet` with no baseline file reports everything, like `strict`, and says `note: baseline ... not found: nothing is grandfathered`.
- `--baseline` without `--mode ratchet` or `--update-baseline` has no effect and draws a warning.
- On stderr: `note: ... only a run can tell what ... imports` for a computed import, and `warning: this checks the installed copy in ...` when the application is installed and differs from the source in the project: `pip install -e .`.
>>>>>>> 26ac8f8
- Each rule and its fix: [modules-and-contracts.md](modules-and-contracts.md). Baselines and ratchet mode: [adopting-existing-code.md](adopting-existing-code.md).

### `modulith events`

```text
modulith events [NAME] [--json] [--update-schemas]
```

Shows, for every event, each place that builds it (`from`) and each listener that receives it (`to`), with module, function and `file:line`. It reads the source and the listeners registered at startup, so it needs no manifest, database or broker.

| Option | Default | Effect |
|---|---|---|
| `NAME` | all events | only this event, or only the events this module publishes or receives |
| `--json` | off | one JSON object on stdout: `events` (each with `name`, `type`, `location`, `externalized`, `publishers`, `listeners`) and `not_connected` (each with `problem`, `event`, `message`, `location`, `fix`) |
| `--update-schemas` | off | records every event's fields in `.modulith-event-schemas.json`, here or beside `pyproject.toml`; commit it. Not with `NAME` or `--json` |

```text
$ modulith events
OrderCreated  myapp/contracts/events.py:8
  from  orders     create_order  myapp/orders/__init__.py:12
  to    inventory  reserve       myapp/inventory/__init__.py:12
  to    payments   charge        myapp/payments/__init__.py:7

PaymentReceived  myapp/contracts/events.py:14
  from  payments   charge        myapp/payments/__init__.py:8
  to    orders     on_payment    myapp/orders/__init__.py:21
✗ to    shipping   ship          myapp/shipping/handlers.py:7  never runs: nothing imports this file

2 events. Not connected (1):
  shipping.ship never runs: nothing imports myapp/shipping/handlers.py
    fix: add `from myapp.shipping import handlers as handlers  # noqa: E402` at the end of myapp/shipping/__init__.py
```

- Exit 0 also when something is not connected: `modulith verify` is the check for CI, and it fails for a listener that never runs. Exit 1: `NAME` is no event and no module, no module was found, or the record of `--update-schemas` cannot be read or written.
- `Not connected` also lists an event that is published but nobody listens to, one that has a listener but no publisher, and one that is neither. Nothing fails for these: an event may be there for later. An `@externalized` event is never listed, since its other end can be another application.
- A listener that runs only once something imports its file, such as a worker script, shows `runs once scripts/worker.py:3 imports it`, or `runs only if the computed import at scripts/worker.py:3 loads it` when only a run can tell.
- A publisher is a place that builds the event, `OrderCreated(...)`, also when another function publishes it. One built through a variable that holds the class, or with `dataclasses.replace`, can be missed.
- Test suites inside modules neither publish nor listen here.
- With a `.modulith-event-schemas.json`, `verify` and `doctor` report changes to event classes as `event-schema` ([modules-and-contracts.md](modules-and-contracts.md)). Running `--update-schemas` again accepts what changed and prints `accepted: ...` for each breaking change. All three import the files that define an event and that startup does not; `... cannot be imported (<reason>), so OrderCreated ...` names one that fails, whose events keep their recorded fields.

### `modulith doctor`

```text
modulith doctor [--baseline PATH] [--json]
```

`--baseline` (default `.modulith-baseline.json`, here or beside `pyproject.toml`) is the file boundary health compares against.
`--json` prints `{"status": "ok|warn|error", "application": {...}, "checks": [{"name", "status", "summary", "details", "fix", "applies"}]}` on stdout, with the same exit code.
Says whether `modulith run` can start with this configuration, whether the broker and the outbox database answer (it waits 5 seconds for each), and how healthy the boundaries and events are.

```text
$ modulith doctor
modulith doctor — myapp (topology single, broker memory, outbox memory)

✓ configuration — read from /srv/myapp/pyproject.toml
✓ modules — 4 found: contracts, inventory, orders, payments
✓ outbox health — the outbox is off: events are delivered in memory, not saved
✓ boundary health — 0 violation(s)
✓ listener registration — 3 listener(s) registered
✓ process-split readiness — 100% of cross-module interactions via events — microservice-ready
✓ schema drift — not tracked; `modulith events --update-schemas` starts a record of the event schemas
- not checked, does not apply here: workers, broker connection, shm notifier, actuator token, single-host broker, redis retention

overall: ok
```

Problems come first, errors before warnings, and `→` says what to type or change:

```text
✗ broker connection — cannot use the redis-streams broker at redis://***@127.0.0.1:6379/0: ConnectionError: Error 111 connecting to 127.0.0.1:6379. Connect call failed ('127.0.0.1', 6379).
    → start it, or correct the URL: [tool.modulith.broker_options] url, or REDIS_URL or MODULITH_BROKER_URL
⚠ configuration — 1 setting modupy does not read
    MODULITH_TOPOLGY is ignored: modupy reads no such variable. Did you mean 'MODULITH_TOPOLOGY'?
```

- Exit 1 only when a check reports an error (`overall: error`). `overall: warn` exits 0.
<<<<<<< HEAD
- `listener registration` also warns of each file with a `@listener` that nothing imports, with the import to add.
- It writes `.modulith-schemas.json` in the current directory: the first run records each event's fields, and a later run reports a changed or removed event once, as a warning, then records the new shape.
||||||| 4145127
- It writes `.modulith-schemas.json` in the current directory: the first run records each event's fields, and a later run reports a changed or removed event once, as a warning, then records the new shape.
=======
- It records nothing, so it can run in a read-only container and reports the same thing twice in a row.
>>>>>>> 26ac8f8
- What each check means: [deployment.md](deployment.md).

### `modulith dev`

```text
modulith dev APP_MODULE [--topology single|processes] [--isolate MODULE] [--reload/--no-reload]
                        [--host HOST] [--port PORT] [--log-level LEVEL] [--worker-port-base PORT]
                        [--events/--no-events]
```

| Option | Default | Effect |
|---|---|---|
| `APP_MODULE` | required | the ASGI app as `package.module:attribute`, for example `myapp.main:app` |
| `--topology` | `[tool.modulith] topology`, else `single` | `processes` starts one worker per module behind a proxy |
<<<<<<< HEAD
| `--isolate` | none | process topology with only this module started; the other modules' routes answer 404 |
| `--reload/--no-reload` | `--reload` | uvicorn's reload; single process only, and `--topology processes` says so |
||||||| 4145127
| `--isolate` | none | process topology with only this module started; the other modules' routes answer 404 |
| `--reload/--no-reload` | `--reload` | uvicorn's reload; single process only |
=======
| `--isolate` | none | process topology with only this module started; the other modules' routes answer 404. Exit 1 with an explicit `--topology single` |
| `--reload/--no-reload` | `--reload` | restart when a Python file of the project changes; under the process topology every worker restarts |
>>>>>>> 26ac8f8
| `--host` | `127.0.0.1` | bind address |
| `--port` | `8000` | public port |
<<<<<<< HEAD
| `--log-level` | `info` | `debug`, `info`, `warning`, `error` or `critical`, for this process and every worker, your modules' own loggers included |
| `--worker-port-base` | `[tool.modulith] worker_port_base`, else `9001` | first worker port under the process topology |
||||||| 4145127
| `--log-level` | `info` | `debug`, `info`, `warning`, `error` or `critical`, for this process and every worker |
| `--worker-port-base` | `[tool.modulith] worker_port_base`, else `9001` | first worker port under the process topology |
=======
| `--log-level` | `info` | `debug`, `info`, `warning`, `error` or `critical`, for this process and every worker |
| `--worker-port-base` | `[tool.modulith] worker_port_base`, else `9001` | first worker port under the process topology; a single process ignores it with a warning |
| `--events/--no-events` | `--events` | one line per published event, at `--log-level` info or debug |
>>>>>>> 26ac8f8

<<<<<<< HEAD
Single process: prints `modulith: discovered modules: ...`, prints any boundary violations, and each file with a `@listener` that nothing imports, as warnings that never stop the server, prints `modulith dev → myapp.main:app on http://127.0.0.1:8000 (reload=on)`, then becomes uvicorn.
Works from the folder of `pyproject.toml` and from any folder below it.
Exit 1 before starting: an invalid `--topology` or `--log-level`, an `APP_MODULE` without its `:app` (`error: invalid app module 'myapp': expected 'package.module:app', such as 'myapp.main:app'`; the process topology needs only the package), a port in use, a configuration error, or uvicorn not installed.
||||||| 4145127
Single process: prints `modulith: discovered modules: ...`, prints any boundary violations as warnings that never stop the server, prints `modulith dev → myapp.main:app on http://127.0.0.1:8000 (reload=on)`, then becomes uvicorn.
Exit 1 before starting: an invalid `--topology` or `--log-level`, an empty `APP_MODULE`, a configuration error, or uvicorn not installed.
=======
Send a request and read the `event:` lines to see which listeners ran. An event's line comes when its last listener is done; the events published meanwhile are indented below it:

```text
event:    OrderCreated from orders → payments.charge 14 ms, inventory.reserve FAILED after 2 ms: KeyError at myapp/inventory/__init__.py:18
event:      PaymentReceived from payments → nobody listens
```

`nobody listens`: no imported file has a listener for it. `saved in the outbox for payments.charge`: the delivery follows the commit and prints `OrderCreated from the outbox → ...`. `sent to the shm broker`: the line continues in the output of the worker that receives it, `[payments] event: OrderCreated from the broker → ...`. A delivery that fails prints a log line with the attempt and the next try instead, `listener ... failed for OrderCreated (attempt 1 of 5, next try in 50 ms): ...`. The lines never hold the content of an event or the text of an exception.

`dev` and `run` work from any directory inside the project: the nearest `pyproject.toml` going up names the root the app is imported from. From the directory above it they exit 1 with `... is a project directory, not the package ...`; `cd` into the project.
Single process: prints the startup banner (`discovered 4 module(s): ...`, `package=myapp, outbox=memory, broker=memory, topology=single`), prints any boundary violations as warnings that never stop the server, prints `modulith dev → myapp.main:app on http://127.0.0.1:8000 (reload=on)`, then becomes uvicorn. Ctrl-C and a reload end requests that are still open, such as an event stream, after 3 seconds. Restart it after adding a module: a new directory does not trigger the reload, and modules are looked for once, at the first event.
Process topology: a changed `.py` file prints `myapp/orders/api.py changed; restarting the workers`. Code that does not import prints its error and `not started; waiting for the next change`: fix the file and it starts again. Files other than `.py`, such as `pyproject.toml`, need a restart of the command.
Exit 1 before starting: an invalid `--topology` or `--log-level`, an empty `APP_MODULE`, a configuration error, or uvicorn not installed.
>>>>>>> 26ac8f8

### `modulith run`

```text
modulith run APP_MODULE [--topology single|processes] [--workers JSON] [--host HOST] [--port PORT]
                        [--log-level LEVEL] [--worker-port-base PORT]
```

Same options as `dev`, without `--isolate` and `--reload`, and with two differences:

| Option | Default | Effect |
|---|---|---|
| `--host` | `0.0.0.0` | bind address |
| `--workers` | none | a JSON object such as `'{"orders": 4}'`; process topology only, a single process ignores it with a warning. It replaces the whole `[tool.modulith.workers]` table. Each key is a discovered module or `default`, each value a positive integer |

`run` prints no boundary warnings. Single process prints `modulith run → myapp.main:app on http://0.0.0.0:8000` and becomes uvicorn; Ctrl-C and SIGTERM give open requests 30 seconds to finish (`UVICORN_TIMEOUT_GRACEFUL_SHUTDOWN` sets another number). From Python 3.12 on a second Ctrl-C does not shorten that; `Ctrl-\` does, on Linux and macOS, without running the shutdown half of the lifespan. Behind a load balancer that keeps idle connections longer than 75 seconds, set `UVICORN_TIMEOUT_KEEP_ALIVE` above its number, or some requests get a 502.
Under the process topology, `run` and `dev` print the layout, then one line once every worker answers, and serve until SIGINT (Ctrl-C) or SIGTERM, after which they finish the requests in flight and exit 0. A second Ctrl-C ends everything at once:

```text
$ modulith run myapp.main:app --topology processes --host 127.0.0.1
modulith → process topology: 3 worker(s) [inventory:9001, orders:9002, payments:9003], reverse proxy on http://127.0.0.1:8000
INFO:  ready on http://127.0.0.1:8000 after 2.4s: every worker answers
```

<<<<<<< HEAD
<<<<<<< HEAD
- Right after that line the proxy can still refuse connections for a few seconds, then answers 502 until the workers are up. `INFO:  ready, every worker is up: http://127.0.0.1:8000` says when that is; a script waits for `GET /_modulith/health` to answer 200. With the default `actuator_mode` it is served without a token only on a loopback `--host`, which is why the example passes one.
||||||| 4145127
- Right after that line the proxy can still refuse connections for a few seconds, then answers 502 until the workers are up. Wait for `GET /_modulith/health` to answer 200. With the default `actuator_mode` it is served without a token only on a loopback `--host`, which is why the example passes one.
=======
- Right after that line the proxy can still refuse connections for a few seconds, then answers 502 until the workers are up. Wait for `GET /_modulith/health` to answer 200. With the default `actuator_mode` it is served without a token only on a loopback `--host`, which is why the example passes one.
||||||| 26ac8f8
- Right after that line the proxy can still refuse connections for a few seconds, then answers 502 until the workers are up. Wait for `GET /_modulith/health` to answer 200. With the default `actuator_mode` it is served without a token only on a loopback `--host`, which is why the example passes one.
=======
- Between the two lines the proxy can refuse connections for a moment, then holds a request until its worker answers, up to 10 seconds, and after that answers `503 {"detail":"module 'orders' is still starting; try again in a moment"}` with `Retry-After`. A script waits for the `ready on` line or for `GET /_modulith/health` to answer 200. With the default `actuator_mode` that is served without a token only on a loopback `--host`, which is why the example passes one.
- Each request prints one line that ends with the worker that answered: `"GET /orders/ord-1 HTTP/1.1" 200 OK (orders)`. `--log-level debug` adds the pid and port of every worker, uvicorn's start and stop lines, and each worker's own access line.
>>>>>>> 081e4a9
- `WARNING:  check of myapp.mian:app skipped (there is no module 'myapp.mian': check the name for a typo)`: the workers start without the app, so a typo does not stop them, but nothing was checked.
<<<<<<< HEAD
>>>>>>> 26ac8f8
- Exit 1 before starting: invalid `--workers` JSON, a `--workers` key that is not a module (`error: workers names 'nope', which is not a module of package 'myapp'; discovered modules: inventory, orders, payments`), or anything `dev` rejects.
- A port that is taken stops `run` and `dev` before they start anything: `error: port 8000 is already in use; choose another --port`, and under the process topology `error: worker port 9001 (inventory) is already in use, ...`, which `--worker-port-base` solves.
||||||| 26ac8f8
- Exit 1 before starting: invalid `--workers` JSON, a `--workers` key that is not a module (`error: workers names 'nope', which is not a module of package 'myapp'; discovered modules: inventory, orders, payments`), or anything `dev` rejects.
=======
- Exit 1 before starting: invalid `--workers` JSON, a `--workers` key that is not a module (`error: workers names 'nope', which is not a module of package 'myapp'; discovered modules: inventory, orders, payments`), a configuration that would stop every worker (an outbox without `outbox_url`, a broker nothing installed delivers), `fastapi`, `uvicorn` or `httpx` not installed (`pip install 'modupy[fastapi]'`), or anything `dev` rejects. `modulith doctor` reports the same without starting.
>>>>>>> 081e4a9
- Workers, the proxy and brokers: [processes-and-brokers.md](processes-and-brokers.md). Production: [deployment.md](deployment.md).

### `modulith docs`

```text
modulith docs [--output-dir PATH | --output PATH]
```

Writes Mermaid diagrams and one page per module to `--output-dir` (default `docs/modulith`): `architecture.mmd`, `events.mmd` and `modules/<module>.md`. The arrows are the events and imports in the code, manifests or not. Exit 1 when the directory cannot be written.

The page of a module that is gone is removed: `removed modules/shipping.md: its module is gone`. A page that someone edited or copied to another name, or that `modulith docs` did not write, stays and is named on stderr.

### `modulith audit`

```text
modulith audit [PATH] [--output PATH] [--force]
```

Reads an existing codebase without importing it and writes a report: proposed modules, the cross-module imports and how many of them `verify` flags, shared tables, and a readiness score from 0 to 100.

| Option | Default | Effect |
|---|---|---|
<<<<<<< HEAD
| `PATH` | the package `[tool.modulith] package` names, else the application package under the current directory | the directory whose subdirectories are the module candidates |
| `--output` | `MIGRATION.md` | the report file |
||||||| 4145127
| `PATH` | the application package under the current directory | the directory whose subdirectories are the module candidates |
| `--output` | `MIGRATION.md` | the report file |
=======
| `PATH` | `[tool.modulith] package`, else the application package under the current directory | the directory whose subdirectories are the module candidates |
| `--output` | `MIGRATION.md` | the report file; `-` prints the report, with the summary on stderr |
>>>>>>> 26ac8f8
| `--force` | off | replace an existing report |

Exit 1: the report exists and `--force` is absent, `PATH` is missing or not a directory, or it holds no Python package. See [adopting-existing-code.md](adopting-existing-code.md).

### `modulith migrate`

```text
modulith migrate [REVISION] [--url URL] [--schema SCHEMA]
```

| Option | Default | Effect |
|---|---|---|
<<<<<<< HEAD
| `REVISION` | `head` | the migration revision to reach; it only upgrades, so on a database past it, it prints the revision the database is at and changes nothing |
| `--url` | `[tool.modulith] outbox_url`, or `MODULITH_OUTBOX_URL` | the SQLAlchemy URL to migrate |
||||||| 4145127
| `REVISION` | `head` | the migration revision to reach |
| `--url` | `[tool.modulith] outbox_url`, or `MODULITH_OUTBOX_URL` | the SQLAlchemy URL to migrate |
=======
| `REVISION` | `head` | the migration revision to reach; the start of its id is enough (`0005`) |
| `--url` | `MODULITH_OUTBOX_URL`, else `[tool.modulith] outbox_url`, else the one `configure()` sets in the package's `__init__.py` | the SQLAlchemy URL to migrate |
>>>>>>> 26ac8f8
| `--schema` | none | target schema, PostgreSQL only |

Creates the outbox tables and the `broker_` tables of the database broker. It creates none of your own tables.
It needs Alembic and SQLAlchemy (`modupy[postgres]` or `modupy[database]`), swaps the URL's async driver for the sync one itself, and is safe to run again.

```text
$ modulith migrate
migrated sqlite:///myapp.db to head
```

<<<<<<< HEAD
Exit 1: no URL (`error: no database URL to migrate. ...`), the driver is missing (the error names the extra to install), or the migration failed (`error: migration failed: ...`).
||||||| 4145127
Exit 1: no URL (`error: no database URL to migrate. ...`), the drivers are missing, or the migration failed (`error: migration failed: ...`).
=======
Exit 1, each with one `error:` line that never shows the password:

- no URL: `error: no database URL to migrate. ...`;
- a URL that cannot be read or whose driver is not installed: the line starts with where it came from, `--url`, `MODULITH_OUTBOX_URL` or `[tool.modulith].outbox_url`;
- the database refused: `error: migration failed on <url>: ...`;
- `REVISION` is older than the database: `error: ... is at <revision>, which is newer than 0005: ...`. Nothing was changed. The command only upgrades.

A `warning:` about the app's own Alembic means its `--autogenerate` or one of its revisions drops modupy's tables, and every undelivered event with them. Apply the fix the warning names before running `alembic upgrade`; see [outbox.md](outbox.md).
>>>>>>> 26ac8f8

### `modulith outbox`

Every subcommand needs a durable outbox bound in the command's own process, which `outbox_url` does. With the default `memory` outbox each exits 1 with `no outbox store: the outbox is off, ...` and the two settings that turn it on; that is not a fault in the app.

| Command | Does | Exit 1 when |
|---|---|---|
<<<<<<< HEAD
| `modulith outbox status` | prints `incomplete:`, `completed:`, `dead-lettered:` and `no listener:` counts | |
||||||| 4145127
| `modulith outbox status` | prints `incomplete:`, `completed:` and `dead-lettered:` counts | |
=======
| `modulith outbox status` | prints `incomplete:`, `completed:` and `dead-lettered:` counts | |
| `modulith outbox log [TEXT] [--since 24h] [--limit 100] [--payload]` | shows what happened to recent events, one line per event and listener; `TEXT` is an order id, an event, a listener or a publication id. `--payload` adds the stored event | the duration is malformed |
>>>>>>> 26ac8f8
| `modulith outbox failing` | lists events that failed and will be retried, with attempts, last error and next retry time | the store cannot list them |
| `modulith outbox dead-letter [--list]` | lists the events whose listeners gave up | |
<<<<<<< HEAD
| `modulith outbox dead-letter --retry-all` | runs those listeners again, inside this command, and counts what was delivered and what failed again | a listener failed again (listed with its error), or `--list` is also given |
| `modulith outbox retry PUBLICATION_ID` | delivers one publication now, skipping its backoff | the listener fails again (its error is printed), the id is not a UUID, is unknown or complete, or another process holds it |
| `modulith outbox purge [--older-than 30d]` | deletes completed publications older than a count and a unit: `7d`, `24h`, `30m`, `90s` | the duration is malformed |
||||||| 4145127
| `modulith outbox dead-letter --retry-all` | runs those listeners again, inside this command | `--list` is also given |
| `modulith outbox retry PUBLICATION_ID` | delivers one publication now, skipping its backoff | the id is not a UUID, is unknown or complete, or another process holds it |
| `modulith outbox purge [--older-than 30d]` | deletes completed publications older than a count and a unit: `7d`, `24h`, `30m`, `90s` | the duration is malformed |
=======
| `modulith outbox dead-letter --retry-all` | runs those listeners again, inside this command, and prints how each went | a listener failed again; `--list` is also given |
| `modulith outbox retry PUBLICATION_ID` | delivers one publication now, skipping its backoff | the listener failed again; the id is not a UUID, is unknown or complete, or another process holds it |
| `modulith outbox purge [--older-than 30d] [--dry-run]` | deletes completed publications older than a count and a unit: `7d`, `24h`, `30m`, `90s`; `--dry-run` only counts them | the duration is malformed |
>>>>>>> 26ac8f8

- `dead-letter` takes `--event OrderCreated` and `--listener payments` (a listener, or every listener of a module), with and without `--retry-all`.
- `status`, `log`, `failing` and `dead-letter` take `--json`. `status` prints `{"incomplete": 1, "completed": 3, "dead_lettered": 0}`, the others `{"publications": [{"id": ..., "event_type": ..., "listener": ..., "state": ..., "attempt_count": ..., "last_error": ..., ...}]}`.
- Every one of them exits 1 with one `error:` line when the database cannot be used, with `modulith migrate` in it when the tables are missing.
- `--retry-all` and `retry` run your listeners in the command's process, so run them where the app's settings and credentials are. Details: [outbox.md](outbox.md).

### `modulith broker`

Both subcommands act on the configured broker as the process topology uses it.

```text
modulith broker dead-letter [--list] [--retry-all] [--json]
modulith broker drop-group GROUP [--target TARGET]... [--force] [--yes]
```

<<<<<<< HEAD
- `dead-letter` lists the deliveries the broker gave up on, or resubmits them with `--retry-all`, on the `shm`, `database` and `redis-streams` brokers. On `redis-streams`, `--retry-all` skips a target whose stream has several consumer groups and exits 1 naming it; it also exits 1 when it kept some dead letters back so the stream is not trimmed: run it again once the consumers catch up.
||||||| 4145127
- `dead-letter` lists the deliveries the broker gave up on, or resubmits them with `--retry-all`, on the `shm`, `database` and `redis-streams` brokers. On `redis-streams`, `--retry-all` skips a target whose stream has several consumer groups and exits 1 naming it.
=======
- `dead-letter` lists the deliveries the broker gave up on, or resubmits them with `--retry-all`, on the `shm`, `database` and `redis-streams` brokers. On `redis-streams`, `--retry-all` skips a target whose stream has several consumer groups and exits 1 naming it. `--json` prints `{"dead_letters": [{"id", "event_type", "target", "consumer_group", "attempts", "last_error", "created_at"}]}`, or `{"resubmitted": N}` with `--retry-all`.
>>>>>>> 26ac8f8
- `drop-group` deletes a retired module's consumer group (`modulith-<module>`) with its subscriptions and undelivered messages, on `shm` and `database` only. It asks for confirmation unless `--yes` (`-y`), refuses a group a current module or a recent consumer uses unless `--force`, and with `--target` (repeatable) removes only those targets. It is destructive: run it only when the user asked for it.
- Exit 1: the broker's local store does not exist, the broker cannot be reached, the broker does not support the command, the drop was refused or declined, or nothing was removed.

Details: [processes-and-brokers.md](processes-and-brokers.md).

### `modulith extract`

```text
modulith extract MODULE [--output PATH] [--force]
```

Writes a standalone service built from one module into `--output` (default `<module>-service`): the module, the contracts package, a `pyproject.toml`, a `Dockerfile`, a `.env.example` and a `README.md`.
Exit 1 on an unknown module (`error: unknown module 'nope'. Available modules: ...`), and on boundary violations, shared tables or imports of other modules unless `--force`.
Exit 1 whatever `--force` says when the extracted module does not import on its own, or when `--output` exists and is not empty. Warns on stderr about what `main.py` sets up for the module that the service does not run. See [deployment.md](deployment.md).

### `modulith k8s-manifest`

```text
modulith k8s-manifest [--output PATH] [--image IMAGE] [--namespace NAME] [--port PORT] [--host HOST] [--force]
```

| Option | Default | Effect |
|---|---|---|
| `--output` | `modulith-k8s.yaml` | output file, or `-` for stdout |
| `--image` | `<package>:latest` | container image |
| `--namespace` | none | namespace for every object |
| `--port` | `8000` | container port every worker listens on |
<<<<<<< HEAD
| `--host` | none | Ingress host |
| `--force` | off | replace an existing output file |
||||||| 4145127
| `--host` | none | Ingress host |
=======
| `--host` | none | Ingress host: a DNS name such as `shop.example.com`, without a scheme, port or path |
>>>>>>> 26ac8f8

<<<<<<< HEAD
One Deployment and Service per module, plus one Ingress. Exit 1 with the `shm` broker, which cannot cross pods: configure `database` or `redis-streams` first. Exit 1 too when the output file exists and `--force` is absent. It needs no broker URL: the pods read it from a Secret. See [deployment.md](deployment.md).
||||||| 4145127
One Deployment and Service per module, plus one Ingress. Exit 1 with the `shm` broker, which cannot cross pods: configure `database` or `redis-streams` first. See [deployment.md](deployment.md).
=======
Warns on stderr about what `main.py` sets up that no pod runs, such as a login check.

One Deployment and Service per module, plus one Ingress. A `note:` on stderr names the settings that have no environment variable, which the image's `pyproject.toml` must hold. Exit 1 with the `shm` broker, which cannot cross pods: configure `database` or `redis-streams` first. See [deployment.md](deployment.md).
>>>>>>> 26ac8f8

### `modulith openapi`

```text
modulith openapi [--output PATH] [--title TITLE] [--api-version VERSION] [--force]
```

| Option | Default |
|---|---|
<<<<<<< HEAD
| `--output` | `openapi.json` (`-` for stdout) |
||||||| 4145127
| `--output` | `openapi.json` |
=======
| `--output` | `openapi.json`; `-` writes the document to stdout and the other lines to stderr |
>>>>>>> 26ac8f8
| `--title` | the package name |
| `--api-version` | `[project] version`, else `0.0.0` |
| `--force` | off: an existing file is replaced only when it holds an OpenAPI document |

Merges every module's routes into one OpenAPI file. It needs FastAPI, and exits 1 when no module exposes a `router`, or when the output file exists, holds anything but an OpenAPI document and `--force` is absent. It never prints your app's own import-time output to stdout, so `--output -` can be piped.

```text
$ modulith openapi
wrote OpenAPI for 2 module(s) to openapi.json
skipped (no router): payments
```

## Mistakes that look right

| Looks right | What actually happens | Do this |
|---|---|---|
| Running `modulith info` in the directory where you ran `modulith init myapp` | exit 1, `no pyproject.toml in ... or above`: the project is `./myapp` | `cd myapp` first; the package is `myapp/myapp` |
| Running commands from a subdirectory that has its own `pyproject.toml` | that nearer file is the project, and its `[tool.modulith]` (or the lack of one) wins | run from the project whose `pyproject.toml` holds `[tool.modulith]` |
| Reading `modulith dev`'s clean start as "the boundaries are fine" | `dev` prints violations as warnings and starts anyway | `modulith verify` is the check; require exit 0 |
| `modulith verify --update-baseline` to get back to exit 0 | it accepts every violation present, including the one you just wrote | fix the import; touch the baseline only when the user is adopting modupy on existing code |
| Treating exit 2 as "violations found" | exit 2 is a wrong command line or a crash | re-read the usage; violations are exit 1 |
| Starting `modulith dev` or `modulith run` and waiting for it to finish | it serves until it is stopped | start it in the background, wait for the port, send requests, then stop it |
| Sending requests the moment the process topology prints its line | the connection is refused for a moment, and a worker that needs over 10 seconds answers 503 | wait for `ready on`, or poll `/_modulith/health` until it answers 200 |
| `modulith run main:app` or `modulith run myapp/main.py` | uvicorn cannot import the app | `package.module:attribute`: `myapp.main:app` |
| `--workers '{"orders": 4}'` to raise one module | every other entry of `[tool.modulith.workers]` is dropped for that run | pass the whole map, or edit the table |
| `modulith outbox status` exits 1 on a fresh project, so "the outbox is broken" | the default outbox is `memory` and stores nothing | nothing to fix; turn the outbox on only when asked ([outbox.md](outbox.md)) |
| `modulith migrate` to create the app's tables | it creates only the outbox and broker tables | create your tables with your own migrations |
| `modulith broker drop-group GROUP --yes --force` to silence a startup warning | the group's undelivered messages are deleted | ask the user; a module that is only switched off still needs its backlog |
| `modulith info` passes, so `modulith run myapp.main:app --topology processes` will start | `info` does not check `own_process` and `workers` names against the modules | the names are checked when the workers are derived; read the first error line of `run` |
