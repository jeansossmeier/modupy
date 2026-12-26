"""The starter project `modulith init` writes, and the module `modulith add module` adds.

The starter is the quickstart example (``examples/quickstart``) under the
package name the user picks. ``tests/test_init.py`` holds it to that example
file for file, so the project the README walks through, the one CI runs and
the one ``init`` hands out cannot drift apart. ``init --empty`` writes only
its configuration, an app with no modules and one test.
"""

from __future__ import annotations

import ast
import importlib.util
import io
import itertools
import json
import keyword
import os
import re
import shutil
import tempfile
import tokenize
import tomllib
from collections.abc import Callable, Iterator
from contextlib import contextmanager, suppress
from pathlib import Path
from string import Template
from typing import NamedTuple

from .discovery import _project_package_dir

# The package name the files below are written under, replaced by the user's.
_PACKAGE = "myapp"

_FILES: dict[str, str] = {
    "pyproject.toml": """\
[project]
name = "myapp"
version = "0.1.0"
requires-python = ">=3.11"
dependencies = ["modupy[fastapi,cli]"]

[dependency-groups]
dev = ["pytest", "httpx2"]

[tool.modulith]
package = "myapp"

[tool.pytest.ini_options]
testpaths = ["tests"]
pythonpath = ["."]

[tool.ruff]
line-length = 100
target-version = "py311"

[tool.ruff.lint]
select = ["E", "W", "F", "I", "B", "UP", "RUF"]

[tool.ruff.lint.isort]
known-first-party = ["myapp"]
known-third-party = ["modulith"]
""",
    "myapp/__init__.py": "",
    "myapp/main.py": """\
import logging

from fastapi import FastAPI

from myapp.inventory import router as inventory_router
from myapp.orders import router as orders_router

logging.basicConfig(level=logging.INFO)  # so the banner below is visible

app = FastAPI()
app.include_router(orders_router, prefix="/orders")
app.include_router(inventory_router, prefix="/inventory")

# That's it. Modules auto-discovered. Listeners auto-registered.
""",
    "myapp/contracts/__init__.py": "",
    "myapp/contracts/events.py": """\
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
""",
    "myapp/orders/__init__.py": '''\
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
''',
    "myapp/orders/api.py": """\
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
""",
    "myapp/payments/__init__.py": """\
from modulith import listener, publish

from myapp.contracts.events import OrderCreated, PaymentReceived


@listener
async def charge(event: OrderCreated) -> None:
    await publish(PaymentReceived(order_id=event.order_id))  # your real charge goes here
""",
    "myapp/inventory/__init__.py": """\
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
""",
    "tests/test_quickstart_flow.py": """\
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from modulith.testing import ModulithTestApp, Scenario


def test_creating_an_order_fans_out_to_payments(
    scenario: Scenario, modulith_app: ModulithTestApp
) -> None:
    # Import app code inside the test: each test gets a fresh copy of your modules.
    from myapp.contracts.events import OrderCreated, PaymentReceived
    from myapp.orders import create_order

    payment = scenario.call(create_order, "alice").expect_event(PaymentReceived).within(seconds=2)

    assert payment.order_id == "ord-1"
    assert OrderCreated(order_id="ord-1") in modulith_app.published_events


def test_payment_marks_the_order_fulfilled(scenario: Scenario) -> None:
    from myapp.contracts.events import PaymentReceived
    from myapp.orders import create_order, is_fulfilled

    assert not is_fulfilled("ord-1")

    scenario.call(create_order, "alice").expect_event(PaymentReceived).within(seconds=2)

    assert is_fulfilled("ord-1")


def test_http_flow_reaches_orders_and_inventory(modulith_app: ModulithTestApp) -> None:
    from myapp.main import app

    client = TestClient(app)

    created = client.post("/orders", json={"customer_id": "alice"})
    fulfilment = client.get("/orders/ord-1/fulfilment")
    reservation = client.get("/inventory/ord-1")

    assert created.status_code == 200
    assert created.json() == {"order_id": "ord-1"}
    assert fulfilment.status_code == 200
    assert fulfilment.json() == {"order_id": "ord-1", "fulfilled": True}
    assert reservation.status_code == 200
    assert reservation.json() == {"order_id": "ord-1", "reserved": True}


def test_unknown_order_is_404_until_its_events_arrive(modulith_app: ModulithTestApp) -> None:
    from myapp.main import app

    client = TestClient(app)
    fulfilment, reservation = "/orders/ord-1/fulfilment", "/inventory/ord-1"

    assert client.get(fulfilment).status_code == 404
    assert client.get(reservation).status_code == 404

    client.post("/orders", json={"customer_id": "alice"})

    assert client.get(fulfilment).status_code == 200
    assert client.get(reservation).status_code == 200


def test_an_orders_worker_serves_orders_and_not_inventory(
    modulith_app: ModulithTestApp, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from modulith._worker import create_app

    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path))
    monkeypatch.setenv("MODULITH_MODULE", "orders")
    monkeypatch.setenv("MODULITH_APP_PACKAGE", "myapp")

    client = TestClient(create_app())

    paths = client.get("/orders/openapi.json").json()["paths"]

    assert "/orders" in paths
    assert "/orders/{order_id}/fulfilment" in paths
    assert not any(path.startswith("/inventory") for path in paths)
    assert client.get("/inventory/ord-1").status_code == 404
""",
}


_EMPTY_FILES: dict[str, str] = {
    "pyproject.toml": _FILES["pyproject.toml"],
    "myapp/__init__.py": "",
    "myapp/main.py": """\
import logging

from fastapi import FastAPI

logging.basicConfig(level=logging.INFO)  # so modupy's startup banner is visible

app = FastAPI()

# Modules are auto-discovered and their listeners auto-registered.
# `modulith add module NAME` adds one and mounts its router here.
""",
    "myapp/contracts/__init__.py": "",
    "myapp/contracts/events.py": '''\
"""The events modules publish and listen to, shared by all of them.

Declare each one as a frozen dataclass marked @event:

    from dataclasses import dataclass

    from modulith import event


    @event
    @dataclass(frozen=True)
    class OrderCreated:
        order_id: str
"""
''',
    "tests/test_app.py": """\
from fastapi.testclient import TestClient
from modulith.testing import ModulithTestApp


def test_the_app_serves_its_openapi_document(modulith_app: ModulithTestApp) -> None:
    # Import app code inside the test: each test gets a fresh copy of your modules.
    from myapp.main import app

    response = TestClient(app).get("/openapi.json")

    assert response.status_code == 200
""",
}

_GITIGNORE = """\
__pycache__/
*.py[cod]
.venv/
.pytest_cache/
.ruff_cache/
.mypy_cache/
"""

# Actions at the versions modupy's own CI runs.
_GITHUB_CI = """\
name: CI

on: [push, pull_request]

jobs:
  check:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v7
      - uses: astral-sh/setup-uv@v7
      - run: uv sync
      - run: uv run modulith verify
      - run: uv run pytest
      - run: uvx ruff check myapp tests
      - run: uvx ruff format --check myapp tests
"""

# `modulith add module`: keys and contents are templates of $package and $module.
_MODULE_FILES: dict[str, str] = {
    "$module/__init__.py": '''\
"""The $module module.

Other modules may use only the public names defined here.
"""


def status() -> str:
    return "ok"  # replace with this module's real public functions


# `router` is what a worker process serves under the module's name. It stays at
# the bottom because api.py imports this module's public functions from here.
$import_router
''',
    "$module/api.py": """\
from fastapi import APIRouter

$import_status

router = APIRouter()


@router.get("")
async def get_status() -> dict[str, str]:
    return {"status": status()}
""",
    "test_$module.py": """\
from fastapi.testclient import TestClient
from modulith.testing import ModulithTestApp


def test_the_module_serves_its_routes(modulith_app: ModulithTestApp) -> None:
    # Import app code inside the test: each test gets a fresh copy of your modules.
$app
    response = TestClient(app).get("/$module")

    assert response.status_code == 200
    assert response.json() == {"status": "ok"}
""",
}

# The app the module's test requests: main.py's, where the router was mounted,
# else an app of the test's own.
_TEST_APP_FROM_MAIN = "$import_app\n"
_TEST_APP_OF_ITS_OWN = """\
    from fastapi import FastAPI

$import_router_in_test

    app = FastAPI()
    app.include_router(router, prefix="/$module")
"""

# ruff's default line length. Longer lines are split with a trailing comma,
# which keeps ruff from joining them again under any longer limit.
_LINE_LENGTH = 88

# Module names whose URL is answered before the module's router sees a request.
_TAKEN_URLS = {
    "docs": "FastAPI serves its API docs at /docs",
    "redoc": "FastAPI serves its API docs at /redoc",
    "health": "a worker process answers its health checks at /health",
}


def _is_identifier(name: str) -> bool:
    return bool(re.fullmatch(r"[a-z][a-z0-9_]*", name)) and not keyword.iskeyword(name)


def _check_identifier(name: str, what: str, example: str) -> None:
    if _is_identifier(name):
        return
    guess = re.sub(r"\W+", "_", Path(name).name.lower()).strip("_")
    if _is_identifier(guess):
        example = guess
    message = f"{name!r} is not a lowercase Python {what} name, such as {example!r}"
    if what == "package" and (name in (".", "..") or "/" in name or os.sep in name):
        message += f"; the directory comes after the name: `modulith init {example} {name}`"
    raise ValueError(message)


def _refuse_existing(*paths: Path) -> None:
    """Raise ``FileExistsError`` naming the first path in the way of writing ``paths``.

    That is one of ``paths``, or a file or dangling symlink where a directory
    above one of them has to be.
    """
    for path in paths:
        if path.exists() or path.is_symlink():
            raise FileExistsError(path)
        parent = path.parent
        while not parent.is_dir():
            if parent.exists() or parent.is_symlink():
                raise FileExistsError(parent)
            parent = parent.parent


@contextmanager
def all_or_nothing() -> Iterator[Callable[[Path, bytes], None]]:
    """Yield a function that creates one file, with the directories it needs.

    When the block raises, every file and directory it created is removed
    again. A failed write raises an ``OSError`` that names the file.
    """
    created: list[Path] = []

    def create(path: Path, content: bytes) -> None:
        missing = [parent for parent in path.parents if not parent.exists()]
        try:
            for directory in reversed(missing):
                directory.mkdir()
                created.append(directory)
            with path.open("xb") as handle:
                created.append(path)
                handle.write(content)
        except OSError as exc:
            # A write that fails, unlike an open or a mkdir, names no file.
            raise OSError(exc.errno, exc.strerror, exc.filename or str(path)) from exc

    try:
        yield create
    except BaseException:
        for path in reversed(created):
            with suppress(OSError):
                path.rmdir() if path.is_dir() else path.unlink()
        raise


def requirements() -> list[str]:
    """The starter's dependencies and its ``dev`` group, as pip arguments."""
    pyproject = tomllib.loads(_FILES["pyproject.toml"])
    return [*pyproject["project"]["dependencies"], *pyproject["dependency-groups"]["dev"]]


def _github_workflow(name: str, root: Path) -> tuple[Path, str]:
    """Where the project's GitHub Actions workflow goes, and its text.

    GitHub reads workflows only from the top of a repository. A project in a
    directory of an existing repository gets one there, named after it, whose
    steps run in the project.
    """
    project = root.resolve()
    top = next((path for path in (project, *project.parents) if (path / ".git").exists()), project)
    workflow = _GITHUB_CI.replace(_PACKAGE, name)
    if top == project:
        return root / ".github" / "workflows" / "ci.yml", workflow
    # A JSON string is a YAML string, whatever characters the path holds.
    directory = json.dumps(project.relative_to(top).as_posix())
    workflow = workflow.replace("name: CI\n", f"name: {name}\n", 1).replace(
        "    steps:\n",
        f"    defaults:\n      run:\n        working-directory: {directory}\n    steps:\n",
        1,
    )
    return top / ".github" / "workflows" / f"{name}.yml", workflow


def _hides_a_module(name: str) -> bool:
    """Whether a package ``name`` in the project would hide an importable module."""
    spec = importlib.util.find_spec(name)
    if spec is None:
        return False
    # Under `python -m modulith` the working directory is on sys.path, so a plain
    # directory in it, such as the project's own, imports as a namespace package.
    return spec.origin is not None or any(
        Path(location).parent.resolve() != Path.cwd().resolve()
        for location in spec.submodule_search_locations or ()
    )


def write_starter(
    name: str,
    root: Path,
    *,
    existing_ok: bool = False,
    empty: bool = False,
    github_ci: bool = False,
) -> list[Path]:
    """Write the starter project for package ``name`` into the directory ``root``.

    ``empty`` writes the skeleton without the sample modules, and
    ``github_ci`` adds a GitHub Actions workflow, at the top of the repository
    when ``root`` is a directory in one. A ``.gitignore`` is written unless
    ``root`` already has one. Returns the files written. Raises ``ValueError``
    for a name that cannot be the package, ``FileExistsError`` naming the path
    in the way, and ``OSError`` naming a file that cannot be written. In the way
    is ``root`` itself, unless it is an empty directory, or with
    ``existing_ok`` (a fresh repository or a workspace) a ``pyproject.toml``,
    ``NAME``, ``NAME.py``, ``tests`` or the workflow already in it, or a file
    where a directory has to be. Nothing is overwritten, and nothing is left
    behind when it raises.
    """
    _check_identifier(name, "package", "myapp")
    files = {
        root / template.replace(_PACKAGE, name): content.replace(_PACKAGE, name)
        for template, content in (_EMPTY_FILES if empty else _FILES).items()
    }
    if github_ci:
        workflow, content = _github_workflow(name, root)
        files[workflow] = content
    if not (root / ".gitignore").exists() and not (root / ".gitignore").is_symlink():
        files = {root / ".gitignore": _GITIGNORE, **files}
    # Checked before importability, whose message would hide what is in the way.
    if root.is_dir() and (existing_ok or not any(root.iterdir())):
        project = (root / rel for rel in ("pyproject.toml", name, f"{name}.py", "tests"))
        _refuse_existing(*project, *files)
    else:
        _refuse_existing(root, *files)
    if name == "tests":
        raise ValueError("'tests' is the project's test directory; pick another package name")
    if _hides_a_module(name):
        raise ValueError(f"{name!r} is already an importable module, which the project would hide")
    if name in {re.split(r"[^\w.-]", requirement)[0] for requirement in requirements()}:
        raise ValueError(f"{name!r} is a dependency of the project, so it cannot be its name")
    with all_or_nothing() as create:
        for path, content in files.items():
            create(path, content.encode())
    return list(files)


def _import_line(source: str, names: str, *, indent: str = "", comment: str = "") -> str:
    """``from source import names``, split when it is longer than ruff's default allows."""
    line = f"{indent}from {source} import {names}"
    if len(line) <= _LINE_LENGTH:
        return line + comment
    return f"{indent}from {source} import ({comment}\n{indent}    {names},\n{indent})"


def _natural(name: str) -> list[str | int]:
    """``name`` as ruff's isort orders modules: ignoring case, with numbers by value."""
    return [int(part) if part.isdigit() else part for part in re.split(r"(\d+)", name.lower())]


class _NotMountedError(Exception):
    """Why the router is not mounted, and what to do with the lines that mount it."""


class _Mount(NamedTuple):
    """The import and the ``include_router`` call that serve a module's router."""

    package: str
    module: str
    router: str  # the name the import gives it

    @classmethod
    def beside(cls, source: str, package: str, module: str) -> _Mount:
        """A mount whose router name ``source`` does not use yet."""
        names = itertools.chain(
            (f"{module}_router", f"{module}_module_router"),
            (f"{module}_module_router_{number}" for number in itertools.count(2)),
        )
        router = next(name for name in names if not re.search(rf"\b{name}\b", source))
        return cls(package, module, router)

    def lines(self) -> tuple[str, str]:
        include = f'app.include_router({self.router}, prefix="/{self.module}")'
        if len(include) > _LINE_LENGTH:
            include = f'app.include_router(\n    {self.router},\n    prefix="/{self.module}",\n)'
        return (
            _import_line(f"{self.package}.{self.module}", f"router as {self.router}"),
            include,
        )


def _mount_router(source: str, tree: ast.Module, shown: str, mount: _Mount) -> str:
    """``source``, whose syntax tree is ``tree``, with ``mount`` added to its ``app``.

    The import goes where ruff's isort puts it among the package's own
    imports, and the mount after the last ``app.include_router(...)``, else
    right after the app is built. Raises ``_NotMountedError`` when ``source`` has
    no top-level imports and ``app = FastAPI(...)`` to place them by, as an app
    that a factory builds is left for its author to mount the router in, or
    when it uses the module's path already: the routes there would hide the
    module's, or the other way round. ``shown`` names the file in that message.
    """
    package, module, _ = mount
    body = tree.body
    own_module = f"{package}.{module}"
    taken = [
        node.lineno
        for node in ast.walk(tree)
        if isinstance(node, ast.Constant)
        and isinstance(node.value, str)
        and f"{node.value}/".startswith(f"/{module}/")
    ]
    if taken:
        if any(isinstance(node, ast.ImportFrom) and node.module == own_module for node in body):
            return source  # main.py was written before the module, or outlived an earlier one
        raise _NotMountedError(
            f"{shown} uses the path /{module} already (line {min(taken)}), so the router is not "
            "mounted; move the routes there into the module, then mount its router with these "
            "lines instead"
        )
    apps = [
        node
        for node in body
        if isinstance(node, ast.Assign | ast.AnnAssign)
        and any(
            isinstance(target, ast.Name) and target.id == "app"
            for target in (node.targets if isinstance(node, ast.Assign) else [node.target])
        )
    ]
    built = apps[0].value if apps else None
    imports = (
        [
            node
            for node in body
            if isinstance(node, ast.Import | ast.ImportFrom) and node.lineno < apps[0].lineno
        ]
        if apps
        else []
    )
    if not imports or not (
        isinstance(built, ast.Call) and ast.unparse(built.func) in ("FastAPI", "fastapi.FastAPI")
    ):
        raise _NotMountedError(
            f"{shown} does not build `app = FastAPI(...)` at top level, so the router is not "
            "mounted; add these lines where your app is built"
        )
    mounts = [
        node
        for node in body
        if isinstance(node, ast.Expr)
        and isinstance(node.value, ast.Call)
        and ast.unparse(node.value.func) == "app.include_router"
    ]
    top = package.partition(".")[0]

    def first_party(name: str) -> bool:
        return name.partition(".")[0] == top

    own_from = [
        node
        for node in imports
        if isinstance(node, ast.ImportFrom) and node.level == 0 and first_party(node.module or "")
    ]
    own_plain = [
        node
        for node in imports
        if isinstance(node, ast.Import) and any(first_party(alias.name) for alias in node.names)
    ]
    relative = [node for node in imports if isinstance(node, ast.ImportFrom) and node.level]
    # Lines as the parser counts them: str.splitlines also splits at form feeds and the like.
    lines = io.StringIO(source, newline="").readlines()
    eol = "\r\n" if lines[0].endswith("\r\n") else "\n"
    if not lines[-1].endswith(("\n", "\r")):
        lines[-1] += eol
    import_line, mount_line = (line.replace("\n", eol) for line in mount.lines())
    # The mount comes after every import, so inserting it first keeps their line numbers.
    lines.insert(
        max(node.end_lineno or node.lineno for node in [apps[0], *mounts]), mount_line + eol
    )
    # ruff's isort sorts `import` statements before `from` ones, and puts the
    # relative imports in a section of their own after the package's.
    before = own_plain + [
        node for node in own_from if _natural(node.module or "") <= _natural(own_module)
    ]
    if before:
        # Under this import, not above the next one, whose comments sit between them.
        lines.insert(before[-1].end_lineno or before[-1].lineno, import_line + eol)
    elif own_from:
        lines.insert(own_from[0].lineno - 1, import_line + eol)
    elif relative:
        lines.insert(relative[0].lineno - 1, import_line + eol + eol)
    else:
        lines.insert(imports[-1].end_lineno or imports[-1].lineno, eol + import_line + eol)
    return "".join(lines)


def _replace(path: Path, content: bytes) -> None:
    """Write over ``path`` by renaming a new file onto it, so a failed write leaves it whole."""
    descriptor, temporary = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.")
    try:
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(content)
        shutil.copymode(path, temporary)
        os.replace(temporary, path)
    except OSError as exc:
        raise OSError(exc.errno, exc.strerror, str(path)) from exc
    finally:
        Path(temporary).unlink(missing_ok=True)


def _package_dir(root: Path, package: str) -> Path:
    """The directory of ``package`` in the project at ``root``, with an ``__init__.py`` or not."""
    directory = _project_package_dir(root, package)
    if directory is None:
        raise ValueError(
            f"there is no package {package!r} in {root}: create "
            f"{Path(*package.split('.'), '__init__.py')}, or name your package with "
            "[tool.modulith] package in pyproject.toml or the MODULITH_PACKAGE environment "
            "variable"
        )
    return directory


class AddedModule(NamedTuple):
    """What ``write_module`` did, its paths relative to the project."""

    created: list[str]
    main: str | None  # the main.py that mounts the router, else None
    not_mounted: str  # why, and what to do with the lines below; empty when it is mounted
    mount: tuple[str, str]


def write_module(
    root: Path, package: str, module: str, *, contracts: str = "contracts"
) -> AddedModule:
    """Write module ``module`` of ``package``, with its test, into the project at ``root``.

    The package is the directory of that dotted name in ``root`` or
    ``root/src``, with an ``__init__.py`` or not. The module gets a
    router, and its test goes in ``root/tests``. When the package's
    ``main.py`` can be written and builds ``app = FastAPI(...)`` at top level,
    the router is mounted there at ``/module``; otherwise the test serves the
    router on an app of its own. Raises ``ValueError`` for a name that cannot be
    a module, a package not found and a ``main.py`` that does not parse,
    ``FileExistsError`` naming a path in the way, and ``OSError`` naming a file
    that cannot be written. No other file is changed, and nothing is when it
    raises.
    """
    _check_identifier(module, "module", "billing")
    if module == contracts:
        raise ValueError(f"{module!r} is the contracts package; pick another module name")
    if module in ("tests", "test"):
        raise ValueError(
            f"{module!r} is a name modupy takes for test code, not a module; pick another"
        )
    if module in _TAKEN_URLS:
        raise ValueError(f"{module!r} cannot be a module: {_TAKEN_URLS[module]}; pick another name")
    package_dir = _package_dir(root, package)
    main = package_dir / "main.py"
    shown = main.relative_to(root).as_posix()
    source, mounted, not_mounted = "", None, ""
    # A symlink is not replaced: what it points to may belong to another project.
    if main.is_file() and not main.is_symlink() and os.access(main, os.R_OK | os.W_OK):
        data = main.read_bytes()
        try:
            encoding, _ = tokenize.detect_encoding(io.BytesIO(data).readline)
            source = data.decode(encoding)
            tree = ast.parse(data)
        except (SyntaxError, ValueError) as exc:
            line = f"line {exc.lineno}: " if isinstance(exc, SyntaxError) and exc.lineno else ""
            reason = exc.msg if isinstance(exc, SyntaxError) else exc
            raise ValueError(
                f"{shown} does not parse ({line}{reason}); fix it and run this again"
            ) from None
        mount = _Mount.beside(source, package, module)
        try:
            mounted = _mount_router(source, tree, shown, mount).encode(encoding)
        except _NotMountedError as exc:
            not_mounted = str(exc)
    else:
        mount = _Mount.beside(source, package, module)
        state = "cannot be changed" if main.exists() else "does not exist"
        not_mounted = f"{shown} {state}, so the router is not mounted; add these lines where your app is built"
    own = f"{package}.{module}"
    names = {
        "module": module,
        "import_router": _import_line(f"{own}.api", "router as router", comment="  # noqa: E402"),
        "import_status": _import_line(own, "status"),
        "import_app": _import_line(f"{package}.main", "app", indent="    "),
        "import_router_in_test": _import_line(own, "router", indent="    "),
    }
    names["app"] = Template(
        _TEST_APP_OF_ITS_OWN if mounted is None else _TEST_APP_FROM_MAIN
    ).substitute(names)
    targets = {
        (root / "tests" if template.startswith("test_") else package_dir)
        / Template(template).substitute(names): Template(content).substitute(names)
        for template, content in _MODULE_FILES.items()
    }
    _refuse_existing(package_dir / module, package_dir / f"{module}.py", *targets)
    with all_or_nothing() as create:
        for path, content in targets.items():
            create(path, content.encode())
        if mounted is not None:
            _replace(main, mounted)
    return AddedModule(
        [path.relative_to(root).as_posix() for path in targets],
        None if mounted is None else shown,
        not_mounted,
        mount.lines(),
    )
