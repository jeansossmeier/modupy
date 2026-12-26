"""``modulith events``, and the ``listener-not-imported`` rule of ``modulith verify``.

Each test writes a small application, runs a command on it and reads what a
developer would: the connections, what is not connected, and the fix.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
from typer.testing import CliRunner

from modulith.builtin import _source
from modulith.cli import app
from modulith.runtime import _runtime

CONTRACTS = """\
from dataclasses import dataclass

from modulith import event


@event
@dataclass(frozen=True)
class Placed:
    order_id: str


@event
@dataclass(frozen=True)
class Cancelled:
    order_id: str
"""
ORDERS = """\
from modulith import publish

from fakeapp.contracts import Cancelled, Placed


async def place(order_id: str) -> None:
    await publish(Placed(order_id=order_id))


async def cancel(order_id: str) -> None:
    event = Cancelled(order_id)
    await publish(event)
"""
STOCK = """\
from modulith import listener

from fakeapp.contracts import Cancelled, Placed


@listener
async def reserve(event: Placed) -> None: ...


@listener
def release(event: Cancelled) -> None: ...
"""
HANDLERS = """\
from modulith import listener

from fakeapp.contracts import Placed


@listener
async def email(event: Placed) -> None: ...
"""
IMPORT_LINE = "from fakeapp.mail import handlers as handlers  # noqa: E402"


@pytest.fixture
def shop(make_fake_app, monkeypatch, tmp_path: Path):
    """An application without manifests: write more files into the project, run a command."""
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app({"contracts": CONTRACTS, "orders": ORDERS, "stock": STOCK, "mail": ""})

    def write(files: dict[str, str]) -> None:
        for name, source in files.items():
            path = tmp_path / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(source, encoding="utf-8")

    def run(*args: str, files: dict[str, str] | None = None):
        write(files or {})
        return CliRunner().invoke(app, list(args))

    def flows(files: dict[str, str] | None = None) -> dict[str, dict]:
        result = run("events", "--json", files=files)
        assert result.exit_code == 0, result.output
        return {flow["name"]: flow for flow in json.loads(result.stdout)["events"]}

    return SimpleNamespace(run=run, flows=flows, write=write)


def _sites(sites: list[dict]) -> list[tuple[str | None, str | None, str | None, str]]:
    return [(s["module"], s["function"], s["location"], s["status"]) for s in sites]


# ---------------------------------------------------------------------------
# Who publishes, who listens
# ---------------------------------------------------------------------------


def test_every_event_is_shown_with_the_places_that_publish_and_receive_it(shop) -> None:
    result = shop.run("events")

    assert result.exit_code == 0, result.output
    assert result.stdout == (
        "Cancelled  fakeapp/contracts/__init__.py:14\n"
        "  from  orders  cancel   fakeapp/orders/__init__.py:11\n"
        "  to    stock   release  fakeapp/stock/__init__.py:11\n"
        "\n"
        "Placed  fakeapp/contracts/__init__.py:8\n"
        "  from  orders  place    fakeapp/orders/__init__.py:7\n"
        "  to    stock   reserve  fakeapp/stock/__init__.py:7\n"
        "\n"
        "2 events, all connected\n"
    )


def test_json_is_one_document_with_the_same_facts(shop) -> None:
    result = shop.run("events", "Placed", "--json")

    assert json.loads(result.stdout) == {
        "events": [
            {
                "name": "Placed",
                "type": "fakeapp.contracts.Placed",
                "location": "fakeapp/contracts/__init__.py:8",
                "externalized": False,
                "publishers": [
                    {
                        "module": "orders",
                        "function": "place",
                        "location": "fakeapp/orders/__init__.py:7",
                        "status": "found",
                    }
                ],
                "listeners": [
                    {
                        "module": "stock",
                        "function": "reserve",
                        "location": "fakeapp/stock/__init__.py:7",
                        "status": "registered",
                        "note": None,
                    }
                ],
            }
        ],
        "not_connected": [],
    }


def test_locations_open_from_the_working_directory(shop, monkeypatch, tmp_path: Path) -> None:
    (tmp_path / "pyproject.toml").write_text('[tool.modulith]\npackage = "fakeapp"\n')
    monkeypatch.chdir(tmp_path / "fakeapp" / "orders")

    result = shop.run("events", "--json")

    for flow in json.loads(result.stdout)["events"]:
        for site in (flow, *flow["publishers"], *flow["listeners"]):
            assert Path(site["location"].rpartition(":")[0]).is_file(), site


@pytest.mark.parametrize("name", ["Placed", "placed", "fakeapp.contracts.Placed"])
def test_one_event_can_be_asked_for(shop, name: str) -> None:
    result = shop.run("events", name)

    assert "Placed  fakeapp/contracts" in result.stdout
    assert "Cancelled" not in result.stdout
    assert "1 of 2 events, all connected" in result.stdout


def test_one_module_can_be_asked_for(shop) -> None:
    result = shop.run("events", "mail", files={"fakeapp/mail/__init__.py": HANDLERS})

    assert "Placed  fakeapp/contracts" in result.stdout
    assert "Cancelled" not in result.stdout


def test_a_module_without_events_is_no_mistake(shop) -> None:
    result = shop.run("events", "mail")

    assert result.exit_code == 0, result.output
    assert "0 of 2 events" in result.stdout


def test_a_misspelled_name_exits_1_and_suggests_the_close_one(shop) -> None:
    result = shop.run("events", "Placd")

    assert result.exit_code == 1
    assert "no event and no module is named 'Placd'; did you mean Placed?" in result.stderr
    assert result.stdout == ""


def test_a_test_suite_inside_a_module_neither_publishes_nor_listens(shop) -> None:
    flows = shop.flows(
        {
            "fakeapp/orders/tests/test_orders.py": ORDERS + HANDLERS,
            "fakeapp/orders/tests/helpers.py": ORDERS,
            "fakeapp/orders/test_place.py": ORDERS + HANDLERS,
            "fakeapp/conftest.py": ORDERS + HANDLERS,
        }
    )

    assert [s["location"] for s in flows["Placed"]["publishers"]] == [
        "fakeapp/orders/__init__.py:7"
    ]
    assert [s["module"] for s in flows["Placed"]["listeners"]] == ["stock"]


def test_names_are_followed_to_the_class_they_stand_for(shop) -> None:
    """An alias, a module attribute, a re-export, a star import, an import in a function."""
    flows = shop.flows(
        {
            "fakeapp/orders/__init__.py": "from fakeapp.contracts import Placed as Placed\n",
            "fakeapp/orders/a.py": "from fakeapp.contracts import Placed as P\n\n\n"
            "def alias(): return P('1')\n",
            "fakeapp/orders/b.py": "from fakeapp import contracts\n\n\n"
            "def attribute(): return contracts.Placed('1')\n",
            "fakeapp/orders/c.py": "from fakeapp.orders import Placed\n\n\n"
            "def reexport(): return Placed('1')\n",
            "fakeapp/orders/d.py": "from fakeapp.contracts import *\n\n\n"
            "def star(): return Placed('1')\n",
            "fakeapp/orders/e.py": "def inside():\n    import fakeapp.contracts as c\n\n"
            "    return c.Placed('1')\n",
            "fakeapp/orders/f.py": "class Placed: ...\n\n\ndef other(): return Placed()\n",
            "fakeapp/orders/g.py": "import fakeapp.contracts\n\n\nclass Desk:\n"
            "    def method(self): return fakeapp.contracts.Placed('1')\n",
        }
    )

    assert [s["function"] for s in flows["Placed"]["publishers"]] == [
        "alias",
        "attribute",
        "reexport",
        "star",
        "inside",
        "Desk.method",
    ]
    assert set(flows) == {"Placed", "Cancelled"}


def test_a_listener_is_shown_under_the_name_the_source_gives_it(shop) -> None:
    """However modulith's own ``listener`` is reached, and whatever wraps the function."""
    source = """\
import modulith
from modulith import listener as on

from fakeapp.contracts import Placed


def logged(function):
    async def wrapper(event: Placed) -> None:
        await function(event)

    return wrapper


@on
async def aliased(event: "Placed") -> None: ...


@modulith.listener(timeout=5)
async def configured(event: Placed) -> None: ...


@on
@logged
async def wrapped(event: Placed) -> None: ...


class Sender:
    async def send(self, event: Placed) -> None: ...


on(Sender().send)
"""
    flows = shop.flows({"fakeapp/mail/__init__.py": source})

    mail = [s for s in flows["Placed"]["listeners"] if s["module"] == "mail"]
    assert {s["function"] for s in mail} == {"aliased", "configured", "wrapped", "Sender.send"}
    assert {s["status"] for s in mail} == {"registered"}


def test_another_librarys_listener_is_not_one(shop) -> None:
    source = (
        "def listener(function): return function\n\n\n@listener\ndef on_click(event: int): ...\n"
    )

    result = shop.run("events", files={"fakeapp/mail/clicks.py": source})

    assert "on_click" not in result.output
    assert shop.run("verify").exit_code == 0


# ---------------------------------------------------------------------------
# What is not connected
# ---------------------------------------------------------------------------


def _problems(result) -> dict[str, str]:
    document = json.loads(result.stdout)
    return {gap["event"].rpartition(".")[2]: gap["problem"] for gap in document["not_connected"]}


def test_events_nobody_listens_to_publishes_or_uses_are_named(shop) -> None:
    files = {
        "fakeapp/stock/__init__.py": STOCK.partition("@listener\ndef release")[0],
        "fakeapp/orders/__init__.py": ORDERS.replace("Placed(order_id=order_id)", "None"),
        "fakeapp/contracts/__init__.py": CONTRACTS + "\n\n@event\nclass Archived: ...\n",
    }

    result = shop.run("events", files=files)

    assert result.exit_code == 0, result.output
    assert "✗ from  nobody\n" in result.stdout
    assert "✗ to    nobody\n" in result.stdout
    assert result.stdout.endswith(
        "3 events. Not connected (3):\n"
        "  Archived is never published and has no listener  (fakeapp/contracts/__init__.py:19)\n"
        "  Cancelled is published, but nobody listens to it  (fakeapp/contracts/__init__.py:14)\n"
        "  Placed has a listener, but nothing here publishes it  "
        "(fakeapp/contracts/__init__.py:8)\n"
    )
    assert _problems(shop.run("events", "--json")) == {
        "Archived": "unused",
        "Cancelled": "nobody_listens",
        "Placed": "nobody_publishes",
    }


def test_an_externalized_event_may_be_connected_in_another_application(shop) -> None:
    contracts = CONTRACTS.replace("import event", "import event, externalized").replace(
        "@event\n@dataclass(frozen=True)\nclass Cancelled",
        "@externalized\n@event\n@dataclass(frozen=True)\nclass Cancelled",
    )
    stock = STOCK.partition("@listener\ndef release")[0]

    result = shop.run(
        "events",
        "Cancelled",
        files={"fakeapp/contracts/__init__.py": contracts, "fakeapp/stock/__init__.py": stock},
    )

    assert "@externalized" in result.stdout
    assert "to    nobody in this application" in result.stdout
    assert "all connected" in result.stdout


def test_an_event_in_a_file_startup_does_not_import_keeps_its_marks(shop) -> None:
    exports = (
        "from dataclasses import dataclass\n\nfrom modulith import event, externalized\n\n\n"
        "@event\n@externalized(target='shipments')\n@dataclass\nclass Shipped:\n    id: str\n\n\n"
        "@dataclass\nclass Returned(Shipped): ...\n"
    )
    api = (
        "from modulith import publish\n\nfrom fakeapp.contracts.exports import Returned, Shipped\n"
        "\n\nasync def ship():\n    await publish(Shipped('1'))\n    await publish(Returned('1'))\n"
    )
    shop.write({"fakeapp/contracts/exports.py": exports, "fakeapp/orders/api.py": api})

    flows = shop.flows()

    assert flows["Shipped"]["externalized"] is flows["Returned"]["externalized"] is True
    assert flows["Shipped"]["location"] == "fakeapp/contracts/exports.py:9"
    assert _problems(shop.run("events", "--json")) == {}
    assert "fakeapp.contracts.exports" not in sys.modules


def test_two_classes_of_one_name_are_told_apart(shop) -> None:
    """The publisher and the listener each use their own ``Placed``, so they never meet."""
    own = "\n\n@event\nclass Placed: ...\n\n\n@listener\ndef email(event: Placed): ...\n"

    result = shop.run(
        "events", files={"fakeapp/mail/__init__.py": "from modulith import event, listener\n" + own}
    )

    assert "Placed has a listener, but nothing here publishes it. fakeapp.contracts.Placed is "
    assert "another class of that name, not this one" in result.stdout


def test_a_class_only_there_to_be_derived_from_is_not_reported(shop) -> None:
    contracts = CONTRACTS.replace(
        "@event\n@dataclass(frozen=True)\nclass Placed:",
        "@event\nclass Base: ...\n\n\n@event\n@dataclass(frozen=True)\nclass Placed(Base):",
    )

    result = shop.run("events", files={"fakeapp/contracts/__init__.py": contracts})

    assert "Base" not in result.stdout
    assert "all connected" in result.stdout


def test_a_publisher_only_the_manifest_knows_is_shown_as_such(shop) -> None:
    """An event built through a variable cannot be seen; the manifest can still say it."""
    files = {
        "fakeapp/orders/__init__.py": "from fakeapp.contracts import Cancelled, Placed\n\n"
        "KINDS = {'placed': Placed, 'cancelled': Cancelled}\n\n\n"
        "def build(kind, **data): return KINDS[kind](**data)\n",
        "fakeapp/orders/_manifest.py": "from modulith import declare_module\n\n"
        "declare_module(publishes=['Placed'])\n",
    }

    result = shop.run("events", files=files)

    assert "orders" in result.stdout
    assert "declared in its manifest, not found in the code" in result.stdout
    assert "Placed is published" not in result.stdout
    assert "Placed has a listener, but" not in result.stdout


# ---------------------------------------------------------------------------
# A listener in a file nothing imports
# ---------------------------------------------------------------------------

DEAD = {"fakeapp/mail/handlers.py": HANDLERS}


def test_events_marks_a_listener_that_never_runs_and_prints_the_fix(shop) -> None:
    result = shop.run("events", files=DEAD)

    assert result.exit_code == 0, result.output
    assert (
        "✗ to    mail    email    fakeapp/mail/handlers.py:7  "
        "never runs: nothing imports this file\n"
    ) in result.stdout
    assert result.stdout.endswith(
        "2 events. Not connected (1):\n"
        "  mail.email never runs: nothing imports fakeapp/mail/handlers.py\n"
        f"    fix: add `{IMPORT_LINE}` at the end of fakeapp/mail/__init__.py\n"
    )
    assert _problems(shop.run("events", "--json")) == {"Placed": "never_runs"}


def test_verify_fails_and_names_the_file_the_listener_the_event_and_the_import(shop) -> None:
    result = shop.run("verify", files=DEAD)

    assert result.exit_code == 1
    assert (
        "[ERROR] listener-not-imported: nothing imports fakeapp/mail/handlers.py, so its "
        "listener never runs: email (Placed). "
        f"Add `{IMPORT_LINE}` at the end of fakeapp/mail/__init__.py."
    ) in result.stdout
    assert "(fakeapp/mail/handlers.py:7)" in result.stdout


def test_doctor_reports_it_once_under_listener_registration(shop) -> None:
    result = shop.run("doctor", files=DEAD)

    assert result.exit_code == 1
    assert "✓ boundary health" in result.stdout
    assert "✗ listener registration — 1 issue(s)" in result.stdout
    assert result.stdout.count("nothing imports fakeapp/mail/handlers.py") == 1


def test_the_printed_import_makes_the_listener_run(shop) -> None:
    files = {
        "fakeapp/mail/__init__.py": f"def template(): ...\n\n\n{IMPORT_LINE}\n",
        "fakeapp/mail/handlers.py": HANDLERS + "\n\nfrom fakeapp.mail import template\n",
    }

    assert shop.run("verify", files=files).exit_code == 0
    assert ("mail", "email", "fakeapp/mail/handlers.py:7", "registered") in _sites(
        shop.flows()["Placed"]["listeners"]
    )


@pytest.mark.parametrize(
    ("path", "import_line"),
    [
        ("_handlers.py", "from fakeapp.mail import _handlers as _handlers"),
        ("inbound/on_order.py", "from fakeapp.mail.inbound import on_order as on_order"),
        ("inbound/__init__.py", "from fakeapp.mail import inbound as inbound"),
    ],
)
def test_the_import_line_fits_the_file(shop, path: str, import_line: str) -> None:
    result = shop.run("verify", files={f"fakeapp/mail/{path}": HANDLERS})

    assert result.exit_code == 1
    assert f"`{import_line}  # noqa: E402` at the end of fakeapp/mail/__init__.py" in result.stdout


@pytest.mark.parametrize(
    "files",
    [
        {"tests/test_mail.py": "from fakeapp.mail import handlers\n"},
        {"tests/conftest.py": "import fakeapp.mail.handlers\n"},
        {"conftest.py": "import fakeapp.mail.handlers\n"},
        {"fakeapp/mail/test_mail.py": "from fakeapp.mail.handlers import email\n"},
        {
            "fakeapp/orders/service.py": "from typing import TYPE_CHECKING\n\n"
            "if TYPE_CHECKING:\n    from fakeapp.mail.handlers import email\n"
        },
        {
            "fakeapp/mail/more.py": HANDLERS + "\nfrom fakeapp.mail import handlers\n",
            "fakeapp/mail/handlers.py": HANDLERS + "\nfrom fakeapp.mail import more\n",
        },
        {"fakeapp/orders/notes.py": "# see fakeapp.mail.handlers for the e-mail\n"},
    ],
    ids=["test", "conftest", "root-conftest", "test-beside", "type-checking", "cycle", "comment"],
)
def test_what_does_not_run_with_the_application_does_not_count(shop, files) -> None:
    shop.write({"pyproject.toml": '[project]\nname = "fakeapp"\n'})

    result = shop.run("verify", files=DEAD | files)

    assert result.exit_code == 1
    assert "nothing imports fakeapp/mail/handlers.py" in result.stdout


IMPORTED_ELSEWHERE = {
    "main": {"fakeapp/main.py": "from fakeapp.mail import handlers\n"},
    "main-by-name": {"fakeapp/main.py": "from fakeapp.mail.handlers import email\n"},
    "main-beside": {"main.py": "import fakeapp.mail.handlers\n"},
    "script": {
        "pyproject.toml": '[project]\nname = "fakeapp"\n',
        "scripts/worker.py": "from fakeapp.mail import handlers\n",
    },
    "function": {"fakeapp/orders/late.py": "def start():\n    from fakeapp.mail import handlers\n"},
    "relative": {"fakeapp/mail/__init__.py": "def start():\n    from . import handlers\n"},
    "condition": {
        "fakeapp/mail/__init__.py": "import os\n\nif os.environ.get('MAIL') == 'on':\n"
        "    from fakeapp.mail import handlers as handlers\n"
    },
    "chain": {
        "fakeapp/main.py": "import fakeapp.mail.setup\n",
        "fakeapp/mail/setup.py": "from . import handlers\n",
    },
    "import-module": {
        "fakeapp/main.py": "import importlib\n\n\ndef start():\n"
        "    importlib.import_module('fakeapp.mail.handlers')\n"
    },
    "listed": {
        "fakeapp/settings.py": "PLUGINS = ['fakeapp.mail.handlers']\n",
        "fakeapp/main.py": "from importlib import import_module\n\nfrom fakeapp.settings import "
        "PLUGINS\n\n\ndef start():\n    for name in PLUGINS:\n        import_module(name)\n",
    },
    "star": {
        "fakeapp/mail/__init__.py": "__all__ = ['handlers']\n",
        "fakeapp/main.py": "from fakeapp.mail import *\n",
    },
    "star-in-between": {
        "fakeapp/mail/public.py": "from .handlers import *\n",
        "fakeapp/main.py": "import fakeapp.mail.public\n",
    },
    "named-like-a-test": {
        "fakeapp/mail/speed_test.py": "from fakeapp.mail import handlers\n",
        "fakeapp/main.py": "import fakeapp.mail.speed_test\n",
    },
    "entry-point": {"fakeapp/settings.py": "RUN = 'fakeapp.mail.handlers:email'\n"},
    "installed-entry-point": {
        "setup.cfg": "[options.entry_points]\nfakeapp.plugins =\n    mail = fakeapp.mail.handlers\n"
    },
    "project-script": {
        "pyproject.toml": '[project]\nname = "fakeapp"\n\n[project.scripts]\n'
        'mail-worker = "fakeapp.mail.handlers:main"\n'
    },
    "pattern": {
        "fakeapp/main.py": "from importlib import import_module\n\n\ndef start(names):\n"
        "    for name in names:\n        import_module(f'fakeapp.{name}.handlers')\n"
    },
    "program": {
        "fakeapp/mail/handlers.py": HANDLERS + "\n\nif __name__ == '__main__':\n    print('go')\n"
    },
    "web-application": {
        "fakeapp/mail/handlers.py": HANDLERS + "\nfrom fastapi import FastAPI\n\napp = FastAPI()\n"
    },
}


@pytest.mark.parametrize("name", IMPORTED_ELSEWHERE)
def test_a_file_that_something_else_imports_is_no_violation(shop, name: str) -> None:
    shop.write(DEAD | IMPORTED_ELSEWHERE[name])

    verified = shop.run("verify", "--fail-on-warnings")
    [email] = [s for s in shop.flows()["Placed"]["listeners"] if s["module"] == "mail"]

    assert verified.exit_code == 0, verified.output
    assert email["status"] == "conditional"
    assert email["note"].startswith("runs once ")


def test_events_says_what_imports_a_file_that_startup_does_not(shop) -> None:
    result = shop.run("events", files=DEAD | IMPORTED_ELSEWHERE["function"])

    assert (
        "    mail    email    fakeapp/mail/handlers.py:7  "
        "runs once fakeapp/orders/late.py:2 imports it\n"
    ) in result.stdout
    assert "all connected" in result.stdout


@pytest.fixture
def project(monkeypatch, tmp_path: Path):
    """Runs ``modulith verify`` on a project with the application package at a path of its own."""

    def verify(package: str, source_root: str, files: dict[str, str]):
        directory = f"{source_root}/{package.replace('.', '/')}"
        contracts = CONTRACTS.replace("fakeapp", package)
        application = {
            f"{directory}/__init__.py": "",
            f"{directory}/contracts/__init__.py": contracts,
            f"{directory}/mail/__init__.py": "",
            f"{directory}/mail/handlers.py": HANDLERS.replace("fakeapp", package),
        }
        for name, source in (application | files).items():
            path = tmp_path / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(source, encoding="utf-8")
        monkeypatch.setenv("MODULITH_PACKAGE", package)
        monkeypatch.syspath_prepend(str(tmp_path / source_root))
        monkeypatch.chdir(tmp_path)
        try:
            return CliRunner().invoke(app, ["verify"])
        finally:
            _runtime._reset_for_testing()
            for name in [n for n in sys.modules if n.partition(".")[0] == "fakeapp"]:
                del sys.modules[name]

    return verify


PYPROJECT = {"pyproject.toml": '[project]\nname = "fakeapp"\n'}


@pytest.mark.parametrize(
    ("package", "source_root", "files"),
    [
        # The program that imports the file is beside ``src/``, or inside it.
        ("fakeapp", "src", PYPROJECT | {"tools/run.py": "from fakeapp.mail import handlers\n"}),
        ("fakeapp", "src", PYPROJECT | {"src/run.py": "from fakeapp.mail import handlers\n"}),
        # It is outside the application package, and says so with a relative import.
        (
            "fakeapp.modules",
            "src",
            PYPROJECT | {"src/fakeapp/main.py": "from .modules.mail import handlers\n"},
        ),
        ("fakeapp.modules", ".", {"fakeapp/main.py": "from .modules.mail import handlers\n"}),
        # One repository holds several projects.
        (
            "fakeapp",
            "services/shop/src",
            {
                ".git/HEAD": "ref: refs/heads/main\n",
                "services/shop/pyproject.toml": PYPROJECT["pyproject.toml"],
                "deploy/worker.py": "from fakeapp.mail import handlers\n",
            },
        ),
    ],
    ids=["beside-src", "in-src", "relative-in-src", "relative-flat", "monorepo"],
)
def test_the_whole_project_is_read_for_what_imports_a_file(
    project, tmp_path: Path, package: str, source_root: str, files: dict[str, str]
) -> None:
    used = project(package, source_root, files)
    (tmp_path / list(files)[-1]).unlink()
    unused = project(package, source_root, {})

    assert used.exit_code == 0, used.output
    assert unused.exit_code == 1
    handlers = Path(source_root, *package.split("."), "mail", "handlers.py").as_posix()
    assert f"nothing imports {handlers}" in unused.stdout
    initializer = handlers.replace("handlers.py", "__init__.py")
    assert f"at the end of {initializer}. If" in unused.stdout


COMPUTED = {
    "import_module": (
        "from importlib import import_module\n\n\ndef start(names):\n"
        "    for name in names:\n        import_module(name)\n"
    ),
    "resolve_name": (
        "import pkgutil\n\n\ndef start(names):\n"
        "    for name in names:\n        pkgutil.resolve_name(f'fakeapp.{name}')\n"
    ),
    "loader": (
        "from importlib.util import module_from_spec\n\n\ndef start(specs):\n"
        "    for spec in specs:\n        spec.loader.exec_module(module_from_spec(spec))\n"
    ),
    "entry points": (
        "from importlib.metadata import entry_points\n\n\ndef start():\n"
        "    # Whatever is installed.\n"
        "    for plugin in entry_points(group='fakeapp.plugins'):\n        plugin.load()\n"
    ),
    "task autodiscovery": (
        "from celery import Celery\n\n\ndef start(celery: Celery):\n"
        "    # Imports the ``handlers`` module of each package.\n"
        "    celery.autodiscover_tasks(['fakeapp.mail'], related_name=None)\n"
    ),
}


@pytest.mark.parametrize("name", COMPUTED)
def test_a_computed_import_that_may_load_the_file_makes_it_a_warning(shop, name: str) -> None:
    result = shop.run("verify", files=DEAD | {"fakeapp/main.py": COMPUTED[name]})

    assert result.exit_code == 0, result.output
    assert "[WARNING] listener-not-imported: nothing imports" in result.stdout
    assert "unless the computed import at fakeapp/main.py:6 loads it" in result.stdout
    [email] = [s for s in shop.flows()["Placed"]["listeners"] if s["module"] == "mail"]
    assert email["note"] == "runs only if the computed import at fakeapp/main.py:6 loads it"


def test_a_call_that_imports_nothing_keeps_it_an_error(shop) -> None:
    main = (
        "import importlib.util\n\n\ndef start(name):\n"
        "    return importlib.util.resolve_name(name, 'fakeapp')\n"
    )

    assert shop.run("verify", files=DEAD | {"fakeapp/main.py": main}).exit_code == 1


def test_an_ignore_comment_accepts_the_file(shop) -> None:
    accepted = HANDLERS.replace(
        "-> None: ...", "-> None: ...  # modulith: ignore[listener-not-imported]"
    )
    files = {"fakeapp/mail/handlers.py": accepted}

    assert shop.run("verify", "--fail-on-warnings", files=files).exit_code == 0
    assert "✓ listener registration" in shop.run("doctor").stdout
    assert "all connected" in shop.run("events").stdout


def test_a_baseline_accepts_what_is_there_and_catches_the_next_one(shop) -> None:
    shop.run("verify", "--update-baseline", files=DEAD)

    accepted = shop.run("verify", "--mode=ratchet")
    doctor = shop.run("doctor")
    more = HANDLERS.replace("email", "text_message")
    caught = shop.run("verify", "--mode=ratchet", files={"fakeapp/mail/more.py": more})

    assert accepted.exit_code == 0, accepted.output
    assert "✓ listener registration" in doctor.stdout
    assert caught.exit_code == 1
    assert "fakeapp/mail/more.py" in caught.stdout
    assert "fakeapp/mail/handlers.py" not in caught.stdout


def test_disabling_the_rule_silences_it(shop) -> None:
    disabled = '[tool.modulith.verify]\ndisabled_rules = ["listener-not-imported"]\n'

    result = shop.run("verify", files=DEAD | {"pyproject.toml": disabled})

    assert result.exit_code == 0, result.output
    assert "listener-not-imported" not in result.output


def test_strict_boundaries_warns_and_still_starts(shop, caplog) -> None:
    shop.write(DEAD)
    _runtime.configure(package="fakeapp", strict_boundaries=True)

    _runtime.ensure_bootstrapped()

    assert _runtime._bootstrapped
    assert "listener-not-imported" in caplog.text


def test_an_application_that_does_not_import_its_modules_is_told_so(shop, monkeypatch) -> None:
    monkeypatch.setenv("MODULITH_AUTO_DISCOVER", "false")

    result = shop.run("events")

    assert "all connected" in result.stdout
    assert "auto_discover = false" in result.stderr


@pytest.mark.parametrize(
    "command",
    [["events"], ["events", "--update-schemas"], ["verify"], ["doctor"], ["docs"]],
    ids=" ".join,
)
def test_a_command_parses_each_file_once(shop, monkeypatch, command: list[str]) -> None:
    parsed: list[str] = []

    def parse(source: bytes, path: Path):
        parsed.append(path.as_posix())
        return original(source, path)

    original = _source._parse
    monkeypatch.setattr(_source, "_parse", parse)

    result = shop.run(*command, files={"pyproject.toml": PYPROJECT["pyproject.toml"]})

    assert result.exit_code == 0, result.output
    assert any(path.endswith("fakeapp/orders/__init__.py") for path in parsed)
    assert sorted(parsed) == sorted(set(parsed))


def test_a_file_that_cannot_be_read_is_named(shop) -> None:
    result = shop.run("events", files={"fakeapp/mail/broken.py": "def (:\n"})

    assert result.exit_code == 0, result.output
    assert "warning: fakeapp/mail/broken.py could not be parsed" in result.stderr
