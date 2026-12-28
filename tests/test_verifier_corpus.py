"""Small applications with a known answer, each checked with ``modulith verify``.

A case adds files to ``BASE`` and lists the rules that must fire, one entry per
violation. ``LIMITS`` holds code that crosses a wall in a way the scan cannot
tell for certain: it stays unreported, because a wrong accusation costs more
than a miss, and a case that starts to be reported belongs in ``CAUGHT``.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

import pytest
from typer.testing import CliRunner

from modulith.cli import app

INTERNAL = "no-internal-imports"
CONTRACTS = "use-contracts"
DEPENDENCY = "undeclared-dependency"
CYCLE = "no-cyclic-dependency"
SINK = "contracts-is-sink"
DATA = "data-ownership"
PARSE = "parse-error"
MISSING_INIT = "missing-init"
LOST = "publish-not-awaited"

BASE = {
    "contracts/__init__.py": """
        from modulith import event


        @event
        class OrderPlaced:
            order_id: str
    """,
    "orders/__init__.py": """
        _orders = {}
        __version__ = "1"


        class OrderError(Exception):
            pass


        class OrderStatus:
            PAID = "paid"


        def get_order(order_id):
            return _orders.get(order_id)
    """,
    "orders/_internal/__init__.py": "",
    "orders/_internal/store.py": "def load():\n    return 1\n",
    "orders/_private.py": "SECRET = 1\n",
    "orders/models.py": "_table = 1\n\n\nclass Order:\n    pass\n",
    "payments/__init__.py": "",
    "inventory/__init__.py": "def stock():\n    return 1\n",
}

Files = dict[str, str]
Case = tuple[Files, list[str]]


def _pay(source: str, **extra: str) -> Files:
    return {"payments/service.py": source, **extra}


def _publishing(statement: str, imports: str = "from modulith import publish") -> Files:
    """A function of a module that is imported at startup, around *statement*."""
    source = f"import asyncio\n{imports}\n\n\nasync def pay(order, client):\n    {statement}\n"
    return {"payments/__init__.py": source}


def _manifest(module: str, fields: str) -> Files:
    return {
        f"{module}/_manifest.py": f"from modulith import declare_module\ndeclare_module({fields})\n"
    }


_TABLES = (
    "from sqlalchemy import Column, ForeignKey, Integer, MetaData, Table\nmetadata = MetaData()\n"
)

CAUGHT: dict[str, Case] = {
    # -- private names and packages
    "absolute private package": (
        _pay("from fakeapp.orders._internal.store import load\n"),
        [INTERNAL],
    ),
    "absolute private module": (_pay("import fakeapp.orders._private\n"), [INTERNAL]),
    "absolute private name": (_pay("from fakeapp.orders import _orders\n"), [INTERNAL]),
    "dotted private package under an alias": (
        _pay("import fakeapp.orders._internal.store as s\n"),
        [INTERNAL],
    ),
    "relative private package": (_pay("from ..orders._internal import store\n"), [INTERNAL]),
    "relative private name": (_pay("from ..orders import _orders\n"), [INTERNAL]),
    "aliased private name": (_pay("from fakeapp.orders import _orders as o\n"), [INTERNAL]),
    "deep relative import": (
        {
            "orders/api/__init__.py": "",
            "orders/api/v1/__init__.py": "",
            "orders/api/v1/_impl.py": "z = 1\n",
            "payments/deep/__init__.py": "",
            "payments/deep/er/__init__.py": "",
            "payments/deep/er/m.py": "from ....orders.api.v1._impl import z\n",
        },
        [INTERNAL],
    ),
    "file in a directory without an initializer": (
        {"payments/jobs/nightly.py": "from fakeapp.orders import _orders\n"},
        [INTERNAL],
    ),
    # -- wherever the import stands
    "inside a function": (
        _pay("def f():\n    from fakeapp.orders import _orders\n    return _orders\n"),
        [INTERNAL],
    ),
    "under TYPE_CHECKING": (
        _pay(
            "from typing import TYPE_CHECKING\n"
            "if TYPE_CHECKING:\n    from fakeapp.orders._internal import store\n"
        ),
        [INTERNAL],
    ),
    "in a try block": (
        _pay(
            "try:\n    from fakeapp.orders import _orders\nexcept ImportError:\n    _orders = None\n"
        ),
        [INTERNAL],
    ),
    "under a version check": (
        _pay("import sys\nif sys.version_info > (3, 0):\n    from fakeapp.orders import _orders\n"),
        [INTERNAL],
    ),
    "in a with block": (
        _pay(
            "import contextlib\n"
            "with contextlib.suppress(ImportError):\n    from fakeapp.orders import _orders\n"
        ),
        [INTERNAL],
    ),
    # -- dynamic imports
    "import_module with a literal": (
        _pay("import importlib\nm = importlib.import_module('fakeapp.orders._private')\n"),
        [INTERNAL],
    ),
    "aliased import_module": (
        _pay("from importlib import import_module as im\nm = im('fakeapp.orders._private')\n"),
        [INTERNAL],
    ),
    "aliased importlib": (
        _pay("import importlib as il\nm = il.import_module('fakeapp.orders._private')\n"),
        [INTERNAL],
    ),
    "import_module with adjacent literals": (
        _pay("import importlib\nm = importlib.import_module('fakeapp.orders' '._private')\n"),
        [INTERNAL],
    ),
    "import_module relative to __package__": (
        _pay(
            "import importlib\n"
            "m = importlib.import_module('..orders._private', package=__package__)\n"
        ),
        [INTERNAL],
    ),
    "import_module relative to __name__ in a package": (
        {
            "payments/__init__.py": "import importlib\n"
            "m = importlib.import_module('..orders._private', __name__)\n"
        },
        [INTERNAL],
    ),
    "import_module relative to __name__ in a file": (
        _pay("import importlib\nm = importlib.import_module('...orders._private', __name__)\n"),
        [INTERNAL],
    ),
    # -- through a module object
    "attribute after a dotted import": (
        _pay("import fakeapp.orders\nx = fakeapp.orders._orders\n"),
        [INTERNAL],
    ),
    "attribute after importing the module": (
        _pay("from fakeapp import orders\nx = orders._orders\n"),
        [INTERNAL],
    ),
    "attribute after a relative import": (
        _pay("from .. import orders\n\n\ndef f():\n    return orders._orders\n"),
        [INTERNAL],
    ),
    "getattr with a private name": (
        _pay("from fakeapp import orders\nx = getattr(orders, '_orders')\n"),
        [INTERNAL],
    ),
    "module's name bound again in an except": (
        _pay(
            "try:\n    from fakeapp import orders\nexcept ImportError:\n    orders = None\n"
            "x = orders._orders\n"
        ),
        [INTERNAL],
    ),
    "attribute under an alias": (
        _pay("import fakeapp.orders as o\nx = o._orders\n"),
        [INTERNAL],
    ),
    "attribute of a submodule": (
        _pay("from fakeapp.orders import models\nx = models._table\n"),
        [INTERNAL],
    ),
    "private submodule through a module object": (
        _pay("import fakeapp.orders\nx = fakeapp.orders._internal.store.load()\n"),
        [INTERNAL],
    ),
    "module read in one function and shadowed in another": (
        _pay(
            "from fakeapp import orders\n\n\ndef f():\n    return orders._orders\n\n\n"
            "def g(orders):\n    return orders._orders\n"
        ),
        [INTERNAL],
    ),
    # -- types
    "star import": (_pay("from fakeapp.orders import *\n"), [CONTRACTS]),
    "type used in annotations only": (
        _pay("from fakeapp.orders import OrderStatus\n\n\ndef f(s: OrderStatus): ...\n"),
        [CONTRACTS],
    ),
    "type read off a module object": (
        _pay("from fakeapp import orders\n\n\ndef f(s: orders.OrderStatus): ...\n"),
        [CONTRACTS],
    ),
    "private module re-exported by a third module": (
        {"inventory/__init__.py": "from fakeapp.orders._private import SECRET\nprint(SECRET)\n"},
        [INTERNAL],
    ),
    # -- declared dependencies
    "undeclared dependency": (
        {
            **_pay("from fakeapp.orders import get_order\n"),
            **_manifest("payments", "declared_dependencies=['inventory']"),
        },
        [DEPENDENCY],
    ),
    "declared dependency that names no module": (
        {
            **_pay("from fakeapp.orders import get_order\n"),
            **_manifest("payments", "declared_dependencies=['ordres', 'orders']"),
        },
        [DEPENDENCY],
    ),
    # -- tables
    "foreign key to an owned table": (
        {
            **_manifest("orders", "owns_tables=['orders']"),
            **_pay("from sqlalchemy import ForeignKey\nfk = ForeignKey('orders.id')\n"),
        },
        [DATA],
    ),
    "foreign key to a table owned with its schema": (
        {
            **_manifest("orders", "owns_tables=['orders.items']"),
            **_pay(
                _TABLES
                + "t = Table('p', metadata, Column('i', Integer, ForeignKey('orders.items.id')))\n"
            ),
        },
        [DATA],
    ),
    "one table claimed twice": (
        {
            **_manifest("orders", "owns_tables=['items']"),
            **_manifest("inventory", "owns_tables=['items']"),
        },
        [DATA, DATA],
    ),
    # -- the graph
    "cycle of two": (
        {
            "orders/a.py": "def f():\n    from fakeapp.payments import x\n",
            "payments/__init__.py": "x = 1\n",
            "payments/a.py": "def f():\n    from fakeapp.orders import get_order\n",
        },
        [CYCLE],
    ),
    "cycle of four": (
        {
            "a/__init__.py": "def f():\n    import fakeapp.b\n",
            "b/__init__.py": "def f():\n    import fakeapp.c\n",
            "c/__init__.py": "def f():\n    import fakeapp.d\n",
            "d/__init__.py": "def f():\n    import fakeapp.a\n",
        },
        [CYCLE],
    ),
    "two separate cycles": (
        {
            "a/__init__.py": "def f():\n    import fakeapp.b\n",
            "b/__init__.py": "def f():\n    import fakeapp.a\n",
            "c/__init__.py": "def f():\n    import fakeapp.d\n",
            "d/__init__.py": "def f():\n    import fakeapp.c\n",
        },
        [CYCLE, CYCLE],
    ),
    "contracts importing a module": (
        {"contracts/x.py": "from fakeapp.orders import get_order\n"},
        [SINK],
    ),
    # -- events that are never published
    "publish without await": (_publishing("publish(order)"), [LOST]),
    "publish through the package": (
        _publishing("modulith.publish(order)", "import modulith"),
        [LOST],
    ),
    "publish under another name": (
        _publishing("emit(order)", "from modulith import publish as emit"),
        [LOST],
    ),
    "publish assigned to another name": (
        _publishing("emit(order)", "import modulith\nemit = modulith.publish"),
        [LOST],
    ),
    "publish re-exported by the application": (
        {
            "bus.py": "from modulith import publish as send\n",
            **_publishing("bus.send(order)", "from fakeapp import bus"),
        },
        [LOST],
    ),
    "publish imported inside the function": (
        _publishing("from modulith import publish\n    publish(order)", ""),
        [LOST],
    ),
    "publish under a condition and in a block": (
        _publishing(
            "if order:\n        publish(order)\n    with client as c:\n        publish(c)\n"
        ),
        [LOST, LOST],
    ),
    "publish in a plain function": (
        _pay("from modulith import publish\n\n\ndef pay(order):\n    publish(order)\n"),
        [LOST],
    ),
    "publish in the application's own file": (
        {"main.py": "import modulith\n\n\nasync def pay(order):\n    modulith.publish(order)\n"},
        [LOST],
    ),
    # -- source nobody can check
    "syntax error": (_pay("def f(:\n"), [PARSE]),
    "null byte": (_pay("x = 1\n\x00\n"), [PARSE]),
    "Python 2 template": ({"payments/templates/cookie.py": "print 'x'\n"}, [PARSE]),
    "directory without an initializer": (
        {"shipping/service.py": "from fakeapp.orders import _orders\n"},
        [MISSING_INIT],
    ),
}

CLEAN: dict[str, Case] = {
    name: (files, [])
    for name, files in {
        "public function": _pay("from fakeapp.orders import get_order\nget_order(1)\n"),
        "module's name bound to something else": _pay(
            "from fakeapp import orders\norders = object()\nx = orders._orders\n"
        ),
        "module's name before a star import": _pay(
            "from fakeapp import orders\nfrom decimal import *\nx = orders._orders\n"
        ),
        "loop variable named like a module": _pay(
            "from fakeapp import orders\nfor orders in []:\n    print(orders._orders)\n"
        ),
        "one name for two modules": _pay(
            "try:\n    from fakeapp import orders as m\nexcept ImportError:\n"
            "    from fakeapp import inventory as m\nx = m._orders\n"
        ),
        "module object": _pay("from .. import orders\nx = orders\n"),
        "contracts": _pay(
            "from fakeapp.contracts import OrderPlaced\n\n\ndef f(e: OrderPlaced): ...\n"
        ),
        "dunder names": _pay(
            "from fakeapp.orders import __version__\nimport fakeapp.orders\n"
            "print(__version__, fakeapp.orders.__name__)\n"
        ),
        "constant used at runtime": {
            "orders/__init__.py": "MAX_ITEMS = 3\n",
            **_pay("from fakeapp.orders import MAX_ITEMS\nLIMIT = MAX_ITEMS + 1\n"),
        },
        "exception caught": _pay(
            "from fakeapp.orders import OrderError, get_order\n"
            "try:\n    get_order(1)\nexcept OrderError:\n    pass\n"
        ),
        "exception caught through the module": _pay(
            "from fakeapp import orders\n"
            "try:\n    orders.get_order(1)\nexcept orders.OrderError:\n    pass\n"
        ),
        "enum as a default": _pay(
            "from fakeapp.orders import OrderStatus\n\n\ndef f(s=OrderStatus.PAID): ...\n"
        ),
        "isinstance": _pay(
            "from fakeapp.orders import OrderStatus\n\n\n"
            "def f(s):\n    return isinstance(s, OrderStatus)\n"
        ),
        "base class": _pay(
            "from fakeapp.orders import OrderError\n\n\nclass PayError(OrderError): ...\n"
        ),
        "decorators": {
            "orders/__init__.py": """
                def audited(f):
                    return f


                class Retry:
                    def __init__(self, n): ...
                    def __call__(self, f): return f
            """,
            **_pay(
                "from fakeapp.orders import audited, Retry\n\n\n@audited\n@Retry(3)\ndef f(): ...\n"
            ),
        },
        "FastAPI dependency in Annotated metadata": {
            "orders/__init__.py": "class CurrentUser:\n    pass\n",
            **_pay(
                "from typing import Annotated\nfrom fakeapp.orders import CurrentUser\n\n\n"
                "def Depends(x): return x\n\n\n"
                "def route(user: Annotated[object, Depends(CurrentUser)]): ...\n"
            ),
        },
        "pydantic model from contracts": {
            "contracts/models.py": "from pydantic import BaseModel\n\n\n"
            "class Money(BaseModel):\n    amount: int\n",
            **_pay(
                "from pydantic import BaseModel\nfrom fakeapp.contracts.models import Money\n\n\n"
                "class Pay(BaseModel):\n    m: Money\n"
            ),
        },
        "modules whose names start alike": {
            "order/__init__.py": "_o = 1\n",
            "order/a.py": "from fakeapp.order import _o\n",
            "orders/a.py": "from fakeapp.orders import _orders\n",
            "order_items/__init__.py": "_i = 1\n",
            "order_items/b.py": "from . import _i\n",
        },
        "a module's own private names": {
            "orders/a.py": "from ._internal.store import load\nfrom . import _private\n"
            "from .models import _table\nfrom fakeapp import orders\nprint(orders._orders)\n"
        },
        "third-party package named like a module": {
            "redis/__init__.py": "_x = 1\n",
            **_pay("def f():\n    import redis\n    return redis._parsers\n"),
        },
        "gettext": {
            "i18n/__init__.py": "def _(s):\n    return s\n",
            **_pay("from fakeapp.i18n import _\nprint(_('x'))\n"),
        },
        "local variables named like a module": _pay(
            "from fakeapp import orders\n\n\n"
            "def f(orders):\n    return orders._id\n\n\n"
            "def g():\n    orders = object()\n    return orders._id\n\n\n"
            "print(orders.get_order(1), [orders._id for orders in ()])\n"
        ),
        "object that replaces the submodule it came from": {
            "orders/router.py": "class Router:\n    _routes = ()\n\n\nrouter = Router()\n",
            "orders/__init__.py": "from .router import router\n",
            **_pay("from fakeapp import orders\nprint(orders.router._routes)\n"),
        },
        # -- cycles that a run never sees
        "type-only cycle": {
            "orders/a.py": "from typing import TYPE_CHECKING\n"
            "if TYPE_CHECKING:\n    import fakeapp.payments\n",
            "payments/a.py": "import fakeapp.orders\n",
        },
        "type-only cycle in an else branch": {
            "orders/a.py": "import typing as t\n"
            "if not t.TYPE_CHECKING:\n    pass\nelse:\n    import fakeapp.payments\n",
            "payments/a.py": "import fakeapp.orders\n",
        },
        "type-only cycle behind a second condition": {
            "orders/a.py": "from typing_extensions import TYPE_CHECKING as TC\n"
            "X = True\nif TC and X:\n    import fakeapp.payments\n",
            "payments/a.py": "import fakeapp.orders\n",
        },
        # -- files that are not the application's
        "tests and scripts beside the package": {
            "../tests/test_x.py": "from fakeapp.orders import _orders\n",
            "../scripts/fix.py": "from fakeapp.orders._private import SECRET\n",
        },
        "tests inside a module": {
            "payments/__init__.py": "def charge(): ...\n",
            "payments/api.py": "from fakeapp.orders import get_order\nget_order(1)\n",
            "orders/tests/__init__.py": "",
            "orders/tests/test_flow.py": "from fakeapp.payments import charge\n\n\n"
            "def test_flow():\n    charge()\n",
        },
        "tests package inside the application": {
            "tests/__init__.py": "",
            "tests/test_orders.py": "from fakeapp.orders import _orders\n\n\n"
            "def test_it():\n    assert _orders == {}\n",
        },
        "directories without Python": {
            "static/app.js": "x",
            "templates/a.html": "x",
            "payments/templates/x.html": "x",
        },
        "directory named like a Python file": {"payments/weird.py/readme.txt": "x"},
        "virtual environment inside a module": {
            "payments/.venv/lib/x.py": "from fakeapp.orders import _orders\n",
            "payments/env/pyvenv.cfg": "",
            "payments/env/lib/x.py": "from fakeapp.orders import _orders\n",
        },
        "notebook checkpoint": {
            "payments/.ipynb_checkpoints/service.py": "from fakeapp.orders import _orders\n"
        },
        "stub file": {"payments/x.pyi": "from fakeapp.orders import _orders\n"},
        # -- one database schema per module
        "same table name in two schemas": {
            **_manifest("orders", "owns_tables=['items']"),
            **_manifest("inventory", "owns_tables=['items']"),
            "orders/db.py": _TABLES + "t = Table('items', metadata, schema='orders')\n",
            "inventory/db.py": _TABLES + "t = Table('items', metadata, schema='inventory')\n",
        },
        "tables owned with their schema": {
            **_manifest("orders", "owns_tables=['orders.items']"),
            **_manifest("inventory", "owns_tables=['inventory.items']"),
            "orders/db.py": _TABLES + "t = Table('items', metadata, schema='orders')\n",
            "inventory/db.py": "class Item:\n    __tablename__ = 'items'\n"
            "    __table_args__ = {'schema': 'inventory'}\n",
        },
        # -- events that are published, or are not modulith's
        "publish awaited": _publishing("await publish(order)"),
        "publish kept for later": _publishing("sent = publish(order)\n    await sent"),
        "publish returned": _publishing("return publish(order)"),
        "publish in a task": _publishing(
            "asyncio.create_task(publish(order))\n    await asyncio.gather(publish(order))"
        ),
        "publish handed on": _publishing("client.add_task(publish, order)"),
        "publish_sync": _pay(
            "from modulith import publish_sync\n\n\ndef pay(order):\n    publish_sync(order)\n"
        ),
        "publish of an object": _publishing("client.publish(order)"),
        "publish of the application": _publishing(
            "publish(order)", "def publish(order):\n    return order"
        ),
        "publish that replaces modulith's": _publishing(
            "publish(order)", "from modulith import publish\n\n\ndef publish(order): ..."
        ),
        "publish of another library": {
            "mqtt.py": "def publish(order): ...\n",
            **_publishing("publish(order)", "from fakeapp.mqtt import publish"),
        },
        "publish given as a parameter": _pay(
            "from modulith import publish\n\n\ndef pay(order, publish):\n    publish(order)\n"
        ),
        "publish in code that never runs": _pay(
            "from typing import TYPE_CHECKING\nfrom modulith import publish\n"
            "if TYPE_CHECKING:\n    publish(1)\n"
        ),
        "publish in a test beside the code": {
            "payments/test_pay.py": "from modulith import publish\n\n\n"
            "def test_pay():\n    publish(1)\n"
        },
        # -- shapes the interpreter compiles without trouble
        "sum of 700 terms": _pay("x = " + " + ".join(["1"] * 700) + "\n"),
        "400 elif branches": _pay(
            "x = 5\nif x == 0:\n    pass\n"
            + "".join(f"elif x == {i}:\n    pass\n" for i in range(1, 400))
        ),
        "invalid escape sequence": _pay("import re\np = re.compile('\\d+')\n"),
    }.items()
}

LIMITS: dict[str, Case] = {
    name: (files, [])
    for name, files in {
        "computed import target": _pay(
            "import importlib\nm = importlib.import_module('fakeapp.orders' + '._private')\n"
        ),
        "importlib imported below its use": _pay(
            "def f():\n    return importlib.import_module('fakeapp.orders._private')\n\n\n"
            "import importlib\n"
        ),
        "getattr with a computed name": _pay(
            "from fakeapp import orders\nx = getattr(orders, '_' + 'orders')\n"
        ),
        "file at the application root": {"main.py": "from fakeapp.orders import _orders\n"},
        "private name re-exported by the application root": {
            "helpers.py": "from fakeapp.orders import _orders\n",
            **_pay("from fakeapp.helpers import _orders\n"),
        },
        "foreign key given as a column object": {
            **_manifest("orders", "owns_tables=['orders']"),
            "orders/db.py": "class OrderRow:\n    __tablename__ = 'orders'\n    id = 1\n",
            **_pay(
                "from sqlalchemy import ForeignKey\nfrom fakeapp.orders.db import OrderRow\n"
                "fk = ForeignKey(OrderRow.id)\n"
            ),
        },
        "foreign key to a table no manifest claims": {
            "orders/db.py": _TABLES + "t = Table('orders', metadata)\n",
            **_pay("from sqlalchemy import ForeignKey\nfk = ForeignKey('orders.id')\n"),
        },
        "publish of a list nobody awaits": _publishing("[publish(o) for o in order]"),
        "relative import above the application": _pay(
            "def f():\n    from ....orders import _orders\n"
        ),
    }.items()
}


@pytest.mark.filterwarnings("ignore:.*invalid escape sequence:SyntaxWarning")
@pytest.mark.parametrize(
    ("files", "expected"),
    [
        pytest.param(*case, id=name)
        for group in (CAUGHT, CLEAN, LIMITS)
        for name, case in group.items()
    ],
)
def test_verify_reports_exactly_the_known_answer(
    make_fake_app, monkeypatch, tmp_path: Path, files: Files, expected: list[str]
) -> None:
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app({}, extra_files={**BASE, **files})

    result = CliRunner().invoke(app, ["verify"])

    reported = re.findall(
        r"^  \[(ERROR|WARNING)\] ([a-z-]+): .*?(?:  \((.*)\))?$", result.output, re.M
    )
    assert sorted(rule for _severity, rule, _location in reported) == sorted(expected), (
        result.output
    )
    fails = any(severity == "ERROR" for severity, _rule, _location in reported)
    assert result.exit_code == (1 if fails else 0), result.output
    for _severity, _rule, location in reported:
        path, _colon, line = location.partition(":")
        if line:
            source = (tmp_path / path).read_text(encoding="utf-8").splitlines()
            assert source[int(line) - 1].strip(), f"{location} names an empty line"


@pytest.mark.skipif(sys.version_info < (3, 12), reason="PEP 695 type parameters")
def test_a_type_parameter_named_like_a_module_is_not_the_module(make_fake_app, monkeypatch) -> None:
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    source = "from fakeapp import orders\n\n\ndef f[orders](x: orders): return orders._orders\n"
    make_fake_app({}, extra_files={**BASE, **_pay(source)})

    result = CliRunner().invoke(app, ["verify"])

    assert result.exit_code == 0, result.output
