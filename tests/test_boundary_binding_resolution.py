"""Cross-module reads retain their import binding through aliases and scopes."""

from __future__ import annotations

from importlib import import_module
from pathlib import Path
from textwrap import dedent, indent

import pytest

from modulith import ModuleInfo
from modulith.audit import audit_codebase
from modulith.builtin import verifier
from modulith.runtime import _runtime

_INVENTORY = """
    _secret = 42
    class Item: pass
    class Note: pass
    def provider(): return Item()
"""


def _check(tmp_path: Path, rule: str, lines: list[int], imports: int = 1) -> None:
    modules = [ModuleInfo(name, f"fakeapp.{name}") for name in ("orders", "inventory")]
    violations = verifier.modulith_verify_module(modules[0], modules)
    assert [(v.rule, v.location) for v in violations] == [
        (rule, f"fakeapp/orders/__init__.py:{line}") for line in lines
    ]
    report = audit_codebase(tmp_path / "fakeapp")
    assert [edge[:3] for edge in report.cross_module_imports] == [("orders", "inventory", imports)]
    assert report.flagged_imports == {("orders", "inventory"): len(lines)}


@pytest.mark.parametrize(
    ("bindings", "annotation", "dependency"),
    [
        ("D = Depends", "A[Item, Depends(), D(provider)]", "provider"),
        ("D = Depends", "A[Item, D()]", "Item"),
        ("D = Security", "Item = D()", "Item"),
        ("X = Depends(provider)\nY = X", "A[Item, Depends(), Y]", "provider"),
        ("X = Depends()\nY = X", "A[Item, Y]", "Item"),
        ("D = Depends\nD = lambda: Depends(provider)", "A[Item, D()]", "provider"),
        ("from .markers import t", "t.Annotated[Item, Depends()]", "Item"),
        ("from .bridge import t", "t.Annotated[Item, Depends()]", "Item"),
        ("from .markers import f", "A[Item, f.Depends()]", "Item"),
        ("def unrelated(Item): return Item", "A[Item, Depends(provider)]", "provider"),
        ("def build(): return Item()", "A[Item, Depends(provider)]", "provider"),
    ],
)
def test_assigned_dependencies_match_fastapi(
    make_fake_app, tmp_path: Path, bindings: str, annotation: str, dependency: str
) -> None:
    from fastapi.dependencies.utils import get_dependant

    make_fake_app(
        {
            "inventory": _INVENTORY,
            "orders": (
                "from fastapi import Depends, Security\n"
                "from fakeapp.inventory import Item, provider\n"
                "import typing\nA = typing.Annotated\n"
                f"{bindings}\n"
                f"def handler(item: {annotation}): return item\n"
            ),
        },
        extra_files={
            "orders/markers.py": "import typing, fastapi\nt = typing\nf = fastapi\n",
            "orders/bridge.py": "from .markers import t as other\nt = other\n",
        },
    )
    orders = import_module("fakeapp.orders")
    graph = get_dependant(path="/", call=orders.handler)
    assert [dep.call for dep in graph.dependencies] == [getattr(orders, dependency)]
    flagged = dependency == "provider" and not hasattr(orders, "build")
    _check(tmp_path, "use-contracts", [2] if flagged else [])


def test_shadowed_marker_is_local_to_factory(make_fake_app, tmp_path: Path) -> None:
    make_fake_app(
        {
            "inventory": _INVENTORY,
            "orders": """\
                from fakeapp.inventory import Item
                from typing import Annotated
                from fastapi import Depends
                D = Depends
                def factory(D):
                    def handler(item: Annotated[Item, D()]): pass
                    return handler
            """,
        }
    )
    _check(tmp_path, "use-contracts", [1])


def test_local_marker_alias_keeps_the_factory_scope(make_fake_app, tmp_path: Path) -> None:
    from fastapi.dependencies.utils import get_dependant

    make_fake_app(
        {
            "inventory": _INVENTORY,
            "orders": """\
                from fakeapp.inventory import Item
                from typing import Annotated
                from fastapi import Depends
                def factory():
                    D = Depends
                    marker = D()
                    alias = marker
                    def handler(item: Annotated[Item, alias]): pass
                    return handler
                handler = factory()
            """,
        }
    )
    orders = import_module("fakeapp.orders")
    graph = get_dependant(path="/", call=orders.handler)
    assert [dep.call for dep in graph.dependencies] == [orders.Item]
    _check(tmp_path, "use-contracts", [])


@pytest.mark.parametrize("annotation", ["", ": object"])
@pytest.mark.parametrize(
    "block",
    [
        "for inventory in (Local(),):",
        "with nullcontext(Local()) as inventory:",
        "match Local():\n    case inventory:",
        "for entry in (Local(),):",
    ],
)
def test_assigned_module_uses_scope_of_rhs(
    make_fake_app, tmp_path: Path, block: str, annotation: str
) -> None:
    body = indent(
        f"m{annotation} = inventory\nvalue = m._secret", " " * (8 if "\n" in block else 4)
    )
    source = (
        "from fakeapp import inventory\n"
        "from contextlib import nullcontext\n"
        "class Local: _secret = 99\n"
        f"{block}\n{body}\n"
    )
    make_fake_app({"inventory": _INVENTORY, "orders": source})
    value = import_module("fakeapp.orders").value
    assert value == (42 if "entry" in block else 99)
    _check(tmp_path, "no-internal-imports", [6] if value == 42 else [])


@pytest.mark.parametrize(
    ("root", "expected"),
    [
        ("", 42),
        ("if False: gone = object()", 42),
        ("from typing import TYPE_CHECKING\nif TYPE_CHECKING: gone = object()", 42),
        ("gone: object", 42),
        ("class Local: _secret = 88\ngone = Local()", 88),
        ("class Local: _secret = 88\nmissing = Local()", 88),
    ],
)
@pytest.mark.parametrize(
    "statement",
    [
        'value = getattr(fakeapp, "gone", getattr(fakeapp, "missing", inventory))._secret',
        'm: object = getattr(fakeapp, "gone", getattr(fakeapp, "missing", inventory))\nvalue = m._secret',
    ],
)
def test_nested_default_follows_only_the_missing_paths(
    make_fake_app, tmp_path: Path, root: str, expected: int, statement: str
) -> None:
    source = f"import fakeapp\nfrom fakeapp import inventory\n{statement}"
    make_fake_app({"inventory": _INVENTORY, "orders": source}, extra_files={"__init__.py": root})
    assert import_module("fakeapp.orders").value == expected
    _check(tmp_path, "no-internal-imports", [len(source.splitlines())] if expected == 42 else [])


@pytest.mark.parametrize(
    "root",
    [
        "if False: gone = object()",
        "from typing import TYPE_CHECKING as TC\nif TC: gone = 1",
        "gone: object",
    ],
)
def test_non_runtime_declaration_does_not_disable_default(
    make_fake_app, tmp_path: Path, root: str
) -> None:
    make_fake_app(
        {
            "inventory": _INVENTORY,
            "orders": """\
                import fakeapp
                from fakeapp import inventory
                value = getattr(fakeapp, "gone", inventory)._secret
            """,
        },
        extra_files={"__init__.py": root},
    )
    assert import_module("fakeapp.orders").value == 42
    _check(tmp_path, "no-internal-imports", [3])


def test_nested_default_expression_is_eager_even_when_outer_attribute_exists(
    make_fake_app, tmp_path: Path
) -> None:
    make_fake_app(
        {
            "inventory": _INVENTORY,
            "orders": """\
                import fakeapp
                from fakeapp import inventory
                value = getattr(fakeapp, "gone", getattr(fakeapp, "missing", inventory)._secret)
            """,
        },
        extra_files={"__init__.py": "gone = 88"},
    )
    assert import_module("fakeapp.orders").value == 88
    _check(tmp_path, "no-internal-imports", [3])


@pytest.mark.parametrize("rhs", ["inventory", 'getattr(fakeapp, "gone", inventory)'])
@pytest.mark.parametrize("target", ["x", "y"])
def test_each_chained_assignment_retains_the_import(
    make_fake_app, tmp_path: Path, rhs: str, target: str
) -> None:
    make_fake_app(
        {
            "inventory": _INVENTORY,
            "orders": f"""\
                import fakeapp
                from fakeapp import inventory
                x = y = {rhs}
                value = {target}._secret
            """,
        }
    )
    assert import_module("fakeapp.orders").value == 42
    _check(tmp_path, "no-internal-imports", [4])


def test_shadowed_runtime_read_only_warns_at_strict_startup(make_fake_app) -> None:
    pkg = make_fake_app(
        {
            "inventory": _INVENTORY,
            "orders": """\
                from fakeapp.inventory import Item
                def unrelated(Item): return Item
                x: Item
            """,
        }
    )
    modules = [ModuleInfo(name, f"{pkg}.{name}") for name in ("orders", "inventory")]
    (warning,) = verifier.modulith_verify_module(modules[0], modules)
    assert (warning.rule, warning.location) == ("use-contracts", "fakeapp/orders/__init__.py:1")
    assert not verifier.refuses_start(warning)
    _runtime.configure(package=pkg, strict_boundaries=True)
    _runtime.ensure_bootstrapped()


@pytest.mark.parametrize(
    ("use", "separator", "flagged_owner"),
    [
        ("Item()", "\n", "billing"),
        ("Item()", "; ", "billing"),
        ("class Holder: value = Item()", "\n", "billing"),
        ("def handler(value=Item()): pass", "\n", "billing"),
        ("items = [Item() for _ in range(1)]", "\n", "billing"),
        ("items = (Item() for _ in range(1))", "\n", "inventory"),
        ("def handler(): return Item()", "\n", "inventory"),
    ],
)
def test_runtime_read_exempts_only_the_import_it_uses(
    make_fake_app, tmp_path: Path, use: str, separator: str, flagged_owner: str
) -> None:
    source = separator.join(
        ["from fakeapp.inventory import Item", use, "from fakeapp.billing import Item", "x: Item"]
    )
    pkg = make_fake_app({"inventory": _INVENTORY, "billing": _INVENTORY, "orders": source})
    import_module(f"{pkg}.orders")
    modules = [ModuleInfo(name, f"{pkg}.{name}") for name in ("orders", "inventory", "billing")]
    (warning,) = verifier.modulith_verify_module(modules[0], modules)
    flagged_line = 3 if flagged_owner == "billing" and separator == "\n" else 1
    assert (warning.rule, warning.location) == (
        "use-contracts",
        f"fakeapp/orders/__init__.py:{flagged_line}",
    )
    assert not verifier.refuses_start(warning)
    assert audit_codebase(tmp_path / pkg).flagged_imports == {
        ("orders", "inventory"): int(flagged_owner == "inventory"),
        ("orders", "billing"): int(flagged_owner == "billing"),
    }


@pytest.mark.parametrize("second", ["Note", "Item"])
def test_local_imports_with_same_alias_are_independent(
    make_fake_app, tmp_path: Path, second: str
) -> None:
    make_fake_app(
        {
            "inventory": _INVENTORY,
            "orders": f"""\
                def first():
                    from fakeapp.inventory import Item as Model
                    def f(x: Model): pass
                    return f
                def second():
                    from fakeapp.inventory import {second} as Model
                    return Model()
            """,
        }
    )
    _check(tmp_path, "use-contracts", [2], imports=2)


@pytest.mark.parametrize(
    ("use", "flagged"),
    [
        ("Item = Item.__name__", False),
        ("class Holder:\n    Item = Item()", False),
        ("class Holder:\n    Item = str\n    Item = Item()", True),
        ("if False: Item = str\nvalue = Item()", False),
    ],
)
def test_rebinding_after_a_runtime_read_keeps_the_original_import(
    make_fake_app, tmp_path: Path, use: str, flagged: bool
) -> None:
    make_fake_app(
        {"inventory": _INVENTORY, "orders": f"from fakeapp.inventory import Item\n{use}\n"}
    )
    import_module("fakeapp.orders")
    _check(tmp_path, "use-contracts", [1] if flagged else [])


@pytest.mark.parametrize(
    ("provider", "flagged"),
    [
        ("lambda Item: Item", True),
        ("lambda value: Item()", False),
        ("lambda value=Item: value", False),
        ("lambda: [Item for Item in ()]", True),
    ],
)
def test_metadata_loads_resolve_their_own_parameters(
    make_fake_app, tmp_path: Path, provider: str, flagged: bool
) -> None:
    make_fake_app(
        {
            "inventory": _INVENTORY,
            "orders": f"""\
                from fakeapp.inventory import Item
                from typing import Annotated
                from fastapi import Depends
                def handler(item: Annotated[Item, Depends({provider})]): pass
            """,
        }
    )
    _check(tmp_path, "use-contracts", [1] if flagged else [])


@pytest.mark.parametrize("shortcut", [True, False])
def test_dotted_type_imports_in_different_functions_keep_their_binding(
    make_fake_app, tmp_path: Path, shortcut: bool
) -> None:
    make_fake_app(
        {
            "inventory": _INVENTORY,
            "orders": f"""\
                from fastapi import Depends
                def first():
                    from fakeapp import inventory as m
                    def handler(item: m.Item): pass
                    return handler
                def second():
                    from fakeapp import inventory as m
                    {"def handler(item: m.Item = Depends()): pass" if shortcut else "return m.Item()"}
            """,
        }
    )
    _check(tmp_path, "use-contracts", [4], imports=2)


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("child", [False, True])
def test_each_lexical_module_import_owns_its_private_access(
    make_fake_app, tmp_path: Path, reverse: bool, child: bool
) -> None:
    first = dedent("""\
        def first():
            from fakeapp import inventory as m
            return m.models._secret
    """)
    second = dedent(f"""\
        def second():
            import fakeapp.inventory{".models" if child else ""} as m
            return m.{"_hidden" if child else "_secret"}
    """)
    make_fake_app(
        {
            "inventory": "from . import models\n_secret = 23",
            "orders": second + first if reverse else first + second,
        },
        extra_files={"inventory/models.py": "_secret = 12\n_hidden = 23"},
    )
    orders = import_module("fakeapp.orders")
    assert (orders.first(), orders.second()) == (12, 23)
    _check(tmp_path, "no-internal-imports", [3, 6], imports=2)


def test_an_import_binding_the_root_does_not_own_a_siblings_read(
    make_fake_app, tmp_path: Path
) -> None:
    make_fake_app(
        {
            "inventory": _INVENTORY,
            "billing": "def charge(): pass\n_secret = 23",
            "orders": """\
                import fakeapp.inventory
                from fakeapp.billing import charge
                value = fakeapp.billing._secret
            """,
        }
    )
    assert import_module("fakeapp.orders").value == 23
    assert audit_codebase(tmp_path / "fakeapp").flagged_imports == {
        ("orders", "inventory"): 0,
        ("orders", "billing"): 1,
    }
