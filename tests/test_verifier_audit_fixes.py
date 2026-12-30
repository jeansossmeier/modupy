"""Regression tests for the boundary verifier and ``modulith audit``: what
each one reads from disk, and that the two agree on what a module is.

Every behavioral test here failed against the pre-fix code for the reason its
own docstring describes.
"""

from __future__ import annotations

import itertools
import logging
import os
from pathlib import Path
from textwrap import dedent

import pytest
from typer.testing import CliRunner, Result

from modulith import ModuleInfo, Violation
from modulith.audit import audit_codebase
from modulith.builtin import _fastapi, verifier
from modulith.cli import app
from modulith.config import ConfigurationError


def _module(name: str) -> ModuleInfo:
    return ModuleInfo(name=name, package=f"fakeapp.{name}")


def _write(root: Path, rel: str, source: str) -> None:
    target = root / rel
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(dedent(source), encoding="utf-8")


# ---------------------------------------------------------------------------
# The audit reads submodules from the audited tree, not from sys.path
# ---------------------------------------------------------------------------


def test_audit_sees_submodule_imports_of_a_package_that_is_not_importable(
    tmp_path: Path,
) -> None:
    """``from pkg import inventory`` names the submodule only when it is one on
    disk, and the audit looked that up on ``sys.path``: a src-layout package
    the audit process cannot import made both imports below plain attribute
    imports of the root package, and the report read 100/100."""
    package = tmp_path / "src" / "a1shop"
    _write(package, "__init__.py", "")
    _write(package, "inventory/__init__.py", "")
    _write(package, "inventory/stock.py", "def reserve(sku): ...\n")
    _write(package, "billing/__init__.py", "")
    _write(package, "billing/charge.py", "def charge(): ...\n")
    _write(package, "orders/__init__.py", "")
    _write(
        package,
        "orders/service.py",
        """
        from a1shop import inventory
        from .. import billing
        """,
    )

    result = audit_codebase(package)

    assert {(src, tgt) for src, tgt, _c, _s in result.cross_module_imports} == {
        ("orders", "inventory"),
        ("orders", "billing"),
    }
    assert result.readiness_score == 0


# ---------------------------------------------------------------------------
# The audit's modules are the verifier's modules
# ---------------------------------------------------------------------------


def test_audit_does_not_make_root_files_a_module(tmp_path: Path) -> None:
    """Files directly in the application package (``main.py``) belong to no
    module, so the verifier never checks their imports. The audit made them a
    module named after the package: the quickstart verified clean but audited
    60/100, told to turn ``main.py``'s router imports into events."""
    root = tmp_path / "myapp"
    _write(root, "__init__.py", "")
    _write(
        root,
        "main.py",
        """
        from sqlalchemy import Table
        from myapp.orders import router as orders_router
        from myapp.inventory import router as inventory_router

        audit_log = Table("orders")
        """,
    )
    _write(root, "orders/__init__.py", "router = None\n")
    _write(root, "orders/models.py", 'from sqlalchemy import Table\nt = Table("orders")\n')
    _write(root, "inventory/__init__.py", "router = None\n")

    result = audit_codebase(root)

    assert result.cross_module_imports == []
    assert result.shared_tables == []
    assert set(result.proposed_modules) == {"orders", "inventory"}
    assert result.readiness_score == 100
    assert result.score_applicable


def test_audit_and_verify_both_leave_out_a_test_suite_inside_a_module(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Test code may reach across module boundaries, wherever it lives. The two
    commands disagreed: ``verify`` reported a colocated test's imports, which
    the audit never listed."""
    root = tmp_path / "myapp"
    _write(root, "__init__.py", "")
    _write(root, "orders/__init__.py", "")
    _write(root, "orders/tests/test_orders.py", "from myapp.inventory import _reserved\n")
    _write(root, "inventory/__init__.py", "_reserved = 1\n")
    _write(root, "tests/test_app.py", "from myapp.inventory import _reserved\n")

    result = audit_codebase(root)

    assert result.cross_module_imports == []
    assert "tests" not in result.proposed_modules
    monkeypatch.syspath_prepend(str(tmp_path))
    modules = [ModuleInfo(name, f"myapp.{name}") for name in ("orders", "inventory")]
    assert verifier.modulith_verify_module(modules[0], modules) == []


@pytest.mark.parametrize("name", ["tests", "test"])
def test_audit_skips_a_tests_package_in_the_application(tmp_path: Path, name: str) -> None:
    """A ``myapp/tests/`` package is test code, not a module, and discovery
    does not make it one. The audit proposed it as a module and listed its
    imports of the modules' API as patterns that "should become events": the
    quickstart with its tests moved there verified clean but audited 60/100."""
    root = tmp_path / "myapp"
    _write(root, "__init__.py", "")
    _write(root, "orders/__init__.py", "def place(): ...\n")
    _write(root, "inventory/__init__.py", "")
    _write(root, f"{name}/__init__.py", "")
    _write(root, f"{name}/test_app.py", "from myapp.orders import place\n")

    result = audit_codebase(root)

    assert set(result.proposed_modules) == {"orders", "inventory"}
    assert result.cross_module_imports == []


@pytest.mark.parametrize("package_root", [True, False])
@pytest.mark.parametrize(
    ("path", "source"),
    [
        ("_manifest.py", ""),
        ("api.py", "from fastapi import APIRouter\nrouter = APIRouter()\n"),
        ("handlers.py", "@listener\ndef on_run(event): ...\n"),
    ],
)
def test_audit_includes_a_production_tests_package(
    tmp_path: Path, path: str, source: str, package_root: bool
) -> None:
    from modulith.audit import find_audit_root

    root = tmp_path / "shop"
    if package_root:
        _write(root, "__init__.py", "")
    _write(root, "orders/__init__.py", "_store = {}\n")
    _write(root, "tests/__init__.py", "from ..orders import _store\n")
    _write(root, "tests/test_runs.py", "")
    _write(root, f"tests/{path}", source)

    assert find_audit_root(root) == root
    result = audit_codebase(root)

    assert set(result.proposed_modules) == {"orders", "tests"}
    assert result.flagged_imports == {("tests", "orders"): 1}


def test_nested_test_listeners_are_not_application_modules(make_fake_app, tmp_path: Path) -> None:
    from modulith.builtin.discovery import modulith_discover_modules

    pkg = make_fake_app(
        {"orders": "_store = {}\n", "shipping": ""},
        extra_files={
            "shipping/tests/__init__.py": "",
            "shipping/tests/test_ship.py": "",
            "shipping/tests/fakes.py": """
                from fakeapp.orders import _store
                from modulith import listener
                @listener
                async def record(event: object): ...
            """,
        },
    )
    modules = modulith_discover_modules(pkg)
    assert [module.name for module in modules] == ["orders", "shipping"]
    assert not verifier.modulith_verify_module(modules[1], modules)
    assert not audit_codebase(tmp_path / pkg).flagged_imports


@pytest.mark.parametrize(
    "registration",
    [
        "from modulith import listener as on\n@on\nasync def handle(event: Run): ...\n",
        "from fastapi import APIRouter as Router\nrouter = Router()\n",
        "if __name__:\n    from modulith import listener as on\n"
        "    @on\n    async def handle(event: Run): ...\n",
        "from fastapi import APIRouter as Router\n"
        "try:\n    if __name__:\n        router = Router()\nfinally:\n    pass\n",
        "from modulith import listener\nasync def handle(event: Run): ...\n"
        "if __name__:\n    listener(handle)\n",
    ],
)
def test_production_tests_package_with_aliased_registration(
    make_fake_app, tmp_path: Path, registration: str
) -> None:
    from modulith.builtin.discovery import _import_failures, modulith_discover_modules

    pkg = make_fake_app(
        {
            "orders": "_store = {}\n",
            "tests": "from ..orders import _store\nclass Run: ...\n" + registration,
        },
        extra_files={
            "tests/test_business.py": "from ..orders import _store\n",
            "tests/conftest.py": "from ..orders import _store\n",
            "tests/unit/handler_test.py": "from ...orders import _store\n",
        },
    )

    modules = modulith_discover_modules(pkg)
    assert [m.name for m in modules] == ["orders", "tests"]
    assert not _import_failures
    violations = verifier.modulith_verify_module(modules[1], modules)
    assert [(v.rule, v.location) for v in violations] == [
        ("no-internal-imports", "fakeapp/tests/__init__.py:1")
    ]
    assert audit_codebase(tmp_path / pkg).flagged_imports == {("tests", "orders"): 1}


def test_inactive_test_registrations_do_not_make_a_production_package(
    make_fake_app, tmp_path: Path
) -> None:
    from modulith.builtin.discovery import modulith_discover_modules

    pkg = make_fake_app(
        {
            "orders": "",
            "tests": """
                from typing import TYPE_CHECKING as checking
                if checking:
                    router = APIRouter()
                def fixture():
                    @listener
                    def capture(event): ...
                raise AssertionError("test helpers must not be imported")
            """,
        },
        extra_files={
            "tests/test_business.py": "if True:\n    router = APIRouter()\n",
            "tests/tests/test_fixtures.py": "",
            "tests/tests/helpers.py": "if True:\n    router = APIRouter()\n",
        },
    )
    assert [m.name for m in modulith_discover_modules(pkg)] == ["orders"]
    assert set(audit_codebase(tmp_path / pkg).proposed_modules) == {"orders"}


def test_audit_cli_warns_when_only_root_files_were_found(tmp_path: Path) -> None:
    """Root files are in no module, so a package of loose files is one module
    candidate itself; the CLI says why the score is withheld."""
    root = tmp_path / "solo"
    _write(root, "__init__.py", "")
    _write(root, "a.py", "from solo.b import thing\n")
    _write(root, "b.py", "thing = 1\n")

    result = CliRunner().invoke(app, ["audit", str(root), "--output", str(tmp_path / "M.md")])

    assert result.exit_code == 0, result.output
    assert "readiness score: n/a" in result.stdout
    assert "only one module candidate (`solo`) was found" in result.stderr


# ---------------------------------------------------------------------------
# A file the scan cannot read is a parse-error, never a crash
# ---------------------------------------------------------------------------

_DEEP_EXPRESSION = "x = " + " + ".join(["'a'"] * 1200) + "\n"


def _write_unscannable_files(orders: Path) -> None:
    # A symlink to nowhere, and an Emacs lock file, which is one too.
    (orders / "api.py").symlink_to(orders / "no-such-target")
    (orders / ".#api.py").symlink_to(orders / "no-such-target")
    # Generated code nested deeper than the recursion limit.
    source = "from fakeapp.inventory import _secret\n" + _DEEP_EXPRESSION
    (orders / "generated.py").write_text(source, encoding="utf-8")
    # A directory named like a module; its own files are still scanned.
    _write(orders, "legacy.py/inner.py", "from fakeapp.inventory._internal import Secret\n")


def test_unreadable_files_are_parse_errors_not_crashes(make_fake_app, tmp_path: Path) -> None:
    """The scan caught only SyntaxError, so a ``.py`` it could not read or
    walk crashed ``modulith verify`` (exit 2), the strict_boundaries startup
    check and ``modulith docs`` instead of surfacing as a parse-error."""
    make_fake_app({"orders": "", "inventory": ""})
    orders = tmp_path / "fakeapp" / "orders"
    _write_unscannable_files(orders)
    mods = [_module("orders"), _module("inventory")]

    violations = verifier.modulith_verify_module(mods[0], mods)

    assert sorted((v.rule, v.location) for v in violations) == [
        ("no-internal-imports", "fakeapp/orders/generated.py:1"),
        ("no-internal-imports", "fakeapp/orders/legacy.py/inner.py:1"),
        ("parse-error", "fakeapp/orders/api.py"),
        ("use-contracts", "fakeapp/orders/legacy.py/inner.py:1"),
    ]
    (message,) = [v.message for v in violations if v.rule == "parse-error"]
    assert message == (
        "fakeapp/orders/api.py could not be read: No such file or directory "
        "— no other rule saw its imports."
    )
    assert verifier.detect_cycles(mods) == []
    assert verifier._collect_table_refs(mods[0]) == []


@pytest.mark.skipif(os.name == "nt" or os.geteuid() == 0, reason="permissions are not enforced")
def test_a_file_without_read_permission_is_a_parse_error(make_fake_app, tmp_path: Path) -> None:
    make_fake_app({"orders": ""})
    secret = tmp_path / "fakeapp" / "orders" / "secret.py"
    secret.write_text("x = 1\n", encoding="utf-8")
    secret.chmod(0)

    violations = verifier.modulith_verify_module(_module("orders"), [_module("orders")])

    assert [v.message for v in violations] == [
        "fakeapp/orders/secret.py could not be read: Permission denied "
        "— no other rule saw its imports."
    ]


def test_strict_boundaries_reports_an_unreadable_file_as_a_violation(
    make_fake_app, tmp_path: Path
) -> None:
    from modulith.runtime import _runtime

    make_fake_app({"orders": ""})
    (tmp_path / "fakeapp" / "orders" / "api.py").symlink_to(tmp_path / "no-such-target")

    _runtime.configure(package="fakeapp", strict_boundaries=True)
    with pytest.raises(ConfigurationError, match="parse-error"):
        _runtime.ensure_bootstrapped()


def test_docs_does_not_blame_the_output_directory_for_an_unreadable_source(
    make_fake_app, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    make_fake_app({"orders": "", "inventory": ""})
    _write_unscannable_files(tmp_path / "fakeapp" / "orders")
    out = tmp_path / "generated-docs"

    result = CliRunner().invoke(app, ["docs", "--output-dir", str(out)])

    assert result.exit_code == 0, result.output
    assert (out / "modules" / "orders.md").is_file()


def test_audit_reads_a_file_nested_past_the_recursion_limit(tmp_path: Path) -> None:
    root = tmp_path / "myapp"
    _write(root, "__init__.py", "")
    _write(root, "orders/__init__.py", "")
    _write(root, "orders/service.py", "from myapp.inventory import reserve\n")
    source = "from myapp.inventory import reserve\n" + _DEEP_EXPRESSION
    (root / "orders" / "generated.py").write_text(source, encoding="utf-8")
    _write(root, "orders/legacy.py/inner.py", "x = 1\n")
    _write(root, "inventory/__init__.py", "def reserve(): ...\n")

    result = audit_codebase(root)

    assert result.parse_failures == []
    assert [(src, tgt, count) for src, tgt, count, _s in result.cross_module_imports] == [
        ("orders", "inventory", 2)
    ]


def test_source_too_complex_for_the_parser_is_a_parse_failure_everywhere(
    make_fake_app, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """ast.parse() itself raises RecursionError on a very long generated chain
    and MemoryError on very deep nesting. Only SyntaxError and OSError were
    caught around it, so verify, audit, docs and doctor crashed on such a file."""
    from modulith import configure
    from modulith.doctor import run_doctor
    from modulith.runtime import _runtime

    make_fake_app({"orders": "", "inventory": ""})
    root = tmp_path / "fakeapp"
    (root / "orders" / "chain.py").write_text(
        "x = " + " + ".join(["1"] * 100_000) + "\n", encoding="utf-8"
    )
    (root / "orders" / "nested.py").write_text("x = " + "-" * 100_000 + "1\n", encoding="utf-8")
    mods = [_module("orders"), _module("inventory")]

    violations = verifier.modulith_verify_module(mods[0], mods)

    assert sorted(v.message.partition(": ")[0] for v in violations) == [
        "fakeapp/orders/chain.py could not be parsed",
        "fakeapp/orders/nested.py could not be parsed",
    ]
    assert audit_codebase(root).parse_failures == [
        root / "orders" / "chain.py",
        root / "orders" / "nested.py",
    ]
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    out = tmp_path / "generated-docs"
    docs = CliRunner().invoke(app, ["docs", "--output-dir", str(out)])
    assert docs.exit_code == 0, docs.output
    _runtime._reset_for_testing()
    configure(package="fakeapp")
    boundary = next(c for c in run_doctor().checks if c.name == "boundary health")
    assert boundary.status == "error"


# ---------------------------------------------------------------------------
# A contracts module discovery skips is still a sink in the dependency graph
# ---------------------------------------------------------------------------


def _verify(monkeypatch: pytest.MonkeyPatch) -> Result:
    monkeypatch.setenv("MODULITH_PACKAGE", "fakeapp")
    return CliRunner().invoke(app, ["verify"])


def test_single_file_contracts_is_a_sink(make_fake_app, monkeypatch: pytest.MonkeyPatch) -> None:
    """Discovery makes modules of packages only, so a ``contracts.py`` file,
    a shape ``modulith extract`` supports, was never checked: importing a
    module from it passed clean, while the same import in
    ``contracts/events.py`` broke contracts-is-sink and made a cycle."""
    make_fake_app(
        {"orders": "from fakeapp.contracts import OrderPlaced\n\ndef is_fulfilled(): ...\n"},
        extra_files={
            "contracts.py": """
                class OrderPlaced: ...

                def fulfilled():
                    from fakeapp.orders import is_fulfilled

                    return is_fulfilled()
            """
        },
    )

    result = _verify(monkeypatch)

    assert result.exit_code == 1, result.output
    assert "contracts-is-sink: contracts imports from orders" in result.output
    assert "(fakeapp/contracts.py:5)" in result.output
    assert "cyclic dependency among modules: contracts, orders" in result.output


def test_namespace_contracts_directory_is_a_sink(
    make_fake_app, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A contracts directory without ``__init__.py`` is skipped by discovery
    the same way."""
    make_fake_app(
        {"orders": "def is_fulfilled(): ...\n"},
        extra_files={"contracts/events.py": "from fakeapp.orders import is_fulfilled\n"},
    )

    result = _verify(monkeypatch)

    assert result.exit_code == 1, result.output
    assert "(fakeapp/contracts/events.py:1)" in result.output


def test_single_file_contracts_importing_nothing_verifies_clean(
    make_fake_app, monkeypatch: pytest.MonkeyPatch
) -> None:
    make_fake_app(
        {"orders": "from fakeapp.contracts import OrderPlaced\n"},
        extra_files={"contracts.py": "class OrderPlaced: ...\n"},
    )

    result = _verify(monkeypatch)

    assert result.exit_code == 0, result.output


# ---------------------------------------------------------------------------
# Reaching a sibling through an attribute chain is the import it amounts to
# ---------------------------------------------------------------------------

_INVENTORY_FILES = {
    "inventory/_internal/__init__.py": "def secret(): ...\n",
    "inventory/models.py": "class Item: ...\n_hidden = 1\n",
}


def _orders_violations(
    make_fake_app, orders: str, *, deny_all: bool = False, extra_files: dict[str, str] | None = None
) -> list[Violation]:
    """The violations in ``orders``, beside *extra_files*; *deny_all* declares
    ``declared_dependencies=()`` for it."""
    from modulith import manifest as manifest_module
    from modulith.manifest import Manifest

    manifest_module._reset_for_testing()
    make_fake_app(
        {"orders": orders, "inventory": "def reserve(): ...\n"},
        extra_files={**_INVENTORY_FILES, **(extra_files or {})},
    )
    if deny_all:
        manifest_module._manifests["fakeapp.orders"] = Manifest(
            package="fakeapp.orders", declared_dependencies=()
        )
    try:
        mods = [_module("orders"), _module("inventory")]
        violations = verifier.modulith_verify_module(mods[0], mods)
    finally:
        manifest_module._reset_for_testing()
    return violations


def _flagged_types(violations: list[Violation]) -> str:
    """The types *violations*, one each, say ``orders`` must not import: ``"Item, Note"``."""
    messages = [v.message.split(" from inventory. Shared types")[0] for v in violations]
    assert all(message.startswith("orders imports type(s) ") for message in messages), messages
    return ", ".join(message.removeprefix("orders imports type(s) ") for message in messages)


def _verify_orders(make_fake_app, orders: str, *, deny_all: bool = False) -> list[tuple[str, str]]:
    """``(rule, line)`` of each violation in ``orders``."""
    violations = _orders_violations(make_fake_app, orders, deny_all=deny_all)
    return sorted((v.rule, (v.location or "").rsplit(":", 1)[-1]) for v in violations)


def test_attribute_walk_from_the_root_package_breaks_the_rules(make_fake_app) -> None:
    """``import fakeapp`` names no module, and the chain below it was never
    read: reaching ``fakeapp.inventory._internal`` that way passed every rule
    the ``import fakeapp.inventory._internal`` spelling breaks."""
    found = _verify_orders(
        make_fake_app,
        """
        import fakeapp

        def place():
            return fakeapp.inventory._internal.secret()
        """,
        deny_all=True,
    )

    assert found == [("no-internal-imports", "5"), ("undeclared-dependency", "5")]


def test_attribute_walk_from_the_root_package_is_a_dependency_edge(make_fake_app) -> None:
    make_fake_app(
        {
            "orders": "import fakeapp\n\ndef place():\n    return fakeapp.inventory.reserve()\n",
            "inventory": "from fakeapp.orders import place\n\ndef reserve(): ...\n",
        }
    )

    violations = verifier.detect_cycles([_module("orders"), _module("inventory")])

    assert [v.rule for v in violations] == ["no-cyclic-dependency"]


def test_use_of_a_type_checking_module_import_is_not_a_cycle(make_fake_app) -> None:
    """A name only an ``if TYPE_CHECKING:`` import binds does not exist at
    runtime, so an annotation through it is type-only too. Its use took
    ``type_only`` from where the chain sat, outside the guard, and made a
    runtime edge: the sanctioned cycle-breaking idiom became a cycle."""
    make_fake_app(
        {
            "orders": """
            from __future__ import annotations
            from typing import TYPE_CHECKING

            if TYPE_CHECKING:
                import fakeapp.inventory.models
                from fakeapp import inventory

            def describe(stock: inventory.Stock) -> str: ...

            def label(item: fakeapp.inventory.models.Item) -> str: ...
            """,
            "inventory": "from fakeapp.orders import describe\n\nclass Stock: ...\n",
        },
        extra_files=_INVENTORY_FILES,
    )

    assert verifier.detect_cycles([_module("orders"), _module("inventory")]) == []


def test_a_type_checking_import_does_not_hide_a_runtime_use(make_fake_app) -> None:
    """A use adds only what the file's imports do not name, and that counted
    ``if TYPE_CHECKING:`` imports too: under the guard, ``from fakeapp import
    inventory`` (or ``import fakeapp.inventory.models``) left the runtime
    ``fakeapp.inventory.reserve()`` without a runtime record, so the cycle and
    the own-process import went unseen and extract left ``inventory`` out."""
    from modulith.runtime import _runtime

    make_fake_app(
        {
            "orders": """
            from typing import TYPE_CHECKING

            import fakeapp

            if TYPE_CHECKING:
                import fakeapp.inventory.models
                from fakeapp import inventory

            def place():
                fakeapp.inventory.reserve()
                return fakeapp.inventory.models.Item()
            """,
            "inventory": "from fakeapp.orders import place\n\ndef reserve(): ...\n",
        },
        extra_files=_INVENTORY_FILES,
    )
    _runtime.configure(package="fakeapp", own_process=["inventory"], auto_discover=False)
    _runtime.ensure_bootstrapped()
    mods = [_module("orders"), _module("inventory")]

    runtime = {
        (r.target_module, r.line) for r in verifier._collect_imports(mods[0]) if not r.type_only
    }
    warned = [
        v.location
        for v in verifier.modulith_verify_module(mods[0], mods)
        if v.rule == "own-process-import"
    ]

    assert {("fakeapp.inventory", 11), ("fakeapp.inventory.models", 12)} <= runtime
    assert warned == ["fakeapp/orders/__init__.py:11", "fakeapp/orders/__init__.py:12"]
    assert [v.rule for v in verifier.detect_cycles(mods)] == ["no-cyclic-dependency"]


def test_a_type_checking_import_of_a_name_does_not_hide_its_runtime_use(make_fake_app) -> None:
    """``if TYPE_CHECKING: from fakeapp.inventory.models import _hidden`` named
    the private name, so the runtime reach ``fakeapp.inventory.models._hidden``
    below it added no record: only the guarded import was reported."""
    found = _verify_orders(
        make_fake_app,
        """
        from typing import TYPE_CHECKING

        import fakeapp.inventory.models

        if TYPE_CHECKING:
            from fakeapp.inventory.models import _hidden

        def place():
            return fakeapp.inventory.models._hidden
        """,
    )

    assert found == [("no-internal-imports", "10"), ("no-internal-imports", "7")]


def test_a_type_checking_import_of_a_private_module_does_not_hide_its_runtime_use(
    make_fake_app,
) -> None:
    """``if TYPE_CHECKING: import fakeapp.inventory._internal`` made the
    runtime chain ``fakeapp.inventory._internal.secret`` read as a use of that
    module, whose import was already reported, so the chain added no record."""
    found = _verify_orders(
        make_fake_app,
        """
        from typing import TYPE_CHECKING

        import fakeapp

        if TYPE_CHECKING:
            import fakeapp.inventory._internal

        def place():
            return fakeapp.inventory._internal.secret()
        """,
    )

    assert found == [("no-internal-imports", "10"), ("no-internal-imports", "7")]


def test_a_type_checking_import_in_a_class_body_does_not_hide_its_runtime_use(
    make_fake_app,
) -> None:
    """A class body reads a name its own code never bound from the module, so
    a guarded import in the body made the runtime reach below it type-only."""
    found = _verify_orders(
        make_fake_app,
        """
        from typing import TYPE_CHECKING

        import fakeapp

        class Orders:
            if TYPE_CHECKING:
                import fakeapp.inventory._internal

            secret = fakeapp.inventory._internal.secret
        """,
    )

    assert found == [("no-internal-imports", "10"), ("no-internal-imports", "8")]


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        pytest.param(
            """
            from typing import TYPE_CHECKING

            import fakeapp

            def build(fakeapp):
                class Orders:
                    if TYPE_CHECKING:
                        import fakeapp.inventory._internal

                    secret = fakeapp.inventory._internal.secret
            """,
            ["11", "9"],
            id="the-module-binds-it",
        ),
        pytest.param(
            """
            from typing import TYPE_CHECKING

            def build():
                import fakeapp

                class Orders:
                    if TYPE_CHECKING:
                        import fakeapp.inventory._internal

                    secret = fakeapp.inventory._internal.secret
            """,
            ["9"],
            id="only-the-function-binds-it",
        ),
    ],
)
def test_a_class_body_in_a_function_reads_the_modules_binding_not_the_functions(
    make_fake_app, source: str, expected: list[str]
) -> None:
    """A name a class body binds, if only under ``if TYPE_CHECKING:``, is read
    from the module at runtime, never from an enclosing function (where only
    the function binds it, the read raises NameError)."""
    found = _verify_orders(make_fake_app, source)

    assert sorted(found) == [("no-internal-imports", line) for line in expected]


def test_a_global_name_reads_the_modules_binding_past_an_enclosing_function(
    make_fake_app,
) -> None:
    """``global`` makes a nested function read the module's ``fakeapp``, not
    the parameter of the function around it."""
    found = _verify_orders(
        make_fake_app,
        """
        import fakeapp

        def build(fakeapp):
            def inner():
                global fakeapp
                return fakeapp.inventory._internal.secret

            return inner
        """,
    )

    assert found == [("no-internal-imports", "7")]


def test_private_attribute_of_an_imported_module_is_an_internal_import(make_fake_app) -> None:
    found = _verify_orders(
        make_fake_app,
        """
        from fakeapp.inventory import models
        from fakeapp import inventory

        a = models._hidden
        b = inventory._internal.secret
        c = models.__name__
        """,
    )

    assert found == [("no-internal-imports", "5"), ("no-internal-imports", "6")]


def test_a_dunder_name_is_not_private(make_fake_app) -> None:
    """``__version__`` follows the dunder convention, not the private one, but
    any ``_``-prefixed imported name or path segment counted as private."""
    violations = _orders_violations(
        make_fake_app,
        """
        from fakeapp.inventory import __version__
        import fakeapp.inventory.__main__
        from fakeapp.inventory import __author__, _hidden
        """,
    )

    assert [(v.rule, v.location) for v in violations] == [
        ("no-internal-imports", "fakeapp/orders/__init__.py:4")
    ]
    assert "imports _hidden from inventory" in violations[0].message


def test_attribute_uses_do_not_repeat_the_import_violation(make_fake_app) -> None:
    """A use reports only what its file's imports do not, and once: one
    undeclared dependency per import, not one per call; one private reach and
    one annotation-only type per name, not one per use; and nothing for a use
    of the private module an import already reported."""
    found = _verify_orders(
        make_fake_app,
        """
        import fakeapp.inventory
        import fakeapp.inventory._internal
        from fakeapp.inventory import models

        fakeapp.inventory.reserve()
        fakeapp.inventory.reserve()
        fakeapp.inventory._internal.secret()
        item = models.Item()
        a = models._hidden
        b = models._hidden

        def one(x: models.Stock) -> models.Stock: ...

        def two(y: models.Stock) -> None: ...
        """,
        deny_all=True,
    )

    assert found == [
        ("no-internal-imports", "10"),
        ("no-internal-imports", "3"),
        ("undeclared-dependency", "2"),
        ("undeclared-dependency", "3"),
        ("undeclared-dependency", "4"),
        ("use-contracts", "13"),
    ]


def test_a_local_name_that_reuses_an_imported_module_name_is_not_the_module(
    make_fake_app,
) -> None:
    """Names were resolved per file, so a parameter, comprehension or loop
    variable, assignment, lambda argument or ``as`` target that reuses an
    imported module's name was read as the module: ``inventory._cache`` on a
    ``dict`` parameter became a reach into a sibling's private package."""
    found = _verify_orders(
        make_fake_app,
        """
        import fakeapp.inventory.models as m
        from fakeapp import inventory

        keys = [m._key for m in []]


        def param(inventory: dict):
            return inventory._cache


        def assigned(get):
            inventory = get()
            return inventory._cache, (lambda m: m._key)


        def loop(rows):
            for m in rows:
                m._key


        def with_as():
            with open("x") as inventory:
                return inventory._buffer


        def except_as():
            try:
                pass
            except Exception as inventory:
                return inventory._traceback


        def still_the_module():
            def inner():
                return inventory._internal.secret()

            return inner
        """,
    )

    assert found == [("no-internal-imports", "36")]


def test_a_name_that_may_still_be_the_module_is_the_module(make_fake_app) -> None:
    """A name a scope bound to a module and to anything else was never read as
    the module, so a reach went unreported after an ``except ImportError:``
    fallback, after a module-level loop that may not run, and from a function
    after another one's ``global`` lazy import. Inside the block of a loop,
    ``with``, ``except`` or ``case`` target, the name is that target."""
    found = _verify_orders(
        make_fake_app,
        """
        try:
            from fakeapp import inventory
        except ImportError:
            inventory = None

        inventory._after_fallback

        for inventory in []:
            inventory._loop_variable

        inventory._after_loop

        with open(__file__) as inventory:
            inventory._file

        try:
            pass
        except Exception as inventory:
            inventory._error

        match None:
            case [inventory]:
                inventory._capture

        stock = None


        def load():
            global stock
            from fakeapp import inventory as stock


        def use():
            return stock._after_global_import
        """,
    )

    assert found == [
        ("no-internal-imports", "12"),
        ("no-internal-imports", "35"),
        ("no-internal-imports", "7"),
    ]


def test_walrus_in_a_comprehension_and_match_captures_are_not_the_module(make_fake_app) -> None:
    """``:=`` in a comprehension binds in the enclosing function and a ``case``
    pattern binds its captures, as Python resolves them, but neither was
    seen: a later ``inventory._x`` in the function was read as the module."""
    found = _verify_orders(
        make_fake_app,
        """
        from fakeapp import inventory


        def walrus(rows):
            [row for row in rows if (inventory := row)]
            return inventory._row


        def capture(value):
            match value:
                case {"inventory": inventory}:
                    pass
                case [*inventory]:
                    pass
                case {**inventory}:
                    pass
            return inventory._value
        """,
    )

    assert found == []


def test_a_module_alias_or_getattr_reaches_the_module(make_fake_app) -> None:
    """``stock = fakeapp.inventory`` then ``stock._internal`` reached the
    private package unseen, and ``getattr(fakeapp, "inventory")`` hid the
    whole chain. An alias of anything but a module is not one."""
    found = _verify_orders(
        make_fake_app,
        """
        import fakeapp

        stock = fakeapp.inventory


        def module_alias():
            return stock._internal.secret()


        def local_alias():
            inv = fakeapp.inventory
            return inv._internal.secret()


        def dynamic():
            return getattr(fakeapp, "inventory")._internal.secret()


        def not_a_module():
            reserve = fakeapp.inventory.reserve
            return reserve._cache
        """,
        deny_all=True,
    )

    assert found == [
        ("no-internal-imports", "13"),
        ("no-internal-imports", "17"),
        ("no-internal-imports", "8"),
        ("undeclared-dependency", "4"),
    ]


def test_getattr_with_a_default_reaches_a_sibling_and_follows_aliases(make_fake_app) -> None:
    found = _verify_orders(
        make_fake_app,
        """
        import fakeapp
        stock = getattr(fakeapp, "inventory", None)
        value = stock._cache
        """,
        deny_all=True,
    )

    assert found == [("no-internal-imports", "4"), ("undeclared-dependency", "3")]


@pytest.mark.parametrize("present", [False, True])
def test_getattr_follows_a_module_default_only_for_a_missing_attribute(
    make_fake_app, present: bool
) -> None:
    violations = _orders_violations(
        make_fake_app,
        """
        import fakeapp
        from fakeapp import inventory
        stock = getattr(fakeapp, "stock", inventory)
        value = stock._private
        """,
        extra_files={"__init__.py": "stock = object()\n" if present else ""},
    )

    expected = [] if present else [("no-internal-imports", "fakeapp/orders/__init__.py:5")]
    assert [(v.rule, v.location) for v in violations] == expected


@pytest.mark.parametrize(
    "access",
    [
        'getattr(fakeapp, "gone", inventory)._private',
        'getattr(fakeapp, "gone", inventory).models._hidden',
        'getattr(getattr(fakeapp, "gone", inventory), "_private")',
        'getattr(fakeapp, "gone", fakeapp.inventory)._private',
        'stock: object = getattr(fakeapp, "gone", inventory)\nstock._private',
        'stock = getattr(fakeapp, "gone", inventory).models\nstock._hidden',
    ],
)
@pytest.mark.parametrize("present", [False, True])
def test_getattr_fallback_retains_the_remaining_path(
    make_fake_app, tmp_path: Path, access: str, present: bool
) -> None:
    violations = _orders_violations(
        make_fake_app,
        "import fakeapp\nfrom fakeapp import inventory\n" + access,
        extra_files={"__init__.py": "gone = object()\n" if present else ""},
    )
    assert [v.rule for v in violations] == ([] if present else ["no-internal-imports"])
    assert not any(verifier.refuses_start(v) for v in violations)
    result = audit_codebase(tmp_path / "fakeapp")
    assert result.flagged_imports == {("orders", "inventory"): int(not present)}


def test_annotated_module_alias_preserves_private_uses(make_fake_app) -> None:
    found = _verify_orders(
        make_fake_app,
        """
        from fakeapp import inventory
        stock: object = inventory
        stock._private
        """,
    )
    assert found == [("no-internal-imports", "4")]


def test_nested_getattr_defaults_are_scanned_as_separate_expressions(make_fake_app) -> None:
    found = _verify_orders(
        make_fake_app,
        """
        import fakeapp
        value = getattr(
            getattr(fakeapp, "inventory", fakeapp.inventory._fallback),
            "models",
            fakeapp.inventory._other,
        )._hidden
        """,
    )

    assert found == [("no-internal-imports", line) for line in ("3", "4", "6")]


def test_a_shadowed_getattr_with_a_default_only_reads_its_arguments(make_fake_app) -> None:
    found = _verify_orders(
        make_fake_app,
        """
        import fakeapp
        def f(getattr):
            stock = getattr(fakeapp, "inventory", None)
            return stock._cache

        def g(getattr):
            return getattr(fakeapp, "inventory", fakeapp.inventory._fallback)._cache

        def h(getattr):
            return getattr(fakeapp, "gone", fakeapp.inventory)._cache
        """,
        deny_all=True,
    )

    assert found == [("no-internal-imports", "8"), ("undeclared-dependency", "8")]


def test_a_class_getattr_loads_at_runtime_is_not_a_type_import(make_fake_app) -> None:
    found = _verify_orders(
        make_fake_app,
        """
        from fakeapp.inventory import models

        item = getattr(models, "Item")()

        def f(stock: models.Stock) -> None: ...
        """,
    )

    assert found == [("use-contracts", "6")]


@pytest.mark.parametrize(
    ("statement", "name"),
    [
        ("from fakeapp import inventory", "inventory"),
        ("import fakeapp.inventory as stock", "stock"),
        ("import fakeapp", "fakeapp.inventory"),
    ],
)
def test_audit_flags_an_import_once_for_all_its_attribute_uses(
    make_fake_app, tmp_path: Path, statement: str, name: str
) -> None:
    violations = _orders_violations(
        make_fake_app,
        f"""
        {statement}
        cache = {name}._store
        def f(item: {name}.Purchase): ...
        """,
    )
    assert sorted(v.rule for v in violations) == ["no-internal-imports", "use-contracts"]

    result = audit_codebase(tmp_path / "fakeapp")

    assert [edge[:3] for edge in result.cross_module_imports] == [("orders", "inventory", 1)]
    assert result.flagged_imports == {("orders", "inventory"): 1}


def test_audit_preserves_each_module_binding_and_its_uses(make_fake_app, tmp_path: Path) -> None:
    _orders_violations(
        make_fake_app,
        """
        import fakeapp.inventory as first
        from fakeapp import inventory as second
        from fakeapp.inventory import reserve
        cache = first._store
        def f(item: second.models.Item): ...
        """,
    )

    result = audit_codebase(tmp_path / "fakeapp")

    assert [edge[:3] for edge in result.cross_module_imports] == [("orders", "inventory", 3)]
    assert result.flagged_imports == {("orders", "inventory"): 2}


@pytest.mark.parametrize("alias", ["stock", "other"])
@pytest.mark.parametrize("private", ["_store", "_cache"])
def test_audit_counts_each_lexical_import_site(
    make_fake_app, tmp_path: Path, alias: str, private: str
) -> None:
    violations = _orders_violations(
        make_fake_app,
        f"""
        def first():
            import fakeapp.inventory as stock
            return stock._store

        def second():
            from fakeapp import inventory as {alias}
            return {alias}.{private}
        """,
    )
    assert [v.rule for v in violations] == ["no-internal-imports"] * 2
    result = audit_codebase(tmp_path / "fakeapp")
    assert [edge[:3] for edge in result.cross_module_imports] == [("orders", "inventory", 2)]
    assert result.flagged_imports == {("orders", "inventory"): 2}


def test_audit_attributes_an_assignment_to_its_import_binding(
    make_fake_app, tmp_path: Path
) -> None:
    _orders_violations(
        make_fake_app,
        """
        import fakeapp.inventory as first
        import fakeapp.inventory as second
        alias = second
        one = first._store
        two = alias._store
        """,
    )

    result = audit_codebase(tmp_path / "fakeapp")

    assert [edge[:3] for edge in result.cross_module_imports] == [("orders", "inventory", 2)]
    assert result.flagged_imports == {("orders", "inventory"): 2}


def test_audit_keeps_a_use_reached_through_the_root_beside_a_named_import(
    make_fake_app, tmp_path: Path
) -> None:
    _orders_violations(
        make_fake_app,
        """
        import fakeapp
        from fakeapp.inventory import reserve
        cache = fakeapp.inventory._store
        """,
    )

    result = audit_codebase(tmp_path / "fakeapp")

    assert [edge[:3] for edge in result.cross_module_imports] == [("orders", "inventory", 1)]
    assert result.flagged_imports == {("orders", "inventory"): 1}


def test_audit_counts_an_attribute_walk_once(tmp_path: Path) -> None:
    """A chain from the root package reaches a module the import never named,
    so it is a pattern, once per file as ``from myapp.billing import ...``
    would be, however many calls go through it; uses of a module the file
    imports are not new ones."""
    root = tmp_path / "myapp"
    _write(root, "__init__.py", "")
    _write(root, "inventory/__init__.py", "")
    _write(root, "inventory/models.py", "class Item: ...\n")
    _write(root, "billing/__init__.py", "def charge(): ...\ndef refund(): ...\n")
    _write(root, "orders/__init__.py", "")
    _write(
        root,
        "orders/service.py",
        """
        import myapp
        import myapp.inventory.models as m

        def place(item: m.Item) -> m.Item:
            myapp.billing.charge()
            myapp.billing.charge()
            myapp.billing.refund()
            return m.Item()
        """,
    )

    result = audit_codebase(root)

    assert [(src, tgt, count) for src, tgt, count, _s in result.cross_module_imports] == [
        ("orders", "billing", 1),
        ("orders", "inventory", 1),
    ]


# ---------------------------------------------------------------------------
# use-contracts reads the type positions an attribute chain or Annotated uses
# ---------------------------------------------------------------------------


def test_annotation_through_a_module_alias_is_a_type_import(make_fake_app) -> None:
    """``m.Item`` in an annotation is the annotation-only type import rule 4
    exists for, but only ``from ... import Item`` was ever checked."""
    found = _verify_orders(
        make_fake_app,
        """
        import fakeapp.inventory.models as m
        from fakeapp.inventory import models

        def one(item: m.Item) -> None: ...

        def two(item: models.Item) -> None: ...
        """,
    )

    assert found == [("use-contracts", "5"), ("use-contracts", "7")]


def test_string_annotation_through_a_module_is_a_type_import(make_fake_app) -> None:
    """A quoted annotation is the same type import as the unquoted one, but
    only the unquoted form was read. ``Literal`` values and ``Annotated``
    metadata are not types."""
    found = _verify_orders(
        make_fake_app,
        """
        from typing import Annotated, Literal
        from fakeapp.inventory import models

        def one(item: "models.Item") -> None: ...

        def two() -> "list[models.Stock]": ...

        note: "models._Hidden"

        def three(kind: Literal["models.Kind"], meta: Annotated[int, "models.Meta"]) -> None: ...
        """,
    )

    assert found == [("no-internal-imports", "9"), ("use-contracts", "5"), ("use-contracts", "7")]


def test_string_annotation_is_not_a_cycle(make_fake_app) -> None:
    make_fake_app(
        {
            "orders": "from fakeapp import inventory\n\ndef f(x: 'inventory.Stock') -> None: ...\n",
            "inventory": "class Stock: ...\n",
        }
    )
    records = verifier._collect_imports(_module("orders"))

    assert [(r.target_module, r.imported_names, r.type_only) for r in records] == [
        ("fakeapp.inventory", [], False),
        ("fakeapp.inventory", ["Stock"], True),
    ]


def test_annotated_metadata_is_a_runtime_use(make_fake_app) -> None:
    """``Annotated[T, Depends(T)]`` calls ``Depends(T)``: ``T`` is a runtime
    value there, as in ``svc = Depends(T)``. Only a name that appears solely as
    the annotated type stays a type import."""
    violations = _orders_violations(
        make_fake_app,
        """
        from typing import Annotated
        from fakeapp.inventory.models import Item, Stock

        def Depends(dependency): ...

        def handler(svc: Annotated[Item, Depends(Item)]) -> None: ...

        def other(stock: Annotated[Stock, "a note"]) -> None: ...
        """,
    )

    assert [(v.rule, v.location) for v in violations] == [
        ("use-contracts", "fakeapp/orders/__init__.py:3")
    ]
    assert "imports type(s) Stock from inventory" in violations[0].message


def test_fastapi_class_shortcut_is_a_runtime_use(make_fake_app) -> None:
    """With no dependency, ``Depends()`` makes FastAPI call the annotated class,
    as ``Depends(Item)`` does, but only the explicit form was exempt."""
    violations = _orders_violations(
        make_fake_app,
        """
        from typing import Annotated
        from fakeapp.inventory.models import Gadget, Item, Note, Stock
        from fastapi import Depends

        def annotated(item: Annotated[Item, Depends()]) -> None: ...

        def default(stock: Stock = Depends(), *, gadget: Gadget = Depends(use_cache=False)): ...

        def other(note: Annotated[Note, Depends(lambda: None)]) -> None: ...
        """,
    )

    assert [(v.rule, v.location) for v in violations] == [
        ("use-contracts", "fakeapp/orders/__init__.py:3")
    ]
    assert "imports type(s) Note from inventory" in violations[0].message


@pytest.mark.parametrize("typing_module", ["typing", "typing_extensions"])
def test_fastapi_providers_match_the_dependency_graph(make_fake_app, typing_module: str) -> None:
    from importlib import import_module

    from fastapi.dependencies.utils import get_dependant

    violations = _orders_violations(
        make_fake_app,
        f"""
        from {typing_module} import Annotated as A
        from fastapi import Depends, Security
        from fakeapp.inventory.models import Item, Note, Stock, Tool

        def provider(): ...

        options = {{"dependency": provider}}

        def handler(
            item: A[Item, Depends()],
            stock: A[Stock, Security(**options)],
            note: Note = Depends(**options),
            tool: Tool = Depends(dependency=provider),
        ): ...
        """,
        extra_files={
            "inventory/models.py": "class Item: ...\nclass Note: ...\nclass Stock: ...\nclass Tool: ...\n"
        },
    )

    orders = import_module("fakeapp.orders")
    graph = get_dependant(path="/", call=orders.handler)
    assert [dep.call for dep in graph.dependencies] == [orders.Item] + [orders.provider] * 3
    assert _flagged_types(violations) == "Note, Stock, Tool"
    assert _flagged_types([v for v in violations if verifier.refuses_start(v)]) == "Tool"


@pytest.mark.parametrize(
    "alias",
    [
        "import typing\nAnnotated = typing.Annotated",
        "import typing\nt = typing\nAnnotated = t.Annotated",
        "import typing_extensions as t\nA = t.Annotated\nAnnotated: object = A",
        "from .markers import A as Annotated",
    ],
)
def test_assigned_annotated_matches_fastapi_at_strict_startup(make_fake_app, alias: str) -> None:
    from importlib import import_module

    from fastapi.dependencies.utils import get_dependant

    from modulith.runtime import _runtime

    violations = _orders_violations(
        make_fake_app,
        f"{alias}\n"
        "from fastapi import Depends\n"
        "from fakeapp.inventory.models import Item\n"
        "def handler(item: Annotated[Item, Depends()]): ...\n",
        extra_files={"orders/markers.py": "import typing\nA = typing.Annotated\n"},
    )
    orders = import_module("fakeapp.orders")
    graph = get_dependant(path="/", call=orders.handler)
    assert [dep.call for dep in graph.dependencies] == [orders.Item]
    assert not violations
    _runtime.configure(package="fakeapp", strict_boundaries=True)
    _runtime.ensure_bootstrapped()


def test_assigned_annotated_requires_a_unique_binding_and_a_class_dependency(make_fake_app) -> None:
    violations = _orders_violations(
        make_fake_app,
        """
        import typing
        from fastapi import Depends
        from fakeapp.inventory.models import Item, Note, Stock
        A = typing.Annotated
        B = typing.Annotated
        B = tuple
        def handler(item: A[Item, Depends(provider)], stock: B[Stock, Depends()]): ...
        def make(A):
            def handler(note: A[Note, Depends()]): ...
        """,
    )
    assert _flagged_types(violations) == "Item, Note, Stock"


def test_fastapi_follows_an_annotated_reexport_and_literal_keyword_arguments(make_fake_app) -> None:
    violations = _orders_violations(
        make_fake_app,
        """
        from fastapi import Depends
        from fakeapp.inventory.models import Item, Note, Stock
        from .markers import A

        def handler(
            item: A[Item, Depends(**{"use_cache": False})],
            stock: Stock = Depends(**{"dependency": None}),
            note: Note = Depends(**{"dependency": provider}),
        ): ...
        """,
        extra_files={"orders/markers.py": "from typing import Annotated as A\n"},
    )

    assert _flagged_types(violations) == "Note"


@pytest.mark.parametrize(
    ("options", "flagged"),
    [
        ("opts = {'use_cache': False}", ""),
        ("opts: dict = {'dependency': None}", ""),
        ("opts = dict(use_cache=False)", "Item"),
        ("opts = {}\nopts['dependency'] = provider", "Item"),
        ("opts = {}\nopts = {'dependency': provider}", "Item"),
    ],
)
def test_fastapi_keyword_options_preserve_strict_startup(
    make_fake_app, options: str, flagged: str
) -> None:
    from modulith.runtime import _runtime

    violations = _orders_violations(
        make_fake_app,
        "from fastapi import Depends\n"
        "from fakeapp.inventory.models import Item\n"
        "def provider(): ...\n"
        f"{options}\n"
        "def handler(item: Item = Depends(**opts)): ...\n",
    )

    assert _flagged_types(violations) == flagged
    _runtime.configure(package="fakeapp", strict_boundaries=True)
    _runtime.ensure_bootstrapped()


def test_only_fastapi_depends_is_the_class_shortcut(make_fake_app) -> None:
    """Any function named ``Depends`` or ``Security`` exempted the annotated
    type, so an annotation-only import passed when ``Depends`` was the
    file's own function. FastAPI's, under any import spelling, still does."""
    violations = _orders_violations(
        make_fake_app,
        """
        from typing import Annotated

        import fastapi as fa
        from fastapi import Security as Guard
        from fakeapp.inventory.models import Gadget, Item, Stock

        def Depends(): ...

        def local(item: Item = Depends()) -> None: ...

        def module_attribute(stock: Annotated[Stock, fa.Depends()]) -> None: ...

        def aliased(gadget: Gadget = Guard()) -> None: ...
        """,
    )

    assert [(v.rule, v.location) for v in violations] == [
        ("use-contracts", "fakeapp/orders/__init__.py:6")
    ]
    assert "imports type(s) Item from inventory" in violations[0].message


def test_fastapis_own_modules_spell_the_class_shortcut_too(make_fake_app) -> None:
    """``fastapi.params`` defines the ``Depends`` class FastAPI checks for and
    ``fastapi.param_functions`` the function ``fastapi`` re-exports; only the
    package's spelling was exempt."""
    violations = _orders_violations(
        make_fake_app,
        """
        from typing import Annotated

        import fastapi
        import fastapi.params as p
        from fastapi import param_functions
        from fastapi.params import Depends
        from fastapi.param_functions import Security as Guard
        from mylib.params import Depends as Other
        from fakeapp.inventory.models import Gadget, Item, Note, Stock, Tool, Widget

        def one(stock: Annotated[Stock, p.Security()], item: Item = Depends()) -> None: ...

        def two(note: Note = fastapi.params.Depends(), tool: Tool = Guard()) -> None: ...

        def three(gadget: Gadget = param_functions.Depends(), widget: Widget = Other()): ...
        """,
    )

    assert [(v.rule, v.location) for v in violations] == [
        ("use-contracts", "fakeapp/orders/__init__.py:10")
    ]
    assert "imports type(s) Widget from inventory" in violations[0].message


def test_the_class_shortcut_from_a_star_import_with_none_or_a_quoted_type(make_fake_app) -> None:
    """FastAPI's modules define no ``__all__``, so ``from fastapi import *``
    binds ``Depends``; ``Depends(None)`` is ``Depends()``; and FastAPI calls the
    class of an annotation quoted as a whole as it calls an unquoted one."""
    violations = _orders_violations(
        make_fake_app,
        """
        from typing import Annotated

        from fastapi import *
        from fakeapp.inventory.models import Gadget, Item, Note, Stock

        def one(item: Item = Depends(None), stock: Stock = Security(dependency=None)): ...

        def two(note: "Note" = Depends(), *, gadget: "Annotated[Gadget, Depends()]"): ...
        """,
    )

    assert violations == []


def test_a_quoted_class_inside_an_annotation_is_not_fastapis_to_call(make_fake_app) -> None:
    """FastAPI resolves an annotation quoted as a whole, never a quoted part of
    one (``Annotated["Gadget", Depends()]`` fails to register), and an
    ``Annotated`` nested in another type is not its shortcut, so those types
    stay annotation-only."""
    violations = _orders_violations(
        make_fake_app,
        """
        from typing import Annotated, Optional

        from fastapi import Depends
        from fakeapp.inventory.models import Gadget, Item, Note, Stock, Tool

        def one(gadget: Annotated["Gadget", Depends()], item: "Annotated['Item', Depends()]"): ...

        def two(note: Optional[Annotated[Note, Depends()]], stock: Optional["Stock"] = Depends()): ...

        def three(tool: '"Tool"' = Depends()): ...
        """,
    )

    assert _flagged_types(violations) == "Gadget, Item, Note, Stock"


def test_fastapi_calls_the_type_of_a_parameters_last_dependency(make_fake_app) -> None:
    """Python merges an ``Annotated`` in another's first argument, and FastAPI
    takes a parameter's last ``Depends``. It calls only a parameter's type,
    never an ``Optional`` or union."""
    violations = _orders_violations(
        make_fake_app,
        """
        from typing import Annotated, Optional

        from fastapi import Depends
        from fakeapp.inventory.models import Gadget, Item, Note, Stock, Tool, Widget

        def make_item(): ...

        def a(gadget: Annotated[Annotated[Gadget, Depends()], "doc"]): ...

        def b(item: Annotated[Item, Depends(), Depends(make_item)]): ...

        def c(note: Optional[Note] = Depends(), stock: Annotated[Stock | None, Depends()] = None): ...

        def d(tools: list[Tool] = Depends()) -> Annotated[Widget, Depends()]: ...
        """,
    )

    assert _flagged_types(violations) == "Item, Note, Stock, Tool, Widget"


def test_fastapi_refuses_or_skips_a_parameter_whose_markers_conflict(make_fake_app) -> None:
    """``Union[Gadget]`` is ``Gadget``. FastAPI takes a parameter's last
    ``Depends``, ``Security``, ``Query``-like or ``Body``-like marker, and
    refuses the route when the annotation's marker and a ``Depends`` default
    meet, so it calls neither class."""
    violations = _orders_violations(
        make_fake_app,
        """
        from typing import Annotated, Union

        from fastapi import Depends, Query
        from fakeapp.inventory.models import Gadget, Item, Note, Stock

        def a(gadget: Union[Gadget] = Depends()): ...

        def b(item: Annotated[Item, Depends()] = Depends()): ...

        def c(note: Annotated[Note, Depends(), Query()]): ...

        def d(stock: Annotated[Stock, Query()] = Depends()): ...
        """,
    )

    assert _flagged_types(violations) == "Item, Note, Stock"


def test_fastapi_calls_a_subscripted_type_only_when_it_is_a_generic_model(make_fake_app) -> None:
    """``Repo[Item]`` of a plain generic class is typing's alias, whose
    signature FastAPI reads as ``(*args, **kwargs)``: two required query
    parameters, so a request without them is refused and calls no class. A
    generic model's ``Page[Item]`` is a model, which FastAPI calls. Verify
    read both as calls, so ``Repo`` passed as a runtime use."""
    violations = _orders_violations(
        make_fake_app,
        """
        from typing import Annotated

        from fastapi import Depends
        from fakeapp.inventory.generics import Page, Repo
        from fakeapp.inventory.models import Item

        def a(repo: Repo[Item] = Depends()): ...

        def b(repo: "Repo[Item]" = Depends()): ...

        def c(page: Annotated[Page[Item], Depends()]): ...
        """,
        extra_files={
            "inventory/generics.py": (
                "from typing import Generic, TypeVar\n\nfrom pydantic import BaseModel\n\n"
                "T = TypeVar('T')\n\n\nclass Repo(Generic[T]): ...\n\n\n"
                "class Page(BaseModel, Generic[T]):\n    items: list[T] = []\n"
            )
        },
    )

    messages = sorted(v.message for v in violations)
    assert len(messages) == 2
    assert "imports type(s) Item from inventory" in messages[0]
    assert "imports type(s) Repo from inventory" in messages[1]


def test_a_parameter_fastapi_refuses_calls_no_class_of_its_metadata(make_fake_app) -> None:
    """FastAPI refuses a route whose parameter has a marker in its
    ``Annotated`` metadata and a marker default, so it never calls the
    metadata's ``Depends(Stock)``, which verify still counted as a call."""
    violations = _orders_violations(
        make_fake_app,
        """
        from typing import Annotated

        from fastapi import Depends
        from fakeapp.inventory.models import Gadget, Note, Stock, Tool

        def a(gadget: Annotated[Gadget, Depends(Stock)] = Depends()): ...

        def b(note: Annotated[Note, Depends(Tool)]): ...
        """,
    )

    assert _flagged_types(violations) == "Gadget, Note, Stock"


def test_a_depends_last_in_the_metadata_beside_a_query_or_field_default_is_called(
    make_fake_app,
) -> None:
    """FastAPI takes the metadata's ``Depends(Stock)`` when it is the last
    marker there, beside a ``Query()`` or pydantic ``Field()`` default too, and
    calls ``Stock``. It refuses only a ``Depends()`` default, or such a default
    while a ``Query()``-like marker is last. Verify read every marker or
    ``Field()`` default as a route FastAPI refuses, so it flagged ``Stock``."""
    violations = _orders_violations(
        make_fake_app,
        """
        from typing import Annotated

        from fastapi import Depends, Query
        from pydantic import Field
        from fakeapp.inventory.models import Gadget, Item, Stock, Tool

        def a(stock: Annotated[int, Depends(Stock)] = Query()): ...

        def b(tool: Annotated[int, Query(), Depends(Tool)] = Field(None)): ...

        def c(gadget: Annotated[int, Depends(Gadget)] = Depends()): ...

        def d(item: Annotated[int, Depends(Item), Query()] = Query()): ...
        """,
    )

    assert _flagged_types(violations) == "Gadget, Item"


def test_a_model_s_class_shortcut_beside_a_query_or_field_default_is_called(
    make_fake_app,
) -> None:
    """Beside a ``Query()`` or ``Field()`` default FastAPI also builds a field
    of the parameter's type, which pydantic takes for a model, so it calls the
    model ``Order`` that ``Annotated[Order, Depends()]`` names; a plain class
    such as ``Note`` it refuses as the field's type. Verify called neither."""
    violations = _orders_violations(
        make_fake_app,
        """
        from typing import Annotated

        from fastapi import Depends, Query
        from pydantic import Field
        from fakeapp.inventory.models import Note
        from fakeapp.inventory.schemas import Order, Receipt

        def a(order: Annotated[Order, Depends()] = Query()): ...

        def b(receipt: Annotated[Receipt, Depends()] = Field(None)): ...

        def c(note: Annotated[Note, Depends()] = Query()): ...
        """,
        extra_files={
            "inventory/schemas.py": (
                "from pydantic import BaseModel\n\n\nclass Order(BaseModel): ...\n\n\n"
                "class Receipt(BaseModel): ...\n"
            )
        },
    )

    assert _flagged_types(violations) == "Note"


def test_fastapi_calls_the_field_types_of_a_dataclass_namedtuple_or_model(make_fake_app) -> None:
    """FastAPI reads the ``__init__`` of a class used as a dependency, and a
    dataclass's, NamedTuple's or pydantic model's takes its fields. A plain
    class's annotations, and a method's variables, are no parameters."""
    violations = _orders_violations(
        make_fake_app,
        """
        import dataclasses
        from typing import Annotated, NamedTuple

        from fastapi import Depends
        from pydantic import BaseModel
        from fakeapp.inventory.models import Gadget, Item, Note, Stock, Tool, Widget

        @dataclasses.dataclass(frozen=True)
        class Params:
            gadget: Annotated[Gadget, Depends()]
            item: Item = Depends()

        class Paging(NamedTuple):
            note: Annotated[Note, Depends()]

        class Query(BaseModel):
            stock: Annotated[Stock, Depends()]

            def method(self) -> None:
                widget: Annotated[Widget, Depends()]

        class Plain:
            tool: Annotated[Tool, Depends()]
        """,
    )

    assert _flagged_types(violations) == "Tool, Widget"


def test_a_dependency_class_s_fields_follow_aliases_subclasses_and_field_defaults(
    make_fake_app,
) -> None:
    """An aliased ``BaseModel`` or pydantic ``dataclass``, a model's subclass in
    the file, and a ``field(default=Depends())`` read like the plain spellings;
    a ``field(init=False)`` and a model's private ``_name`` are no parameters."""
    violations = _orders_violations(
        make_fake_app,
        """
        from dataclasses import dataclass, field
        from typing import Annotated

        from fastapi import Depends
        from pydantic import BaseModel as Model
        from pydantic.dataclasses import dataclass as pdc
        from fakeapp.inventory.models import Alpha, Bravo, Charlie, Delta, Echo, Foxtrot

        class Base(Model):
            alpha: Annotated[Alpha, Depends()]

        class Params(Base):
            bravo: Annotated[Bravo, Depends()]
            _echo: Annotated[Echo, Depends()]

        @pdc
        class Paging:
            charlie: Annotated[Charlie, Depends()]

        @dataclass
        class Filters:
            delta: Delta = field(default=Depends())
            foxtrot: Annotated[Foxtrot, Depends()] = field(init=False)
        """,
    )

    assert _flagged_types(violations) == "Echo, Foxtrot"


def test_fastapi_s_own_markers_decide_and_a_marker_default_beside_depends_refuses(
    make_fake_app,
) -> None:
    """FastAPI's ``Query`` decides, not a class of the file's that takes its
    name, and a marker held in a module variable counts too. A ``Query()``,
    ``Body()`` or pydantic ``Field()`` default beside an ``Annotated``
    ``Depends()``, or a last ``params.Param()``, is a route FastAPI refuses.
    A ``Union`` of one member, repeated or not, is that member."""
    violations = _orders_violations(
        make_fake_app,
        """
        from typing import Annotated, Union

        import fastapi
        from fastapi import Body, Depends, params
        from pydantic import Field
        from fakeapp.inventory.models import Alpha, Bravo, Charlie, Delta, Echo, Foxtrot, Golf, Hotel, India

        class Query: ...

        q = fastapi.Query()
        dep = Depends()

        def a(alpha: Annotated[Alpha, Depends(), Query()], bravo: Annotated[Bravo, dep]): ...

        def b(charlie: Annotated[Charlie, Depends(), q]): ...

        def c(delta: Annotated[Delta, Depends()] = fastapi.Query(), echo: Annotated[Echo, Depends()] = Field()): ...

        def d(golf: Annotated[Golf, Depends(), params.Param()], foxtrot: Annotated[Foxtrot, Depends()] = Body()): ...

        def e(hotel: Union[Hotel, Hotel] = Depends(), india: Union[India,] = Depends()): ...
        """,
    )

    assert _flagged_types(violations) == "Charlie, Delta, Echo, Foxtrot, Golf"


def test_a_class_shortcut_name_the_file_rebinds_is_not_fastapis(make_fake_app) -> None:
    """``from fastapi import Depends`` then the file's own ``def Depends`` or
    ``Security = ...``: the call is the file's, so the type stays annotation-only."""
    violations = _orders_violations(
        make_fake_app,
        """
        from fastapi import Depends, Security
        from fakeapp.inventory.models import Gadget, Item

        Security = None

        def Depends(): ...

        def one(item: Item = Depends(), gadget: Gadget = Security()) -> None: ...
        """,
    )

    assert [(v.rule, v.location) for v in violations] == [
        ("use-contracts", "fakeapp/orders/__init__.py:3")
    ] * 2
    assert _flagged_types(violations) == "Gadget, Item"


def test_a_model_base_is_the_class_its_name_holds_where_the_subclass_runs(make_fake_app) -> None:
    """Python binds a class name at its ``class`` statement: a model defined
    under ``if`` is the base of a class after it, and a plain class that takes
    a model's name makes the classes after it plain ones."""
    violations = _orders_violations(
        make_fake_app,
        """
        from typing import Annotated

        from fastapi import Depends
        from pydantic import BaseModel
        from fakeapp.inventory.models import Alpha, Bravo

        if True:
            class Base(BaseModel):
                pass

        class Params(Base):
            alpha: Annotated[Alpha, Depends()]

        class Shared(BaseModel):
            pass

        class Shared:
            pass

        class Paging(Shared):
            bravo: Annotated[Bravo, Depends()]
        """,
    )

    assert _flagged_types(violations) == "Bravo"


def test_a_name_the_app_re_exports_is_followed_to_its_import(make_fake_app) -> None:
    """A name imported from the app's own code, relatively, by its package or
    by star imports, is followed into the file that binds it: a re-export of
    FastAPI's or pydantic's counts as theirs, a model defined there is a model,
    and the file's own ``Depends`` is not FastAPI's. ``from fastapi import *``
    binds the ``params`` module too."""
    violations = _orders_violations(
        make_fake_app,
        """
        from typing import Annotated

        from fastapi import *
        from fakeapp.orders.deps import Depends as Dep, Query as Q
        from .deps import Body, Model, Shared
        from .stars import *
        from . import fastapi
        from fakeapp.inventory.models import Alpha, Bravo, Charlie, Delta, Echo, Foxtrot, Golf, Hotel, India

        def a(alpha: Annotated[Alpha, Dep()], bravo: Annotated[Bravo, Depends(), Q()], india: India = Need()): ...

        def b(charlie: Annotated[Charlie, Depends()] = Body()): ...

        def c(delta: Annotated[Delta, Depends(), params.Query()], golf: Golf = fastapi.Depends()): ...

        class Params(Model):
            echo: Annotated[Echo, Depends()]
            foxtrot: Annotated[Foxtrot, Depends(), Body()]

        class Paging(Shared):
            hotel: Annotated[Hotel, Depends()]
        """,
        extra_files={
            "orders/deps.py": "from fastapi import Body, Depends, Depends as Need, Query\n"
            "from pydantic import BaseModel as Model\nfrom .base import Shared\n",
            "orders/base.py": "from pydantic import BaseModel\n\nclass Shared(BaseModel): ...\n",
            "orders/fastapi.py": "def Depends(): ...\n",
            "orders/stars.py": "from .deps import *\n",
        },
    )

    assert _flagged_types(violations) == "Bravo, Charlie, Delta, Foxtrot, Golf"


def test_a_name_another_scope_binds_leaves_the_module_s_alone(make_fake_app) -> None:
    """A name a function, class body or comprehension binds is that scope's:
    the module's ``Depends``, ``Query``, ``BaseModel``, ``field`` and
    ``dep = Depends()`` stay what they are for the code outside it."""
    violations = _orders_violations(
        make_fake_app,
        """
        from dataclasses import dataclass, field
        from typing import Annotated

        from fastapi import Depends, Query
        from pydantic import BaseModel
        from fakeapp.inventory.models import Alpha, Bravo, Charlie, Delta, Echo

        dep = Depends()

        class Holder:
            Query = None

        def helper():
            Depends = BaseModel = dep = 1
            return [field for field in (Depends, BaseModel, dep)]

        def a(alpha: Annotated[Alpha, Depends()], bravo: Annotated[Bravo, Depends(), Query()]): ...

        def b(charlie: Charlie = dep): ...

        class Params(BaseModel):
            delta: Annotated[Delta, Depends()]

        @dataclass
        class Paging:
            echo: Echo = field(default=Depends())
        """,
    )

    assert _flagged_types(violations) == "Bravo"


def test_a_function_s_own_names_resolve_inside_it(make_fake_app) -> None:
    """``Security`` imported inside a function is FastAPI's there, and a
    function's own ``Depends`` hides the module's from the code inside it."""
    violations = _orders_violations(
        make_fake_app,
        """
        from typing import Annotated

        from fastapi import Depends
        from fakeapp.inventory.models import Alpha, Bravo

        def make_router():
            from fastapi import Security

            def a(alpha: Annotated[Alpha, Security()]): ...

        def make_other():
            Depends = object

            def b(bravo: Annotated[Bravo, Depends()]): ...
        """,
    )

    assert _flagged_types(violations) == "Bravo"


def test_fastapi_reads_a_postponed_annotation_in_the_module_s_namespace(make_fake_app) -> None:
    """Under ``from __future__ import annotations`` FastAPI resolves an
    annotation in the module's globals, while a default runs where it stands:
    a function's own ``Depends`` changes only the default."""
    violations = _orders_violations(
        make_fake_app,
        """
        from __future__ import annotations

        from typing import Annotated

        from fastapi import Depends
        from fakeapp.inventory.models import Alpha, Bravo

        def make():
            Depends = object

            def a(alpha: Annotated[Alpha, Depends()]): ...

            def b(bravo: Bravo = Depends()): ...
        """,
    )

    assert _flagged_types(violations) == "Bravo"


def test_a_module_marker_variable_counts_until_the_module_itself_rebinds_it(
    make_fake_app,
) -> None:
    """A function's ``global`` rebinding runs only once it is called, so
    ``q = Query()`` and ``dep = Depends()`` hold their markers for FastAPI;
    a name the module's own code binds twice may hold either value, so it
    still counts as a marker but is no sure class shortcut."""
    violations = _orders_violations(
        make_fake_app,
        """
        import sys
        from typing import Annotated

        from fastapi import Depends, Query
        from fakeapp.inventory.models import Alpha, Bravo, Charlie, Delta

        q = Query()
        dep = Depends()
        either = Depends()
        if sys.argv:
            either = Query()

        def reset():
            global q, dep
            q = dep = None

        def a(alpha: Annotated[Alpha, Depends(), q], bravo: Bravo = dep): ...

        def b(charlie: Annotated[Charlie, Depends(), either], delta: Annotated[Delta, either]): ...
        """,
    )

    assert _flagged_types(violations) == "Alpha, Charlie, Delta"


def test_each_kind_of_dependency_class_reads_its_own_field_helper(make_fake_app) -> None:
    """A stdlib dataclass unwraps only ``dataclasses.field()`` and a NamedTuple
    neither helper, so a pydantic ``Field()`` there is the default itself,
    which FastAPI refuses beside ``Depends()``. ``@dataclass(init=False)``
    gives ``__init__`` no fields, and ``pydantic.v1``'s ``BaseModel`` is a model."""
    violations = _orders_violations(
        make_fake_app,
        """
        from dataclasses import dataclass
        from typing import Annotated, NamedTuple

        from fastapi import Depends
        from pydantic import Field
        from pydantic.v1 import BaseModel
        from fakeapp.inventory.models import Alpha, Bravo, Charlie, Delta

        @dataclass
        class Params:
            alpha: Annotated[Alpha, Depends()] = Field(default=None)

        class Paging(NamedTuple):
            bravo: Annotated[Bravo, Depends()] = Field(default=None)

        @dataclass(init=False)
        class Filters:
            charlie: Annotated[Charlie, Depends()]

        class Legacy(BaseModel):
            delta: Annotated[Delta, Depends()]
        """,
    )

    assert _flagged_types(violations) == "Alpha, Bravo, Charlie"


def test_a_union_nested_in_a_union_merges_into_it(make_fake_app) -> None:
    """Python merges ``Union[G, Union[G]]`` into ``G``, which FastAPI calls, and
    ``Union[G, Optional[G]]`` into ``Optional[G]``, which it does not."""
    violations = _orders_violations(
        make_fake_app,
        """
        from typing import Optional, Union

        from fastapi import Depends
        from fakeapp.inventory.models import Alpha, Bravo

        def a(alpha: Union[Alpha, Union[Alpha]] = Depends(), bravo: Union[Bravo, Optional[Bravo]] = Depends()): ...
        """,
    )

    assert _flagged_types(violations) == "Bravo"


def test_a_local_getattr_is_not_the_builtin(make_fake_app) -> None:
    """``getattr(fakeapp, "inventory")`` was read as ``fakeapp.inventory`` even
    where the file defines its own ``getattr``, a false private reach. The
    object passed to it is still a use."""
    found = _verify_orders(
        make_fake_app,
        """
        import fakeapp

        def getattr(obj, name):
            return {}

        def lookup():
            return getattr(fakeapp, "inventory")._cache

        def passes_the_module():
            return getattr(fakeapp.inventory, "name")._cache

        def through_an_alias():
            stock = getattr(fakeapp, "inventory")
            return stock._cache
        """,
        deny_all=True,
    )

    assert found == [("undeclared-dependency", "11")]


# ---------------------------------------------------------------------------
# Submodule names match case exactly, as the import system does
# ---------------------------------------------------------------------------


def test_class_name_beside_a_lowercase_module_is_not_a_submodule(
    make_fake_app, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """On a case-insensitive filesystem ``Item.py`` finds ``item.py``, so
    ``from fakeapp.inventory import Item`` was taken for the submodule and the
    annotation-only type import went unflagged. Python's import system matches
    the name exactly; this test makes the filesystem fold case."""
    real_is_file, real_is_dir = Path.is_file, Path.is_dir

    def folding(real):
        def check(self: Path) -> bool:
            if real(self):
                return True
            try:
                names = os.listdir(self.parent)
            except OSError:
                return False
            return any(n.lower() == self.name.lower() and real(self.parent / n) for n in names)

        return check

    make_fake_app(
        {
            "orders": "from fakeapp.inventory import Item\n\ndef f(x: Item) -> None: ...\n",
            "inventory": "class Item: ...\n",
        },
        extra_files={"inventory/item.py": "x = 1\n"},
    )
    monkeypatch.setattr(Path, "is_file", folding(real_is_file))
    monkeypatch.setattr(Path, "is_dir", folding(real_is_dir))
    assert (tmp_path / "fakeapp" / "inventory" / "Item.py").is_file()

    mods = [_module("orders"), _module("inventory")]
    violations = verifier.modulith_verify_module(mods[0], mods)

    assert [v.rule for v in violations] == ["use-contracts"]


# ---------------------------------------------------------------------------
# Rule 4 reads each file it follows once per verify run
# ---------------------------------------------------------------------------


def test_a_star_import_diamond_is_searched_once_per_file_and_name(
    make_fake_app, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Each file of seven layers of three star-imports every file of the next
    layer. A name no file binds (``int()`` as a field's default) was searched
    once per path through them, 3**7 paths, not once per file."""
    layers, width = 7, 3
    lib = {
        f"lib/l{i}_{k}.py": "".join(f"from .l{i + 1}_{j} import *\n" for j in range(width))
        for i in range(layers - 1)
        for k in range(width)
    }
    lib.update(
        {
            f"lib/l{layers - 1}_{k}.py": "from fastapi import Depends\ndep = Depends()\n"
            for k in range(width)
        }
    )
    stars = "".join(f"from fakeapp.lib.l0_{k} import *\n" for k in range(width))
    lookups = 0
    real_lookup = _fastapi._Names._lookup

    def counting(self: _fastapi._Names, *args: object) -> object:
        nonlocal lookups
        lookups += 1
        return real_lookup(self, *args)  # type: ignore[arg-type]

    monkeypatch.setattr(_fastapi._Names, "_lookup", counting)

    violations = _orders_violations(
        make_fake_app,
        "from dataclasses import dataclass\n"
        + stars
        + "from fakeapp.inventory.kit import Gadget, Item\n\n"
        "@dataclass\nclass Params:\n    a: int = int()\n    b: str = str()\n    c: float = float()\n\n"
        "def ep(gadget: Gadget = dep, item: Item = None): ...\n",
        extra_files={
            **lib,
            "lib/__init__.py": "",
            "inventory/kit.py": "class Gadget: ...\nclass Item: ...\n",
        },
    )

    assert [v.message.split(" from ")[0] for v in violations] == ["orders imports type(s) Item"]
    assert lookups < 400


def test_a_file_many_modules_follow_is_parsed_once_per_run(
    make_fake_app, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Six modules take ``Dep`` from one shared file. Each module's check read
    that file again, so a shared file was parsed once per module in a run. A
    new run reads it again, so it sees the file as it is then."""
    from modulith.manager import create_plugin_manager

    uses = "from typing import Annotated\nfrom fakeapp.common.markers import Dep\n"
    uses += "from fakeapp.inventory.kit import Item\n\ndef ep(item: Annotated[Item, Dep()]): ...\n"
    make_fake_app(
        {**{f"m{n}": uses for n in range(6)}, "inventory": ""},
        extra_files={
            "common/__init__.py": "",
            "common/markers.py": "from fastapi import Depends as Dep\n",
            "inventory/kit.py": "class Item: ...\n",
        },
    )
    parsed: list[Path] = []
    real_parse = verifier._parse_source

    def counting(path: Path) -> object:
        parsed.append(path)
        return real_parse(path)

    monkeypatch.setattr(_fastapi, "_parse_source", counting)
    mods = [*(_module(f"m{n}") for n in range(6)), _module("inventory")]

    plugins = create_plugin_manager(load_entrypoints=False, load_builtins=True)

    violations = verifier.collect_violations(mods, plugins)

    assert violations == []
    assert [path.name for path in parsed].count("markers.py") == 1

    next(path for path in parsed if path.name == "markers.py").write_text("Dep = object\n")
    parsed.clear()

    violations = verifier.collect_violations(mods, plugins)

    assert sorted(v.message.split(" from ")[0] for v in violations) == [
        f"m{n} imports type(s) Item" for n in range(6)
    ]
    assert [path.name for path in parsed].count("markers.py") == 1


# ---------------------------------------------------------------------------
# A model base is the class its name holds when the subclass's class statement runs
# ---------------------------------------------------------------------------


def test_a_class_statement_in_a_function_or_over_its_own_name_reads_the_base_python_reads(
    make_fake_app,
) -> None:
    """A ``class`` statement in a function body runs when the function is
    called, after the module defined a model base below it; ``class
    Shared(Shared)`` reads the imported model before the new class takes its
    name. Both were read in source order as of no model, so FastAPI's class
    shortcut looked like plain type imports; a base the module rebinds to a
    plain class before the call still makes a plain class."""
    violations = _orders_violations(
        make_fake_app,
        """
        from typing import Annotated

        from fastapi import Depends
        from pydantic import BaseModel
        from fakeapp.inventory.models import Alpha, Bravo, Charlie

        from .base import Shared

        def make():
            class Params(Base):
                alpha: Annotated[Alpha, Depends()]
            return Params

        class Base(BaseModel):
            pass

        class Shared(Shared):
            pass

        class Paging(Shared):
            bravo: Annotated[Bravo, Depends()]

        def later():
            class Plain(Gone):
                charlie: Annotated[Charlie, Depends()]
            return Plain

        class Gone(BaseModel):
            pass

        class Gone:
            pass
        """,
        extra_files={
            "orders/base.py": "from pydantic import BaseModel\nclass Shared(BaseModel): ...\n"
        },
    )

    assert [v.message.split(" from ")[0] for v in violations] == ["orders imports type(s) Charlie"]


def test_a_model_base_chain_through_an_import_cycle_is_a_model(make_fake_app) -> None:
    """``a`` defines a model, then imports ``Params(Shared)`` from ``b``, which
    imports that model back from ``a``. Reading ``a``'s classes all at once
    while ``b`` was still being read made ``X(Params)`` of no kind for the
    rest of the run, so the model ``Y(X)`` looked like a plain class."""
    violations = _orders_violations(
        make_fake_app,
        """
        from typing import Annotated

        from fastapi import Depends
        from fakeapp.inventory.models import Alpha

        from .a import X

        class Y(X):
            alpha: Annotated[Alpha, Depends()]
        """,
        extra_files={
            "orders/a.py": "from pydantic import BaseModel\nclass Shared(BaseModel): ...\n"
            "from .b import Params\nclass X(Params): ...\n",
            "orders/b.py": "from .a import Shared\nclass Params(Shared): ...\n",
        },
    )

    assert violations == []


def test_a_chain_past_the_follow_limit_is_cut_with_a_warning(
    make_fake_app, caplog: pytest.LogCaptureFixture
) -> None:
    """A model-base chain through 99 files is followed; one through 200 runs
    past Python's stack, and was cut without a word. It is now cut at the
    follow limit with one warning and read as of no model, so its field's
    type is flagged, as for any base verify cannot read."""
    lib: dict[str, str] = {"lib/__init__.py": ""}
    for chain, depth in (("near", 99), ("far", 200)):
        for i in range(depth):
            last = i == depth - 1
            lib[f"lib/{chain}{i}.py"] = (
                "from pydantic import BaseModel as B\nclass M(B): ...\n"
                if last
                else f"from .{chain}{i + 1} import M as B\nclass M(B): ...\n"
            )
    with caplog.at_level(logging.WARNING, logger="modulith.verifier"):
        violations = _orders_violations(
            make_fake_app,
            """
            from typing import Annotated

            from fastapi import Depends
            from fakeapp.inventory.models import Alpha, Bravo
            from fakeapp.lib.far0 import M as Far
            from fakeapp.lib.near0 import M as Near

            class Followed(Near):
                alpha: Annotated[Alpha, Depends()]

            class Cut(Far):
                bravo: Annotated[Bravo, Depends()]
            """,
            extra_files=lib,
        )

    assert [v.message.split(" from ")[0] for v in violations] == ["orders imports type(s) Bravo"]
    warnings = [r.getMessage() for r in caplog.records if "past the limit" in r.getMessage()]
    assert len(warnings) == 1
    assert "100 files deep" in warnings[0]


# ---------------------------------------------------------------------------
# A field's postponed annotation resolves where FastAPI's class reads it
# ---------------------------------------------------------------------------


def test_a_postponed_field_annotation_resolves_where_its_class_reads_it(make_fake_app) -> None:
    """Under ``from __future__ import annotations`` every field annotation
    was read in the module's globals. pydantic reads a model's in its class
    body, then in the names of the scope its ``class`` statement runs in, then
    the module; a ``NamedTuple``'s or pydantic dataclass's is never resolved,
    so FastAPI never calls its class. A ``dataclasses`` dataclass's, and a
    route or dependency parameter's, are read in the module's globals."""
    violations = _orders_violations(
        make_fake_app,
        """
        from __future__ import annotations

        from dataclasses import dataclass
        from typing import Annotated, NamedTuple

        from fastapi import Depends
        from pydantic import BaseModel
        from pydantic.dataclasses import dataclass as pydantic_dataclass
        from fakeapp.inventory.models import (
            Alpha, Bravo, Charlie, Delta, Echo, Foxtrot, Golf, Hotel, India,
        )

        class Local(BaseModel):
            from fastapi import Security
            alpha: Annotated[Alpha, Security()]

        def make():
            from fastapi import Security
            class Params(BaseModel):
                bravo: Annotated[Bravo, Security()]
            return Params

        class Outer:
            from fastapi import Security
            class Params(BaseModel):
                charlie: Annotated[Charlie, Security()]

        def shadow():
            Depends = object
            class Params(BaseModel):
                delta: Annotated[Delta, Depends()]
            return Params

        def outer():
            from fastapi import Security
            def make():
                class Params(BaseModel):
                    echo: Annotated[Echo, Security()]
                return Params
            return make()

        class Pair(NamedTuple):
            foxtrot: Annotated[Foxtrot, Depends()]

        @pydantic_dataclass
        class Shape:
            golf: Annotated[Golf, Depends()]

        @dataclass
        class Plain:
            from fastapi import Security
            hotel: Annotated[Hotel, Security()]

        class Dep(BaseModel):
            from fastapi import Security
            def __init__(self, india: Annotated[India, Security()]):
                super().__init__()
        """,
    )

    assert _flagged_types(violations) == "Delta, Echo, Foxtrot, Golf, Hotel, India"


# ---------------------------------------------------------------------------
# A star import takes what Python's takes, and a package's own name comes first
# ---------------------------------------------------------------------------


def test_a_star_import_takes_the_names_python_takes(make_fake_app) -> None:
    """A star import of the app's own module read every name it binds, and
    the last such star that bound a name won over any import. Python takes
    only the names a literal ``__all__`` lists (a ``_`` name too, a tuple,
    ``+=`` or one built some other way, read as none), and a star after an
    import rebinds the name. ``from .sub import deps`` reads the package's
    own ``deps`` before its submodule, unless the package imports that."""
    violations = _orders_violations(
        make_fake_app,
        """
        from typing import Annotated

        from fastapi import *
        from fakeapp.inventory.models import (
            Alpha, Bravo, Charlie, Delta, Echo, Foxtrot, Golf, Hotel,
        )

        from .omits import *
        from .listed import *
        from .grown import *
        from .computed import *
        from .shown import *
        from .hidden import *
        from .rebinds import *
        from .sub import deps
        from .sub2 import mod

        def a(alpha: Annotated[Alpha, Omitted()]): ...
        def b(bravo: Annotated[Bravo, _Private()]): ...
        def c(charlie: Annotated[Charlie, Grown()]): ...
        def d(delta: Annotated[Delta, Computed()]): ...
        def e(echo: Annotated[Echo, Shown()]): ...
        def f(foxtrot: Annotated[Foxtrot, Security()]): ...
        def g(golf: Annotated[Golf, deps.Depends()]): ...
        def h(hotel: Annotated[Hotel, mod.Depends()]): ...
        """,
        extra_files={
            "orders/omits.py": "from fastapi import Depends as Omitted, Query\n__all__ = ['Query']\n",
            "orders/listed.py": "from fastapi import Depends as _Private\n__all__ = ('_Private',)\n",
            "orders/grown.py": "from fastapi import Depends as Grown, Query\n"
            "__all__ = ['Query']\n__all__ += ['Grown']\n",
            "orders/computed.py": "from fastapi import Depends as Computed\n"
            "__all__ = [name for name in dir() if not name.startswith('_')]\n",
            "orders/shown.py": "from fastapi import Depends as Shown\n",
            "orders/hidden.py": "Shown = object\n__all__ = []\n",
            "orders/rebinds.py": "Security = object\n",
            "orders/sub/__init__.py": "class deps:\n    Depends = staticmethod(lambda: None)\n",
            "orders/sub/deps.py": "from fastapi import Depends\n",
            "orders/sub2/__init__.py": "from . import mod\n",
            "orders/sub2/mod.py": "from fastapi import Depends\n",
        },
    )

    assert _flagged_types(violations) == "Alpha, Foxtrot, Golf"


# ---------------------------------------------------------------------------
# Defaults and marker variables FastAPI accepts, and a function's global rebinding
# ---------------------------------------------------------------------------


def test_the_defaults_and_marker_variables_fastapi_accepts_name_its_class(make_fake_app) -> None:
    """FastAPI refuses pydantic 2's ``Field()`` default beside a marker in
    ``Annotated``, not pydantic.v1's. A star import of FastAPI 0.163's params
    module binds ``dataclasses.field``; a marker variable assigned with an
    annotation or in a chain, or read as a module's attribute, holds its
    call; and ``Gadget | Gadget`` is ``Gadget``. Each read as no marker."""
    violations = _orders_violations(
        make_fake_app,
        """
        from fastapi.params import *

        from dataclasses import dataclass
        from typing import Annotated

        from fastapi import Depends, Security
        from pydantic.fields import Field as F
        from pydantic.v1 import Field as V1Field
        from fakeapp.inventory.models import Alpha, Bravo, Charlie, Delta, Echo, Foxtrot, Golf

        from . import markers

        annotated: object = Depends()
        first = second = Depends()

        @dataclass
        class Params:
            alpha: Alpha = field(default=Depends())

        def a(bravo: Annotated[Bravo, Security()] = V1Field(None)): ...
        def b(charlie: Annotated[Charlie, Depends()] = F(None)): ...
        def c(delta: Delta = annotated): ...
        def d(echo: Echo = second): ...
        def e(foxtrot: Annotated[Foxtrot, markers.shared]): ...
        def f(golf: Golf | Golf = Depends()): ...
        """,
        extra_files={"orders/markers.py": "from fastapi import Depends\nshared = Depends()\n"},
    )

    assert [v.message.split(" from ")[0] for v in violations] == ["orders imports type(s) Charlie"]


def test_a_global_rebinding_counts_once_its_function_may_have_run(make_fake_app) -> None:
    """A function's ``global`` rebinding of an imported marker made it
    unknown everywhere, though a function nothing names never runs. It
    counts in the function itself, and anywhere once the file names the
    function, which may then call it before a route is registered."""
    violations = _orders_violations(
        make_fake_app,
        """
        from typing import Annotated

        from fastapi import Depends, Security
        from fastapi import Depends as Called
        from fakeapp.inventory.models import Alpha, Bravo, Charlie

        def reset():
            global Depends
            Depends = None

        def ep(alpha: Annotated[Alpha, Depends()]): ...

        def setup():
            global Security
            Security = object
            def inner(bravo: Annotated[Bravo, Security()]): ...
            return inner

        def swap():
            global Called
            Called = object

        swap()

        def later(charlie: Annotated[Charlie, Called()]): ...
        """,
    )

    assert _flagged_types(violations) == "Bravo, Charlie"


# ---------------------------------------------------------------------------
# Rule 4's answers do not depend on which module or route is read first
# ---------------------------------------------------------------------------


def _use_contracts(mods: list[ModuleInfo]) -> list[str]:
    """Rule 4's messages, up to ``from``, for a verify run of *mods* in that order."""
    from modulith import manifest as manifest_module
    from modulith.manager import create_plugin_manager

    manifest_module._reset_for_testing()
    plugins = create_plugin_manager(load_entrypoints=False, load_builtins=True)
    try:
        found = verifier.collect_violations(mods, plugins)
    finally:
        manifest_module._reset_for_testing()
    return sorted(v.message.split(" from ")[0] for v in found if v.rule == "use-contracts")


def test_an_import_cycle_reads_the_same_whatever_module_or_route_is_read_first(
    make_fake_app,
) -> None:
    """``common/x.py`` imports ``Depends`` and star-imports ``y``, which
    star-imports ``x`` back; the package ``pk`` imports ``Depends`` and
    star-imports a submodule that imports it back from ``pk``. Python binds
    FastAPI's ``Depends`` in all four, whichever is imported first. An answer
    read while another lookup of its cycle was under way was kept for the
    run, so the module or route read first decided which types were flagged,
    and ``pk``'s two were flagged in every order."""
    routes = [
        "def a(alpha: Annotated[Alpha, X()]): ...\n",
        "def b(bravo: Annotated[Bravo, Y()]): ...\n",
        "def c(charlie: Annotated[Charlie, P()]): ...\n",
        "def d(delta: Annotated[Delta, E()]): ...\n",
    ]
    head = (
        "from typing import Annotated\n"
        "from fakeapp.common.x import Depends as X\nfrom fakeapp.common.y import Depends as Y\n"
        "from fakeapp.pk import Depends as P\nfrom fakeapp.pk.extra import Depends as E\n"
        "from fakeapp.inventory.kit import Alpha, Bravo, Charlie, Delta\n"
    )
    billing = (
        "from typing import Annotated\n"
        "from fakeapp.common.y import Depends as Y\nfrom fakeapp.pk.extra import Depends as E\n"
        "from fakeapp.inventory.kit import Alpha, Delta\n"
        "def e(alpha: Annotated[Alpha, Y()], delta: Annotated[Delta, E()]): ...\n"
    )
    files = {
        "common/__init__.py": "",
        "common/x.py": "from fastapi import Depends\nfrom .y import *\n",
        "common/y.py": "from .x import *\n",
        "pk/__init__.py": "from fastapi import Depends\nfrom .extra import *\n",
        "pk/extra.py": "from . import Depends\n",
        "inventory/kit.py": "class Alpha: ...\nclass Bravo: ...\nclass Charlie: ...\nclass Delta: ...\n",
    }
    answers = set()
    for order in itertools.permutations(routes):
        make_fake_app(
            {"orders": head + "".join(order), "billing": billing, "inventory": ""},
            extra_files=files,
        )
        for mods in itertools.permutations(["orders", "billing", "inventory"]):
            answers.add(tuple(_use_contracts([_module(name) for name in mods])))

    assert answers == {()}


def test_a_chain_past_the_follow_limit_is_cut_from_every_module_in_any_order(
    make_fake_app, caplog: pytest.LogCaptureFixture
) -> None:
    """A 150-file chain of ``Depends`` re-exports and one of model bases are
    read from their first file (past the limit) by ``orders`` and from their
    61st (90 files deep, within it) by ``billing``. Answers read past the
    limit were kept for the run, and answers read within it were taken where
    reading them again would be cut, so the module checked first decided
    whether ``billing``'s types were flagged and whether the warning was
    logged. In either order ``orders``'s are now flagged, ``billing``'s are
    not, and one warning is logged."""
    lib: dict[str, str] = {"lib/__init__.py": ""}
    for i in range(150):
        last = i == 149
        lib[f"lib/d{i}.py"] = (
            "from fastapi import Depends\n" if last else f"from .d{i + 1} import Depends\n"
        )
        lib[f"lib/m{i}.py"] = (
            "from pydantic import BaseModel as B\n" if last else f"from .m{i + 1} import M as B\n"
        ) + "class M(B): ...\n"
    uses = (
        "from typing import Annotated\nimport fastapi\n"
        "from fakeapp.lib.d{n} import Depends\nfrom fakeapp.lib.m{n} import M\n"
        "from fakeapp.inventory.kit import {a}, {b}\n"
        "def ep(x: Annotated[{a}, Depends()]): ...\n"
        "class Params(M):\n    y: Annotated[{b}, fastapi.Depends()]\n"
    )
    make_fake_app(
        {
            "orders": uses.format(n=0, a="Alpha", b="Bravo"),
            "billing": uses.format(n=60, a="Charlie", b="Delta"),
            "inventory": "",
        },
        extra_files={
            **lib,
            "inventory/kit.py": "class Alpha: ...\nclass Bravo: ...\n"
            "class Charlie: ...\nclass Delta: ...\n",
        },
    )
    for order in (["orders", "billing", "inventory"], ["billing", "orders", "inventory"]):
        caplog.clear()
        with caplog.at_level(logging.WARNING, logger="modulith.verifier"):
            flagged = _use_contracts([_module(name) for name in order])
        warnings = [r for r in caplog.records if "past the limit" in r.getMessage()]

        assert flagged == [
            "orders imports type(s) Alpha",
            "orders imports type(s) Bravo",
        ], order
        assert len(warnings) == 1, order


def test_the_follow_limit_is_100_files_for_imports_and_model_bases_alike(
    make_fake_app, caplog: pytest.LogCaptureFixture
) -> None:
    """A ``Depends`` re-exported through 100 files and a model base defined
    through 100 files are followed; through 101 files each is cut, as is a
    cycle of 150, with a warning. A model chain was cut at 100 files, a
    ``Depends`` chain at 101: the checked file's own class counted as one."""
    lib: dict[str, str] = {"lib/__init__.py": ""}
    for chain, length, cycle in (
        ("d", 100, False),
        ("e", 101, False),
        ("m", 100, False),
        ("n", 101, False),
        ("c", 150, True),
    ):
        for i in range(length):
            last = i == length - 1 and not cycle
            following = f"{chain}{(i + 1) % length}"
            if chain in "mn":
                base = (
                    "from pydantic import BaseModel as B\n"
                    if last
                    else f"from .{following} import M as B\n"
                )
                lib[f"lib/{chain}{i}.py"] = base + "class M(B): ...\n"
            else:
                lib[f"lib/{chain}{i}.py"] = (
                    "from fastapi import Depends\n"
                    if last
                    else f"from .{following} import Depends\n"
                )
    with caplog.at_level(logging.WARNING, logger="modulith.verifier"):
        violations = _orders_violations(
            make_fake_app,
            """
            from typing import Annotated

            from fastapi import Depends
            from fakeapp.inventory.models import Alpha, Bravo, Charlie, Delta, Echo
            from fakeapp.lib.c0 import Depends as C
            from fakeapp.lib.d0 import Depends as D
            from fakeapp.lib.e0 import Depends as E
            from fakeapp.lib.m0 import M as M100
            from fakeapp.lib.n0 import M as M101

            def a(alpha: Annotated[Alpha, D()]): ...
            def b(bravo: Annotated[Bravo, E()]): ...
            def c(charlie: Annotated[Charlie, C()]): ...

            class Followed(M100):
                delta: Annotated[Delta, Depends()]

            class Cut(M101):
                echo: Annotated[Echo, Depends()]
            """,
            extra_files=lib,
        )

    assert _flagged_types(violations) == "Bravo, Charlie, Echo"
    assert [r.getMessage() for r in caplog.records if "past the limit" in r.getMessage()]


# ---------------------------------------------------------------------------
# What a module holds once it ran: __all__ verify cannot read, del, submodules
# ---------------------------------------------------------------------------


def test_a_star_of_a_module_with_a_computed_all_keeps_the_binding_before_it(
    make_fake_app,
) -> None:
    """A module whose ``__all__`` is built by a comprehension or in an
    ``if`` was read as one without ``__all__``, so its star rebound a plain
    ``Depends`` imported before it to FastAPI's, which Python does only if
    that ``__all__`` lists it. Verify cannot tell, and keeps the earlier
    binding; with nothing bound before the star, it takes the module's."""
    violations = _orders_violations(
        make_fake_app,
        """
        from typing import Annotated

        from fakeapp.inventory.models import Alpha, Bravo, Charlie

        from .plain import Depends, Security
        from .comp import *
        from .cond import *
        from .only import *

        def a(alpha: Annotated[Alpha, Depends()]): ...
        def b(bravo: Annotated[Bravo, Security()]): ...
        def c(charlie: Annotated[Charlie, Shown()]): ...
        """,
        extra_files={
            "orders/plain.py": "class Depends:\n    def __init__(self, *a, **k): ...\n"
            "class Security(Depends): ...\n",
            "orders/comp.py": "from fastapi import Depends, Query\n"
            "__all__ = [n for n in ('Query',)]\n",
            "orders/cond.py": "from fastapi import Query, Security\n"
            "if True:\n    __all__ = ['Query']\nelse:\n    __all__ = ['Security']\n",
            "orders/only.py": "from fastapi import Depends as Shown\n"
            "__all__ = [n for n in dir() if not n.startswith('_')]\n",
        },
    )

    assert _flagged_types(violations) == "Alpha, Bravo"


def test_a_star_of_a_module_that_deletes_a_name_does_not_bind_it(make_fake_app) -> None:
    """A module that imports ``Depends`` and then ``del``s it holds no
    ``Depends``, so its star leaves the importing file's FastAPI ``Depends``
    alone; it was read as rebinding it to something unknown. A name the
    module binds again after its ``del`` is still rebound."""
    violations = _orders_violations(
        make_fake_app,
        """
        from typing import Annotated

        from fastapi import Depends, Security
        from fakeapp.inventory.models import Alpha, Bravo

        from .gone import *
        from .back import *

        def a(alpha: Annotated[Alpha, Depends()]): ...
        def b(bravo: Annotated[Bravo, Security()]): ...
        """,
        extra_files={
            "orders/gone.py": "from fastapi import Depends\ndel Depends\n",
            "orders/back.py": "from fastapi import Security\ndel Security\nSecurity = object\n",
        },
    )

    assert [v.message.split(" from ")[0] for v in violations] == ["orders imports type(s) Bravo"]


def test_a_star_binds_what_the_module_holds_when_it_runs(make_fake_app) -> None:
    """A star binds the names the module holds when it runs: not one the
    module assigns and then ``del``s (``gone``), which was read as rebinding
    the importing file's FastAPI ``Depends``, and the package's submodule the
    importing file loaded before the star (``pkS.deps``), which was read as
    not bound."""
    violations = _orders_violations(
        make_fake_app,
        """
        import fakeapp.orders.pkS.deps
        from typing import Annotated

        from fastapi import Depends
        from fakeapp.inventory.models import Alpha, Bravo

        from .gone import *
        from .pkS import *

        def a(alpha: Annotated[Alpha, Depends()]): ...
        def b(bravo: Annotated[Bravo, deps.Depends()]): ...
        """,
        extra_files={
            "orders/gone.py": "Depends = object\ndel Depends\n",
            "orders/pkS/__init__.py": "",
            "orders/pkS/deps.py": "from fastapi import Depends\n",
        },
    )

    assert violations == []


def test_from_a_package_import_name_takes_what_python_binds_last(make_fake_app) -> None:
    """``from pkg import deps`` takes the package's attribute ``deps``, which
    the first import of the submodule ``pkg.deps`` sets: the package's
    absolute import of it after its own ``class deps`` (``pk31``), the
    file's own import of it before the ``from`` (``pk7``, ``pk7b``), but not
    an import the package's ``class deps`` follows (``pk7c``). Verify read the
    package's own binding in the first three and the submodule in the last."""
    violations = _orders_violations(
        make_fake_app,
        """
        import fakeapp.orders.pk7.deps
        import fakeapp.orders.pk7b.deps
        from typing import Annotated

        from fakeapp.inventory.models import Alpha, Bravo, Charlie, Delta

        from .pk31 import deps as d31
        from .pk7 import deps as d7
        from .pk7b import deps as d7b
        from .pk7c import deps as d7c

        def a(alpha: Annotated[Alpha, d31.Depends()]): ...
        def b(bravo: Annotated[Bravo, d7.Depends()]): ...
        def c(charlie: Annotated[Charlie, d7b.Depends()]): ...
        def d(delta: Annotated[Delta, d7c.Depends()]): ...
        """,
        extra_files={
            "orders/pk31/__init__.py": "class deps:\n    Depends = staticmethod(lambda: None)\n"
            "import fakeapp.orders.pk31.deps\n",
            "orders/pk31/deps.py": "from fastapi import Depends\n",
            "orders/pk7/__init__.py": "class deps:\n    Depends = staticmethod(lambda: None)\n",
            "orders/pk7/deps.py": "from fastapi import Depends\n",
            "orders/pk7b/__init__.py": "from . import markers as deps\n",
            "orders/pk7b/markers.py": "from fastapi import Depends\n",
            "orders/pk7b/deps.py": "Depends = object\n",
            "orders/pk7c/__init__.py": "from . import deps\n"
            "class deps:\n    Depends = staticmethod(lambda: None)\n",
            "orders/pk7c/deps.py": "from fastapi import Depends\n",
        },
    )

    assert _flagged_types(violations) == "Charlie, Delta"


def test_a_package_importing_its_submodule_runs_the_imports_of_that_submodule(
    make_fake_app,
) -> None:
    """A package's first import of a submodule of its own runs that
    submodule's code, whose imports load more of its submodules then: in
    ``pkA`` the submodule ``m`` loads ``pkA.deps`` before ``from . import m
    as deps``, so the later ``import ...pkA.deps`` binds nothing; in ``pkB``
    ``m`` loads ``pkB.deps`` after ``class deps``, which the submodule then
    replaces; in ``pkC`` the ``class deps`` after it stays. Verify read the
    class in ``pkB``, and once it counted a package's own imports of its
    submodules, the submodule ``deps`` in ``pkA`` too."""
    violations = _orders_violations(
        make_fake_app,
        """
        from typing import Annotated

        from fakeapp.inventory.models import Alpha, Bravo, Charlie

        from .pkA import deps as da
        from .pkB import deps as db
        from .pkC import deps as dc

        def a(alpha: Annotated[Alpha, da.Depends()]): ...
        def b(bravo: Annotated[Bravo, db.Depends()]): ...
        def c(charlie: Annotated[Charlie, dc.Depends()]): ...
        """,
        extra_files={
            "orders/pkA/__init__.py": "from .m import *\nfrom . import m as deps\n"
            "import fakeapp.orders.pkA.deps\n",
            "orders/pkA/m.py": "from .deps import Depends as _unused\nfrom fastapi import Depends\n",
            "orders/pkA/deps.py": "Depends = object\n",
            "orders/pkB/__init__.py": "class deps:\n    Depends = staticmethod(lambda: None)\n"
            "from . import m\n",
            "orders/pkB/m.py": "import fakeapp.orders.pkB.deps\n",
            "orders/pkB/deps.py": "from fastapi import Depends\n",
            "orders/pkC/__init__.py": "from . import m\n"
            "class deps:\n    Depends = staticmethod(lambda: None)\n",
            "orders/pkC/m.py": "import fakeapp.orders.pkC.deps\n",
            "orders/pkC/deps.py": "from fastapi import Depends\n",
        },
    )

    assert [v.message.split(" from ")[0] for v in violations] == ["orders imports type(s) Charlie"]


def test_a_global_rebinding_counts_once_the_file_names_that_function(make_fake_app) -> None:
    """Any attribute read of a function's name counted as naming it, so an
    unrelated ``C.reset`` made ``reset``'s ``global`` rebinding count. Only
    a method is named by an attribute of its name."""
    violations = _orders_violations(
        make_fake_app,
        """
        from typing import Annotated

        from fastapi import Depends, Security
        from fakeapp.inventory.models import Alpha, Bravo

        def reset():
            global Depends
            Depends = object

        class C:
            reset = 1

            def swap(self):
                global Security
                Security = object

        C.reset
        C().swap()

        def a(alpha: Annotated[Alpha, Depends()]): ...
        def b(bravo: Annotated[Bravo, Security()]): ...
        """,
    )

    assert [v.message.split(" from ")[0] for v in violations] == ["orders imports type(s) Bravo"]


def test_a_listed_submodule_and_a_parametrized_model_base_are_what_python_reads(
    make_fake_app,
) -> None:
    """A star of a package whose ``__all__`` lists its submodule ``deps``
    binds that submodule, as ``from pkg import deps`` does; it was read as
    unknown. A generic model parametrized as a base (``Page[int]``) is a
    model; it was read as no class verify knows."""
    violations = _orders_violations(
        make_fake_app,
        """
        from typing import Annotated, Generic, TypeVar

        from fastapi import Depends
        from pydantic import BaseModel
        from fakeapp.inventory.models import Alpha, Bravo

        from .pk5 import *

        T = TypeVar("T")

        class Page(BaseModel, Generic[T]):
            pass

        class Params(Page[int]):
            alpha: Annotated[Alpha, Depends()]

        def b(bravo: Annotated[Bravo, deps.Depends()]): ...
        """,
        extra_files={
            "orders/pk5/__init__.py": "__all__ = ['deps']\n",
            "orders/pk5/deps.py": "from fastapi import Depends\n",
        },
    )

    assert violations == []


# ---------------------------------------------------------------------------
# Which loads of a submodule count: runtime code, as Python runs it
# ---------------------------------------------------------------------------

_DEPS_CLASS = "class deps:\n    Depends = staticmethod(lambda: None)\n"


def test_a_type_checking_import_loads_no_submodule(make_fake_app) -> None:
    """An import under ``if TYPE_CHECKING:`` never runs, so it binds no
    submodule in its package: ``from pkg import deps`` still takes the
    package's ``class deps``, and a star of the package binds no ``deps``.
    Verify counted such an import as a load of the submodule, in the file
    (``pk1``, ``pk3``) and in the package (``pk2``), and read FastAPI's
    ``Depends`` there."""
    violations = _orders_violations(
        make_fake_app,
        """
        from typing import TYPE_CHECKING, Annotated

        from fakeapp.inventory.models import Alpha, Bravo, Charlie

        if TYPE_CHECKING:
            import fakeapp.orders.pk1.deps
            import fakeapp.orders.pk3.deps

        from .pk1 import deps as d1
        from .pk2 import deps as d2
        from .pk3 import *

        def a(alpha: Annotated[Alpha, d1.Depends()]): ...
        def b(bravo: Annotated[Bravo, d2.Depends()]): ...
        def c(charlie: Annotated[Charlie, deps.Depends()]): ...
        """,
        extra_files={
            "orders/pk1/__init__.py": _DEPS_CLASS,
            "orders/pk1/deps.py": "from fastapi import Depends\n",
            "orders/pk2/__init__.py": _DEPS_CLASS + "from typing import TYPE_CHECKING\n"
            "if TYPE_CHECKING:\n    import fakeapp.orders.pk2.deps\n",
            "orders/pk2/deps.py": "from fastapi import Depends\n",
            "orders/pk3/__init__.py": "",
            "orders/pk3/deps.py": "from fastapi import Depends\n",
        },
    )

    assert _flagged_types(violations) == "Alpha, Bravo, Charlie"


def test_a_submodule_s_from_import_of_its_package_loads_the_named_submodule(
    make_fake_app,
) -> None:
    """``from . import markers`` in a package's submodule loads the
    submodule ``markers`` when the package holds no ``markers`` then, which
    binds it in the package, so a star of the package binds it too
    (``pkE``); verify did not count it. When the package binds ``markers``
    before importing that submodule, the import takes the package's class
    and loads nothing (``pkF``)."""
    violations = _orders_violations(
        make_fake_app,
        """
        from typing import Annotated

        from fakeapp.inventory.models import Alpha, Bravo

        from .pkE import *
        from .pkF import markers as mf

        def a(alpha: Annotated[Alpha, markers.Depends()]): ...
        def b(bravo: Annotated[Bravo, mf.Depends()]): ...
        """,
        extra_files={
            "orders/pkE/__init__.py": "from . import other\n",
            "orders/pkE/other.py": "from . import markers\n",
            "orders/pkE/markers.py": "from fastapi import Depends\n",
            "orders/pkF/__init__.py": _DEPS_CLASS.replace("deps", "markers")
            + "from . import other\n",
            "orders/pkF/other.py": "from . import markers\n",
            "orders/pkF/markers.py": "from fastapi import Depends\n",
        },
    )

    assert [v.message.split(" from ")[0] for v in violations] == ["orders imports type(s) Bravo"]


def test_the_importing_file_s_loads_count_with_what_their_code_loads(make_fake_app) -> None:
    """A file that imports ``pkg.other``, whose code imports ``pkg.deps``,
    loads ``pkg.deps`` too, which rebinds the package's ``class deps`` to the
    submodule before the file's ``from pkg import deps`` (``pkQ1``, by
    ``import`` and ``pkQ2``, by ``from``) or star (``pkQ3``). Verify counted
    only the file's own imports and read the class, or no ``dq3``; without
    the file's import of ``other`` the class stays (``pkC``)."""
    violations = _orders_violations(
        make_fake_app,
        """
        import fakeapp.orders.pkQ1.other
        import fakeapp.orders.pkQ3.other
        from typing import Annotated

        from fakeapp.inventory.models import Alpha, Bravo, Charlie, Delta

        from .pkQ2 import other as o2
        from .pkQ1 import deps as dq1
        from .pkQ2 import deps as dq2
        from .pkQ3 import *
        from .pkC import deps as dc

        def a(alpha: Annotated[Alpha, dq1.Depends()]): ...
        def b(bravo: Annotated[Bravo, dq2.Depends()]): ...
        def c(charlie: Annotated[Charlie, dq3.Depends()]): ...
        def d(delta: Annotated[Delta, dc.Depends()]): ...
        """,
        extra_files={
            "orders/pkQ1/__init__.py": _DEPS_CLASS,
            "orders/pkQ1/other.py": "import fakeapp.orders.pkQ1.deps\n",
            "orders/pkQ1/deps.py": "from fastapi import Depends\n",
            "orders/pkQ2/__init__.py": _DEPS_CLASS,
            "orders/pkQ2/other.py": "from .deps import Depends\n",
            "orders/pkQ2/deps.py": "from fastapi import Depends\n",
            "orders/pkQ3/__init__.py": "",
            "orders/pkQ3/other.py": "import fakeapp.orders.pkQ3.dq3\n",
            "orders/pkQ3/dq3.py": "from fastapi import Depends\n",
            "orders/pkC/__init__.py": _DEPS_CLASS,
            "orders/pkC/other.py": "import fakeapp.orders.pkC.deps\n",
            "orders/pkC/deps.py": "from fastapi import Depends\n",
        },
    )

    assert [v.message.split(" from ")[0] for v in violations] == ["orders imports type(s) Delta"]


def test_a_call_the_module_s_code_makes_may_load_a_submodule(make_fake_app) -> None:
    """``importlib.import_module`` of a literal name and a function the
    module's code calls by name load the submodule then, after the package's
    ``class deps``, which they rebind (``pk7``, ``pk8``); verify counted only
    import statements outside functions. A function never called loads
    nothing (``pk8b``)."""
    violations = _orders_violations(
        make_fake_app,
        """
        from typing import Annotated

        from fakeapp.inventory.models import Alpha, Bravo, Charlie

        from .pk7 import deps as d7
        from .pk8 import deps as d8
        from .pk8b import deps as d8b

        def a(alpha: Annotated[Alpha, d7.Depends()]): ...
        def b(bravo: Annotated[Bravo, d8.Depends()]): ...
        def c(charlie: Annotated[Charlie, d8b.Depends()]): ...
        """,
        extra_files={
            "orders/pk7/__init__.py": _DEPS_CLASS
            + "import importlib\nimportlib.import_module('fakeapp.orders.pk7.deps')\n",
            "orders/pk7/deps.py": "from fastapi import Depends\n",
            "orders/pk8/__init__.py": _DEPS_CLASS
            + "def load():\n    import fakeapp.orders.pk8.deps\nload()\n",
            "orders/pk8/deps.py": "from fastapi import Depends\n",
            "orders/pk8b/__init__.py": _DEPS_CLASS
            + "def load():\n    import fakeapp.orders.pk8b.deps\n",
            "orders/pk8b/deps.py": "from fastapi import Depends\n",
        },
    )

    assert [v.message.split(" from ")[0] for v in violations] == ["orders imports type(s) Charlie"]


def test_a_name_read_through_a_package_parses_only_the_files_it_leads_to(
    make_fake_app, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Reading ``Depends`` through a package that imports from 30 more
    submodules parsed every one of them, to count what their code loads,
    though no load there can change where ``Depends`` leads: only the
    package and ``deps`` are read now."""
    shared = "from .deps import Depends\n" + "".join(
        f"from .m{n} import Model{n}\n" for n in range(30)
    )
    parsed: list[Path] = []
    real_parse = verifier._parse_source

    def counting(path: Path) -> object:
        parsed.append(path)
        return real_parse(path)

    monkeypatch.setattr(_fastapi, "_parse_source", counting)
    violations = _orders_violations(
        make_fake_app,
        """
        from typing import Annotated

        from fakeapp.inventory.models import Alpha
        from fakeapp.shared import Depends

        def a(alpha: Annotated[Alpha, Depends()]): ...
        """,
        extra_files={
            "shared/__init__.py": shared,
            "shared/deps.py": "from fastapi import Depends\n",
            **{f"shared/m{n}.py": f"class Model{n}: ...\n" for n in range(30)},
        },
    )

    assert violations == []
    assert sorted(path.name for path in parsed if path.parent.name == "shared") == [
        "__init__.py",
        "deps.py",
    ]


# ---------------------------------------------------------------------------
# What a module holds once code that may not run ran: del, __all__, functions
# ---------------------------------------------------------------------------


def test_a_star_of_a_module_whose_del_may_not_run_counts_where_either_way_agrees(
    make_fake_app,
) -> None:
    """A ``del`` in an ``if`` or ``try`` of a star-imported module may or may
    not remove the name, so the star binds the module's FastAPI marker or
    nothing; after the file's own FastAPI import both leave the marker
    (``dl1``, ``dl2``), but verify read the name as unknown there. Where the
    two ways differ, after a plain class (``dl3``) or with no binding before
    the star (``dl5``), and for a direct import of the name (``dl1``), it
    stays unknown."""
    violations = _orders_violations(
        make_fake_app,
        """
        from typing import Annotated

        from fastapi import Depends, Security
        from fakeapp.inventory.models import Alpha, Bravo, Charlie, Delta, Echo

        from .plain import Plain
        from .dl1 import Depends as D4
        from .dl1 import *
        from .dl2 import *
        from .dl3 import *
        from .dl5 import *

        def a(alpha: Annotated[Alpha, Depends()]): ...
        def b(bravo: Annotated[Bravo, Security()]): ...
        def c(charlie: Annotated[Charlie, Plain()]): ...
        def d(delta: Annotated[Delta, D4()]): ...
        def e(echo: Annotated[Echo, Dep5()]): ...
        """,
        extra_files={
            "orders/plain.py": "class Plain:\n    def __init__(self, *a, **k): ...\n",
            "orders/dl1.py": "from fastapi import Depends\nif True:\n    del Depends\n",
            "orders/dl2.py": "from fastapi import Security\n"
            "try:\n    del Security\nexcept NameError:\n    pass\n",
            "orders/dl3.py": "from fastapi import Depends as Plain\nif True:\n    del Plain\n",
            "orders/dl5.py": "from fastapi import Depends as Dep5\nif True:\n    del Dep5\n",
        },
    )

    assert _flagged_types(violations) == "Charlie, Delta, Echo"


def test_a_literal_all_sorted_read_or_changed_by_a_function_never_run_stays_literal(
    make_fake_app,
) -> None:
    """A literal ``__all__`` the module sorts in place (``m1``), changes only
    in a function the file never names (``m2``) or only reads (``m3``)
    still lists the same names, so its star rebinds the plain markers
    imported before it to FastAPI's; verify read each as built some other
    way and kept the plain ones. A function the module calls does change
    it (``m4``), and a tuple has no ``sort``, so its module fails (``m5``)."""
    plain = "".join(
        f"class {name}:\n    def __init__(self, *a, **k): ...\n"
        for name in ("Depends", "Security", "Dep3", "Dep4", "Dep5")
    )
    violations = _orders_violations(
        make_fake_app,
        """
        from typing import Annotated

        from fakeapp.inventory.models import Alpha, Bravo, Charlie, Delta, Echo

        from .plain import Dep3, Dep4, Dep5, Depends, Security
        from .m1 import *
        from .m2 import *
        from .m3 import *
        from .m4 import *
        from .m5 import *

        def a(alpha: Annotated[Alpha, Depends()]): ...
        def b(bravo: Annotated[Bravo, Security()]): ...
        def c(charlie: Annotated[Charlie, Dep3()]): ...
        def d(delta: Annotated[Delta, Dep4()]): ...
        def e(echo: Annotated[Echo, Dep5()]): ...
        """,
        extra_files={
            "orders/plain.py": plain,
            "orders/m1.py": "from fastapi import Depends, Query\n"
            "__all__ = ['Query', 'Depends']\n__all__.sort()\n",
            "orders/m2.py": "from fastapi import Query, Security\n"
            "__all__ = ['Query', 'Security']\ndef more():\n    __all__.append('X')\n",
            "orders/m3.py": "from fastapi import Depends as Dep3\n"
            "__all__ = ['Dep3']\nfirst = __all__[0]\nat = __all__.index('Dep3')\n",
            "orders/m4.py": "from fastapi import Depends as Dep4\n"
            "__all__ = ['Dep4']\ndef less():\n    __all__.remove('Dep4')\nless()\n",
            "orders/m5.py": "from fastapi import Depends as Dep5\n__all__ = ('Dep5',)\n__all__.sort()\n",
        },
    )

    assert _flagged_types(violations) == "Delta, Echo"


def test_a_function_named_by_an_attribute_of_the_module_may_rebind_a_marker(
    make_fake_app,
) -> None:
    """``sys.modules[__name__].reset()`` calls the module's ``reset``, whose
    ``global`` rebinding then replaces ``Depends``; verify counted a
    function only named by its name, and read FastAPI's ``Depends``. An
    attribute read on a name, such as a class's ``C.other``, is no such
    call of the module's ``other``."""
    violations = _orders_violations(
        make_fake_app,
        """
        import sys
        from typing import Annotated

        from fastapi import Depends, Security
        from fakeapp.inventory.models import Alpha, Bravo

        def reset():
            global Depends
            Depends = object

        def other():
            global Security
            Security = object

        class C:
            other = 1

        sys.modules[__name__].reset()
        C.other

        def a(alpha: Annotated[Alpha, Depends()]): ...
        def b(bravo: Annotated[Bravo, Security()]): ...
        """,
    )

    assert [v.message.split(" from ")[0] for v in violations] == ["orders imports type(s) Alpha"]


def test_a_read_the_follow_limit_cut_is_kept_for_reads_that_start_as_deep(
    make_fake_app, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Twenty files of ``orders`` subclass a model 101 re-exports away, one
    past the limit. An answer the cut changed was never kept, so each file
    read the whole chain again, and on an app whose files share a chain
    past the limit verify ran several times slower than one under it. Read
    again from as deep, it gives the same answer, so it is kept for that."""
    lib = {f"lib/x{i}.py": f"from .x{i + 1} import M\n" for i in range(100)}
    lib["lib/x100.py"] = "from pydantic import BaseModel\nclass M(BaseModel): ...\n"
    asker = (
        "from typing import Annotated\nfrom fastapi import Depends\n"
        "from fakeapp.inventory.models import Alpha\nfrom fakeapp.lib.x0 import M\n\n"
        "class Params(M):\n    alpha: Annotated[Alpha, Depends()]\n"
    )
    lookups = 0
    real_lookup = _fastapi._Names._lookup

    def counting(self: _fastapi._Names, *args: object) -> object:
        nonlocal lookups
        lookups += 1
        return real_lookup(self, *args)  # type: ignore[arg-type]

    monkeypatch.setattr(_fastapi._Names, "_lookup", counting)

    with caplog.at_level(logging.WARNING, logger="modulith.verifier"):
        violations = _orders_violations(
            make_fake_app,
            asker,
            extra_files={
                **lib,
                "lib/__init__.py": "",
                **{f"orders/r{n}.py": asker for n in range(1, 20)},
            },
        )

    assert [v.message.split(" from ")[0] for v in violations] == [
        "orders imports type(s) Alpha"
    ] * 20
    assert len([r for r in caplog.records if "past the limit" in r.getMessage()]) == 1
    assert lookups < 400


@pytest.mark.parametrize("pa_first", [True, False])
def test_a_class_the_cut_changed_is_reused_only_by_a_read_from_as_deep(
    make_fake_app, pa_first: bool
) -> None:
    """``A`` and ``C(A)`` share a file that ``orders`` reaches 3 files deep
    through ``p0`` and 2 through ``q0``, and ``A``'s base is a model 98 files
    on, so ``PA(A)`` is read past the limit and ``PC(C)`` within it. Reading
    ``C`` reads ``A`` first; that read took the answer the cut gave ``A`` for
    a read one file deeper, so with ``PA`` above ``PC`` verify read ``PC`` as
    no model and flagged ``Gadget``, which FastAPI calls for it."""
    files = {f"inventory/x{i}.py": f"from .x{i + 1} import M\n" for i in range(97)}
    files["inventory/x97.py"] = "from pydantic import BaseModel\nclass M(BaseModel): ...\n"
    files["inventory/f.py"] = "from .x0 import M\nclass A(M): ...\nclass C(A): ...\n"
    files["inventory/p0.py"] = "from .p1 import A\n"
    files["inventory/p1.py"] = "from .f import A\n"
    files["inventory/q0.py"] = "from .f import C\n"
    files["inventory/kit.py"] = "class Alpha: ...\nclass Gadget: ...\n"
    pa = "class PA(A):\n    alpha: Annotated[Alpha, Depends()]\n"
    pc = "class PC(C):\n    gadget: Annotated[Gadget, Depends()]\n"
    orders = (
        "from typing import Annotated\nfrom fastapi import Depends\n"
        "from fakeapp.inventory.kit import Alpha, Gadget\n"
        "from fakeapp.inventory.p0 import A\nfrom fakeapp.inventory.q0 import C\n\n"
        + (pa + pc if pa_first else pc + pa)
    )

    violations = _orders_violations(make_fake_app, orders, extra_files=files)

    assert [v.message.split(" from ")[0] for v in violations] == ["orders imports type(s) Alpha"]


def test_the_follow_limit_counts_a_chain_that_mixes_imports_bases_and_marker_variables(
    make_fake_app, caplog: pytest.LogCaptureFixture
) -> None:
    """A model base read through re-exports, or a marker variable's call
    read in a file reached through them, is as many files deep as the
    re-exports took, so one limit of 100 files counts the whole chain:
    re-exports alternating with class hops (``p``, ``q``), 50 re-exports
    then class hops (``r``), re-exports of a ``dep = Depends()`` whose
    ``Depends`` is re-exported again (``s``, ``t``). Each hop of another
    kind started counting afresh, so 101 files of such a chain were
    followed, up to 199."""
    lib: dict[str, str] = {"lib/__init__.py": ""}
    for chain, length, reexports in (("p", 100, None), ("q", 101, None), ("r", 101, 50)):
        for i in range(length):
            following = f"{chain}{i + 1}"
            if i == length - 1:
                source = "from pydantic import BaseModel as B\nclass M(B): ...\n"
            elif (i % 2 if reexports is None else i < reexports) == 1:
                source = f"from .{following} import M\n"
            else:
                source = f"from .{following} import M as B\nclass M(B): ...\n"
            lib[f"lib/{chain}{i}.py"] = source
    for chain, length in (("s", 59), ("u", 60)):
        for i in range(length - 1):
            lib[f"lib/{chain}{i}.py"] = f"from .{chain}{i + 1} import dep\n"
        lib[f"lib/{chain}{length - 1}.py"] = f"from .{chain}t0 import Depends\ndep = Depends()\n"
        for i in range(41):
            lib[f"lib/{chain}t{i}.py"] = (
                "from fastapi import Depends\n"
                if i == 40
                else f"from .{chain}t{i + 1} import Depends\n"
            )
    with caplog.at_level(logging.WARNING, logger="modulith.verifier"):
        violations = _orders_violations(
            make_fake_app,
            """
            from typing import Annotated

            from fastapi import Depends
            from fakeapp.inventory.models import Alpha, Bravo, Charlie, Delta, Echo
            from fakeapp.lib.p0 import M as P100
            from fakeapp.lib.q0 import M as Q101
            from fakeapp.lib.r0 import M as R101
            from fakeapp.lib.s0 import dep as s100
            from fakeapp.lib.u0 import dep as u101

            class Followed(P100):
                alpha: Annotated[Alpha, Depends()]

            class Cut(Q101):
                bravo: Annotated[Bravo, Depends()]

            class CutToo(R101):
                charlie: Annotated[Charlie, Depends()]

            def d(delta: Annotated[Delta, s100]): ...
            def e(echo: Annotated[Echo, u101]): ...
            """,
            extra_files=lib,
        )

    assert _flagged_types(violations) == "Bravo, Charlie, Echo"
    assert [r.getMessage() for r in caplog.records if "past the limit" in r.getMessage()]


def test_a_model_base_an_import_cycle_binds_last_is_no_model(
    make_fake_app, caplog: pytest.LogCaptureFixture
) -> None:
    """``a`` defines ``class Base(BaseModel)``, then binds ``Base`` again by
    ``from .b import Base``, which ``b`` imports back from ``a``. Following
    that import went round the cycle without end: Python's recursion limit
    dropped the route file's runtime uses (``Bravo`` flagged), and once each
    hop counted as files deep, the follow limit cut it with a warning naming
    whichever file the order of reading reached last. A cycle of imports
    holds no model, as a class being read is of no kind."""
    with caplog.at_level(logging.WARNING, logger="modulith.verifier"):
        violations = _orders_violations(
            make_fake_app,
            """
            from typing import Annotated

            from fastapi import Depends
            from fakeapp.inventory.models import Alpha, Bravo

            from .a import Base

            class Params(Base):
                alpha: Annotated[Alpha, Depends()]

            def ep(bravo: Annotated[Bravo, Depends()]): ...
            """,
            extra_files={
                "orders/a.py": "from pydantic import BaseModel\nclass Base(BaseModel): ...\n"
                "from .b import Base\n",
                "orders/b.py": "from .a import Base\n",
            },
        )

    assert [v.message.split(" from ")[0] for v in violations] == ["orders imports type(s) Alpha"]
    assert not [r for r in caplog.records if "past the limit" in r.getMessage()]
