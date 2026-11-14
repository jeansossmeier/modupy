"""Regression tests for the boundary verifier and ``modulith audit``: what
each one reads from disk, and that the two agree on what a module is.

Every behavioral test here failed against the pre-fix code for the reason its
own docstring describes.
"""

from __future__ import annotations

from pathlib import Path
from textwrap import dedent

from typer.testing import CliRunner

from modulith.audit import audit_codebase
from modulith.cli import app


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


def test_audit_scans_test_directories_inside_a_module(tmp_path: Path) -> None:
    """The verifier scans every file below a module's package, colocated tests
    included, and reports their boundary violations. The audit skipped every
    ``tests/`` directory, so it never listed those imports."""
    root = tmp_path / "myapp"
    _write(root, "__init__.py", "")
    _write(root, "orders/__init__.py", "")
    _write(root, "orders/tests/test_orders.py", "from myapp.inventory import _reserved\n")
    _write(root, "inventory/__init__.py", "_reserved = 1\n")
    _write(root, "tests/test_app.py", "from myapp.inventory import _reserved\n")

    result = audit_codebase(root)

    assert [(src, tgt, count) for src, tgt, count, _s in result.cross_module_imports] == [
        ("orders", "inventory", 1)
    ]
    assert "tests" not in result.proposed_modules


def test_audit_cli_warns_when_only_root_files_were_found(tmp_path: Path) -> None:
    """With root files in no module, a package of loose files has no module
    candidate at all; the CLI says why the score is withheld."""
    root = tmp_path / "solo"
    _write(root, "__init__.py", "")
    _write(root, "a.py", "from solo.b import thing\n")
    _write(root, "b.py", "thing = 1\n")

    result = CliRunner().invoke(app, ["audit", str(root), "--output", str(tmp_path / "M.md")])

    assert result.exit_code == 0, result.output
    assert "readiness score: n/a" in result.stdout
    assert "no module candidate was found" in result.stderr
