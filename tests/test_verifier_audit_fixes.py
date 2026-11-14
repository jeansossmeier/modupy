"""Regression tests for the boundary verifier and ``modulith audit``: what
each one reads from disk, and that the two agree on what a module is.

Every behavioral test here failed against the pre-fix code for the reason its
own docstring describes.
"""

from __future__ import annotations

from pathlib import Path
from textwrap import dedent

from modulith.audit import audit_codebase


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
