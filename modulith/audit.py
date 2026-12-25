"""The `modulith audit` command implementation.

Analyzes an existing Python codebase non-destructively. Produces a
Markdown report that a team can read on Friday afternoon, generate a
baseline from on Monday, and start tightening over weeks.

This is the single biggest adoption lever for brownfield projects.
Without it, modulith is "for new projects only" — which kills the
addressable market.

The whole pipeline is static: files are parsed with ``ast``, never
imported, so auditing an unknown codebase is always safe.

Output sections (in priority order):

  1. Executive summary: readiness score, biggest issues
  2. Proposed module structure: based on directory layout
  3. Cross-module imports that would become violations
  4. Shared database tables that need ownership decisions
  5. Listener-shaped patterns already in the code (for events conversion)
  6. Recommended migration steps
"""

from __future__ import annotations

import ast
import logging
import os
import sys
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path

from .builtin.verifier import (
    CONTRACTS_MODULE,
    ImportRecord,
    _file_package,
    _ImportCollector,
    _parse_source,
    _table_refs_from_tree,
)
from .discovery import _TEST_PACKAGES

logger = logging.getLogger("modulith.audit")

# Directories that never contain application source worth auditing, at any
# depth.
_SKIP_DIRS = frozenset(
    {
        "__pycache__",
        ".venv",
        ".git",
        ".tox",
        "node_modules",
        ".mypy_cache",
    }
)

# Test directories directly under the audited root are skipped, packages too:
# their contents are real source, they are just not module candidates, as
# discovery does not make them modules. Left in, a ``tests/`` directory becomes
# a proposed module and every ``from myapp.orders import ...`` inside it is
# reported as a cross-module import that would become a boundary violation. A
# test directory inside a module is part of that module and is scanned, as the
# verifier scans it.
_TEST_DIRS = _TEST_PACKAGES

# Build output and a virtualenv under these names, skipped only directly under
# a root that is not a package (a project root): inside a package they are
# ordinary subpackage names (``myapp/ci/build/``), as for ``modulith verify``.
# A virtualenv anywhere is known by its ``pyvenv.cfg``.
_ROOT_SKIP_DIRS = frozenset({"venv", "build", "dist"})

# Top-level directories that hold Python but are never the application package.
# Only consulted when deciding whether a project root wraps a single package.
_NON_APPLICATION_DIRS = (
    _SKIP_DIRS
    | _ROOT_SKIP_DIRS
    | _TEST_DIRS
    | {
        "docs",
        "doc",
        "scripts",
        "examples",
        "example",
        "migrations",
        "alembic",
        "env",
        "site-packages",
    }
)

# Function-name prefixes that suggest an event-handler shape.
_LISTENER_PREFIXES = ("on_", "handle_", "process_")

# Decorator name fragments that suggest signal/observer wiring.
_LISTENER_DECORATORS = ("receiver", "signal", "listener", "connect", "subscribe")


# ---------------------------------------------------------------------------
# Audit results
# ---------------------------------------------------------------------------


@dataclass
class AuditResult:
    """Complete analysis output for the report generator."""

    # Top-level metric: percentage 0-100
    readiness_score: int

    # Each entry: {module_candidate: [files_in_it]}
    proposed_modules: dict[str, list[Path]]

    # Each: (source_module, target_module, count, sample_file)
    cross_module_imports: list[tuple[str, str, int, Path]]

    # Tables referenced from more than one proposed module
    shared_tables: list[str]

    # Files containing functions that look like they could become listeners
    listener_candidates: list[Path]

    # How many .py files the audit successfully parsed (excludes files that
    # failed to parse — see parse_failures). Zero means the audited path
    # contained no Python at all (wrong path, docs-only dir, empty
    # scaffold) — the readiness score is meaningless then and the report
    # must say so instead of a confident 100/100.
    files_scanned: int = 0

    # Files that failed to parse (syntax/encoding errors) and were excluded
    # from every analysis stage. Disclosed so a confident-looking report
    # doesn't silently hide that some of the codebase was never analyzed.
    parse_failures: list[Path] = field(default_factory=list)

    # The resolved directory whose top-level subdirectories were the module
    # candidates.
    audited_root: Path | None = None

    # Packages below the audited root that imports name but that are not
    # module candidates (``shopkit`` when auditing above ``src/shopkit``).
    # Those imports cannot be attributed to a candidate and are dropped.
    unresolved_packages: list[str] = field(default_factory=list)

    @property
    def score_applicable(self) -> bool:
        """Whether ``readiness_score`` measures anything.

        With fewer than two module candidates every import stays inside one
        module, so the formula's 100 reflects the layout, not the coupling.
        When no import crosses candidates but some name a package below the
        root that is not a candidate, the audit ran above the application
        and the 100 counts only the imports it could not see.
        """
        if len(self._module_candidates) < 2:
            return False
        return bool(self.cross_module_imports) or not self.unresolved_packages

    @property
    def _module_candidates(self) -> list[str]:
        """Proposed modules that can hold a boundary.

        Leaves out a directory of loose scripts (no ``__init__.py``, no
        subdirectories with Python), such as ``tools/`` beside the
        application package.
        """
        root = self.audited_root
        if root is None:
            return sorted(self.proposed_modules)
        return sorted(
            module
            for module, files in self.proposed_modules.items()
            if not all(f.parent == root / module and f.name != "__init__.py" for f in files)
        )


def find_audit_root(path: Path) -> Path:
    """The directory whose subdirectories should be the module candidates.

    Used for a bare ``modulith audit`` at a project root. ``path`` itself
    when it is a package. Otherwise ``src/`` holding one package resolves to
    that package, then a single top-level package among the application
    directories, then a lone application directory, so the whole application
    is not proposed as one module and loose-script directories (``tools/``,
    ``bin/``) beside the package do not keep the project root. Tests, docs,
    scripts, examples, migrations, virtualenvs, hidden, build and unreadable
    directories are ignored when deciding; files directly under the project
    root (``manage.py``) are not audited once it descends.
    """
    root = path.resolve()
    if (root / "__init__.py").exists():
        return root
    candidates = _application_dirs(root)
    src = root / "src"
    if src in candidates and not (src / "__init__.py").exists():
        inner = _application_dirs(src)
        if len(inner) == 1:
            return inner[0]
        if len(candidates) == 1:
            return src
    packages = [child for child in candidates if (child / "__init__.py").exists()]
    if len(packages) == 1:
        return packages[0]
    if len(candidates) == 1:
        return candidates[0]
    applications = [child for child in candidates if not _is_script_dir(child)]
    return applications[0] if len(applications) == 1 else root


def _is_script_dir(directory: Path) -> bool:
    """No ``__init__.py`` and every ``.py`` file directly inside: loose scripts."""
    return all(f.parent == directory and f.name != "__init__.py" for f in _iter_py_files(directory))


def _application_dirs(root: Path) -> list[Path]:
    return [child for child in sorted(root.iterdir()) if _is_application_dir(child)]


def _is_application_dir(child: Path) -> bool:
    try:
        return (
            child.is_dir()
            and not child.name.startswith(".")
            and child.name not in _NON_APPLICATION_DIRS
            and not child.name.endswith(".egg-info")
            and not (child / "pyvenv.cfg").exists()
            and bool(_iter_py_files(child))
        )
    except OSError:
        # A directory the user cannot search (a bind-mounted ``pgdata/``)
        # holds nothing the audit could read anyway.
        return False


def audit_codebase(
    root: Path, contracts_module: str = CONTRACTS_MODULE, package: str | None = None
) -> AuditResult:
    """Run the full audit pipeline over a directory tree.

    Walks ``root`` for ``.py`` files, parses each with ``ast``, and derives
    the proposed module structure, cross-module imports, shared tables,
    listener candidates, and a readiness score. Files that fail to parse
    are excluded from analysis and reported separately in
    ``parse_failures`` rather than silently counted as scanned.

    *contracts_module* is the name exempted from cross-module coupling —
    honor a codebase's already-configured ``[tool.modulith].contracts_module``
    (mid-migration) instead of always assuming the default ``"contracts"``.

    ``package`` is the dotted name ``root`` is imported by, as
    ``[tool.modulith].package`` gives it, and defaults to ``root.name``. For
    that, ``root`` is resolved first: a relative root like ``Path(".")`` has
    an empty name, which would make every ``rootpkg.module`` import look
    external and fabricate a perfect readiness score.

    ``root`` is audited as given; ``find_audit_root`` picks the application
    package out of a project root. When the result holds a single module
    candidate, ``score_applicable`` is False and the report withholds the
    score.
    """
    root = root.resolve()
    package = package or root.name
    files = _iter_py_files(root)
    scans, failures = _scan_files(root, files, package)
    proposed = _propose_module_structure(root, list(scans))
    cross = _find_cross_module_imports(root, scans, proposed, contracts_module, package)
    shared = _find_shared_tables(root, scans, contracts_module)
    listeners = sorted(path for path, scan in scans.items() if scan.listener_shaped)
    score = _compute_readiness_score(cross, listeners)
    unresolved = _find_unresolved_packages(root, scans, set(proposed))
    return AuditResult(
        unresolved_packages=unresolved,
        readiness_score=score,
        proposed_modules=proposed,
        cross_module_imports=cross,
        shared_tables=shared,
        listener_candidates=listeners,
        files_scanned=len(scans),
        parse_failures=failures,
        audited_root=root,
    )


@dataclass
class _FileScan:
    """What the analysis stages read from one parsed file."""

    imports: list[ImportRecord]
    tables: set[str]
    listener_shaped: bool  # holds a function that looks like an event handler


def _scan_files(
    root: Path, files: list[Path], package: str
) -> tuple[dict[Path, _FileScan], list[Path]]:
    """Parse and walk each file once: ``(scans of the parsed files, failures)``.

    Every stage reads these scans, so ``files_scanned``/``parse_failures``
    reflect what was analyzed. A file that parses but nests an expression
    past the recursion limit cannot be walked, so it fails here too.
    """
    scans: dict[Path, _FileScan] = {}
    failures: list[Path] = []
    for path in files:
        tree = _parse(path)
        try:
            if tree is not None:
                scans[path] = _FileScan(
                    _imports(root, path, tree, package),
                    _string_table_refs(tree),
                    _has_listener_shape(tree),
                )
                continue
        except RecursionError:
            pass
        failures.append(path)
    return scans, failures


# ---------------------------------------------------------------------------
# File discovery + module mapping
# ---------------------------------------------------------------------------


def _iter_py_files(root: Path) -> list[Path]:
    """All ``.py`` files under ``root``, skipping vendored dirs and virtualenvs,
    and directly under ``root`` test directories and, in a ``root`` that is not
    a package, build output (see ``_ROOT_SKIP_DIRS``)."""
    skip = _SKIP_DIRS | _TEST_DIRS
    if not (root / "__init__.py").exists():
        skip |= _ROOT_SKIP_DIRS
    files: list[Path] = []
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = [
            name
            for name in dirnames
            if name not in skip and not os.path.exists(os.path.join(dirpath, name, "pyvenv.cfg"))
        ]
        skip = _SKIP_DIRS  # the root-only names apply to the root's own children
        files.extend(Path(dirpath, name) for name in filenames if name.endswith(".py"))
    return sorted(files)


def _module_of(root: Path, path: Path) -> str | None:
    """The proposed module a file belongs to, if any.

    A top-level directory under ``root`` is a module candidate. Files directly
    under ``root`` (``main.py``) belong to no module, as files directly in the
    application package belong to none for the verifier.
    """
    rel = path.relative_to(root)
    return rel.parts[0] if len(rel.parts) > 1 else None


def _imports(root: Path, path: Path, tree: ast.Module, root_package: str) -> list[ImportRecord]:
    """The imports in *tree*, with submodules of *root_package* looked up below *root*.

    The audited code is not importable in this process (nor should it be),
    so ``sys.path`` cannot tell ``from pkg import orders`` the submodule from
    an attribute of ``pkg``; the audited tree itself can.
    """
    root_is_package = (root / "__init__.py").exists()

    def package_dir(package: str) -> Path | None:
        if f"{package}.".startswith(f"{root_package}."):
            directory = root.joinpath(*package[len(root_package) + 1 :].split("."))
        elif root_is_package:
            return None
        else:
            directory = root.joinpath(*package.split("."))
        return directory if directory.is_dir() else None

    collector = _ImportCollector(path, _file_package(root, root_package, path), package_dir)
    collector.visit(tree)
    return collector.records


def _parse(path: Path) -> ast.Module | None:
    """Parse a file to an AST, returning None on unreadable/invalid source."""
    try:
        return _parse_source(path)
    except (SyntaxError, OSError) as exc:
        logger.debug("skipping unparseable file %s: %s", path, exc)
        return None


# ---------------------------------------------------------------------------
# Analysis pipeline stages
# ---------------------------------------------------------------------------


def _propose_module_structure(root: Path, files: list[Path]) -> dict[str, list[Path]]:
    """Group files by their top-level directory under ``root``."""
    modules: dict[str, list[Path]] = defaultdict(list)
    for path in files:
        module = _module_of(root, path)
        if module is not None:
            modules[module].append(path)
    return dict(modules)


def _target_module(
    dotted: str,
    root_package: str,
    module_names: set[str],
    root_is_package: bool,
) -> str | None:
    """Map a dotted import path to a proposed module name, if it is one.

    A bare top-level import (``import types``) that merely *shares a name*
    with a local module directory must not count as internal coupling: when
    the audited root is itself a package, its children are only importable as
    ``root.child``, so bare names are external by construction; in a flat
    (non-package) layout a bare name can be local, but a stdlib name is
    resolved as stdlib, not as coupling.
    """
    if dotted.startswith(f"{root_package}."):
        candidate = dotted[len(root_package) + 1 :].partition(".")[0]
    else:
        candidate = dotted.partition(".")[0]
        if root_is_package or candidate in sys.stdlib_module_names:
            return None
    return candidate if candidate in module_names else None


def _find_unresolved_packages(
    root: Path, scans: dict[Path, _FileScan], module_names: set[str]
) -> list[str]:
    """Directories below a non-package ``root`` that absolute imports name
    but that are not module candidates, so ``_target_module`` drops them."""
    if (root / "__init__.py").exists():
        return []
    nested = {part for path in scans for part in path.relative_to(root).parts[:-1]}
    nested -= module_names
    found: set[str] = set()
    for scan in scans.values():
        found.update(
            head
            for record in scan.imports
            if (head := record.target_module.split(".")[0]) in nested
        )
    return sorted(found)


def _find_cross_module_imports(
    root: Path,
    scans: dict[Path, _FileScan],
    modules: dict[str, list[Path]],
    contracts_module: str,
    package: str,
) -> list[tuple[str, str, int, Path]]:
    """Find imports that cross proposed module boundaries.

    Returns ``(source_module, target_module, count, sample_file)`` tuples,
    worst offenders (highest count) first.
    """
    module_names = set(modules)
    counts: dict[tuple[str, str], int] = defaultdict(int)
    samples: dict[tuple[str, str], Path] = {}
    root_is_package = (root / "__init__.py").exists()

    for path, scan in scans.items():
        source_module = _module_of(root, path)
        if source_module is None:
            continue
        for record in scan.imports:
            target = _target_module(record.target_module, package, module_names, root_is_package)
            if target is None or target == source_module:
                continue
            # An attribute use of a module this file's import already counted.
            if record.via is not None and target == _target_module(
                record.via, package, module_names, root_is_package
            ):
                continue
            # The conventional contracts module is the sanctioned shared
            # dependency that survives a process split — importing it is the
            # prescribed pattern, so it must not count as coupling (mirrors the
            # verifier's rule-4 exemption and the doctor readiness metric).
            # Honors a codebase's already-configured contracts_module name
            # instead of always assuming the "contracts" default.
            if target == contracts_module:
                continue
            key = (source_module, target)
            counts[key] += 1
            samples.setdefault(key, path)

    edges = [(src, tgt, count, samples[(src, tgt)]) for (src, tgt), count in counts.items()]
    edges.sort(key=lambda e: (-e[2], e[0], e[1]))
    return edges


def _string_table_refs(tree: ast.Module) -> set[str]:
    return {name for name, _line, _kind in _table_refs_from_tree(tree)}


def _find_shared_tables(
    root: Path, scans: dict[Path, _FileScan], contracts_module: str = CONTRACTS_MODULE
) -> list[str]:
    """Tables referenced from more than one proposed module.

    The contracts module is excluded from the sharing computation, mirroring
    the exemption ``_find_cross_module_imports`` already gives contracts
    imports: extraction always copies the contracts module alongside the
    extracted module (``extract.py``'s ``_populate_extraction``), so a table
    defined/referenced only in contracts is never actually left behind.
    """
    table_modules: dict[str, set[str]] = defaultdict(set)
    for path, scan in scans.items():
        module = _module_of(root, path)
        if module is None or module == contracts_module:
            continue
        for table in scan.tables:
            table_modules[table].add(module)
    return sorted(t for t, mods in table_modules.items() if len(mods) > 1)


def _is_listener_shaped(node: ast.FunctionDef | ast.AsyncFunctionDef) -> bool:
    """True if a function name or decorator suggests an event-handler shape."""
    if node.name.startswith(_LISTENER_PREFIXES):
        return True
    for decorator in node.decorator_list:
        name = _decorator_name(decorator).lower()
        if any(fragment in name for fragment in _LISTENER_DECORATORS):
            return True
    return False


def _decorator_name(decorator: ast.expr) -> str:
    """Best-effort dotted/attr name of a decorator expression."""
    if isinstance(decorator, ast.Name):
        return decorator.id
    if isinstance(decorator, ast.Attribute):
        return decorator.attr
    if isinstance(decorator, ast.Call):
        return _decorator_name(decorator.func)
    return ""


def _has_listener_shape(tree: ast.Module) -> bool:
    """Whether a file contains at least one listener-shaped function."""
    return any(
        isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef) and _is_listener_shaped(node)
        for node in ast.walk(tree)
    )


def _compute_readiness_score(
    cross_module_imports: list[tuple[str, str, int, Path]],
    listener_candidates: list[Path],
) -> int:
    """Score migration readiness 0-100.

    The signal is the balance between *direct* cross-module coupling (every
    cross-module import is a future boundary violation) and *event-shaped*
    code already present (listener candidates — the patterns that convert
    cleanly to events). A codebase with no cross-module interaction at all
    is already modular, so it scores 100 — note this branch also fires for
    an empty tree and for a single module candidate, where no import can
    cross a boundary; ``AuditResult.score_applicable`` is False for both and
    ``render_report`` withholds the score. Shared tables are deliberately not part of the formula; the
    report carries a caveat when they exist.
    """
    direct = sum(count for _src, _tgt, count, _sample in cross_module_imports)
    event_like = len(listener_candidates)
    total = direct + event_like
    if total == 0:
        return 100
    return round(100 * event_like / total)


# ---------------------------------------------------------------------------
# Report generation
# ---------------------------------------------------------------------------


def render_report(result: AuditResult) -> str:
    """Render an AuditResult as Markdown.

    Pure function of its input (no timestamps, and file paths relative to the
    audited root) so output is reproducible and easy to diff between runs and
    machines — a team can commit the report and watch the readiness score
    climb.
    """
    root = result.audited_root

    def shown(path: Path) -> str:
        if root is not None and path.is_relative_to(root):
            return path.relative_to(root).as_posix()
        return str(path)

    lines: list[str] = ["# modupy Audit Report", ""]

    # Summary
    score = f"{result.readiness_score}/100" if result.score_applicable else "not applicable"
    lines += ["## Summary", ""]
    if root is not None:
        lines += [f"Audited root: `{root.name}`", ""]
    lines += [f"**Readiness score: {score}**", ""]
    if result.files_scanned == 0:
        lines += [
            "**Warning: no Python files were found under the audited path.** "
            "The readiness score is meaningless for an empty tree — check that "
            "the path points at your codebase.",
            "",
        ]
    warning = single_module_warning(result)
    if warning is not None:
        lines += [f"**Warning: {warning}**", ""]
    lines += [
        (
            f"Your codebase is approximately {result.readiness_score}% ready for "
            "modupy adoption. Top blockers:"
            if result.score_applicable
            else "Top blockers:"
        ),
        "",
        f"  - {len(result.cross_module_imports)} cross-module import pattern(s) "
        "(should become events)",
        f"  - {len(result.shared_tables)} shared database table(s) (need ownership decisions)",
        "",
    ]
    if result.shared_tables:
        lines += [
            "Note: the readiness score reflects the import/listener balance only — "
            "shared-table entanglement is listed as a blocker but is not included "
            "in the score.",
            "",
        ]
    if result.parse_failures:
        lines += [
            f"**Warning: {len(result.parse_failures)} file(s) could not be parsed** "
            "and were excluded from this report (fix the syntax error and re-run "
            "for full coverage):",
            "",
        ]
        lines += [f"  - `{shown(path)}`" for path in result.parse_failures]
        lines.append("")

    # Proposed module structure
    lines += ["## Proposed Module Structure", ""]
    if result.proposed_modules:
        for module in sorted(result.proposed_modules):
            file_count = len(result.proposed_modules[module])
            lines.append(f"- `{module}` ({file_count} file{'s' if file_count != 1 else ''})")
    else:
        lines.append("None — no Python modules detected.")
    lines.append("")

    # Cross-module violations
    lines += ["## Cross-Module Imports (would become violations)", ""]
    if result.cross_module_imports:
        lines += ["| From | To | Count | Sample |", "| --- | --- | --- | --- |"]
        for src, tgt, count, sample in result.cross_module_imports:
            lines.append(f"| `{src}` | `{tgt}` | {count} | `{shown(sample)}` |")
    else:
        lines.append("None — no cross-module imports detected.")
    lines.append("")

    # Shared tables
    lines += ["## Shared Tables (need ownership decisions)", ""]
    if result.shared_tables:
        lines += [f"- `{table}`" for table in result.shared_tables]
    else:
        lines.append("None — no tables referenced from multiple modules.")
    lines.append("")

    # Listener candidates
    lines += ["## Listener-Shaped Code (events conversion candidates)", ""]
    if result.listener_candidates:
        lines += [f"- `{shown(path)}`" for path in result.listener_candidates]
    else:
        lines.append("None detected.")
    lines.append("")

    # Next steps
    lines += [
        "## Recommended Next Steps",
        "",
        "1. Run `modulith verify --mode=ratchet --update-baseline` to grandfather "
        "existing violations.",
        "2. Convert the top cross-module import patterns above into events. See the "
        "migration guide.",
        "3. Add a `_manifest.py` to each module declaring its published/consumed "
        "events, listeners, and owned tables.",
        "",
    ]

    return "\n".join(lines) + "\n"


def single_module_warning(result: AuditResult) -> str | None:
    """Why the score is withheld: no module candidate or only one, or imports
    that name packages below the audited root instead of its module candidates."""
    candidates = result._module_candidates
    if not candidates and result.files_scanned:
        return (
            "no module candidate was found: files directly in the audited directory "
            "belong to no module. Run `modulith audit <dir>` on the directory whose "
            "subdirectories are your intended modules."
        )
    if len(candidates) > 1 and not result.score_applicable:
        names = ", ".join(f"`{name}`" for name in result.unresolved_packages)
        return (
            f"imports name {names}, which sit below the audited directory but are not "
            "module candidates, so no import between modules could be scored. Run "
            "`modulith audit <dir>` on the directory whose subdirectories are your "
            "intended modules."
        )
    if len(candidates) != 1:
        return None
    (module,) = candidates
    return (
        f"only one module candidate (`{module}`) was found, so every import stays "
        "inside it and there are no boundaries to score. Run `modulith audit <dir>` "
        "on the directory whose subdirectories are your intended modules."
    )


__all__ = [
    "AuditResult",
    "audit_codebase",
    "find_audit_root",
    "render_report",
    "single_module_warning",
]
