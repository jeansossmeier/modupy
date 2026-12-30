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
  3. Cross-module imports, and how many of them ``modulith verify`` flags
  4. Shared database tables that need ownership decisions
  5. Listener-shaped patterns already in the code (for events conversion)
  6. Recommended migration steps
"""

from __future__ import annotations

import itertools
import sys
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path

from .builtin._source import (
    NON_APPLICATION_DIRS,
    ImportRecord,
    SourceFile,
    SourceListing,
    SourceReader,
    _file_package,
    holds_tests,
    shared_scan,
    source_files,
)
from .builtin.verifier import (
    CONTRACTS_MODULE,
    _check_no_internal_imports,
    _check_uses_contracts_module,
)
from .types import ModuleInfo

# Directories that are no module candidate, by their name, directly under a root
# that is not a package (a project root). Inside a package these are ordinary
# subpackage names, as for ``modulith verify``; ``source_files`` recognizes a
# virtualenv and a pytest suite there by what they hold.
#
# A package named tests or test can itself be an application module.
_PROJECT_SKIP_DIRS = frozenset({"venv", "build", "dist"})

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

    # How many of the imports from one module to another ``modulith verify``
    # flags: private names, and types that live outside contracts.
    flagged_imports: dict[tuple[str, str], int] = field(default_factory=dict, kw_only=True)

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

    # Files directly under the audited root. They belong to no module: a
    # ``main.py`` may import every module's router.
    root_files: list[Path] = field(default_factory=list)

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
    def has_candidates(self) -> bool:
        """Whether the audited path held any module candidate at all."""
        return bool(self._module_candidates)

    @property
    def _module_candidates(self) -> list[str]:
        """Proposed modules that can hold a boundary.

        Beside an application package, a directory of loose scripts (no
        ``__init__.py``, no subdirectories with Python), such as ``tools/``,
        is not one; inside a package it is a module that misses its
        ``__init__.py``. A root whose code all lies directly under it is a
        single candidate itself.
        """
        root = self.audited_root
        if root is None:
            return sorted(self.proposed_modules)
        inside_package = _is_package(root)
        candidates = sorted(
            module
            for module, files in self.proposed_modules.items()
            if inside_package
            or not all(f.parent == root / module and f.name != "__init__.py" for f in files)
        )
        if not candidates and any(f.name != "__init__.py" for f in self.root_files):
            return [root.name]
        return candidates


def _is_package(directory: Path) -> bool:
    return (directory / "__init__.py").exists()


def _source_files(root: Path) -> SourceListing:
    """The files of the application at *root*, those that only surround it left out."""
    if _is_package(root):
        return source_files(root, application_root=True)
    loose_tests = {name for name in ("test", "tests") if not _is_package(root / name)}
    return source_files(root, top_skip=_PROJECT_SKIP_DIRS | loose_tests, application_root=True)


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
    if _is_package(root):
        return root
    candidates = _application_dirs(root)
    src = root / "src"
    if src in candidates and not _is_package(src):
        inner = _application_dirs(src)
        if len(inner) == 1:
            return inner[0]
        if len(candidates) == 1:
            return src
    packages = [child for child in candidates if _is_package(child)]
    if len(packages) == 1:
        return packages[0]
    if len(candidates) == 1:
        return candidates[0]
    applications = [child for child in candidates if not _is_script_dir(child)]
    return applications[0] if len(applications) == 1 else root


def _is_script_dir(directory: Path) -> bool:
    """No ``__init__.py`` and every ``.py`` file directly inside: loose scripts."""
    return all(
        f.parent == directory and f.name != "__init__.py" for f in _source_files(directory).files
    )


def _application_dirs(root: Path) -> list[Path]:
    return [child for child in sorted(root.iterdir()) if _is_application_dir(child)]


def _is_application_dir(child: Path) -> bool:
    try:
        return (
            child.is_dir()
            and not child.name.startswith(".")
            and (
                child.name not in NON_APPLICATION_DIRS
                or (
                    child.name in ("test", "tests")
                    and _is_package(child)
                    and not holds_tests(child)
                )
            )
            and not child.name.endswith(".egg-info")
            and not (child / "pyvenv.cfg").exists()
            and bool(_source_files(child).files)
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
    listing = _source_files(root)
    reader = SourceReader(lambda dotted: _audited_dir(root, package, dotted))
    files: list[SourceFile] = []
    failures = [Path(error.filename) for error in listing.unreadable]
    for path in listing.files:
        file = reader.file(
            path, _file_package(root, package, path), path.relative_to(root).as_posix()
        )
        if file.error is None:
            files.append(file)
        else:
            failures.append(path)

    proposed: dict[str, list[Path]] = defaultdict(list)
    root_files: list[Path] = []
    for file in files:
        module = _module_of(root, file.path)
        (root_files if module is None else proposed[module]).append(file.path)

    crossing = _find_cross_module_imports(root, package, files, set(proposed), contracts_module)
    cross = [
        (*pair, len(found), found[0].statement.source_file) for pair, found in crossing.items()
    ]
    cross.sort(key=lambda edge: (-edge[2], edge[0], edge[1]))
    with shared_scan(reader):
        flagged = _count_flagged(root, package, crossing, set(proposed), contracts_module)
    listeners = [file.path for file in files if _holds_listener_shape(file)]
    return AuditResult(
        readiness_score=_compute_readiness_score(cross, listeners),
        proposed_modules=dict(proposed),
        cross_module_imports=cross,
        flagged_imports=flagged,
        shared_tables=_find_shared_tables(root, files, contracts_module),
        listener_candidates=listeners,
        files_scanned=len(files),
        parse_failures=failures,
        audited_root=root,
        root_files=root_files,
        unresolved_packages=_find_unresolved_packages(root, files, set(proposed)),
    )


def _audited_dir(root: Path, package: str, dotted: str) -> Path | None:
    """The directory of a dotted package inside the audited tree, never outside it.

    Modules are importable below *package*, the root's own name, and as plain
    ``child`` when the root is a directory of packages rather than a package.
    """
    directories = []
    if f"{dotted}.".startswith(f"{package}."):
        directories.append(root.joinpath(*dotted[len(package) + 1 :].split(".")))
    if not _is_package(root):
        directories.append(root.joinpath(*dotted.split(".")))
    return next((directory for directory in directories if directory.is_dir()), None)


def _module_of(root: Path, path: Path) -> str | None:
    """The top-level directory under ``root`` holding *path*; None for a file
    directly inside the root, which belongs to no module."""
    first, *rest = path.relative_to(root).parts
    return first if rest else None


# ---------------------------------------------------------------------------
# Analysis pipeline stages
# ---------------------------------------------------------------------------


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
    root: Path, files: list[SourceFile], module_names: set[str]
) -> list[str]:
    """Directories below a non-package ``root`` that absolute imports name
    but that are not module candidates, so ``_target_module`` drops them."""
    if _is_package(root):
        return []
    nested = {part for file in files for part in file.path.relative_to(root).parts[:-1]}
    nested -= module_names
    heads = {record.target_module.split(".")[0] for file in files for record in file.imports}
    return sorted(heads & nested)


@dataclass
class _Crossing:
    """An import and the uses of its module object, counted once together."""

    statement: ImportRecord
    uses: list[ImportRecord] = field(default_factory=list)


_Crossings = dict[tuple[str, str], list[_Crossing]]


def _find_cross_module_imports(
    root: Path,
    package: str,
    files: list[SourceFile],
    module_names: set[str],
    contracts_module: str = CONTRACTS_MODULE,
) -> _Crossings:
    """The imports that cross proposed module boundaries, by source and target.

    Files directly under the root are left out: they are no module. A use of
    a module the file already imports belongs to that crossing. The conventional
    contracts module is the sanctioned shared dependency that survives a process
    split — importing it is the prescribed pattern, so it must not count as
    coupling (mirrors the verifier's rule-4 exemption and the doctor readiness
    metric).
    """
    crossing: _Crossings = defaultdict(list)
    root_is_package = _is_package(root)

    def module(dotted: str) -> str | None:
        return _target_module(dotted, package, module_names, root_is_package)

    for file in files:
        source = _module_of(root, file.path)
        if source is None:
            continue
        bindings: dict[tuple[str, int, str | None], _Crossing] = {}
        by_module: dict[str, _Crossing] = {}
        # Resolve imports before their uses, then parent modules before their
        # children, even for an alias assigned below a function that uses it.
        for record in sorted(file.imports, key=lambda r: r.via.count(".") if r.via else -1):
            target = module(record.target_module)
            if target is None or target in (source, contracts_module):
                continue
            site = record.import_line or record.line, record.module_alias
            if record.via is not None and module(record.via) == target:
                # The reached submodule might be explicitly imported only in
                # another function. Prefer the import this use actually reads.
                origin = record.import_target
                if origin is None or module(origin) != target:
                    origin = record.via
                group = bindings.get((origin, *site)) or by_module.get(record.via)
                if group is None:
                    continue
                group.uses.append(record)
            else:
                group = _Crossing(record)
                crossing[source, target].append(group)
            if record.module_alias is not None:
                bindings[(record.target_module, *site)] = group
            # An assignment alias or a use through the root package can have
            # a different spelling from the import that already names it.
            by_module.setdefault(record.target_module, group)
    return crossing


def _count_flagged(
    root: Path,
    package: str,
    crossing: _Crossings,
    module_names: set[str],
    contracts_module: str,
) -> dict[tuple[str, str], int]:
    """How many imports of each pair ``modulith verify`` would report."""
    modules = {name: ModuleInfo(name, f"{package}.{name}") for name in module_names}
    everything = list(modules.values())
    if not _is_package(root):  # its packages are importable by their own names too
        everything += [ModuleInfo(name, name) for name in module_names]

    def is_flagged(source: ModuleInfo, group: _Crossing) -> bool:
        records = [group.statement, *group.uses]
        return bool(
            _check_no_internal_imports(source, records, everything)
            or _check_uses_contracts_module(source, records, everything, contracts_module)
        )

    return {
        (source, target): sum(is_flagged(modules[source], group) for group in groups)
        for (source, target), groups in crossing.items()
    }


def _find_shared_tables(
    root: Path, files: list[SourceFile], contracts_module: str = CONTRACTS_MODULE
) -> list[str]:
    """Tables referenced from more than one proposed module.

    The same name in two different schemas is two tables; a reference that
    states no schema may mean either. The contracts module is excluded from
    the sharing computation, mirroring the exemption
    ``_find_cross_module_imports`` already gives contracts imports: extraction
    always copies the contracts module alongside the extracted module
    (``extract.py``'s ``_populate_extraction``), so a table defined/referenced
    only in contracts is never actually left behind.
    """
    schemas: dict[str, dict[str, set[str | None]]] = defaultdict(lambda: defaultdict(set))
    for file in files:
        module = _module_of(root, file.path)
        if module not in (None, contracts_module):
            for table in file.tables:
                schemas[table.name][module].add(table.schema)
    return sorted(
        name
        for name, by_module in schemas.items()
        if any(
            None in ours or None in theirs or ours & theirs
            for ours, theirs in itertools.combinations(by_module.values(), 2)
        )
    )


def _holds_listener_shape(file: SourceFile) -> bool:
    """True if a function's name or decorator suggests an event-handler shape."""
    return any(
        name.startswith(_LISTENER_PREFIXES)
        or any(
            fragment in decorator.lower()
            for decorator in decorators
            for fragment in _LISTENER_DECORATORS
        )
        for name, decorators in file.functions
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
        if result.root_files:
            names = ", ".join(f"`{path.name}`" for path in result.root_files)
            lines += ["", f"Application root, not a module: {names}"]
    else:
        lines.append("None — no Python modules detected.")
    lines.append("")

    # Cross-module imports
    lines += ["## Cross-Module Imports", ""]
    if result.cross_module_imports:
        lines += [
            "`modulith verify` flags an import of a private name, and of a type that lives "
            "outside the contracts module. It allows an import of another module's public "
            "function, which still ties the two modules together when you split them.",
            "",
            "| From | To | Count | Flagged by `verify` | Sample |",
            "| --- | --- | --- | --- | --- |",
        ]
        for src, tgt, count, sample in result.cross_module_imports:
            flagged = result.flagged_imports.get((src, tgt), 0)
            lines.append(f"| `{src}` | `{tgt}` | {count} | {flagged} | `{shown(sample)}` |")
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
    steps = [
        "Run `modulith verify --mode=ratchet --update-baseline` to grandfather existing violations."
    ]
    if result.cross_module_imports:
        steps.append(
            "Convert the top cross-module import patterns above into events. See the "
            "migration guide."
        )
    steps.append(
        "Add a `_manifest.py` to each module declaring its published/consumed events, "
        "listeners, and owned tables."
    )
    lines += ["## Recommended Next Steps", ""]
    lines += [f"{number}. {step}" for number, step in enumerate(steps, 1)]
    lines.append("")

    return "\n".join(lines) + "\n"


def single_module_warning(result: AuditResult) -> str | None:
    """Why the score is withheld: one module candidate, or imports that name
    packages below the audited root instead of its module candidates."""
    candidates = result._module_candidates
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
