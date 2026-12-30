"""One static scan of application source, shared by every command that reads code.

``scan_module`` decides which files belong to a module, parses each one once
and records what the rules compare: imports, names used at runtime, uses of a
name through a module object, table references and ignore comments, plus the
classes, decorated functions and constructions ``modulith/_events.py`` connects
events with. A file or directory that cannot be read is part of the result
(``ModuleScan.unreadable``), never skipped in silence. Source is parsed, never
executed.

A command that needs the syntax trees themselves iterates ``parsed_sources``.
"""

from __future__ import annotations

import ast
import importlib.util
import io
import logging
import os
import re
import tokenize
from collections.abc import Callable, Collection, Iterable, Iterator, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, NamedTuple

from modulith.types import ModuleInfo

if TYPE_CHECKING:
    from ._fastapi import _Run

logger = logging.getLogger("modulith.verifier")


# ---------------------------------------------------------------------------
# Where a package lives
# ---------------------------------------------------------------------------


_unresolved_reported: set[str] = set()


def _package_dir(package: str) -> Path | None:
    """The directory of an application package, or None.

    Every caller skips a package it cannot read, so a clean result would
    look the same whether that package was checked or not. None is therefore
    logged as a warning, once per package. ``SourceReader.submodules`` probes
    arbitrary import targets, where None is routine, and uses the silent
    ``_find_package_dir`` instead.
    """
    directory = _find_package_dir(package)
    if directory is None and package not in _unresolved_reported:
        _unresolved_reported.add(package)
        logger.warning(
            "no source directory found on sys.path for package %s; checks that read "
            "its source skip it, so a clean result does not cover it",
            package,
        )
    return directory


def _find_package_dir(package: str) -> Path | None:
    """Resolve a package's on-disk directory without executing its code.

    A package spread over several portions resolves to the first; see
    ``_package_portions`` for the full list.
    """
    portions = _package_portions(package)
    return portions[0] if portions else None


def _package_portions(package: str) -> list[Path]:
    """Every directory the import system would combine into *package*.

    One directory for a regular package; a PEP 420 namespace package yields one
    per portion that holds it, in ``sys.path`` order.

    ``find_spec`` on a dotted name (e.g. ``"myapp.orders"``) imports every
    ancestor package for real to read its ``__path__`` — a genuine
    execution the module docstring's "never executed" guarantee must not
    permit. A top-level name has no ancestor, so resolving only the first
    segment via ``find_spec`` is side-effect free; every remaining dotted
    segment is then just a directory name checked on disk, no import
    machinery involved.

    A PEP 420 namespace root lists one location per portion, in ``sys.path``
    order, and the portion holding the package need not be the first: an
    editable install's ``.pth`` entry lands after site-packages, where other
    installed portions of the same root live. So every portion is searched,
    in the import system's own order, for the full dotted path. As in the
    path finder, a directory holding ``__init__.py`` wins over a directory
    without one wherever it sits, and is then the only portion; with no such
    regular package, every namespace directory is returned.
    """
    parts = package.split(".")
    try:
        spec = importlib.util.find_spec(parts[0])
    except (ImportError, ModuleNotFoundError, ValueError):
        return []
    if spec is None or not spec.submodule_search_locations:
        return []
    namespace_dirs: list[Path] = []
    for location in spec.submodule_search_locations:
        directory = Path(location).joinpath(*parts[1:])
        if (directory / "__init__.py").is_file():
            return [directory]
        if directory.is_dir():
            namespace_dirs.append(directory)
    return namespace_dirs


# ---------------------------------------------------------------------------
# Which files belong to a package, and how one is parsed
# ---------------------------------------------------------------------------


class SourceListing(NamedTuple):
    """The ``.py`` files below a directory, and what was left out of them."""

    files: list[Path]

    # Test directories, and symlinked directories: neither is descended into.
    skipped: list[Path]

    # Directories the user cannot list.
    unreadable: list[OSError]


# Directories that hold Python but are never an application module.
NON_APPLICATION_DIRS = frozenset(
    {
        "alembic",
        "build",
        "dist",
        "doc",
        "docs",
        "env",
        "example",
        "examples",
        "migrations",
        "node_modules",
        "scripts",
        "site-packages",
        "test",
        "tests",
        "venv",
    }
)

_TEST_FILE = re.compile(r"(conftest|test_.*|.*_test)\.py")
_TEST_DIRS = frozenset({"test", "tests"})


def _load_origin(expr: ast.expr, names: dict[str, str]) -> str:
    """Resolve an import or an assigned alias at the point it is used."""
    parts = _dotted_name(expr)
    if not parts:
        return ""
    head, *tail = parts
    return ".".join([names.get(head, head), *tail])


def _load_truth(test: ast.expr, names: dict[str, str]) -> bool | None:
    """An imported package is never the main program."""
    if isinstance(test, ast.Compare) and len(test.ops) == 1:
        left, right = test.left, test.comparators[0]
        if isinstance(left, ast.Constant):
            left, right = right, left
        if (
            _load_origin(left, names) == "__name__"
            and isinstance(right, ast.Constant)
            and right.value == "__main__"
            and isinstance(test.ops[0], ast.Eq | ast.NotEq)
        ):
            return isinstance(test.ops[0], ast.NotEq)
    if isinstance(test, ast.UnaryOp) and isinstance(test.op, ast.Not):
        truth = _load_truth(test.operand, names)
        return None if truth is None else not truth
    if isinstance(test, ast.BoolOp):
        values = [_load_truth(value, names) for value in test.values]
        decisive = isinstance(test.op, ast.Or)
        if decisive in values:
            return decisive
        return None if None in values else not decisive
    if isinstance(test, ast.Constant):
        return bool(test.value)
    origin = _load_origin(test, names)
    if origin == "__name__":
        return True
    if origin in ("TYPE_CHECKING", "typing.TYPE_CHECKING", "typing_extensions.TYPE_CHECKING"):
        return False
    return None


def _empty_iterable(expr: ast.expr, names: dict[str, str]) -> bool:
    if isinstance(expr, ast.List | ast.Tuple | ast.Set):
        return not expr.elts
    if isinstance(expr, ast.Dict):
        return not expr.keys
    if isinstance(expr, ast.Constant):
        return isinstance(expr.value, str | bytes) and not expr.value
    if isinstance(expr, ast.Call) and _load_origin(expr.func, names) == "range":
        args = [
            a.value for a in expr.args if isinstance(a, ast.Constant) and isinstance(a.value, int)
        ]
        if len(args) == len(expr.args) and 1 <= len(args) <= 3:
            return (len(args) < 3 or args[2] != 0) and not range(*args)
    return False


class _LoadRegistrations:
    """Find listener applications and routers without importing a possible test suite."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.exports: dict[str, dict[str, str]] = {}
        self.decorators: set[str] = set()
        self.calls: set[str] = set()

    def read(self, path: Path, package: str) -> dict[str, str]:
        tree = _parse_source(path)
        names: dict[str, str] = {}
        self._visit(tree, package, names)
        module = package if path.name == "__init__.py" else f"{package}.{path.stem}"
        self.exports[module] = names
        return names

    def _visit(self, node: ast.AST, package: str, names: dict[str, str]) -> None:
        if isinstance(node, ast.Import):
            for alias in node.names:
                head = alias.name.partition(".")[0]
                names[alias.asname or head] = alias.name if alias.asname else head
        elif isinstance(node, ast.ImportFrom):
            module = _import_from_target(node, package)
            for alias in node.names:
                names[alias.asname or alias.name] = f"{module}.{alias.name}"
        elif isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
            for decorator in node.decorator_list:
                func = decorator.func if isinstance(decorator, ast.Call) else decorator
                self.decorators.add(_load_origin(func, names))
            if isinstance(node, ast.ClassDef):
                local = names.copy()
                for statement in node.body:
                    self._visit(statement, package, local)
            names[node.name] = ""  # a fixture's body does not run on import
        elif isinstance(node, ast.Assign | ast.AnnAssign | ast.Expr) and node.value is not None:
            value = node.value
            if isinstance(value, ast.Call):
                # listener(timeout=...) creates a decorator. Only applying it
                # to a handler actually registers anything.
                func = value.func
                if isinstance(func, ast.Call):
                    func = func.func
                origin = _load_origin(func, names)
                self.calls.add(origin)
                if value.args or _keyword(value, "func") is not None:
                    self.decorators.add(origin)
                    origin = ""
            else:
                origin = _load_origin(value, names)
            if isinstance(node, ast.Assign | ast.AnnAssign):
                for target in node.targets if isinstance(node, ast.Assign) else [node.target]:
                    for name in _stored_names(target):
                        names[name] = origin if isinstance(target, ast.Name) else ""
        elif isinstance(node, ast.If | ast.While):
            truth = _load_truth(node.test, names)
            if truth is not False:
                for statement in node.body:
                    self._visit(statement, package, names)
            if truth is not True:
                for statement in node.orelse:
                    self._visit(statement, package, names)
        elif isinstance(node, ast.For) and _empty_iterable(node.iter, names):
            for statement in node.orelse:
                self._visit(statement, package, names)
        else:
            # These targets bind before the body runs. Keep an explicit
            # shadow so even a bare listener or APIRouter loses its meaning.
            if isinstance(node, ast.For | ast.AsyncFor):
                names.update(dict.fromkeys(_stored_names(node.target), ""))
            elif isinstance(node, ast.With | ast.AsyncWith):
                for item in node.items:
                    if item.optional_vars is not None:
                        names.update(dict.fromkeys(_stored_names(item.optional_vars), ""))
            elif isinstance(node, ast.match_case):
                names.update(dict.fromkeys(_captured_names(node.pattern), ""))
            for child in ast.iter_child_nodes(node):
                if isinstance(child, ast.stmt | ast.ExceptHandler | ast.match_case):
                    self._visit(child, package, names)

    def _local_exports(self, module: str) -> dict[str, str]:
        """Read only the names exported by an application-local helper."""
        root, *parts = module.split(".")
        if root != self.root.name:
            return {}
        base = self.root.joinpath(*parts)
        path = base / "__init__.py"
        if parts and not path.is_file():
            path = base.with_suffix(".py")
        # A helper's own registrations do not belong to the candidate.
        helper = _LoadRegistrations(self.root)
        try:
            return helper.read(path, _file_package(self.root, root, path))
        except (OSError, SyntaxError, RecursionError):
            return {}

    def _resolve(self, name: str) -> str:
        """Follow local re-exports, including files visited later in the walk."""
        seen: set[str] = set()
        while name not in seen:
            seen.add(name)
            module, _, attr = name.rpartition(".")
            if module not in self.exports:
                self.exports[module] = self._local_exports(module)
            if attr not in self.exports[module]:
                break
            name = self.exports[module][attr]
        return name

    def found(self) -> bool:
        return any(
            self._resolve(name) in ("listener", "modulith.listener", "modulith.decorators.listener")
            for name in self.decorators
        ) or any(
            self._resolve(name) in ("APIRouter", "fastapi.APIRouter", "fastapi.routing.APIRouter")
            for name in self.calls
        )


def holds_tests(directory: Path, *, module_candidate: bool = True) -> bool:
    """Whether discovery and source scans should leave out this test suite.

    A domain called ``tests`` can contain pytest files too. A manifest or a
    listener or router outside those files identifies an application module.
    """
    if directory.name not in _TEST_DIRS:
        return False
    files = source_files(directory, tests=True).files
    if not any(_TEST_FILE.fullmatch(path.name) for path in files):
        return False
    if not module_candidate:
        # Test helpers inside a module can register their own listeners.
        # Only a direct child of the application can be a module itself.
        return True
    registrations = _LoadRegistrations(directory.parent)
    package = f"{directory.parent.name}.{directory.name}"
    # Use the same listing as verification. A nested 'test' is production
    # code unless that directory actually contains pytest files.
    for path in source_files(directory).files:
        if path.name == "_manifest.py":
            return False
        try:
            registrations.read(path, _file_package(directory, package, path))
        except (OSError, SyntaxError, RecursionError):
            continue
    return not registrations.found()


def source_files(
    root: Path,
    skip_dirs: Collection[str] = (),
    *,
    top_skip: Collection[str] = (),
    tests: bool = False,
    application_root: bool = False,
) -> SourceListing:
    """The source files of the package at *root*, in a stable order.

    Left out: hidden files and directories (an editor's dangling
    ``.#service.py`` lock link, ``.ipynb_checkpoints``), caches, virtualenvs,
    directories named in *skip_dirs* or, directly in *root*, in *top_skip*, and,
    unless *tests* is set, test suites — reaching across module boundaries is
    precisely what test code is allowed to do.
    """
    listing = SourceListing([], [], [])
    for directory, dirnames, filenames in os.walk(root, onerror=listing.unreadable.append):
        here = Path(directory)
        descend = []
        for name in sorted(dirnames):
            child = here / name
            if (
                name.startswith(".")
                or name in ("__pycache__", "node_modules")
                or name in skip_dirs
                or (name in top_skip and here == root)
                or os.path.isfile(child / "pyvenv.cfg")
            ):
                continue
            if child.is_symlink() or (
                not tests and holds_tests(child, module_candidate=application_root and here == root)
            ):
                listing.skipped.append(child)
            else:
                descend.append(name)
        dirnames[:] = descend
        # A production package named tests can still contain its own pytest files.
        in_tests = not tests and (
            root.name in _TEST_DIRS or not _TEST_DIRS.isdisjoint(here.relative_to(root).parts)
        )
        listing.files.extend(
            here / name
            for name in filenames
            if name.endswith(".py")
            and name[0] != "."
            and not (in_tests and _TEST_FILE.fullmatch(name))
        )
    listing.files.sort()
    return listing


def _parse_source(path: Path) -> ast.Module:
    """Parse the ``.py`` file at *path* the way the interpreter reads it.

    The bytes go to ``ast.parse`` undecoded, so a UTF-8 BOM and a PEP 263
    coding line are honored; decoding as UTF-8 first rejects both. Any source
    the interpreter cannot read, undecodable bytes included, raises
    ``SyntaxError``.
    """
    return _parse(path.read_bytes(), path)


def _parse(source: bytes, path: Path) -> ast.Module:
    try:
        return ast.parse(source, filename=str(path))
    except (ValueError, RecursionError, MemoryError) as exc:
        # Null bytes on older 3.11 releases; nesting beyond the parser's limits.
        raise SyntaxError(str(exc) or "source is nested too deeply to parse") from exc


def parsed_sources(root: Path) -> Iterator[tuple[Path, ast.Module]]:
    """Each readable file of the package at *root* with its syntax tree.

    ``scan_module(...).unreadable`` lists the files left out.
    """
    for path in source_files(root).files:
        try:
            yield path, _parse_source(path)
        except (SyntaxError, OSError) as exc:
            logger.debug("skipping unreadable file %s: %s", path, exc)


def imported_on_load(path: Path, package: str) -> frozenset[str]:
    """The dotted names that running the file at *path* as a module imports.

    *package* resolves its relative imports. ``from a import b`` gives ``a`` and
    ``a.b``: only the import system knows whether ``b`` is a module. ``"a.b"``
    counts too, for ``import_module("a.b")``. Left out is what does not run
    then: ``if TYPE_CHECKING:`` blocks, and functions that the rest of the file
    does not use.
    """
    tree = _parse_source(path)
    names: set[str] = set()
    functions = {
        node.name: node.body
        for node in tree.body
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef)
    }
    pending: list[ast.AST] = [tree]
    while pending:
        node = pending.pop()
        if isinstance(node, ast.Name):
            pending += functions.pop(node.id, [])
        elif isinstance(node, ast.Import):
            names.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            target = "." * node.level + (node.module or "")
            target = importlib.util.resolve_name(target, package)
            names.update([target, *(f"{target}.{alias.name}" for alias in node.names)])
        elif isinstance(node, ast.Constant):
            if isinstance(node.value, str) and "." in node.value:
                names.add(node.value)
        elif isinstance(node, ast.If) and (_dotted_name(node.test) or [""])[-1] == "TYPE_CHECKING":
            pending += node.orelse
        elif isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.Lambda):
            pending += getattr(node, "decorator_list", [])
        else:
            pending += ast.iter_child_nodes(node)
    return frozenset(names)


def _file_package(root: Path, root_package: str, path: Path) -> str:
    """The package containing ``path`` (base for resolving relative imports)."""
    return ".".join([root_package, *path.relative_to(root).parts[:-1]])


# ---------------------------------------------------------------------------
# What one file is recorded as
# ---------------------------------------------------------------------------


@dataclass
class ImportRecord:
    """One observed import statement."""

    source_file: Path
    line: int
    target_module: str  # full dotted path being imported
    imported_names: list[str]  # names brought in (empty for "import x")

    # Locally-bound names, parallel to imported_names (``asname or name``).
    # Rule 4 matches runtime usage against these so an aliased import
    # (``from x import Y as Z``) is tracked under the name the file
    # actually uses.
    local_names: list[str] = field(default_factory=list)

    # True when the import sits in code that never runs, such as an
    # ``if TYPE_CHECKING:`` block. Boundary rules (1, 3, 4) still check these;
    # cycle detection (rule 2) skips them — a type-only import imposes no
    # runtime dependency and is the sanctioned idiom for breaking a runtime
    # cycle.
    type_only: bool = False

    # The line of each name, parallel to imported_names.
    name_lines: list[int] = field(default_factory=list)

    location: str = ""  # portable path of source_file

    # True for a dynamic import resolved from the importing file's own
    # ``__package__``/``__name__``.
    from_own_package: bool = False

    # Set when the record stands for a use of a module object and not for an
    # import statement: after ``import myapp``, ``myapp.orders.place()`` depends
    # on ``myapp.orders`` as an import of it would. It names the module the use
    # starts from, which the file did import, or for a name read off a module
    # (``orders._rows``) that module.
    via: str | None = None

    # The original import binding, even when an assignment gives it another name.
    # A use also carries the import line to distinguish identical local names
    # bound in different lexical scopes.
    module_alias: str | None = None
    import_line: int | None = None
    import_target: str | None = None
    local_line: int | None = None  # the binding of the spelling used in the annotation
    # Keep direct reads on their actual statement. Two imports can bind the
    # same local on the same physical line.
    runtime_locals: set[str] = field(default_factory=set)

    @property
    def newly_seen(self) -> bool:
        """Whether the versions that wrote list-format baselines missed it."""
        return self.from_own_package or self.via is not None


class _ModuleBinding(NamedTuple):
    module: str
    type_only: bool
    alias: str  # the name bound by the import
    line: int
    target: str  # the original import, even after following a submodule or assignment
    # Each getattr default on this path requires the corresponding attribute to be absent.
    fallback_for: tuple[tuple[str, str], ...] = ()


class _Access(NamedTuple):
    parts: list[str]
    getattr_at: int | None
    defaults: dict[int, _Access]  # index in parts -> default path of that getattr


class _ModuleUse(NamedTuple):
    """``stock.store._rows``: names read off a name bound to a module."""

    binding: _ModuleBinding
    names: tuple[str, ...]
    local: str  # the first name
    local_line: int | None
    line: int
    runtime: bool  # loaded by code that runs, outside annotations
    type_only: bool


class TableRef(NamedTuple):
    """A SQLAlchemy table named by a string literal."""

    name: str
    schema: str | None  # None when the source does not state one
    line: int
    kind: str  # "define" | "reference"


class Definition(NamedTuple):
    """A class, or a function with a decorator."""

    qualname: str  # as the object's ``__qualname__``
    line: int
    decorators: list[str]

    # What a function's first parameter is annotated with, or None.
    parameter: str | None = None

    bases: tuple[str, ...] = ()


class Construction(NamedTuple):
    """A call of a class, or of a method on the class itself."""

    target: str
    line: int
    function: str  # qualname of the function around it, "" at module level
    passed_to: str | None  # the call it is the first argument of, or None


class DroppedCall(NamedTuple):
    """A call that is a statement of its own, so nothing takes what it returns."""

    target: str
    name: str  # as the source spells it
    argument: str  # the first one in short: ``Placed(...)``, or ``...``
    line: int
    function: str  # qualname of the function around it, "" at module level
    in_async: bool  # whether ``await`` may stand there


@dataclass
class Ignore:
    """One rule named by a ``# modulith: ignore[rule]`` comment."""

    line: int
    rule: str
    used: bool = False


@dataclass
class SourceFile:
    """Everything the rules read from one ``.py`` file."""

    path: Path
    package: str  # the package containing the file
    location: str  # portable path: relative to the application's source root

    # Import statements in source order, then uses of module objects (``via``).
    imports: list[ImportRecord] = field(default_factory=list)
    tables: list[TableRef] = field(default_factory=list)

    # Runtime loads through module objects use their dotted path and the
    # original module import. Direct loads belong to the import record.
    runtime_names: set[tuple[int, str]] = field(default_factory=set)

    # Names, dotted as spelled, in an annotation that has metadata or a default:
    # evaluating it, or FastAPI reading it, may use them. ``_fastapi`` decides.
    maybe_called: set[str] = field(default_factory=set)

    # Earlier verifiers matched loads by spelling across the whole file,
    # including shadowed names and code they did not recognize as dead.
    legacy_loads: set[str] = field(default_factory=set)

    # Dynamic imports outside type-only code whose target only a run could
    # tell, as ``(line, source)``: also those a loader, an installed entry point
    # or a task autodiscovery makes.
    unresolved: list[tuple[int, str]] = field(default_factory=list)

    # How often it calls something named ``publish`` or ``publish_sync``.
    publish_calls: int = 0

    # Each function with the last name of each of its decorators.
    functions: list[tuple[str, list[str]]] = field(default_factory=list)

    # The names in these are dotted paths as the file's own imports resolve
    # them: a name the file does not import is one of the file itself.
    classes: list[Definition] = field(default_factory=list)
    decorated: list[Definition] = field(default_factory=list)
    constructions: list[Construction] = field(default_factory=list)
    dropped_calls: list[DroppedCall] = field(default_factory=list)

    # Module-level names: the module each is bound to, None for anything else.
    # A star import binds ``*``.
    bindings: dict[str, str | None] = field(default_factory=dict)

    # Names the module may actually set, excluding dead code and bare annotations.
    runtime_bindings: set[str] = field(default_factory=set)

    # Public API: a literal ``__all__``, else public definitions, listeners
    # aside, and re-exports from the file's own package.
    exports: list[str] = field(default_factory=list)

    # Ignore comments by the lines they apply to.
    ignores: dict[int, list[Ignore]] = field(default_factory=dict)

    # Why the file could not be read or parsed; every list above is then empty.
    error: str | None = None
    error_line: int | None = None

    @property
    def module(self) -> str:
        """The dotted name the file is imported under."""
        stem = self.path.stem
        return self.package if stem == "__init__" else f"{self.package}.{stem}"


class ModuleScan(NamedTuple):
    """The scanned source of one application module."""

    files: list[SourceFile]
    unreadable: list[SourceFile]
    skipped: list[str]


def is_private(name: str) -> bool:
    """Private by convention: ``_x``, but neither gettext's ``_`` nor ``__version__``."""
    return name.startswith("_") and name != "_" and not (name[:2] == "__" == name[-2:])


# ---------------------------------------------------------------------------
# Scanning one file
# ---------------------------------------------------------------------------


class _Scope:
    """The names one function, lambda, comprehension, class or module body binds.

    Names resolve as Python scopes them but regardless of statement order.
    """

    __slots__ = (
        "aliases",
        "body",
        "declared",
        "deferred",
        "imported",
        "is_block",
        "is_class",
        "is_comprehension",
        "modules",
        "origins",
        "others",
        "parent",
        "qualname",
        "reads",
        "rebound",
        "runtime_bindings",
        "schema",
        "sites",
    )

    def __init__(
        self,
        parent: _Scope | None = None,
        qualname: str | None = None,
        *,
        is_class: bool = False,
        is_comprehension: bool = False,
        deferred: bool = False,
        block: Iterable[str] | None = None,
        body: Sequence[ast.stmt] = (),
        reads: tuple[_Scope, ...] = (),
    ) -> None:
        self.parent = parent
        self.qualname: str = qualname or (parent.qualname if parent is not None else "")
        self.is_class = is_class
        self.is_comprehension = is_comprehension
        self.deferred = deferred
        self.body = body

        # The block of a loop, ``with``, ``except`` or ``case`` target: in it the
        # names in ``others`` hold what the target bound. It binds nothing itself.
        self.is_block = block is not None

        self.modules: dict[str, _ModuleBinding] = {}
        self.aliases: dict[str, tuple[_Access, bool, _Scope]] = {}  # chain, type-only, RHS scope
        self.others: set[str] = set(block or ())  # bound to anything else
        # Names in ``modules`` that surely hold something else once the scope ran.
        self.rebound: set[str] = set()
        self.declared: dict[str, bool] = {}  # ``global`` (True) and ``nonlocal`` (False)

        # name -> the dotted path of whatever was imported under it, None when
        # its bindings differ or one is no import.
        self.origins: dict[str, str | None] = {}
        # Local import or assignment lines identify bindings across both AST passes.
        self.sites: dict[str, int] = {}
        self.runtime_bindings: set[str] | None = None  # collected for the module only

        # name -> what each import of it binds it to, in source order (``_fastapi``)
        self.imported: dict[str, list[str]] = {}
        # A namespace of no code: the scopes whose own names it reads, in order.
        self.reads = reads
        self.schema: str | None = None  # a class body's ``__table_args__`` schema

    @property
    def home(self) -> _Scope:
        """The scope that code here binds names in, but for ``global`` and ``nonlocal``."""
        scope = self
        while scope.is_block and scope.parent is not None:
            scope = scope.parent
        return scope

    def landing(self, name: str) -> _Scope:
        """The scope a binding of *name* by code here lands in."""
        scope = self.home
        while (declared := scope.declared.get(name)) is not None and scope.parent is not None:
            scope = scope.parent.home
            while scope.parent is not None and (declared or scope.is_class):
                scope = scope.parent.home
        return scope

    def binder(self, name: str) -> _Scope | None:
        """The scope whose binding of *name* is read here, or None."""
        if self.reads:
            return next((s for s in self.reads if name not in s.declared and s.binds(name)), None)
        own = self.home
        scope: _Scope | None = self
        while scope is not None:
            # A class body's names are not visible in the functions inside it.
            visible = scope is own or not scope.is_class
            if visible and scope.declared.get(name):
                # ``global``: the module's binding, whatever the scopes between bind.
                while scope.parent is not None:
                    scope = scope.parent
                return scope if scope.binds(name) else None
            if name not in scope.declared and visible and scope.binds(name):
                return scope
            scope = scope.parent
        return None

    def binds(self, name: str) -> bool:
        return (
            name in self.others
            or name in self.modules
            or name in self.aliases
            or name in self.imported
        )

    def site(self, dotted: str) -> int | None:
        """The binding line for the first name of *dotted* in this scope."""
        name = dotted.partition(".")[0]
        binder = self.binder(name)
        return binder.sites.get(name) if binder is not None else None

    def bind(
        self,
        name: str,
        binding: _ModuleBinding | None = None,
        origin: str | None = None,
        *,
        live: bool = False,
        line: int | None = None,
    ) -> _Scope:
        """Bind *name* to its imported module or anything else, returning its scope."""
        scope = self.landing(name)
        if live and scope.runtime_bindings is not None:
            scope.runtime_bindings.add(name)
        if line is not None:
            scope.sites[name] = line
        previous = scope.modules.get(name)
        if binding is None or (previous is not None and previous.module != binding.module):
            scope.others.add(name)
        if binding is not None:
            scope.sites[name] = binding.line
            if previous is not None and not previous.type_only and binding.type_only:
                binding = binding._replace(type_only=False)
            scope.modules[name] = binding
            if previous is None or previous.module == binding.module:
                scope.rebound.discard(name)
            else:  # which of the two it is depends on a run
                scope.rebound.add(name)
            origin = binding.module
        scope.origins[name] = origin if scope.origins.get(name, origin) == origin else None
        return scope

    def bind_alias(self, name: str, alias: _Access, line: int, live: bool) -> None:
        """Bind *name* to the chain in *alias* where the RHS was evaluated.

        Two different chains: which one a use reads depends on the run.
        """
        scope = self.landing(name)
        if live and scope.runtime_bindings is not None:
            scope.runtime_bindings.add(name)
        # A replacement such as Item = Item.__name__ still reads the import.
        scope.sites.setdefault(name, line)
        previous = scope.aliases.get(name)
        if previous is not None and (previous[0] != alias or previous[2] is not self):
            scope.others.add(name)
        scope.aliases[name] = alias, not live, self
        scope.origins[name] = None

    def rebind(self, name: str, statement: ast.stmt) -> None:
        """Note that *statement*, which binds *name* to no import, surely runs.

        A name bound to a module and conditionally to something else, such as
        after ``except ImportError:``, may still be the module and is read as it.
        """
        scope = self.landing(name)
        if name in scope.modules and any(statement is each for each in scope.body):
            scope.rebound.add(name)

    def origin(self, names: list[str], module: str) -> str | None:
        """The dotted path *names* stand for in the file imported as *module*.

        None for a name local to a function that no import binds.
        """
        binder = self.binder(names[0])
        scope = binder and binder.home
        origin = scope.origins.get(names[0]) if scope is not None else None
        if origin is None and (scope is None or scope.parent is None):
            origin = f"{module}.{names[0]}"
        return origin and ".".join([origin, *names[1:]])

    def nested(self, name: str) -> str:
        """The ``__qualname__`` of what *name* defines in this scope."""
        return f"{self.qualname}.{name}" if self.qualname else name


# Nodes that hold no other node: left out, since they are most of a tree.
_LEAVES = frozenset({ast.Constant, ast.Load, ast.Store, ast.Pass, *ast.operator.__subclasses__()})

_SQLALCHEMY_TABLE_SYMBOLS = frozenset({"Table", "ForeignKey", "ForeignKeyConstraint"})
_SQLALCHEMY_TABLE_MODULES = frozenset({"schema", "sql"})
_ANNOTATED = ("typing.Annotated", "typing_extensions.Annotated")

# Calls that import modules the source does not name, however they are reached.
_LOADERS = frozenset(
    {
        "autodiscover_modules",
        "autodiscover_tasks",
        "entry_points",
        "exec_module",
        "iter_entry_points",
        "load_entry_point",
        "load_module",
        "load_setuptools_entrypoints",
        "run_path",
    }
)

# Calls that import what their first argument names.
_IMPORTERS_BY_NAME = frozenset({"import_string", "resolve_name", "run_module"})

# Where an expression stands: in code, in the metadata of an ``Annotated``, or
# where an annotation names a type.
_CODE, _METADATA, _TYPE = range(3)

# A node to visit: the node, its scope, whether it ever runs, and where it stands.
_Visit = tuple[ast.AST, _Scope, bool, int]

# A chain of names, the scope it is read in, the line, and the rest as in ``_Visit``.
_Chain = tuple[_Scope, _Access, int, bool, int]

# A class or decorated function, the scope around it, and the annotation of a
# function's first parameter.
_Defined = tuple[_Scope, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef, ast.expr | None]


def _string_arg(call: ast.Call, index: int, keyword: str) -> str | None:
    """The string literal passed as positional *index* or as *keyword*, else None."""
    arg = _argument(call, index, keyword)
    if isinstance(arg, ast.Constant) and isinstance(arg.value, str):
        return arg.value
    return None


def _argument(call: ast.Call, index: int, keyword: str) -> ast.expr | None:
    return call.args[index] if len(call.args) > index else _keyword(call, keyword)


def _keyword(call: ast.Call, name: str) -> ast.expr | None:
    return next((item.value for item in call.keywords if item.arg == name), None)


def _dotted_name(node: ast.expr) -> list[str] | None:
    names: list[str] = []
    while isinstance(node, ast.Attribute):
        names.append(node.attr)
        node = node.value
    return [node.id, *reversed(names)] if isinstance(node, ast.Name) else None


def _chain(
    node: ast.expr, defaults: list[tuple[int, ast.expr]] | None = None
) -> tuple[ast.expr, list[str], int | None]:
    """What a chain starts from, the names read off it, and where a ``getattr`` stands in it.

    ``getattr(a.b, "c").d`` with a literal name reads as ``a.b.c.d``; its
    ``getattr`` stands after 2 names, ``a`` and ``b``. Collect any default arguments
    with the number of trailing attributes for a caller that walks the whole chain.
    """
    names: list[str] = []
    getattr_at = None
    while True:
        if isinstance(node, ast.Attribute):
            names.append(node.attr)
            node = node.value
        elif (read := _literal_getattr(node)) is not None:
            if defaults is not None and isinstance(node, ast.Call) and len(node.args) == 3:
                defaults.append((len(names), node.args[2]))
            node, name = read
            names.append(name)
            getattr_at = len(names)
        else:
            names.reverse()
            return node, names, None if getattr_at is None else len(names) - getattr_at + 1


def _access(node: ast.expr) -> tuple[_Access | None, list[ast.expr]]:
    """The path to resolve and the expressions evaluated independently of that path."""
    defaults: list[tuple[int, ast.expr]] = []
    base, names, getattr_at = _chain(node, defaults)
    arguments = [base, *(arg for _, arg in reversed(defaults))]
    if not isinstance(base, ast.Name):
        return None, arguments
    paths = {
        len(names) - trailing: path
        for trailing, arg in defaults
        if (path := _access(arg)[0]) is not None
    }
    return _Access([base.id, *names], getattr_at, paths), arguments


def _literal_getattr(node: ast.expr) -> tuple[ast.expr, str] | None:
    """The object and literal name of ``getattr``, with or without a default."""
    if (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "getattr"
        and len(node.args) in (2, 3)
        and not node.keywords
        and isinstance(name := node.args[1], ast.Constant)
        and isinstance(name.value, str)
        and name.value.isidentifier()
    ):
        return node.args[0], name.value
    return None


def _import_from_target(node: ast.ImportFrom, package: str) -> str:
    """The module ``from <module> import ...`` names in a file of *package*."""
    if not node.level:  # absolute import
        return node.module or ""
    base_parts = package.split(".")
    if node.level > 1:
        base_parts = base_parts[: -(node.level - 1)]
    base = ".".join(base_parts)
    return f"{base}.{node.module}" if node.module else base


def _type_checking_names(node: ast.ImportFrom) -> list[str]:
    """What this import binds ``typing``'s ``TYPE_CHECKING`` to, if anything."""
    if node.level or node.module not in ("typing", "typing_extensions"):
        return []
    return [alias.asname or alias.name for alias in node.names if alias.name == "TYPE_CHECKING"]


def _static_truth(test: ast.expr, type_checking: Collection[str]) -> bool | None:
    """What *test* evaluates to at runtime, where ``TYPE_CHECKING`` is false.

    None when only a run could tell. ``TYPE_CHECKING`` is recognized under each
    name in *type_checking* and as any ``<module>.TYPE_CHECKING`` attribute.
    """
    if isinstance(test, ast.Constant):
        return bool(test.value)
    if isinstance(test, ast.Name):
        return False if test.id in type_checking else None
    if isinstance(test, ast.Attribute):
        return False if test.attr == "TYPE_CHECKING" else None
    if isinstance(test, ast.UnaryOp) and isinstance(test.op, ast.Not):
        value = _static_truth(test.operand, type_checking)
        return None if value is None else not value
    if isinstance(test, ast.BoolOp):
        values = [_static_truth(value, type_checking) for value in test.values]
        decisive = isinstance(test.op, ast.Or)
        if decisive in values:
            return decisive
        return None if None in values else not decisive
    return None


def _stored_names(target: ast.expr) -> list[str]:
    """The names an assignment target binds (``a``, ``a, *b``), not ``a.x`` or ``a[i]``."""
    if isinstance(target, ast.Name):
        return [target.id]
    return [
        node.id
        for node in ast.walk(target)
        if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store)
    ]


def _captured_names(pattern: ast.pattern) -> list[str]:
    """The names a ``case`` pattern binds."""
    found: list[str | None] = []
    for node in ast.walk(pattern):
        if isinstance(node, ast.MatchAs | ast.MatchStar):
            found.append(node.name)
        elif isinstance(node, ast.MatchMapping):
            found.append(node.rest)
    return [name for name in found if name]


def _comprehension_parts(
    node: ast.ListComp | ast.SetComp | ast.GeneratorExp | ast.DictComp,
) -> tuple[ast.expr, list[ast.expr]]:
    """A comprehension's first iterable, which runs in the enclosing scope, and
    its other parts, which run in the comprehension's own."""
    inside: list[ast.expr] = []
    for index, generator in enumerate(node.generators):
        inside += [generator.target, *([generator.iter] if index else []), *generator.ifs]
    inside += [node.key, node.value] if isinstance(node, ast.DictComp) else [node.elt]
    return node.generators[0].iter, inside


def _names_in(annotation: ast.expr) -> set[str]:
    """Each name in *annotation*, dotted ones as spelled, those in its strings too."""
    found: set[str] = set()
    pending: list[ast.AST] = [annotation]
    while pending:
        node = pending.pop()
        if isinstance(node, ast.Name):
            found.add(node.id)
        elif isinstance(node, ast.Attribute | ast.Call):
            base, names, _getattr_at = _chain(node)
            if names and isinstance(base, ast.Name):
                found.add(".".join([base.id, *names]))
        elif isinstance(node, ast.Constant) and (quoted := _unquoted(node)) is not node:
            pending += [quoted] if quoted is not None else []
        pending += ast.iter_child_nodes(node)
    return found


def _literal_strings(node: ast.expr | None) -> list[str]:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return [node.value]
    if isinstance(node, ast.List | ast.Tuple | ast.Set):
        return [value for element in node.elts for value in _literal_strings(element)]
    return []


def _table_args_schema(body: list[ast.stmt]) -> str | None:
    """The literal schema in a class body's ``__table_args__``, if it states one."""
    for statement in body:
        if not isinstance(statement, ast.Assign | ast.AnnAssign) or "__table_args__" not in (
            _assigned_names(statement)
        ):
            continue
        options = statement.value
        if isinstance(options, ast.Tuple) and options.elts:
            options = options.elts[-1]
        if isinstance(options, ast.Dict):
            for key, value in zip(options.keys, options.values, strict=True):
                if _literal_strings(key) == ["schema"] and _literal_strings(value):
                    return _literal_strings(value)[0]
    return None


def _assigned_names(node: ast.Assign | ast.AnnAssign) -> list[str]:
    targets = node.targets if isinstance(node, ast.Assign) else [node.target]
    return [target.id for target in targets if isinstance(target, ast.Name)]


class _Scanner:
    """Fill a ``SourceFile`` in one walk of its tree.

    The walk keeps its own stack, so a file the interpreter can compile never
    exceeds the recursion limit here. Imports inside ``if TYPE_CHECKING:``,
    and in any other branch that never runs, are recorded with
    ``type_only=True`` so the boundary rules (1, 3, 4) still see them —
    wrapping an import in the guard must not bypass encapsulation — while
    cycle detection (rule 2) can skip them. A guard whose value only a run can
    tell, such as a ``sys.version_info`` check, is treated as runtime code.

    ``importlib.import_module(<literal>)`` and ``__import__(<literal>)``
    calls (plain, attribute, or aliased form) are recorded the same as a
    static ``import <literal>``. A relative ``import_module(".x", package)``
    is resolved when *package* is a literal, ``__package__`` or ``__name__``.
    A target the source cannot name (a variable, a call result) produces no
    ImportRecord; ``SourceFile.unresolved`` lists each such call, and each
    call of a loader.

    ``uses`` collects each chain of names read off a module the file imported,
    also through ``stock = myapp.stock``, ``getattr(myapp, "stock")`` and a
    quoted annotation. ``SourceReader`` turns those into import records.
    """

    def __init__(self, file: SourceFile, submodules: Callable[[str], Collection[str]]) -> None:
        self.file = file
        self.uses: list[_ModuleUse] = []
        self._submodules = submodules
        self._module = _Scope()
        self._module.runtime_bindings = file.runtime_bindings
        self._chains: list[_Chain] = []
        self._direct_imports: dict[tuple[_Scope, str], ImportRecord] = {}
        self._deferred_loads: set[tuple[_Scope, str]] = set()
        self._classes: list[_Defined] = []
        self._decorated: list[_Defined] = []
        self._constructions: list[tuple[_Scope, list[str], int, list[str] | None]] = []
        self._first_arguments: dict[int, list[str]] = {}
        self._dropped: list[tuple[_Scope, list[str], ast.Call]] = []
        self._async_bodies: set[_Scope] = set()
        self._declared_exports: list[str] | None = None
        self._postponed = False  # ``from __future__ import annotations``
        self._star = False
        self._type_checking = {"TYPE_CHECKING"}
        self._importlib: set[str] = set()
        self._import_module: set[str] = set()
        self._sqlalchemy_modules: set[str] = set()
        self._sqlalchemy_symbols: dict[str, str] = {}
        self._handlers: dict[type[ast.AST], Callable[..., list[_Visit] | None]] = {
            ast.Import: self._import,
            ast.ImportFrom: self._import_from,
            ast.Call: self._call,
            ast.Expr: self._statement,
            ast.Assign: self._assign,
            ast.AnnAssign: self._assign,
            ast.If: self._if,
            ast.FunctionDef: self._function,
            ast.AsyncFunctionDef: self._function,
            ast.ClassDef: self._class,
            ast.Name: self._name,
            ast.NamedExpr: self._walrus,
            ast.Attribute: self._attribute,
            ast.Subscript: self._subscript,
            ast.Constant: self._quoted_type,
            ast.Lambda: self._lambda,
            ast.ListComp: self._comprehension,
            ast.SetComp: self._comprehension,
            ast.GeneratorExp: self._comprehension,
            ast.DictComp: self._comprehension,
            ast.For: self._for,
            ast.AsyncFor: self._for,
            ast.With: self._with,
            ast.AsyncWith: self._with,
            ast.ExceptHandler: self._except,
            ast.match_case: self._case,
            ast.Global: self._declare,
            ast.Nonlocal: self._declare,
        }

    def scan(self, tree: ast.Module) -> None:
        self._module.body = tree.body
        pending: list[_Visit] = [(tree, self._module, True, _CODE)]
        while pending:
            node, scope, live, place = pending.pop()
            handler = self._handlers.get(type(node))
            children = handler(node, scope, live, place) if handler is not None else None
            if children is None:
                children = [
                    (child, scope, live, place)
                    for child in ast.iter_child_nodes(node)
                    if type(child) not in _LEAVES
                    or (place == _TYPE and type(child) is ast.Constant)
                ]
            children.reverse()
            pending += children

        file, module = self.file, self._module
        file.bindings = {name: bound.module for name, bound in module.modules.items()}
        file.bindings |= dict.fromkeys(module.others | module.rebound | set(module.aliases))
        if self._star:
            file.bindings["*"] = None
        if self._declared_exports is not None:
            file.exports = self._declared_exports
        # Resolve after the walk: a function may read a later module import,
        # or a local binding may shadow the import throughout its whole body.
        for scope, name in self._deferred_loads:
            self._mark_runtime(scope, name)
        for chain in self._chains:
            self._resolve(*chain)
        file.classes = [self._definition(*defined) for defined in self._classes]
        file.decorated = [self._definition(*defined) for defined in self._decorated]
        for scope, called, line, outer in self._constructions:
            target = scope.origin(called, file.module)
            if target is not None:
                function = scope.qualname.removesuffix(".<locals>")
                passed_to = scope.origin(outer, file.module) if outer else None
                file.constructions.append(Construction(target, line, function, passed_to))
        for scope, called, call in self._dropped:
            target = scope.origin(called, file.module)
            if target is not None:
                file.dropped_calls.append(
                    DroppedCall(
                        target,
                        ".".join(called),
                        _in_short(_argument(call, 0, "event")),
                        call.lineno,
                        scope.qualname.removesuffix(".<locals>"),
                        scope.home in self._async_bodies,
                    )
                )

    def _definition(
        self,
        scope: _Scope,
        node: ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef,
        parameter: ast.expr | None,
    ) -> Definition:
        def origin(expression: ast.expr | None) -> str | None:
            names = _dotted_name(expression) if expression is not None else None
            return scope.origin(names, self.file.module) if names else None

        decorators = [
            decorator.func if isinstance(decorator, ast.Call) else decorator
            for decorator in node.decorator_list
        ]
        return Definition(
            scope.nested(node.name),
            node.lineno,
            [name for name in map(origin, decorators) if name is not None],
            origin(_unquoted(parameter)),
            tuple(name for name in map(origin, getattr(node, "bases", ())) if name is not None),
        )

    # -- imports ------------------------------------------------------------

    def _record(
        self,
        line: int,
        target: str,
        aliases: list[ast.alias],
        live: bool,
        *,
        from_own_package: bool = False,
        module_alias: str | None = None,
    ) -> ImportRecord:
        record = ImportRecord(
            self.file.path,
            line,
            target,
            [alias.name for alias in aliases],
            local_names=[alias.asname or alias.name for alias in aliases],
            type_only=not live,
            name_lines=[alias.lineno for alias in aliases],
            location=self.file.location,
            from_own_package=from_own_package,
            module_alias=module_alias,
        )
        self.file.imports.append(record)
        return record

    def _import(self, node: ast.Import, scope: _Scope, live: bool, place: int) -> list[_Visit]:
        for alias in node.names:
            root = alias.name.split(".", 1)[0]
            local = alias.asname or root
            bound = alias.name if alias.asname else root
            binding = _ModuleBinding(bound, not live, local, alias.lineno, alias.name)
            scope.bind(local, binding, live=live)
            if root == "importlib":
                self._importlib.add(local)
            elif root == "sqlalchemy":
                self._sqlalchemy_modules.add(local)
            self._record(alias.lineno, alias.name, [], live, module_alias=local)
        return []

    def _import_from(
        self, node: ast.ImportFrom, scope: _Scope, live: bool, place: int
    ) -> list[_Visit]:
        target = _import_from_target(node, self.file.package)
        self._type_checking.update(_type_checking_names(node))
        home = scope.home
        for alias in node.names:
            local = alias.asname or alias.name
            if target == "importlib" and alias.name == "import_module":
                self._import_module.add(local)
            elif target.split(".", 1)[0] == "sqlalchemy":
                if alias.name in _SQLALCHEMY_TABLE_SYMBOLS:
                    self._sqlalchemy_symbols[local] = alias.name
                elif target == "sqlalchemy" and alias.name in _SQLALCHEMY_TABLE_MODULES:
                    self._sqlalchemy_modules.add(local)

        submodules = self._submodules(target)
        names: list[ast.alias] = []
        for alias in node.names:
            local = alias.asname or alias.name
            # A ``_``-prefixed name is never split off: application modules are
            # never private, and rule 1 reads such names from the statement.
            if alias.name in submodules and not alias.name.startswith("_"):
                bound = f"{target}.{alias.name}"
                binding = _ModuleBinding(bound, not live, local, alias.lineno, bound)
                scope.bind(local, binding, live=live)
                self._record(alias.lineno, bound, [], live, module_alias=local)
                continue
            names.append(alias)
            if alias.name == "*":
                # What the star binds is not known here, so no name bound so far is sure.
                self._star = True
                if live and home is self._module:
                    self.file.runtime_bindings.add("*")
                home.rebound.update(home.modules)
                continue
            scope.bind(local, origin=f"{target}.{alias.name}", live=live, line=alias.lineno)
            self._postponed = self._postponed or (target == "__future__" and local == "annotations")
            if home is self._module and f"{target}.".startswith(f"{self.file.package}."):
                self._export(local)
        if names:
            record = self._record(node.lineno, target, names, live)
            for local in record.local_names:
                self._direct_imports[scope.landing(local), local] = record
        return []

    def _call(self, node: ast.Call, scope: _Scope, live: bool, place: int) -> list[_Visit] | None:
        if _literal_getattr(node) is not None:
            return self._attribute(node, scope, live, place)
        function = _dotted_name(node.func)
        name = getattr(node.func, "attr", getattr(node.func, "id", None))
        if name in ("publish", "publish_sync"):
            self.file.publish_calls += 1
        elif live and (
            name in _LOADERS
            or (
                name in _IMPORTERS_BY_NAME
                and not _literal_strings(node.args[0] if node.args else None)
                and (function or [""])[0] != "importlib"  # its ``resolve_name`` imports nothing
            )
        ):
            self.file.unresolved.append((node.lineno, ast.unparse(node)))
        if function is None:
            return None
        if function == ["__import__"] or (
            len(function) == 1 and function[0] in self._import_module
        ):
            self._dynamic_import(node, live, relative=function != ["__import__"])
        elif (
            len(function) == 2 and function[1] == "import_module" and function[0] in self._importlib
        ):
            self._dynamic_import(node, live, relative=True)
        else:
            self._table_call(node, function)
        if not live:
            return None
        self._first_arguments[id(_argument(node, 0, "event"))] = function
        # ``Placed(...)``, and ``Placed.of(...)`` where the class builds itself.
        called = function if _names_class(function[-1]) else function[:-1]
        if called and _names_class(called[-1]):
            outer = self._first_arguments.get(id(node))
            self._constructions.append((scope, called, node.lineno, outer))
        return None

    def _statement(self, node: ast.Expr, scope: _Scope, live: bool, place: int) -> None:
        if live and isinstance(node.value, ast.Call):
            function = _dotted_name(node.value.func)
            if function is not None:
                self._dropped.append((scope, function, node.value))

    def _dynamic_import(self, node: ast.Call, live: bool, *, relative: bool) -> None:
        """Record the import *node* performs, or list it as unresolved.

        A relative ``import_module(".x", package)`` resolves against that
        package, as ``importlib.util.resolve_name`` does at runtime.
        """
        target = _string_arg(node, 0, "name")
        from_own_package = False
        if target is not None and target.startswith(".") and relative:
            package = _string_arg(node, 1, "package")
            anchor = _argument(node, 1, "package")
            if isinstance(anchor, ast.Name) and anchor.id in ("__package__", "__name__"):
                from_own_package = True
                package = self.file.module if anchor.id == "__name__" else self.file.package
            try:
                target = importlib.util.resolve_name(target, package) if package else None
            except ImportError:
                target = None
        if target is not None:
            self._record(node.lineno, target, [], live, from_own_package=from_own_package)
        elif live:
            self.file.unresolved.append((node.lineno, ast.unparse(node)))

    # -- tables -------------------------------------------------------------

    def _table_call(self, node: ast.Call, function: list[str]) -> None:
        if len(function) == 1:
            symbol = self._sqlalchemy_symbols.get(function[0])
        else:
            symbol = function[-1] if function[0] in self._sqlalchemy_modules else None
        if symbol == "Table":
            for table in _literal_strings(_argument(node, 0, "name")):
                schemas = _literal_strings(_keyword(node, "schema"))
                schema = schemas[0] if schemas else None
                self.file.tables.append(TableRef(table, schema, node.lineno, "define"))
        elif symbol in ("ForeignKey", "ForeignKeyConstraint"):
            targets = (
                _argument(node, 0, "column")
                if symbol == "ForeignKey"
                else _argument(node, 1, "refcolumns")
            )
            for target in _literal_strings(targets):
                parts = target.split(".")
                if len(parts) >= 2:
                    schema = ".".join(parts[:-2]) or None
                    self.file.tables.append(TableRef(parts[-2], schema, node.lineno, "reference"))

    def _table_name(self, node: ast.Assign | ast.AnnAssign, scope: _Scope) -> None:
        if "__tablename__" in _assigned_names(node):
            for table in _literal_strings(node.value):
                self.file.tables.append(TableRef(table, scope.home.schema, node.lineno, "define"))

    # -- branches that never run --------------------------------------------

    def _if(self, node: ast.If, scope: _Scope, live: bool, place: int) -> list[_Visit]:
        value = _static_truth(node.test, self._type_checking)
        return [
            (node.test, scope, live, place),
            *((child, scope, live and value is not False, place) for child in node.body),
            *((child, scope, live and value is not True, place) for child in node.orelse),
        ]

    # -- scopes -------------------------------------------------------------

    def _function(
        self, node: ast.FunctionDef | ast.AsyncFunctionDef, scope: _Scope, live: bool, place: int
    ) -> list[_Visit]:
        decorators = [_decorator_name(decorator) for decorator in node.decorator_list]
        self.file.functions.append((node.name, decorators))
        self._define(node, scope, live, exported="listener" not in decorators)
        args = node.args
        parameters = [*args.posonlyargs, *args.args, *args.kwonlyargs]
        if live and decorators:
            event = parameters[0].annotation if parameters else None
            self._decorated.append((scope, node, event))
        defaults = [*args.defaults, *args.kw_defaults]
        first_default = len(args.posonlyargs) + len(args.args) - len(args.defaults)
        for parameter, default in zip(parameters[first_default:], defaults, strict=True):
            self._maybe_called(parameter.annotation, default)
        around = self._with_type_parameters(node, scope)
        body = _Scope(around, f"{scope.nested(node.name)}.<locals>", body=node.body, deferred=True)
        if isinstance(node, ast.AsyncFunctionDef):
            self._async_bodies.add(body)
        parameters += [each for each in (args.vararg, args.kwarg) if each is not None]
        for parameter in parameters:
            body.others.add(parameter.arg)
        evaluated = [*node.decorator_list, *defaults]
        annotations = [node.returns, *(parameter.annotation for parameter in parameters)]
        return [
            *((child, scope, live, _CODE) for child in evaluated if child is not None),
            *((child, around, live, _TYPE) for child in annotations if child is not None),
            *((child, around, live, _TYPE) for child in getattr(node, "type_params", ())),
            *((child, body, live, _CODE) for child in node.body),
        ]

    def _class(self, node: ast.ClassDef, scope: _Scope, live: bool, place: int) -> list[_Visit]:
        self._define(node, scope, live, exported=True)
        if live:
            self._classes.append((scope, node, None))
        around = self._with_type_parameters(node, scope)
        body = _Scope(around, scope.nested(node.name), is_class=True, body=node.body)
        body.schema = _table_args_schema(node.body)
        return [
            *((child, scope, live, _CODE) for child in node.decorator_list),
            *((child, around, live, _CODE) for child in (*node.bases, *node.keywords)),
            *((child, around, live, _CODE) for child in getattr(node, "type_params", ())),
            *((child, body, live, _CODE) for child in node.body),
        ]

    def _define(
        self,
        node: ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef,
        scope: _Scope,
        live: bool,
        *,
        exported: bool,
    ) -> None:
        scope.bind(node.name, live=live)
        scope.rebind(node.name, node)
        if exported and scope.home is self._module:
            self._export(node.name)

    def _with_type_parameters(self, node: ast.AST, scope: _Scope) -> _Scope:
        """*scope*, or one inside it that binds *node*'s PEP 695 parameters (Python 3.12)."""
        parameters = getattr(node, "type_params", ())
        return _Scope(scope, block=[p.name for p in parameters]) if parameters else scope

    def _export(self, name: str) -> None:
        if not name.startswith("_") and name not in self.file.exports:
            self.file.exports.append(name)

    def _lambda(self, node: ast.Lambda, scope: _Scope, live: bool, place: int) -> list[_Visit]:
        args = node.args
        body = _Scope(scope, deferred=True)
        for parameter in (*args.posonlyargs, *args.args, *args.kwonlyargs, args.vararg, args.kwarg):
            if parameter is not None:
                body.others.add(parameter.arg)
        return [
            *(
                (default, scope, live, place)
                for default in (*args.defaults, *args.kw_defaults)
                if default is not None
            ),
            (node.body, body, live, place),
        ]

    def _comprehension(
        self,
        node: ast.ListComp | ast.SetComp | ast.GeneratorExp | ast.DictComp,
        scope: _Scope,
        live: bool,
        place: int,
    ) -> list[_Visit]:
        first, inside = _comprehension_parts(node)
        own = _Scope(scope, is_comprehension=True, deferred=isinstance(node, ast.GeneratorExp))
        return [(first, scope, live, place), *((child, own, live, place) for child in inside)]

    def _for(
        self, node: ast.For | ast.AsyncFor, scope: _Scope, live: bool, place: int
    ) -> list[_Visit]:
        block = _Scope(scope, block=_stored_names(node.target))
        return [
            (node.iter, scope, live, place),
            (node.target, scope, live, place),
            *((child, block, live, place) for child in node.body),
            *((child, scope, live, place) for child in node.orelse),
        ]

    def _with(
        self, node: ast.With | ast.AsyncWith, scope: _Scope, live: bool, place: int
    ) -> list[_Visit]:
        targets = [item.optional_vars for item in node.items if item.optional_vars is not None]
        names = [name for target in targets for name in _stored_names(target)]
        block = _Scope(scope, block=names) if names else scope
        return [
            *((item, scope, live, place) for item in node.items),
            *((child, block, live, place) for child in node.body),
        ]

    def _except(
        self, node: ast.ExceptHandler, scope: _Scope, live: bool, place: int
    ) -> list[_Visit] | None:
        if node.name is None:
            return None
        scope.bind(node.name)
        block = _Scope(scope, block=[node.name])
        caught = [(node.type, scope, live, place)] if node.type is not None else []
        return [*caught, *((child, block, live, place) for child in node.body)]

    def _case(
        self, node: ast.match_case, scope: _Scope, live: bool, place: int
    ) -> list[_Visit] | None:
        names = _captured_names(node.pattern)
        if not names:
            return None
        for name in names:
            scope.bind(name, live=live)
        block = _Scope(scope, block=names)
        inside = [node.guard, *node.body] if node.guard is not None else node.body
        return [(node.pattern, scope, live, place), *((c, block, live, place) for c in inside)]

    def _declare(
        self, node: ast.Global | ast.Nonlocal, scope: _Scope, live: bool, place: int
    ) -> None:
        scope.home.declared.update(dict.fromkeys(node.names, isinstance(node, ast.Global)))

    # -- bindings and uses --------------------------------------------------

    def _assign(
        self, node: ast.Assign | ast.AnnAssign, scope: _Scope, live: bool, place: int
    ) -> list[_Visit]:
        self._table_name(node, scope)
        names = _assigned_names(node)
        targets = node.targets if isinstance(node, ast.Assign) else [node.target]
        children: list[_Visit] = []
        if isinstance(node, ast.AnnAssign):
            self._maybe_called(node.annotation, node.value)
            children.append((node.annotation, scope, live, _TYPE))
        elif scope.home is self._module and "__all__" in names:
            self._declared_exports = _literal_strings(node.value)
        if node.value is not None:
            if scope.home.is_class:
                # In a class body, the first Item = Item() reads the module's
                # Item before storing the attribute. Keep other class names visible.
                fresh = [n for n in names if n in self._module.sites and not scope.home.binds(n)]
                if fresh:
                    scope = _Scope(scope, block=())
                    scope.declared.update(dict.fromkeys(fresh, True))
            children.append((node.value, scope, live, place))
            alias = _access(node.value)[0] if names else None
            for name in names:
                if alias is not None:
                    scope.bind_alias(name, alias, node.lineno, live)
                else:
                    scope.bind(name, live=live)
                scope.rebind(name, node)
            # Visiting a simple Store again would shadow its alias. A destructuring
            # target still binds its elements individually.
            targets = [target for target in targets if not isinstance(target, ast.Name)]
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            scope.bind(node.target.id)
            return children
        return [*((target, scope, live, place) for target in targets), *children]

    def _name(self, node: ast.Name, scope: _Scope, live: bool, place: int) -> list[_Visit]:
        if not isinstance(node.ctx, ast.Load):
            scope.bind(node.id, live=live and isinstance(node.ctx, ast.Store))
        elif place in (_CODE, _METADATA):
            self.file.legacy_loads.add(node.id)
            if live and place == _CODE:
                self._load(scope, node.id)
        return []

    def _load(self, scope: _Scope, name: str) -> None:
        # Only free names in a function or generator can pick up later
        # imports. Class bodies and eager comprehensions run immediately.
        current = scope.home
        while current.parent is not None and not current.binds(name):
            if current.deferred:
                self._deferred_loads.add((scope, name))
                return
            current = current.parent.home
        self._mark_runtime(scope, name)

    def _mark_runtime(self, scope: _Scope, name: str) -> None:
        binder = scope.binder(name)
        if binder is not None and (record := self._direct_imports.get((binder, name))) is not None:
            record.runtime_locals.add(name)

    def _walrus(self, node: ast.NamedExpr, scope: _Scope, live: bool, place: int) -> list[_Visit]:
        around = scope.home
        while around.is_comprehension and around.parent is not None:  # PEP 572
            around = around.parent.home
        around.bind(node.target.id, live=live)
        return [(node.value, scope, live, place)]

    def _attribute(
        self, node: ast.Attribute | ast.Call, scope: _Scope, live: bool, place: int
    ) -> list[_Visit]:
        """Take ``a.b.c`` as one use, then continue below the whole chain."""
        access, arguments = _access(node)
        if access is not None:
            self._chains.append((scope, access, node.lineno, live, place))
        return [(arg, scope, live, place) for arg in arguments]

    def _resolve(
        self,
        scope: _Scope,
        access: _Access,
        line: int,
        live: bool,
        place: int,
    ) -> None:
        """Keep a chain that starts from a module of the application."""
        names, getattr_at, defaults = access
        bound = self._module_named(names[0], scope)
        if bound is None or bound.module.split(".", 1)[0] != self.file.package.split(".", 1)[0]:
            return
        starts = [(0, bound)]
        if getattr_at is not None and scope.binder("getattr") is not None:
            names = names[:getattr_at]  # the file's own ``getattr`` returns anything
        elif defaults:
            self._module_path(bound, access, scope, frozenset(), starts)
        runtime = live and place == _CODE
        for index, binding in starts:
            type_only = not live or binding.type_only or (place == _TYPE and self._postponed)
            local = ".".join(names[: index + 1])
            rest = tuple(names[index + 1 :])
            self.uses.append(
                _ModuleUse(binding, rest, local, scope.site(local), line, runtime, type_only)
            )

    def _module_named(
        self, name: str, scope: _Scope, seen: frozenset[tuple[_Scope, str]] = frozenset()
    ) -> _ModuleBinding | None:
        """The module *name* is in *scope* and whether only type-only code
        binds it, or None when it is, or may be, anything else.

        *seen* holds the ``(scope, name)`` aliases already followed.
        """
        binder = scope.binder(name)
        if binder is None or binder.is_block or (binder, name) in seen:
            return None
        if name in binder.modules and name not in binder.rebound:
            if binder.is_class and binder.modules[name].type_only:
                # A class body that only type-only code binds the name in reads
                # the module's binding at runtime, never an enclosing function's.
                found = self._module_named(name, self._module, seen)
                if found is not None and not found.type_only:
                    return found
            return binder.modules[name]
        if name in binder.others or name not in binder.aliases:
            return None
        access, type_only, where = binder.aliases[name]
        if access.getattr_at is not None and where.binder("getattr") is not None:
            return None
        seen = seen | {(binder, name)}
        base = self._module_named(access.parts[0], where, seen)
        if base is None:
            return None
        found = self._module_path(base, access, where, seen)
        return found._replace(type_only=True) if found and type_only else found

    def _module_path(
        self,
        found: _ModuleBinding,
        access: _Access,
        binder: _Scope,
        seen: frozenset[tuple[_Scope, str]],
        starts: list[tuple[int, _ModuleBinding]] | None = None,
    ) -> _ModuleBinding | None:
        """Follow a module alias, recording where a default takes over a direct use."""
        module = found.module
        for index, part in enumerate(access.parts[1:], 1):
            if not part.startswith("_") and part in self._submodules(module):
                module = f"{module}.{part}"
                continue
            default = access.defaults.get(index)
            if not default or (base := self._module_named(default.parts[0], binder, seen)) is None:
                return None
            fallback = self._module_path(base, default, binder, seen)
            if fallback is None:
                return None
            found = fallback._replace(
                fallback_for=(*found.fallback_for, *fallback.fallback_for, (module, part))
            )
            module = found.module
            if starts is not None and index + 1 < len(access.parts):
                starts.append((index, found))
        return found._replace(module=module)

    # -- annotations --------------------------------------------------------

    def _maybe_called(self, annotation: ast.expr | None, default: ast.expr | None) -> None:
        """Note the names of an annotation beside a default FastAPI may read."""
        if annotation is not None and not isinstance(default, ast.Constant | None):
            self.file.maybe_called |= _names_in(annotation)

    def _subscript(
        self, node: ast.Subscript, scope: _Scope, live: bool, place: int
    ) -> list[_Visit] | None:
        """``Annotated[T, metadata]``: the metadata is evaluated and names no
        type. Nor do the strings of ``Literal["a"]``."""
        if place != _TYPE or (name := _dotted_name(node.value)) is None:
            return None
        items = node.slice.elts if isinstance(node.slice, ast.Tuple) else [node.slice]
        if name[-1] == "Annotated" or (
            len(items) > 1 and scope.origin(name, self.file.module) in _ANNOTATED
        ):
            self.file.maybe_called |= _names_in(node.slice)
            annotated, *metadata = items or [node.slice]
            return [
                (annotated, scope, live, _TYPE),
                *((item, scope, live, _METADATA) for item in metadata),
            ]
        if name[-1] == "Literal":
            return [(item, scope, live, _TYPE) for item in items if type(item) is not ast.Constant]
        # An alias imported through another file may also stand for Annotated.
        # The FastAPI pass follows those imports when a type is in question.
        if len(items) > 1:
            self.file.maybe_called |= _names_in(node.slice)
        return None

    def _quoted_type(
        self, node: ast.Constant, scope: _Scope, live: bool, place: int
    ) -> list[_Visit]:
        """A type in quotes names what the unquoted one does, but nothing evaluates it."""
        quoted = _unquoted(node) if place == _TYPE else node
        if quoted is None or quoted is node:
            return []
        ast.increment_lineno(quoted, node.lineno - 1)
        return [(quoted, scope, False, _TYPE)]


def _in_short(argument: ast.expr | None) -> str:
    """``Placed(...)`` for a call, a name as it is, and ``...`` for anything else."""
    if isinstance(argument, ast.Call):
        return f"{_in_short(argument.func)}(...)"
    return ".".join((argument and _dotted_name(argument)) or ["..."])


def _names_class(name: str) -> bool:
    """Whether *name* reads as a class: its first letter is not lowercase."""
    return not name.lstrip("_")[:1].islower()


def _unquoted(annotation: ast.expr | None) -> ast.expr | None:
    """The expression a quoted annotation holds, else *annotation* itself."""
    if isinstance(annotation, ast.Constant) and isinstance(annotation.value, str):
        try:
            return ast.parse(annotation.value, mode="eval").body
        except (SyntaxError, ValueError, RecursionError, MemoryError):
            return None
    return annotation


def _decorator_name(decorator: ast.expr) -> str:
    """The last name of a decorator: ``listener`` for ``@modulith.listener(...)``."""
    while isinstance(decorator, ast.Call):
        decorator = decorator.func
    name = _dotted_name(decorator)
    if name is not None:
        return name[-1]
    return decorator.attr if isinstance(decorator, ast.Attribute) else ""


# ---------------------------------------------------------------------------
# Ignore comments
# ---------------------------------------------------------------------------


_IGNORE_COMMENT = re.compile(rb"#\s*modulith:\s*ignore\b(?:\[([^\]]*)\])?")


def _ignores(source: bytes, tree: ast.Module | None) -> dict[int, list[Ignore]]:
    """The ``# modulith: ignore[rule, ...]`` comments of a file, by line.

    A comment on a continuation line of an import also applies to the first
    line, where rules about the whole statement report it. An ignore without a
    rule name is recorded with an empty rule, which matches nothing.
    """
    if not _IGNORE_COMMENT.search(source):
        return {}
    comments = list(enumerate(source.splitlines(), start=1))
    if tree is not None:  # tokens tell a comment from a string that quotes one
        comments = [
            (token.start[0], token.string.encode())
            for token in tokenize.tokenize(io.BytesIO(source).readline)
            if token.type == tokenize.COMMENT
        ]
    ignores: dict[int, list[Ignore]] = {}
    for number, comment in comments:
        match = _IGNORE_COMMENT.search(comment)
        if match is not None:
            rules = (match[1] or b"").decode("utf-8", "replace").split(",")
            ignores[number] = [Ignore(number, rule.strip()) for rule in rules]
    for node in ast.walk(tree) if tree is not None else ():
        if isinstance(node, ast.Import | ast.ImportFrom) and node.end_lineno != node.lineno:
            for number in range(node.lineno + 1, (node.end_lineno or node.lineno) + 1):
                if number in ignores:
                    ignores[node.lineno] = ignores.get(node.lineno, []) + ignores[number]
    return ignores


# ---------------------------------------------------------------------------
# Reading modules, each file once
# ---------------------------------------------------------------------------


class SourceReader:
    """Scans modules and remembers the results, so each file is parsed once.

    *find_dir* maps a dotted package to its directory, or to None for a
    package whose source is not the application's.
    """

    def __init__(self, find_dir: Callable[[str], Path | None] | None = None) -> None:
        self._find_dir = find_dir or _find_package_dir
        self._module_dir = find_dir or _package_dir
        self.reported: set[str] = set()  # misspelled rule names already logged

        # Why the import of a file with event classes failed, or None, by module.
        # None where a check may only read files, as while the application starts.
        self.import_errors: dict[str, str | None] | None = None

        self._directories: dict[str, Path | None] = {}
        self._modules: dict[str, ModuleScan] = {}
        self._files: dict[Path, SourceFile] = {}
        self._uses: dict[Path, list[_ModuleUse]] = {}  # of scanned files, until recorded
        self._paths: dict[str, Path | None] = {}
        self._submodules: dict[str, frozenset[str]] = {}
        self.followed: _Run | None = None  # what ``_fastapi`` read

    def module(self, package: str) -> ModuleScan:
        """The scan of the module at the dotted path *package*."""
        if package not in self._modules:
            path = self.source_path(package)
            single = path is not None and path.name != "__init__.py"
            root = path if single else self._directory(package) or self._module_dir(package)
            self._modules[package] = (
                ModuleScan([], [], []) if root is None else self._scan_module(package, root)
            )
        return self._modules[package]

    def _scan_module(self, package: str, root: Path) -> ModuleScan:
        source_root = root.parents[package.count(".")]

        def portable(path: Path) -> str:
            return path.relative_to(source_root).as_posix()

        if root.is_file():  # a module of one file, such as ``contracts.py``
            package = package.rpartition(".")[0]
            listing = SourceListing([root], [], [])
            root = root.parent
        elif holds_tests(root):
            return ModuleScan([], [], [portable(root)])
        else:
            listing = source_files(root)
        scan = ModuleScan([], [], [portable(path) for path in listing.skipped])
        for path in listing.files:
            file = self.file(path, _file_package(root, package, path), portable(path))
            (scan.files if file.error is None else scan.unreadable).append(file)
        for error in listing.unreadable:
            path = Path(error.filename)
            scan.unreadable.append(SourceFile(path, package, portable(path), error=_reason(error)))
        return scan

    def file(self, path: Path, package: str, location: str) -> SourceFile:
        """The scan of one file; ``error`` is set when it cannot be read."""
        file = self._scanned(path, package, location)
        uses = self._uses.pop(path, None)
        if uses:
            self._record_uses(file, uses)
        return file

    def _scanned(self, path: Path, package: str, location: str) -> SourceFile:
        """The scan of one file, its uses of module objects aside: recording
        those may need the scan of another file, and that one's of this."""
        if path not in self._files:
            self._files[path] = self._scan_file(SourceFile(path, package, location))
        return self._files[path]

    def _scan_file(self, file: SourceFile) -> SourceFile:
        source = b""
        try:
            source = file.path.read_bytes()
            tree = _parse(source, file.path)
            scanner = _Scanner(file, self.submodules)
            scanner.scan(tree)
            self._uses[file.path] = scanner.uses
        except (OSError, SyntaxError, RecursionError) as exc:
            line = exc.lineno if isinstance(exc, SyntaxError) else None
            file = SourceFile(
                file.path, file.package, file.location, error=_reason(exc), error_line=line
            )
            tree = None
        file.ignores = _ignores(source, tree)
        return file

    def _record_uses(self, file: SourceFile, uses: list[_ModuleUse]) -> None:
        """Add to *file* the imports its uses of module objects amount to.

        A use adds only what the file's imports do not name, once however often
        it repeats: a module that no import names, and a private or capitalized
        name read off a module. A use in running code counts only the imports
        that run as naming it, so a type-only import never hides it.
        """
        every = _Named(file.imports)
        running = _Named([record for record in file.imports if not record.type_only])
        found: dict[tuple[str | int | None, ...], ImportRecord] = {}
        for use in uses:
            reached = self._follow(use, every if use.type_only else running)
            if reached is None:
                continue
            module, via, rest = reached
            # An ignore comment accepts the use on its line, not the ones after it.
            at = use.line if use.line in file.ignores else None
            records: list[tuple[tuple[str | int | None, ...], list[str], list[str], str]] = []
            if module != via:
                records.append(((module, via, use.local, at), [], [], via))
            name = rest[0] if rest else ""
            if name[:1].isupper() and use.runtime:
                file.runtime_names.add((use.binding.line, f"{module}.{name}"))
            if (is_private(name) or name[:1].isupper()) and (module, name) not in (
                every if use.type_only else running
            ).names:
                local = ".".join([use.local, *use.names[: len(use.names) - len(rest) + 1]])
                records.append(((module, local, at), [name], [local], module))
            for key, names, local_names, start in records:
                record = ImportRecord(
                    file.path,
                    use.line,
                    module,
                    names,
                    local_names=local_names,
                    type_only=use.type_only,
                    name_lines=[use.line] * len(names),
                    location=file.location,
                    via=start,
                    module_alias=use.binding.alias,
                    import_line=use.binding.line,
                    import_target=use.binding.target,
                    local_line=use.local_line,
                )
                first = found.setdefault((*key, use.binding.line, use.binding.alias), record)
                first.type_only = first.type_only and use.type_only
        file.imports += found.values()

    def _follow(self, use: _ModuleUse, named: _Named) -> tuple[str, str, tuple[str, ...]] | None:
        """The module *use* reaches, the one of *named* it starts from, and the names it reads on.

        A package may bind a submodule's name to something else: after ``from
        .router import router`` in ``orders/__init__.py``, ``orders.router`` is
        an object of any kind, and its ``_attributes`` are not the module's.
        None when that happens on the way to the module the use starts from, or
        when a private module lies on the way: its import is reported itself.
        """
        for package, attr in use.binding.fallback_for:
            bindings = self.initializer(package).runtime_bindings
            if attr in bindings or "*" in bindings or "__getattr__" in bindings:
                return None
        module, *imported = use.binding.module.split(".")
        for name in imported:
            if is_private(name) or self._rebinds(module, name):
                return None
            module = f"{module}.{name}"
        rest = use.names
        while rest:
            name, target = rest[0], f"{module}.{rest[0]}"
            if name.startswith("_") or name not in self.submodules(module):
                if target in named.modules:
                    return None
                break
            if self._rebinds(module, name):
                break
            module, rest = target, rest[1:]
        start = module
        while start != use.binding.module and start not in named.modules:
            start = start.rpartition(".")[0]
        return module, start, rest

    def _rebinds(self, package: str, name: str) -> bool:
        """Whether *package* may bind its submodule's name to something else."""
        bindings = self.initializer(package).bindings
        submodule = f"{package}.{name}"
        return "*" in bindings or bindings.get(name, submodule) != submodule

    def _directory(self, package: str) -> Path | None:
        if package not in self._directories:
            self._directories[package] = self._find_dir(package)
        return self._directories[package]

    def submodules(self, package: str) -> frozenset[str]:
        """The modules and packages directly inside *package* on disk."""
        if package not in self._submodules:
            directory = self._directory(package)
            try:
                entries = list(os.scandir(directory)) if directory is not None else []
            except OSError:
                entries = []
            self._submodules[package] = frozenset(
                entry.name.removesuffix(".py")
                for entry in entries
                if entry.name.endswith(".py") or entry.is_dir()
            )
        return self._submodules[package]

    def source_path(self, module: str) -> Path | None:
        """The file that importing *module* runs, or None without one on disk."""
        if module not in self._paths:
            self._paths[module] = self._source_path(module)
        return self._paths[module]

    def _source_path(self, module: str) -> Path | None:
        directory = self._directory(module)
        if directory is not None and (directory / "__init__.py").is_file():
            return directory / "__init__.py"
        parent, _dot, name = module.rpartition(".")
        folder = self._directory(parent) if parent else None
        if folder is None or name not in self.submodules(parent):
            return None
        path = folder / f"{name}.py"
        return path if path.is_file() else None

    def initializer(self, package: str) -> SourceFile:
        """The scan of the file that importing *package* runs; empty when it has none."""
        path = self.source_path(package)
        if path is None:
            missing = (self._directory(package) or Path()) / "__init__.py"
            return SourceFile(missing, package, missing.name)
        depth = package.count(".")
        if path.name == "__init__.py":
            source_root = path.parents[depth + 1]
        else:
            source_root, package = path.parents[depth], package.rpartition(".")[0]
        return self._scanned(path, package, path.relative_to(source_root).as_posix())


class _Named:
    """What some of a file's imports name: modules, and ``(module, name)`` pairs."""

    def __init__(self, imports: Iterable[ImportRecord]) -> None:
        self.modules = {record.target_module for record in imports}
        self.names = {(r.target_module, name) for r in imports for name in r.imported_names}


def _reason(exc: Exception) -> str:
    """Why a file could not be scanned, without the checkout's absolute path."""
    if isinstance(exc, OSError):
        return f"could not be read: {exc.strerror or exc}"
    if isinstance(exc, RecursionError):
        return "could not be parsed: source is nested too deeply"
    if isinstance(exc, SyntaxError) and exc.lineno:
        # str(exc) names the file again.
        return f"could not be parsed: {exc.msg} (line {exc.lineno})"
    return f"could not be parsed: {exc}"


_reader: ContextVar[SourceReader | None] = ContextVar("modulith_source_reader", default=None)


@contextmanager
def shared_scan(reader: SourceReader | None = None) -> Iterator[SourceReader]:
    """Make every ``scan_module`` call inside the block share one reader.

    A nested block joins the reader already in place, so a command that opens
    one around several checks pays for one scan.
    """
    current = reader or _reader.get() or SourceReader()
    token = _reader.set(current)
    try:
        yield current
    finally:
        _reader.reset(token)


def scan_module(module: ModuleInfo) -> ModuleScan:
    """The scanned source of *module*."""
    with shared_scan() as reader:
        return reader.module(module.package)
