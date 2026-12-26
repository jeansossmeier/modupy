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
from collections.abc import Callable, Collection, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from pathlib import Path
from typing import NamedTuple

from modulith.types import ModuleInfo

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


def holds_tests(directory: Path) -> bool:
    """Whether *directory* is a test suite rather than a domain called "tests"."""
    return directory.name in ("tests", "test") and any(
        _TEST_FILE.fullmatch(name)
        for _directory, _dirnames, filenames in os.walk(directory)
        for name in filenames
    )


def source_files(
    root: Path, skip_dirs: Collection[str] = (), *, tests: bool = False
) -> SourceListing:
    """The source files of the package at *root*, in a stable order.

    Left out: hidden files and directories (an editor's dangling
    ``.#service.py`` lock link, ``.ipynb_checkpoints``), caches, virtualenvs,
    directories named in *skip_dirs*, and, unless *tests* is set, test suites —
    reaching across module boundaries is precisely what test code is allowed to do.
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
                or os.path.isfile(child / "pyvenv.cfg")
            ):
                continue
            if child.is_symlink() or (not tests and holds_tests(child)):
                listing.skipped.append(child)
            else:
                descend.append(name)
        dirnames[:] = descend
        listing.files.extend(
            here / name for name in filenames if name.endswith(".py") and name[0] != "."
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
    # ``__package__``/``__name__``, which list-format baselines never recorded.
    from_own_package: bool = False


class ModuleUse(NamedTuple):
    """``orders.store._rows``: names read off a name bound to a module."""

    module: str  # what the first name is bound to
    names: tuple[str, ...]
    line: int
    runtime: bool  # False in an annotation, or in code that never runs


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

    imports: list[ImportRecord] = field(default_factory=list)
    uses: list[ModuleUse] = field(default_factory=list)
    tables: list[TableRef] = field(default_factory=list)

    # Names loaded in runtime positions, i.e. outside annotations.
    runtime_names: set[str] = field(default_factory=set)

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

    # Module-level names: the module each is bound to, None for anything else.
    # A star import binds ``*``.
    bindings: dict[str, str | None] = field(default_factory=dict)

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
    """The names one function, class or module body binds.

    A name maps to a dotted module only while every binding of it in the scope
    is an import of that same module; anything else that binds it maps it to
    None. A lookup is therefore either certain or None. ``origins`` maps a name
    to the dotted path of whatever was imported, in the same way.
    """

    __slots__ = ("in_class", "names", "origins", "parent", "qualname", "schema")

    def __init__(
        self, parent: _Scope | None = None, qualname: str = "", *, in_class: bool = False
    ) -> None:
        self.parent = parent
        self.qualname = qualname
        self.in_class = in_class
        self.names: dict[str, str | None] = {}
        self.origins: dict[str, str | None] = {}
        self.schema: str | None = None  # a class body's ``__table_args__`` schema

    def bind(self, name: str, module: str | None = None, origin: str | None = None) -> None:
        self.names[name] = module if self.names.get(name, module) == module else None
        origin = origin or module
        self.origins[name] = origin if self.origins.get(name, origin) == origin else None

    def module(self, name: str) -> str | None:
        scope: _Scope | None = self
        while scope is not None:
            if "*" in scope.names:
                return None
            if name in scope.names:
                return scope.names[name]
            scope = scope.parent
        return None

    def origin(self, names: list[str], module: str) -> str | None:
        """The dotted path *names* stand for in the file imported as *module*.

        None for a name local to a function that no import binds.
        """
        scope = self
        while scope.parent is not None and names[0] not in scope.names:
            scope = scope.parent
        origin = scope.origins.get(names[0])
        if origin is None and scope.parent is None:
            origin = f"{module}.{names[0]}"
        return origin and ".".join([origin, *names[1:]])

    def nested(self, name: str) -> str:
        """The ``__qualname__`` of what *name* defines in this scope."""
        return f"{self.qualname}.{name}" if self.qualname else name

    def visible_to_functions(self) -> _Scope:
        """The scope a nested function or class looks names up in: never a class body."""
        return self.parent if self.in_class and self.parent is not None else self


# Nodes that hold no other node: left out, since they are most of a tree.
_LEAVES = frozenset({ast.Constant, ast.Load, ast.Store, ast.Pass, *ast.operator.__subclasses__()})

_SQLALCHEMY_TABLE_SYMBOLS = frozenset({"Table", "ForeignKey", "ForeignKeyConstraint"})
_SQLALCHEMY_TABLE_MODULES = frozenset({"schema", "sql"})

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

# A node to visit: the node, its scope, whether it ever runs, and whether it
# sits in an annotation.
_Visit = tuple[ast.AST, _Scope, bool, bool]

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
    """

    def __init__(self, file: SourceFile, submodules: Callable[[str], Collection[str]]) -> None:
        self.file = file
        self._submodules = submodules
        self._module = _Scope()
        self._chains: list[tuple[_Scope, str, tuple[str, ...], int, bool]] = []
        self._classes: list[_Defined] = []
        self._decorated: list[_Defined] = []
        self._constructions: list[tuple[_Scope, list[str], int, list[str] | None]] = []
        self._first_arguments: dict[int, list[str]] = {}
        self._declared_exports: list[str] | None = None
        self._type_checking = {"TYPE_CHECKING"}
        self._importlib: set[str] = set()
        self._import_module: set[str] = set()
        self._sqlalchemy_modules: set[str] = set()
        self._sqlalchemy_symbols: dict[str, str] = {}
        self._handlers: dict[type[ast.AST], Callable[..., list[_Visit] | None]] = {
            ast.Import: self._import,
            ast.ImportFrom: self._import_from,
            ast.Call: self._call,
            ast.Assign: self._assign,
            ast.AnnAssign: self._annotated_assign,
            ast.If: self._if,
            ast.FunctionDef: self._function,
            ast.AsyncFunctionDef: self._function,
            ast.ClassDef: self._class,
            ast.Name: self._name,
            ast.Attribute: self._attribute,
            ast.Subscript: self._subscript,
            ast.arg: self._lambda_parameter,
            ast.Global: self._rebind_outer,
            ast.Nonlocal: self._rebind_outer,
            ast.ExceptHandler: self._bind_name,
            ast.MatchAs: self._bind_name,
            ast.MatchStar: self._bind_name,
            ast.MatchMapping: self._bind_name,
        }

    def scan(self, tree: ast.Module) -> None:
        pending: list[_Visit] = [(tree, self._module, True, False)]
        while pending:
            node, scope, live, typed = pending.pop()
            handler = self._handlers.get(type(node))
            children = handler(node, scope, live, typed) if handler is not None else None
            if children is None:
                children = [
                    (child, scope, live, typed)
                    for child in ast.iter_child_nodes(node)
                    if type(child) not in _LEAVES
                ]
            children.reverse()
            pending += children

        file = self.file
        file.bindings = self._module.names
        if self._declared_exports is not None:
            file.exports = self._declared_exports
        application = file.package.split(".")[0]
        for scope, name, names, line, runtime in self._chains:
            module = scope.module(name)
            if module is not None and module.split(".")[0] == application:
                file.uses.append(ModuleUse(module, names, line, runtime))
        file.classes = [self._definition(*defined) for defined in self._classes]
        file.decorated = [self._definition(*defined) for defined in self._decorated]
        for scope, called, line, outer in self._constructions:
            target = scope.origin(called, file.module)
            if target is not None:
                function = scope.qualname.removesuffix(".<locals>")
                passed_to = scope.origin(outer, file.module) if outer else None
                file.constructions.append(Construction(target, line, function, passed_to))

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
        self, line: int, target: str, aliases: list[ast.alias], live: bool, **flags: bool
    ) -> None:
        self.file.imports.append(
            ImportRecord(
                self.file.path,
                line,
                target,
                [alias.name for alias in aliases],
                local_names=[alias.asname or alias.name for alias in aliases],
                type_only=not live,
                name_lines=[alias.lineno for alias in aliases],
                location=self.file.location,
                **flags,
            )
        )

    def _import(self, node: ast.Import, scope: _Scope, live: bool, typed: bool) -> list[_Visit]:
        for alias in node.names:
            root = alias.name.split(".", 1)[0]
            local = alias.asname or root
            scope.bind(local, alias.name if alias.asname else root)
            if root == "importlib":
                self._importlib.add(local)
            elif root == "sqlalchemy":
                self._sqlalchemy_modules.add(local)
            self._record(alias.lineno, alias.name, [], live)
        return []

    def _import_from(
        self, node: ast.ImportFrom, scope: _Scope, live: bool, typed: bool
    ) -> list[_Visit]:
        target = self._import_target(node)
        for alias in node.names:
            local = alias.asname or alias.name
            if target in ("typing", "typing_extensions") and alias.name == "TYPE_CHECKING":
                self._type_checking.add(local)
            elif target == "importlib" and alias.name == "import_module":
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
                scope.bind(local, f"{target}.{alias.name}")
                self._record(alias.lineno, f"{target}.{alias.name}", [], live)
                continue
            scope.bind(local, origin=f"{target}.{alias.name}")
            names.append(alias)
            if scope is self._module and f"{target}.".startswith(f"{self.file.package}."):
                self._export(local)
        if names:
            self._record(node.lineno, target, names, live)
        return []

    def _import_target(self, node: ast.ImportFrom) -> str:
        if not node.level:  # absolute import
            return node.module or ""
        base_parts = self.file.package.split(".")
        if node.level > 1:
            base_parts = base_parts[: -(node.level - 1)]
        base = ".".join(base_parts)
        return f"{base}.{node.module}" if node.module else base

    def _call(self, node: ast.Call, scope: _Scope, live: bool, typed: bool) -> None:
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
            return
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
            return
        self._first_arguments[id(_argument(node, 0, "event"))] = function
        # ``Placed(...)``, and ``Placed.of(...)`` where the class builds itself.
        called = function if _names_class(function[-1]) else function[:-1]
        if called and _names_class(called[-1]):
            outer = self._first_arguments.get(id(node))
            self._constructions.append((scope, called, node.lineno, outer))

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
                self.file.tables.append(TableRef(table, scope.schema, node.lineno, "define"))

    # -- branches that never run --------------------------------------------

    def _if(self, node: ast.If, scope: _Scope, live: bool, typed: bool) -> list[_Visit]:
        value = self._static_truth(node.test)
        return [
            (node.test, scope, live, typed),
            *((child, scope, live and value is not False, typed) for child in node.body),
            *((child, scope, live and value is not True, typed) for child in node.orelse),
        ]

    def _static_truth(self, test: ast.expr) -> bool | None:
        """What *test* evaluates to at runtime, where ``TYPE_CHECKING`` is false.

        None when only a run could tell. ``TYPE_CHECKING`` is recognized as the
        bare name, as any ``<module>.TYPE_CHECKING`` attribute, and under an
        alias bound by ``from typing import TYPE_CHECKING as TC``.
        """
        if isinstance(test, ast.Constant):
            return bool(test.value)
        if isinstance(test, ast.Name):
            return False if test.id in self._type_checking else None
        if isinstance(test, ast.Attribute):
            return False if test.attr == "TYPE_CHECKING" else None
        if isinstance(test, ast.UnaryOp) and isinstance(test.op, ast.Not):
            value = self._static_truth(test.operand)
            return None if value is None else not value
        if isinstance(test, ast.BoolOp):
            values = [self._static_truth(value) for value in test.values]
            decisive = isinstance(test.op, ast.Or)
            if decisive in values:
                return decisive
            return None if None in values else not decisive
        return None

    # -- bindings and uses --------------------------------------------------

    def _function(
        self, node: ast.FunctionDef | ast.AsyncFunctionDef, scope: _Scope, live: bool, typed: bool
    ) -> list[_Visit]:
        decorators = [_decorator_name(decorator) for decorator in node.decorator_list]
        self.file.functions.append((node.name, decorators))
        self._define(node.name, scope, exported="listener" not in decorators)
        body = _Scope(scope.visible_to_functions(), f"{scope.nested(node.name)}.<locals>")
        args = node.args
        parameters = [*args.posonlyargs, *args.args, *args.kwonlyargs]
        if live and decorators:
            event = parameters[0].annotation if parameters else None
            self._decorated.append((scope, node, event))
        parameters += [arg for arg in (args.vararg, args.kwarg) if arg is not None]
        for parameter in parameters:
            body.bind(parameter.arg)
        evaluated = [*node.decorator_list, *args.defaults, *args.kw_defaults]
        annotations = [node.returns, *(parameter.annotation for parameter in parameters)]
        return [
            *((child, scope, live, False) for child in evaluated if child is not None),
            *((child, scope, live, True) for child in annotations if child is not None),
            *((child, body, live, True) for child in self._type_parameters(node, body)),
            *((child, body, live, False) for child in node.body),
        ]

    def _class(self, node: ast.ClassDef, scope: _Scope, live: bool, typed: bool) -> list[_Visit]:
        self._define(node.name, scope, exported=True)
        if live:
            self._classes.append((scope, node, None))
        body = _Scope(scope.visible_to_functions(), scope.nested(node.name), in_class=True)
        body.schema = _table_args_schema(node.body)
        return [
            *((child, scope, live, False) for child in node.decorator_list),
            *((child, scope, live, False) for child in (*node.bases, *node.keywords)),
            *((child, body, live, False) for child in self._type_parameters(node, body)),
            *((child, body, live, False) for child in node.body),
        ]

    def _define(self, name: str, scope: _Scope, *, exported: bool) -> None:
        scope.bind(name)
        if exported and scope is self._module:
            self._export(name)

    def _type_parameters(self, node: ast.AST, body: _Scope) -> list[ast.AST]:
        parameters: list[ast.AST] = getattr(node, "type_params", [])  # PEP 695, Python 3.12
        for parameter in parameters:
            body.bind(parameter.name)  # type: ignore[attr-defined]
        return parameters

    def _export(self, name: str) -> None:
        if not name.startswith("_") and name != "*" and name not in self.file.exports:
            self.file.exports.append(name)

    def _assign(self, node: ast.Assign, scope: _Scope, live: bool, typed: bool) -> None:
        self._table_name(node, scope)
        if scope is self._module and "__all__" in _assigned_names(node):
            self._declared_exports = _literal_strings(node.value)

    def _annotated_assign(
        self, node: ast.AnnAssign, scope: _Scope, live: bool, typed: bool
    ) -> list[_Visit]:
        self._table_name(node, scope)
        children: list[_Visit] = [
            (node.target, scope, live, False),
            (node.annotation, scope, live, True),
        ]
        if node.value is not None:
            children.append((node.value, scope, live, False))
        return children

    def _name(self, node: ast.Name, scope: _Scope, live: bool, typed: bool) -> list[_Visit]:
        if not isinstance(node.ctx, ast.Load):
            scope.bind(node.id)
        elif live and not typed:
            self.file.runtime_names.add(node.id)
        return []

    def _attribute(
        self, node: ast.Attribute, scope: _Scope, live: bool, typed: bool
    ) -> list[_Visit]:
        """Take ``a.b.c`` as one use, then continue below the whole chain."""
        names = []
        base: ast.expr = node
        while isinstance(base, ast.Attribute):
            names.append(base.attr)
            base = base.value
        if isinstance(base, ast.Name):
            self._chains.append(
                (scope, base.id, tuple(reversed(names)), node.lineno, live and not typed)
            )
        return [(base, scope, live, typed)]

    def _subscript(
        self, node: ast.Subscript, scope: _Scope, live: bool, typed: bool
    ) -> list[_Visit] | None:
        """``Annotated[T, metadata]``: the metadata is evaluated, whatever T is."""
        name = _dotted_name(node.value)
        if not typed or name is None or name[-1] != "Annotated":
            return None
        if not isinstance(node.slice, ast.Tuple):
            return None
        annotated, *metadata = node.slice.elts
        return [(annotated, scope, live, True), *((item, scope, live, False) for item in metadata)]

    def _lambda_parameter(self, node: ast.arg, scope: _Scope, live: bool, typed: bool) -> None:
        # Lambdas and comprehensions get no scope of their own, so what they
        # bind makes the name uncertain in the scope around them.
        scope.bind(node.arg)

    def _rebind_outer(
        self, node: ast.Global | ast.Nonlocal, scope: _Scope, live: bool, typed: bool
    ) -> None:
        outer: _Scope | None = scope
        while outer is not None:
            for name in node.names:
                outer.names[name] = None
            outer = outer.parent

    def _bind_name(
        self,
        node: ast.ExceptHandler | ast.MatchAs | ast.MatchStar | ast.MatchMapping,
        scope: _Scope,
        live: bool,
        typed: bool,
    ) -> None:
        name = node.rest if isinstance(node, ast.MatchMapping) else node.name
        if name is not None:
            scope.bind(name)


def _names_class(name: str) -> bool:
    """Whether *name* reads as a class: its first letter is not lowercase."""
    return not name.lstrip("_")[:1].islower()


def _unquoted(annotation: ast.expr | None) -> ast.expr | None:
    """The expression a quoted annotation holds, else *annotation* itself."""
    if isinstance(annotation, ast.Constant) and isinstance(annotation.value, str):
        try:
            return ast.parse(annotation.value, mode="eval").body
        except SyntaxError:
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

    def __init__(
        self,
        find_dir: Callable[[str], Path | None] | None = None,
        skip_dirs: Collection[str] = (),
    ) -> None:
        self._find_dir = find_dir or _find_package_dir
        self._module_dir = find_dir or _package_dir
        self._skip_dirs = skip_dirs
        self.reported: set[str] = set()  # misspelled rule names already logged

        # Why the import of a file with event classes failed, or None, by module.
        # None where a check may only read files, as while the application starts.
        self.import_errors: dict[str, str | None] | None = None

        self._directories: dict[str, Path | None] = {}
        self._modules: dict[str, ModuleScan] = {}
        self._files: dict[Path, SourceFile] = {}
        self._submodules: dict[str, frozenset[str]] = {}

    def module(self, package: str) -> ModuleScan:
        """The scan of the module at the dotted path *package*."""
        if package not in self._modules:
            root = self._module_dir(package)
            self._modules[package] = (
                ModuleScan([], [], []) if root is None else self._scan_module(package, root)
            )
        return self._modules[package]

    def _scan_module(self, package: str, root: Path) -> ModuleScan:
        source_root = root.parents[package.count(".")]

        def portable(path: Path) -> str:
            return path.relative_to(source_root).as_posix()

        if holds_tests(root):
            return ModuleScan([], [], [portable(root)])
        listing = source_files(root, self._skip_dirs)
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
        if path not in self._files:
            self._files[path] = self._scan_file(SourceFile(path, package, location))
        return self._files[path]

    def _scan_file(self, file: SourceFile) -> SourceFile:
        source = b""
        try:
            source = file.path.read_bytes()
            tree = _parse(source, file.path)
            _Scanner(file, self.submodules).scan(tree)
        except (OSError, SyntaxError, RecursionError) as exc:
            line = exc.lineno if isinstance(exc, SyntaxError) else None
            file = SourceFile(
                file.path, file.package, file.location, error=_reason(exc), error_line=line
            )
            tree = None
        file.ignores = _ignores(source, tree)
        return file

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

    def follow(self, use: ModuleUse) -> tuple[str, str] | None:
        """The module *use* reaches and the name it reads there.

        None when the use names no more than a module, and when a package on
        the way binds the segment to something else: after ``from .router
        import router`` in ``orders/__init__.py``, ``orders.router`` is an
        object of any kind, and its ``_attributes`` are not the module's.
        """
        first, *imported = use.module.split(".")
        current = first
        for index, name in enumerate((*imported, *use.names)):
            if name not in self.submodules(current) or is_private(name):
                return None if index < len(imported) else (current, name)
            bindings = self.initializer(current).bindings
            if "*" in bindings or bindings.get(name, f"{current}.{name}") != f"{current}.{name}":
                return None
            current = f"{current}.{name}"
        return None

    def initializer(self, package: str) -> SourceFile:
        """The scan of *package*'s ``__init__.py``; empty when it has none."""
        directory = self._directory(package)
        path = (directory or Path()) / "__init__.py"
        if directory is None or not path.is_file():
            return SourceFile(path, package, path.name)
        source_root = directory.parents[package.count(".")]
        return self.file(path, package, path.relative_to(source_root).as_posix())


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
