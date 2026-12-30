"""Which annotated classes FastAPI and pydantic call, for rule ``use-contracts``.

``Annotated[Service, Depends()]`` and ``service: Service = Depends()`` make
FastAPI call ``Service``: a use of the class at runtime, not of a type. Telling
those from an annotation that only names a type means resolving names as Python
and FastAPI do, through the app's own re-exports, star imports, marker variables
and model classes. Few files need it, so the scan in ``_source.py`` only notes
the names this could concern, and ``called_names`` reads a file's tree again
when the rule asks about one of them.
"""

from __future__ import annotations

import ast
import functools
import importlib.util
import itertools
import logging
import sys
from collections import Counter
from collections.abc import Callable, Collection, Iterator, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal, TypeVar

from ._source import (
    _ANNOTATED,
    SourceFile,
    SourceReader,
    _assigned_names,
    _captured_names,
    _chain,
    _comprehension_parts,
    _dotted_name,
    _import_from_target,
    _names_in,
    _parse_source,
    _Scope,
    _static_truth,
    _stored_names,
    _string_arg,
    _type_checking_names,
    _unquoted,
)

logger = logging.getLogger("modulith.verifier")


@dataclass
class _CalledNames:
    runtime: set[tuple[int, str]] = field(default_factory=set)
    # Earlier versions assumed **options never supplied a dependency. Findings
    # that rely on inspecting the unpacking must not start blocking startup.
    unpacked: set[tuple[int, str]] = field(default_factory=set)


def called_names(file: SourceFile, reader: SourceReader) -> _CalledNames | None:
    """The names *file* uses at runtime, counting what FastAPI calls for its
    annotations; None when its code nests too deeply to tell."""
    run = reader.followed = reader.followed or _Run(reader)
    if file.path not in run.called:
        collector = _NameUsageCollector(file.package, run)
        try:
            collector.visit(run.tree(file.path))
        except (OSError, SyntaxError, RecursionError):
            run.called[file.path] = None
        else:
            run.called[file.path] = collector.called
    return run.called[file.path]


_FASTAPI_MODULES = ("fastapi", "fastapi.params", "fastapi.param_functions")
_PYDANTIC_MODULES = ("pydantic", "pydantic.v1")
_CLASS_SHORTCUTS = tuple(
    f"{module}.{name}" for module in _FASTAPI_MODULES for name in ("Depends", "Security")
)
# FastAPI's markers of a parameter: the last one in ``Annotated`` decides.
_PARAMETER_MARKERS = (
    *_CLASS_SHORTCUTS,
    *(
        f"{module}.{name}"
        for module in _FASTAPI_MODULES
        for name in ("Query", "Path", "Header", "Cookie", "Body", "Form", "File")
    ),
    "fastapi.params.Param",
)
_PYDANTIC_FIELDS = tuple(
    f"{module}.{name}" for module in _PYDANTIC_MODULES for name in ("Field", "fields.Field")
)
# pydantic 2's field helpers: FastAPI refuses one as the default of a parameter whose last marker
# in ``Annotated`` is no ``Depends`` (pydantic.v1's ``FieldInfo`` is another class, which it ignores).
_FIELD_INFOS = ("pydantic.Field", "pydantic.fields.Field")
_DATACLASS_FIELDS = ("dataclasses.field",)
_PYDANTIC_DATACLASSES = tuple(f"{module}.dataclasses.dataclass" for module in _PYDANTIC_MODULES)
_DATACLASS_DECORATORS = ("dataclasses.dataclass",)
_MODEL_BASES = tuple(
    f"{module}.{name}" for module in _PYDANTIC_MODULES for name in ("BaseModel", "main.BaseModel")
)
_NAMED_TUPLE_BASES = ("typing.NamedTuple", "typing_extensions.NamedTuple")
_IMPORT_ORIGINS = (
    *_ANNOTATED,
    *_PARAMETER_MARKERS,
    *_PYDANTIC_FIELDS,
    *_DATACLASS_FIELDS,
    *_PYDANTIC_DATACLASSES,
    *_DATACLASS_DECORATORS,
    *_MODEL_BASES,
    *_NAMED_TUPLE_BASES,
)
# What a star import of these modules binds besides their names in
# ``_IMPORT_ORIGINS`` (FastAPI's modules define no ``__all__``).
_STAR_EXTRAS = {
    "fastapi": {"params": "fastapi.params", "param_functions": "fastapi.param_functions"},
    "fastapi.param_functions": {"params": "fastapi.params"},
    # ``field`` from FastAPI 0.163 on; an older one's star leaves it unbound, a NameError when used.
    "fastapi.params": {"dataclass": "dataclasses.dataclass", "field": "dataclasses.field"},
    "dataclasses": {"Field": "dataclasses.Field"},
    "pydantic": {"dataclasses": "pydantic.dataclasses"},
    "pydantic.v1": {"dataclasses": "pydantic.v1.dataclasses"},
}
# The field helpers whose default a field of each kind of class (see
# ``_Names._kind_of``) has in its ``__init__``.
_FIELD_HELPERS: dict[str, tuple[str, ...]] = {
    "model": _PYDANTIC_FIELDS,
    "pydantic": (*_DATACLASS_FIELDS, *_PYDANTIC_FIELDS),
    "dataclass": _DATACLASS_FIELDS,
    "tuple": (),
}
# How many of the app's files (and their classes) a lookup follows into, one inside another,
# besides the file being checked.
_FOLLOW_LIMIT = 100
_K = TypeVar("_K")
_T = TypeVar("_T")


@dataclass(eq=False)
class _Run:
    """What one verify run reads of the app's files for rule 4: each file a
    name is followed into, by module (see ``_Names``), shared by every module
    the run checks; the answer for each file checked (``called``); how many
    files the read under way is inside, whether one went past
    ``_FOLLOW_LIMIT``, and how many the file of the last ``(names, binder,
    name)`` answer was reached inside (``reached``, see ``at``); the imports
    a model base is followed through (see ``_Names._holds_model``), each
    with the read it started in; and, for the answers the files keep (see
    ``recall``), the reads under way, numbered as they start (``frame`` is the
    innermost), the first of them the read at hand met an answer of (``low``),
    whether it met the cut (``met_cut``) and the deepest it went (``high``)."""

    reader: SourceReader
    files: dict[str, _Names | None] = field(default_factory=dict)
    called: dict[Path, _CalledNames | None] = field(default_factory=dict)
    trees: dict[Path, ast.Module] = field(default_factory=dict)
    depth: int = 0
    cut: bool = False
    reached: int = 0
    following: dict[tuple[_Names, _Scope, str, int], int] = field(default_factory=dict)
    frames: int = 0
    frame: int = 0
    low: int = sys.maxsize
    met_cut: bool = False
    high: int = 0

    def tree(self, path: Path) -> ast.Module:
        """The file at *path*, parsed once whether it is checked, followed into or both."""
        if path not in self.trees:
            self.trees[path] = _parse_source(path)
        return self.trees[path]

    def recall(self, memo: Mapping[_K, tuple[_T, int, int]], key: _K) -> tuple[bool, _T | None]:
        """Whether *memo* holds an answer to *key* the read at hand takes, and
        that answer: ``(answer, frame, 0)`` is one the read numbered *frame*,
        still under way, gave (None while it reads it, which ends a cycle);
        ``(answer, 0, height)`` one kept for the run, which it read *height*
        files deep, taken unless reading it again from here would be cut;
        ``(answer, 0, -1 - depth)`` one the cut changed, taken by a read that
        starts *depth* files deep, which reading it again would give."""
        if (entry := memo.get(key)) is None:
            return False, None
        answer, frame, height = entry
        if frame:
            if frame != self.frame:
                self.low = min(self.low, frame)
            return True, answer
        if height < 0:
            if self.depth != -1 - height:
                return False, None
            self.met_cut = True
            return True, answer
        if self.depth + height > _FOLLOW_LIMIT:
            return False, None
        self.high = max(self.high, self.depth + height)
        return True, answer

    def enter(
        self, name: str, where: str, *, counts: bool = True
    ) -> tuple[int, int, int, int, bool] | None:
        """Start a read of *name* in *where*, one more file deep when it
        *counts*, and return what ``leave`` restores; past ``_FOLLOW_LIMIT``,
        warn once and return None."""
        outer = self.frame, self.low, self.high, self.depth, self.met_cut
        if counts and not self.deeper(name, where):
            self.met_cut = True
            return None
        self.frames += 1
        self.frame, self.low, self.high, self.met_cut = self.frames, sys.maxsize, self.depth, False
        return outer

    def leave(self, outer: tuple[int, int, int, int, bool]) -> int | None:
        """End the read under way: how many files deep it went, to keep its
        answers with, ``-1 - depth`` when the cut changed them (the read
        started *depth* files deep; see ``recall``), or None when they depend
        on a read still under way (one of a cycle, read again each time)."""
        frame, low, high, depth, met_cut = outer
        if self.low <= self.frame:
            keep = None
        elif self.met_cut:
            keep = -1 - depth
        else:
            keep = self.high - depth
        self.frame, self.low, self.high = frame, min(low, self.low), max(high, self.high)
        self.met_cut = met_cut or self.met_cut
        self.depth = depth
        return keep

    def at(self, depth: int) -> int:
        """Go on at least *depth* files deep, as a read in a file the lookup
        reached that deep is, so one limit counts a whole chain of imports,
        model bases and marker variables; return the depth to restore."""
        outer = self.depth
        self.depth = max(outer, depth)
        return outer

    def deeper(self, name: str, where: str) -> bool:
        """Count one more file the read under way is inside, to read *name*
        in *where*; past ``_FOLLOW_LIMIT``, warn once and return False."""
        if self.depth < _FOLLOW_LIMIT:
            self.depth += 1
            return True
        if not self.cut:
            self.cut = True
            logger.warning(
                "not following %s in %s: imports and class bases %d files deep, past the "
                "limit; rule use-contracts reads it as unknown",
                name,
                where or "the app",
                _FOLLOW_LIMIT,
            )
        return False


# An event of a module's code (see ``_Names._events``).
_Event = tuple[int, str, str, str, bool | None]


def _prefixes(module: str) -> list[str]:
    """*module* and each package holding it, outermost first: what importing it loads."""
    parts = module.split(".")
    return [".".join(parts[:end]) for end in range(1, len(parts) + 1)]


class _Names(ast.NodeVisitor):
    """How the names of the file *tree* resolve, for ``_NameUsageCollector``:
    each function, lambda, comprehension and class body is a ``_Scope`` of the
    names it binds (an import's in ``imported``), as Python scopes them but
    regardless of statement order, and each class has its kind (see
    ``_kind_of``). *package* holds the file, the base of its relative imports.
    A name the app's own code exports (from the file's top-level package) is
    followed into the file that binds it; *run* holds each such file's
    ``_Names`` by module, read once in a verify run, and where a name leads
    in a followed file's module scope is kept for the run too. *module* is
    the module a followed file is, None for the one being checked."""

    def __init__(
        self, tree: ast.Module, package: str, run: _Run, module: str | None = None
    ) -> None:
        self.package = package
        self.run = run
        self.module_name = module
        # where each dotted name leads in the module's scope (see ``_module_lookup``)
        # with how many files deeper the file of a ``(names, binder, name)`` answer is
        self._looked_up: dict[
            tuple[bool, tuple[str, ...]],
            tuple[tuple[str | tuple[_Names, _Scope, str] | None, int], int, int],
        ] = {}
        self.module = self._scope = _Scope()
        self.scopes: dict[ast.AST, _Scope] = {tree: self.module}
        # (scope, name) of each name a scope binds other than by its own ``class`` or import statements
        self.not_classes: set[tuple[_Scope, str]] = set()
        # how often the module's own code (not a function's ``global``) binds each name
        self.module_bindings: Counter[str] = Counter()
        self.module_calls: dict[str, list[ast.Call]] = {}  # each ``name = <call>`` of the module's
        # Single assignments of dotted names, including marker functions and instances.
        self._aliases: dict[tuple[_Scope, str], list[str]] = {}
        self._local_calls: dict[tuple[_Scope, str], ast.Call] = {}
        # (scope, name) -> each class (the ``class`` statement) or import (its target) the
        # scope's own code binds the name to, numbered in source order
        self._bound: dict[tuple[_Scope, str], list[tuple[int, ast.ClassDef | str]]] = {}
        self._order = itertools.count()
        # Each class in source order, with its number and the scope its ``class`` statement runs in.
        self._classes: dict[ast.ClassDef, tuple[int, _Scope]] = {}
        # each class's kind, read when first asked for (see ``kind``)
        self._kinds: dict[ast.ClassDef, tuple[str | None, int, int]] = {}
        # the app's own modules the file star-imports, numbered in source order as ``_bound``'s
        self._stars: list[tuple[int, str]] = []
        # What the module's code does to the modules loaded and the names it holds, in source
        # order, numbered the same way (see ``_scan``): ``(n, "load", module, "", None)`` for an
        # import, ``(n, "from", M, name, binds)`` for ``from M import name`` of the app's own
        # ``M``, which loads its submodule ``M.name`` unless ``M`` holds another ``name`` then
        # and, when *binds*, binds ``name`` here to what ``M`` (this module) holds, and
        # ``(n, "set", "", name, value)`` for any other binding of a name of the module: True
        # for its submodule of that name, False for anything else, None for a top-level ``del``.
        # Not a function's code, unless the module's code calls it by name (see ``_defs``), nor
        # that of an ``if TYPE_CHECKING:`` block, which never runs.
        self._events: list[_Event] = []
        # each module and package those imports load, with the number of the first
        self._loaded: dict[str, int] = {}
        # the "set" and binding "from" events of each name, the latter as "copy"
        self._history: dict[str, list[tuple[int, bool | Literal["copy"] | None]]] = {}
        # the body of each undecorated module-level ``def`` by its name, and its own code's events
        self._defs: dict[str, _Scope] = {}
        self._function_events: dict[_Scope, list[_Event]] = {}
        self._type_checking = False  # visiting an ``if TYPE_CHECKING:`` block
        self._tc_aliases: set[str] = {"TYPE_CHECKING"}
        # each module name a ``del`` the module's code may or may not run removes (see ``_lookup``)
        self._maybe_deleted: set[str] = set()
        self._scanned: tuple[dict[str, int], dict[str, bool | None]] | None = None
        # (scope, name) of each module name a function's code (in *scope*) rebinds by ``global``,
        # each function's body with the function's name and whether it is a method, every
        # name and attribute name the file reads, and each attribute name it reads on something
        # other than a name, which may be the module itself (``sys.modules[__name__].name``)
        self._globals: set[tuple[_Scope, str]] = set()
        self._function_names: dict[_Scope, tuple[str, bool]] = {}
        self._loads: set[str] = set()
        self._attribute_loads: set[str] = set()
        self._opaque_attribute_loads: set[str] = set()
        # the dotted target of each ``from M import name``, with the index of ``name`` in it
        self._from_imports: dict[str, int] = {}
        self._tree = tree
        self.generic_visit(tree)

    def origin(self, node: ast.expr, scope: _Scope) -> str | None:
        """The name of ``_IMPORT_ORIGINS`` the dotted name *node* spells in
        *scope*, through the imports it goes through (see ``_lookup``), or None."""
        parts = _dotted_name(node)
        found = self._lookup(parts, scope) if parts else None
        return found if isinstance(found, str) else None

    def calls(
        self, node: ast.expr | None, scope: _Scope
    ) -> tuple[list[tuple[ast.Call, _Names, _Scope]], bool, int]:
        """The calls *node* may hold in *scope*, each with the names and scope
        its own names resolve in, whether it surely holds the one, and how
        many files deep their file is (see ``_Run.at``): a call is itself; a
        name assigned a call can also hold that marker. Follow a single
        local assignment, or all the module's assignments of calls, the
        latter sure only when the module binds the name exactly once."""
        if isinstance(node, ast.Call):
            return [(node, self, scope)], True, self.run.depth
        parts = None if node is None else _dotted_name(node)
        found = self._lookup(parts, scope) if parts else None
        if not isinstance(found, tuple):
            return [], False, 0
        names, binder, name = found
        if binder is not names.module:
            call = names._local_calls.get((binder, name))
            return ([(call, names, binder)], True, self.run.reached) if call else ([], False, 0)
        calls = names.module_calls.get(name, [])
        sure = bool(calls) and names.module_bindings[name] == 1
        return [(call, names, names.module) for call in calls], sure, self.run.reached

    def may_be(self, node: ast.expr | None, scope: _Scope, origins: Collection[str]) -> bool:
        """Whether *node* may hold, in *scope*, a call of one of *origins* (see ``calls``)."""
        found, _, reached = self.calls(node, scope)
        if not found:
            return False
        outer = self.run.at(reached)
        try:
            return any(names.origin(call.func, where) in origins for call, names, where in found)
        finally:
            self.run.depth = outer

    @functools.cached_property
    def _literal_options(self) -> dict[str, ast.Dict]:
        """Single module assignments whose dictionaries are only read by **.

        A subscript assignment, method call or another alias could change the
        keys between the assignment and the marker.
        """
        unpacked = {
            node.value
            for node in ast.walk(self._tree)
            if isinstance(node, ast.keyword) and node.arg is None
        }
        other_reads = {
            node.id
            for node in ast.walk(self._tree)
            if isinstance(node, ast.Name)
            and isinstance(node.ctx, ast.Load)
            and node not in unpacked
        }
        return {
            name: stmt.value
            for stmt in self._tree.body
            if isinstance(stmt, ast.Assign | ast.AnnAssign)
            and isinstance(stmt.value, ast.Dict)
            and (isinstance(stmt, ast.AnnAssign) or len(stmt.targets) == 1)
            for name in _assigned_names(stmt)
            if self.module_bindings[name] == 1 and name not in other_reads
        }

    def _options(self, expr: ast.expr, scope: _Scope) -> ast.Dict | None:
        if isinstance(expr, ast.Dict):
            return expr
        if isinstance(expr, ast.Name) and self._lookup([expr.id], scope) == (
            self,
            self.module,
            expr.id,
        ):
            return self._literal_options.get(expr.id)
        return None

    def is_class_shortcut(self, node: ast.expr | None, scope: _Scope) -> bool | None:
        """Whether *node* surely holds, in *scope*, FastAPI's ``Depends()`` or
        ``Security()`` with no dependency (or ``None``), which makes FastAPI
        call the parameter's annotated class. None when only **options may
        supply a dependency, a case older versions took for a shortcut."""
        found, sure, _ = self.calls(node, scope)
        if not sure or not self.may_be(node, scope, _CLASS_SHORTCUTS):
            return False
        call, names, where = found[0]
        given = [*call.args[:1], *(k.value for k in call.keywords if k.arg == "dependency")]
        if given:
            return all(isinstance(value, ast.Constant) and value.value is None for value in given)
        for keyword in call.keywords:
            if keyword.arg is not None:
                continue
            options = names._options(keyword.value, where)
            if options is None:
                return None
            for key, value in zip(options.keys, options.values, strict=True):
                if not isinstance(key, ast.Constant):
                    return None
                if key.value == "dependency" and not (
                    isinstance(value, ast.Constant) and value.value is None
                ):
                    return None
        return True

    def _lookup(
        self, parts: list[str], scope: _Scope, kept: bool = False
    ) -> str | tuple[_Names, _Scope, str] | None:
        """Where the dotted name *parts* leads in *scope*: the name of
        ``_IMPORT_ORIGINS`` its imports end at, or ``(names, binder, name)``
        for a name *binder*, a scope of the file *names*, binds other than by
        an import (or by imports and ``class`` statements alone, see
        ``_holds_model``); None for anything else, such as a name its scope
        binds both ways or a module name a ``del`` may or may not remove,
        unless *kept* asks where it leads when the ``del`` does not run. An
        import of the app's own code, a star import too, is followed into the
        file it names (see ``_module_lookup``)."""
        # Expand an assigned prefix where it was bound, including when an
        # import or re-export just brought the lookup into this file.
        seen: set[tuple[_Scope, str]] = set()
        while True:
            binder = scope.binder(parts[0])
            if self._globals and self._rebinds(scope, parts[0]):
                return None
            if not kept and parts[0] in self._maybe_deleted and binder in (None, self.module):
                return None
            if binder is None or (target_parts := self._aliases.get((binder, parts[0]))) is None:
                break
            key = binder, parts[0]
            if key in seen:
                return None
            seen.add(key)
            scope, parts, kept = binder, [*target_parts, *parts[1:]], False
        if binder is None:
            star = self._from_stars(parts)
            return star[1] if star[0] else None  # else bound by no star, or maybe by none
        if parts[0] in binder.others:
            alone = len(parts) == 1 and (
                parts[0] not in binder.imported or (binder, parts[0]) not in self.not_classes
            )
            if not alone:
                return None
            self.run.reached = self.run.depth
            return self, binder, parts[0]
        target = binder.imported[parts[0]][-1]
        bound = self._bound.get((binder, parts[0]))
        later: bool | None = False
        found: str | tuple[_Names, _Scope, str] | None = None
        if binder is self.module and bound:
            # A star import after the name's last import rebinds it, as Python's does.
            later, found = self._from_stars(parts, bound[-1][0])
            if later:
                return found
        before = bound[-1][0] if bound and self._runs_with(binder, self.module) else None
        imported = self._import(
            ".".join([target, *parts[1:]]), self._from_imports.get(target), before
        )
        return imported if later is False or imported == found else None

    def _rebinds(self, scope: _Scope, name: str) -> bool:
        """Whether a function's ``global`` statement may rebind the module's
        *name* before code in *scope* reads it: code in that function, or in
        one inside it, once it ran, and any code once the function was called,
        which only a function the file's code names can be: by its name, a
        method by an attribute of that name, any other function by one read on
        something other than a name."""
        for where, rebound in self._globals:
            if rebound != name:
                continue
            outer: _Scope | None = scope
            while outer is not None and outer is not where:
                outer = outer.parent
            if outer is where or self._named(where):
                return True
        return False

    def _named(self, scope: _Scope | None) -> bool:
        """Whether the file names the function whose body is *scope*, or one
        around it, so its code may call it (see ``_rebinds``)."""
        while scope is not None:
            function, method = self._function_names.get(scope, ("", False))
            attributes = self._attribute_loads if method else self._opaque_attribute_loads
            if function in self._loads or function in attributes:
                return True
            scope = scope.parent
        return False

    def _import(
        self, spelled: str, attribute: int | None = None, before: int | None = None
    ) -> str | tuple[_Names, _Scope, str] | None:
        """Where the dotted name *spelled*, which an import names, leads (see
        ``_lookup``). For ``from M import name``, *attribute* is the index of
        ``name``: Python reads the package's attribute ``name`` before its
        submodule, and that is the submodule once the package's own code
        bound it there last (see ``holds``), or, if that code never loaded
        the submodule, once this file's did, before the binding numbered
        *before* (anywhere for None)."""
        if spelled in _IMPORT_ORIGINS:
            return spelled
        if not self._own(spelled):
            return None
        names = spelled.split(".")
        package = None if attribute is None else self._file(".".join(names[:attribute]))
        if package is not None and attribute is not None:
            submodule = ".".join(names[: attribute + 1])
            if package.holds(names[attribute]) is False and (
                package.loads(submodule) or not self.loads(submodule, before)
            ):
                return package._module_lookup(tuple(names[attribute:]))
        for end in range(len(names) - 1, 0, -1):
            if (found := self._file(".".join(names[:end]))) is not None:
                return found._module_lookup(tuple(names[end:]))
        return None

    def loads(self, module: str, before: int | None = None) -> bool:
        """Whether the module's code loads *module*, itself or by the code of
        a module of the app it loads (see ``_scan``), before the event
        numbered *before* (anywhere for None)."""
        number = self._loaded.get(module)
        if number is None and self._may_load and self.run.reader.source_path(module) is not None:
            number = self._scan()[0].get(module)
        return number is not None and (before is None or number < before)

    def holds(self, name: str) -> bool | None:
        """What the module holds as *name* once its code ran: True for its
        submodule of that name, False for anything else, None for nothing.
        A package's first load of a submodule binds it there (see ``_scan``),
        and a later statement of the package may rebind it; read from the
        module's own statements alone where no load can change that: one
        before them all, or none after a binding to anything else."""
        submodule = f"{self.module_name}.{name}"
        exists = (
            self.module_name == self.package and self.run.reader.source_path(submodule) is not None
        )
        history = self._history.get(name, [])
        value: bool | None = True if exists and self._loaded.get(submodule) is not None else None
        changes = False  # whether a load between the statements could change the answer
        for _, bound in history:
            if bound != "copy":
                value = bound
            elif value is None and exists:
                value = True  # ``from . import name`` of a package holding none loads it
            changes = changes or value is not True
        if exists and self._may_load and (changes or value is not True):
            loaded = self._loaded.get(submodule)
            if not history or loaded is None or loaded > history[0][0]:
                return self._scan()[1].get(name)
        return value

    @functools.cached_property
    def _may_load(self) -> bool:
        """Whether the module's code may load a module of the app that its
        own statements do not name (see ``_scan``)."""
        own = set(_prefixes(self.module_name or self.package))
        return any(
            kind == "from" or (kind == "load" and self._own(module) and module not in own)
            for _, kind, module, _, _ in self._events
        )

    def _from_stars(
        self, parts: list[str], after: int = -1
    ) -> tuple[bool | None, str | tuple[_Names, _Scope, str] | None]:
        """Whether one of the app's own modules the file star-imports after
        the binding numbered *after* binds *parts*, the last one first (see
        ``exports``), and where it leads there (see ``_lookup``): a name its
        ``__all__`` lists, or a package's submodule this file loaded before
        the star, as ``from <module> import name`` reads it. It binds what the
        module holds when the star runs, so not a name the module's top-level
        code binds and then ``del``s; one a ``del`` may or may not remove it
        binds or not, which counts where the name then leads the same way
        either way (None, the star's answer, when only the binding before the
        stars can tell). A module whose name leads only back into a lookup
        under way (a cycle of imports) binds it to what the importing module
        held when the star ran, so it rebinds nothing. The star of a module
        with an ``__all__`` verify cannot read counts only where no binding
        before it does, since which names it lists is known only at runtime:
        verify keeps the earlier binding."""
        name, run = parts[0], self.run
        unsure: tuple[bool, str | tuple[_Names, _Scope, str] | None] = False, None
        maybe: list[str | tuple[_Names, _Scope, str] | None] = []  # bound by a star or none
        unsure_at = maybe_at = 0  # how deep each one's file is (see ``_Run.reached``)
        for number, module in reversed(self._stars):
            if number < after:
                break
            if (found := self._file(module)) is None or (exports := found.exports(name)) is False:
                continue
            holds = found.holds(name)
            listed = exports or (
                holds is None and found.package == module and self.loads(f"{module}.{name}", number)
            )
            kept = not listed and name in found._maybe_deleted
            low, met_cut, run.low, run.met_cut = run.low, run.met_cut, sys.maxsize, False
            if listed:
                result = self._import(".".join([module, *parts]), module.count(".") + 1, number)
            else:
                result = found._module_lookup(tuple(parts), kept)
            cycle = 0 < run.low <= run.frame and not run.met_cut
            run.low, run.met_cut = min(low, run.low), met_cut or run.met_cut
            held = listed or holds is not None
            if (result is None and cycle) or (
                not held and (result is None or name in found.module.others)
            ):
                continue
            if exports is None and found._all[0]:
                unsure, unsure_at = (True, result), run.reached
                continue
            if maybe and result != maybe[0]:
                return True, None
            if not kept:
                return True, result
            maybe, maybe_at = [result], run.reached
        if maybe:
            run.reached = maybe_at
            return None, maybe[0]
        if after >= 0:
            return False, None
        run.reached = unsure_at
        return unsure

    def exports(self, name: str) -> bool | None:
        """Whether ``from <this module> import *`` binds *name*: True when
        the module's literal ``__all__`` lists it, False when that omits it or,
        without one (see ``_literal_all``), for a ``_`` name; None for any
        other, which it binds when the module holds it, or with an ``__all__``
        built another way, may."""
        defined, listed = self._all
        if listed is not None:
            return name in listed
        return None if defined or not name.startswith("_") else False

    @functools.cached_property
    def _all(self) -> tuple[bool, set[str] | None]:
        return _literal_all(self._tree, lambda node: self._named(self.scopes.get(node)))

    def _module_lookup(
        self, parts: tuple[str, ...], kept: bool = False
    ) -> str | tuple[_Names, _Scope, str] | None:
        """``_lookup`` of *parts* in the module's scope (*kept* as there),
        kept for the verify run unless it depends on a lookup still under way,
        and if the cut changed it, for lookups that start as deep (see
        ``_Run.recall``): None while it is being read,
        which ends a cycle of imports, and past ``_FOLLOW_LIMIT`` files, which
        leaves the name unknown."""
        run, key = self.run, (kept, parts)
        known, entry = run.recall(self._looked_up, key)
        if known:
            found, reach = entry or (None, 0)
            run.reached = run.depth + 1 + reach  # as deep as reading it again would go
            return found
        if (outer := run.enter(".".join(parts), self.package)) is None:
            return None
        self._looked_up[key] = (None, 0), run.frame, 0
        inside = run.depth
        try:
            found = (
                self._import(".".join([self.package, *parts]))
                if self.holds(parts[0])
                else self._lookup(list(parts), self.module, kept)
            )
            reach = run.reached - inside if isinstance(found, tuple) else 0
        finally:
            del self._looked_up[key]
            height = run.leave(outer)
        if height is not None:
            self._looked_up[key] = (found, reach), 0, height
        return found

    def _own(self, name: str) -> bool:
        """Whether the dotted *name* is in the app's own code: its file's top-level package."""
        root = self.package.partition(".")[0]
        return bool(root) and name.partition(".")[0] == root

    def _file(self, module: str) -> _Names | None:
        """The names of the source file of the app's *module*, or None (see ``_Run``)."""
        files = self.run.files
        if module not in files:
            files[module] = None
            if (path := self.run.reader.source_path(module)) is not None:
                package = module if path.name == "__init__.py" else module.rpartition(".")[0]
                try:
                    files[module] = _Names(self.run.tree(path), package, self.run, module)
                except (OSError, SyntaxError, RecursionError):
                    pass  # an unreadable file: nothing is followed into it
        return files[module]

    def _scan(self) -> tuple[dict[str, int], dict[str, bool | None]]:
        """What the module's code loads and holds, run once, as Python runs
        it (see ``_events``): the number of the event that first loads each
        module, itself or by the code of a module of the app it loads, which
        runs then, before the module's code goes on, unless it was loaded
        before; and what the module holds as each name once its code ran. A
        ``from M import name`` loads ``M.name`` unless ``M`` holds another
        ``name`` then: this module as its code left it so far, another as its
        own statements leave it, the code of the modules it loads aside."""
        if self._scanned is not None:
            return self._scanned
        first: dict[str, int] = {}
        state: dict[str, bool | None] = {}
        loaded = set(_prefixes(self.module_name or self.package))  # ran before, or running
        work: list[str | tuple[_Names, Iterator[_Event]]] = [(self, iter(self._events))]
        number = 0
        while work:
            item = work.pop()
            if isinstance(item, str):  # a module to load once the code above it in *work* ran
                if item not in loaded:
                    loaded.add(item)
                    first[item] = number
                    parent, _, child = item.rpartition(".")
                    if parent == self.module_name:
                        state[child] = True
                    if self._own(item) and (names := self._file(item)) is not None:
                        work.append((names, iter(names._events)))
                continue
            names, events = item
            if (event := next(events, None)) is None:
                continue
            work.append(item)
            at, kind, module, name, flag = event
            if names is self:
                number = at
            if kind == "load":
                work.extend(reversed(_prefixes(module)))
            elif kind == "from" and (submodule := f"{module}.{name}") not in loaded:
                held: bool | None = None
                if module == self.module_name:
                    held = state.get(name)
                elif (other := self._file(module)) is not None:
                    before = at if other is names else sys.maxsize
                    bound = [
                        b for n, b in other._history.get(name, ()) if b != "copy" and n < before
                    ]
                    held = bound[-1] if bound else None
                if held is not False:
                    work.append(submodule)
            elif kind == "from" and flag and names is self and state.get(name) is None:
                state[name] = True
            elif kind == "set" and names is self:
                state[name] = flag
        self._scanned = first, state
        return self._scanned

    def kind(self, node: ast.ClassDef) -> str | None:
        """The kind of class *node* of the file (see ``_kind_of``), read with
        the kinds of the classes before it in source order, as Python runs
        them, so a chain of bases the file defines is read one class at a
        time, and kept for the run as ``_module_lookup``'s are; a class being
        read is of no kind, which ends a cycle of bases, and so is one past
        ``_FOLLOW_LIMIT`` files (the file being checked not counted)."""
        run = self.run
        known, kind = run.recall(self._kinds, node)
        if known:
            return kind
        counts = self.module_name is not None
        if (outer := run.enter(node.name, self.package, counts=counts)) is None:
            return None
        read: list[ast.ClassDef] = []
        try:
            for each in self._classes:
                # in a file that counts, one the cut changed is kept for a read a file
                # deeper than this one, so it is read again
                entry = self._kinds.get(each)
                cut = counts and entry is not None and entry[2] < 0
                if cut or not run.recall(self._kinds, each)[0]:
                    read.append(each)
                    self._kinds[each] = None, run.frame, 0
                    self._kinds[each] = self._kind_of(each), run.frame, 0
                if each is node:
                    break
            kind = self._kinds[node][0]
        except BaseException:
            for each in read:
                del self._kinds[each]
            raise
        finally:
            height = run.leave(outer)
        for each in read:
            if height is None:
                del self._kinds[each]
            else:
                self._kinds[each] = self._kinds[each][0], 0, height
        return kind

    def field_namespace(self, node: ast.ClassDef) -> _Scope | None:
        """Where FastAPI reads a postponed or quoted annotation of a field of
        class *node*: a ``dataclasses`` dataclass's in the module's globals, a
        model's as pydantic does, in its class body, then the names the scope
        its ``class`` statement runs in binds itself, then the module's
        globals; None for a ``NamedTuple``'s or a pydantic dataclass's, which
        FastAPI never resolves, and for any other class."""
        kind = self.kind(node)
        if kind == "dataclass":
            return self.module
        if kind != "model":
            return None
        reads = dict.fromkeys((self.scopes[node], self._classes[node][1], self.module))
        return _Scope(None, reads=tuple(reads))

    def _kind_of(self, node: ast.ClassDef) -> str | None:
        """What makes the annotated fields of class *node* its ``__init__``'s
        parameters: a base that is pydantic's ``BaseModel`` or a model
        (``"model"``), ``NamedTuple`` (``"tuple"``), or pydantic's
        (``"pydantic"``) or the standard library's (``"dataclass"``)
        ``@dataclass``, not ``init=False``; None for any other class."""
        scope = self._classes[node][1]
        if any(self._is_model(base, node) for base in node.bases):
            return "model"
        if any(self.origin(base, scope) in _NAMED_TUPLE_BASES for base in node.bases):
            return "tuple"
        for decorator in node.decorator_list:
            call = decorator if isinstance(decorator, ast.Call) else None
            origin = self.origin(call.func if call else decorator, scope)
            if origin in _PYDANTIC_DATACLASSES:
                return "pydantic"
            if origin in _DATACLASS_DECORATORS and not (call and _passes_false(call, "init")):
                return "dataclass"
        return None

    def _is_model(self, base: ast.expr, node: ast.ClassDef) -> bool:
        """Whether *base*, a base of class *node*, is a pydantic model where
        the ``class`` statement runs: ``BaseModel``, or a name only imports and
        ``class`` statements bind there (see ``_holds_model``). The statement
        runs with the code of the scopes around it up to the first function
        body, which runs once called: after that scope's code (and another
        file's) ran, so a base it binds holds its last binding. A generic
        model parametrized (``Page[int]``) is a subclass of that model."""
        number, scope = self._classes[node]
        parts = _dotted_name(base.value if isinstance(base, ast.Subscript) else base)
        found = self._lookup(parts, scope) if parts else None
        if not isinstance(found, tuple):
            return found in _MODEL_BASES
        names, binder, name = found
        now = names is self and self._runs_with(scope, binder)
        return names._holds_model(binder, name, number if now else None, self.run.reached)

    def holds_model(self, node: ast.expr, scope: _Scope) -> bool:
        """Whether the dotted name *node* holds a pydantic model in *scope*
        once the module ran (see ``_holds_model``)."""
        parts = _dotted_name(node)
        found = self._lookup(parts, scope) if parts else None
        if not isinstance(found, tuple):
            return found in _MODEL_BASES
        names, binder, name = found
        return names._holds_model(binder, name, None, self.run.reached)

    def _holds_model(self, binder: _Scope, name: str, before: int | None, reached: int) -> bool:
        """Whether *name*, in *binder*, a scope of the file, holds a model just
        before the binding numbered *before* (after them all for None): the
        last class or import binding it there, when nothing else binds it,
        read as deep as the file was *reached* (see ``_Run.at``). An import
        that leads back to the name it binds, a cycle of imports, holds none,
        as a class being read is of no kind (see ``kind``)."""
        if (binder, name) in self.not_classes:
            return False
        bound = [
            (number, what)
            for number, what in self._bound.get((binder, name), [])
            if before is None or number < before
        ]
        if not bound:
            return False
        number, last = bound[-1]
        run = self.run
        if isinstance(last, ast.ClassDef):
            outer = run.at(reached - 1)  # ``kind`` counts the class's file itself
            try:
                return self.kind(last) == "model"
            finally:
                run.depth = outer
        at = number if self._runs_with(binder, self.module) else None
        key = (self, binder, name, number)
        if (started := run.following.get(key)) is not None:
            if started != run.frame:
                run.low = min(run.low, started)  # an answer read round the cycle is never kept
            return False
        outer = run.at(reached)
        run.following[key] = run.frame
        try:
            found = self._import(last, self._from_imports.get(last), at)
            if isinstance(found, tuple):
                return found[0]._holds_model(found[1], found[2], None, run.reached)
        finally:
            del run.following[key]
            run.depth = outer
        return found in _MODEL_BASES

    @staticmethod
    def _runs_with(scope: _Scope, outer: _Scope) -> bool:
        """Whether code in *scope* runs while that of *outer*, a scope around
        it, runs: no function body lies between them."""
        while scope is not outer:
            if not (scope.is_class or scope.is_comprehension) or scope.parent is None:
                return False
            scope = scope.parent
        return True

    def _bind(
        self,
        name: str,
        target: str | ast.ClassDef | None = None,
        *,
        scope: _Scope | None = None,
        event: bool = True,
    ) -> _Scope:
        """Bind *name* where code in *scope* (the one being visited) binds it,
        to what an import binds it to (a dotted *target*), to the class a
        ``class`` statement (*target*) makes or to anything else, and return
        the scope it lands in; a binding of the module's name is an *event*
        of its code (see ``_events``) unless the caller records it."""
        start = scope or self._scope
        scope = start.landing(name)
        if scope is self.module and not self._runs_with(start, scope):
            # A function's ``global`` binding runs only once it is called, after
            # the module ran (see ``_rebinds``).
            self._globals.add((start, name))
            return scope
        self._aliases.pop((scope, name), None)
        self._local_calls.pop((scope, name), None)
        if isinstance(target, str):
            scope.imported.setdefault(name, []).append(target)
        else:
            scope.others.add(name)
        if scope is self.module and event and not self._type_checking:
            submodule = bool(self.module_name) and target == f"{self.module_name}.{name}"
            self._add((next(self._order), "set", "", name, submodule))
        if target is None or scope is not start:
            self.not_classes.add((scope, name))
        else:
            self._bound.setdefault((scope, name), []).append((next(self._order), target))
        if scope is self.module and start is self.module:
            self.module_bindings[name] += 1
        return scope

    def _visit_in(self, scope: _Scope, nodes: Collection[ast.AST]) -> None:
        outer, self._scope = self._scope, scope
        for node in nodes:
            self.visit(node)
        self._scope = outer

    def visit_Name(self, node: ast.Name) -> None:
        if not isinstance(node.ctx, ast.Load):
            self._bind(node.id)
        else:
            self._loads.add(node.id)

    def visit_Attribute(self, node: ast.Attribute) -> None:
        self._attribute_loads.add(node.attr)
        if not isinstance(node.value, ast.Name):
            self._opaque_attribute_loads.add(node.attr)
        self.generic_visit(node)

    def visit_Delete(self, node: ast.Delete) -> None:
        sure = node in self._tree.body  # surely runs: the module no longer holds the names
        for target in node.targets:
            if (
                isinstance(target, ast.Name)
                and not (sure or self._type_checking)
                and self._scope is self.module
            ):
                self._maybe_deleted.add(target.id)
                self._add((next(self._order), "set", "", target.id, False))
                self.module_bindings[target.id] += 1
            else:
                self.visit(target)
            if sure and isinstance(target, ast.Name):
                self._add((next(self._order), "set", "", target.id, None))

    def visit_NamedExpr(self, node: ast.NamedExpr) -> None:
        self.visit(node.value)
        scope = self._scope
        while scope.is_comprehension and scope.parent is not None:  # PEP 572
            scope = scope.parent
        self._bind(node.target.id, scope=scope)

    def visit_Global(self, node: ast.Global | ast.Nonlocal) -> None:
        self._scope.declared.update(dict.fromkeys(node.names, isinstance(node, ast.Global)))

    visit_Nonlocal = visit_Global

    def visit_ExceptHandler(self, node: ast.ExceptHandler) -> None:
        if node.name:
            self._bind(node.name)
        self.generic_visit(node)

    def visit_match_case(self, node: ast.match_case) -> None:
        for name in _captured_names(node.pattern):
            self._bind(name)
        self.generic_visit(node)

    def visit_Assign(self, node: ast.Assign | ast.AnnAssign) -> None:
        targets = node.targets if isinstance(node, ast.Assign) else [node.target]
        parts = _dotted_name(node.value) if node.value is not None else None
        aliases = [
            target.id
            for target in targets
            if (parts or isinstance(node.value, ast.Call))
            and not self._type_checking
            and isinstance(target, ast.Name)
            and not self._scope.binds(target.id)
            and target.id not in self._scope.declared
        ]
        if self._scope is self.module and isinstance(node.value, ast.Call):
            for target in targets:
                if isinstance(target, ast.Name):
                    self.module_calls.setdefault(target.id, []).append(node.value)
        self.generic_visit(node)
        for name in aliases:
            self._scope.sites[name] = node.lineno
        if parts:
            for name in aliases:
                self._aliases[self._scope, name] = parts
        elif self._scope is not self.module and isinstance(node.value, ast.Call):
            for name in aliases:
                self._local_calls[self._scope, name] = node.value

    visit_AnnAssign = visit_Assign

    def _record(self, kind: str, module: str, name: str = "", binds: bool = False) -> None:
        """Record an event (see ``_events``) of the code being visited: the
        module's own, or that of a module-level function's body, which runs
        where the module's code calls it (see ``visit_Call``)."""
        if self._type_checking:
            return
        event = (next(self._order), kind, module, name, binds)
        if self._runs_with(self._scope, self.module):
            self._add(event)
            return
        scope = self._scope
        while (scope.is_class or scope.is_comprehension) and scope.parent is not None:
            scope = scope.parent
        if (events := self._function_events.get(scope)) is not None:
            events.append(event)

    def _add(self, event: _Event) -> None:
        number, kind, module, name, flag = event
        self._events.append(event)
        if kind == "load":
            for loaded in _prefixes(module):
                self._loaded.setdefault(loaded, number)
        elif kind == "set" or flag:
            self._history.setdefault(name, []).append((number, "copy" if kind == "from" else flag))

    def visit_If(self, node: ast.If) -> None:
        self.visit(node.test)
        runs = _static_truth(node.test, self._tc_aliases)
        outer = self._type_checking
        for dead, children in ((runs is False, node.body), (runs is True, node.orelse)):
            self._type_checking = outer or dead
            for child in children:
                self.visit(child)
        self._type_checking = outer

    def visit_Call(self, node: ast.Call) -> None:
        self.generic_visit(node)
        if (target := self._dynamic_import(node)) is not None:
            self._record("load", target)
        elif (
            isinstance(node.func, ast.Name)
            and (body := self._defs.get(node.func.id)) is not None
            and self._scope.binder(node.func.id) is self.module
            and self.module_bindings[node.func.id] == 1
            and self._runs_with(self._scope, self.module)
            and not self._type_checking
        ):
            number = next(self._order)
            for _, kind, module, name, _ in self._function_events[body]:
                self._add((number, kind, module, name, False))

    def _dynamic_import(self, node: ast.Call) -> str | None:
        """The module the call *node* loads by ``importlib.import_module``
        (a relative name with a literal ``package`` too) or ``__import__``,
        named by a literal, or None."""
        parts = _dotted_name(node.func) or [""]
        if (binder := self._scope.binder(parts[0])) is None:
            if parts != ["__import__"]:
                return None
        elif parts[0] in binder.others or (
            ".".join([binder.imported[parts[0]][-1], *parts[1:]]) != "importlib.import_module"
        ):
            return None
        name = _string_arg(node, 0, "name")
        if name is None or not name.startswith("."):
            return name
        package = None if parts == ["__import__"] else _string_arg(node, 1, "package")
        try:
            return importlib.util.resolve_name(name, package) if package else None
        except (ImportError, ValueError):
            return None

    def visit_Import(self, node: ast.Import) -> None:
        for alias in node.names:
            self._record("load", alias.name)
            head = alias.name.partition(".")[0]
            local = alias.asname or head
            self._bind(local, alias.name if alias.asname else head).sites[local] = alias.lineno

    def visit_ImportFrom(self, node: ast.ImportFrom) -> None:
        self._tc_aliases.update(_type_checking_names(node))
        module = _import_from_target(node, self.package)
        self._record("load", module)
        for alias in node.names:
            if alias.name != "*":
                target = f"{module}.{alias.name}"
                # From the module itself: it binds what the module holds (see ``_scan``).
                same = module == self.module_name and alias.asname in (None, alias.name)
                if self._own(module):
                    self._record("from", module, alias.name, same and self._scope is self.module)
                self._from_imports[target] = module.count(".") + 1
                local = alias.asname or alias.name
                self._bind(local, target, event=not same).sites[local] = alias.lineno
                continue
            for origin in _IMPORT_ORIGINS:
                if origin.rpartition(".")[0] == module:
                    self._bind(origin.rpartition(".")[2], origin)
            for name, target in _STAR_EXTRAS.get(module, {}).items():
                self._bind(name, target)
            if self._own(module):
                self._stars.append((next(self._order), module))

    def _visit_function(self, node: ast.FunctionDef | ast.AsyncFunctionDef | ast.Lambda) -> None:
        # Decorators, defaults and annotations run in the enclosing scope;
        # the parameters and the body belong to the function's own.
        args = node.args
        params = [
            param
            for param in (*args.posonlyargs, *args.args, args.vararg, *args.kwonlyargs, args.kwarg)
            if param is not None
        ]
        outside: list[ast.expr | None] = [*args.defaults, *args.kw_defaults]
        if not isinstance(node, ast.Lambda):
            self._bind(node.name)
            outside += [*node.decorator_list, *(param.annotation for param in params), node.returns]
        for expr in outside:
            if expr is not None:
                self.visit(expr)
        scope = self.scopes[node] = _Scope(self._scope)
        if not isinstance(node, ast.Lambda):
            self._function_names[scope] = node.name, self._scope.is_class
            if self._scope is self.module and not node.decorator_list and not self._type_checking:
                self._defs[node.name], self._function_events[scope] = scope, []
        for param in params:
            self._bind(param.arg, scope=scope)
        self._visit_in(scope, node.body if isinstance(node.body, list) else [node.body])

    visit_FunctionDef = visit_AsyncFunctionDef = visit_Lambda = _visit_function

    def visit_ClassDef(self, node: ast.ClassDef) -> None:
        for expr in (*node.decorator_list, *node.bases, *node.keywords):
            self.visit(expr)
        self._classes[node] = next(self._order), self._scope
        self._bind(node.name, node)
        scope = self.scopes[node] = _Scope(self._scope, is_class=True)
        self._visit_in(scope, node.body)

    def _visit_comprehension(
        self, node: ast.ListComp | ast.SetComp | ast.GeneratorExp | ast.DictComp
    ) -> None:
        first, inside = _comprehension_parts(node)
        self.visit(first)
        self._visit_in(_Scope(self._scope, is_comprehension=True), inside)

    visit_ListComp = visit_SetComp = visit_GeneratorExp = visit_DictComp = _visit_comprehension


class _NameUsageCollector(ast.NodeVisitor):
    """Separate names used in *runtime* positions from those in annotations.

    A name appearing only in a type annotation (``x: PaymentStatus``) — or
    imported but unused — is a *type* import. A name loaded at runtime (raised,
    compared, instantiated, ``Status.PAID``) is a runtime value. Rule 4 should
    flag the former and leave the latter alone.
    """

    def __init__(self, package: str, run: _Run) -> None:
        self.called = _CalledNames()
        self._tc_aliases: set[str] = {"TYPE_CHECKING"}
        # The file's package and the app's files read so far (see ``_Names``).
        self._package, self._run = package, run
        self._names = _Names(ast.Module(body=[], type_ignores=[]), package, self._run)
        self._scope = self._names.module
        self._postponed = False  # ``from __future__ import annotations``
        # The kind of the class being visited (see ``_Names._kind_of``), or None, and
        # where its fields' postponed annotations resolve (see ``_Names.field_namespace``).
        self._field_kind: str | None = None
        self._field_namespace: _Scope | None = None

    def visit_Module(self, node: ast.Module) -> None:
        # Read up front: FastAPI resolves a parameter's annotation once the module has run.
        self._names = _Names(node, self._package, self._run)
        self._scope = self._names.module
        self._postponed = any(
            isinstance(stmt, ast.ImportFrom)
            and stmt.module == "__future__"
            and any(alias.name == "annotations" for alias in stmt.names)
            for stmt in node.body
        )
        self.generic_visit(node)

    def visit_ImportFrom(self, node: ast.ImportFrom) -> None:
        # Track TYPE_CHECKING aliases so visit_If recognizes guarded blocks.
        self._tc_aliases.update(_type_checking_names(node))

    def visit_If(self, node: ast.If) -> None:
        # Code inside ``if TYPE_CHECKING:`` never executes, so names
        # referenced there are NOT runtime uses — counting them would let an
        # unrelated guarded reference exempt a real annotation-only import
        # from rule 4. The else-branch is runtime code.
        self.visit(node.test)
        runs = _static_truth(node.test, self._tc_aliases)
        for child in (
            *(node.body if runs is not False else ()),
            *(node.orelse if runs is not True else ()),
        ):
            self.visit(child)

    def _visit_annotation(
        self,
        annotation: ast.expr | None,
        default: ast.expr | None = None,
        *,
        parameter: bool = False,
        namespace: _Scope | None = None,
    ) -> None:
        # The metadata of ``Annotated[T, *metadata]`` runs (FastAPI calls
        # ``Depends(Cls)``), so it is a runtime use, but not for a parameter
        # FastAPI refuses; the rest is a type position, except the class
        # FastAPI's class shortcut calls for a parameter. A postponed or quoted
        # one resolves in *namespace*, never for None.
        if annotation is None:
            return
        unquoted = _fully_unquoted(annotation)
        postponed = self._postponed or unquoted is not annotation
        scope = namespace if postponed else self._scope
        called, markers, refused = (
            _parameter_markers(unquoted, default, self._names, scope, self._scope)
            if parameter and scope is not None
            else (unquoted, [], False)
        )
        if refused:
            return
        # Ordinary runtime reads were resolved in the source scan. Count only
        # loads contributed by this annotation, in the namespace that evaluates it.
        loads = _AnnotationLoads(scope or self._scope, self.called.runtime)
        for node in ast.walk(unquoted):
            for item in (_annotated_items(node, self._names, scope or self._scope) or [])[1:]:
                loads.visit(item)
        if (
            parameter
            and scope is not None
            and (
                found := _shortcut_called_type(
                    called, markers, default, self._names, scope, self._scope
                )
            )
        ):
            target, sure = found
            if sure:
                loads.visit(target)
            else:
                for name in _names_in(target):
                    if (line := scope.site(name)) is not None:
                        self.called.unpacked.add((line, name))

    def _visit_function(self, node: ast.FunctionDef | ast.AsyncFunctionDef) -> None:
        # Argument/return annotations are NOT runtime uses — skip them so an
        # annotation-only type still gets flagged. Everything else is runtime.
        for decorator in node.decorator_list:
            self.visit(decorator)
        args = node.args
        for default in (*args.defaults, *args.kw_defaults):
            if default is not None:
                self.visit(default)
        positional = [*args.posonlyargs, *args.args]
        defaults: dict[ast.arg, ast.expr | None] = dict(
            zip(positional[len(positional) - len(args.defaults) :], args.defaults, strict=True)
        )
        defaults.update(zip(args.kwonlyargs, args.kw_defaults, strict=True))
        # FastAPI resolves a postponed or quoted one in the function's ``__globals__``.
        for arg in (*positional, args.vararg, *args.kwonlyargs, args.kwarg):
            if arg is not None:
                self._visit_annotation(
                    arg.annotation, defaults.get(arg), parameter=True, namespace=self._names.module
                )
        self._visit_annotation(node.returns)
        outer = self._scope, self._field_kind, self._field_namespace
        self._scope, self._field_kind, self._field_namespace = self._names.scopes[node], None, None
        for stmt in node.body:
            self.visit(stmt)
        self._scope, self._field_kind, self._field_namespace = outer

    visit_FunctionDef = _visit_function
    visit_AsyncFunctionDef = _visit_function

    def visit_ClassDef(self, node: ast.ClassDef) -> None:
        # A dataclass's, NamedTuple's or pydantic model's fields are the
        # parameters of its ``__init__``, which FastAPI reads for a dependency.
        outer = self._scope, self._field_kind, self._field_namespace
        self._scope, self._field_kind = self._names.scopes[node], self._names.kind(node)
        self._field_namespace = self._names.field_namespace(node)
        self.generic_visit(node)
        self._scope, self._field_kind, self._field_namespace = outer

    def visit_AnnAssign(self, node: ast.AnnAssign) -> None:
        # The annotation is a type position; the assigned value (if any) is runtime.
        parameter, default = (
            (False, None)
            if self._field_kind is None
            else _init_parameter(node, self._field_kind, self._names, self._scope)
        )
        self._visit_annotation(
            node.annotation, default, parameter=parameter, namespace=self._field_namespace
        )
        if node.value is not None:
            self.visit(node.value)


class _AnnotationLoads(ast.NodeVisitor):
    """Runtime values in metadata or a class shortcut, keyed by binding site."""

    def __init__(self, scope: _Scope, runtime: set[tuple[int, str]]) -> None:
        self.scope = scope
        self.runtime = runtime

    def visit_Lambda(self, node: ast.Lambda) -> None:
        args = node.args
        for default in (*args.defaults, *args.kw_defaults):
            if default is not None:
                self.visit(default)
        params = (*args.posonlyargs, *args.args, args.vararg, *args.kwonlyargs, args.kwarg)
        scope = _Scope(self.scope, block=[p.arg for p in params if p is not None])
        _AnnotationLoads(scope, self.runtime).visit(node.body)

    def _visit_comprehension(
        self, node: ast.ListComp | ast.SetComp | ast.GeneratorExp | ast.DictComp
    ) -> None:
        first, inside = _comprehension_parts(node)
        self.visit(first)
        names = [name for gen in node.generators for name in _stored_names(gen.target)]
        loads = _AnnotationLoads(_Scope(self.scope, block=names), self.runtime)
        for expr in inside:
            loads.visit(expr)

    visit_ListComp = visit_SetComp = visit_GeneratorExp = visit_DictComp = _visit_comprehension

    def visit_Name(self, node: ast.Name) -> None:
        if isinstance(node.ctx, ast.Load) and (line := self.scope.site(node.id)) is not None:
            self.runtime.add((line, node.id))

    def visit_Attribute(self, node: ast.Attribute | ast.Call) -> None:
        # ``models.Item`` too, the local name of an attribute record.
        base, names, getattr_at = _chain(node)
        if (
            names
            and isinstance(base, ast.Name)
            and (getattr_at is None or self.scope.binder("getattr") is None)
            and (line := self.scope.site(base.id)) is not None
        ):
            self.runtime.add((line, ".".join([base.id, *names])))
        self.generic_visit(node)

    visit_Call = visit_Attribute  # ``getattr(models, "Item")``


def _passes_false(call: ast.Call, keyword: str) -> bool:
    """Whether *call* passes ``keyword=False``."""
    return any(
        k.arg == keyword and isinstance(k.value, ast.Constant) and k.value.value is False
        for k in call.keywords
    )


def _init_parameter(
    node: ast.AnnAssign, kind: str, names: _Names, scope: _Scope
) -> tuple[bool, ast.expr | None]:
    """Whether field *node* of a class of *kind* (see
    ``_NameUsageCollector._kind_of``) is a parameter of its ``__init__`` (not a
    pydantic model's private ``_`` field, nor a dataclass's ``field(init=False)``),
    and the default it has there: the default of a field helper of its kind
    (``_FIELD_HELPERS``), not the call. *names* resolves the field's names in *scope*."""
    if not isinstance(node.target, ast.Name) or (
        kind == "model" and node.target.id.startswith("_")
    ):
        return False, None
    value = node.value
    if isinstance(value, ast.Call) and names.origin(value.func, scope) in _FIELD_HELPERS[kind]:
        if kind != "model" and _passes_false(value, "init"):
            return False, None
        given = [*value.args[:1], *(k.value for k in value.keywords if k.arg == "default")]
        value = given[-1] if given else None
    return True, value


def _subscript_items(node: ast.Subscript) -> list[ast.expr]:
    """The items of ``X[a, b]`` or of ``X[a]``."""
    return node.slice.elts if isinstance(node.slice, ast.Tuple) else [node.slice]


def _annotated_items(node: ast.AST, names: _Names, scope: _Scope) -> list[ast.expr] | None:
    """The items of ``Annotated[T, *metadata]``, ``T`` first, or None for any other node."""
    if (
        isinstance(node, ast.Subscript)
        and isinstance(node.slice, ast.Tuple)
        and node.slice.elts
        and names.origin(node.value, scope) in _ANNOTATED
    ):
        return node.slice.elts
    return None


def _union_members(node: ast.expr) -> list[ast.expr] | None:
    """The members of ``Union[...]``, ``A | B`` or ``Optional[X]`` (``X`` and
    ``None``), each nested one's merged in as Python does, or None for any other node."""
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.BitOr):
        return [
            member
            for side in (node.left, node.right)
            for member in (_union_members(side) or [side])
        ]
    if not isinstance(node, ast.Subscript):
        return None
    name = (_dotted_name(node.value) or [""])[-1]
    if name not in ("Union", "Optional"):
        return None
    items = [*_subscript_items(node), *([ast.Constant(None)] if name == "Optional" else [])]
    return [member for item in items for member in (_union_members(item) or [item])]


def _parameter_markers(
    annotation: ast.expr,
    default: ast.expr | None,
    names: _Names,
    scope: _Scope,
    default_scope: _Scope,
) -> tuple[ast.expr, list[ast.expr], bool]:
    """For a parameter annotated *annotation* (unquoted): its type, an
    ``Annotated`` in the first argument merged in and a ``Union`` of one type
    (repeated, nested or not) collapsed as Python does; the metadata that may
    be FastAPI's markers (a call, or a module name that may hold one, see
    ``_Names.calls``); and whether FastAPI refuses the route for it, as it
    does for a marker in the metadata and a ``Depends()`` *default*, or a
    ``Query()``-like or pydantic 2 ``Field()`` default while the metadata's
    last marker is no ``Depends``. *names* resolves the annotation's names in
    *scope* and the default's in *default_scope*."""
    called = annotation
    metadata: list[ast.expr] = []
    while True:
        if (items := _annotated_items(called, names, scope)) is not None:
            called, metadata = items[0], [*items[1:], *metadata]
        elif (members := _union_members(called)) is not None and len(
            unique := {ast.dump(member): member for member in members}
        ) == 1:
            called = next(iter(unique.values()))
        else:
            break
    markers = [item for item in metadata if names.may_be(item, scope, _PARAMETER_MARKERS)]
    refused = bool(markers) and (
        names.may_be(default, default_scope, _CLASS_SHORTCUTS)
        or (
            names.may_be(default, default_scope, (*_PARAMETER_MARKERS, *_FIELD_INFOS))
            and not names.may_be(markers[-1], scope, _CLASS_SHORTCUTS)
        )
    )
    return called, markers, refused


def _shortcut_called_type(
    called: ast.expr,
    markers: list[ast.expr],
    default: ast.expr | None,
    names: _Names,
    scope: _Scope,
    default_scope: _Scope,
) -> tuple[ast.expr, bool] | None:
    """The class FastAPI may call and whether it surely does, for a parameter whose
    type and markers ``_parameter_markers`` gave, when its dependency is its
    class shortcut, or None. The parameter's marker is the last of FastAPI's
    markers in the metadata, or else a ``Depends`` or ``Security`` *default*,
    and the shortcut must surely be one. FastAPI calls no ``Optional`` or
    union, and never resolves a quoted type inside the annotation. Of a
    subscripted type it calls a generic model's (``Page[Item]`` is a model);
    for any other (``Repo[Item]``, ``List[Tool]``) it reads the signature
    ``(*args, **kwargs)`` as two query parameters and calls the class only
    with both given, which verify reads as no call. Beside a ``Query()``-like
    or ``Field()`` *default*, which FastAPI also builds a field of the type
    for, it calls only a type pydantic takes, which verify reads as a model."""
    shortcut = (
        names.is_class_shortcut(markers[-1], scope)
        if markers
        else names.is_class_shortcut(default, default_scope)
    )
    if shortcut is False:
        return None
    if isinstance(called, ast.BinOp) or _union_members(called) is not None:
        return None
    if isinstance(called, ast.Subscript):
        if not names.holds_model(called.value, scope):
            return None
        called = called.value
    elif markers and names.may_be(default, default_scope, (*_PARAMETER_MARKERS, *_FIELD_INFOS)):
        if not names.holds_model(called, scope):
            return None
    return called, shortcut is True


def _fully_unquoted(annotation: ast.expr) -> ast.expr:
    """The expression an annotation quoted as a whole holds, quotes in quotes
    too, as FastAPI resolves it; any other annotation as it is."""
    while (quoted := _unquoted(annotation)) is not annotation:
        if quoted is None:
            break  # not a type expression; FastAPI cannot resolve it either
        annotation = quoted
    return annotation


def _literal_all(
    tree: ast.Module, may_run: Callable[[ast.FunctionDef | ast.AsyncFunctionDef], bool]
) -> tuple[bool, set[str] | None]:
    """Whether the module *tree* binds ``__all__``, and the names it holds
    when only literal lists or tuples of strings build it, assigned, ``+=``,
    ``.append``ed or ``.extend``ed at the top level, a list sorted or reversed
    there in place too; None for one built or changed any other way, by any
    other statement of the module's code or of a function that *may_run*,
    though reading it (``__all__[0]``, ``.count``, ``.index``) changes nothing."""

    def strings(node: ast.expr | None) -> list[str] | None:
        if not isinstance(node, ast.List | ast.Tuple):
            return None
        found = [
            e.value for e in node.elts if isinstance(e, ast.Constant) and isinstance(e.value, str)
        ]
        return found if len(found) == len(node.elts) else None

    def is_all(node: ast.expr) -> bool:
        return isinstance(node, ast.Name) and node.id == "__all__"

    names: set[str] | None = None
    is_list = False
    read: set[ast.stmt] = set()
    for stmt in tree.body:
        value: list[str] | None = None
        if isinstance(stmt, ast.Assign) and len(stmt.targets) == 1 and is_all(stmt.targets[0]):
            if (value := strings(stmt.value)) is not None:
                names, is_list = set(value), isinstance(stmt.value, ast.List)
        elif isinstance(stmt, ast.AnnAssign) and is_all(stmt.target):
            if (value := strings(stmt.value)) is not None:
                names, is_list = set(value), isinstance(stmt.value, ast.List)
        elif isinstance(stmt, ast.AugAssign) and is_all(stmt.target) and names is not None:
            if isinstance(stmt.op, ast.Add) and (value := strings(stmt.value)) is not None:
                names.update(value)
        elif (
            isinstance(stmt, ast.Expr)
            and isinstance(call := stmt.value, ast.Call)
            and isinstance(call.func, ast.Attribute)
            and is_all(call.func.value)
            and names is not None
            and not call.keywords
        ):
            method, args = call.func.attr, call.args
            if method == "extend" and len(args) == 1:
                value = strings(args[0])
            elif method == "append" and len(args) == 1 and isinstance(args[0], ast.Constant):
                if isinstance(args[0].value, str):
                    value = [args[0].value]
            elif method in ("sort", "reverse") and not args and is_list:
                value = []
            if value is not None:
                names.update(value)
        if value is not None:
            read.add(stmt)
    for stmt in tree.body:
        if stmt in read:
            continue
        nodes: list[ast.AST] = [stmt]
        while nodes:
            node = nodes.pop()
            touched = (
                (isinstance(node, ast.Name) and is_all(node) and not isinstance(node.ctx, ast.Load))
                or (
                    isinstance(node, ast.Attribute)
                    and is_all(node.value)
                    and node.attr not in ("count", "index")
                )
                or (
                    isinstance(node, ast.Subscript)
                    and is_all(node.value)
                    and not isinstance(node.ctx, ast.Load)
                )
                or (isinstance(node, ast.Global) and "__all__" in node.names)
                or (
                    isinstance(node, ast.alias)
                    and (node.asname or node.name.partition(".")[0]) == "__all__"
                )
            )
            if touched:
                return True, None
            children = list(ast.iter_child_nodes(node))
            if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef) and not may_run(node):
                children = [child for child in children if child not in node.body]
            nodes.extend(children)
    return names is not None, names
