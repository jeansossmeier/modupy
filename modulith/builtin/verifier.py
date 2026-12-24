"""Built-in boundary verifier.

Walks every ``.py`` file under each application module with ``ast.parse()``,
collects imports (and table references), and emits ``Violation``s for any
cross-module access that breaks the rules. Source is parsed, never executed.
``importlib.import_module(<literal>)`` and ``__import__(<literal>)`` calls
are collected alongside static imports. ``from <pkg> import <name>`` (and
the relative ``from .. import <name>``) counts as an import of ``<pkg>.<name>``
when that is a module or package on disk, so ``from myapp import orders``
breaks the same rules ``import myapp.orders`` does; a plain attribute
stays an import of ``<pkg>``. An attribute chain on a name an import binds
to a module counts as the import it amounts to: after ``import myapp``,
``myapp.inventory._internal.x()`` breaks the rules
``from myapp.inventory import _internal`` does, and is type-only when only
``if TYPE_CHECKING:`` imports bind the name. ``getattr(<chain>, "<name>")``
with a literal name is read as ``<chain>.<name>``, and a name assigned a
chain that names a module (``stock = myapp.inventory``) as that module. Any
other dynamically computed target (a variable assigned more than one way, a
call result) cannot be resolved statically and is an undetected residual
limitation, not a guarantee.

The six default rules:
  1. No cross-module *private* imports — ``myapp.orders`` cannot import from
     ``myapp.inventory._internal`` (or any other ``_``-prefixed subpackage
     or name; a ``__dunder__`` name such as ``__version__`` is not private).
  2. No cyclic dependencies — the module dependency graph must be a DAG
     (``detect_cycles``, run once over all modules by the CLI).
  3. Declared dependencies match observed — when a manifest declares
     ``declared_dependencies`` (any value other than None), only those
     modules (plus ``contracts``) may be imported. A manifest that never
     declares the field (None) leaves the rule off; an explicit empty
     tuple means "depends on nothing".
  4. Cross-module *type* imports must come from the ``contracts`` module, not
     another module's package (uppercase-name heuristic). Wildcard
     cross-module imports are flagged outright — they cannot be resolved to
     specific names.
  5. Module data ownership — when manifests declare ``owns_tables``, a
     ``Table("x")`` reference in another module is flagged (best-effort,
     warning only; there is no runtime check of the SQL a module runs).
     Conflicting ownership declarations (two manifests claiming the same
     table) are surfaced as their own warning.
  6. Contracts is a sink — everyone may import from the contracts module;
     it may not import from any application module (SPEC 5.3).

``if TYPE_CHECKING:`` imports are collected too (tagged ``type_only``) and
checked by the boundary rules (1, 3, 4) — wrapping an import in the guard
must not bypass encapsulation. They are exempt only from cycle detection
(rule 2): a type-only import imposes no runtime dependency and is the
sanctioned idiom for breaking a runtime import cycle.

Ratcheting mode: existing violations get grandfathered via a baseline file;
only new violations fail the build.
"""

from __future__ import annotations

import ast
import difflib
import functools
import hashlib
import importlib.util
import itertools
import json
import logging
import os
import sys
from collections import Counter
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping
from contextvars import ContextVar
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Literal, TypeVar

import pluggy

from modulith import ModuleInfo, Violation, hookimpl
from modulith.types import ViolationSeverity

logger = logging.getLogger("modulith.verifier")

_T = TypeVar("_T")

# The default name of the shared-contracts module. A convention, not a
# hardcode — the actual name is read from config (see _configured_contracts_module).
CONTRACTS_MODULE = "contracts"

# All rule names emitted by this module. Used to validate configured
# disabled_rules and warn about typos/unknown rule names.
RULE_NAMES: frozenset[str] = frozenset(
    {
        "parse-error",
        "no-internal-imports",
        "use-contracts",
        "undeclared-dependency",
        "data-ownership",
        "contracts-is-sink",
        "no-cyclic-dependency",
        "own-process-import",
    }
)


def _configured_contracts_module() -> str:
    """The configured contracts-module name, or the default convention.

    Read lazily from the runtime config (mirrors observability.py) so the
    rules honor ``[tool.modulith].contracts_module`` without the hookspec
    needing to carry config. Falls back to the default when the runtime
    isn't bootstrapped — e.g. when a rule function is called directly in a
    unit test.
    """
    try:
        from ..runtime import _runtime

        cfg = _runtime.config
    except Exception:  # pragma: no cover - defensive; runtime import is stable
        return CONTRACTS_MODULE
    return cfg.contracts_module if cfg is not None else CONTRACTS_MODULE


def _disabled_rules_from_config() -> frozenset[str]:
    try:
        from ..runtime import _runtime

        cfg = _runtime.config
    except Exception:  # pragma: no cover - defensive; runtime import is stable
        return frozenset()
    if cfg is None:
        return frozenset()
    return frozenset(cfg.verify_disabled_rules)


def _configured_own_process() -> frozenset[str]:
    try:
        from ..runtime import _runtime

        cfg = _runtime.config
    except Exception:  # pragma: no cover - defensive; runtime import is stable
        return frozenset()
    return frozenset(cfg.own_process) if cfg is not None else frozenset()


def _looks_like_rule_typo(name: str) -> bool:
    """Whether ``name`` looks like a misspelled built-in rule name.

    Plugin rules are legitimate names this module cannot know, so only a
    near miss of a built-in name counts as a typo. Three rules decide, in
    this order:

    1. A name that extends a built-in rule with more words, such as
       ``no-internal-imports-strict``, is a plugin rule.
    2. A name that nearly matches a whole built-in name, such as
       ``no-internal-import``, is a typo.
    3. A name that repeats a built-in rule's leading words and ends in that
       rule's next word cut short is a typo, such as ``no-cycle`` or
       ``no-cyclic-dep``. Cut short means at least three leading letters
       of that word and at most two letters beyond them. Any other name,
       such as ``no-internal-calls`` or ``use-config-module``, is a plugin
       rule.
    """
    if any(name.startswith(f"{rule}-") for rule in RULE_NAMES):
        return False
    if difflib.get_close_matches(name, RULE_NAMES, n=1, cutoff=0.8):
        return True
    *head, last = name.split("-")
    if not head:
        return False
    for rule in RULE_NAMES:
        words = rule.split("-")
        if len(words) > len(head) and words[: len(head)] == head:
            pairs = zip(last, words[len(head)], strict=False)
            shared = sum(1 for _ in itertools.takewhile(lambda pair: pair[0] == pair[1], pairs))
            if shared >= 3 and len(last) - shared <= 2:
                return True
    return False


def _configured_disabled_rules() -> frozenset[str]:
    """The rule names disabled via runtime config, or none.

    Mirrors ``_configured_contracts_module``: read lazily from the runtime
    config so ``[tool.modulith.verify].disabled_rules`` is honored.
    Plugin rules are legitimate names this module cannot know, so only a
    name that nearly matches a built-in rule — a typo — draws a warning.
    """
    disabled = _disabled_rules_from_config()
    typos = sorted(name for name in disabled - RULE_NAMES if _looks_like_rule_typo(name))
    if typos:
        known_str = ", ".join(sorted(RULE_NAMES))
        logger.warning(
            f"disabled_rules names no known rule: {', '.join(typos)} (known: {known_str})"
        )
    return disabled


# ---------------------------------------------------------------------------
# The hook entrypoint
# ---------------------------------------------------------------------------


@hookimpl
def modulith_verify_module(
    module: ModuleInfo,
    all_modules: list[ModuleInfo],
) -> list[Violation]:
    """Run the per-module default rules (1, 3, 4, 5, 6, 7) against a module.

    Aggregating hook: returns one module's violations; other plugins run
    alongside and contribute their own. Cycle detection (rule 2) is global
    and runs once via ``detect_cycles`` — not here, to avoid N-fold
    duplication across per-module calls.

    Each rule (other than the parse-error diagnostic) is skipped when its
    name is in ``_configured_disabled_rules()`` — see that function's
    docstring for the config surface this honors.
    """
    violations: list[Violation] = []
    parse_errors: list[tuple[Path, str]] = []
    imports = _collect_imports(module, parse_errors)
    contracts_module = _configured_contracts_module()
    disabled_rules = _configured_disabled_rules()

    violations.extend(_check_parse_errors(module, parse_errors))
    if "no-internal-imports" not in disabled_rules:
        violations.extend(_check_no_internal_imports(module, imports, all_modules))
    if "use-contracts" not in disabled_rules:
        violations.extend(
            _check_uses_contracts_module(module, imports, all_modules, contracts_module)
        )
    if "undeclared-dependency" not in disabled_rules:
        violations.extend(
            _check_declared_dependencies(module, imports, all_modules, contracts_module)
        )
    if "data-ownership" not in disabled_rules:
        violations.extend(_check_data_ownership(module, all_modules))
    if "contracts-is-sink" not in disabled_rules:
        violations.extend(_check_contracts_is_sink(module, imports, all_modules, contracts_module))
    if "own-process-import" not in disabled_rules:
        violations.extend(
            _check_own_process_imports(module, imports, all_modules, _configured_own_process())
        )

    return violations


# ---------------------------------------------------------------------------
# AST walking — collect imports from a module's source files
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

    # True when the import sits inside an ``if TYPE_CHECKING:`` block.
    # Boundary rules (1, 3, 4) still check these; cycle detection (rule 2)
    # skips them — a type-only import imposes no runtime dependency and is
    # the sanctioned idiom for breaking a runtime cycle.
    type_only: bool = False

    # Set for an attribute chain on an imported module name (``models._x``
    # after ``from pkg.inventory import models``): the imported module the
    # chain goes through, or for a name the chain reaches, the module itself.
    # Owner-based rules skip the record when that module belongs to the same
    # owner, so a use never repeats its import's violation.
    via: str | None = None


@dataclass(frozen=True, eq=False, repr=False)
class _NamesViolation(Violation):
    """A violation whose message lists the names of one import: ``names``,
    those of ``importable`` (all of the import the rule looks at) that break
    the rule. The names left out tell the ratchet which longer lists the same
    import may have had before (see ``_wider_entries``)."""

    names: tuple[str, ...] = ()
    importable: tuple[str, ...] = ()


_unresolved_reported: set[str] = set()


def _package_dir(package: str) -> Path | None:
    """The directory of an application package, or None.

    Every caller skips a package it cannot read, so a clean result would
    look the same whether that package was checked or not. None is therefore
    logged as a warning, once per package. ``_is_submodule`` probes arbitrary
    import targets, where None is routine, and uses the silent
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
    regular package, every namespace directory is returned. One verify run asks
    for the same packages for every imported name, so it looks each up once.
    """
    run = _verify_run.get()
    if run is None:
        return _look_up_portions(package)
    if package not in run.portions:
        run.portions[package] = _look_up_portions(package)
    return run.portions[package]


def _look_up_portions(package: str) -> list[Path]:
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


def _module_file(package: str) -> Path | None:
    """The ``.py`` file of a single-file module such as ``myapp/contracts.py``.

    None for a package: Python imports ``name/__init__.py`` over ``name.py``.
    """
    parent, _, name = package.rpartition(".")
    directory = _find_package_dir(parent) if parent else None
    if directory is None or (directory / name / "__init__.py").is_file():
        return None
    path = directory / f"{name}.py"
    return path if path.is_file() else None


def _is_submodule(
    package: str, name: str, package_dir: Callable[[str], Path | None] = _find_package_dir
) -> bool:
    """True when ``from <package> import <name>`` binds a submodule on disk.

    A plain attribute stays an import of *package*. A ``_``-prefixed name is
    never split off: application modules are never private, and rule 1 already
    reads such names from the import statement itself. *package_dir* finds
    a package's directory; the default searches ``sys.path``.
    """
    if name == "*" or name.startswith("_"):
        return False
    directory = package_dir(package)
    if directory is None:
        return False
    subpackage, module = directory / name, directory / f"{name}.py"
    if not (subpackage.is_dir() or module.is_file()):
        return False
    # The import system matches the exact case even where the filesystem folds
    # it: beside ``item.py``, ``from pkg import Item`` is an attribute.
    try:
        entries = os.listdir(directory)
    except OSError:
        return True
    return (name in entries and subpackage.is_dir()) or (
        module.name in entries and module.is_file()
    )


def _is_type_checking(test: ast.expr, aliases: Collection[str] = ("TYPE_CHECKING",)) -> bool:
    """True for ``if TYPE_CHECKING:`` guards.

    Recognizes the bare name, any ``<mod>.TYPE_CHECKING`` attribute, and —
    via *aliases* — names bound by ``from typing import TYPE_CHECKING as TC``
    (an unresolved alias makes the guard invisible, and guarded imports are
    then treated as unconditional runtime imports).
    """
    if isinstance(test, ast.Name):
        return test.id in aliases
    if isinstance(test, ast.Attribute):
        return test.attr == "TYPE_CHECKING"
    return False


def _type_checking_aliases(node: ast.ImportFrom) -> list[str]:
    """Aliases bound to ``typing.TYPE_CHECKING`` by this import, if any."""
    if node.level or node.module != "typing":
        return []
    return [a.asname for a in node.names if a.name == "TYPE_CHECKING" and a.asname]


def _file_package(root: Path, root_package: str, path: Path) -> str:
    """The package containing ``path`` (base for resolving relative imports)."""
    rel_parts = path.relative_to(root).parts
    dir_parts = rel_parts[:-1]  # drop the filename
    if dir_parts:
        return ".".join([root_package, *dir_parts])
    return root_package


def _string_arg(call: ast.Call, index: int, keyword: str) -> str | None:
    """The string literal passed as positional *index* or as *keyword*, else None."""
    arg = call.args[index] if len(call.args) > index else None
    if arg is None:
        arg = next((kw.value for kw in call.keywords if kw.arg == keyword), None)
    if isinstance(arg, ast.Constant) and isinstance(arg.value, str):
        return arg.value
    return None


def _store_names(target: ast.expr) -> list[str]:
    """The names an assignment target binds (``a``, ``a, *b``), not ``a.x`` or ``a[i]``."""
    return [
        node.id
        for node in ast.walk(target)
        if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store)
    ]


def _capture_names(pattern: ast.pattern) -> list[str]:
    """The names a ``case`` pattern binds."""
    found: list[str | None] = []
    for node in ast.walk(pattern):
        if isinstance(node, ast.MatchAs | ast.MatchStar):
            found.append(node.name)
        elif isinstance(node, ast.MatchMapping):
            found.append(node.rest)
    return [name for name in found if name]


@dataclass(eq=False)
class _Scope:
    """The names one function, lambda, comprehension, class or module body binds."""

    parent: _Scope | None
    is_class: bool = False
    is_comprehension: bool = False
    # name -> (the module an import binds it to, bound only by type-only imports)
    modules: dict[str, tuple[str, bool]] = field(default_factory=dict)
    # name -> (the dotted chain ``name = <chain>`` assigns, assigned in type-only code,
    # read through ``getattr``)
    aliases: dict[str, tuple[list[str], bool, bool]] = field(default_factory=dict)
    others: set[str] = field(default_factory=set)  # bound to anything else
    # ``global`` (True) and ``nonlocal`` (False) names
    declared: dict[str, bool] = field(default_factory=dict)
    # name -> what each import of it binds it to, in source order (``_Names``')
    imported: dict[str, list[str]] = field(default_factory=dict)
    # A namespace of no code: the scopes whose own names it reads, in order (see ``_Names.field_namespace``).
    reads: tuple[_Scope, ...] = ()

    def binder(self, name: str) -> _Scope | None:
        """The scope whose binding of *name* is read here, or None."""
        if self.reads:
            return next((s for s in self.reads if name not in s.declared and s.binds(name)), None)
        scope: _Scope | None = self
        while scope is not None:
            # A class body's names are not visible in the functions inside it.
            visible = scope is self or not scope.is_class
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
        return any(
            name in names for names in (self.modules, self.aliases, self.others, self.imported)
        )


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


class _ImportCollector(ast.NodeVisitor):
    """Collect Import/ImportFrom records, tagging TYPE_CHECKING-guarded ones.

    Imports inside ``if TYPE_CHECKING:`` blocks are collected with
    ``type_only=True`` so the boundary rules (1, 3, 4) still see them —
    wrapping an import in the guard must not bypass encapsulation
    — while cycle detection (rule 2) can skip them. The body of a
    constant-false ``if`` (``if False:``, ``if 0:``) is tagged the same way:
    it never runs. Any other guard, such as a ``sys.version_info`` check, is
    treated as runtime code.

    ``importlib.import_module(<literal>)`` and ``__import__(<literal>)``
    calls (plain, attribute, or aliased form) are also recorded, tagged the
    same as a static ``import <literal>`` — a dynamic import is otherwise
    invisible to every boundary rule. A relative
    ``import_module(".x", package="<literal>")`` is resolved against that
    package. A target the source cannot name (a variable, a call result, a
    relative name without a literal package) produces no ImportRecord;
    ``unresolved`` lists each such call outside type-only code as
    ``(line, source)`` so a caller can report what the scan did not follow.

    *package_dir* finds a package's directory to tell submodules from
    attributes (see ``_is_submodule``); a caller scanning a tree that is not
    on ``sys.path`` passes a lookup into that tree.

    An attribute chain on a name an import binds to a module is recorded as
    the import it amounts to: after ``import myapp``, the chain
    ``myapp.inventory._internal.x`` reaches what ``from myapp.inventory import
    _internal`` does. The chain is followed through submodules on disk and
    modules the file imports; its first other name is the imported name. A
    use adds only what the file's imports do not name, once however often it
    repeats: a public lowercase name of a module the file already imports adds
    no record. A runtime use counts only runtime imports as naming it, so a
    type-only import never hides it. Names are resolved by scope, as Python
    does but regardless of statement order: a parameter, a loop or
    comprehension variable, an assignment, ``:=`` or ``as`` target or a
    ``match`` capture that reuses an imported module's name in another scope
    is not the module, nor is a loop, ``with``, ``except`` or ``case`` target
    in its own block; a name its scope binds both by an import and otherwise
    may still be the module and is taken for it (see ``_module_binding``). A
    quoted annotation (``item: "models.Item"``) is read like the unquoted
    one, as type-only code.
    """

    def __init__(
        self,
        source_file: Path,
        file_package: str,
        package_dir: Callable[[str], Path | None] = _find_package_dir,
    ) -> None:
        self.records: list[ImportRecord] = []
        self.unresolved: list[tuple[int, str]] = []
        self.source_file = source_file
        self.file_package = file_package
        self.package_dir = package_dir
        self._tc_aliases: set[str] = {"TYPE_CHECKING"}
        self._type_only_depth = 0
        self._importlib_aliases: set[str] = set()
        self._import_module_aliases: set[str] = set()
        self._scope = self._module_scope = _Scope(None)
        # (scope, name) of each target whose block is being visited (see ``_visit_block``)
        self._shadowed: frozenset[tuple[_Scope, str]] = frozenset()
        self._attribute_chains: list[
            tuple[int, list[str], bool, _Scope, frozenset[tuple[_Scope, str]], int | None]
        ] = []
        self._submodules: dict[tuple[str, str], bool] = {}

    def _is_submodule(self, package: str, name: str) -> bool:
        # Memoized: a file repeats the same chains (``ast.Name``) many times.
        key = (package, name)
        if key not in self._submodules:
            self._submodules[key] = _is_submodule(package, name, self.package_dir)
        return self._submodules[key]

    def visit_If(self, node: ast.If) -> None:
        if _is_type_checking(node.test, self._tc_aliases) or (
            isinstance(node.test, ast.Constant) and not node.test.value
        ):
            self._type_only_depth += 1
            for child in node.body:
                self.visit(child)
            self._type_only_depth -= 1
            for child in node.orelse:  # the else-branch is still runtime code
                self.visit(child)
            return
        self.generic_visit(node)

    def visit_Module(self, node: ast.Module) -> None:
        self.generic_visit(node)
        # Resolved last, so an import below the function that uses its name counts.
        imported = {record.target_module for record in self.records}
        named = {(r.target_module, name) for r in self.records for name in r.imported_names}
        # A type-only import loads nothing, so it never stands in for a runtime use.
        runtime = [record for record in self.records if not record.type_only]
        runtime_imported = {record.target_module for record in runtime}
        runtime_named = {(r.target_module, name) for r in runtime for name in r.imported_names}
        # Repeated uses merge into the first: a runtime use makes it runtime.
        uses: dict[tuple[str, ...], ImportRecord] = {}
        for line, parts, type_only, scope, shadowed, before_getattr in self._attribute_chains:
            # A ``getattr`` the file binds is not the built-in: only its object is a use.
            if before_getattr is not None and scope.binder("getattr") is not None:
                parts = parts[:before_getattr]
            binding = self._module_binding(scope, parts[0], shadowed)
            if binding is None:
                continue
            counted, counted_names = (
                (imported, named) if type_only or binding[1] else (runtime_imported, runtime_named)
            )
            for key, record in self._attribute_records(
                line, parts, type_only, binding, counted, counted_names
            ):
                first = uses.setdefault(key, record)
                first.type_only = first.type_only and record.type_only
        self.records.extend(uses.values())

    def _module_binding(
        self, scope: _Scope, name: str, seen: frozenset[tuple[_Scope, str]] = frozenset()
    ) -> tuple[str, bool] | None:
        """The module *name* reads as in *scope* and whether only type-only
        code binds it, or None when it is anything else.

        Flow-insensitive: a name a scope binds by an import and also to
        something else may still be the module, so it is taken for it. *seen*
        holds the ``(scope, name)`` pairs not read as a module: aliases
        already followed, and the targets whose block the use sits in.
        """
        binder = scope.binder(name)
        if binder is None or (binder, name) in seen:
            return None
        if name in binder.modules:
            if binder.is_class and binder.modules[name][1]:
                # A class body that only type-only code binds the name in reads
                # the module's binding at runtime, never an enclosing function's.
                found = self._module_binding(self._module_scope, name, seen)
                if found is not None and not found[1]:
                    return found
            return binder.modules[name]
        if name in binder.others:
            return None
        # ``name = <chain>`` binds the module the chain names, if it names one.
        parts, type_only, through_getattr = binder.aliases[name]
        if through_getattr and binder.binder("getattr") is not None:
            return None  # the file's own ``getattr`` returns anything
        found = self._module_binding(binder, parts[0], seen | {(binder, name)})
        if found is None:
            return None
        module, bound_type_only = found
        for part in parts[1:]:
            if not self._is_submodule(module, part):
                return None
            module = f"{module}.{part}"
        return module, type_only or bound_type_only

    def _record_chain(self, node: ast.Attribute | ast.Call) -> bool:
        """Record *node* for resolution in ``visit_Module`` when it is a chain."""
        parts = _chain_parts(node)
        if parts is not None:
            before_getattr = _before_getattr(node, len(parts))
            self._attribute_chains.append(
                (
                    node.lineno,
                    parts,
                    self._type_only_depth > 0,
                    self._scope,
                    self._shadowed,
                    before_getattr,
                )
            )
        return parts is not None

    def _binding_scope(self, name: str) -> _Scope:
        """The scope a binding of *name* in the code being visited lands in."""
        return self._module_scope if self._scope.declared.get(name) else self._scope

    def _bind_other(self, name: str) -> None:
        self._binding_scope(name).others.add(name)

    def _visit_block(self, targets: Collection[str], nodes: Collection[ast.AST]) -> None:
        """Visit *nodes*, the block in which each name in *targets* holds what
        its loop, ``with``, ``except`` or ``case`` target bound, not a module."""
        outer = self._shadowed
        self._shadowed = outer | {(self._binding_scope(name), name) for name in targets}
        for child in nodes:
            self.visit(child)
        self._shadowed = outer

    def visit_Attribute(self, node: ast.Attribute) -> None:
        if not self._record_chain(node):
            self.generic_visit(node)

    def visit_Assign(self, node: ast.Assign) -> None:
        name = node.targets[0] if len(node.targets) == 1 else None
        parts = _chain_parts(node.value)
        if not isinstance(name, ast.Name) or parts is None:
            self.generic_visit(node)
            return
        scope = self._binding_scope(name.id)
        # Two different chains: which one a use reads depends on the flow.
        if scope.aliases.get(name.id, (parts,))[0] != parts:
            scope.others.add(name.id)
        through_getattr = _before_getattr(node.value, len(parts)) is not None
        scope.aliases[name.id] = (parts, self._type_only_depth > 0, through_getattr)
        self.visit(node.value)

    def visit_Name(self, node: ast.Name) -> None:
        if not isinstance(node.ctx, ast.Load):
            self._bind_other(node.id)

    def visit_NamedExpr(self, node: ast.NamedExpr) -> None:
        self.visit(node.value)
        # In a comprehension, ``:=`` binds in the enclosing scope (PEP 572).
        outer = self._scope
        while self._scope.is_comprehension and self._scope.parent is not None:
            self._scope = self._scope.parent
        self._bind_other(node.target.id)
        self._scope = outer

    def visit_Global(self, node: ast.Global | ast.Nonlocal) -> None:
        self._scope.declared.update(dict.fromkeys(node.names, isinstance(node, ast.Global)))

    visit_Nonlocal = visit_Global

    def visit_For(self, node: ast.For | ast.AsyncFor) -> None:
        self.visit(node.iter)
        self.visit(node.target)
        self._visit_block(_store_names(node.target), node.body)
        for child in node.orelse:
            self.visit(child)

    visit_AsyncFor = visit_For

    def visit_With(self, node: ast.With | ast.AsyncWith) -> None:
        targets: list[str] = []
        for item in node.items:
            self.visit(item.context_expr)
            if item.optional_vars is not None:
                self.visit(item.optional_vars)
                targets += _store_names(item.optional_vars)
        self._visit_block(targets, node.body)

    visit_AsyncWith = visit_With

    def visit_ExceptHandler(self, node: ast.ExceptHandler) -> None:
        if node.type is not None:
            self.visit(node.type)
        if node.name:
            self._bind_other(node.name)
        self._visit_block([node.name] if node.name else [], node.body)

    def visit_match_case(self, node: ast.match_case) -> None:
        captures = _capture_names(node.pattern)
        for name in captures:
            self._bind_other(name)
        self.visit(node.pattern)
        self._visit_block(captures, [*([node.guard] if node.guard else []), *node.body])

    def _visit_in_scope(self, nodes: Collection[ast.AST], scope: _Scope) -> None:
        outer, self._scope = self._scope, scope
        for child in nodes:
            self.visit(child)
        self._scope = outer

    def _visit_function(self, node: ast.FunctionDef | ast.AsyncFunctionDef | ast.Lambda) -> None:
        # Decorators, defaults and annotations run in the enclosing scope;
        # the parameters and the body belong to the function's own.
        args = node.args
        params = [*args.posonlyargs, *args.args, args.vararg, *args.kwonlyargs, args.kwarg]
        outside: list[ast.expr | None] = [*args.defaults, *args.kw_defaults]
        annotations = [param.annotation for param in params if param is not None]
        if not isinstance(node, ast.Lambda):
            self._bind_other(node.name)
            outside += [*node.decorator_list, *getattr(node, "type_params", ())]
            annotations.append(node.returns)
        for expr in outside:
            if expr is not None:
                self.visit(expr)
        for annotation in annotations:
            self._visit_annotation(annotation)
        scope = _Scope(self._scope, others={param.arg for param in params if param is not None})
        self._visit_in_scope(node.body if isinstance(node.body, list) else [node.body], scope)

    visit_FunctionDef = visit_AsyncFunctionDef = visit_Lambda = _visit_function

    def visit_AnnAssign(self, node: ast.AnnAssign) -> None:
        self._visit_annotation(node.annotation)
        self.visit(node.target)
        if node.value is not None:
            self.visit(node.value)

    def _visit_annotation(self, annotation: ast.expr | None) -> None:
        """Visit *annotation*, and each forward reference in it as type-only code."""
        if annotation is None:
            return
        self.visit(annotation)
        self._type_only_depth += 1
        for text, line in _forward_references(annotation):
            try:
                tree = ast.parse(text, mode="eval")
            except (SyntaxError, ValueError, RecursionError, MemoryError):
                continue  # not a type expression; a type checker rejects it too
            ast.increment_lineno(tree, line - 1)
            self._visit_annotation(tree.body)
        self._type_only_depth -= 1

    def visit_ClassDef(self, node: ast.ClassDef) -> None:
        self._bind_other(node.name)
        outside = [*node.decorator_list, *node.bases, *node.keywords]
        for expr in (*outside, *getattr(node, "type_params", ())):
            self.visit(expr)
        self._visit_in_scope(node.body, _Scope(self._scope, is_class=True))

    def _visit_comprehension(
        self, node: ast.ListComp | ast.SetComp | ast.GeneratorExp | ast.DictComp
    ) -> None:
        first, inside = _comprehension_parts(node)
        self.visit(first)
        self._visit_in_scope(inside, _Scope(self._scope, is_comprehension=True))

    visit_ListComp = visit_SetComp = visit_GeneratorExp = visit_DictComp = _visit_comprehension

    def _attribute_records(
        self,
        line: int,
        parts: list[str],
        type_only: bool,
        binding: tuple[str, bool],
        counted: set[str],
        named: set[tuple[str, str]],
    ) -> list[tuple[tuple[str, ...], ImportRecord]]:
        """The imports an attribute chain on a module name amounts to, keyed
        so that repeated uses share one record.

        A module that no import in *counted* names is an import of that
        module, once per import it goes through and name it starts from: a
        runtime use counts only the file's runtime imports, a type-only use
        every import. A private or capitalized name the chain reaches is one
        record per spelling, unless one of the imports counted the same way
        names it (*named* ``(module, name)``); its ``via`` is the module
        itself, whose import is already counted. *binding* is the module the
        chain's first name is bound to.
        """
        bound, bound_type_only = binding
        target, rest = bound, parts[1:]
        # A counted import's module is one too: ``_internal`` is never taken for a submodule.
        while rest and (self._is_submodule(target, rest[0]) or f"{target}.{rest[0]}" in counted):
            target, rest = f"{target}.{rest[0]}", rest[1:]
        via = max(
            (p for p in (*counted, bound) if target == p or target.startswith(f"{p}.")), key=len
        )
        # A name only type-only imports bind is absent at runtime: every use is type-only.
        type_only = type_only or bound_type_only
        found: list[tuple[tuple[str, ...], ImportRecord]] = []
        if target != via:
            record = ImportRecord(self.source_file, line, target, [], type_only=type_only, via=via)
            found.append(((target, via, parts[0]), record))
        name = rest[0] if rest else ""
        if (_is_private(name) or name[:1].isupper()) and (target, name) not in named:
            local = ".".join(parts[: len(parts) - len(rest) + 1])
            record = ImportRecord(
                self.source_file, line, target, [name], [local], type_only=type_only, via=target
            )
            found.append(((target, local), record))
        return found

    def _bind_module(self, name: str, module: str) -> None:
        scope = self._binding_scope(name)
        previous = scope.modules.get(name)
        type_only = self._type_only_depth > 0 and (previous is None or previous[1])
        scope.modules[name] = (module, type_only)

    def visit_Import(self, node: ast.Import) -> None:
        for alias in node.names:
            head = alias.name.split(".", 1)[0]
            self._bind_module(alias.asname or head, alias.name if alias.asname else head)
            if alias.name == "importlib" or alias.name.startswith("importlib."):
                self._importlib_aliases.add(alias.asname or head)
            self.records.append(
                ImportRecord(
                    self.source_file,
                    node.lineno,
                    alias.name,
                    [],
                    local_names=[],
                    type_only=self._type_only_depth > 0,
                )
            )

    def visit_ImportFrom(self, node: ast.ImportFrom) -> None:
        self._tc_aliases.update(_type_checking_aliases(node))
        if not node.level and node.module == "importlib":
            for alias in node.names:
                if alias.name == "import_module":
                    self._import_module_aliases.add(alias.asname or alias.name)
        target = _import_from_target(node, self.file_package)
        type_only = self._type_only_depth > 0
        remaining = []
        for alias in node.names:
            if self._is_submodule(target, alias.name):
                self._bind_module(alias.asname or alias.name, f"{target}.{alias.name}")
                self.records.append(
                    ImportRecord(
                        self.source_file,
                        node.lineno,
                        f"{target}.{alias.name}",
                        [],
                        local_names=[],
                        type_only=type_only,
                    )
                )
            else:
                remaining.append(alias)
                if alias.name != "*":
                    self._bind_other(alias.asname or alias.name)
        if remaining:
            self.records.append(
                ImportRecord(
                    self.source_file,
                    node.lineno,
                    target,
                    [a.name for a in remaining],
                    local_names=[a.asname or a.name for a in remaining],
                    type_only=type_only,
                )
            )

    def visit_Call(self, node: ast.Call) -> None:
        if self._record_chain(node):  # ``getattr(<chain>, "<name>")``
            return
        if self._is_dynamic_import(node.func):
            target = self._dynamic_import_target(node)
            if target is None:
                if self._type_only_depth == 0:
                    self.unresolved.append((node.lineno, ast.unparse(node)))
            else:
                self.records.append(
                    ImportRecord(
                        self.source_file,
                        node.lineno,
                        target,
                        [],
                        local_names=[],
                        type_only=self._type_only_depth > 0,
                    )
                )
        self.generic_visit(node)

    def _is_dynamic_import(self, func: ast.expr) -> bool:
        return (
            isinstance(func, ast.Name)
            and (func.id == "__import__" or func.id in self._import_module_aliases)
        ) or (
            isinstance(func, ast.Attribute)
            and func.attr == "import_module"
            and isinstance(func.value, ast.Name)
            and func.value.id in self._importlib_aliases
        )

    def _dynamic_import_target(self, node: ast.Call) -> str | None:
        """The dotted module a dynamic import names, or None when only a run could tell.

        A relative ``import_module(".x", package="<literal>")`` resolves against
        that package, as ``importlib.util.resolve_name`` does at runtime.
        """
        name = _string_arg(node, 0, "name")
        if name is None:
            return None
        if not name.startswith(".") or not self._is_import_module(node.func):
            return name
        package = _string_arg(node, 1, "package")
        if package is None:
            return None
        try:
            return importlib.util.resolve_name(name, package)
        except ImportError:
            return None

    def _is_import_module(self, func: ast.expr) -> bool:
        return not (isinstance(func, ast.Name) and func.id == "__import__")


def _parse_source(path: Path) -> ast.Module:
    """Parse the ``.py`` file at *path* the way the interpreter reads it.

    The bytes go to ``ast.parse`` undecoded, so a UTF-8 BOM and a PEP 263
    coding line are honored; decoding as UTF-8 first rejects both. Any source
    the interpreter cannot read, undecodable bytes included, raises
    ``SyntaxError``, as does source chained or nested too deeply for the
    parser, which raises RecursionError or MemoryError on its own.
    """
    source = path.read_bytes()
    try:
        return ast.parse(source, filename=str(path))
    except (RecursionError, MemoryError):
        raise SyntaxError("source too complex for the parser") from None


def _scan_failure(exc: Exception) -> str:
    """Why a file could not be scanned, without the absolute path an OSError names."""
    if isinstance(exc, OSError):
        return f"cannot read the file ({exc.strerror or type(exc).__name__})"
    if isinstance(exc, RecursionError):
        return "nested too deeply to scan"
    return str(exc)


def _scan_files(
    module: ModuleInfo,
    scan: Callable[[Path, str, ast.Module], _T],
    parse_errors: list[tuple[Path, str]] | None = None,
) -> list[tuple[Path, _T]]:
    """Parse every ``.py`` file under the module's package and *scan* it.

    *scan* gets the file, the package containing it (the base for its
    relative imports) and its AST. A file that cannot be read, parsed or
    walked (an expression nested past the recursion limit) is skipped — but
    that silently blinds every rule to whatever it would have imported, so
    verification could pass while missing real violations. When
    *parse_errors* is given, each failure is logged and appended as
    ``(path, message)`` so the caller can surface it as its own violation
    (``_check_parse_errors``). A single-file module is that one file.
    """
    single = _module_file(module.package)
    if single is not None:
        root, package, paths = single.parent, module.package.rpartition(".")[0], [single]
    elif (directory := _package_dir(module.package)) is not None:
        root, package, paths = directory, module.package, sorted(directory.rglob("*.py"))
    else:
        return []
    results: list[tuple[Path, _T]] = []
    for path in paths:
        if path.is_dir():
            continue  # a directory named like a module; rglob lists its files too
        try:
            tree = _parse_source(path)
            results.append((path, scan(path, _file_package(root, package, path), tree)))
        except (OSError, SyntaxError, RecursionError) as exc:
            if parse_errors is not None:
                message = _scan_failure(exc)
                logger.warning("skipping unparseable file %s: %s", path, message)
                parse_errors.append((path, message))
    return results


def _collect_imports(
    module: ModuleInfo, parse_errors: list[tuple[Path, str]] | None = None
) -> list[ImportRecord]:
    """Parse every ``.py`` file under the module's package; return imports.

    A file the scan cannot read contributes no imports; see ``_scan_files``
    for *parse_errors*. Within a verify run, a call that asks for no parse
    errors gets the imports the run collected already.
    """
    run = _verify_run.get()
    if run is not None and parse_errors is None and module.package in run.imports:
        return run.imports[module.package]

    def scan(path: Path, package: str, tree: ast.Module) -> list[ImportRecord]:
        collector = _ImportCollector(path, package)
        collector.visit(tree)
        return collector.records

    imports = [
        record for _, records in _scan_files(module, scan, parse_errors) for record in records
    ]
    if run is not None:
        run.imports[module.package] = imports
    return imports


def _check_parse_errors(
    module: ModuleInfo, parse_errors: list[tuple[Path, str]]
) -> list[Violation]:
    """A file that fails to parse must surface as an ERROR, not be silently
    skipped — a syntax/encoding error hides that file's imports from every
    other rule, so verification could pass while blind to real violations."""
    violations: list[Violation] = []
    for path, message in parse_errors:
        # The message is hashed into the baseline fingerprint, so it carries
        # the portable path: an absolute one differs in every checkout.
        location = _portable_path(path, module)
        violations.append(
            Violation(
                rule="parse-error",
                message=f"{location} could not be parsed: {message}",
                module=module.name,
                location=location,
                severity=ViolationSeverity.ERROR,
            )
        )
    return violations


# ---------------------------------------------------------------------------
# Shared helpers
# ---------------------------------------------------------------------------


def _is_private(name: str) -> bool:
    """``_``-prefixed, but not a ``__dunder__`` name such as ``__version__``."""
    return name.startswith("_") and not (name.startswith("__") and name.endswith("__"))


def _owning_module(target: str, all_modules: list[ModuleInfo]) -> ModuleInfo | None:
    """The application module a dotted import path belongs to, if any."""
    best: ModuleInfo | None = None
    for mod in all_modules:
        if target == mod.package or target.startswith(mod.package + "."):
            # Prefer the most specific (longest) package match.
            if best is None or len(mod.package) > len(best.package):
                best = mod
    return best


def _named_by_its_import(
    record: ImportRecord, owner: ModuleInfo, all_modules: list[ModuleInfo]
) -> bool:
    """Whether an attribute record reaches the module its file's import names."""
    return record.via is not None and _owning_module(record.via, all_modules) == owner


def _project_root(module: ModuleInfo) -> Path | None:
    """The directory containing the top-level application package.

    Ratchet-baseline locations must be relative to this directory, not
    absolute — an absolute path like ``/home/alice/proj/...`` never matches
    a teammate's checkout or a CI runner's (``/home/runner/...``), silently
    reopening every grandfathered violation the moment the baseline is
    regenerated on a different machine.

    The module's own package is resolved and walked up, rather than the
    top-level name: for a PEP 420 namespace root the first portion on
    ``sys.path`` may be another installed distribution, not the project.
    """
    root = _module_file(module.package) or _package_dir(module.package)
    if root is None:
        return None
    return root.parents[module.package.count(".")]


def _portable_path(path: Path, module: ModuleInfo) -> str:
    """*path* relative to the application's source root when resolvable."""
    project_root = _project_root(module)
    if project_root is not None:
        try:
            return path.relative_to(project_root).as_posix()
        except ValueError:
            pass
    return str(path)


def _location(record: ImportRecord, module: ModuleInfo) -> str:
    return f"{_portable_path(record.source_file, module)}:{record.line}"


# ---------------------------------------------------------------------------
# Rule implementations
# ---------------------------------------------------------------------------


def _check_no_internal_imports(
    module: ModuleInfo,
    imports: list[ImportRecord],
    all_modules: list[ModuleInfo],
) -> list[Violation]:
    """Rule 1: cannot import another module's private (``_``-prefixed) package."""
    violations: list[Violation] = []
    for record in imports:
        owner = _owning_module(record.target_module, all_modules)
        if owner is None or owner.package == module.package:
            continue
        remainder = record.target_module[len(owner.package) + 1 :]
        # Any ``_``-prefixed segment makes the whole path private, not just
        # the first: ``owner.models._priv`` reaches into a private subpackage
        # exactly as ``owner._internal`` does. An attribute record's path
        # adds only public submodules to the import it goes through, which
        # is checked on its own.
        if record.via is None and any(_is_private(seg) for seg in remainder.split(".")):
            violations.append(
                Violation(
                    rule="no-internal-imports",
                    message=(
                        f"{module.name} imports {record.target_module!r}, reaching into "
                        f"{owner.name}'s private package. Cross-module access must go "
                        f"through {owner.name}'s public API."
                    ),
                    module=module.name,
                    location=_location(record, module),
                )
            )
            continue
        # The imported *names* carry the same convention as the path
        # segments, and the check above never sees them: `from <owner-pkg>
        # import <name>` (including the relative `from . import <name>`
        # spelling from inside the owner's own root __init__) resolves
        # target_module to the owner package itself, and `from
        # <owner-pkg>.models import <name>` resolves it to a public
        # submodule. Either way `<name>` may be the private part.
        private_names = sorted(n for n in record.imported_names if _is_private(n))
        if private_names:
            violations.append(
                _NamesViolation(
                    rule="no-internal-imports",
                    message=(
                        f"{module.name} imports {', '.join(private_names)} from "
                        f"{owner.name}, reaching into {owner.name}'s private package. "
                        f"Cross-module access must go through {owner.name}'s public API."
                    ),
                    module=module.name,
                    location=_location(record, module),
                    names=tuple(private_names),
                    # 0.13.2 took a ``__dunder__`` name for a private one.
                    importable=tuple(sorted(n for n in record.imported_names if n[:1] == "_")),
                )
            )
    return violations


class _NameUsageCollector(ast.NodeVisitor):
    """Separate names used in *runtime* positions from those in annotations.

    A name appearing only in a type annotation (``x: PaymentStatus``) — or
    imported but unused — is a *type* import. A name loaded at runtime (raised,
    compared, instantiated, ``Status.PAID``) is a runtime value. Rule 4 should
    flag the former and leave the latter alone.
    """

    def __init__(self, package: str = "", run: _Run | None = None) -> None:
        self.runtime_names: set[str] = set()
        self._tc_aliases: set[str] = {"TYPE_CHECKING"}
        # The file's package and the app's files read so far (see ``_Names``).
        self._package, self._run = package, _Run() if run is None else run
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
        self._tc_aliases.update(_type_checking_aliases(node))

    def visit_If(self, node: ast.If) -> None:
        # Code inside ``if TYPE_CHECKING:`` never executes, so names
        # referenced there are NOT runtime uses — counting them would let an
        # unrelated guarded reference exempt a real annotation-only import
        # from rule 4. The else-branch is runtime code.
        if _is_type_checking(node.test, self._tc_aliases):
            for child in node.orelse:
                self.visit(child)
            return
        self.generic_visit(node)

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
        unquoted = _unquoted(annotation)
        postponed = self._postponed or unquoted is not annotation
        scope = namespace if postponed else self._scope
        called, markers, refused = (
            _parameter_markers(unquoted, default, self._names, scope, self._scope)
            if parameter and scope is not None
            else (unquoted, [], False)
        )
        if refused:
            return
        for node in ast.walk(unquoted):
            for item in (_annotated_items(node) or [])[1:]:
                self.visit(item)
        if (
            parameter
            and scope is not None
            and (
                found := _shortcut_called_type(
                    called, markers, default, self._names, scope, self._scope
                )
            )
        ):
            self.visit(found)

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

    def visit_Name(self, node: ast.Name) -> None:
        if isinstance(node.ctx, ast.Load):
            self.runtime_names.add(node.id)

    def visit_Attribute(self, node: ast.Attribute | ast.Call) -> None:
        # ``models.Item`` too, the local name of an attribute record.
        parts = _chain_parts(node)
        if parts is not None and (isinstance(node, ast.Call) or isinstance(node.ctx, ast.Load)):
            self.runtime_names.add(".".join(parts))
        self.generic_visit(node)

    visit_Call = visit_Attribute  # ``getattr(models, "Item")``


def _runtime_loaded_names_by_file(module: ModuleInfo) -> dict[Path, set[str]]:
    """Names each file in the module loads at runtime, outside type-annotation
    positions — keyed per file, not aggregated across the whole module.

    Rule 4 must check a candidate import against runtime usage in the *same
    file* that imports it. Aggregating across the module would let an unrelated
    file's runtime use of a same-named local binding falsely exempt a real
    annotation-only import elsewhere in the module.
    """

    run = _verify_run.get() or _Run()

    def scan(_path: Path, package: str, tree: ast.Module) -> set[str]:
        # Fresh collector per file: TYPE_CHECKING aliases are file-scoped.
        collector = _NameUsageCollector(package, run)
        collector.visit(tree)
        return collector.runtime_names

    return dict(_scan_files(module, scan))


def _check_uses_contracts_module(
    module: ModuleInfo,
    imports: list[ImportRecord],
    all_modules: list[ModuleInfo],
    contracts_module: str = CONTRACTS_MODULE,
) -> list[Violation]:
    """Rule 4: cross-module *type* imports must come from the contracts module.

    The "is it a type?" heuristic is an uppercase leading character, but that
    alone wrongly flags runtime classes/enums/exceptions (``PaymentError``,
    ``PaymentStatus``) imported from a legitimate dependency. So a candidate is
    only flagged when it is NOT used at runtime in this module — i.e. it appears
    only in annotations, or is imported but unused. A name raised, compared, or
    instantiated is a runtime value, not a shared type, and is left alone.

    Runtime usage is matched against the *locally-bound* name (``asname or
    name``) so aliased imports are classified by the name the file actually
    uses. Wildcard imports cannot be resolved to specific names, so the
    ``import *`` itself is flagged.
    """
    violations: list[Violation] = []
    # Computed lazily on first candidate, keyed per file (not aggregated
    # across the module) so runtime usage is checked against the file that
    # actually imports the candidate.
    names_by_file: dict[Path, set[str]] | None = None
    for record in imports:
        owner = _owning_module(record.target_module, all_modules)
        if owner is None or owner.package == module.package or owner.name == contracts_module:
            continue
        if "*" in record.imported_names:
            violations.append(
                Violation(
                    rule="use-contracts",
                    message=(
                        f"{module.name} imports * from {owner.name}. Wildcard "
                        f"cross-module imports hide which names are shared — import "
                        f"explicitly, with shared types coming from the "
                        f"{contracts_module!r} module."
                    ),
                    module=module.name,
                    location=_location(record, module),
                )
            )
            continue
        pairs = (
            list(zip(record.imported_names, record.local_names, strict=True))
            if len(record.local_names) == len(record.imported_names)
            else [(n, n) for n in record.imported_names]
        )
        candidates = [(orig, local) for orig, local in pairs if orig[:1].isupper()]
        if not candidates:
            continue
        if names_by_file is None:
            names_by_file = _runtime_loaded_names_by_file(module)
        runtime_names = names_by_file.get(record.source_file, set())
        type_names = [orig for orig, local in candidates if local not in runtime_names]
        if type_names:
            violations.append(
                _NamesViolation(
                    rule="use-contracts",
                    message=(
                        f"{module.name} imports type(s) {', '.join(type_names)} from "
                        f"{owner.name}. Shared types must live in the "
                        f"{contracts_module!r} module so modules depend on contracts, "
                        f"not each other's internals."
                    ),
                    module=module.name,
                    location=_location(record, module),
                    names=tuple(type_names),
                    importable=tuple(orig for orig, _ in candidates),
                )
            )
    return violations


def _check_declared_dependencies(
    module: ModuleInfo,
    imports: list[ImportRecord],
    all_modules: list[ModuleInfo],
    contracts_module: str = CONTRACTS_MODULE,
) -> list[Violation]:
    """Rule 3: imports must match the manifest's declared_dependencies.

    The rule only applies when the manifest *declared* the field. The separate
    ``dependencies_declared`` flag keeps the public dependency tuple iterable
    while preserving omitted versus explicit-empty semantics.

    The violation message deliberately does NOT embed the module's current
    declared_dependencies list: the ratchet baseline hashes the message, so
    embedding module-wide state would reopen every grandfathered rule-3
    violation whenever any one dependency is added.
    """
    from modulith.manifest import get_manifest

    manifest = get_manifest(module.package)
    if manifest is None or not manifest.dependencies_declared:
        return []

    allowed = set(manifest.declared_dependencies) | {contracts_module}
    violations: list[Violation] = []
    for record in imports:
        owner = _owning_module(record.target_module, all_modules)
        if (
            owner is None
            or owner.package == module.package
            or _named_by_its_import(record, owner, all_modules)
        ):
            continue
        if owner.name not in allowed:
            violations.append(
                Violation(
                    rule="undeclared-dependency",
                    message=(
                        f"{module.name} imports from {owner.name}, which is not in its "
                        f"declared_dependencies. Add {owner.name!r} to the manifest or "
                        f"remove the import."
                    ),
                    module=module.name,
                    location=_location(record, module),
                )
            )
    return violations


def _check_own_process_imports(
    module: ModuleInfo,
    imports: list[ImportRecord],
    all_modules: list[ModuleInfo],
    own_process: frozenset[str],
) -> list[Violation]:
    """Rule 7: no runtime import of a module that runs in a process of its own.

    Importing it loads its code, and whatever that code does at import time,
    into the importer's process as well, which is what ``own_process`` keeps
    apart. A warning, since the process topology still works; type-only
    imports load nothing and are not flagged.
    """
    violations: list[Violation] = []
    for record in imports:
        owner = _owning_module(record.target_module, all_modules)
        if (
            record.type_only
            or owner is None
            or owner.package == module.package
            or owner.name not in own_process
            or _named_by_its_import(record, owner, all_modules)
        ):
            continue
        violations.append(
            Violation(
                rule="own-process-import",
                message=(
                    f"{module.name} imports {record.target_module!r}, but {owner.name} runs "
                    f"in a process of its own (own_process): the import loads "
                    f"{owner.name}'s code into {module.name}'s process too. Share the "
                    f"events through the contracts module instead."
                ),
                module=module.name,
                severity=ViolationSeverity.WARNING,
                location=_location(record, module),
            )
        )
    return violations


# ---------------------------------------------------------------------------
# Rule 5: data ownership (best-effort)
# ---------------------------------------------------------------------------


_SQLALCHEMY_TABLE_SYMBOLS = frozenset({"Table", "ForeignKey", "ForeignKeyConstraint"})
_SQLALCHEMY_TABLE_MODULES = frozenset({"schema", "sql"})


def _dotted_ast_name(node: ast.expr) -> list[str] | None:
    if isinstance(node, ast.Name):
        return [node.id]
    if isinstance(node, ast.Attribute):
        prefix = _dotted_ast_name(node.value)
        return [*prefix, node.attr] if prefix is not None else None
    return None


def _chain_parts(node: ast.expr) -> list[str] | None:
    """Like ``_dotted_ast_name``, reading ``getattr(a.b, "c")`` with a literal name as ``a.b.c``."""
    if isinstance(node, ast.Attribute):
        prefix = _chain_parts(node.value)
        return [*prefix, node.attr] if prefix is not None else None
    if (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "getattr"
        and len(node.args) == 2
        and not node.keywords
        and isinstance(name := node.args[1], ast.Constant)
        and isinstance(name.value, str)
        and name.value.isidentifier()
    ):
        prefix = _chain_parts(node.args[0])
        return [*prefix, name.value] if prefix is not None else None
    return _dotted_ast_name(node)


def _before_getattr(node: ast.expr, length: int) -> int | None:
    """How many of the *length* names of chain *node* (see ``_chain_parts``)
    name the object of its innermost ``getattr`` call, or None without one."""
    found = None
    while isinstance(node, ast.Attribute | ast.Call):
        length -= 1
        if isinstance(node, ast.Call):
            node, found = node.args[0], length
        else:
            node = node.value
    return found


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


@dataclass(eq=False)
class _Run:
    """What one verify run reads of the app's files for rule 4: each file a
    name is followed into, by module (see ``_Names``), shared by every module
    the run checks, and the source file of each module asked for; how many
    files the read under way is inside, whether one went past
    ``_FOLLOW_LIMIT``, and how many the file of the last ``(names, binder,
    name)`` answer was reached inside (``reached``, see ``at``); the imports
    a model base is followed through (see ``_Names._holds_model``), each
    with the read it started in; and, for the answers the files keep (see
    ``recall``),
    the reads under way, numbered as they start (``frame`` is the innermost),
    the first of them the read at hand met an answer of (``low``), whether it
    met the cut (``met_cut``) and the deepest it went (``high``). Also the
    imports collected of each module and the directories found of each
    package, which every rule asks for."""

    imports: dict[str, list[ImportRecord]] = field(default_factory=dict)
    portions: dict[str, list[Path]] = field(default_factory=dict)
    files: dict[str, _Names | None] = field(default_factory=dict)
    paths: dict[str, Path | None] = field(default_factory=dict)
    depth: int = 0
    cut: bool = False
    reached: int = 0
    following: dict[tuple[_Names, _Scope, str, int], int] = field(default_factory=dict)
    frames: int = 0
    frame: int = 0
    low: int = sys.maxsize
    met_cut: bool = False
    high: int = 0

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


# The run ``collect_violations`` has under way, or None.
_verify_run: ContextVar[_Run | None] = ContextVar("_verify_run", default=None)


# An event of a module's code (see ``_Names._events``).
_Event = tuple[int, str, str, str, bool | None]


def _prefixes(module: str) -> list[str]:
    """*module* and each package holding it, outermost first: what importing it loads."""
    parts = module.split(".")
    return [".".join(parts[:end]) for end in range(1, len(parts) + 1)]


def _import_from_target(node: ast.ImportFrom, package: str) -> str:
    """The module *node* (``from <module> import ...``) imports from, a
    relative one resolved against *package*, the importing file's."""
    if not node.level:
        return node.module or ""
    base_parts = package.split(".")
    if node.level > 1:
        base_parts = base_parts[: -(node.level - 1)]
    base = ".".join(base_parts)
    return f"{base}.{node.module}" if node.module else base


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
        self.module = self._scope = _Scope(None)
        self.scopes: dict[ast.AST, _Scope] = {tree: self.module}
        # (scope, name) of each name a scope binds other than by its own ``class`` or import statements
        self.not_classes: set[tuple[_Scope, str]] = set()
        # how often the module's own code (not a function's ``global``) binds each name
        self.module_bindings: Counter[str] = Counter()
        self.module_calls: dict[str, list[ast.Call]] = {}  # each ``name = <call>`` of the module's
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
        parts = _dotted_ast_name(node)
        found = self._lookup(parts, scope) if parts else None
        return found if isinstance(found, str) else None

    def calls(
        self, node: ast.expr | None, scope: _Scope
    ) -> tuple[list[tuple[ast.Call, _Names, _Scope]], bool, int]:
        """The calls *node* may hold in *scope*, each with the names and scope
        its own names resolve in, whether it surely holds the one, and how
        many files deep their file is (see ``_Run.at``): a call is itself; a
        name a module binds by ``name = <call>`` (chained or annotated too),
        read as ``name`` or as an attribute of the module, holds each call it
        is so assigned (FastAPI reads such a name in ``Annotated`` as its
        value), surely when that module's own code binds it nowhere else."""
        if isinstance(node, ast.Call):
            return [(node, self, scope)], True, self.run.depth
        parts = None if node is None else _dotted_ast_name(node)
        found = self._lookup(parts, scope) if parts else None
        if not isinstance(found, tuple) or found[1] is not found[0].module:
            return [], False, 0
        names, _, name = found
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

    def is_class_shortcut(self, node: ast.expr | None, scope: _Scope) -> bool:
        """Whether *node* surely holds, in *scope*, FastAPI's ``Depends()`` or
        ``Security()`` with no dependency (or ``None``), which makes FastAPI
        call the parameter's annotated class."""
        found, sure, _ = self.calls(node, scope)
        if not sure or not self.may_be(node, scope, _CLASS_SHORTCUTS):
            return False
        call = found[0][0]
        given = [*call.args[:1], *(k.value for k in call.keywords if k.arg == "dependency")]
        return all(isinstance(value, ast.Constant) and value.value is None for value in given)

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
        binder = scope.binder(parts[0])
        if self._globals and self._rebinds(scope, parts[0]):
            return None
        if not kept and parts[0] in self._maybe_deleted and binder in (None, self.module):
            return None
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
        if number is None and self._may_load and self._path(module) is not None:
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
        exists = self.module_name == self.package and self._path(submodule) is not None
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
            if (path := self._path(module)) is not None:
                package = module if path.name == "__init__.py" else module.rpartition(".")[0]
                try:
                    files[module] = _Names(_parse_source(path), package, self.run, module)
                except (OSError, SyntaxError, ValueError, RecursionError):
                    pass  # an unreadable file: nothing is followed into it
        return files[module]

    def _path(self, module: str) -> Path | None:
        """The source file of the app's *module*, or None (see ``_Run``)."""
        paths = self.run.paths
        if module not in paths:
            path = _module_file(module)
            if path is None and (directory := _find_package_dir(module)) is not None:
                path = directory / "__init__.py"
            paths[module] = path if path is not None and path.is_file() else None
        return paths[module]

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
        parts = _dotted_ast_name(base.value if isinstance(base, ast.Subscript) else base)
        found = self._lookup(parts, scope) if parts else None
        if not isinstance(found, tuple):
            return found in _MODEL_BASES
        names, binder, name = found
        now = names is self and self._runs_with(scope, binder)
        return names._holds_model(binder, name, number if now else None, self.run.reached)

    def holds_model(self, node: ast.expr, scope: _Scope) -> bool:
        """Whether the dotted name *node* holds a pydantic model in *scope*
        once the module ran (see ``_holds_model``)."""
        parts = _dotted_ast_name(node)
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
        start = scope = scope or self._scope
        while (declared := scope.declared.get(name)) is not None and scope.parent is not None:
            scope = self.module if declared else scope.parent  # ``global`` or ``nonlocal``
            while scope.is_class and scope.parent is not None:
                scope = scope.parent
        if scope is self.module and not self._runs_with(start, scope):
            # A function's ``global`` binding runs only once it is called, after
            # the module ran (see ``_rebinds``).
            self._globals.add((start, name))
            return scope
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
        for name in _capture_names(node.pattern):
            self._bind(name)
        self.generic_visit(node)

    def visit_Assign(self, node: ast.Assign | ast.AnnAssign) -> None:
        targets = node.targets if isinstance(node, ast.Assign) else [node.target]
        if self._scope is self.module and isinstance(node.value, ast.Call):
            for target in targets:
                if isinstance(target, ast.Name):
                    self.module_calls.setdefault(target.id, []).append(node.value)
        self.generic_visit(node)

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
        if not _is_type_checking(node.test, self._tc_aliases):
            self.generic_visit(node)
            return
        self.visit(node.test)
        outer, self._type_checking = self._type_checking, True
        for child in node.body:
            self.visit(child)
        self._type_checking = outer
        for child in node.orelse:
            self.visit(child)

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
        parts = _dotted_ast_name(node.func) or [""]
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
            self._bind(alias.asname or head, alias.name if alias.asname else head)

    def visit_ImportFrom(self, node: ast.ImportFrom) -> None:
        self._tc_aliases.update(_type_checking_aliases(node))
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
                self._bind(alias.asname or alias.name, target, event=not same)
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


def _passes_false(call: ast.Call, keyword: str) -> bool:
    """Whether *call* passes ``keyword=False``."""
    return any(
        k.arg == keyword and isinstance(k.value, ast.Constant) and k.value.value is False
        for k in call.keywords
    )


def _forward_references(annotation: ast.expr) -> list[tuple[str, int]]:
    """``(text, line)`` of each string literal in *annotation* a type checker
    reads as a type: not the values of ``Literal[...]`` nor the metadata of
    ``Annotated[...]``."""
    if isinstance(annotation, ast.Constant):
        value = annotation.value
        return [(value, annotation.lineno)] if isinstance(value, str) else []
    children: list[ast.expr] = [
        c for c in ast.iter_child_nodes(annotation) if isinstance(c, ast.expr)
    ]
    if isinstance(annotation, ast.Subscript):
        name = (_dotted_ast_name(annotation.value) or [""])[-1]
        items = annotation.slice
        arguments = items.elts if isinstance(items, ast.Tuple) else [items]
        children = [] if name == "Literal" else arguments[:1] if name == "Annotated" else arguments
    return [text for child in children for text in _forward_references(child)]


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


def _annotated_items(node: ast.AST) -> list[ast.expr] | None:
    """The items of ``Annotated[T, *metadata]``, ``T`` first, or None for any other node."""
    if (
        isinstance(node, ast.Subscript)
        and isinstance(node.slice, ast.Tuple)
        and node.slice.elts
        and (_dotted_ast_name(node.value) or [""])[-1] == "Annotated"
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
    name = (_dotted_ast_name(node.value) or [""])[-1]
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
        if (items := _annotated_items(called)) is not None:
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
) -> ast.expr | None:
    """The class FastAPI calls for a parameter of a route it accepts, whose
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
    if not (
        names.is_class_shortcut(markers[-1], scope)
        if markers
        else names.is_class_shortcut(default, default_scope)
    ):
        return None
    if isinstance(called, ast.BinOp) or _union_members(called) is not None:
        return None
    if isinstance(called, ast.Subscript):
        return called.value if names.holds_model(called.value, scope) else None
    if markers and names.may_be(default, default_scope, (*_PARAMETER_MARKERS, *_FIELD_INFOS)):
        return called if names.holds_model(called, scope) else None
    return called


def _unquoted(annotation: ast.expr) -> ast.expr:
    """The expression an annotation quoted as a whole holds, quotes in quotes
    too, as FastAPI resolves it; any other annotation as it is."""
    while isinstance(annotation, ast.Constant) and isinstance(annotation.value, str):
        try:
            annotation = ast.parse(annotation.value, mode="eval").body
        except (SyntaxError, ValueError, RecursionError, MemoryError):
            break  # not a type expression; FastAPI cannot resolve it either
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


def _literal_strings(node: ast.expr | None) -> list[str]:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return [node.value]
    if isinstance(node, ast.List | ast.Tuple | ast.Set):
        return [value for element in node.elts for value in _literal_strings(element)]
    return []


class _TableRefCollector(ast.NodeVisitor):
    def __init__(self) -> None:
        self.refs: list[tuple[str, int, str]] = []
        self.module_aliases: dict[str, str] = {}
        self.symbol_aliases: dict[str, str] = {}

    def visit_Import(self, node: ast.Import) -> None:
        for alias in node.names:
            if alias.name == "sqlalchemy" or alias.name.startswith("sqlalchemy."):
                local_name = alias.asname or alias.name.split(".", 1)[0]
                imported_module = alias.name if alias.asname else "sqlalchemy"
                self.module_aliases[local_name] = imported_module

    def visit_ImportFrom(self, node: ast.ImportFrom) -> None:
        if (
            node.level
            or not node.module
            or not (node.module == "sqlalchemy" or node.module.startswith("sqlalchemy."))
        ):
            return
        for alias in node.names:
            if alias.name in _SQLALCHEMY_TABLE_SYMBOLS:
                self.symbol_aliases[alias.asname or alias.name] = alias.name
            elif node.module == "sqlalchemy" and alias.name in _SQLALCHEMY_TABLE_MODULES:
                self.module_aliases[alias.asname or alias.name] = f"sqlalchemy.{alias.name}"

    def _resolved_symbol(self, node: ast.expr) -> str | None:
        parts = _dotted_ast_name(node)
        if not parts:
            return None
        if len(parts) == 1:
            return self.symbol_aliases.get(parts[0])
        imported_module = self.module_aliases.get(parts[0])
        if imported_module is None:
            return None
        resolved = ".".join((imported_module, *parts[1:]))
        symbol = resolved.rsplit(".", 1)[-1]
        return symbol if symbol in _SQLALCHEMY_TABLE_SYMBOLS else None

    @staticmethod
    def _argument(node: ast.Call, index: int, keyword: str) -> ast.expr | None:
        if len(node.args) > index:
            return node.args[index]
        return next((item.value for item in node.keywords if item.arg == keyword), None)

    def _append(self, table: str, node: ast.Call | ast.Assign | ast.AnnAssign, kind: str) -> None:
        self.refs.append((table, node.lineno, kind))

    def visit_Call(self, node: ast.Call) -> None:
        symbol = self._resolved_symbol(node.func)
        if symbol == "Table":
            for table in _literal_strings(self._argument(node, 0, "name")):
                self._append(table, node, "define")
        elif symbol == "ForeignKey":
            for target in _literal_strings(self._argument(node, 0, "column")):
                parts = target.split(".")
                if len(parts) >= 2:
                    self._append(parts[-2], node, "reference")
        elif symbol == "ForeignKeyConstraint":
            for target in _literal_strings(self._argument(node, 1, "refcolumns")):
                parts = target.split(".")
                if len(parts) >= 2:
                    self._append(parts[-2], node, "reference")
        self.generic_visit(node)

    def visit_Assign(self, node: ast.Assign) -> None:
        if any(
            isinstance(target, ast.Name) and target.id == "__tablename__" for target in node.targets
        ):
            for table in _literal_strings(node.value):
                self._append(table, node, "define")
        self.generic_visit(node)

    def visit_AnnAssign(self, node: ast.AnnAssign) -> None:
        if isinstance(node.target, ast.Name) and node.target.id == "__tablename__":
            for table in _literal_strings(node.value):
                self._append(table, node, "define")
        self.generic_visit(node)


def _table_refs_from_tree(tree: ast.Module) -> list[tuple[str, int, str]]:
    """Return table references as ``(name, line, kind)`` without importing source."""
    collector = _TableRefCollector()
    collector.visit(tree)
    return collector.refs


def _collect_table_refs(module: ModuleInfo) -> list[tuple[str, str, str]]:
    """Return best-effort SQLAlchemy references as ``(name, location, kind)`` tuples."""

    def scan(_path: Path, _package: str, tree: ast.Module) -> list[tuple[str, int, str]]:
        return _table_refs_from_tree(tree)

    refs: list[tuple[str, str, str]] = []
    for path, file_refs in _scan_files(module, scan):
        portable_path: str | None = None
        for table, line, kind in file_refs:
            if portable_path is None:
                portable_path = _portable_path(path, module)
            refs.append((table, f"{portable_path}:{line}", kind))
    return refs


def _table_owners(all_modules: list[ModuleInfo]) -> dict[str, set[str]]:
    """Table name -> set of module names declaring ownership via manifest.

    Two manifests claiming the same table is a manifest-authoring conflict
    that must be surfaced, not silently resolved last-write-wins — hence a
    *set* of claimants per table rather than a single owner.
    """
    from modulith.manifest import all_manifests

    owners_of: dict[str, set[str]] = {}
    pkg_to_name = {m.package: m.name for m in all_modules}
    for pkg, manifest in all_manifests().items():
        owner_name = pkg_to_name.get(pkg, pkg.rsplit(".", 1)[-1])
        for table in manifest.owns_tables:
            owners_of.setdefault(table, set()).add(owner_name)
    return owners_of


def _check_data_ownership(
    module: ModuleInfo,
    all_modules: list[ModuleInfo],
) -> list[Violation]:
    """Rule 5: flag references to tables owned by another module (warning).

    A module that co-declared ownership of a conflicted table is never
    flagged for referencing it; the conflict itself is reported instead.

    A module that declares a non-empty ``owns_tables`` is also held to it: any
    table it *defines* but does not list is flagged, so the manifest stays a
    complete inventory of the module's data. Modules with an empty
    ``owns_tables`` opted out and get no such warning.
    """
    from modulith.manifest import get_manifest

    owners_of = _table_owners(all_modules)
    if not owners_of:
        # No manifest anywhere declares owns_tables, so neither check can fire.
        return []

    violations: list[Violation] = []
    for table, claimants in sorted(owners_of.items()):
        if len(claimants) > 1 and module.name in claimants:
            names = ", ".join(sorted(claimants))
            violations.append(
                Violation(
                    rule="data-ownership",
                    message=(
                        f"table {table!r} is declared in owns_tables by multiple "
                        f"modules: {names}. Exactly one module may own a table — "
                        f"resolve the manifest conflict."
                    ),
                    module=module.name,
                    severity=ViolationSeverity.WARNING,
                )
            )

    manifest = get_manifest(module.package)
    declared: frozenset[str] = (
        frozenset(manifest.owns_tables) if manifest is not None else frozenset()
    )

    for table, location, kind in _collect_table_refs(module):
        if declared and kind == "define" and table not in declared:
            violations.append(
                Violation(
                    rule="data-ownership",
                    message=(
                        f"{module.name} defines table {table!r} but does not declare it "
                        f"in owns_tables. Declare it or move it to its owning module."
                    ),
                    module=module.name,
                    severity=ViolationSeverity.WARNING,
                    location=location,
                )
            )
        owners = owners_of.get(table)
        if owners is None or module.name in owners:
            continue
        owner_text = " and ".join(sorted(owners))
        if kind == "define":
            message = (
                f"{module.name} defines table {table!r}, which is already owned by "
                f"{owner_text}'s manifest. Rename or remove the duplicate definition, "
                f"or coordinate ownership between the modules."
            )
        else:
            message = (
                f"{module.name} references table {table!r}, owned by {owner_text}. "
                f"Access another module's data through its events or public API "
                f"(best-effort static check)."
            )
        violations.append(
            Violation(
                rule="data-ownership",
                message=message,
                module=module.name,
                severity=ViolationSeverity.WARNING,
                location=location,
            )
        )
    return violations


# ---------------------------------------------------------------------------
# Rule 6: contracts is an import sink
# ---------------------------------------------------------------------------


def _check_contracts_is_sink(
    module: ModuleInfo,
    imports: list[ImportRecord],
    all_modules: list[ModuleInfo],
    contracts_module: str = CONTRACTS_MODULE,
) -> list[Violation]:
    """Rule 6: the contracts module may not import from application modules.

    SPEC 5.3 treats contracts as a sink: everyone may import from it; it
    may not import from any module. None of rules 1/3/4 covers the reverse
    direction (their heuristics gate on privacy, manifests, and type-shaped
    names), so an ordinary runtime import from e.g. ``orders`` into
    contracts would go undetected. This rule flags ANY
    import — runtime or type-only — whose owner is another application
    module when the module under check IS the contracts module.
    """
    if module.name != contracts_module:
        return []
    violations: list[Violation] = []
    for record in imports:
        owner = _owning_module(record.target_module, all_modules)
        if (
            owner is None
            or owner.package == module.package
            or _named_by_its_import(record, owner, all_modules)
        ):
            continue
        violations.append(
            Violation(
                rule="contracts-is-sink",
                message=(
                    f"{contracts_module} imports from {owner.name}. The contracts "
                    f"module is a dependency sink: any module may import from it, "
                    f"but it may not import from application modules — move the "
                    f"shared code into {contracts_module!r} or invert the dependency."
                ),
                module=module.name,
                location=_location(record, module),
            )
        )
    return violations


# ---------------------------------------------------------------------------
# Cycle detection (Rule 2) — Tarjan's strongly connected components
# ---------------------------------------------------------------------------


def collect_violations(
    modules: list[ModuleInfo], plugin_manager: pluggy.PluginManager
) -> list[Violation]:
    """Every boundary violation: all plugins' per-module rules plus cycle detection.

    The single collection point for ``modulith verify``, ``modulith doctor`` and
    the strict_boundaries bootstrap. Violations of a rule named in
    ``[tool.modulith.verify].disabled_rules`` are dropped here, whichever plugin
    emitted them; ``parse-error`` is never dropped. A contracts module that
    discovery skips (see ``_undiscovered_contracts``) is checked with the rest.
    The modules share one ``_Run``, so a file rule 4 follows is read once, and
    cycle detection reads no file again.
    """
    contracts = _undiscovered_contracts(modules)
    if contracts is not None:
        modules = [*modules, contracts]
    violations: list[Violation] = []
    token = _verify_run.set(_Run())
    try:
        for module in modules:
            for result in plugin_manager.hook.modulith_verify_module(
                module=module, all_modules=modules
            ):
                violations.extend(result)
        violations.extend(detect_cycles(modules))
    finally:
        _verify_run.reset(token)
    disabled = _disabled_rules_from_config() - {"parse-error"}
    return [v for v in violations if v.rule not in disabled]


def _undiscovered_contracts(modules: list[ModuleInfo]) -> ModuleInfo | None:
    """The contracts module when discovery skipped it, or None.

    Discovery makes modules of packages only, but contracts may also be a
    single ``contracts.py`` or a directory without ``__init__.py``, shapes
    ``modulith extract`` copies. Left out, the sink rule and cycle detection
    never see what such contracts import.
    """
    name = _configured_contracts_module()
    parents = {m.package.rpartition(".")[0] for m in modules}
    if len(parents) != 1 or "" in parents or any(m.name == name for m in modules):
        return None
    package = f"{parents.pop()}.{name}"
    if _module_file(package) is None and _find_package_dir(package) is None:
        return None
    return ModuleInfo(name=name, package=package)


def detect_cycles(all_modules: list[ModuleInfo]) -> list[Violation]:
    """Find cyclic dependencies in the module graph (one Violation per cycle)."""
    names = {m.name for m in all_modules}
    graph: dict[str, set[str]] = {m.name: set() for m in all_modules}
    for mod in all_modules:
        for record in _collect_imports(mod):
            if record.type_only:
                # TYPE_CHECKING-guarded imports impose no runtime dependency
                # and are the sanctioned way to break a runtime cycle — no
                # graph edge (they ARE still checked by rules 1, 3, 4).
                continue
            owner = _owning_module(record.target_module, all_modules)
            if owner is not None and owner.name != mod.name and owner.name in names:
                graph[mod.name].add(owner.name)

    sccs = _tarjan_scc(graph)
    violations: list[Violation] = []
    for scc in sccs:
        if len(scc) > 1:
            members = ", ".join(sorted(scc))
            violations.append(
                Violation(
                    rule="no-cyclic-dependency",
                    message=(
                        f"cyclic dependency among modules: {members}. The module "
                        f"dependency graph must be acyclic — break the cycle by moving "
                        f"shared types to contracts or inverting a dependency via events."
                    ),
                    module=sorted(scc)[0],
                )
            )
    return violations


def _tarjan_scc(graph: dict[str, set[str]]) -> list[set[str]]:
    """Tarjan's SCC algorithm (iterative to avoid recursion limits)."""
    index_counter = 0
    indices: dict[str, int] = {}
    lowlink: dict[str, int] = {}
    on_stack: set[str] = set()
    stack: list[str] = []
    result: list[set[str]] = []

    for start in graph:
        if start in indices:
            continue
        # work stack of (node, iterator over successors)
        work: list[tuple[str, list[str]]] = [(start, sorted(graph[start]))]
        indices[start] = lowlink[start] = index_counter
        index_counter += 1
        stack.append(start)
        on_stack.add(start)

        while work:
            node, successors = work[-1]
            progressed = False
            while successors:
                succ = successors.pop(0)
                if succ not in indices:
                    indices[succ] = lowlink[succ] = index_counter
                    index_counter += 1
                    stack.append(succ)
                    on_stack.add(succ)
                    work.append((succ, sorted(graph[succ])))
                    progressed = True
                    break
                if succ in on_stack:
                    lowlink[node] = min(lowlink[node], indices[succ])
            if progressed:
                continue
            # all successors processed — finalize this node
            work.pop()
            if work:
                parent = work[-1][0]
                lowlink[parent] = min(lowlink[parent], lowlink[node])
            if lowlink[node] == indices[node]:
                component: set[str] = set()
                while True:
                    w = stack.pop()
                    on_stack.discard(w)
                    component.add(w)
                    if w == node:
                        break
                result.append(component)
    return result


# ---------------------------------------------------------------------------
# Ratcheting: baseline file management
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class BaselineEntry:
    """A grandfathered violation, identified by a stable hash."""

    rule: str
    module: str
    location: str  # source file only — line stripped, see _normalize_location
    message_hash: str  # first 8 chars of sha256(message)


def _normalize_location(location: str | None) -> str:
    """Reduce a ``file:line`` location to just the file.

    The exact line is presentation metadata, not identity: any unrelated
    edit above a grandfathered violation shifts its line, and a line-exact
    fingerprint would resurrect it as a "new" failing violation.
    Identity therefore uses the file path only.
    """
    if not location:
        return ""
    head, sep, tail = location.rpartition(":")
    if sep and tail.isdigit():
        return head
    return location


def _entry_for(violation: Violation) -> BaselineEntry:
    digest = hashlib.sha256(violation.message.encode("utf-8")).hexdigest()[:8]
    return BaselineEntry(
        rule=violation.rule,
        module=violation.module,
        location=_normalize_location(violation.location),
        message_hash=digest,
    )


# Names an import can lose and still match its baseline entry: each one doubles
# the longer lists to try.
_WIDER_NAMES_LIMIT = 10


def _wider_entries(violation: Violation) -> Iterator[BaselineEntry]:
    """The entries *violation* had if its import broke the rule for more of its
    names: the one an older modulith recorded, or this one before a name was put
    to use at runtime."""
    if not isinstance(violation, _NamesViolation):
        return
    spared = [name for name in violation.importable if name not in violation.names]
    if len(spared) > _WIDER_NAMES_LIMIT:
        return
    listed = f" {', '.join(violation.names)} from "
    for count in range(1, len(spared) + 1):
        for more in itertools.combinations(spared, count):
            wider = [n for n in violation.importable if n in violation.names or n in more]
            message = violation.message.replace(listed, f" {', '.join(wider)} from ", 1)
            yield _entry_for(replace(violation, message=message))


def load_baseline(path: Path) -> dict[BaselineEntry, int]:
    """Read the baseline file; return grandfathered fingerprints with counts.

    The ratchet is count-aware: each fingerprint maps to the
    number of violations grandfathered under it, so a NEW violation that is
    identical to a baselined one (same rule/module/file/message, different
    line) still fails the build. Entries written by older versions carry no
    ``count`` and read as an allowance of exactly one; duplicate fingerprints
    in one file accumulate.

    A corrupted or schema-mismatched file raises ConfigurationError naming
    the path and the regeneration command — never a raw JSONDecodeError or
    KeyError traceback. Legacy entries carrying ``file:line``
    locations are normalized on load so old baselines keep matching.
    """
    from modulith.config import ConfigurationError

    if not path.exists():
        return {}
    hint = "regenerate it with `modulith verify --mode=ratchet --update-baseline`"
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:  # ValueError: not JSON, or not UTF-8
        raise ConfigurationError(f"baseline file {path} is not valid JSON ({exc}); {hint}") from exc
    if not isinstance(data, list):
        raise ConfigurationError(
            f"baseline file {path} must contain a JSON list of entries, "
            f"got {type(data).__name__}; {hint}"
        )
    entries: dict[BaselineEntry, int] = {}
    for item in data:
        if not isinstance(item, dict):
            raise ConfigurationError(
                f"baseline file {path} contains a non-object entry {item!r}; {hint}"
            )
        try:
            rule = item["rule"]
            module = item["module"]
            location = item["location"]
            message_hash = item["message_hash"]
        except KeyError as exc:
            raise ConfigurationError(
                f"baseline file {path} has an entry missing key {exc}; {hint}"
            ) from exc
        if not all(isinstance(v, str) for v in (rule, module, location, message_hash)):
            raise ConfigurationError(
                f"baseline file {path} has an entry with non-string fields; {hint}"
            )
        count = item.get("count", 1)
        if isinstance(count, bool) or not isinstance(count, int) or count < 1:
            raise ConfigurationError(
                f"baseline file {path} has an entry with an invalid count "
                f"{count!r} (expected a positive integer); {hint}"
            )
        entry = BaselineEntry(
            rule=rule,
            module=module,
            location=_normalize_location(location),
            message_hash=message_hash,
        )
        entries[entry] = entries.get(entry, 0) + count
    return entries


def filter_against_baseline(
    violations: list[Violation],
    baseline: Mapping[BaselineEntry, int],
) -> list[Violation]:
    """Return the violations beyond the baseline's per-fingerprint allowance.

    Each grandfathered fingerprint admits at most its baselined count; every
    violation past that allowance is reported. Fewer violations
    than baselined is an improvement and passes — the ratchet only tightens.
    So does one import that breaks a rule for fewer of its names than when it
    was baselined: it uses up that entry, once the exact matches took theirs.
    """
    remaining = Counter(baseline)

    def admitted(entries: Iterable[BaselineEntry]) -> bool:
        entry = next((entry for entry in entries if remaining[entry] > 0), None)
        if entry is not None:
            remaining[entry] -= 1
        return entry is not None

    unmatched = [v for v in violations if not admitted([_entry_for(v)])]
    return [v for v in unmatched if not admitted(_wider_entries(v))]


def write_baseline(path: Path, violations: list[Violation]) -> None:
    """Write the current violation set as a new baseline (stable JSON).

    One entry per fingerprint with its ``count``, so the
    multiplicity of identical violations is part of the ratchet.
    """
    counts = Counter(_entry_for(v) for v in violations)
    entries = sorted(
        counts,
        key=lambda e: (e.rule, e.module, e.location, e.message_hash),
    )
    payload = [
        {
            "rule": e.rule,
            "module": e.module,
            "location": e.location,
            "message_hash": e.message_hash,
            "count": counts[e],
        }
        for e in entries
    ]
    path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")


__all__ = [
    "BaselineEntry",
    "ImportRecord",
    "collect_violations",
    "detect_cycles",
    "filter_against_baseline",
    "load_baseline",
    "modulith_verify_module",
    "write_baseline",
]
