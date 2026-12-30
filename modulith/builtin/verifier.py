"""Built-in boundary verifier.

Compares what each application module's source does (``_source.py`` scans it,
each file once) with the rules below, and emits a ``Violation`` for any
cross-module access that breaks one. Source is parsed, never executed.
``importlib.import_module(<literal>)`` and ``__import__(<literal>)`` calls
count as imports. ``from <pkg> import <name>`` (and the relative ``from ..
import <name>``) counts as an import of ``<pkg>.<name>`` when that is a module
or package on disk, so ``from myapp import orders`` breaks the same rules
``import myapp.orders`` does; a plain attribute stays an import of ``<pkg>``.
A name bound to a module is followed: after either spelling, or ``o =
myapp.orders``, ``o._orders`` is private access like ``from myapp.orders import
_orders``, as is ``getattr(o, "_orders")``, and so is a type a quoted annotation
names. Which annotated classes FastAPI calls is worked out in ``_fastapi.py``.
A dynamically computed target (a variable, a call result) cannot be resolved
statically and is an undetected residual limitation, not a guarantee;
``modulith verify`` lists each such call.

The default rules:
  1. No cross-module *private* imports — ``myapp.orders`` cannot import from
     ``myapp.inventory._internal`` (or any other ``_``-prefixed subpackage),
     nor a ``_``-prefixed name from any of its files. Gettext's ``_`` and
     dunder names are not private.
  2. No cyclic dependencies — the module dependency graph must be a DAG
     (``detect_cycles``, run once over all modules by the CLI).
  3. Declared dependencies match observed — when a manifest declares
     ``declared_dependencies`` (any value other than None), only those
     modules (plus ``contracts``) may be imported. A manifest that never
     declares the field (None) leaves the rule off; an explicit empty
     tuple means "depends on nothing". A declared name that is no module is
     a warning.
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
  7. A module that runs in a process of its own (``own_process``) is not
     imported at runtime by another (warning only).
  8. A file with a ``@listener`` is imported by something, or the listener
     never registers. Like a cycle, this is a fact about the whole project
     and is checked once by ``collect_violations``.
  9. An event class can still read what was stored before: it is compared with
     the committed record of event schemas, if the project keeps one.
  10. ``publish(...)`` is awaited, or handed to something that can await it: a
     call that is a statement of its own only makes a coroutine and publishes
     nothing. The one rule that also reads the application's files outside its
     modules, such as ``main.py``.

Imports in code that never runs, such as ``if TYPE_CHECKING:`` blocks, are
collected too (tagged ``type_only``) and checked by the boundary rules
(1, 3, 4) — wrapping an import in the guard must not bypass encapsulation.
They are exempt only from cycle detection (rule 2): a type-only import imposes
no runtime dependency and is the sanctioned idiom for breaking a runtime
import cycle.

A ``# modulith: ignore[<rule>]`` comment drops that rule's violation on its
line. Ratcheting mode: existing violations get grandfathered via a baseline
file; only new violations fail the build.
"""

from __future__ import annotations

import difflib
import hashlib
import itertools
import json
import logging
import os
from collections import Counter, defaultdict
from collections.abc import Callable, Collection, Hashable, Iterable, Iterator, Mapping
from dataclasses import dataclass, field, replace
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, NamedTuple

import pluggy

from modulith import ModuleInfo, Violation, hookimpl
from modulith.config import ConfigurationError
from modulith.decorators import publish
from modulith.types import ViolationSeverity

from .._events import _means, application_files, application_scans, unloaded_files
from .._schemas import compare, event_classes, load_record, record_path
from ._fastapi import called_names
from ._source import (
    NON_APPLICATION_DIRS,
    Ignore,
    ImportRecord,
    SourceFile,
    TableRef,
    _find_package_dir,
    holds_tests,
    is_private,
    scan_module,
    shared_scan,
)
from ._source import _package_dir as _package_dir
from ._source import _parse_source as _parse_source

if TYPE_CHECKING:
    from modulith.config import Configuration

logger = logging.getLogger("modulith.verifier")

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
        "missing-init",
        "listener-not-imported",
        "event-schema",
        "publish-not-awaited",
        "unused-ignore",
    }
)


@dataclass(frozen=True)
class _Finding(Violation):
    """A built-in rule's violation, with what the ratchet compares."""

    # What is coupled to what, as ``(module, subject)`` pairs. Free of file
    # names, line numbers and the other names in the same statement, so moving
    # code or fixing part of a violation leaves the rest recognizable.
    couplings: tuple[tuple[str, str], ...] = ()

    # Yields the ``(module, message)`` pairs under which a list-format baseline
    # may have recorded this violation. None when the versions that wrote that
    # format did not detect it.
    former: Callable[[], Iterable[tuple[str, str]]] | None = field(default=None, compare=False)


def _finding(
    module: ModuleInfo,
    *,
    rule: str,
    message: str,
    subjects: Iterable[str],
    location: str | None = None,
    severity: ViolationSeverity = ViolationSeverity.ERROR,
    advice: str = "",
    former: Callable[[], Iterable[str]] | None = None,
    known: bool = True,
) -> _Finding:
    """A finding whose list-format messages are *former*, by default *message*."""
    messages = former if former is not None else lambda: [message]
    return _Finding(
        rule=rule,
        message=f"{message} {advice}" if advice else message,
        module=module.name,
        severity=severity,
        location=location,
        couplings=tuple((module.name, subject) for subject in subjects),
        former=(lambda: ((module.name, text) for text in messages())) if known else None,
    )


def refuses_start(violation: Violation) -> bool:
    """Whether ``strict_boundaries`` stops the app from starting on *violation*.

    False for what list-format baselines never recorded: an app that starts
    must not stop starting because the verifier sees more of its source.
    """
    return not isinstance(violation, _Finding) or violation.former is not None


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------


def _config() -> Configuration | None:
    """The runtime's configuration, or None when it isn't bootstrapped.

    Read lazily from the runtime (mirrors observability.py) so the rules honor
    ``pyproject.toml`` without the hookspec needing to carry config.
    """
    from ..runtime import _runtime

    return _runtime.config


def _configured_contracts_module() -> str:
    """The configured contracts-module name, or the default convention."""
    config = _config()
    return config.contracts_module if config is not None else CONTRACTS_MODULE


def _configured_own_process() -> frozenset[str]:
    config = _config()
    return frozenset(config.own_process) if config is not None else frozenset()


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
    """The rule names disabled via runtime config, or none."""
    config = _config()
    disabled = frozenset(config.verify_disabled_rules) if config is not None else frozenset()
    if note := misspelled_rules_note(disabled):
        logger.warning(note)
    return disabled


def misspelled_rules_note(disabled: Iterable[str]) -> str | None:
    """What to say about names in *disabled* that are no rule, once per scan.

    Plugin rules are legitimate names this module cannot know, so only a
    name that nearly matches a built-in rule — a typo — is reported.
    """
    with shared_scan() as reader:
        unreported = set(disabled) - RULE_NAMES - reader.reported
        typos = sorted(name for name in unreported if _looks_like_rule_typo(name))
        reader.reported.update(typos)
    if not typos:
        return None
    known = ", ".join(sorted(RULE_NAMES))
    return f"disabled_rules names no known rule: {', '.join(typos)} (known: {known})"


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

    A rule (other than the parse-error diagnostic) reports nothing when its
    name is in ``_configured_disabled_rules()``.
    """
    contracts_module = _configured_contracts_module()
    disabled_rules = _configured_disabled_rules() - {"parse-error"}
    with shared_scan():
        scan = scan_module(module)
        imports = [record for file in scan.files for record in file.imports]
        violations = [
            *_check_parse_errors(module, scan.unreadable),
            *_check_no_internal_imports(module, imports, all_modules),
            *_check_uses_contracts_module(module, imports, all_modules, contracts_module),
            *_check_declared_dependencies(module, imports, all_modules, contracts_module),
            *_check_data_ownership(module, all_modules),
            *_check_contracts_is_sink(module, imports, all_modules, contracts_module),
            *_check_own_process_imports(module, imports, all_modules, _configured_own_process()),
        ]
    return [violation for violation in violations if violation.rule not in disabled_rules]


def _collect_imports(module: ModuleInfo) -> list[ImportRecord]:
    """Every import in the module's source, for commands that report on it themselves.

    A file that cannot be read contributes no imports. ``modulith verify``
    reports it as a ``parse-error``; here it is logged.
    """
    scan = scan_module(module)
    for file in scan.unreadable:
        logger.warning("skipping %s: it %s", file.path, file.error)
    return [record for file in scan.files for record in file.imports]


def _collect_table_refs(module: ModuleInfo) -> list[tuple[str, str, str]]:
    """Best-effort SQLAlchemy references as ``(bare name, location, kind)`` tuples."""
    return [
        (table.name, f"{file.location}:{table.line}", table.kind)
        for file in scan_module(module).files
        for table in file.tables
    ]


# ---------------------------------------------------------------------------
# Shared helpers
# ---------------------------------------------------------------------------


def _owning_module(target: str, all_modules: list[ModuleInfo]) -> ModuleInfo | None:
    """The application module a dotted import path belongs to, if any."""
    return _owner(target, {module.package: module for module in all_modules})


def _owner(target: str, packages: Mapping[str, ModuleInfo]) -> ModuleInfo | None:
    while target and target not in packages:
        target = target.rpartition(".")[0]
    return packages.get(target)


def _crossings(
    module: ModuleInfo, imports: Iterable[ImportRecord], all_modules: list[ModuleInfo]
) -> Iterator[tuple[ImportRecord, ModuleInfo]]:
    """The imports that name another application module, each with that module."""
    packages = {other.package: other for other in all_modules}
    for record in imports:
        owner = _owner(record.target_module, packages)
        if owner is not None and owner.package != module.package:
            yield record, owner


def _dependencies(
    module: ModuleInfo, imports: Iterable[ImportRecord], all_modules: list[ModuleInfo]
) -> Iterator[tuple[ImportRecord, ModuleInfo]]:
    """``_crossings`` without the uses of a module that an import of the file names."""
    for record, owner in _crossings(module, imports, all_modules):
        if not _named_by_its_import(record, owner, all_modules):
            yield record, owner


def _named_by_its_import(
    record: ImportRecord, owner: ModuleInfo, all_modules: list[ModuleInfo]
) -> bool:
    """Whether *record* is a use of a module that its file's import names already."""
    return record.via is not None and _owning_module(record.via, all_modules) == owner


# ---------------------------------------------------------------------------
# Rule implementations
# ---------------------------------------------------------------------------


def _check_parse_errors(module: ModuleInfo, unreadable: list[SourceFile]) -> list[Violation]:
    """A file that cannot be read must surface as an ERROR, not be silently
    skipped — a syntax/encoding error hides that file's imports from every
    other rule, so verification could pass while blind to real violations."""
    return [
        _finding(
            module,
            rule="parse-error",
            message=f"{file.location} {file.error}",
            advice="— no other rule saw its imports.",
            subjects=["unreadable source"],
            location=f"{file.location}:{file.error_line}" if file.error_line else file.location,
            known=file.path.suffix == ".py",
        )
        for file in unreadable
    ]


def _private_access(module: ModuleInfo, owner: ModuleInfo, access: str) -> str:
    return (
        f"{module.name} {access}, reaching into {owner.name}'s private package. "
        f"Cross-module access must go through {owner.name}'s public API."
    )


def _private_names(module: ModuleInfo, owner: ModuleInfo, names: str) -> str:
    return _private_access(module, owner, f"imports {names} from {owner.name}")


def _former_messages(
    wording: Callable[[str], str],
    name: str,
    statement: list[str],
    names: list[str],
    arrange: Callable[[list[str], int], Iterable[tuple[str, ...]]],
    spared: Collection[str] = (),
) -> Iterator[str]:
    """What the list format may have said about *name*, the likeliest first.

    It put all names of a statement in one message. They may have been split,
    merged, reordered or added to since, so any selection of the *names* that
    the file imports from the same module counts. Past six names, only the
    whole list and the *statement* as it stands do. Of the *statement*, the
    names in *spared* no longer break the rule: any of them may have done so.
    """
    yield wording(", ".join(names))
    for size in range(len(spared) + 1) if len(spared) <= 10 else (0,):
        for more in itertools.combinations(spared, size):
            listed = [other for other in statement if other not in spared or other in more]
            yield wording(", ".join(listed))
    for size in range(1, len(names) + 1) if len(names) <= 6 else ():
        for group in arrange(names, size):
            if name in group:
                yield wording(", ".join(group))


def _public_alternative(owner: ModuleInfo) -> str:
    """What to import from *owner* instead of something private."""
    with shared_scan() as reader:
        initializer = reader.initializer(owner.package)
    if not initializer.exports:
        return f"Add a public function to {initializer.location} and import that."
    names = ", ".join(initializer.exports[:8]) + (", ..." if len(initializer.exports) > 8 else "")
    return (
        f"{owner.name} exposes {names}. If that is not enough, add a public function to "
        f"{initializer.location}."
    )


def _check_no_internal_imports(
    module: ModuleInfo,
    imports: list[ImportRecord],
    all_modules: list[ModuleInfo],
) -> list[Violation]:
    """Rule 1: cannot import another module's private (``_``-prefixed) package."""
    violations: list[Violation] = []
    crossings = list(_crossings(module, imports, all_modules))
    names: dict[tuple[Path, str], list[str]] = defaultdict(list)
    for record, owner in crossings:
        if not record.newly_seen:
            names[record.source_file, owner.name] += _underscored(record)
    for record, owner in crossings:
        # A name alone cannot distinguish orders._customer.load from
        # orders._payments.load. Keep the path relative to the owning module.
        target = owner.name + record.target_module[len(owner.package) :]
        if record.via is not None:
            for name in record.imported_names:
                if is_private(name):
                    path = f"{record.target_module}.{name}"
                    violations.append(
                        _finding(
                            module,
                            rule="no-internal-imports",
                            message=_private_access(module, owner, f"uses {path!r}"),
                            advice=_public_alternative(owner),
                            subjects=[f"{target}.{name}"],
                            location=f"{record.location}:{record.line}",
                            known=False,
                        )
                    )
            continue
        # Any private segment makes the whole path private, not just the
        # first: ``owner.models._priv`` reaches into a private subpackage
        # exactly as ``owner._internal`` does.
        segments = record.target_module[len(owner.package) + 1 :].split(".")
        if any(is_private(segment) for segment in segments):
            violations.append(
                _finding(
                    module,
                    rule="no-internal-imports",
                    message=_private_access(module, owner, f"imports {record.target_module!r}"),
                    advice=_public_alternative(owner),
                    subjects=[f"{target}.{name}" for name in record.imported_names] or [target],
                    location=f"{record.location}:{record.line}",
                    known=not record.newly_seen,
                )
            )
            continue
        # The imported *names* carry the same convention as the path
        # segments: `from <owner-pkg> import <name>` resolves target_module to
        # the owner package itself, and `from <owner-pkg>.models import <name>`
        # to a public submodule. Either way `<name>` may be the private part.
        wording = partial(_private_names, module, owner)
        for name, line in zip(record.imported_names, record.name_lines, strict=True):
            if is_private(name):
                violations.append(
                    _finding(
                        module,
                        rule="no-internal-imports",
                        message=wording(name),
                        advice=_public_alternative(owner),
                        former=partial(
                            _former_messages,
                            wording,
                            name,
                            _underscored(record),
                            sorted(names[record.source_file, owner.name]),
                            itertools.combinations,
                        ),
                        subjects=[f"{target}.{name}"],
                        location=f"{record.location}:{line}",
                    )
                )
    return violations


def _underscored(record: ImportRecord) -> list[str]:
    return sorted(name for name in record.imported_names if name.startswith("_"))


def _shared_type(module: ModuleInfo, owner: ModuleInfo, contracts_module: str, names: str) -> str:
    return (
        f"{module.name} imports type(s) {names} from {owner.name}. Shared types must live in "
        f"the {contracts_module!r} module so modules depend on contracts, not each other's "
        f"internals."
    )


def _contracts_alternative(name: str, owner: ModuleInfo, contracts_module: str) -> str:
    contracts = f"{owner.package.rpartition('.')[0]}.{contracts_module}".lstrip(".")
    return f"Move {name} there and write `from {contracts} import {name}`."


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
    instantiated is a runtime value, not a shared type, and is left alone. So is
    a class FastAPI calls for an annotation (``called_names``).

    Match runtime loads to the local name and import statement so the same
    spelling in another scope exempts nothing. Wildcard imports cannot be
    resolved to specific names, so the ``import *`` itself is flagged.
    """
    violations: list[Violation] = []
    statements: list[tuple[ModuleInfo, ImportRecord, list[tuple[str, int, bool]]]] = []
    names: dict[tuple[Path, str], list[str]] = defaultdict(list)
    files = {file.path: file for file in scan_module(module).files}
    for record, owner in _crossings(module, imports, all_modules):
        if owner.name == contracts_module:
            continue
        if "*" in record.imported_names:
            violations.append(
                _finding(
                    module,
                    rule="use-contracts",
                    message=(
                        f"{module.name} imports * from {owner.name}. Wildcard "
                        f"cross-module imports hide which names are shared — import "
                        f"explicitly, with shared types coming from the "
                        f"{contracts_module!r} module."
                    ),
                    subjects=[f"{owner.name}.*"],
                    location=f"{record.location}:{record.line}",
                )
            )
            continue
        file = files.get(record.source_file) or SourceFile(record.source_file, "", "")
        types = []
        for name, local, line in zip(
            record.imported_names, record.local_names, record.name_lines, strict=True
        ):
            if not name[:1].isupper():
                continue
            runs = _runs(file, record, name, local, line)
            if not runs:
                # A newly distinguished binding must not break strict startup.
                known = runs is False and not record.newly_seen and local not in file.legacy_loads
                types.append((name, line, known))
        statements.append((owner, record, types))
        names[record.source_file, owner.name] += [name for name, _line, known in types if known]

    for owner, record, types in statements:
        wording = partial(_shared_type, module, owner, contracts_module)
        flagged = {name for name, _line, _known in types}
        classes = [name for name in record.imported_names if name[:1].isupper()]
        for name, line, known in types:
            violations.append(
                _finding(
                    module,
                    rule="use-contracts",
                    message=wording(name),
                    advice=_contracts_alternative(name, owner, contracts_module),
                    former=partial(
                        _former_messages,
                        wording,
                        name,
                        classes,
                        names[record.source_file, owner.name],
                        itertools.permutations,
                        [other for other in classes if other not in flagged],
                    ),
                    subjects=[f"{owner.name}.{name}"],
                    location=f"{record.location}:{line}",
                    known=known,
                )
            )
    return violations


def _runs(file: SourceFile, record: ImportRecord, name: str, local: str, line: int) -> bool | None:
    """Whether this binding runs, or None for a use earlier versions exempted."""
    if local in record.runtime_locals:
        return True
    if (
        record.via is not None
        and (record.import_line or line, f"{record.target_module}.{name}") in file.runtime_names
    ):
        return True
    if local not in file.maybe_called:
        return False
    with shared_scan() as reader:
        called = called_names(file, reader)
    binding = record.local_line or line, local
    if called is None or binding in called.runtime:
        return True
    if any(spelling == local for _, spelling in itertools.chain(called.runtime, called.unpacked)):
        return None
    return False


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
    """
    from modulith.manifest import get_manifest

    manifest = get_manifest(module.package)
    if manifest is None or not manifest.dependencies_declared:
        return []
    allowed = {*manifest.declared_dependencies, contracts_module}
    return [
        _finding(
            module,
            rule="undeclared-dependency",
            message=(
                f"{module.name} imports from {owner.name}, which is not in its "
                f"declared_dependencies. Add {owner.name!r} to the manifest or "
                f"remove the import."
            ),
            subjects=[owner.name],
            location=f"{record.location}:{record.line}",
            known=not record.newly_seen,
        )
        for record, owner in _dependencies(module, imports, all_modules)
        if owner.name not in allowed
    ]


def _check_unknown_dependencies(all_modules: list[ModuleInfo]) -> list[Violation]:
    """A declared dependency that names no module permits nothing: a typo, or a
    module that was renamed since."""
    from modulith.manifest import get_manifest

    names = {module.name for module in all_modules} | {_configured_contracts_module()}
    violations: list[Violation] = []
    for module in all_modules:
        manifest = get_manifest(module.package)
        for name in manifest.declared_dependencies if manifest is not None else ():
            if name in names:
                continue
            close = difflib.get_close_matches(name, names, n=1)
            advice = f"Did you mean {close[0]!r}?" if close else "Correct it or remove it."
            violations.append(
                _finding(
                    module,
                    rule="undeclared-dependency",
                    message=(
                        f"{module.name} lists {name!r} in declared_dependencies, but no "
                        f"module has that name."
                    ),
                    advice=advice,
                    subjects=[f"{name} (no such module)"],
                    severity=ViolationSeverity.WARNING,
                    known=False,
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
    return [
        _finding(
            module,
            rule="own-process-import",
            message=(
                f"{module.name} imports {record.target_module!r}, but {owner.name} runs "
                f"in a process of its own (own_process): the import loads "
                f"{owner.name}'s code into {module.name}'s process too. Share the "
                f"events through the contracts module instead."
            ),
            subjects=[owner.name],
            severity=ViolationSeverity.WARNING,
            location=f"{record.location}:{record.line}",
            known=not record.newly_seen,
        )
        for record, owner in _dependencies(module, imports, all_modules)
        if not record.type_only and owner.name in own_process
    ]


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
    return [
        _finding(
            module,
            rule="contracts-is-sink",
            message=(
                f"{contracts_module} imports from {owner.name}. The contracts "
                f"module is a dependency sink: any module may import from it, "
                f"but it may not import from application modules — move the "
                f"shared code into {contracts_module!r} or invert the dependency."
            ),
            subjects=[owner.name],
            location=f"{record.location}:{record.line}",
            known=not record.newly_seen,
        )
        for record, owner in _dependencies(module, imports, all_modules)
    ]


def _check_missing_initializers(all_modules: list[ModuleInfo]) -> list[Violation]:
    """A directory beside the modules that Python imports but discovery skips.

    Without an ``__init__.py`` it is no module, so no rule covers it.
    """
    known = {module.package for module in all_modules}
    parents = {package.rpartition(".")[0] for package in known}
    application = parents.pop() if len(parents) == 1 else ""
    root = _find_package_dir(application) if application else None
    if root is None:
        return []
    return [
        _finding(
            ModuleInfo(name=child.name, package=f"{application}.{child.name}"),
            rule="missing-init",
            message=(
                f"{child.name} holds Python files but no __init__.py, so it is not a module "
                f"and no rule checks it. Add an empty __init__.py, or start the directory's "
                f"name with an underscore if it is not meant to be a module."
            ),
            subjects=["no __init__.py"],
            severity=ViolationSeverity.WARNING,
            location=child.relative_to(root.parents[application.count(".")]).as_posix(),
            known=False,
        )
        for child in sorted(root.iterdir())
        if child.name.isidentifier()
        and not child.name.startswith("_")
        and child.name not in NON_APPLICATION_DIRS
        and f"{application}.{child.name}" not in known
        and child.is_dir()
        and not os.path.exists(child / "__init__.py")
        and any(child.glob("[!.]*.py"))
        and not holds_tests(child)
    ]


# ---------------------------------------------------------------------------
# Rule 8: listeners in a file nothing imports
# ---------------------------------------------------------------------------


def _check_unimported_listeners(all_modules: list[ModuleInfo]) -> list[Violation]:
    """One violation per file whose listeners never register.

    An import whose target only a run can tell may load the file after all, so
    then it is a warning.
    """
    violations: list[Violation] = []
    for found in unloaded_files(all_modules):
        if not found.never_runs:
            continue
        several = len(found.listeners) > 1
        subject = "its listeners never run" if several else "its listener never runs"
        names, fix = ", ".join(found.names()), found.fix
        maybe = found.may_be_imported_at
        unless = f", unless the computed import at {maybe} loads it" if maybe else ""
        first = found.listeners[0]
        violations.append(
            _finding(
                found.module,
                rule="listener-not-imported",
                message=f"nothing imports {found.file.location}, so {subject}{unless}: {names}.",
                advice=(
                    f"{fix[0].upper()}{fix[1:]}. If something else loads the file, end the line "
                    f"`def {first.qualname.rpartition('.')[2]}` with "
                    "`# modulith: ignore[listener-not-imported]`."
                ),
                subjects=[f"{listener.qualname} never runs" for listener in found.listeners],
                severity=ViolationSeverity.WARNING if maybe else ViolationSeverity.ERROR,
                location=f"{found.file.location}:{first.line}",
                known=False,
            )
        )
    return violations


# ---------------------------------------------------------------------------
# Rule 9: event schemas
# ---------------------------------------------------------------------------


def _check_event_schemas(all_modules: list[ModuleInfo]) -> list[Violation]:
    """What changed in the event classes since the record was written, if there is one."""
    path = record_path()
    nowhere = ModuleInfo(name=path.name, package="")
    try:
        recorded = load_record(path)
    except ConfigurationError as exc:
        return [
            _finding(
                nowhere,
                rule="event-schema",
                message=str(exc),
                subjects=["unreadable record"],
                location=path.name,
                known=False,
            )
        ]
    if recorded is None:
        return []
    update = "`modulith events --update-schemas`"
    events = event_classes(all_modules, recorded)
    violations: list[Violation] = [
        _finding(
            _owning_module(failure.events[0], all_modules) or nowhere,
            rule="event-schema",
            message=f"{failure} cannot be compared with {path.name}.",
            advice="Make the file importable, or move its events to one that is.",
            subjects=[f"{name} not imported" for name in failure.events],
            severity=ViolationSeverity.WARNING,
            location=failure.location,
            known=False,
        )
        for failure in events.not_imported
    ]
    # Both schema commands write the entire record. An ignore or baseline can
    # hide a breaking finding without making the other events safe to record.
    changes = compare(recorded, events)
    if events.not_imported:
        advice = "Restore the missing imports and verify the whole record before updating it."
    elif any(change.breaking for change in changes):
        if len(changes) == 1:
            advice = f"If no such event is left, accept the change with {update}."
        else:
            advice = (
                "The record includes breaking changes. Resolve them across all events "
                "before updating it, including ignored or baselined changes."
            )
    elif any(change.uncertain for change in changes):
        advice = (
            "Check stored events first. On unchanged definitions, run "
            "`modulith events --migrate-schemas`."
        )
    else:
        advice = f"Run {update} and commit {path.name}."
    for change in changes:
        violations.append(
            _finding(
                _owning_module(change.event, all_modules) or nowhere,
                rule="event-schema",
                message=change.message,
                advice=advice,
                subjects=[change.subject],
                severity=ViolationSeverity.ERROR if change.breaking else ViolationSeverity.WARNING,
                location=change.location,
                known=False,
            )
        )
    return violations


# ---------------------------------------------------------------------------
# Rule 10: events that are never published
# ---------------------------------------------------------------------------


def _check_lost_publishes(all_modules: list[ModuleInfo]) -> list[Violation]:
    """Each ``publish(...)`` whose coroutine is dropped, in all files of the application."""
    with shared_scan() as reader:
        lost = [
            (file, call)
            for file in application_files(all_modules, reader)
            for call in file.dropped_calls
            if _means(call.target, publish)
        ]
    violations: list[Violation] = []
    for file, call in lost:
        written = f"{call.name}({call.argument})"
        violations.append(
            _finding(
                _owning_module(file.module, all_modules)
                or ModuleInfo(name=file.path.name, package=""),
                rule="publish-not-awaited",
                message=(
                    f"`{written}`{f' in {call.function}' if call.function else ''} has no "
                    "`await`, so the event is never published and no listener receives it."
                ),
                advice=(
                    f"Write `await {written}`."
                    if call.in_async
                    else f"Outside an `async def`, write `publish_sync({call.argument})`, also "
                    "from modulith; if async code calls the function, make it an `async def` "
                    "and await."
                ),
                subjects=[f"{call.function or file.module} loses {written}"],
                location=f"{file.location}:{call.line}",
                known=False,
            )
        )
    return violations


# ---------------------------------------------------------------------------
# Rule 5: data ownership (best-effort)
# ---------------------------------------------------------------------------


class TableClaim(NamedTuple):
    """One ``owns_tables`` entry: ``items``, or ``orders.items`` with its schema."""

    module: str
    entry: str

    # The schemas the entry stands for; None for any. An entry without a schema
    # takes the ones its module defines the table with, so two modules can each
    # own an ``items`` table in a schema of their own.
    schemas: frozenset[str | None] | None

    def covers(self, table: TableRef) -> bool:
        """Whether *table*, named in another module, is certainly the claimed one."""
        return self.entry.rpartition(".")[2] == table.name and (
            self.schemas is None or table.schema in self.schemas
        )

    def clashes(self, other: TableClaim) -> bool:
        if self.entry.rpartition(".")[2] != other.entry.rpartition(".")[2]:
            return False
        if self.schemas is None or other.schemas is None:
            return None in (self.schemas or {None}) and None in (other.schemas or {None})
        return bool((self.schemas & other.schemas) - {None})


def table_claims(all_modules: list[ModuleInfo]) -> list[TableClaim]:
    """Every manifest's ``owns_tables`` entries.

    Two manifests claiming the same table is a manifest-authoring conflict
    that must be surfaced, not silently resolved last-write-wins — hence all
    claims rather than a single owner per table.
    """
    from modulith.manifest import all_manifests

    modules = {module.package: module for module in all_modules}
    claims: list[TableClaim] = []
    for package, manifest in all_manifests().items():
        module = modules.get(package)
        defined: dict[str, set[str | None]] = defaultdict(set)
        for file in scan_module(module).files if module and manifest.owns_tables else ():
            for table in file.tables:
                if table.kind == "define" and table.schema is not None:
                    defined[table.name] |= {None, table.schema}
        for entry in manifest.owns_tables:
            schema, _dot, name = entry.rpartition(".")
            schemas = {schema} if schema else defined.get(name)
            claims.append(
                TableClaim(
                    module.name if module else package.rsplit(".", 1)[-1],
                    entry,
                    None if schemas is None else frozenset(schemas),
                )
            )
    return claims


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
    claims = table_claims(all_modules)
    if not claims:
        # No manifest anywhere declares owns_tables, so neither check can fire.
        return []

    violations: list[Violation] = []

    def warn(
        message: str,
        subject: str,
        location: str | None = None,
        *,
        advice: str = "",
        former: str | None = None,
        known: bool = True,
    ) -> None:
        violations.append(
            _finding(
                module,
                rule="data-ownership",
                message=message,
                advice=advice,
                subjects=[subject],
                severity=ViolationSeverity.WARNING,
                location=location,
                former=None if former is None else lambda: [former],
                known=known,
            )
        )

    own = [claim for claim in claims if claim.module == module.name]
    for claim in sorted(own, key=lambda claim: claim.entry):
        rivals = {c.module: c.entry for c in claims if c.module != module.name and claim.clashes(c)}
        if rivals:
            names = ", ".join(sorted({module.name, *rivals}))
            message = (
                f"table {claim.entry!r} is declared in owns_tables by multiple "
                f"modules: {names}. Exactly one module may own a table — "
                f"resolve the manifest conflict."
            )
            advice = (
                "If each has a table of that name in a schema of its own, write the schema in "
                f"both entries, as in '{module.name}.{claim.entry}'."
                if "." not in claim.entry
                else ""
            )
            known = claim.entry in rivals.values()
            subject = f"{claim.entry} (also declared by {names})"
            warn(message, subject, advice=advice, known=known)

    for file in scan_module(module).files:
        for table in file.tables:
            location = f"{file.location}:{table.line}"
            label = f"{table.schema}.{table.name}" if table.schema else table.name
            listed = [c for c in own if c.entry.rpartition(".")[2] == table.name]
            if (
                own
                and table.kind == "define"
                and not any(c.covers(table) or table.schema is None for c in listed)
            ):
                text = (
                    f"{module.name} defines table {{!r}} but does not declare it "
                    f"in owns_tables. Declare it or move it to its owning module."
                )
                warn(
                    text.format(label),
                    f"{label} (undeclared)",
                    location,
                    former=text.format(table.name),
                )
            owners = [claim for claim in claims if claim.covers(table)]
            if not owners or any(claim.module == module.name for claim in owners):
                continue
            owner_text = " and ".join(sorted({claim.module for claim in owners}))
            if table.kind == "define":
                text = (
                    f"{module.name} defines table {{!r}}, which is already owned by "
                    f"{owner_text}'s manifest. Rename or remove the duplicate definition, "
                    f"or coordinate ownership between the modules."
                )
            else:
                text = (
                    f"{module.name} references table {{!r}}, owned by {owner_text}. "
                    f"Access another module's data through its events or public API "
                    f"(best-effort static check)."
                )
            warn(
                text.format(label),
                f"{table.name} of {owner_text}",
                location,
                former=text.format(table.name),
                known=any(claim.entry == table.name for claim in owners),
            )
    return violations


# ---------------------------------------------------------------------------
# Collecting every rule
# ---------------------------------------------------------------------------


def collect_violations(
    modules: list[ModuleInfo], plugin_manager: pluggy.PluginManager
) -> list[Violation]:
    """Every boundary violation: all plugins' per-module rules plus cycle detection.

    The single collection point for ``modulith verify``, ``modulith doctor`` and
    the strict_boundaries bootstrap. Violations of a rule named in
    ``[tool.modulith.verify].disabled_rules`` are dropped here, whichever plugin
    emitted them, and so are violations on a line with an ignore comment for
    their rule. ``parse-error`` cannot be disabled, only ignored line by line.
    """
    with shared_scan():
        disabled = _configured_disabled_rules() - {"parse-error"}
        violations: list[Violation] = []
        for module in modules:
            for result in plugin_manager.hook.modulith_verify_module(
                module=module, all_modules=modules
            ):
                violations.extend(result)
        contracts = _undiscovered_contracts(modules)
        if contracts is not None:
            modules = [*modules, contracts]
            violations += [
                replace(violation, former=None) if isinstance(violation, _Finding) else violation
                for violation in modulith_verify_module(contracts, modules)
            ]
        violations += detect_cycles(modules)
        violations += _check_unknown_dependencies(modules)
        violations += _check_missing_initializers(modules)
        violations += _check_unimported_listeners(modules)
        if "event-schema" not in disabled:  # the check imports more of the application
            violations += _check_event_schemas(modules)
        violations += _check_lost_publishes(modules)
        violations = [v for v in violations if v.rule not in disabled]

        comments = _ignore_comments(modules)
        kept = [v for v in violations if not _ignored(comments.get(v.location or "", ()), v.rule)]
        if "unused-ignore" not in disabled:
            kept += _check_unused_ignores(modules, disabled)
        return kept


def _undiscovered_contracts(modules: list[ModuleInfo]) -> ModuleInfo | None:
    """The contracts module when discovery skipped it, or None.

    Discovery makes modules of packages only, but contracts may also be a
    single ``contracts.py`` or a directory without ``__init__.py``, shapes
    ``modulith extract`` copies. Left out, the sink rule and cycle detection
    never see what such contracts import.
    """
    name = _configured_contracts_module()
    parents = {module.package.rpartition(".")[0] for module in modules}
    if len(parents) != 1 or "" in parents or any(module.name == name for module in modules):
        return None
    package = f"{parents.pop()}.{name}"
    with shared_scan() as reader:
        exists = reader.source_path(package) or _find_package_dir(package)
    return ModuleInfo(name=name, package=package) if exists else None


def _is_discoverable(module: ModuleInfo) -> bool:
    """False for the module ``_undiscovered_contracts`` finds."""
    with shared_scan() as reader:
        path = reader.source_path(module.package)
    return path is not None and path.name == "__init__.py"


def _ignore_comments(modules: list[ModuleInfo]) -> dict[str, list[Ignore]]:
    """Every ignore comment by the ``path:line`` it applies to."""
    comments: dict[str, list[Ignore]] = {}
    with shared_scan() as reader:
        scans = application_scans(modules, reader)
    for scan in scans:
        for file in (*scan.files, *scan.unreadable):
            for line, ignores in file.ignores.items():
                # A plugin may report the absolute path instead of the portable one.
                comments[f"{file.location}:{line}"] = ignores
                comments[f"{file.path}:{line}"] = ignores
    return comments


def _ignored(comments: Iterable[Ignore], rule: str) -> bool:
    """Whether a comment names *rule*; remembers that the comment was needed."""
    matching = [comment for comment in comments if comment.rule == rule]
    for comment in matching:
        comment.used = True
    return bool(matching)


def _check_unused_ignores(modules: list[ModuleInfo], disabled: frozenset[str]) -> list[Violation]:
    """An ignore comment that suppresses nothing: fixed code, or a wrong rule name."""
    violations: list[Violation] = []
    seen_paths: set[Path] = set()
    with shared_scan() as reader:
        scans = application_scans(modules, reader)
    for scan in scans:
        for file in (*scan.files, *scan.unreadable):
            if file.path in seen_paths:
                continue
            seen_paths.add(file.path)
            owner = _owning_module(file.module, modules) or ModuleInfo(
                name=file.path.name, package=""
            )
            for line, ignores in sorted(file.ignores.items()):
                for ignore in ignores:
                    if ignore.used or ignore.line != line or ignore.rule in disabled:
                        continue
                    message = (
                        f"`# modulith: ignore[{ignore.rule}]` suppresses nothing on this line."
                        if ignore.rule
                        else "`# modulith: ignore` without a rule name suppresses nothing."
                    )
                    close = difflib.get_close_matches(ignore.rule, RULE_NAMES, n=1, cutoff=0.8)
                    if not ignore.rule:
                        advice = "Name the rule: `# modulith: ignore[no-internal-imports]`."
                    elif close and ignore.rule not in RULE_NAMES:
                        advice = f"Did you mean {close[0]!r}?"
                    else:
                        advice = "Remove it."
                    violations.append(
                        _finding(
                            owner,
                            rule="unused-ignore",
                            message=message,
                            advice=advice,
                            subjects=[ignore.rule],
                            severity=ViolationSeverity.WARNING,
                            location=f"{file.location}:{line}",
                            known=False,
                        )
                    )
    return violations


# ---------------------------------------------------------------------------
# Cycle detection (Rule 2)
# ---------------------------------------------------------------------------


def detect_cycles(all_modules: list[ModuleInfo]) -> list[Violation]:
    """Find cyclic dependencies in the module graph (one Violation per cycle)."""
    edges: dict[tuple[str, str], list[ImportRecord]] = defaultdict(list)
    with shared_scan():
        comments = _ignore_comments(all_modules)
        for module in all_modules:
            imports = [record for file in scan_module(module).files for record in file.imports]
            for record, owner in _dependencies(module, imports, all_modules):
                # A type-only import imposes no runtime dependency and is the
                # sanctioned way to break a runtime cycle (it IS still checked
                # by rules 1, 3, 4).
                if not record.type_only:
                    edges[module.name, owner.name].append(record)

    # An ignored import only counts as needed when it closes a cycle.
    for source, target in _cyclic_edges(edges):
        edges[source, target] = [
            record
            for record in edges[source, target]
            if not _ignored(
                comments.get(f"{record.location}:{record.line}", ()), "no-cyclic-dependency"
            )
        ]
    edges = {edge: records for edge, records in edges.items() if records}

    unread = {module.name for module in all_modules if not _is_discoverable(module)}
    formerly_seen = _cycles(
        edge
        for edge, records in edges.items()
        if unread.isdisjoint(edge) and not all(record.newly_seen for record in records)
    )
    violations: list[Violation] = []
    for members in _cycles(edges):
        inside = sorted(edge for edge in edges if members.issuperset(edge))
        listing = "".join(
            f"\n      {source} -> {target}  ({edges[source, target][0].location}:"
            f"{edges[source, target][0].line})"
            for source, target in inside
        )
        known = next((cycle for cycle in formerly_seen if cycle <= members), None)
        violations.append(
            _Finding(
                rule="no-cyclic-dependency",
                message=_cycle_message(members) + listing,
                module=min(members),
                couplings=tuple(inside),
                former=partial(_former_cycles, known, all_modules) if known is not None else None,
            )
        )
    return violations


def _cycle_message(members: Iterable[str]) -> str:
    return (
        f"cyclic dependency among modules: {', '.join(sorted(members))}. The module "
        f"dependency graph must be acyclic — break the cycle by moving "
        f"shared types to contracts or inverting a dependency via events."
    )


def _former_cycles(members: set[str], all_modules: list[ModuleInfo]) -> Iterator[tuple[str, str]]:
    """The cycles *members* may be left of: the same one, or one with up to two
    more modules. List-format baselines hold only a hash of the member list."""
    others = sorted({module.name for module in all_modules} - members)
    for more in range(3):
        for extra in itertools.combinations(others, more):
            cycle = {*members, *extra}
            yield min(cycle), _cycle_message(cycle)


def _cyclic_edges(edges: Iterable[tuple[str, str]]) -> list[tuple[str, str]]:
    edges = list(edges)
    return [edge for cycle in _cycles(edges) for edge in edges if cycle.issuperset(edge)]


def _cycles(edges: Iterable[tuple[str, str]]) -> list[set[str]]:
    """Each group of modules that can all reach one another."""
    targets: dict[str, set[str]] = defaultdict(set)
    for source, target in edges:
        targets[source].add(target)
    reachable: dict[str, set[str]] = {}
    for start in targets:
        pending, seen = [start], set[str]()
        while pending:
            for target in targets.get(pending.pop(), ()):
                if target not in seen:
                    seen.add(target)
                    pending.append(target)
        reachable[start] = seen
    cycles: list[set[str]] = []
    for name in sorted(targets):
        if name in reachable[name] and not any(name in cycle for cycle in cycles):
            cycles.append({other for other in reachable[name] if name in reachable.get(other, ())})
    return cycles


# ---------------------------------------------------------------------------
# Ratcheting: baseline file management
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class BaselineEntry:
    """A grandfathered violation.

    ``subject`` identifies it; an entry of a list-format file, which earlier
    versions wrote, has ``message_hash`` instead.
    """

    rule: str
    module: str
    location: str  # source file only — line stripped, see _normalize_location
    message_hash: str = ""  # first 8 chars of sha256(message)
    subject: str = ""


class Baseline(dict[BaselineEntry, int]):
    """Grandfathered violations with their counts."""

    # Read from a list-format file, which cannot tell what an entry was
    # coupled to, nor hold what the versions that wrote it did not detect.
    list_format = False

    # Version 2 kept only the owner and final name of each private import.
    unqualified_private = False


class BaselineComparison(NamedTuple):
    """The current violations against a baseline."""

    new: list[Violation]
    grandfathered: int
    gone: int  # recorded violations that no longer occur
    unrecordable: list[Violation]  # accepted because the list format could not hold them


def _normalize_location(location: str | None) -> str:
    """Reduce a ``file:line`` location to just the file.

    The exact line is presentation metadata, not identity: any unrelated
    edit above a grandfathered violation shifts its line, and a line-exact
    fingerprint would resurrect it as a "new" failing violation.
    """
    if not location:
        return ""
    head, sep, tail = location.rpartition(":")
    if sep and tail.isdigit():
        return head
    return location


def _message_hash(message: str) -> str:
    return hashlib.sha256(message.encode("utf-8")).hexdigest()[:8]


_BASELINE_VERSION = 3


def load_baseline(path: Path) -> Baseline:
    """Read the baseline file; return grandfathered violations with counts.

    Both versioned objects and earlier lists are read.
    List entries without a ``count`` read as an
    allowance of exactly one, their ``file:line`` locations are normalized,
    and duplicate entries accumulate.

    A corrupted or schema-mismatched file raises ConfigurationError naming
    the path and the regeneration command — never a raw JSONDecodeError or
    KeyError traceback.
    """
    baseline = Baseline()
    if not path.exists():
        return baseline
    hint = "regenerate it with `modulith verify --mode=ratchet --update-baseline`"
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise ConfigurationError(f"baseline file {path} is not valid JSON ({exc}); {hint}") from exc
    baseline.list_format = isinstance(data, list)
    items = data
    if isinstance(data, dict):
        version = data.get("version")
        baseline.unqualified_private = version == 2
        if isinstance(version, int) and version > _BASELINE_VERSION:
            raise ConfigurationError(
                f"baseline file {path} has format version {version}, written by a newer "
                f"modupy; upgrade modupy here, or {hint}"
            )
        items = data.get("violations")
    if not isinstance(items, list):
        raise ConfigurationError(
            f"baseline file {path} must contain a JSON list of entries, "
            f"got {type(data).__name__}; {hint}"
        )
    identity = "message_hash" if baseline.list_format else "subject"
    for item in items:
        if not isinstance(item, dict):
            raise ConfigurationError(
                f"baseline file {path} contains a non-object entry {item!r}; {hint}"
            )
        try:
            fields = {key: item[key] for key in ("rule", "module", "location", identity)}
        except KeyError as exc:
            raise ConfigurationError(
                f"baseline file {path} has an entry missing key {exc}; {hint}"
            ) from exc
        if not all(isinstance(value, str) for value in fields.values()):
            raise ConfigurationError(
                f"baseline file {path} has an entry with non-string fields; {hint}"
            )
        count = item.get("count", 1)
        if isinstance(count, bool) or not isinstance(count, int) or count < 1:
            raise ConfigurationError(
                f"baseline file {path} has an entry with an invalid count "
                f"{count!r} (expected a positive integer); {hint}"
            )
        fields["location"] = _normalize_location(fields["location"])
        entry = BaselineEntry(**fields)
        baseline[entry] = baseline.get(entry, 0) + count
    return baseline


def compare_with_baseline(
    violations: list[Violation], baseline: Mapping[BaselineEntry, int]
) -> BaselineComparison:
    """Split the current violations into grandfathered and new ones.

    A built-in rule's violation is recognized by what it couples to what, and
    by how many files do so: it may move to another file or line, but one more
    file with the same coupling is new. A plugin's violation is recognized by
    its message, each occurrence counted. A violation in a file the baseline
    names takes its allowance before one elsewhere, so the one reported is the
    one that was added.

    A list-format baseline is matched by the message its writer gave each
    statement. When none of the messages it may have had is recorded — some of
    its names were fixed — a recorded violation of the same rule in the same
    file that no longer occurs stands in for it. A change of an event's schema
    is always new to it: the committed record it breaks is the younger file.
    """
    list_format = isinstance(baseline, Baseline) and baseline.list_format
    unqualified_private = isinstance(baseline, Baseline) and baseline.unqualified_private
    recorded: dict[tuple[str, str, str], list[BaselineEntry]] = defaultdict(list)
    for entry in baseline:
        recorded[entry.rule, entry.module, entry.message_hash or entry.subject].append(entry)
    taken: dict[tuple[str, str, str], set[Hashable]] = defaultdict(set)

    def keys(violation: Violation) -> list[tuple[str, str, str]]:
        pairs: Iterable[tuple[str, str]] = [(violation.module, violation.message)]
        if isinstance(violation, _Finding):
            pairs = violation.couplings
            if list_format:
                pairs = violation.former() if violation.former is not None else ()
        return [
            (violation.rule, module, _message_hash(text) if list_format else text)
            for module, text in pairs
        ]

    def recorded_key(key: tuple[str, str, str]) -> tuple[str, str, str]:
        rule, module, subject = key
        if unqualified_private and rule == "no-internal-imports" and key not in recorded:
            return rule, module, f"{subject.partition('.')[0]}.{subject.rpartition('.')[2]}"
        return key

    def admitted(index: int, key: tuple[str, str, str]) -> bool:
        violation = violations[index]
        place: Hashable = index
        if isinstance(violation, _Finding):
            place = _normalize_location(violation.location)
            if unqualified_private and violation.rule == "no-internal-imports":
                # One old allowance covers repeated uses of one full path in
                # the file. A second path with the same final name is new.
                place = (place, key[2])
                key = recorded_key(key)
            allowance = len(recorded.get(key, ()))
        else:
            allowance = sum(baseline[entry] for entry in recorded.get(key, ()))
        if place not in taken[key] and len(taken[key]) >= allowance:
            return False
        taken[key].add(place)
        return True

    candidates = [keys(violation) for violation in violations]

    def moved(index: int) -> bool:
        file = _normalize_location(violations[index].location)
        return not any(
            entry.location == file
            for key in candidates[index]
            for entry in recorded.get(recorded_key(key), ())
        )

    reported: dict[int, Violation] = {}
    unrecordable: list[Violation] = []
    for index in sorted(range(len(violations)), key=moved):
        violation = violations[index]
        if list_format:
            if not candidates[index]:
                if violation.rule == "event-schema":
                    reported[index] = violation
                else:
                    unrecordable.append(violation)
            elif not any(admitted(index, key) for key in candidates[index]):
                reported[index] = violation
            continue
        added = [key for key in candidates[index] if not admitted(index, key)]
        if added:
            if len(added) < len(candidates[index]):
                names = ", ".join(f"{module} -> {subject}" for _rule, module, subject in added)
                violation = replace(
                    violation, message=f"{violation.message}\n      not in the baseline: {names}"
                )
            reported[index] = violation

    if list_format:
        left = {(v.rule, _normalize_location(v.location)) for v in reported.values()}
        spare = Counter[tuple[str, str]]()
        for key, entries in recorded.items():
            places = taken.get(key, set())
            unused = [entry for entry in entries if entry.location not in places]
            unused.sort(key=lambda entry: (entry.rule, entry.location) not in left)
            for entry in unused[: max(0, len(entries) - len(places))]:
                spare[entry.rule, entry.location] += baseline[entry]
        stood_in = set()
        for index, violation in sorted(reported.items()):
            file = _normalize_location(violation.location)
            if not isinstance(violation, _Finding) or not file or not candidates[index]:
                continue
            statement = (file, candidates[index][0])
            if statement not in stood_in and spare[violation.rule, file] > 0:
                spare[violation.rule, file] -= 1
                stood_in.add(statement)
            if statement in stood_in:
                del reported[index]
        gone = spare.total()
    else:
        gone = sum(
            max(0, sum(baseline[entry] for entry in entries) - len(taken.get(key, ())))
            for key, entries in recorded.items()
        )
    return BaselineComparison(
        new=[reported[index] for index in sorted(reported)],
        grandfathered=len(violations) - len(reported) - len(unrecordable),
        gone=gone,
        unrecordable=unrecordable,
    )


def filter_against_baseline(
    violations: list[Violation],
    baseline: Mapping[BaselineEntry, int],
) -> list[Violation]:
    """Return the violations beyond the baseline's allowance.

    Fewer violations than baselined is an improvement and passes — the
    ratchet only tightens.
    """
    return compare_with_baseline(violations, baseline).new


def write_baseline(path: Path, violations: list[Violation]) -> None:
    """Write the current violation set as a new baseline (stable JSON)."""
    counts: Counter[BaselineEntry] = Counter()
    for violation in violations:
        location = _normalize_location(violation.location)
        if isinstance(violation, _Finding):
            for module, subject in violation.couplings:
                counts[BaselineEntry(violation.rule, module, location, subject=subject)] = 1
        else:
            entry = BaselineEntry(
                violation.rule, violation.module, location, subject=violation.message
            )
            counts[entry] += 1
    payload = {
        "version": _BASELINE_VERSION,
        "violations": [
            {
                "rule": entry.rule,
                "module": entry.module,
                "subject": entry.subject,
                "location": entry.location,
                "count": counts[entry],
            }
            for entry in sorted(counts, key=lambda e: (e.rule, e.module, e.subject, e.location))
        ],
    }
    path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")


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
