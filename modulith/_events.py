"""Who publishes each event, who receives it, and which listeners never run.

Two sources, each used for what it knows. The shared source scan says where an
event class is defined and built, and where a ``@listener`` is written. The
event bus of the bootstrapped application says which listeners registered.

Names are compared as the classes they are bound to in the modules already
imported, so an alias, a re-export, or a second class of the same name is
never confused with another event. Nothing here imports or runs application
code: a class whose file was not imported goes by the name its import spells.
"""

from __future__ import annotations

import re
import sys
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass, field
from pathlib import Path
from types import ModuleType
from typing import Any

from .builtin._source import (
    _TEST_FILE,
    Definition,
    SourceFile,
    SourceReader,
    _find_package_dir,
    shared_scan,
    source_files,
)
from .decorators import event as _event
from .decorators import externalized as _externalized
from .decorators import listener as _listener
from .decorators import publish as _publish
from .manifest import _listener_location, get_manifest
from .runtime import _runtime
from .sync import publish_sync as _publish_sync
from .types import ModuleInfo

# ---------------------------------------------------------------------------
# What a name in the source is bound to
# ---------------------------------------------------------------------------


def _loaded(path: str) -> object:
    """The object at a dotted path in the modules already imported, or None.

    Attributes are read out of module and class namespaces only: reading one
    from any other application object could run its code.
    """
    names = path.split(".")
    for size in range(len(names), 0, -1):
        value: object = sys.modules.get(".".join(names[:size]))
        if value is None:
            continue
        for name in names[size:]:
            if not isinstance(value, ModuleType | type):
                return None
            value = vars(value).get(name)
        return value
    return None


def _means(path: str, function: Callable[..., Any]) -> bool:
    """Whether *path* is modulith's own *function*, under any name."""
    return _loaded(path) is function


def _is_listener(definition: Definition) -> bool:
    return any(_means(decorator, _listener) for decorator in definition.decorators)


def type_name(cls: type) -> str:
    return f"{cls.__module__}.{cls.__qualname__}"


def _class(path: str, file: SourceFile) -> tuple[str, type | None]:
    """The class *path* stands for in *file*: its own dotted name, and itself if loaded."""
    found = _loaded(path)
    own = f"{file.module}."
    if found is None and path.startswith(own):
        # ``from myapp.contracts import *`` in a file that was not imported.
        stars = [record for record in file.imports if record.imported_names == ["*"]]
        for record in stars:
            found = found or _loaded(f"{record.target_module}.{path.removeprefix(own)}")
    return (type_name(found), found) if isinstance(found, type) else (path, None)


def _is_event(cls: type | None) -> bool:
    return cls is not None and (
        hasattr(cls, "__modulith_event__") or hasattr(cls, "__modulith_externalized__")
    )


# ---------------------------------------------------------------------------
# Listeners in a file that importing the modules does not load
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class UnloadedFile:
    """A module's file with listeners that is not loaded when its module is imported."""

    file: SourceFile
    module: ModuleInfo
    listeners: list[Definition]

    # The ``path:line`` that imports or names the file, or None when nothing does.
    imported_at: str | None = None

    # The ``path:line`` of an import whose target only a run can tell.
    may_be_imported_at: str | None = None

    @property
    def never_runs(self) -> bool:
        return self.imported_at is None

    @property
    def fix(self) -> str:
        package, name = self.file.package, self.file.path.stem
        if name == "__init__":
            package, _, name = package.rpartition(".")
        depth = self.module.package.count(".") + 1
        initializer = "/".join([*Path(self.file.location).parts[:depth], "__init__.py"])
        return f"add `from {package} import {name} as {name}  # noqa: E402` at the end of {initializer}"

    def names(self) -> list[str]:
        """Each listener with its event: ``email (OrderCancelled)``."""
        return [
            f"{listener.qualname} ({listener.parameter.rpartition('.')[2]})"
            if listener.parameter
            else listener.qualname
            for listener in self.listeners
        ]


# A file that builds one of these is started by a server or a command line,
# which names it in no source file.
_ENTRY_POINT_CLASSES = frozenset({"Celery", "FastAPI", "Flask", "Litestar", "Starlette", "Typer"})
_MAIN_GUARD = re.compile(rb"""__name__\s*==\s*["']__main__["']""")


def _application(modules: list[ModuleInfo]) -> str:
    """The application package: the parent of its modules."""
    return modules[0].package.rpartition(".")[0] if modules else ""


def _application_files(modules: list[ModuleInfo], reader: SourceReader) -> list[SourceFile]:
    """Every scanned file of the application, those outside its modules included."""
    packages = [module.package for module in modules]
    application = _application(modules)
    if application and _find_package_dir(application) is not None:
        packages.append(application)
    files = {file.path: file for package in packages for file in reader.module(package).files}
    return [
        file
        for path, file in files.items()
        if not _TEST_FILE.fullmatch(path.name) or file.module in sys.modules
    ]


def _pyproject(application: str) -> Path | None:
    """The ``pyproject.toml`` around the application package, directly or as ``src/``."""
    package_dir = _find_package_dir(application) if application else None
    if package_dir is None:
        return None
    beside = package_dir.parents[application.count(".")]
    found = (directory / "pyproject.toml" for directory in (beside, beside.parent))
    return next((path for path in found if path.is_file()), None)


def _project_files(application: str, reader: SourceReader, stems: set[str]) -> list[SourceFile]:
    """The project's files outside the application package that mention one of *stems*.

    Without a ``pyproject.toml``, only the files beside the package are read:
    nothing says how far the project reaches.
    """
    package_dir = _find_package_dir(application) if application else None
    if package_dir is None:
        return []
    pyproject = _pyproject(application)
    root = pyproject.parent if pyproject else package_dir.parents[application.count(".")]
    paths = (
        source_files(root, ("build", "dist", "site-packages")).files
        if pyproject
        else sorted(root.glob("*.py"))
    )
    mentions = re.compile("|".join(map(re.escape, sorted(stems))).encode())
    return [
        reader.file(
            path, ".".join(path.relative_to(root).parts[:-1]), path.relative_to(root).as_posix()
        )
        for path in paths
        if not path.is_relative_to(package_dir)
        and not _TEST_FILE.fullmatch(path.name)
        and mentions.search(_source(path))
    ]


def _source(path: Path) -> bytes:
    try:
        return path.read_bytes()
    except OSError:
        return b""


def _starts_by_itself(file: SourceFile) -> bool:
    """Whether *file* is a program, or the application a server is pointed at."""
    return (
        file.path.stem == "__main__"
        or any(c.target.rpartition(".")[2] in _ENTRY_POINT_CLASSES for c in file.constructions)
        or _MAIN_GUARD.search(_source(file.path)) is not None
    )


def unloaded_files(modules: list[ModuleInfo]) -> list[UnloadedFile]:
    """The files whose listeners do not run just because their module is imported.

    A file counts as used when any other file of the project that is not a test
    imports it, at any depth and under any condition, or when that file or
    ``pyproject.toml`` spells its dotted name in a string, as a script's entry
    point does. A module that was not imported itself is left out: nothing is
    known about it.
    """
    with shared_scan() as reader:
        candidates = {
            file.module: UnloadedFile(file, module, listeners)
            for module in modules
            if module.package in sys.modules
            for file in reader.module(module.package).files
            if file.module not in sys.modules and not _TEST_FILE.fullmatch(file.path.name)
            if (listeners := [d for d in file.decorated if _is_listener(d)])
        }
        if not candidates:
            return []
        stems = {name.rpartition(".")[2] for name in candidates}
        application = _application(modules)
        files = [
            *_application_files(modules, reader),
            *_project_files(application, reader, stems),
        ]
        started = {
            name: found.file.location
            for name, found in candidates.items()
            if _starts_by_itself(found.file)
        }
        if pyproject := _pyproject(application):
            for name, line in _quoted(_source(pyproject), candidates):
                started.setdefault(name, f"{pyproject.name}:{line}")
        return _with_importers(candidates, files, started)


def _with_importers(
    candidates: dict[str, UnloadedFile], files: list[SourceFile], imported: dict[str, str]
) -> list[UnloadedFile]:
    """*candidates* with what imports each, reading *files* that may run.

    *imported* holds those already known to run, and takes the others found.
    """
    pending = [file for file in files if file.module not in candidates or file.module in imported]
    computed: list[tuple[str, str]] = []
    while pending:
        file = pending.pop()
        computed += [(f"{file.location}:{line}", call) for line, call in file.unresolved]
        for name, line in _imports(file, candidates):
            if name not in imported:
                imported[name] = f"{file.location}:{line}"
                pending.append(candidates[name].file)
    result = []
    for name, found in candidates.items():
        stem = name.rpartition(".")[2]
        at = imported.get(name) or next((where for where, call in computed if stem in call), None)
        may = computed[0][0] if at is None and computed else None
        result.append(UnloadedFile(found.file, found.module, found.listeners, at, may))
    return sorted(result, key=lambda found: found.file.location)


def _imports(file: SourceFile, candidates: Iterable[str]) -> Iterator[tuple[str, int]]:
    """Each of *candidates* that *file* imports or quotes, with the line."""
    wanted = set(candidates)
    for record in file.imports:
        if record.type_only or record.via is not None:  # a use of a module loads nothing
            continue
        # Importing ``a.b.c`` runs ``a.b`` too.
        names = ("", *(f".{name}" for name in record.imported_names))
        targets = [f"{record.target_module}{name}." for name in names]
        for name in wanted:
            if any(target.startswith(f"{name}.") for target in targets):
                yield name, record.line
    yield from _quoted(_source(file.path), wanted - {file.module})


def _quoted(source: bytes, names: Iterable[str]) -> Iterator[tuple[str, int]]:
    """Each of *names* that starts a string in *source*, with the line."""
    for name in names:
        found = re.search(rb"""["']""" + re.escape(name).encode() + rb"\b", source)
        if found is not None:
            yield name, source.count(b"\n", 0, found.start()) + 1


# ---------------------------------------------------------------------------
# Events with their publishers and listeners
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Site:
    """One place that publishes or receives an event."""

    module: str | None  # None for a file outside the modules, such as main.py
    function: str
    location: str | None

    # A publisher is "found" in the code. A listener is "registered";
    # "conditional" when importing the modules does not register it but
    # something else in the source can; or "never_runs". Either is "declared"
    # when only the module's manifest names it.
    status: str
    note: str = ""
    fix: str | None = None

    @property
    def active(self) -> bool:
        return self.status in ("registered", "conditional")


@dataclass
class EventFlow:
    """One event class with everything that publishes or receives it."""

    type: str
    location: str | None = None
    externalized: bool = False
    publishers: list[Site] = field(default_factory=list)
    listeners: list[Site] = field(default_factory=list)

    @property
    def name(self) -> str:
        return self.type.rpartition(".")[2]

    def as_json(self) -> dict[str, Any]:
        def shown(site: Site) -> dict[str, Any]:
            return {
                "module": site.module,
                "function": site.function or None,
                "location": site.location,
                "status": site.status,
            }

        return {
            "name": self.name,
            "type": self.type,
            "location": self.location,
            "externalized": self.externalized,
            "publishers": [shown(site) for site in self.publishers],
            "listeners": [{**shown(site), "note": site.note or None} for site in self.listeners],
        }

    def involves(self, name: str) -> bool:
        """Whether *name* is this event's, or that of a module it connects."""
        return name.lower() in (self.name.lower(), self.type.lower()) or any(
            site.module == name for site in (*self.publishers, *self.listeners)
        )

    @property
    def problem(self) -> str | None:
        """What this event lacks to be of use, or None.

        An externalized event may have its publisher or its listeners in
        another application, so nothing about it can be called missing.
        """
        heard = any(site.active for site in self.listeners)
        if self.externalized or (self.publishers and heard):
            return None
        if heard:
            return "nobody_publishes"
        if any(site.status == "never_runs" for site in self.listeners):
            return None  # reported with the file, which has its own fix
        return "nobody_listens" if self.publishers else "unused"


class _Collector:
    """Builds the flows of one application."""

    def __init__(self, modules: list[ModuleInfo], reader: SourceReader, contracts: str) -> None:
        self.modules = modules
        self.contracts = contracts
        self.files = _application_files(modules, reader)
        self.unloaded = {found.file.path: found for found in unloaded_files(modules)}
        self.flows: dict[str, EventFlow] = {}
        self.source_root = self._source_root()

    def _source_root(self) -> Path | None:
        directory = _find_package_dir(_application(self.modules)) if self.modules else None
        return directory and directory.parents[_application(self.modules).count(".")]

    def _flow(self, name: str, cls: type | None = None) -> EventFlow:
        flow = self.flows.setdefault(name, EventFlow(name))
        flow.externalized = flow.externalized or hasattr(cls, "__modulith_externalized__")
        return flow

    def _module(self, dotted: str) -> str | None:
        """The application module the file imported as *dotted* belongs to."""
        packages = {module.package: module.name for module in self.modules}
        while dotted and dotted not in packages:
            dotted = dotted.rpartition(".")[0]
        return packages.get(dotted)

    def collect(self) -> list[EventFlow]:
        self._listeners()
        self._definitions()
        self._publishers()
        self._manifests()
        flows = [flow for flow in self.flows.values() if not self._is_base_class(flow)]
        for flow in flows:
            flow.publishers.sort(key=lambda site: (site.module or "~", site.location or ""))
            flow.listeners.sort(key=lambda site: (site.module or "~", site.location or ""))
        return sorted(flows, key=lambda flow: (flow.name, flow.type))

    def _is_base_class(self, flow: EventFlow) -> bool:
        """An ``@event`` class only there to be derived from is no event to connect."""
        cls = _loaded(flow.type)
        unused = not flow.publishers and not flow.listeners
        return unused and isinstance(cls, type) and bool(type.__subclasses__(cls))

    # -- listeners ----------------------------------------------------------

    def _listeners(self) -> None:
        live = self._registered()
        # A listener wrapped by another decorator registers under the wrapper's
        # name; it is then recognized by its event.
        renamed: list[tuple[str, SourceFile, Definition]] = []
        for file in self.files:
            for definition in filter(_is_listener, file.decorated):
                if definition.parameter is None:
                    continue
                name, cls = _class(definition.parameter, file)
                flow = self._flow(name, cls)
                if live.pop((name, file.module, definition.qualname), None) is not None:
                    flow.listeners.append(self._site(file, definition))
                else:
                    renamed.append((name, file, definition))
        for name, file, definition in renamed:
            same = [
                key for key, site in live.items() if key[0] == name and file.module in sys.modules
            ]
            if same:
                live.pop(same[0])
                self.flows[name].listeners.append(self._site(file, definition))
            else:
                self.flows[name].listeners.append(self._unregistered(file, definition))
        for (name, _module, _function), site in live.items():
            self.flows[name].listeners.append(site)

    def _registered(self) -> dict[tuple[str, str, str], Site]:
        """The listeners on the event bus by event, module and function."""
        sites: dict[tuple[str, str, str], Site] = {}
        bus = _runtime.event_bus
        if bus is None:
            return sites
        for cls in bus.registered_event_types():
            self._flow(type_name(cls), cls)
            for handler in bus.listeners_for(cls):
                function = getattr(handler, "__modulith_sync_wrapped__", handler)
                named = function if hasattr(function, "__qualname__") else type(function)
                key = (type_name(cls), named.__module__, named.__qualname__)
                location = _listener_location(named)
                sites[key] = Site(
                    self._module(named.__module__),
                    named.__qualname__.replace(".<locals>", ""),
                    self._portable(location) if location else None,
                    "registered",
                )
        return sites

    def _portable(self, location: str) -> str:
        file, _, line = location.rpartition(":")
        root = self.source_root
        if root is None or not Path(file).is_relative_to(root):
            return location
        return f"{Path(file).relative_to(root).as_posix()}:{line}"

    def _site(
        self,
        file: SourceFile,
        definition: Definition,
        status: str = "registered",
        note: str = "",
        fix: str | None = None,
    ) -> Site:
        return Site(
            self._module(file.module),
            definition.qualname.replace(".<locals>", ""),
            f"{file.location}:{definition.line}",
            status,
            note,
            fix,
        )

    def _unregistered(self, file: SourceFile, definition: Definition) -> Site:
        """A listener in the source that is not on the event bus, and why."""
        found = self.unloaded.get(file.path)
        if found is not None and found.imported_at is not None:
            own = found.imported_at == file.location
            note = f"runs once {file.location if own else found.imported_at} "
            return self._site(
                file, definition, "conditional", note + ("runs" if own else "imports it")
            )
        if found is not None:
            accepted = any(
                ignore.rule == "listener-not-imported"
                for ignore in file.ignores.get(found.listeners[0].line, ())
            )
            if accepted:
                return self._site(file, definition, "conditional", "nothing imports it (accepted)")
            note = "never runs: nothing imports this file"
            return self._site(file, definition, "never_runs", note, found.fix)
        if file.module in sys.modules:
            return self._site(file, definition, "conditional", "not registered at startup")
        if self._module(file.module) is None:
            return self._site(
                file, definition, "conditional", f"runs once {file.location} is imported"
            )
        return self._site(file, definition)  # the application was not started

    # -- definitions and publishers -----------------------------------------

    def _definitions(self) -> None:
        for file in self.files:
            for definition in file.classes:
                name = f"{file.module}.{definition.qualname}"
                cls = _loaded(name)
                marked = (
                    _is_event(cls)
                    if isinstance(cls, type)
                    else any(
                        _means(decorator, _event) or _means(decorator, _externalized)
                        for decorator in definition.decorators
                    )
                )
                if marked or name in self.flows:
                    flow = self._flow(name, cls if isinstance(cls, type) else None)
                    flow.location = f"{file.location}:{definition.line}"

    def _publishers(self) -> None:
        in_contracts: list[tuple[str, Site]] = []
        seen: set[tuple[str, Path, str]] = set()
        functions = {f"{file.module}.{name}" for file in self.files for name, _ in file.functions}
        for file in self.files:
            module = self._module(file.module)
            for construction in file.constructions:
                name, cls = _class(construction.target, file)
                direct = construction.passed_to is not None and (
                    _means(construction.passed_to, _publish)
                    or _means(construction.passed_to, _publish_sync)
                )
                # One built at module level is a constant, unless it is published there.
                if not direct and not (
                    construction.function and (name in self.flows or _is_event(cls))
                ):
                    continue
                if name in functions or (name, file.path, construction.function) in seen:
                    continue
                seen.add((name, file.path, construction.function))
                site = Site(
                    module,
                    construction.function.replace(".<locals>", "") or "(module level)",
                    f"{file.location}:{construction.line}",
                    "found",
                )
                if module == self.contracts:
                    in_contracts.append((name, site))
                else:
                    self._flow(name, cls).publishers.append(site)
        # The contracts module builds events to help others publish them; it is
        # the publisher only of what no other module builds.
        others = {name for name, flow in self.flows.items() if flow.publishers}
        for name, site in in_contracts:
            if name not in others:
                self._flow(name).publishers.append(site)

    # -- manifests ----------------------------------------------------------

    def _manifests(self) -> None:
        for module in self.modules:
            manifest = get_manifest(module.package)
            if manifest is None:
                continue
            for event in manifest.publishes:
                flow = self._declared(module, event)
                if all(site.module != module.name for site in flow.publishers):
                    note = "declared in its manifest, not found in the code"
                    flow.publishers.append(Site(module.name, "", None, "declared", note))
            for event in manifest.consumes:
                flow = self._declared(module, event)
                if all(site.module != module.name for site in flow.listeners):
                    note = "declared in its manifest, but it has no listener"
                    flow.listeners.append(Site(module.name, "", None, "declared", note))

    def _declared(self, module: ModuleInfo, event: str) -> EventFlow:
        """The flow a manifest means by the bare class name *event*."""
        cls = _loaded(f"{module.package}.{event}")
        if isinstance(cls, type):
            return self._flow(type_name(cls), cls)
        named = [flow for flow in self.flows.values() if flow.name == event]
        return named[0] if named else self._flow(event)


def event_flows(modules: list[ModuleInfo], contracts_module: str) -> list[EventFlow]:
    """Every event of the application, sorted by class name."""
    with shared_scan() as reader:
        return _Collector(modules, reader, contracts_module).collect()


# ---------------------------------------------------------------------------
# What is not connected, and how all of it reads
# ---------------------------------------------------------------------------

_PROBLEMS = {
    "nobody_listens": "is published, but nobody listens to it",
    "nobody_publishes": "has a listener, but nothing here publishes it",
    "unused": "is never published and has no listener",
}


@dataclass(frozen=True)
class Gap:
    """One thing that is not connected."""

    problem: str
    event: str
    message: str
    location: str | None
    fix: str | None = None


def not_connected(flows: list[EventFlow]) -> list[Gap]:
    """Each event that lacks a publisher or a listener, then each listener that never runs."""
    gaps = []
    for flow in flows:
        if flow.problem is not None:
            message = f"{flow.name} {_PROBLEMS[flow.problem]}"
            # Two classes of one name look alike in every file and never meet.
            twins = [other for other in flows if other is not flow and other.name == flow.name]
            if twins:
                message += f". {twins[0].type} is another class of that name, not this one"
            gaps.append(Gap(flow.problem, flow.type, message, flow.location))
    for flow in flows:
        for site in flow.listeners:
            if site.status == "never_runs":
                file = (site.location or "").rpartition(":")[0]
                message = f"{site.module}.{site.function} never runs: nothing imports {file}"
                gaps.append(Gap("never_runs", flow.type, message, site.location, site.fix))
    return gaps


def render(flows: list[EventFlow], gaps: list[Gap], summary: str) -> str:
    """The terminal view: a block per event, then what is not connected and its fix."""
    rows: list[tuple[str, str, str, str]] = []
    for flow in flows:
        for word, sites in (("from", flow.publishers), ("to", flow.listeners)):
            for site in sites:
                module = site.module or f"({(site.location or '').rpartition(':')[0]})"
                rows.append((word, module, site.function, site.location or ""))
    wide = max((len(module) for _, module, _, _ in rows), default=0)
    long = max((len(function) for _, _, function, _ in rows), default=0)

    lines: list[str] = []
    listed = iter(rows)
    for flow in flows:
        header = f"{flow.name}  {flow.location or flow.type}"
        lines.append(f"{header}  @externalized" if flow.externalized else header)
        for word, sites in (("from", flow.publishers), ("to", flow.listeners)):
            if not sites:
                mark = " " if flow.externalized else "✗"
                here = "nobody in this application" if flow.externalized else "nobody"
                lines.append(f"{mark} {word:<5} {here}")
            for site in sites:
                _, module, function, location = next(listed)
                mark = "✗" if site.status in ("never_runs", "declared") else " "
                row = f"{mark} {word:<5} {module:<{wide}}  {function:<{long}}  {location}"
                lines.append(f"{row.rstrip()}  {site.note}".rstrip())
        lines.append("")
    lines.append(
        f"{summary}. Not connected ({len(gaps)}):" if gaps else f"{summary}, all connected"
    )
    fixes: dict[str, list[str]] = {}
    for gap in gaps:
        line = f"  {gap.message}"
        if gap.fix is None:
            lines.append(f"{line}  ({gap.location})" if gap.location else line)
        else:
            fixes.setdefault(gap.fix, []).append(line)
    for fix, messages in fixes.items():
        lines += [*messages, f"    fix: {fix}"]
    return "\n".join(lines)
