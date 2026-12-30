"""Which copy of the application's modules a test gets.

Python runs a module once per process, so tests share its listeners and its
in-memory state. For a test that imports the application itself,
``modulith_app`` sets the loaded copy aside and the import makes a new one. A
test whose file already imported the application keeps that copy: another import
of ``OrderCreated`` makes another class, which no listener for the first receives.
What a conftest.py imported when pytest started, such as the settings it changes
for the tests, stays loaded too, unless it registers a listener.
"""

from __future__ import annotations

import dis
import functools
import importlib
import inspect
import sys
from collections.abc import Collection, Iterable, Iterator, Mapping
from contextlib import contextmanager
from itertools import accumulate
from pathlib import Path
from types import CodeType, FunctionType, MethodType, ModuleType
from typing import Any

import pytest

from .builtin._source import imported_on_load
from .discovery import _Code
from .runtime import _runtime

# Modules of the application by whether a second import of them worked. One that
# registers with a library's global registry, such as a Prometheus metric, fails.
_IMPORTABLE_AGAIN = pytest.StashKey[dict[str, bool]]()

# What pytest runs before a function-scoped fixture without being asked for it.
_MODULE_SET_UP = ("setup_module", "setUpModule", "setup_function")
_CLASS_SET_UP = ("setup_class", "setUpClass", "setup_method")

# The hooks of a conftest.py that pytest calls once, before it collects the tests.
_START_HOOKS = ("pytest_configure", "pytest_sessionstart")


_STORES = "modulith.adapters.postgres_outbox"


def _live_stores() -> list[Any]:
    """The SQL stores nobody has disposed of; the last one gets the events of a commit."""
    return list(getattr(sys.modules.get(_STORES), "_store_stack", ()))


@contextmanager
def application_for(
    request: pytest.FixtureRequest,
    test_files: Collection[str],
    imported_by_fixture: Mapping[Any, set[str]],
) -> Iterator[None]:
    """Give the test of ``request`` a runtime and, unless it has one, an application of its own.

    ``test_files`` are those pytest collected; ``imported_by_fixture`` holds what
    the set-up of each fixture imported. On exit the modules and what they set up
    in modulith are as they were found.
    """
    from .testing import _application_package

    application = _Application(request, test_files, imported_by_fixture)
    application.packages.add(_application_package())
    calls = _runtime._reset_for_testing()
    aside = application.set_aside({c.module.__name__ for c in calls if not c.is_setting})
    _runtime.repeat_import_time_calls(
        call
        for call in calls
        if call.is_current
        and (not call.is_setting or call.module.__name__ in application.set_up_by_conftest)
        and application.is_for_this_test(call.module)
    )
    before = set(sys.modules)
    stores = _live_stores()
    try:
        yield
    finally:
        application.packages.add(_application_package())
        # A test may have started several apps before one of them succeeded.
        application.packages.update(_runtime._applications)
        if _live_stores() != stores:
            sys.modules[_STORES]._reset_for_testing(keep=stores)
        calls = list(dict.fromkeys([*calls, *_runtime._reset_for_testing()]))
        application.unload_since(before)
        _load_back(aside)
        _runtime.repeat_import_time_calls(call for call in calls if call.is_current)


def _unload(names: Iterable[str]) -> dict[str, ModuleType]:
    """Make the next import of each module run it again. Returns the modules."""
    modules = {name: sys.modules.pop(name) for name in names}
    for name, module in modules.items():
        siblings, attribute = _siblings(name)
        # ``from parent import child`` reads the attribute before ``sys.modules``.
        if siblings.get(attribute) is module:
            del siblings[attribute]
    return modules


def _load_back(modules: dict[str, ModuleType]) -> None:
    sys.modules.update(modules)
    for name, module in modules.items():
        siblings, attribute = _siblings(name)
        siblings.setdefault(attribute, module)


def _siblings(name: str) -> tuple[dict[str, Any], str]:
    """The namespace of a module's parent package, and the module's name in it."""
    parent, _, attribute = name.rpartition(".")
    return vars(sys.modules[parent]) if parent in sys.modules else {}, attribute


def _modules() -> dict[str, ModuleType]:
    """The loaded modules, without the mocks and the None that tests can put among them."""
    return {name: m for name, m in sys.modules.copy().items() if isinstance(m, ModuleType)}


def _values_in(name: str) -> list[Any]:
    return list(vars(sys.modules[name]).values()) if name in sys.modules else []


def _file(namespace: Mapping[str, Any]) -> str:
    file = namespace.get("__file__")
    return file if isinstance(file, str) else ""


@functools.cache
def _is_own(name: str, file: str) -> bool:
    """Whether the project holds the module's source: no library, and not modulith."""
    code = _Code.of({"__name__": name}, file) if file else None
    return code is not None and not code.is_installed and code.name != "modulith"


@functools.cache
def _imported_on_load(file: str, package: str) -> frozenset[str]:
    try:
        return imported_on_load(Path(file), package)
    except (OSError, SyntaxError, ImportError):  # no source, or none that could have run
        return frozenset()


def _imports_of(namespace: Mapping[str, Any]) -> frozenset[str]:
    """What the import of the module with this namespace imported."""
    return _imported_on_load(_file(namespace), namespace.get("__package__") or "")


@functools.cache
def _names_in(code: CodeType) -> tuple[frozenset[str], frozenset[str], frozenset[str]]:
    """The modules that running ``code`` imports, the globals it uses, and the attributes it can read.

    ``"a.b.c"`` counts as ``a``, ``a.b`` and ``a.b.c``, for ``monkeypatch.setattr("a.b.c", ...)``.
    """
    imported: set[str] = set()
    used: set[str] = set()
    attributes = set(code.co_names)
    for const in code.co_consts:
        if inspect.iscode(const):
            of_const = _names_in(const)
            imported |= of_const[0]
            used |= of_const[1]
            attributes |= of_const[2]
        elif isinstance(const, str) and "." in const:
            imported.update(accumulate(const.split("."), "{}.{}".format))
    for instruction in dis.get_instructions(code):
        if instruction.opname == "IMPORT_NAME":
            imported.add(instruction.argval)
        elif instruction.opname == "LOAD_GLOBAL":
            used.add(instruction.argval)
    return frozenset(imported), frozenset(used), frozenset(attributes)


# What a method or property found on a class wraps its function in.
_WRAPPERS: dict[type, str] = {
    MethodType: "__func__",
    classmethod: "__func__",
    staticmethod: "__func__",
    property: "fget",
    functools.cached_property: "func",
}


def _imported_by_call(function: Any) -> set[str]:
    """What calling ``function`` imports, itself or through the project's code it uses.

    That code is the functions it names, those it reads from a module it names
    or imports, and every method of a class it names, itself or by an instance.
    """
    names: set[str] = set()
    seen: set[object] = set()
    pending: list[tuple[Any, frozenset[str]]] = [(function, frozenset())]
    while pending:
        used, attributes = pending.pop()
        if type(used) in _WRAPPERS:
            used = getattr(used, _WRAPPERS[type(used)])
        kind = type(used)
        if issubclass(kind, ModuleType):
            if (id(used), attributes) not in seen and _is_own(used.__name__, _file(vars(used))):
                seen.add((id(used), attributes))
                pending += [(vars(used).get(name), attributes) for name in attributes]
        elif kind is FunctionType:
            used = inspect.unwrap(used)
            code = getattr(used, "__code__", None)
            if (
                code is None
                or code in seen
                or (seen and not _is_own(used.__module__, code.co_filename))
            ):
                continue
            seen.add(code)
            imported, used_globals, attributes = _names_in(code)
            names |= imported
            values = [*map(used.__globals__.get, used_globals), *map(sys.modules.get, imported)]
            pending += [(value, attributes) for value in values]
        else:
            cls = used if issubclass(kind, type) else kind
            home = sys.modules.get(cls.__module__)
            if id(cls) not in seen and home and _is_own(home.__name__, _file(vars(home))):
                seen.add(id(cls))
                pending += [(m, frozenset()) for base in cls.__mro__ for m in vars(base).values()]
    return names


class _Application:
    """The loaded modules of the application, as one test sees them."""

    def __init__(
        self,
        request: pytest.FixtureRequest,
        test_files: Collection[str],
        imported_by_fixture: Mapping[Any, set[str]],
    ) -> None:
        self.packages: set[str | None] = set()
        self.set_up_by_conftest: set[str] = set()
        self._request = request
        self._test_files = test_files
        self._imported_by_fixture = imported_by_fixture
        self._test_module = getattr(request, "module", None)
        self._plugins = [
            plugin
            for plugin in request.config.pluginmanager.get_plugins()
            if isinstance(plugin, ModuleType) and _is_own(plugin.__name__, _file(vars(plugin)))
        ]

    def is_for_this_test(self, module: ModuleType) -> bool:
        """Whether the test sees ``module``: not another test file or a conftest.py elsewhere."""
        file = _file(vars(module))
        if Path(file).name == "conftest.py":
            return Path(file).parent in self._request.path.parents
        return module is self._test_module or file not in self._test_files

    def set_aside(self, registering: Collection[str]) -> dict[str, ModuleType]:
        """Unload the application, unless the test has objects of it, and return its modules.

        ``registering`` names the modules that registered a listener on import.
        """
        loaded = self._loaded_modules()
        if self._is_held_by_test(loaded):
            return {}
        lasting = self._imported_by_conftest(loaded, registering)
        if not lasting.isdisjoint(registering):
            return {}
        loaded = [name for name in loaded if name not in lasting]
        if self._adds_tables_to_a_lasting_model_base(loaded) or not self._can_import_again(loaded):
            return {}
        self.set_up_by_conftest = lasting
        return _unload(loaded)

    def _imported_by_conftest(
        self, loaded: Collection[str], registering: Collection[str]
    ) -> set[str]:
        """The modules that a conftest.py of the test imported as pytest started.

        Left out are those whose import registers a listener: a test that wants
        to see it run gets a new copy. The packages around a module and what it
        imports itself belong to it, so one of them can register a listener.
        """
        names: set[str] = set()
        for plugin in filter(self.is_for_this_test, self._plugins):
            names |= _imports_of(vars(plugin))
            names = names.union(
                *(_imported_by_call(getattr(plugin, h, None)) for h in _START_HOOKS)
            )
        imports = {
            name: _imports_of(vars(sys.modules[name])).intersection(loaded) for name in loaded
        }
        lead_to_a_listener = set(registering)
        while more := {n for n in loaded if imports[n] & lead_to_a_listener} - lead_to_a_listener:
            lead_to_a_listener |= more
        found: set[str] = set()
        pending = names.intersection(loaded) - lead_to_a_listener
        while pending:
            found |= pending
            parents = {name.rpartition(".")[0] for name in pending}.intersection(loaded)
            pending = parents.union(*(imports[name] for name in pending)) - found
        return found

    def unload_since(self, before: set[str]) -> None:
        """Unload the application's modules that are not in ``before``."""
        new = [name for name in self._loaded_modules() if name not in before]
        if not self._adds_tables_to_a_lasting_model_base(new):
            _unload(new)

    def _loaded_modules(self) -> list[str]:
        """The application's modules, in the order of their import.

        Those of its package, and the project's others that import them: a
        ``main.py`` beside the package, a helper of the tests. Test files and
        plugins of pytest stay out, because pytest has them loaded for good.
        """
        others: dict[str, ModuleType] = {}
        found: set[str] = set()
        prefixes = tuple(f"{package}." for package in self.packages if package)
        for name, module in _modules().items():
            if _file(vars(module)) in self._test_files or module in self._plugins:
                continue
            if f"{name}.".startswith(prefixes):
                found.add(name)
            elif _is_own(name, _file(vars(module))):
                others[name] = module
        while more := {n for n, m in others.items() if found & _imports_of(vars(m))} - found:
            found |= more
        return [name for name in sys.modules if name in found]

    def _is_held_by_test(self, loaded: Collection[str]) -> bool:
        """Whether code of the test already imported one of the ``loaded`` modules.

        That is the top of its file and of the files that define its fixtures, and
        the fixtures and set-up functions that ran before this one.
        """
        ran = [getattr(self._test_module, name, None) for name in _MODULE_SET_UP]
        ran += [getattr(self._request.cls, name, None) for name in _CLASS_SET_UP]
        namespaces = [vars(self._test_module)] if self._test_module else []
        names: set[str] = set()
        info = getattr(self._request.node, "_fixtureinfo", None)
        for fixtures in info.name2fixturedefs.values() if info else ():
            for fixture in fixtures:
                namespaces.append(getattr(inspect.unwrap(fixture.func), "__globals__", {}))
                if getattr(fixture, "cached_result", None) is not None:
                    ran.append(fixture.func)
                    names |= self._imported_by_fixture.get(fixture, set())
        return not names.union(
            *(_imports_of(n) for n in namespaces if _is_own(n.get("__name__", ""), _file(n))),
            *map(_imported_by_call, ran),
        ).isdisjoint(loaded)

    def _can_import_again(self, names: Collection[str]) -> bool:
        """Whether a second import of the modules works, by trying each one once."""
        again = self._request.config.stash.setdefault(_IMPORTABLE_AGAIN, {})
        if untried := [name for name in names if name not in again]:
            modules = _unload(names)
            before = set(sys.modules)
            for name in untried:
                try:
                    importlib.import_module(name)
                except Exception:
                    again[name] = False
                else:
                    again[name] = True
            _unload([name for name in self._loaded_modules() if name not in before])
            _load_back(modules)
            _runtime._reset_for_testing()
        return all(again[name] for name in names)

    def _adds_tables_to_a_lasting_model_base(self, names: Collection[str]) -> bool:
        """Whether the modules define SQLAlchemy tables on a base class that stays loaded.

        Every SQLModel table does. Running such a module again raises "Table
        'orders' is already defined for this MetaData instance".
        """
        table_type = getattr(sys.modules.get("sqlalchemy"), "Table", None)
        if table_type is None:
            return False
        metadata: set[int] = set()
        stay = {name for name, module in _modules().items() if _is_own(name, _file(vars(module)))}
        for name in names:
            for value in _values_in(name):
                table = vars(value).get("__table__") if isinstance(value, type) else value
                if isinstance(table, table_type):
                    metadata.add(id(table.metadata))
                    stay.update(base.__module__ for base in getattr(value, "__mro__", ()))
        return bool(metadata) and any(
            id(value) in metadata
            or (
                isinstance(value, type)
                and id(inspect.getattr_static(value, "metadata", None)) in metadata
            )
            for name in stay.difference(names)
            for value in _values_in(name)
        )
