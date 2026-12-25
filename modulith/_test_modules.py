"""Which copy of the application's modules a test gets.

Python runs a module once per process, so tests share its listeners and its
in-memory state. For a test that imports the application itself,
``modulith_app`` sets the loaded copy aside and the import makes a new one. A
test whose file already imported the application keeps that copy: another import
of ``OrderCreated`` makes another class, which no listener for the first receives.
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
from types import CodeType, ModuleType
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
    aside = application.set_aside()
    _runtime.repeat_import_time_calls(
        call
        for call in calls
        if call.is_current and not call.is_setting and application.is_for_this_test(call.module)
    )
    before = set(sys.modules)
    stores = _live_stores()
    try:
        yield
    finally:
        application.packages.add(_application_package())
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


def _imported_by_call(function: Any) -> set[str]:
    """What calling ``function`` imports, itself or through the project's functions it uses.

    ``"a.b.c"`` counts as ``a``, ``a.b`` and ``a.b.c``, for ``monkeypatch.setattr("a.b.c", ...)``.
    """
    names: set[str] = set()
    seen: set[CodeType] = set()
    function = inspect.unwrap(function)
    pending = [(function.__code__, function.__globals__)] if inspect.isfunction(function) else []
    while pending:
        code, namespace = pending.pop()
        if code in seen:
            continue
        seen.add(code)
        for const in code.co_consts:
            if inspect.iscode(const):
                pending.append((const, namespace))
            elif isinstance(const, str) and "." in const:
                names.update(accumulate(const.split("."), "{}.{}".format))
        for instruction in dis.get_instructions(code):
            if instruction.opname == "IMPORT_NAME":
                names.add(instruction.argval)
            elif instruction.opname == "LOAD_GLOBAL":
                used = namespace.get(instruction.argval)
                if inspect.isfunction(used) and _is_own(used.__module__, used.__code__.co_filename):
                    pending.append((used.__code__, used.__globals__))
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

    def set_aside(self) -> dict[str, ModuleType]:
        """Unload the application, unless the test has objects of it, and return its modules."""
        loaded = self._loaded_modules()
        if (
            self._is_held_by_test(loaded)
            or self._adds_tables_to_a_lasting_model_base(loaded)
            or not self._can_import_again(loaded)
        ):
            return {}
        return _unload(loaded)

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
