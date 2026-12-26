"""Auto-detection of the application's root package.

Looks for code of the application itself, in priority order:
  1. The nearest caller outside modulith and the stdlib, when it is in a
     package of the project: not installed in site-packages, not a test file,
     not a single file.
  2. The nearest caller, when it is an installed package that imports modulith.
     It is the application or a library the application publishes through, so
     when its source has no listener, a package of the next two that has one
     goes first.
  3. [project].name from pyproject.toml in cwd or parents, when a package of
     that name can be imported. The nearest caller is then a web framework
     (a background task, a new task on uvicorn's loop), a start file beside
     the package, or a test.
  4. The package that registered the first listener, or that defines the
     event being published.
  5. What is left: a single-file application, an installed one, a test file,
     and last [project].name although nothing of that name was found.

Detection runs once during bootstrap and is best-effort: embedded or installed
deployments should set the package explicitly (``configure(package=...)``,
``[tool.modulith].package``, or ``MODULITH_PACKAGE``). If nothing is found,
raise a ConfigurationError with explicit instructions on how to set the package
manually — the error itself documents the API.
"""

from __future__ import annotations

import ast
import importlib.util
import re
import sys
import tomllib
from collections.abc import Iterable
from importlib.machinery import ModuleSpec
from pathlib import Path
from types import FrameType, FunctionType, ModuleType
from typing import Any, NamedTuple

from .config import ConfigurationError, _pyproject_candidates, _read_pyproject_bytes

# Resolved at module load so detection doesn't pay the cost on every call.
# Used to identify and skip frames inside the modulith package itself.
_MODULITH_ROOT = Path(__file__).parent.resolve()

_TEST_FILE = re.compile(r"(test_.*|.*_test|conftest)\.py")
_TEST_FOLDER = re.compile(r"tests?|.*_tests")


class _Code(NamedTuple):
    """The top-level package or file some code belongs to."""

    name: str
    is_package: bool
    is_test: bool
    is_installed: bool
    uses_modulith: bool = False

    @classmethod
    def of(cls, namespace: dict[str, Any], file: str) -> _Code | None:
        """Where the module with this namespace lives, or None for a script or the stdlib."""
        module = str(namespace.get("__name__") or "")
        top, dot, _ = module.partition(".")
        path = Path(file)
        if not top or top == "__main__" or top in sys.stdlib_module_names or _is_stdlib_frame(path):
            return None
        return cls(
            name=top,
            is_package=bool(dot) or "__path__" in namespace,
            is_test=bool(_TEST_FILE.fullmatch(path.name) or _TEST_FOLDER.fullmatch(top)),
            is_installed=not {"site-packages", "dist-packages"}.isdisjoint(path.parts),
        )

    @property
    def is_own(self) -> bool:
        """Whether this is the project's own code, tests aside."""
        return not self.is_test and not self.is_installed


def _project_package_dir(root: Path, package: str) -> Path | None:
    """The directory of *package* in the project at *root*, or in its ``src``.

    Found by its path, without importing anything or asking whether it could be
    imported. As in an import, a directory with ``__init__.py`` wins over one
    without.
    """
    found = [
        directory
        for base in (root, root / "src")
        if (directory := base.joinpath(*package.split("."))).is_dir()
    ]
    return next((d for d in found if (d / "__init__.py").is_file()), found[0] if found else None)


def detect_application_package(seen_modules: Iterable[str] = ()) -> str:
    """Detect the application's root package.

    ``seen_modules`` names modules known to use modulith: the ones that
    registered a listener, then the one defining the event being published.
    See the module docstring for the order. Raises ConfigurationError with
    actionable guidance if nothing is found.
    """
    caller = _detect_from_caller_stack()
    if caller is not None and caller.is_own and caller.is_package:
        return caller.name

    project = _detect_from_pyproject_name()
    seen = [
        code
        for name in seen_modules
        if (module := sys.modules.get(name)) is not None
        and (code := _Code.of(vars(module), getattr(module, "__file__", None) or "")) is not None
    ]
    if caller is not None and caller.is_package and caller.uses_modulith and not caller.is_test:
        named = [caller.name, project, *(c.name for c in reversed(seen) if not c.is_test)]
        return next((name for name in named if name and _has_a_listener(name)), caller.name)

    if project is not None and project not in sys.stdlib_module_names:
        spec = find_module_spec(project)
        if spec is not None and spec.submodule_search_locations is not None:
            return project

    own = [code for code in (caller, *seen) if code is not None and code.is_own]
    for code in (
        *(code for code in own if code.is_package),
        *own,
        *(code for code in seen if not code.is_test),
        caller,
    ):
        if code is not None:
            return code.name
    if project is not None:
        return project

    raise package_not_detected()


def package_not_detected(reason: str = "") -> ConfigurationError:
    """The error when no package can be named, or the only one named cannot be it."""
    # The error message IS the API documentation: users should be able to fix
    # this without leaving the terminal.
    return ConfigurationError(
        f"Could not auto-detect the application package{reason}. Set it explicitly "
        "via one of:\n"
        "  - configure(package='myapp') before any @listener or publish() call\n"
        "  - [tool.modulith].package = 'myapp' in pyproject.toml\n"
        "  - MODULITH_PACKAGE environment variable"
    )


def rests_on_the_event(package: str) -> bool:
    """Whether ``package`` was detected with nothing of the project to confirm it.

    No code of the project made the call, and the project has another name, so
    a module that registered a listener or defines the event is all there was.
    """
    caller = _detect_from_caller_stack()
    return package != _detect_from_pyproject_name() and (
        caller is None or (caller.is_installed and caller.name != package)
    )


def find_module_spec(name: str) -> ModuleSpec | None:
    """The spec of an importable module, or None when it cannot be found."""
    try:
        return importlib.util.find_spec(name)
    except Exception:
        # A dotted name imports its parents, which can raise anything, and a
        # module made by hand has no spec of its own.
        return None


def _detect_from_caller_stack() -> _Code | None:
    """Walk the call stack for the first frame outside modulith and stdlib.

    Uses sys._getframe() rather than inspect.stack() — we walk one frame
    at a time and stop on the first match, avoiding the cost of building
    a full FrameInfo list.
    """
    # frame.f_back narrows back to Optional, so annotate from the start.
    frame: FrameType | None = sys._getframe()
    while frame is not None:
        # Determine the file this frame is executing in.
        try:
            frame_file = Path(frame.f_code.co_filename).resolve()
        except (OSError, ValueError):
            # Some frames (e.g. exec'd code) have no real path. Skip them.
            frame = frame.f_back
            continue
        # Skip frames inside the modulith package — we want the caller. A
        # __main__ frame does not name a package either; fall through.
        if not _is_inside(frame_file, _MODULITH_ROOT):
            code = _Code.of(frame.f_globals, str(frame_file))
            if code is not None:
                return code._replace(uses_modulith=_uses_modulith(frame))
        frame = frame.f_back

    return None


def _uses_modulith(frame: FrameType) -> bool:
    """Whether the frame's module, or the function running in it, imports modulith."""
    names = [
        *frame.f_code.co_names,
        *(
            value.__name__ if isinstance(value, ModuleType) else value.__module__
            for value in list(frame.f_globals.values())
            if type(value) in (FunctionType, ModuleType, type)
        ),
    ]
    return any(str(name).partition(".")[0] == "modulith" for name in names)


def _has_a_listener(package: str) -> bool:
    """Whether a source file of ``package`` imports ``listener`` from modulith."""
    from .builtin._source import _package_portions, parsed_sources

    return any(
        (
            isinstance(node, ast.ImportFrom)
            and (node.module or "").partition(".")[0] == "modulith"
            and any(alias.name == "listener" for alias in node.names)
        )
        or (
            isinstance(node, ast.Attribute)
            and node.attr == "listener"
            and isinstance(node.value, ast.Name)
            and node.value.id == "modulith"
        )
        for directory in _package_portions(package)
        for _, tree in parsed_sources(directory)
        for node in ast.walk(tree)
    )


def _detect_from_pyproject_name() -> str | None:
    """Read [project].name from pyproject.toml. Returns None if absent.

    Raises ConfigurationError for an untrusted pyproject.toml above the cwd,
    as configuration loading does.
    """
    for candidate in _pyproject_candidates():
        try:
            data = tomllib.loads(_read_pyproject_bytes(candidate).decode())
        except (OSError, tomllib.TOMLDecodeError):
            # Unreadable/malformed pyproject — keep walking up the parent chain
            # rather than abandoning detection at the first bad file.
            continue

        name = data.get("project", {}).get("name")
        if name:
            # Distribution names may contain hyphens, but import package
            # names must be valid Python identifiers — the conventional
            # packaging mapping replaces '-' with '_'. (NOT PEP 503, which
            # governs package-index name normalization — hyphens/dots/
            # underscores collapse to '-', the opposite direction.)
            return str(name).replace("-", "_")
        # A pyproject without [project].name isn't a package declaration
        # (e.g. a tooling-only or monorepo-root file); try the next parent.
        continue
    return None


def _is_inside(path: Path, root: Path) -> bool:
    """True if `path` is `root` or a descendant of it."""
    try:
        path.relative_to(root)
        return True
    except ValueError:
        return False


def _is_stdlib_frame(path: Path) -> bool:
    """True if ``path`` is a stdlib file — NOT site-packages/dist-packages.

    Complements the name-based ``sys.stdlib_module_names`` check for stdlib
    modules whose frame name is unusual (frozen bootstrap, runpy). Crucially it
    excludes site-packages/dist-packages: an *installed application* lives
    there, and is what detection falls back to.
    """
    parts = path.parts
    if "site-packages" in parts or "dist-packages" in parts:
        return False
    for prefix in {sys.prefix, sys.base_prefix}:
        if path.is_relative_to(Path(prefix) / "lib"):
            return True
    return False
