"""Keep the application's own Alembic away from modupy's tables.

``alembic revision --autogenerate`` drops every table that is in the database
and not in the application's metadata. modupy's tables are always in that set,
and dropping them destroys undelivered events. Alembic loads ``plugin`` through
the ``alembic.plugins`` entry point, so the application's ``env.py`` needs
nothing.

Alembic loads this module while it is itself half imported, so nothing here
may import Alembic before a function runs.
"""

from __future__ import annotations

import ast
import logging
import os
import re
from collections.abc import Iterator, Set
from importlib.metadata import entry_points
from importlib.util import find_spec
from pathlib import Path
from types import ModuleType
from typing import Any

# Inside the ``alembic.autogenerate.*`` plugins Alembic runs by default.
PLUGIN_NAME = "alembic.autogenerate.modupy"
VERSION_TABLE = "modulith_alembic_version"

# modupy's tables, each with columns it has had since its first version. They tell
# it from an application's own table of the same name. Spelled out so that starting
# Alembic does not import the ORM model and the broker.
TABLES = {
    "broker_message": {"target", "consumer_group", "event_type", "payload"},
    "broker_retained_delivery": {"retained_message_id", "consumer_group", "broker_message_id"},
    "broker_retained_message": {"target", "event_type", "payload", "expires_at"},
    "broker_subscription": {"target", "consumer_group"},
    "event_publications": {"event_type", "payload", "listener", "published_at"},
    "event_publications_archive": {"event_type", "payload", "listener", "published_at"},
    VERSION_TABLE: {"version_num"},
}

logger = logging.getLogger(PLUGIN_NAME)


def keep_modupy_tables(autogen_context: Any, upgrade_ops: Any, schemas: Any) -> Any:
    """Take the drops of modupy's tables, and of their indexes, out of a revision.

    A table the application lists in its own metadata is never proposed for
    dropping. What Alembic proposes for it stays, but for the drop of an index
    that only ``modulith migrate`` creates and the models do not name. The drop
    of a table that only shares its name with one of modupy's stays too.
    """
    from alembic.operations.ops import CreateIndexOp, DropIndexOp, DropTableOp, ModifyTableOps

    if autogen_context.migration_context.version_table == VERSION_TABLE:
        return None  # modupy's own chain is where these tables do change
    changed = [op for op in upgrade_ops.ops if isinstance(op, ModifyTableOps)]
    listed = {
        table.name
        for table in (autogen_context.sorted_tables if changed else ())
        if _is_modupys(table.name, {column.name for column in table.columns})
    }
    for table in changed:
        if table.table_name in listed:
            replaced = {op.index_name for op in table.ops if isinstance(op, CreateIndexOp)}
            table.ops[:] = [
                op
                for op in table.ops
                if not isinstance(op, DropIndexOp) or op.index_name in replaced
            ]
            if table.is_empty():
                upgrade_ops.ops.remove(table)
    kept = {
        (op.schema, op.table_name)
        for op in upgrade_ops.ops
        if isinstance(op, DropTableOp)
        and op.table_name in TABLES
        and _is_modupys(op.table_name, {column.name for column in op.to_table().columns})
    }
    if kept:
        upgrade_ops.ops[:] = [
            op
            for op in upgrade_ops.ops
            if (getattr(op, "schema", None), getattr(op, "table_name", None)) not in kept
        ]
        logger.info(
            "Kept modupy's tables: %s. `modulith migrate` owns them, so this revision "
            "does not drop them",
            ", ".join(sorted(f"{schema}.{name}" if schema else name for schema, name in kept)),
        )
    return None


def _is_modupys(table: str, columns: Set[str | None]) -> bool:
    return table in TABLES and columns >= TABLES[table]


class _Plugin(ModuleType):
    """The loaded entry point: a module with ``setup()``, and an iterable of itself."""

    def __iter__(self) -> Iterator[ModuleType]:
        # Alembic 1.18.0 iterates what the entry point loads; later versions call setup() on it.
        yield self

    @staticmethod
    def setup(plugin: Any) -> None:
        """Register the rule to run after Alembic's own table comparison."""
        from alembic.util import DispatchPriority

        # Its own compare element, so another plugin's STOP does not skip it.
        plugin.add_autogenerate_comparator(
            keep_modupy_tables, "schema", "modupy", priority=DispatchPriority.LAST
        )


plugin = _Plugin("modulith._alembic.plugin")


def application_findings(root: Path) -> list[str]:
    """How the Alembic environment in ``root`` would still drop modupy's tables.

    One message per problem, each with its fix; empty when there is none, or no
    Alembic environment. It only reads files: nothing of the application is
    imported. An environment it cannot read yields no findings either, since
    this advice must not fail the command that asks for it.
    """
    try:
        return _findings(root)
    except Exception:
        logger.debug("cannot check the Alembic environment in %s", root, exc_info=True)
        return []


def _findings(root: Path) -> list[str]:
    found = _application_scripts(root)
    if found is None:
        return []
    env_file, versions = found
    findings = []
    gap = _protection_gap(env_file)
    if gap is not None:
        why, fix = gap
        findings.append(
            "`alembic revision --autogenerate` would drop modupy's tables, with every "
            f"undelivered event in them, because {why}. {fix}"
        )
    for directory in versions:
        for file in sorted(directory.rglob("*.py")):
            dropped = _dropped_on_upgrade(file)
            if dropped:
                findings.append(
                    f"{file} drops modupy's tables ({', '.join(dropped)}), so `alembic upgrade` "
                    "deletes every undelivered event. Delete those lines from its upgrade(), and "
                    "the ones that create the tables again from its downgrade()"
                )
    return findings


def _application_scripts(root: Path) -> tuple[Path, list[Path]] | None:
    """``env.py`` and the revision directories of the Alembic environment configured in ``root``."""
    ini, pyproject = root / "alembic.ini", root / "pyproject.toml"
    if not ini.is_file() and (
        not pyproject.is_file() or "[tool.alembic]" not in pyproject.read_text(encoding="utf-8")
    ):
        return None
    from alembic.config import Config

    config = Config(str(ini), toml_file=str(pyproject))
    scripts = _location(root, config.get_alembic_option("script_location", ""))
    if not (scripts / "env.py").is_file():
        return None  # not a usable environment, which `alembic` itself reports
    versions = [_location(root, given) for given in config.get_version_locations_list() or ()]
    return scripts / "env.py", versions or [scripts / "versions"]


def _location(root: Path, given: str) -> Path:
    """The path of a location in Alembic's configuration.

    Alembic imports the package of a ``package:directory`` location. Here it is
    only looked up: an application may need settings or services to be imported.
    """
    if os.path.isabs(given) or ":" not in given:
        return root / given
    package, *directories = given.split(":")
    top, *inner = package.split(".")
    spec = find_spec(top)
    if spec is None or not spec.submodule_search_locations:
        raise ModuleNotFoundError(f"no package {top!r} for the Alembic location {given!r}")
    return Path(next(iter(spec.submodule_search_locations)), *inner, *directories)


def _protection_gap(env_file: Path) -> tuple[str, str] | None:
    """Why the rule does not run for this environment, and the fix; ``None`` when it runs."""
    env = env_file.read_text(encoding="utf-8", errors="replace")
    if "event_publications" in env:  # the application filters the tables itself
        return None
    if PLUGIN_NAME not in entry_points(group="alembic.plugins").names:
        return (
            f"the installed modupy does not register the {PLUGIN_NAME} plugin",
            "Install modupy again in this environment",
        )
    if "autogenerate_plugins" in env and not re.search(
        rf"[\"'](alembic\.autogenerate\.\*|{re.escape(PLUGIN_NAME)})[\"']", env
    ):
        return (
            f"the autogenerate_plugins list in {env_file} leaves out {PLUGIN_NAME}",
            f'Add "{PLUGIN_NAME}" to that list',
        )
    return None


def _dropped_on_upgrade(revision: Path) -> list[str]:
    """modupy's tables that the ``upgrade()`` of a revision file drops.

    A table that the same file creates, in its ``downgrade()``, with other
    columns than modupy's is the application's own.
    """
    source = revision.read_bytes()
    if b"drop_table" not in source:
        return []
    try:
        tree = ast.parse(source)
    except (SyntaxError, ValueError):
        return []
    own = {
        name
        for name, call in _table_calls(tree, "create_table")
        if not _is_modupys(name, {_first_string(column) for column in call.args[1:]})
    }
    return sorted(
        {
            name
            for function in tree.body
            if isinstance(function, ast.FunctionDef) and function.name.startswith("upgrade")
            for name, _ in _table_calls(function, "drop_table")
            if name in TABLES and name not in own
        }
    )


def _table_calls(tree: ast.AST, operation: str) -> Iterator[tuple[str, ast.Call]]:
    """Each ``op.<operation>("name", ...)`` below ``tree``, with its table name."""
    for call in ast.walk(tree):
        if (
            isinstance(call, ast.Call)
            and isinstance(call.func, ast.Attribute)
            and call.func.attr == operation
        ):
            name = _first_string(call)
            if name is not None:
                yield name, call


def _first_string(node: ast.AST) -> str | None:
    """The first argument of a call, when it is a string literal."""
    if isinstance(node, ast.Call) and node.args and isinstance(node.args[0], ast.Constant):
        value = node.args[0].value
        return value if isinstance(value, str) else None
    return None
