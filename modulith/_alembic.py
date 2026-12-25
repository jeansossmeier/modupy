"""Keep the application's own Alembic away from modupy's tables.

``alembic revision --autogenerate`` drops every table that is in the database
and not in the application's metadata. modupy's tables are always in that set,
and dropping them destroys undelivered events. Alembic 1.18 and newer loads
``plugin`` through the ``alembic.plugins`` entry point, so the application's
``env.py`` needs nothing. Older versions have no plugins: there the rule is
registered when ``env.py``, or anything it imports, imports ``modulith``.

Alembic loads this module while it is itself half imported, so nothing here
may import Alembic before a function runs.
"""

from __future__ import annotations

import ast
import inspect
import logging
import re
import sys
from collections.abc import Iterator
from importlib.metadata import entry_points
from importlib.util import find_spec
from pathlib import Path
from types import ModuleType
from typing import Any

# Inside the ``alembic.autogenerate.*`` plugins Alembic runs by default.
PLUGIN_NAME = "alembic.autogenerate.modupy"
VERSION_TABLE = "modulith_alembic_version"

# Spelled out so that starting Alembic does not import the ORM model and the broker.
TABLES = frozenset(
    {
        "broker_message",
        "broker_retained_delivery",
        "broker_retained_message",
        "broker_subscription",
        "event_publications",
        "event_publications_archive",
        VERSION_TABLE,
    }
)

logger = logging.getLogger(PLUGIN_NAME)


def keep_modupy_tables(autogen_context: Any, upgrade_ops: Any, schemas: Any) -> Any:
    """Take the drops of modupy's tables, and of their indexes, out of a revision.

    A table the application lists in its own metadata is never proposed for
    dropping. What Alembic proposes for it stays, but for the drop of an index
    that only ``modulith migrate`` creates and the models do not name.
    """
    from alembic.operations.ops import CreateIndexOp, DropIndexOp, DropTableOp, ModifyTableOps

    if autogen_context.migration_context.version_table == VERSION_TABLE:
        return None  # modupy's own chain is where these tables do change
    for table in [op for op in upgrade_ops.ops if isinstance(op, ModifyTableOps)]:
        if table.table_name in TABLES:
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
        if isinstance(op, DropTableOp) and op.table_name in TABLES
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


def register_without_plugins() -> None:
    """Register the rule on an already imported Alembic that has no plugin system."""
    compare = sys.modules.get("alembic.autogenerate.compare")
    if compare is not None and "alembic.runtime.plugins" not in sys.modules:
        compare.comparators.dispatch_for("schema")(keep_modupy_tables)


def application_findings(root: Path) -> list[str]:
    """How the Alembic environment in ``root`` would still drop modupy's tables.

    One message per problem, each with its fix; empty when there is none, or no
    Alembic environment. It only reads files: neither ``env.py`` nor a revision
    is imported.
    """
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
    try:
        from alembic.config import Config
        from alembic.script import ScriptDirectory
        from alembic.util import CommandError
    except ImportError:
        return None
    options: dict[str, Any] = {}
    if "toml_file" in inspect.signature(Config).parameters:  # Alembic 1.16 and newer
        options["toml_file"] = str(pyproject)
    import_path = list(sys.path)
    try:
        scripts = ScriptDirectory.from_config(Config(str(ini), **options))
    except (CommandError, ValueError):  # not a usable environment, which `alembic` itself reports
        return None
    finally:
        sys.path[:] = import_path  # from_config() adds the environment's prepend_sys_path
    versions = [Path(location) for location in scripts.version_locations or []]
    return Path(scripts.dir, "env.py"), versions or [Path(scripts.dir, "versions")]


def _protection_gap(env_file: Path) -> tuple[str, str] | None:
    """Why the rule does not run for this environment, and the fix; ``None`` when it runs."""
    env = env_file.read_text(encoding="utf-8", errors="replace") if env_file.is_file() else ""
    if "event_publications" in env:  # the application filters the tables itself
        return None
    if find_spec("alembic.runtime.plugins") is None:
        if re.search(r"^\s*(import|from) modulith\b", env, re.MULTILINE):
            return None
        return (
            "this Alembic is older than 1.18 and loads no plugins",
            f"Upgrade Alembic to 1.18 or newer, or add `import modulith` to {env_file}",
        )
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
    """modupy's tables that the ``upgrade()`` of a revision file drops."""
    source = revision.read_bytes()
    if b"drop_table" not in source:
        return []
    try:
        tree = ast.parse(source)
    except (SyntaxError, ValueError):
        return []
    return sorted(
        {
            call.args[0].value
            for function in tree.body
            if isinstance(function, ast.FunctionDef) and function.name.startswith("upgrade")
            for call in ast.walk(function)
            if isinstance(call, ast.Call)
            and isinstance(call.func, ast.Attribute)
            and call.func.attr == "drop_table"
            and call.args
            and isinstance(call.args[0], ast.Constant)
            and isinstance(call.args[0].value, str)
            and call.args[0].value in TABLES
        }
    )
