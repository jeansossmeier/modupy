"""Built-in documentation generator.

Produces three artifacts from the live module model:
  1. Mermaid flowchart of the modules, the events and the imports between them
  2. Per-module Markdown "canvas" — public API, events, dependencies
  3. Mermaid sequence diagram of event flows

Who publishes and who listens is read from the code (``modulith/_events.py``);
what a manifest declares on top of that is added.

Why Mermaid over PlantUML:
  - Renders natively on GitHub/GitLab
  - No separate server needed
  - Live editor at mermaid.live for previewing changes
  - Markdown integration (```mermaid blocks)

Output goes to docs/modulith/ by default; redirect it with
``modulith docs --output-dir=DIR``. There is no pyproject knob for it — the
generator writes exactly where the CLI points.
"""

from __future__ import annotations

import hashlib
import logging
import re
from collections import defaultdict
from pathlib import Path

from modulith import ModuleInfo, hookimpl
from modulith.builtin._source import scan_module, shared_scan
from modulith.builtin.verifier import (
    _configured_contracts_module,
    _owning_module,
    _package_dir,
)
from modulith.config import ConfigurationError
from modulith.manifest import get_manifest

from .._events import EventFlow, Site, event_flows

logger = logging.getLogger("modulith.docs")

# The words the lexers of Mermaid's flowcharts and sequence diagrams take for
# their own, which break parsing when used as bare node ids or participant
# names — e.g. a module directory named ``links`` (valid Python package,
# reserved in Mermaid) renders an unparseable diagram. Module names come from
# the pluggable discovery hook, so any valid identifier is possible. Compared
# lowercase.
_MERMAID_RESERVED = frozenset(
    {
        # flowchart / graph
        "end",
        "graph",
        "flowchart",
        "subgraph",
        "direction",
        "style",
        "linkstyle",
        "classdef",
        "class",
        "click",
        "call",
        "href",
        "default",
        "interpolate",
        "_self",
        "_blank",
        "_parent",
        "_top",
        # sequenceDiagram
        "sequencediagram",
        "participant",
        "actor",
        "create",
        "destroy",
        "loop",
        "alt",
        "else",
        "opt",
        "par",
        "par_over",
        "over",
        "and",
        "as",
        "rect",
        "note",
        "activate",
        "deactivate",
        "autonumber",
        "off",
        "title",
        "acctitle",
        "accdescr",
        "box",
        "break",
        "critical",
        "option",
        "link",
        "links",
        "properties",
        "details",
        # names every JavaScript object already has
        "constructor",
        "hasownproperty",
        "isprototypeof",
        "propertyisenumerable",
        "tolocalestring",
        "tostring",
        "valueof",
        "__proto__",
    }
)


def _mermaid_id(name: str) -> str:
    """A Mermaid-safe node/participant id for a module name.

    A name that is a reserved word, or one wrapped in ``m_`` prefixes
    (``end``, ``m_end``, ``m_m_end``), gets one more ``m_``. Prefixing every
    name of that shape keeps the mapping injective: ``end`` becomes ``m_end``
    and a module really called ``m_end`` becomes ``m_m_end``, so two modules
    never share a node. So does a name with a non-ASCII letter, which Mermaid
    takes for the end of a word: ``altísimo`` starts with ``alt``. The display
    label / participant alias still carries the real name, so the rendered
    diagram reads identically while staying parseable.
    """
    bare = name
    while bare.startswith("m_"):
        bare = bare.removeprefix("m_")
    return f"m_{name}" if bare.lower() in _MERMAID_RESERVED or not bare.isascii() else name


def _validate_module_names(modules: list[ModuleInfo]) -> None:
    """Reject module names the docs generator cannot key files by.

    ``ModuleInfo.name`` comes from the pluggable ``modulith_discover_modules``
    hook, so it is user-controllable input, not trusted framework state.
    Validated BEFORE anything is written:

      * duplicate names — canvases are keyed by name, so
        duplicates silently overwrite each other while ``produced`` claims
        both were written; and
      * names that are not a single safe path segment — the
        canvas path ``<output_dir>/modules/<name>.md`` would escape (or nest
        outside) the output directory.
    """
    by_name: dict[str, list[str]] = defaultdict(list)
    for module in modules:
        by_name[module.name].append(module.package)
    duplicates = {name: pkgs for name, pkgs in by_name.items() if len(pkgs) > 1}
    if duplicates:
        details = "; ".join(
            f"{name!r} (packages: {', '.join(pkgs)})" for name, pkgs in sorted(duplicates.items())
        )
        raise ConfigurationError(
            f"duplicate module name(s) in documentation render: {details}. "
            "Canvas files are keyed by module name, so duplicates would "
            "silently overwrite each other — give each module a unique name."
        )

    # Exact-match duplicates are caught above, but names differing only by
    # case still collide on case-insensitive filesystems (macOS default,
    # Windows) — <output_dir>/modules/Orders.md and modules/orders.md are
    # the SAME file there, so one would silently overwrite the other.
    names_by_casefold: dict[str, set[str]] = defaultdict(set)
    for name in by_name:
        names_by_casefold[name.casefold()].add(name)
    colliding_groups = [names for names in names_by_casefold.values() if len(names) > 1]
    if colliding_groups:
        details = "; ".join(
            f"{sorted(names)!r} (packages: "
            f"{', '.join(pkg for name in sorted(names) for pkg in by_name[name])})"
            for names in colliding_groups
        )
        raise ConfigurationError(
            f"module name(s) differing only by case in documentation render: {details}. "
            "Canvas file paths collide on case-insensitive filesystems — "
            "give each module a name that is unique ignoring case."
        )
    for module in modules:
        name = module.name
        if not name or name in (".", "..") or Path(name).name != name or "\\" in name:
            raise ConfigurationError(
                f"module name {name!r} (package {module.package!r}) is not a "
                "safe file name — canvas files are written to "
                "<output_dir>/modules/<name>.md, and this name would escape "
                "or nest outside that directory."
            )


# ---------------------------------------------------------------------------
# The hook entrypoint
# ---------------------------------------------------------------------------


@hookimpl
def modulith_render_documentation(
    modules: list[ModuleInfo],
    output_dir: str,
) -> list[str]:
    """Generate all built-in documentation artifacts.

    Returns the list of files produced (relative to output_dir).

    Raises ConfigurationError — before anything is written — when the module
    set carries duplicate names or a name that is not a safe single path
    segment (see ``_validate_module_names``).
    """
    _validate_module_names(modules)
    with shared_scan():
        flows = _flows(modules)
        documents = {
            "architecture.mmd": _render_architecture_diagram(modules, flows),
            **{f"modules/{m.name}.md": _generated_page(m, flows) for m in modules},
            "events.mmd": _render_event_flow_diagram(modules, flows),
        }

    out = Path(output_dir)
    (out / "modules").mkdir(parents=True, exist_ok=True)
    for name, text in documents.items():
        (out / name).write_text(text, encoding="utf-8")
    return list(documents)


def _generated_page(module: ModuleInfo, flows: list[EventFlow]) -> str:
    """The canvas of *module*, signed so that ``remove_stale_pages`` knows it again."""
    page = _render_module_canvas(module, flows)
    digest = _digest(f"{module.name}.md", page)
    return f"{page}<!-- generated by modulith docs from {module.package} {digest} -->\n"


_SIGNATURE = re.compile(r"<!-- generated by modulith docs from (\S+) ([0-9a-f]+) -->\n\Z")


def _digest(file_name: str, page: str) -> str:
    """Tells an unedited page from an edited one, and from its copy under another name."""
    return hashlib.sha256(f"{file_name}\n{page}".encode()).hexdigest()[:12]


def remove_stale_pages(modules: list[ModuleInfo], output_dir: Path) -> tuple[list[str], list[str]]:
    """Delete the pages of modules that are gone; return the deleted and the unknown ones.

    A page is deleted only when it is, unedited and under its first name, one
    this generator wrote for a module of this application that no longer exists.
    A page of another application is left alone, and any other page without a
    module is returned as unknown.
    """
    current = {module.package for module in modules}
    applications = {package.rpartition(".")[0] for package in current}
    names = {module.name for module in modules}
    removed: list[str] = []
    unknown: list[str] = []
    for path in sorted((output_dir / "modules").glob("*.md")):
        if path.stem in names or path.is_symlink():
            continue
        try:
            page = path.read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError):
            page = ""
        signature = _SIGNATURE.search(page)
        if signature is None or _digest(path.name, page[: signature.start()]) != signature[2]:
            unknown.append(f"modules/{path.name}")
        elif signature[1] not in current and signature[1].rpartition(".")[0] in applications:
            path.unlink()
            removed.append(f"modules/{path.name}")
    return removed, unknown


# ---------------------------------------------------------------------------
# Diagram generation
# ---------------------------------------------------------------------------


def _flows(modules: list[ModuleInfo]) -> list[EventFlow]:
    return event_flows(modules, _configured_contracts_module())


def _reached(flow: EventFlow) -> list[Site]:
    """The listeners of *flow*, without those that never run."""
    return [site for site in flow.listeners if site.status != "never_runs"]


def _publishing(flow: EventFlow, modules: list[ModuleInfo]) -> set[str]:
    """The names of the modules that publish *flow*.

    An event class that nothing here publishes counts as published by the
    module that defines it, except in the configured contracts module.
    """
    if flow.publishers:
        return {site.module for site in flow.publishers if site.module}
    contracts = _configured_contracts_module()
    return {m.name for m in modules if m.name != contracts and _defines(m, flow)}


def _event_edges(modules: list[ModuleInfo], flows: list[EventFlow]) -> list[tuple[str, str, str]]:
    """(publisher, consumer, event) edges between modules, causes before effects."""
    edges: dict[tuple[str, str, str], None] = {}
    for flow in _in_causal_order(flows):
        pairs = {
            (source, target.module)
            for source in _publishing(flow, modules)
            for target in _reached(flow)
            if target.module and source != target.module
        }
        edges.update(dict.fromkeys((src, dst, flow.name) for src, dst in sorted(pairs)))
    return list(edges)


def _in_causal_order(flows: list[EventFlow]) -> list[EventFlow]:
    """*flows* with each event ahead of those its listeners publish.

    Starts from the events no listener publishes, by name; a cycle that nothing
    outside it starts comes last.
    """
    effects = {
        flow.type: [
            effect
            for effect in flows
            if any(
                (source.module, source.function) == (target.module, target.function)
                for source in effect.publishers
                for target in _reached(flow)
                if source.function
            )
        ]
        for flow in flows
    }
    caused = {effect.type for listed in effects.values() for effect in listed}
    ordered: dict[str, EventFlow] = {}
    pending = [flow for flow in flows if flow.type not in caused]
    pending += [flow for flow in flows if flow.type in caused]
    while pending:
        flow = pending.pop(0)
        if flow.type not in ordered:
            ordered[flow.type] = flow
            pending[:0] = effects[flow.type]
    return list(ordered.values())


def _import_edges(modules: list[ModuleInfo]) -> list[tuple[str, str]]:
    """(importer, imported) edges between modules.

    Without those to the contracts module: every module may import it, so they
    would say nothing and hide the rest.
    """
    contracts = _configured_contracts_module()
    seen: set[tuple[str, str]] = set()
    for module in modules:
        for file in scan_module(module).files:
            for record in file.imports:
                owner = _owning_module(record.target_module, modules)
                if owner is not None and owner.name not in (module.name, contracts):
                    seen.add((module.name, owner.name))
    return sorted(seen)


def _render_architecture_diagram(
    modules: list[ModuleInfo], flows: list[EventFlow] | None = None
) -> str:
    """Render a Mermaid flowchart of modules and what connects them.

    A labelled arrow is an event, from the module that publishes it to one that
    consumes it. A plain arrow is an import, from the importing module.
    """
    lines = ["graph TD"]
    for module in modules:
        lines.append(f"  {_mermaid_id(module.name)}[{module.name.title()} Module]")
    for src, dst, event in _event_edges(modules, _flows(modules) if flows is None else flows):
        lines.append(f"  {_mermaid_id(src)} -->|publishes {event}| {_mermaid_id(dst)}")
    for src, dst in _import_edges(modules):
        lines.append(f"  {_mermaid_id(src)} --> {_mermaid_id(dst)}")
    return "\n".join(lines) + "\n"


def _render_module_canvas(module: ModuleInfo, flows: list[EventFlow] | None = None) -> str:
    """Render a single module's canvas as Markdown.

    Output structure:

        # Orders Module

        **Package:** `myapp.orders`

        ## Public API
        - `create_order`
        - `get_order`

        ## Events Published
        - `OrderCreated`
        - `OrderShipped`

        ## Events Consumed
        - `PaymentReceived`

        ## Dependencies
        - `payments` (declared)

        ## Owned Tables
        - `orders`
        - `order_items`

    Public API is what ``__init__.py`` exports: its ``__all__``, else what it
    defines or re-exports, listeners aside. The events come from the code and
    the manifest together. An event class the module defines that no module
    publishes counts as published by it, except in the configured contracts
    module, whose event classes are listed under ``## Events Defined``.
    Dependencies and Owned Tables are what the manifest declares.
    """
    lines = [
        f"# {module.name.title()} Module",
        "",
        f"**Package:** `{module.package}`",
        "",
    ]

    public_api = _public_api(module)
    if public_api:
        lines.append("## Public API")
        lines.extend(f"- `{name}`" for name in public_api)
        lines.append("")

    manifest = get_manifest(module.package)
    flows = _flows([module]) if flows is None else flows
    published, consumed = _introspect_events(module, flows)
    published_heading = "## Events Published"
    if not published and module.name == _configured_contracts_module():
        published = sorted(flow.name for flow in flows if _defines(module, flow))
        published_heading = "## Events Defined"

    if published:
        lines.append(published_heading)
        lines.extend(f"- `{name}`" for name in published)
        lines.append("")
    if consumed:
        lines.append("## Events Consumed")
        lines.extend(f"- `{name}`" for name in consumed)
        lines.append("")

    if manifest is not None:
        if manifest.declared_dependencies:
            lines.append("## Dependencies")
            lines.extend(f"- `{dep}` (declared)" for dep in manifest.declared_dependencies)
            lines.append("")
        if manifest.owns_tables:
            lines.append("## Owned Tables")
            lines.extend(f"- `{t}`" for t in manifest.owns_tables)
            lines.append("")
    elif not public_api and not published and not consumed:
        lines.append("_No manifest declared. Add a `_manifest.py` for richer documentation._")

    internal = _internal_files(module)
    if internal:
        lines.append("## Internal Files")
        lines.extend(f"- `{name}`" for name in internal)
        lines.append("")

    return "\n".join(lines) + "\n"


def _introspect_events(
    module: ModuleInfo, flows: list[EventFlow] | None = None
) -> tuple[list[str], list[str]]:
    """The names of the events *module* publishes and consumes, manifest included."""
    for file in scan_module(module).unreadable:
        logger.warning("docs: skipping %s: it %s", file.path, file.error)
    published: set[str] = set()
    consumed: set[str] = set()
    for flow in _flows([module]) if flows is None else flows:
        if module.name in _publishing(flow, [module]):
            published.add(flow.name)
        if any(site.module == module.name for site in _reached(flow)):
            consumed.add(flow.name)
    return sorted(published), sorted(consumed)


def _defines(module: ModuleInfo, flow: EventFlow) -> bool:
    return flow.location is not None and flow.type.startswith(f"{module.package}.")


def _public_api(module: ModuleInfo) -> list[str]:
    """The names the module's ``__init__.py`` exports."""
    with shared_scan() as reader:
        init = reader.initializer(module.package)
    if init.error is not None:
        logger.warning("docs: %s has no public API to show: it %s", init.path, init.error)
    return init.exports


def _internal_files(module: ModuleInfo) -> list[str]:
    """Private (``_``-prefixed) files/dirs under the module package."""
    root = _package_dir(module.package)
    if root is None:
        return []
    names = {
        file.path.relative_to(root).as_posix()
        for file in scan_module(module).files
        if file.path.name.startswith("_") and file.path.name != "__init__.py"
    }
    for path in root.iterdir():
        if path.is_dir() and path.name.startswith("_") and path.name != "__pycache__":
            names.add(path.name + "/")
    return sorted(names)


def _render_event_flow_diagram(
    modules: list[ModuleInfo], flows: list[EventFlow] | None = None
) -> str:
    """Render a Mermaid sequence diagram of event flows.

    Output structure:

        sequenceDiagram
            participant orders
            participant inventory
            participant payments
            orders->>inventory: OrderCreated
            payments->>orders: PaymentReceived

    Same data source as the architecture diagram, in a different shape:
    sequence diagrams emphasize the temporal flow; component diagrams
    emphasize the topology. An event comes after the one whose listener
    publishes it.
    """
    lines = ["sequenceDiagram"]
    for module in modules:
        pid = _mermaid_id(module.name)
        if pid != module.name:
            # Reserved word ('end' terminates blocks in sequenceDiagram too):
            # sanitized id, real name as the display alias.
            lines.append(f"  participant {pid} as {module.name}")
        else:
            lines.append(f"  participant {module.name}")
    for src, dst, event in _event_edges(modules, _flows(modules) if flows is None else flows):
        lines.append(f"  {_mermaid_id(src)}->>{_mermaid_id(dst)}: {event}")
    return "\n".join(lines) + "\n"


__all__ = ["modulith_render_documentation"]
