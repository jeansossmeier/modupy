"""The committed record of event shapes, and what a change to one breaks.

``modulith events --update-schemas`` writes ``.modulith-event-schemas.json``: every
event of the application with its fields as they travel. While that file is
there, ``modulith verify`` and ``modulith doctor`` compare the event classes
with it and name each change that events stored before it, or a process still
running the old version, cannot survive. Without the file nothing is compared.
"""

from __future__ import annotations

import contextlib
import dataclasses
import importlib
import json
import re
import sys
import typing
from collections import defaultdict
from collections.abc import Collection, Iterator
from pathlib import Path
from types import ModuleType
from typing import Any, NamedTuple, TypeGuard

from ._error_text import error_text
from ._events import (
    _and_parents,
    _is_event,
    _loaded,
    application_files,
    application_scans,
    defined_events,
    event_flows,
    late_modules,
    type_name,
)
from .builtin._source import shared_scan
from .config import ConfigurationError, _find_pyproject
from .decorators import _signature
from .runtime import _runtime
from .serializers import _PLAIN, _event_hints, _hint_tag, _Shape, _tag_words
from .types import ModuleInfo

SCHEMAS_FILE = ".modulith-event-schemas.json"
_VERSION = 2

# One field: its ``type``, and ``optional`` (it has a default), ``nullable``,
# ``values`` (an enum's or a ``Literal``'s) and ``literal`` where they apply.
_Spec = dict[str, Any]

# An event's fields by path: ``lines``, ``lines[]`` for its items,
# ``lines[].sku`` for a field of an item and ``lines[]<shop.Gift>`` for an item of
# another class: a member of a union, or a subclass.
_Fields = dict[str, _Spec]


class EventClass(NamedTuple):
    cls: type
    location: str


class NotImported(NamedTuple):
    """A file with event classes whose import failed."""

    location: str
    reason: str
    events: list[str]

    def __str__(self) -> str:
        names = ", ".join(name.rpartition(".")[2] for name in self.events)
        return f"{self.location.rpartition(':')[0]} cannot be imported ({self.reason}), so {names}"


# ---------------------------------------------------------------------------
# The event classes of an application
# ---------------------------------------------------------------------------


class EventClasses(NamedTuple):
    loaded: dict[str, EventClass]  # by dotted name

    # The classes of the source that are not loaded, and the files that cannot
    # be read, by dotted name: what the record says of them still stands.
    unloaded: Collection[str] = frozenset()
    not_imported: Collection[NotImported] = ()

    def is_unloaded(self, name: str) -> bool:
        return any(part in self.unloaded for part in _and_parents(name))


def event_classes(modules: list[ModuleInfo], recorded: Collection[str] = ()) -> EventClasses:
    """The event classes the source defines, and those of *recorded* that no longer are events.

    A class without ``@event`` that something publishes or listens to is an event too:
    it is stored and delivered like the others.

    Startup does not import every file. Under a reader with ``import_errors``
    the others that define one of these classes are imported here.
    """
    with shared_scan() as reader:
        files = application_files(modules, reader)
        # The contracts module matters only for who the publishers are.
        used = {*recorded, *(flow.type for flow in event_flows(modules, contracts_module=""))}
        wanted = {*defined_events(files), *used}
        not_imported = []
        for file in files:
            events = [
                (f"{file.location}:{definition.line}", name)
                for definition in file.classes
                if (name := f"{file.module}.{definition.qualname}") in wanted
                and "<locals>" not in name
            ]
            # Importing a ``__main__`` would run the program.
            if events and reader.import_errors is not None and file.path.stem != "__main__":
                if file.module not in sys.modules and file.module not in reader.import_errors:
                    reader.import_errors[file.module] = _import(file.module)
                if reason := reader.import_errors.get(file.module):
                    names = [name for _, name in events]
                    not_imported.append(NotImported(events[0][0], reason, names))
        loaded: dict[str, EventClass] = {}
        scans = application_scans(modules, reader)
        unloaded = {file.module for scan in scans for file in scan.unreadable}
        for file in files:
            for definition in file.classes:
                name = f"{file.module}.{definition.qualname}"
                cls = _loaded(name)
                if cls is None:
                    unloaded.add(name)
                elif isinstance(cls, type) and (_is_event(cls) or type_name(cls) in used):
                    loaded[type_name(cls)] = EventClass(cls, f"{file.location}:{definition.line}")
    return EventClasses(loaded, unloaded, not_imported)


def _import(module: str) -> str | None:
    """Import *module*, keeping the listeners as startup registered them; the error, if any."""
    before = set(sys.modules)
    bus = _runtime.event_bus
    assert bus is not None  # only a started application is asked for more imports
    handlers, bus._handlers = bus._handlers, defaultdict(list)
    try:
        with contextlib.redirect_stdout(sys.stderr):  # stdout may be JSON
            importlib.import_module(module)
    except (Exception, SystemExit) as exc:
        return error_text(exc)
    finally:
        bus._handlers = handlers
        added = [sys.modules[name] for name in sys.modules.keys() - before]
        late_modules.update(found for found in added if isinstance(found, ModuleType))
    return None


# ---------------------------------------------------------------------------
# The shape of an event class
# ---------------------------------------------------------------------------


def event_fields(cls: type) -> _Fields:
    """The fields of an event class as they travel."""
    fields: _Fields = {}
    _add_fields(cls, "", fields, (cls,))
    return fields


def _add_fields(cls: Any, path: str, fields: _Fields, inside: tuple[type, ...]) -> None:
    hints, _ = _event_hints(cls)
    for name, key, optional in _declared(cls):
        at = f"{path}.{key}" if path else key
        _add(_Shape(hints.get(name)), at, fields, inside)
        if optional:
            fields[at]["optional"] = True


def _declared(cls: Any) -> Iterator[tuple[str, str, bool]]:
    """Each field that travels, its key, and whether an event without it can be read."""
    if dataclasses.is_dataclass(cls):
        missing = dataclasses.MISSING
        for field in dataclasses.fields(cls):
            has_default = field.default is not missing or field.default_factory is not missing
            yield field.name, field.name, has_default or not field.init
    elif hasattr(cls, "__total__"):  # a TypedDict
        try:  # its own key sets miss a marker in a string annotation
            hints = typing.get_type_hints(cls, include_extras=True)
        except Exception:
            hints = {}
        for name in sorted(cls.__required_keys__ | cls.__optional_keys__):
            marker = typing.get_origin(hints.get(name))
            yield (
                name,
                name,
                marker is typing.NotRequired
                or (name in cls.__optional_keys__ and marker is not typing.Required),
            )
    elif hasattr(cls, "__pydantic_validator__"):
        config = cls.model_config
        by_name = config.get("populate_by_name") or config.get("validate_by_name")
        for name, field in cls.model_fields.items():
            alias = None if by_name else field.validation_alias
            yield name, alias if isinstance(alias, str) else name, not field.is_required()
    else:
        try:
            parameters = _signature(cls).parameters.values()
        except (TypeError, ValueError):
            return
        for parameter in parameters:
            if parameter.kind not in (parameter.VAR_POSITIONAL, parameter.VAR_KEYWORD):
                yield parameter.name, parameter.name, parameter.default is not parameter.empty


def _add(shape: _Shape, path: str, fields: _Fields, inside: tuple[type, ...]) -> None:
    """Record *shape* at *path*, and what it holds below that path."""
    kind, cls = shape.kind, shape.cls
    if kind == "union":
        nullable = type(None) in getattr(shape.named, "__args__", ())
        if len(shape.args) == 1:
            _add(shape.args[0], path, fields, inside)
        else:
            fields[path] = {"type": "union"}
            for member in shape.args:
                _add(member, f"{path}<{_member(member.hint)}>", fields, inside)
        if nullable:
            fields[path]["nullable"] = True
    elif kind == "scalar":
        fields[path] = {"type": cls.__name__}
    elif kind == "choice":
        # ``choices`` also holds each value as a dict key would travel.
        values = {repr(value): value for value in _wire_values(shape)}
        fields[path] = {"type": "enum", "values": [values[key] for key in sorted(values)]}
        if shape.hints:
            fields[path]["literal"] = True
    elif kind == "list" and not (cls is tuple and shape.hints and shape.hints[-1] is not Ellipsis):
        fields[path] = {"type": "list"}
        _add(shape.args[0] if shape.args else _PLAIN, f"{path}[]", fields, inside)
    elif kind in ("list", "namedtuple"):
        members = shape.args if kind == "list" else _positions(cls)
        fields[path] = {"type": f"tuple of {len(members)}"}
        for index, member in enumerate(members):
            _add(member, f"{path}[{index}]", fields, inside)
    elif kind == "dict":
        fields[path] = {"type": "dict"}
        key, value = shape.args if len(shape.args) == 2 else (_PLAIN, _PLAIN)
        _add(key, f"{path}{{key}}", fields, inside)
        _add(value, f"{path}{{}}", fields, inside)
    elif kind in ("dataclass", "typeddict"):
        fields[path] = {"type": "object" if kind == "dataclass" else "typed dict"}
        if cls not in inside:  # a class that holds itself is described once
            subclasses = _subclasses(cls) if kind == "dataclass" else {}
            inside = (*inside, cls, *subclasses.values())
            _add_fields(cls, path, fields, inside)
            for name, subclass in sorted(subclasses.items()):
                fields[f"{path}<{name}>"] = {"type": "object"}
                _add_fields(subclass, f"{path}<{name}>", fields, inside)
    else:
        fields[path] = {"type": "any"}


def _subclasses(cls: type) -> dict[str, type]:
    """The classes below *cls* that a field of its type can hold.

    An event among them is recorded by itself. One that its name does not lead
    to, such as a class of a function, cannot be found when a row is read.
    """
    found: dict[str, type] = {}
    subclasses: list[type] = type.__subclasses__(cls)
    for subclass in subclasses:
        if not _is_event(subclass) and _loaded(type_name(subclass)) is subclass:
            found[type_name(subclass)] = subclass
        found |= _subclasses(subclass)
    return found


def _member(hint: Any) -> str:
    """The name of a union's member, the same on every Python version."""
    tag = _hint_tag(hint)
    if re.search(r"\||typing\.(Optional|Union)", tag):
        tag = " ".join(_tag_words(tag))
    return tag.removeprefix("builtins.")


def _positions(cls: Any) -> list[_Shape]:
    hints, _ = _event_hints(cls)
    return [_Shape(hints.get(name)) for name in cls._fields]


def _wire_values(shape: _Shape) -> list[Any]:
    members = shape.hints or [member.value for member in shape.cls.__members__.values()]
    values = [getattr(member, "value", member) for member in members]
    return [
        value if value is None or isinstance(value, bool | int | float | str) else str(value)
        for value in values
    ]


# ---------------------------------------------------------------------------
# The record file
# ---------------------------------------------------------------------------


def record_path() -> Path:
    """The record in the working directory or, when it is not there, beside pyproject.toml."""
    here = Path(SCHEMAS_FILE)
    pyproject = _find_pyproject()
    if here.exists() or pyproject is None or pyproject.parent == Path.cwd():
        return here
    return pyproject.parent / SCHEMAS_FILE


def load_record(path: Path) -> dict[str, _Fields] | None:
    """The recorded events, or None when none were recorded.

    Raises ``ConfigurationError`` for a file that is no such record.
    """
    remedy = (
        "Restore it from version control, or delete it and run `modulith events --update-schemas`"
    )
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None
    except (OSError, ValueError) as exc:
        raise ConfigurationError(f"{path} cannot be read ({exc}). {remedy}.") from exc
    if isinstance(document, dict):
        if document.get("version") != _VERSION:
            raise ConfigurationError(
                f"{path} is not in a format this version of modupy reads "
                f"(version {document.get('version')!r}, expected {_VERSION}). {remedy}."
            )
        if _is_record(events := document.get("events")):
            return events
    raise ConfigurationError(f"{path} is no record of event schemas. {remedy}.")


def _is_record(events: Any) -> TypeGuard[dict[str, _Fields]]:
    return isinstance(events, dict) and all(
        isinstance(fields, dict)
        and all(at and isinstance(spec, dict) and "type" in spec for at, spec in fields.items())
        for fields in events.values()
    )


def write_record(path: Path, events: EventClasses, recorded: dict[str, _Fields]) -> int:
    """Write the record with one field per line, so that a review shows what changed.

    An event that is not loaded keeps its fields of *recorded*. Returns how
    many events the record holds.
    """
    kept = {name: fields for name, fields in recorded.items() if events.is_unloaded(name)}
    entries = kept | {name: event_fields(found.cls) for name, found in events.loaded.items()}
    listing = []
    for name, fields in sorted(entries.items()):
        lines = [f"      {json.dumps(at)}: {json.dumps(fields[at])}" for at in sorted(fields)]
        body = "{\n" + ",\n".join(lines) + "\n    }" if lines else "{}"
        listing.append(f"    {json.dumps(name)}: {body}")
    listed = "{\n" + ",\n".join(listing) + "\n  }" if listing else "{}"
    text = f'{{\n  "version": {_VERSION},\n  "events": {listed}\n}}\n'
    path.write_text(text, encoding="utf-8", newline="\n")
    return len(entries)


# ---------------------------------------------------------------------------
# What a change breaks
# ---------------------------------------------------------------------------


class SchemaChange(NamedTuple):
    """One difference between the record and the event classes."""

    event: str
    subject: str  # what changed, free of wording
    message: str
    breaking: bool
    location: str


_DRAINED = "until nothing stored or in flight has the old form"


def compare(recorded: dict[str, _Fields], events: EventClasses) -> list[SchemaChange]:
    """Every change since *recorded*; the breaking ones each, the others once per event."""
    changes: list[SchemaChange] = []
    classes = events.loaded
    new = classes.keys() - recorded.keys()
    for name, before in sorted(recorded.items()):
        if name not in classes:
            if not events.is_unloaded(name):
                changes.append(_missing_event(name, new, classes))
            continue
        cls, location = classes[name]
        short = name.rpartition(".")[2]
        after = event_fields(cls)
        before = {
            at: spec
            for at, spec in before.items()
            if not any(events.is_unloaded(tag) for tag in _TAG.findall(at))
        }
        breaking = [
            SchemaChange(name, f"{name} {at}", f"{short}{text}", True, location)
            for at, text in _breaking(before, after)
        ]
        changes += breaking
        if not breaking and after != before:
            message = f"{short} changed in a way stored events survive{_news(before, after)}"
            changes.append(SchemaChange(name, f"{name} unrecorded", message, False, location))
    for name in sorted(new):
        message = f"{name.rpartition('.')[2]} is not in the record yet."
        changes.append(
            SchemaChange(name, f"{name} unrecorded", message, False, classes[name].location)
        )
    return changes


def _changed(before: _Fields, after: _Fields) -> list[str]:
    """The fields that differ, without those a new field or a base class accounts for."""
    changed = [at for at in sorted({*before, *after}) if before.get(at) != after.get(at)]
    return [
        at
        for at in changed
        if (_parent(at) not in changed or _parent(at) in before.keys() & after.keys())
        and not any(at.replace(full, base, 1) in changed for full, base in _on_base(at, after))
    ]


def _news(before: _Fields, after: _Fields) -> str:
    """The changed fields, and which of them a process running the old version cannot read.

    An older process ignores a new field of the event itself, and takes any key
    of a typed dict and any value of a ``Literal``.
    """
    old = _renamed_member(before, after)
    unknown = []
    for at in _changed(old, after):
        if at not in old:
            if old.get(_parent(at), {}).get("type") in ("object", "union"):
                unknown.append(at)
        elif at in after and not old[at].get("literal"):
            known = old[at].get("values", ())
            if any(value not in known for value in after[at].get("values", ())):
                unknown.append(at)
    news = _changed(old, after) or _changed(before, after)
    text = f" ({', '.join(f'`{at}`' for at in news)}), and the record does not have it yet."
    if unknown:
        text += (
            f" Processes still running the old version cannot read the new form of "
            f"{', '.join(f'`{at}`' for at in unknown)}: replace them before anything publishes it."
        )
    return text


def _missing_event(name: str, new: set[str], classes: dict[str, EventClass]) -> SchemaChange:
    """A recorded event without a class; takes the one it became out of *new*."""
    short = name.rpartition(".")[2]
    alias = _loaded(name)
    today = type_name(alias) if isinstance(alias, type) else None
    if today not in new:
        today = next((other for other in sorted(new) if other.rpartition(".")[2] == short), None)
    if today is None:
        message = (
            f"{short} ({name}) is gone: stored events of that class cannot be read. "
            f"Keep the class {_DRAINED}."
        )
        return SchemaChange(name, f"{name} gone", message, True, SCHEMAS_FILE)
    new.remove(today)
    moved = today.rpartition(".")[2] == short
    message = (
        f"{short} {'moved' if moved else 'was renamed'} from {name} to {today}: stored events and "
        f"other processes know it by the old {'path' if moved else 'name'}, under which no "
        f"listener receives it any more{', although it can still be imported' if alias else ''}. "
        f"Keep the class {'where it was' if moved else 'under its old name'} {_DRAINED}."
    )
    return SchemaChange(name, f"{name} moved", message, True, classes[today].location)


def _breaking(before: _Fields, after: _Fields) -> list[tuple[str, str]]:
    """Each field a change breaks, with the rest of the sentence its event starts.

    A change to a base class is named once, not again for each subclass.
    """
    found = list(_broken(_renamed_member(before, after), after))
    return [
        (at, text)
        for at, text in found
        if not any(
            (at.replace(full, base, 1), text.replace(full, base)) in found
            for full, base in _on_base(at, before)
        )
    ]


def _broken(before: _Fields, after: _Fields) -> Iterator[tuple[str, str]]:
    comparable = {"", *_same(before, after)}
    gone = [at for at in before if at not in after and _parent(at) in comparable]
    new = [at for at in after if at not in before and _parent(at) in comparable]
    for at in gone:
        in_typed_dict = before.get(_parent(at), {}).get("type") == "typed dict"
        needed = not before[at].get("optional")
        renamed = [
            other
            for other in new
            if _parent(other) == _parent(at) and _kind(after[other]) == _kind(before[at])
        ]
        if at.endswith(">"):
            yield (
                at,
                f": `{_parent(at)}` no longer accepts {at[len(_parent(at)) + 1 : -1]}, which stored "
                f"events can hold. Keep it {_DRAINED}.",
            )
        elif len(renamed) == 1 and sum(_parent(other) == _parent(at) for other in gone) == 1:
            new.remove(renamed[0])
            yield (
                at,
                f" has `{renamed[0]}` instead of `{at}`: events stored before know only `{at}`. "
                f"Keep `{at}`, give `{renamed[0]}` a default, and fill both {_DRAINED}.",
            )
        elif not in_typed_dict:
            also = ", and a process still running the old version needs it" if needed else ""
            yield (
                at,
                f" no longer has `{at}`: its stored values are lost or cannot be read{also}. "
                f"Keep `{at}` {_DRAINED}.",
            )
        elif needed:
            yield (
                at,
                f" no longer has `{at}`, which a process still running the old version needs. "
                f"Keep `{at}` until no such process is left.",
            )
    for at in new:
        if not after[at].get("optional") and not at.endswith(">"):
            if after.get(_parent(at), {}).get("type") == "typed dict":
                text = f" gained `{at}`, which stored events do not have. Mark it `NotRequired`."
            else:
                text = (
                    f" gained `{at}` without a default: events stored before it cannot be read. "
                    f"Give `{at}` a default."
                )
            yield at, text
    for at in sorted(before.keys() & after.keys()):
        old, now = before[at], after[at]
        if old["type"] != now["type"]:
            if _parent(at) in comparable:
                yield (
                    at,
                    f": `{at}` changed from {old['type']} to {now['type']}. Events stored before "
                    f"hold the old type, and a process still running the old version expects it. "
                    f"Keep `{at}` as it was and add a new field with a default.",
                )
            continue
        dropped = [value for value in old.get("values", ()) if value not in now.get("values", ())]
        if dropped:
            yield (
                at,
                f": `{at}` no longer accepts {', '.join(map(repr, dropped))}, which stored events "
                f"can hold. Keep the value {_DRAINED}.",
            )
        if old.get("nullable") and not now.get("nullable"):
            yield (
                at,
                f": `{at}` no longer accepts None, which stored events can hold. "
                f"Keep `| None` {_DRAINED}.",
            )
        if old.get("optional") and not now.get("optional"):
            if after.get(_parent(at), {}).get("type") == "typed dict":
                yield (
                    at,
                    f": `{at}` is required now, and stored events can lack it. "
                    f"Keep it `NotRequired` {_DRAINED}.",
                )
            else:
                yield (
                    at,
                    f": `{at}` lost its default, so events stored before the field existed cannot "
                    f"be read. Keep the default {_DRAINED}.",
                )


# The class in ``lines[]<shop.Gift>.sku``.
_TAG = re.compile(r"<([\w.]+)>")


def _on_base(at: str, fields: _Fields) -> Iterator[tuple[str, str]]:
    """Each start of *at* that ends in a subclass, and the same without that class.

    With the second in place of the first, the path of a subclass's field is
    that of its base's field.
    """
    for tag in _TAG.finditer(at):
        base = at[: tag.start()]
        if tag.end() < len(at) and fields.get(base, {}).get("type") == "object":
            yield at[: tag.end()], base


def _renamed_member(before: _Fields, after: _Fields) -> _Fields:
    """*before* with today's name of each dataclass that is the only one of its union.

    A stored value whose class the union does not name is read as that one.
    """

    def only_dataclass(fields: _Fields, union: str) -> str | None:
        members = [
            at
            for at, spec in fields.items()
            if at.endswith(">") and _parent(at) == union and spec["type"] == "object"
        ]
        return members[0] if len(members) == 1 else None

    for union in [at for at, spec in before.items() if spec["type"] == "union"]:
        old, now = only_dataclass(before, union), only_dataclass(after, union)
        if old is not None and now is not None and old != now and now not in before:
            before = {
                now + at.removeprefix(old) if at.startswith(old) else at: spec
                for at, spec in before.items()
            }
    return before


def _parent(at: str) -> str:
    """The path of the value that holds the one at *at*, "" for a field of the event."""
    if at[-1] in "]}>":
        return at[: at.rindex({"]": "[", "}": "{", ">": "<"}[at[-1]])]
    return at.rpartition(".")[0]


def _same(before: _Fields, after: _Fields) -> set[str]:
    """The paths whose own type did not change, so that what they hold is comparable."""
    return {at for at in before if at in after and before[at]["type"] == after[at]["type"]}


def _kind(spec: _Spec) -> tuple[Any, Any]:
    return spec["type"], spec.get("values")
