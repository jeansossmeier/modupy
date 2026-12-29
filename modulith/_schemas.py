"""The committed record of event shapes, and what a change to one breaks.

``modulith events --update-schemas`` writes ``.modulith-event-schemas.json``: every
event of the application with its fields as they travel. While that file is
there, ``modulith verify`` and ``modulith doctor`` compare the event classes
with it and name each change that events stored before it, or a process still
running the old version, cannot survive. Without the file nothing is compared.

Version 2 recorded sets as lists and rich enum values as Python strings. Refresh
it with ``modulith events --update-schemas`` before changing those annotations or
the order in which keys are read. Only a fresh record can distinguish those changes.
"""

from __future__ import annotations

import contextlib
import dataclasses
import importlib
import inspect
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
from .serializers import (
    _PLAIN,
    _ChoiceShape,
    _DictShape,
    _dumps,
    _EnumShape,
    _event_hints,
    _hint_tag,
    _is_alias,
    _key_text,
    _Shape,
    _tag_words,
    _UnionShape,
)
from .types import ModuleInfo

SCHEMAS_FILE = ".modulith-event-schemas.json"
_VERSION = 3

# One field: its ``type``, and ``optional`` (it has a default), ``nullable``,
# ``values`` (an enum's or a ``Literal``'s), ``literal``, and a union's ``tagged`` or
# untagged member ``precedence`` where they apply.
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


class _Mode(NamedTuple):
    """How the surrounding annotation and the record version affect a field."""

    tags: bool = True
    key: bool = False
    legacy: bool = False


def event_fields(cls: type, *, legacy: bool = False) -> _Fields:
    """The fields of an event class as they travel."""
    fields: _Fields = {}
    _add_fields(cls, "", fields, (cls,), _Mode(legacy=legacy))
    return fields


def _add_fields(cls: Any, path: str, fields: _Fields, inside: tuple[Any, ...], mode: _Mode) -> None:
    hints, _ = _event_hints(cls)
    for name, key, optional, keyword in _declared(cls):
        at = f"{path}.{key}" if path else key
        if name is None:
            fields[at] = {"type": "constructor input"}
            continue
        _add(_Shape(hints.get(name)), at, fields, inside, mode)
        if optional:
            fields[at]["optional"] = True
        if not keyword:
            fields[at]["keyword"] = False


def _parameters(cls: Any) -> tuple[dict[str, inspect.Parameter], bool]:
    """The named inputs and whether additional keywords are accepted."""
    try:
        params = _signature(cls).parameters.values()
    except (TypeError, ValueError):
        return {}, True  # no evidence that a stored field is refused
    inputs = {p.name: p for p in params if p.kind not in (p.VAR_KEYWORD, p.VAR_POSITIONAL)}
    return inputs, any(p.kind == p.VAR_KEYWORD for p in params)


class _Field(NamedTuple):
    name: str | None  # None for an unstored input
    key: str
    optional: bool
    keyword: bool = True


def _declared(cls: Any) -> Iterator[_Field]:
    """Each stored field and how the reader can pass it to the constructor."""
    if dataclasses.is_dataclass(cls):
        inputs, kwargs = _parameters(cls)
        missing = dataclasses.MISSING
        for field in dataclasses.fields(cls):
            has_default = field.default is not missing or field.default_factory is not missing
            # init=False fields are restored after construction. All others
            # arrive by keyword, even when __init__ was written by hand.
            param = inputs.pop(field.name, None) if field.init else None
            if param is None:
                optional = not field.init or has_default
                keyword = not field.init or kwargs
            else:
                optional = param.default is not param.empty
                keyword = param.kind != param.POSITIONAL_ONLY or (optional and kwargs)
            yield _Field(field.name, field.name, optional, keyword)
        # An InitVar or an extra argument of a custom constructor has no stored value.
        for name, param in inputs.items():
            if param.default is param.empty:
                yield _Field(None, f"__init__({name})", False)
    elif hasattr(cls, "__total__"):  # a TypedDict
        try:  # its own key sets miss a marker in a string annotation
            hints = typing.get_type_hints(cls, include_extras=True)
        except Exception:
            hints = {}
        for name in sorted(cls.__required_keys__ | cls.__optional_keys__):
            marker = typing.get_origin(hints.get(name))
            yield _Field(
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
            yield _Field(name, alias if isinstance(alias, str) else name, not field.is_required())
    else:
        inputs, _ = _parameters(cls)
        for name, param in inputs.items():
            yield _Field(name, name, param.default is not param.empty)


def _add(shape: _Shape, path: str, fields: _Fields, inside: tuple[Any, ...], mode: _Mode) -> None:
    """Record *shape* at *path*, and what it holds below that path."""
    kind, cls = shape.kind, shape.cls
    if kind == "namedtuple" or _is_alias(shape.hint):
        target = cls if kind == "namedtuple" else shape.hint
        if target in inside:
            fields[path] = {"type": f"reference to {_member(target)}"}
            return
        inside = (*inside, target)
    # The writer omits ordinary union tags below abstract containers and named
    # tuples. A TypedDict, though also read leniently, keeps the enclosing mode.
    if shape.late and kind != "typeddict":
        mode = mode._replace(tags=False)
    if kind == "union":
        nullable = type(None) in getattr(shape.named, "__args__", ())
        if len(shape.args) == 1:
            _add(shape.args[0], path, fields, inside, mode)
        else:
            fields[path] = {"type": "union", "tagged": mode.tags}
            if not mode.tags:
                fields[path]["precedence"] = [_member(m.hint) for m in shape.args]
            for member in shape.args:
                _add(member, f"{path}<{_member(member.hint)}>", fields, inside, mode)
        if nullable:
            fields[path]["nullable"] = True
    elif kind == "scalar":
        fields[path] = {"type": cls.__name__}
    elif isinstance(shape, _ChoiceShape):
        fields[path] = _choices(shape, mode)
    elif kind == "list" and not (cls is tuple and shape.hints and shape.hints[-1] is not Ellipsis):
        # Sets discard duplicates and order. Ordered arrays share the list format.
        unordered = not mode.legacy and shape.build in (set, frozenset)
        fields[path] = {"type": "set" if unordered else "list"}
        _add(shape.args[0] if shape.args else _PLAIN, f"{path}[]", fields, inside, mode)
    elif kind in ("list", "namedtuple"):
        members = shape.args if kind == "list" else _positions(cls)
        fields[path] = {"type": f"tuple of {len(members)}"}
        for index, member in enumerate(members):
            _add(member, f"{path}[{index}]", fields, inside, mode)
    elif isinstance(shape, _DictShape):
        fields[path] = {"type": "dict"}
        key, value = shape.args if len(shape.args) == 2 else (_PLAIN, _PLAIN)
        at = f"{path}{{key}}"
        _add(key, at, fields, inside, mode._replace(tags=False, key=True))
        if _can_keep_text(key.real):
            fields[at]["keep_text"] = shape.raw
        _add(value, f"{path}{{}}", fields, inside, mode)
    elif kind in ("dataclass", "typeddict"):
        fields[path] = {"type": "object" if kind == "dataclass" else "typed dict"}
        if cls not in inside:  # a class that holds itself is described once
            subclasses = _subclasses(cls) if kind == "dataclass" else {}
            inside = (*inside, cls, *subclasses.values())
            _add_fields(cls, path, fields, inside, mode)
            for name, subclass in sorted(subclasses.items()):
                fields[f"{path}<{name}>"] = {"type": "object"}
                _add_fields(subclass, f"{path}<{name}>", fields, inside, mode)
    else:
        fields[path] = {"type": "any"}


def _can_keep_text(key: _Shape) -> bool:
    """A raw mapping can skip key conversion if the JSON strings already fit.

    This matters when an earlier member could convert them before a later
    one accepts text. A leading str or Any always keeps the text anyway.
    """
    if not isinstance(key, _UnionShape):
        return False
    for index, member in enumerate(key.leaves):
        if member.cls is str or member.kind == "plain":
            return index > 0
        if isinstance(member, _ChoiceShape) and any(type(v) is str for v in member.choices):
            return index > 0
    return False


def _choices(shape: _ChoiceShape, mode: _Mode) -> _Spec:
    if mode.legacy:
        # Reproduce v2's lossy spelling only while checking a v2 record.
        raw = (getattr(choice, "value", choice) for choice in shape.choices)
        values = [
            v if v is None or isinstance(v, bool | int | float | str) else str(v) for v in raw
        ]
    else:
        values = [json.loads(_dumps(wire)) for wire, _ in shape.sent]
    distinct = {repr(v): v for v in values}
    spec: _Spec = {"type": "enum", "values": [distinct[k] for k in sorted(distinct)]}
    if shape.hints:
        spec["literal"] = True
    if mode.key and isinstance(shape, _EnumShape) and not mode.legacy:
        # Identify the selected member by its wire value, so a Python rename
        # alone does not break the contract. An empty map means no ties.
        sent = {id(member): wire for wire, member in shape.sent}
        spec["key_precedence"] = {
            text: sent[id(member)] for text, member in sorted(shape.ambiguous_keys.items())
        }
    return spec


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
        version = document.get("version")
        if version not in (2, _VERSION):
            raise ConfigurationError(
                f"{path} is not in a format this version of modupy reads "
                f"(version {version!r}, expected 2 or {_VERSION}). {remedy}."
            )
        if _is_record(events := document.get("events")):
            if version == 2:
                # Unloaded events are copied to the next record unchanged.
                # Keep their ambiguous fields identifiable even in a v3 file.
                for fields in events.values():
                    for spec in fields.values():
                        if spec["type"] in ("list", "enum"):
                            spec["version"] = 2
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


def _json(value: Any) -> str:
    """Compare JSON types even within arrays and objects (True == 1 in Python)."""
    return json.dumps(value, sort_keys=True)


def _extra_values(one: _Spec, other: _Spec) -> list[Any]:
    known = {_json(v) for v in other.get("values", ())}
    return [v for v in one.get("values", ()) if _json(v) not in known]


def _changed_enum_keys(old: _Spec, now: _Spec) -> Iterator[str]:
    """An added member can also take over a previously unambiguous key."""
    if "key_precedence" not in old or not now.get("key_precedence"):
        return
    previous = {
        _key_text(v): v for v in old["values"] if v is None or isinstance(v, str | int | float)
    }
    previous.update(old["key_precedence"])
    for text, value in now["key_precedence"].items():
        if text in previous and _json(previous[text]) != _json(value):
            yield text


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
        before = {
            at: spec
            for at, spec in before.items()
            if not any(events.is_unloaded(tag) for tag in _TAG.findall(at))
        }
        legacy = any(spec.get("version") == 2 for spec in before.values())
        if legacy:
            before = {
                at: {k: v for k, v in spec.items() if k != "version"} for at, spec in before.items()
            }
        after = event_fields(cls, legacy=legacy)
        changed = _json(before) != _json(after)
        if not changed and not legacy:
            continue
        breaking = [
            SchemaChange(name, f"{name} {at}", f"{short}{text}", True, location)
            for at, text in _breaking(before, after)
        ]
        changes += breaking
        if not breaking:
            notes = []
            if changed:
                notes.append(
                    f"{short} changed in a way stored events survive{_news(before, after)}"
                )
            if legacy:
                notes.append(
                    f"Refresh the version 2 record of {short} before changing its collections "
                    "or enum values. It cannot distinguish lists from sets or some enum values "
                    "from strings."
                )
            changes.append(
                SchemaChange(name, f"{name} unrecorded", " ".join(notes), False, location)
            )
    for name in sorted(new):
        message = f"{name.rpartition('.')[2]} is not in the record yet."
        changes.append(
            SchemaChange(name, f"{name} unrecorded", message, False, classes[name].location)
        )
    return changes


def _changed(before: _Fields, after: _Fields) -> list[str]:
    """The fields that differ, without those a new field or a base class accounts for."""
    changed = [
        at for at in sorted({*before, *after}) if _json(before.get(at)) != _json(after.get(at))
    ]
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
            if _extra_values(after[at], old[at]):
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
        if before[at]["type"] == "constructor input":
            continue  # no stored field was lost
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
            if after[at]["type"] == "constructor input":
                text = (
                    f" now requires `{at}`, but constructor-only inputs are not stored. "
                    "Give the argument a default."
                )
            elif after.get(_parent(at), {}).get("type") == "typed dict":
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
        if old.get("keyword", True) and not now.get("keyword", True):
            yield (
                at,
                f": the constructor no longer accepts `{at}` as a keyword. "
                f"Stored events pass it by name. Keep the keyword {_DRAINED}.",
            )
        # Version 2 did not say how unions or ambiguous keys were read.
        if "keep_text" in old and "keep_text" in now and old["keep_text"] != now["keep_text"]:
            yield (
                at,
                f": `{at}` changed how text keys are read. Stored keys can change type "
                f"or merge. Keep the original mapping annotation {_DRAINED}.",
            )
        if keys := list(_changed_enum_keys(old, now)):
            yield (
                at,
                f": `{at}` changed which enum member reads {', '.join(map(repr, keys))}. "
                f"Keep the original precedence {_DRAINED}.",
            )
        if "tagged" in old and old["tagged"] != now.get("tagged"):
            yield (
                at,
                f": `{at}` changed how union values are tagged. Stored values can now be "
                f"read as a different type. Keep the original annotation {_DRAINED}.",
            )
        elif order := old.get("precedence"):
            current = now.get("precedence", [])
            if all(member in current for member in order) and current[: len(order)] != order:
                yield (
                    at,
                    f": `{at}` changed the order in which untagged union members are tried. "
                    f"Stored values can change type or merge. Keep the original order {_DRAINED}.",
                )
        dropped = _extra_values(old, now)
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


def _kind(spec: _Spec) -> tuple[Any, str]:
    return spec["type"], _json(spec.get("values"))
