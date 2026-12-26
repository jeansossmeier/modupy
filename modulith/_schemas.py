"""The committed record of event shapes, and what a change to one breaks.

``modulith events --update-schemas`` writes ``.modulith-schemas.json``: every
event of the application with its fields as they travel. While that file is
there, ``modulith verify`` and ``modulith doctor`` compare the event classes
with it and name each change that events stored before it, or a process still
running the old version, cannot survive. Without the file nothing is compared.
"""

from __future__ import annotations

import dataclasses
import json
import re
import typing
from collections.abc import Iterator
from pathlib import Path
from typing import Any, NamedTuple, TypeGuard

from ._events import _application_files, _is_event, _loaded, type_name
from .builtin._source import shared_scan
from .config import ConfigurationError, _find_pyproject
from .decorators import _signature
from .serializers import _PLAIN, _event_hints, _hint_tag, _Shape, _tag_words
from .types import ModuleInfo

SCHEMAS_FILE = ".modulith-schemas.json"
_VERSION = 2

# One field: its ``type``, and ``optional`` (it has a default), ``nullable`` and
# ``values`` (an enum's or a ``Literal``'s) where they apply.
_Spec = dict[str, Any]

# An event's fields by path: ``lines``, ``lines[]`` for its items and
# ``lines[].sku`` for a field of an item.
_Fields = dict[str, _Spec]


class EventClass(NamedTuple):
    cls: type
    location: str


# ---------------------------------------------------------------------------
# The shape of an event class
# ---------------------------------------------------------------------------


def event_classes(modules: list[ModuleInfo]) -> dict[str, EventClass]:
    """Every imported event class the application defines, by its dotted name."""
    found: dict[str, EventClass] = {}
    with shared_scan() as reader:
        for file in _application_files(modules, reader):
            for definition in file.classes:
                cls = _loaded(f"{file.module}.{definition.qualname}")
                if isinstance(cls, type) and _is_event(cls):
                    found[type_name(cls)] = EventClass(cls, f"{file.location}:{definition.line}")
    return found


def event_fields(cls: type) -> _Fields:
    """The fields of an event class as they travel."""
    fields: _Fields = {}
    _add_fields(cls, "", fields, (cls,))
    return fields


def _add_fields(cls: Any, path: str, fields: _Fields, inside: tuple[type, ...]) -> None:
    hints, _ = _event_hints(cls)
    for name, optional in _declared(cls):
        at = f"{path}.{name}" if path else name
        _add(_Shape(hints.get(name)), at, fields, inside)
        if optional:
            fields[at]["optional"] = True


def _declared(cls: Any) -> Iterator[tuple[str, bool]]:
    """Each field that travels, and whether an event without it can be read."""
    if dataclasses.is_dataclass(cls):
        missing = dataclasses.MISSING
        for field in dataclasses.fields(cls):
            has_default = field.default is not missing or field.default_factory is not missing
            yield field.name, has_default or not field.init
    elif hasattr(cls, "__total__"):  # a TypedDict
        try:  # its own key sets miss a marker in a string annotation
            hints = typing.get_type_hints(cls, include_extras=True)
        except Exception:
            hints = {}
        for name in sorted(cls.__required_keys__ | cls.__optional_keys__):
            marker = typing.get_origin(hints.get(name))
            yield (
                name,
                marker is typing.NotRequired
                or (name in cls.__optional_keys__ and marker is not typing.Required),
            )
    else:
        try:
            parameters = _signature(cls).parameters.values()
        except (TypeError, ValueError):
            return
        for parameter in parameters:
            if parameter.kind not in (parameter.VAR_POSITIONAL, parameter.VAR_KEYWORD):
                yield parameter.name, parameter.default is not parameter.empty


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
            _add_fields(cls, path, fields, (*inside, cls))
    else:
        fields[path] = {"type": "any"}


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

    The hashes that versions up to 0.13 kept in this file say nothing about
    fields, so they count as no record. Raises ``ConfigurationError`` for a
    file that is neither.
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
        if all(isinstance(value, str) for value in document.values()):
            return None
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


def write_record(path: Path, classes: dict[str, EventClass]) -> None:
    """Write the record with one field per line, so that a review shows what changed."""
    events = []
    for name in sorted(classes):
        fields = event_fields(classes[name].cls)
        lines = [f"      {json.dumps(at)}: {json.dumps(fields[at])}" for at in sorted(fields)]
        body = "{\n" + ",\n".join(lines) + "\n    }" if lines else "{}"
        events.append(f"    {json.dumps(name)}: {body}")
    listed = "{\n" + ",\n".join(events) + "\n  }" if events else "{}"
    text = f'{{\n  "version": {_VERSION},\n  "events": {listed}\n}}\n'
    path.write_text(text, encoding="utf-8", newline="\n")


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


def compare(recorded: dict[str, _Fields], classes: dict[str, EventClass]) -> list[SchemaChange]:
    """Every change since *recorded*; the breaking ones each, the others once per event."""
    changes: list[SchemaChange] = []
    new = classes.keys() - recorded.keys()
    for name, before in sorted(recorded.items()):
        if name not in classes:
            changes.append(_missing_event(name, new, classes))
            continue
        cls, location = classes[name]
        short = name.rpartition(".")[2]
        after = event_fields(cls)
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


def _news(before: _Fields, after: _Fields) -> str:
    """The changed fields, and which of them a process running the old version cannot read."""
    news = sorted(at for at in after if after[at] != before.get(at))
    unknown = [
        at
        for at in news
        if (at not in before and _parent(at))
        or any(value not in before[at].get("values", ()) for value in after[at].get("values", ()))
    ]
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
    moved = next((other for other in sorted(new) if other.rpartition(".")[2] == short), None)
    if moved:
        new.remove(moved)
        message = (
            f"{short} moved from {name} to {moved}: stored events and other processes know it "
            f"by the old path, which no longer reads them. Keep the class where it was {_DRAINED}."
        )
        return SchemaChange(name, f"{name} moved", message, True, classes[moved].location)
    message = (
        f"{short} ({name}) is gone: stored events of that class cannot be read. "
        f"Keep the class {_DRAINED}."
    )
    return SchemaChange(name, f"{name} gone", message, True, SCHEMAS_FILE)


def _breaking(before: _Fields, after: _Fields) -> Iterator[tuple[str, str]]:
    """Each field a change breaks, with the rest of the sentence its event starts."""
    comparable = {"", *_same(before, after)}
    gone = [at for at in before if at not in after and _parent(at) in comparable]
    new = [at for at in after if at not in before and _parent(at) in comparable]
    for at in gone:
        renamed = [
            other
            for other in new
            if _parent(other) == _parent(at) and _kind(after[other]) == _kind(before[at])
        ]
        if len(renamed) == 1 and sum(_parent(other) == _parent(at) for other in gone) == 1:
            new.remove(renamed[0])
            yield (
                at,
                f" has `{renamed[0]}` instead of `{at}`: events stored before know only `{at}`. "
                f"Keep `{at}`, give `{renamed[0]}` a default, and fill both {_DRAINED}.",
            )
        elif at.endswith(">"):
            yield (
                at,
                f": `{_parent(at)}` no longer accepts {at[len(_parent(at)) + 1 : -1]}, which stored "
                f"events can hold. Keep it {_DRAINED}.",
            )
        else:
            yield (
                at,
                f" no longer has `{at}`: its stored values are lost or cannot be read, and a "
                f"process still running the old version needs it. Keep `{at}` {_DRAINED}.",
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
            yield (
                at,
                f": `{at}` lost its default, so events stored before the field existed cannot be "
                f"read. Keep the default {_DRAINED}.",
            )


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
