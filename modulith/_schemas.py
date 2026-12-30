"""The committed record of event shapes, and what a change to one breaks.

``modulith events --update-schemas`` writes ``.modulith-event-schemas.json``: every
event of the application with its fields as they travel. While that file is
there, ``modulith verify`` and ``modulith doctor`` compare the event classes
with it and name each change that events stored before it, or a process still
running the old version, cannot survive. Without the file nothing is compared.

Version 2 recorded sets as lists and rich enum values as Python strings. Run
``modulith events --migrate-schemas`` before changing those annotations or the
order in which keys are read. Only a fresh record can distinguish those changes.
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
from enum import Enum
from pathlib import Path
from types import ModuleType, UnionType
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
    _UNION_TAG,
    _ChoiceShape,
    _DictShape,
    _dumps,
    _EnumShape,
    _event_hints,
    _hint_tag,
    _is_alias,
    _key_text,
    _ListShape,
    _Reader,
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
    raw: bool = False
    # Can a sibling force a raw collection to read every item?
    may_convert: bool = False
    recorded: Collection[str] | None = None


def event_fields(cls: type, *, legacy: bool = False) -> _Fields:
    """The fields of an event class as they travel."""
    fields: _Fields = {}
    _add_fields(cls, "", fields, {cls: ""}, _Mode(legacy=legacy))
    return fields


def _add_fields(cls: Any, path: str, fields: _Fields, inside: dict[Any, str], mode: _Mode) -> None:
    hints, _ = _event_hints(cls)
    if mode.legacy:
        # v2 stopped at a repeated object, not an alias leading back to it.
        # Keep the cycle guard within a field for purely recursive aliases.
        inside = {t: inside[t] for t in inside if isinstance(t, type) and not issubclass(t, tuple)}
    # V2 recorded declaration defaults. Only existing fields need that
    # projection. A row missing a new field must satisfy today's constructor.
    defaults = (
        {field.key: field.optional for field in _declared(cls, legacy=True)}
        if mode.recorded is not None and dataclasses.is_dataclass(cls)
        else {}
    )
    projection = mode.legacy and mode.recorded is None
    for name, key, optional, keyword in _declared(cls, legacy=projection):
        at = f"{path}.{key}" if path else key
        if name is None:
            fields[at] = {"type": "constructor input"}
            continue
        _add(_Shape(hints.get(name)), at, fields, inside, mode)
        if mode.recorded is not None and at in mode.recorded:
            optional = defaults.get(key, optional)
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


def _declared(cls: Any, *, legacy: bool = False) -> Iterator[_Field]:
    """Each stored field and how the reader can pass it to the constructor."""
    if dataclasses.is_dataclass(cls):
        inputs, kwargs = ({}, True) if legacy else _parameters(cls)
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


def _add(shape: _Shape, path: str, fields: _Fields, inside: dict[Any, str], mode: _Mode) -> None:
    """Record *shape* at *path*, and what it holds below that path."""
    kind, cls = shape.kind, shape.cls
    if kind == "namedtuple" or _is_alias(shape.hint):
        target = cls if kind == "namedtuple" else shape.hint
        if target in inside:
            fields[path] = (
                {"type": f"reference to {_member(target)}"}
                if mode.legacy
                else {"type": "reference", "target": inside[target]}
            )
            return
        inside = {**inside, target: path}
    # The writer omits ordinary union tags below abstract containers and named
    # tuples. A TypedDict, though also read leniently, keeps the enclosing mode.
    if shape.late and kind != "typeddict":
        mode = mode._replace(tags=False)
    if kind == "union":
        nullable = type(None) in getattr(shape.named, "__args__", ())
        if len(shape.args) == 1:
            _add(shape.args[0], path, fields, inside, mode)
        else:
            names = _member_names(shape.args, mode)
            fields[path] = _union_spec(shape, names, mode)
            for name, member in zip(names, shape.args, strict=True):
                child = mode
                if mode.raw and any(
                    other is not member and not other.real.forms <= other.real.fitting
                    for other in shape.args
                ):
                    child = mode._replace(may_convert=True)
                _add(member, f"{path}<{name}>", fields, inside, child)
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
        assert isinstance(shape, _ListShape)
        mode = mode._replace(
            raw=shape.raw or (mode.raw and cls is list),
            may_convert=not shape.raw and mode.may_convert,
        )
        _add(shape.args[0] if shape.args else _PLAIN, f"{path}[]", fields, inside, mode)
    elif kind in ("list", "namedtuple"):
        members = shape.args if kind == "list" else _positions(cls)
        fields[path] = {"type": f"tuple of {len(members)}"}
        for index, member in enumerate(members):
            _add(member, f"{path}[{index}]", fields, inside, mode._replace(raw=False))
    elif isinstance(shape, _DictShape):
        fields[path] = {"type": "dict"}
        key, value = shape.args if len(shape.args) == 2 else (_PLAIN, _PLAIN)
        if not mode.legacy:
            fields[path]["envelope"] = shape.tag if _can_escape(shape, mode) else None
        at = f"{path}{{key}}"
        _add(key, at, fields, inside, mode._replace(tags=False, key=True, raw=False))
        # A containing Sequence can keep even a concrete dict as parsed JSON.
        # Any key or value that does not fit forces conversion of the entire map.
        raw = (shape.raw or (mode.raw and cls is dict)) and (
            shape.texts or id(str) in key.real.fitting
        )
        # A Mapping can make its own decision even when its enclosing
        # Sequence has to read every item (for example, a sibling Decimal).
        may_convert = not shape.raw and mode.may_convert
        if not mode.legacy and _can_keep_text(key.real):
            fields[at]["raw_keys"] = raw and _fits_json(shape.value)
        if not mode.legacy and isinstance(key.real, _UnionShape):
            always_raw = raw and not may_convert and shape.value.forms <= shape.value.fitting
            fields[at].update(_enum_key_rules(key.real, always_raw))
        _add(value, f"{path}{{}}", fields, inside, mode._replace(raw=raw, may_convert=may_convert))
    elif kind in ("dataclass", "typeddict"):
        fields[path] = {"type": "object" if kind == "dataclass" else "typed dict"}
        if cls in inside:
            if not mode.legacy:
                fields[path]["target"] = inside[cls]
        else:
            subclasses = _subclasses(cls) if kind == "dataclass" else {}
            inside = {**inside, cls: path}
            inside.update({subclass: f"{path}<{name}>" for name, subclass in subclasses.items()})
            mode = mode._replace(raw=kind == "typeddict", may_convert=False)
            count = len(fields)
            _add_fields(cls, path, fields, inside, mode)
            if not mode.legacy and len(fields) == count:
                # Older records could not distinguish an empty leaf from
                # a recursive edge. The event itself has target "", not null.
                fields[path]["target"] = None
            for name, subclass in sorted(subclasses.items()):
                fields[f"{path}<{name}>"] = {"type": "object"}
                _add_fields(subclass, f"{path}<{name}>", fields, inside, mode)
    else:
        fields[path] = {"type": "any"}


def _union_spec(shape: _Shape, names: list[str], mode: _Mode) -> _Spec:
    if mode.legacy:
        return {"type": "union"}
    union = shape.real
    assert isinstance(union, _UnionShape)
    # _UnionShape._must_name protects both dataclasses and competing dictionaries,
    # even where a collection suppresses ordinary tags. Keys never carry tags.
    bare = [
        (name, member.real)
        for name, member in zip(names, union.args, strict=True)
        if mode.key or not union.has_dataclass or member.target.kind not in ("dataclass", "dict")
    ]
    if mode.tags or not bare:
        return {"type": "union", "tagged": True}
    spec: _Spec = {"type": "union", "tagged": False, "precedence": [name for name, _ in bare]}
    if mode.raw:
        # A raw collection returns its JSON unchanged when every item fits.
        # A new member can make an older member's wire form fit without decoding.
        spec["raw"] = sorted(
            name
            for name, member in bare
            if any(_can_skip(member, other) for _, other in bare if other is not member)
        )
    return spec


def _can_skip(
    source: _Shape, other: _Shape, seen: frozenset[tuple[int, int]] = frozenset()
) -> bool:
    """Can another alternative accept JSON that the source would convert?"""
    pair = source.serial, other.serial
    if pair in seen:
        return False
    seen = seen | {pair}
    if isinstance(source, _UnionShape):
        return any(_can_skip(leaf, other, seen) for leaf in source.leaves)
    if isinstance(other, _UnionShape):
        return any(_can_skip(source, leaf, seen) for leaf in other.leaves)
    if isinstance(source, _ChoiceShape):
        return any(not source.fits(v, {}) and other.fits(v, {}) for v, _ in source.sent)
    if source.forms & (other.fitting - source.fitting):
        return True
    if isinstance(other, _ChoiceShape) and source.kind == "scalar":
        for value in other.choices:
            if id(type(value)) in source.forms and not source.fits(value, {}):
                with contextlib.suppress(ValueError, TypeError, ArithmeticError):
                    if source.fits(source.read(value, _Reader()), {}):
                        return True
    if isinstance(source, _ListShape) and isinstance(other, _ListShape):
        if source.item and other.item and (other.cls is list or other.raw):
            return _can_skip(source.item, other.item, seen)
    if isinstance(source, _DictShape) and isinstance(other, _DictShape):
        if (other.cls is dict or other.raw) and id(str) in other.key.fitting:
            return id(str) not in source.key.fitting or _can_skip(source.value, other.value, seen)
    return False


def _can_escape(shape: _DictShape, mode: _Mode) -> bool:
    """Could a literal dictionary be mistaken for this annotation's own envelope?"""
    if len(shape.hints) != 2 or (mode.tags and isinstance(shape.value, _UnionShape)):
        return False
    return shape.value.fits(shape.tag, {}) and all(
        shape.key.fits(key, {}) for key in (_UNION_TAG, "value")
    )


def _fits_json(shape: _Shape) -> bool:
    """Can a nonempty mapping contain a value that fits without decoding?"""
    if shape.fitting or shape.kind in ("list", "dict", "typeddict"):
        return True
    if isinstance(shape, _UnionShape):
        return any(_fits_json(leaf) for leaf in shape.leaves)
    return isinstance(shape, _ChoiceShape) and any(shape.fits(v, {}) for v, _ in shape.sent)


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


def _enum_key_rules(key: _UnionShape, always_raw: bool) -> _Spec:
    """An earlier enum can claim another member's keys, even padded integers."""
    enums = [m for m in key.leaves if isinstance(m, _EnumShape)]
    if not enums or always_raw:
        return {}
    fallback = {}
    for member in key.leaves:
        if isinstance(member, _EnumShape):
            fallback[_member(member.hint)] = member._numbered
        elif member.kind in ("plain", "choice") or member.cls in (str, bool, int, float):
            break  # All integer spellings are already taken.
    rules: _Spec = {"enum_fallback": fallback}
    choices = [m for m in key.leaves if isinstance(m, _ChoiceShape)]
    # Use the codec's order for finite competing keys. Never run an enum's
    # custom _missing_ hook merely to record or verify an annotation.
    scalars = [m for m in key.leaves if m.kind in ("scalar", "plain")]
    if (len(choices) > 1 or scalars) and not any(m._custom_lookup for m in enums):
        texts = sorted({text for choice in choices for text in choice.keys})
        rules["enum_keys"] = {text: _member(type(key.read_key(text, _Reader()))) for text in texts}
        # Include the owner before an enum gained this spelling. In particular
        # Text = str and Number = int have no useful name in the outer union.
        rules["scalar_keys"] = {
            text: owner for text in texts if (owner := _scalar_key(scalars, text)) is not None
        }
    return rules


def _scalar_key(scalars: list[_Shape], text: str) -> str | None:
    for member in scalars:
        with contextlib.suppress(ValueError, TypeError, ArithmeticError):
            value = member.read_key(text, _Reader())
            if _key_text(value) == text:
                return _member(type(value))
    return None


def _value_shape(value: Any) -> Any:
    """Types erased by JSON, down to the leaves of a rich enum value."""
    name = _member(type(value))
    if isinstance(value, (tuple, list, set, frozenset)):
        return [name, [_value_shape(item) for item in value]]
    if isinstance(value, dict):
        return [
            name,
            {_key_text(k): [_value_shape(k), _value_shape(v)] for k, v in value.items()},
        ]
    if isinstance(value, Enum):
        return [name, _value_shape(value.value)]
    return name


def _literal_readers(shape: _ChoiceShape, key: bool) -> _Spec:
    """The first literal for each spelling wins, including across enum classes."""
    readers: _Spec = {}
    for wire, choice in shape.sent:
        if key:
            if isinstance(wire, (list, dict)):
                continue
            choice = shape.keys.get(_key_text(wire), choice)
        # A key's text alone cannot distinguish a member with value 1 from "1".
        selected = [_value_shape(choice), _key_text(choice) if key else wire]
        readers.setdefault(_dumps(wire), selected)
    return dict(sorted(readers.items()))


def _enum_readers(shape: _EnumShape, values: list[Any], key: bool) -> _Spec:
    """Which Python values are reconstructed from otherwise identical JSON.

    Ordinary enum values need no extra data. An actual JSON value can beat
    a tuple or date even if the latter was declared first. Keys have their
    own precedence. A change of member name alone is harmless.
    """
    # Only record values that need reconstruction. A null reader means a
    # matching native value takes priority, including inside arrays or objects.
    readers: _Spec = {}
    native = set()
    for value, (_, member) in zip(values, shape.sent, strict=True):
        if key and isinstance(value, (list, dict)):
            continue
        wire = _dumps(value)
        if type(member.value) is type(value) and member.value == value:
            native.add(wire)
            continue
        if key:
            selected = shape.ambiguous_keys.get(_key_text(value), member)
            readers[wire] = None if selected.value == value else _member(type(selected.value))
        else:
            readers.setdefault(wire, _value_shape(member.value))
    if not key:
        for wire in native.intersection(readers):
            readers[wire] = None
    return dict(sorted(readers.items()))


def _choices(shape: _ChoiceShape, mode: _Mode) -> _Spec:
    if mode.legacy:
        # Reproduce v2's lossy spelling only while checking a v2 record.
        members = shape.hints or [member.value for member in shape.cls.__members__.values()]
        raw = (getattr(choice, "value", choice) for choice in members)
        values = [
            v if v is None or isinstance(v, bool | int | float | str) else str(v) for v in raw
        ]
    else:
        values = [json.loads(_dumps(wire)) for wire, _ in shape.sent]
    distinct = {repr(v): v for v in values}
    spec: _Spec = {"type": "enum", "values": [distinct[k] for k in sorted(distinct)]}
    if shape.hints:
        spec["literal"] = True
        if not mode.legacy:
            spec["enum_readers"] = _literal_readers(shape, mode.key)
    if not mode.legacy and isinstance(shape, _EnumShape):
        readers = _enum_readers(shape, values, mode.key)
        # A rich key can also displace a native key. Record the empty case
        # to distinguish a known native reader from a pre-migration record.
        if readers or mode.key:
            spec["enum_readers"] = readers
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


def _member_names(members: tuple[_Shape, ...], mode: _Mode) -> list[str]:
    """Keep the compact v3 names wherever they distinguish all alternatives."""
    names = [_member(m.hint) for m in members]
    if mode.legacy or len(set(names)) == len(names):
        return names
    return [
        _structural_name(m.hint) if names.count(name) > 1 else name
        for name, m in zip(names, members, strict=True)
    ]


def _structural_name(hint: Any) -> str:
    """Only a nested union is unordered. Other argument positions are significant."""
    origin = typing.get_origin(hint)
    if origin is None:
        return _member(hint)
    args = [_structural_name(arg) for arg in typing.get_args(hint)]
    if origin in (typing.Union, UnionType):
        return " | ".join(sorted(args))
    outer = _hint_tag(hint).partition("[")[0]
    return f"{outer}[{', '.join(args)}]"


def _member(hint: Any) -> str:
    """The name of a union's member, the same on every Python version."""
    return _compact_name(_hint_tag(hint))


def _compact_name(tag: str) -> str:
    """The spelling used before generic arguments were disambiguated."""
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
                # Even an event with only scalar fields used different rules
                # for defaults. Retain the format when copying unloaded events.
                for fields in events.values():
                    _mark_v2(fields)
            return events
    raise ConfigurationError(f"{path} is no record of event schemas. {remedy}.")


def _is_record(events: Any) -> TypeGuard[dict[str, _Fields]]:
    return isinstance(events, dict) and all(
        isinstance(fields, dict)
        and all(at and isinstance(spec, dict) and "type" in spec for at, spec in fields.items())
        for fields in events.values()
    )


def _mark_v2(fields: _Fields) -> None:
    for spec in fields.values():
        spec["version"] = 2


def _is_v2(fields: _Fields) -> bool:
    return any(spec.get("version") == 2 for spec in fields.values())


def _unloaded_paths(fields: _Fields, events: EventClasses) -> dict[str, str]:
    """Only a discovered subclass can disappear because an import is missing.

    An explicit union alternative belongs to its annotation even when the
    module defining the former alternative has not been imported.
    """
    return {
        at: tag.group(1)
        for at in fields
        for tag in _TAG.finditer(at)
        if fields.get(at[: tag.start()], {}).get("type") == "object"
        and events.is_unloaded(tag.group(1))
    }


def write_record(path: Path, events: EventClasses, recorded: dict[str, _Fields]) -> int:
    """Write the record with one field per line, so that a review shows what changed.

    An event that is not loaded keeps its fields of *recorded*. Returns how
    many events the record holds.
    """
    entries = {name: fields for name, fields in recorded.items() if events.is_unloaded(name)}
    for name, found in events.loaded.items():
        before = recorded.get(name, {})
        missing = _unloaded_paths(before, events)
        # Paths can differ between formats. Upgrade the whole hierarchy together.
        legacy = bool(missing) and _is_v2(before)
        fields = event_fields(found.cls, legacy=legacy)
        if any(_parent(at) not in fields and _parent(at) not in missing for at in missing):
            # A moved ancestor would strand the retained branch and its
            # recursive references. Refresh this event once it is complete.
            entries[name] = before
            continue
        fields.update((at, before[at]) for at in missing)
        if legacy:
            _mark_v2(fields)
        entries[name] = fields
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
    uncertain: bool = False


_DRAINED = "until nothing stored or in flight has the old form"


def _json(value: Any) -> str:
    """Compare JSON types even within arrays and objects (True == 1 in Python)."""
    return json.dumps(value, sort_keys=True)


def _extra_values(one: _Spec, other: _Spec) -> list[Any]:
    known = {_json(v) for v in other.get("values", ())}
    return [v for v in one.get("values", ()) if _json(v) not in known]


def _raw_keys(fields: _Fields, at: str) -> bool | None:
    """Whether this reader could keep text keys. Older v3 recorded only Mapping itself."""
    key = fields[at]
    if "raw_keys" in key:
        return bool(key["raw_keys"])
    mapping = _parent(at)
    value = fields.get(mapping + "{}", {})
    if not value.get("nullable") and value.get("type") in ("Decimal", "UUID", "date", "datetime"):
        return False
    if not key.get("keep_text"):
        parent = fields.get(_parent(mapping), {})
        # Sequence and list both recorded "list", and an enclosing
        # Mapping and dict both recorded "dict". Neither can be recovered.
        if parent.get("type") in ("list", "dict"):
            return None
        if parent.get("type") != "typed dict" and "raw" not in parent:
            return False
    if "str" in key.get("precedence", ()) and (
        value.get("nullable") or value.get("type") in ("int", "str", "float", "bool")
    ):
        return True
    return None


def _changed_enum_keys(before: _Fields, at: str, now: _Spec) -> Iterator[str]:
    """An added member can also take over a previously unambiguous key."""
    old = before[at]
    if "enum_keys" in old:
        # A trailing str also owns every spelling absent from the old enum.
        text_keys = "str" in old["precedence"] and _raw_keys(before, at) is False
        for text, owner in now.get("enum_keys", {}).items():
            fallback = now.get("scalar_keys", {}).get(text, "str" if text_keys else owner)
            previous = old["enum_keys"].get(text, fallback)
            if previous != owner:
                yield text
    elif "enum_keys" in now and old.get("precedence") == now.get("precedence"):
        # Some v3 writers omitted ownership for an enum competing with int
        # or for a dict inside a raw collection. A spelling absent from the
        # recorded choices belonged to the unchanged scalar reader.
        known = {text for _, text in _enum_inputs(before, at, "{key}")}
        for text, owner in now["enum_keys"].items():
            if text not in known and now.get("scalar_keys", {}).get(text, owner) != owner:
                yield text
    if "key_precedence" not in old or not now.get("key_precedence"):
        return
    previous = {
        _key_text(v): v for v in old["values"] if v is None or isinstance(v, str | int | float)
    }
    previous.update(old["key_precedence"])
    for text, value in now["key_precedence"].items():
        if text in previous and _json(previous[text]) != _json(value):
            yield text


def _changed_enum_values(old: _Spec, now: _Spec) -> Iterator[Any]:
    """Compare the winning member even when the set of JSON values is unchanged."""
    if "enum_readers" not in old:
        return
    current = {_dumps(v) for v in now.get("values", ())}
    readers = now.get("enum_readers", {})
    for value in old["values"]:
        wire = _dumps(value)
        previous, selected = old["enum_readers"].get(wire), readers.get(wire)
        if isinstance(previous, str) and isinstance(selected, list):
            selected = selected[0]  # Earlier records knew only the outer type.
        if wire in current and previous != selected:
            yield value


def _wire_kinds(spec: _Spec) -> set[str]:
    """Disjoint JSON forms used to rule out competing untagged readers."""
    kind = spec.get("type")
    if kind in ("str", "date", "datetime", "UUID"):
        forms = {"text"}
    elif kind == "Decimal":
        forms = {"text", "number"}  # the reader also accepts JSON numbers
    elif kind in ("int", "float", "bool"):
        forms = {"number"}
    elif kind in ("list", "set") or str(kind).startswith("tuple of "):
        forms = {"array"}
    elif kind in ("dict", "typed dict", "object"):
        forms = {"object"}
    else:
        forms = {"text", "number", "array", "object"}
    if spec.get("nullable"):
        forms.add("null")
    return forms


_EnumInput = tuple[str, str | int | float]


def _enum_inputs(fields: _Fields, at: str, position: str = "") -> Iterator[_EnumInput]:
    """Finite inputs that can select an untagged branch, by position on the wire."""
    spec = fields.get(at, {})
    if spec.get("type") == "enum":
        for value in spec["values"]:
            if position.endswith("{key}"):
                if not isinstance(value, (dict, list)):
                    yield position, _key_text(value)
            else:
                yield position, _json(value)
                # Enum(value) also tests Python numeric equality (True == 1 == 1.0).
                # Literal readers and dictionary key spellings remain type-specific.
                if not spec.get("literal") and isinstance(value, (int, float)):
                    yield position, value
    elif spec.get("type") == "union":
        for name in _bare_order(fields, at):
            yield from _enum_inputs(fields, f"{at}<{name}>", position)
    elif spec.get("type") == "list":
        yield from _enum_inputs(fields, at + "[]", position + "[]")
    elif str(spec.get("type")).startswith("tuple of "):
        # A tuple trial must accept the other positions as well. Keep the
        # hole at this index so two different positions never compete.
        kinds: list[str] = []
        while (part := f"{at}[{len(kinds)}]") in fields:
            kinds.append("|".join(sorted(_wire_kinds(fields[part]))))
        for index in range(len(kinds)):
            others = [*kinds[:index], "*", *kinds[index + 1 :]]
            yield from _enum_inputs(fields, f"{at}[{index}]", position + f"[{','.join(others)}]")
    elif spec.get("type") == "dict":
        # A newly accepted key cannot select this dictionary if the stored
        # value fails the same branch's trial read.
        for form in _wire_kinds(fields.get(at + "{}", {})):
            yield from _enum_inputs(fields, at + "{key}", position + form + "{key}")
        yield from _enum_inputs(fields, at + "{}", position + "{}")


def _enum_owners(fields: _Fields, at: str, order: list[str]) -> dict[_EnumInput, str]:
    """The first alternative accepting each enum spelling wins a trial read."""
    owners: dict[_EnumInput, str] = {}
    for name in order:
        for wire in _enum_inputs(fields, f"{at}<{name}>"):
            owners.setdefault(wire, name)
    return owners


def _ambiguous_enum_keys(spec: _Spec) -> Iterator[str]:
    """Older records know the values but cannot say which member wrote a key."""
    if spec["type"] != "enum" or spec.get("literal"):
        return
    seen = set()
    for value in spec["values"]:
        if value is None or isinstance(value, str | int | float):
            text = _key_text(value)
            if text in seen:
                yield text
            seen.add(text)


def _missing_precedence(before: _Fields, current: _Fields) -> set[str]:
    """Where the current reader depends on a choice the old writer did not record."""
    rules = {"precedence", "key_precedence", "enum_fallback", "enum_readers"}
    return {
        at
        for at in before.keys() & current.keys()
        if before[at]["type"] == current[at]["type"]
        and (
            (
                not before[at].get("tagged")
                and rules.intersection(current[at]).difference(before[at])
            )
            or (
                "keep_text" in before[at]
                and "raw_keys" in current[at]
                and _raw_keys(before, at) is None
            )
            or any(
                isinstance(reader, str)
                and isinstance(current[at].get("enum_readers", {}).get(wire), list)
                for wire, reader in before[at].get("enum_readers", {}).items()
            )
        )
    }


def _missing_history(before: _Fields, current: _Fields) -> dict[str, set[str]]:
    """Facts whose absence in an older record cannot be interpreted as a change."""
    missing = {"reader precedence": _missing_precedence(before, current)}
    targets, envelopes, order = set(), set(), set()
    parents = {_parent(at) for at in before}
    for at in before.keys() & current.keys():
        old, now = before[at], current[at]
        # Early object records stopped at a recursive edge without saying why.
        # A new definition can expand it into fields and have no target itself.
        if (
            "target" not in old
            and at not in parents
            and ("target" in now or old["type"] == now["type"] in ("object", "typed dict"))
        ):
            targets.add(at)
        if "envelope" in now and "envelope" not in old and old["type"] == "dict":
            # An envelope contains two text keys and a text tag. A map
            # of integers, for example, could never have written one.
            text = {"str", "any", "union", "enum"}
            if all(before.get(at + part, {}).get("type") in text for part in ("{key}", "{}")):
                envelopes.add(at)
        names = old.get("precedence", ())
        if len(names) != len(set(names)):
            order.add(at)
    missing["recursive targets"] = targets
    missing["dictionary envelope information"] = envelopes
    missing["distinct names for generic alternatives in reader precedence"] = order
    return missing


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
        legacy = _is_v2(before)
        if legacy:
            before = {
                at: {k: v for k, v in spec.items() if k != "version"} for at, spec in before.items()
            }
        after = event_fields(cls, legacy=legacy)
        if not legacy and _json(before) == _json(after):
            continue
        # Reconcile names before filtering unloaded descendants. Their tags
        # still tell us whether a stored member could hold another envelope.
        aligned = _renamed_member(before, after)
        if legacy:
            after = {}
            _add_fields(cls, "", after, {cls: ""}, _Mode(legacy=True, recorded=aligned))
        if missing := _unloaded_paths(aligned, events):
            names = ", ".join(sorted(set(missing.values())))
            message = (
                f"{short} has an incomplete hierarchy. Unloaded classes ({names}) cannot be "
                "checked. Their recorded fields are retained. Restore the imports and verify again."
            )
            changes.append(SchemaChange(name, f"{name} unloaded", message, False, location, True))
            aligned = {at: spec for at, spec in aligned.items() if at not in missing}
            original_missing = _unloaded_paths(before, events)
            before = {at: spec for at, spec in before.items() if at not in original_missing}
        changed = _json(before) != _json(after)
        if not changed and not legacy:
            continue
        breaking = _breaking(aligned, after)
        changes.extend(
            SchemaChange(name, f"{name} {at}", f"{short}{text}", True, location)
            for at, text in breaking
        )
        # A definite break already answers the question for that field.
        history = _missing_history(aligned, event_fields(cls) if legacy else after)
        uncertain = set().union(*history.values())
        unknown = sorted(uncertain.difference(at for at, _ in breaking))
        if not breaking or unknown:
            notes = []
            if changed and not breaking:
                statement = "changed"
                if not (legacy or unknown or missing):
                    statement += " in a way stored events survive"
                notes.append(f"{short} {statement}{_news(before, after, aligned)}")
            if legacy and not unknown:
                notes.append(
                    f"The version 2 record of {short} cannot distinguish lists from sets or "
                    "some enum values from strings. Check representative stored events."
                )
            if unknown:
                record = "version 2 record" if legacy else "record"
                facts = ", ".join(
                    fact for fact, paths in history.items() if paths.intersection(unknown)
                )
                notes.append(
                    f"{short} compatibility is unknown for {', '.join(unknown)}. "
                    f"The {record} lacks {facts}. Check the original annotations and representative "
                    "stored rows before replacing the record."
                )
                for at in unknown:
                    if "{key}" in at and (keys := list(_ambiguous_enum_keys(aligned[at]))):
                        notes.append(
                            f"Stored keys {', '.join(map(repr, keys))} in `{at}` are ambiguous. "
                            "JSON cannot identify the original enum member. Check the producer "
                            "before replaying older rows."
                        )
            changes.append(
                SchemaChange(
                    name,
                    f"{name} unrecorded",
                    " ".join(notes),
                    False,
                    location,
                    legacy or bool(unknown),
                )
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


def _news(before: _Fields, after: _Fields, old: _Fields) -> str:
    """The changed fields, and which of them a process running the old version cannot read.

    An older process ignores a new field of the event itself, and takes any key
    of a typed dict and any value of a ``Literal``.
    """
    unknown = []
    for at in _changed(old, after):
        if at not in old:
            parent = _parent(at)
            container = old.get(parent, {})
            if container.get("type") == "union":
                # A formerly collapsed alternative may already have been
                # understood by older readers.
                name = _compact_name(at[len(parent) + 1 : -1])
                if container.get("precedence", ()).count(name) > 1:
                    continue
            if container.get("type") in ("object", "union"):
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
    found = list(_broken(before, after))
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
        if now["type"] == "reference" and str(old["type"]).startswith("reference to "):
            # Early v3 records named the Python class, without identifying its position.
            old = {**old, "type": "reference"}
        if old["type"] != now["type"]:
            if _parent(at) in comparable:
                yield (
                    at,
                    f": `{at}` changed from {old['type']} to {now['type']}. Events stored before "
                    f"hold the old type, and a process still running the old version expects it. "
                    f"Keep `{at}` as it was and add a new field with a default.",
                )
            continue
        if old.get("target") != now.get("target") and (
            "target" in old or any(_parent(child) == at for child in before)
        ):
            yield (
                at,
                f": `{at}` no longer refers to the same enclosing type. "
                f"Keep the original recursive annotation {_DRAINED}.",
            )
        if "envelope" in old and old["envelope"] != now.get("envelope"):
            yield (
                at,
                f": `{at}` changed which dictionary envelope is unwrapped. "
                f"Keep the original mapping annotation {_DRAINED}.",
            )
        if old.get("keyword", True) and not now.get("keyword", True):
            yield (
                at,
                f": the constructor no longer accepts `{at}` as a keyword. "
                f"Stored events pass it by name. Keep the keyword {_DRAINED}.",
            )
        # Version 2 did not say how unions or ambiguous keys were read.
        if (
            "raw_keys" in now
            and ("raw_keys" in old or "keep_text" in old)
            and (raw_keys := _raw_keys(before, at)) is not None
            and raw_keys != now["raw_keys"]
        ):
            yield (
                at,
                f": `{at}` changed how text keys are read. Stored keys can change type "
                f"or merge. Keep the original mapping annotation {_DRAINED}.",
            )
        if any(
            now.get("enum_fallback", {}).get(member, numbered) != numbered
            for member, numbered in old.get("enum_fallback", {}).items()
        ):
            yield (
                at,
                f": `{at}` changed numeric enum fallback. Stored keys with leading zeros can "
                f"change type or merge. Keep the original enum order {_DRAINED}.",
            )
        elif keys := list(_changed_enum_keys(before, at, now)):
            yield (
                at,
                f": `{at}` changed which enum member reads {', '.join(map(repr, keys))}. "
                f"Keep the original precedence {_DRAINED}.",
            )
        if values := list(_changed_enum_values(old, now)):
            yield (
                at,
                f": `{at}` changed which enum member reads {', '.join(map(repr, values))}. "
                f"Keep the original member values {_DRAINED}.",
            )
        if "tagged" in old and _tags_changed(before, after, at):
            yield (
                at,
                f": `{at}` changed how union values are tagged. Stored values can now be "
                f"read as a different type. Keep the original annotation {_DRAINED}.",
            )
        elif order := _bare_order(before, at):
            current = now.get("precedence", [])
            # Early v3 retained all positions but only the last shape
            # for a repeated compact name. Compare like with like.
            repeated = len(set(order)) < len(order)
            projected = [_compact_name(m) for m in current] if repeated else current
            if ("raw" in old or len(current) > len(order)) and any(
                member in order and member not in old.get("raw", ())
                for member in now.get("raw", ())
            ):
                yield (
                    at,
                    f": `{at}` now accepts stored JSON without converting it. Stored values "
                    f"can change type. Keep the original annotation {_DRAINED}.",
                )
            if not repeated and not at.endswith("{key}") and len(current) > 1:
                previous = _enum_owners(before, at, order)
                owners = _enum_owners(after, at, current)
                if any(previous[wire] != owners[wire] for wire in previous.keys() & owners.keys()):
                    yield (
                        at,
                        f": `{at}` changed which untagged member reads a stored enum value. "
                        f"Keep the original enum values and precedence {_DRAINED}.",
                    )
            if repeated and any(projected.count(m) < order.count(m) for m in order):
                yield (
                    at,
                    f": `{at}` no longer accepts all recorded union alternatives. "
                    f"Keep the original alternatives {_DRAINED}.",
                )
            elif _changed_order(after, at, order, projected):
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


def _tagged(fields: _Fields, at: str) -> bool:
    """Early v3 records omitted the mandatory tags in abstract collections."""
    spec = fields[at]
    if spec["tagged"] or at.endswith("{key}"):
        return bool(spec["tagged"])
    kinds = {fields.get(f"{at}<{m}>", {}).get("type") for m in spec.get("precedence", ())}
    return "object" in kinds and kinds <= {"object", "dict"}


def _tags_changed(before: _Fields, after: _Fields, at: str) -> bool:
    if _tagged(before, at):
        # A new bare arm leaves all the old mandatory tags intact.
        return any(f"{at}<{name}>" in before for name in after[at].get("precedence", ()))
    return bool(after[at].get("tagged"))


def _bare_order(fields: _Fields, at: str) -> list[str]:
    """Older mixed unions included tagged members in their precedence list."""
    order: list[str] = fields[at].get("precedence", [])
    if at.endswith("{key}") or not order:
        return order
    kinds = {name: fields.get(f"{at}<{name}>", {}).get("type") for name in order}
    if "object" in kinds.values():
        return [name for name in order if kinds[name] not in ("object", "dict")]
    return order


def _changed_order(fields: _Fields, at: str, old: list[str], now: list[str]) -> bool:
    if now[: len(old)] == old or not set(old).issubset(now):
        return False
    if at.endswith("{key}") or len(set(old)) != len(old):
        return True  # every key is text, and early compact names can be ambiguous
    for index, name in enumerate(old):
        member = fields.get(f"{at}<{name}>", {})
        for earlier in set(now[: now.index(name)]).difference(old[:index]):
            other = fields.get(f"{at}<{earlier}>", {})
            if member.get("type") == other.get("type") == "enum":
                continue  # _enum_owners compares the actual finite overlap
            if _wire_kinds(member) & _wire_kinds(other):
                return True
    return False


def _sole_dataclasses(fields: _Fields) -> dict[str, str]:
    """Which unions can resolve an unknown tag to one direct dataclass?"""
    arms: dict[str, list[str]] = defaultdict(list)
    for at, spec in fields.items():
        if at.endswith(">") and fields.get(parent := _parent(at), {}).get("type") == "union":
            arms[parent].append(spec.get("target", at) if spec["type"] == "reference" else at)

    def leaves(union: str, seen: frozenset[str]) -> Iterator[str]:
        if union in seen:
            return
        for arm in arms.get(union, ()):
            kind = fields.get(arm, {}).get("type")
            if kind == "object":
                yield arm
            elif kind == "union":
                yield from leaves(arm, seen | {union})

    sole = {}
    ambiguous = set()
    for union in arms:
        members = list(leaves(union, frozenset()))
        if len(members) == 1 and _parent(members[0]) == union:
            sole[union] = members[0]
        elif len(members) > 1 and fields[union].get("tagged") is False:
            # Without an alias tag, even a recursive use of the alias resolves
            # its class name against all the enclosing reader's leaves.
            ambiguous.update(members)
    return {union: arm for union, arm in sole.items() if arm not in ambiguous}


def _expanded_names(fields: _Fields, other: _Fields) -> Iterator[tuple[str, str]]:
    """Pair a compact v3 name with the same member after a spelling collision."""
    for full in fields:
        if full in other or not full.endswith(">"):
            continue
        union = _parent(full)
        name = full[len(union) + 1 : -1]
        if "|" not in name:
            continue
        short = f"{union}<{_compact_name(name)}>"
        if short not in other or short in fields:
            continue
        if all(
            (previous := other.get(short + at.removeprefix(full))) is not None
            and _kind(previous) == _kind(spec)
            and previous.get("nullable") == spec.get("nullable")
            for at, spec in fields.items()
            if at.startswith(full)
        ):
            yield short, full


def _renamed_member(before: _Fields, after: _Fields) -> _Fields:
    """*before* with today's spelling of each equivalent union member.

    A stored value whose class the union does not name is read as that one.
    """

    # Resolve the outermost names first. Moving an arm also changes the
    # enclosing path of a union that refers back to that same arm.
    previous = _sole_dataclasses(before)
    current = _sole_dataclasses(after)
    for union in sorted(current, key=len):
        old, now = previous.get(union), current[union]
        if old is None or old == now or now in before:
            continue
        # The fallback reader removes only the unknown outer tag. A subclass
        # stored its own tag inside it, which would reach the constructor.
        # A recursive arm lists the subclasses at its enclosing definition.
        definition = before[old].get("target") or old
        if any(at.startswith(f"{definition}<") for at in before):
            continue
        before = _rename_path(before, old, now)
        previous = _sole_dataclasses(before)

    changes = dict(_expanded_names(after, before))
    # Pair at most one alternative per compact path even if their fields look alike.
    compact = dict(_expanded_names(before, after))
    changes.update((full, short) for short, full in compact.items())
    for old, now in changes.items():
        before = _rename_path(before, old, now)
    return before


def _rename_path(fields: _Fields, old: str, now: str) -> _Fields:
    """Move a union member and the references to it, leaving the record intact."""
    union = _parent(old)
    old_name, new_name = old[len(union) + 1 : -1], now[len(union) + 1 : -1]
    renamed = {}
    for at, spec in fields.items():
        if at == union:
            for key in ("precedence", "raw"):
                if key in spec and spec[key].count(old_name) == 1:
                    names = [new_name if m == old_name else m for m in spec[key]]
                    spec = {**spec, key: names}
        if (spec.get("target") or "").startswith(old):
            spec = {**spec, "target": now + spec["target"].removeprefix(old)}
        renamed[now + at.removeprefix(old) if at.startswith(old) else at] = spec
    return renamed


# A member can contain <locals> or an enum repr such as <Status.A: '<'>.
_MEMBER_TOKENS = re.compile(r"""'(?:\\.|[^'\\])*'|"(?:\\.|[^"\\])*"|[<>]""")


def _parent(at: str) -> str:
    """The path of the value that holds the one at *at*, "" for a field of the event."""
    if at.endswith(">"):
        start = depth = 0
        for token in _MEMBER_TOKENS.finditer(at):
            if token[0] == "<":
                if depth == 0:
                    start = token.start()
                depth += 1
            elif token[0] == ">":
                depth -= 1
        return at[:start]
    if at[-1] in "]}":
        return at[: at.rindex("[" if at[-1] == "]" else "{")]
    return at.rpartition(".")[0]


def _same(before: _Fields, after: _Fields) -> set[str]:
    """The paths whose own type did not change, so that what they hold is comparable."""
    return {at for at in before if at in after and before[at]["type"] == after[at]["type"]}


def _kind(spec: _Spec) -> tuple[Any, str]:
    return spec["type"], _json(spec.get("values"))
