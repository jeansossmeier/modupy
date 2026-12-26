"""The default JSON event serializer.

modulith's outbox stores events as bytes so any serialization strategy
works — Pydantic, MessagePack, Avro, Protobuf. The framework ships one
default: JSON over the event's dataclass fields. It's human-readable in
the database (Postgres ``JSONB``), dependency-free, and good enough for
the overwhelming majority of applications.

JSON has no ``datetime``, ``UUID`` or ``Decimal`` and one kind of array, so
the event class's annotations are the schema: they say how each value is
written and what it is read back as. One rule covers everything an event
may hold:

    ``serialize`` reads its own bytes back before it returns them. An event
    that cannot be read back raises ``TypeError`` there, in the publisher.
    One that reads back as something else is accepted, and one WARNING
    names the field.

The second half warns instead of raising because such an event is delivered,
and applications live with it: a ``dict[str, Any]`` holding a ``datetime``
reaches the listener as a ``dict`` holding a ``str``.

:class:`_Shape` is the only place that interprets an annotation, and
:class:`_Walk` holds the writer and the reader of each shape. An annotation
``_Shape`` does not know, or one that says nothing (``Any``, a name imported
under ``TYPE_CHECKING``), carries plain JSON.

Stored rows and running processes outlive a release. Bytes written by any
version since 0.11 must stay readable, and what a 0.13 reader understands
must still be written the way it expects; the *late* shapes in ``_Shape``
are where that matters.

Applications that need a different format implement the
:class:`modulith.protocols.EventSerializer` protocol (two methods) and
pass an instance to ``outbox.configure(serializer=...)``.
"""

from __future__ import annotations

import collections
import dataclasses
import functools
import importlib
import inspect
import itertools
import json
import logging
import os
import re
import sys
import types
import typing
import warnings
import weakref
from collections import abc
from collections.abc import Callable, Iterable
from datetime import date, datetime
from decimal import Decimal
from enum import Enum
from typing import Any, Union
from uuid import UUID

from .config import (
    _MAX_PAYLOAD_BYTES_ENV,
    DEFAULT_MAX_PAYLOAD_BYTES,
    ConfigurationError,
    _validate_max_payload_bytes,
)

if sys.version_info >= (3, 14):
    import annotationlib

__all__ = ["JsonEventSerializer"]

logger = logging.getLogger("modulith.serializers")

_UNION_TAG = "__modulith_union_type__"

_dumps = json.JSONEncoder(separators=(",", ":"), sort_keys=True).encode

# Each scalar's writer and reader. The writers are the base classes' own
# methods, so an instance of a subclass is written as the plain value it is read
# back as. The readers also take the text a dict key travels as.
_SCALARS: dict[Any, tuple[Callable[[Any], Any], Callable[[Any], Any]]] = {
    str: (str.__str__, lambda wire: wire),
    bool: (bool, lambda wire: wire == "true" if wire in ("true", "false") else wire),
    int: (int.__int__, lambda wire: wire if isinstance(wire, bool) else int(wire)),
    float: (float.__float__, float),
    datetime: (datetime.isoformat, datetime.fromisoformat),  # before its base class, date
    date: (date.isoformat, date.fromisoformat),
    UUID: (UUID.__str__, UUID),
    Decimal: (Decimal.__str__, Decimal),
}

# The class each container annotation is read back as.
_CONTAINERS: dict[Any, type] = {
    **{cls: cls for cls in (list, tuple, set, frozenset, dict, collections.OrderedDict)},
    **dict.fromkeys((abc.Iterable, abc.Collection, abc.Sequence, abc.MutableSequence), list),
    **dict.fromkeys((abc.Set, abc.MutableSet), set),
    # A defaultdict's factory is code, so it cannot travel.
    **dict.fromkeys((abc.Mapping, abc.MutableMapping, collections.defaultdict), dict),
}

_PUBLISHABLE = (
    "str, int, float, bool, None, datetime, date, UUID, Decimal, enums, dataclasses without "
    "type parameters, NamedTuples, TypedDicts, and lists, tuples, sets or dicts of these"
)


class _Refused(TypeError):
    """A value ``serialize`` does not accept; the message says why and the way out."""


class _Unreadable(_Refused):
    """A value that has a JSON form its annotation cannot read."""


def _to_jsonable(obj: Any) -> Any:
    """Convert a value to plain JSON by what it is, whatever its annotation says.

    ``Decimal`` becomes a string, not a float, so precision survives. The
    elements of a set are sorted, so equal events have equal bytes.
    """
    if obj is None:
        return None
    if type(obj) in _SCALARS:
        return _SCALARS[type(obj)][0](obj)
    if isinstance(obj, Enum):  # before the scalars: an IntEnum member is an int
        return _to_jsonable(obj.value)
    for scalar, (write, _) in _SCALARS.items():
        if isinstance(obj, scalar):
            return write(obj)
    if dataclasses.is_dataclass(obj) and not isinstance(obj, type):
        return {f.name: _to_jsonable(getattr(obj, f.name)) for f in dataclasses.fields(obj)}
    if isinstance(obj, (set, frozenset)):
        return sorted((_to_jsonable(v) for v in obj), key=repr)
    if isinstance(obj, (list, tuple)):
        return [_to_jsonable(v) for v in obj]
    if isinstance(obj, dict):
        return _json_keys({_json_key(k): _to_jsonable(v) for k, v in obj.items()}, len(obj))
    raise _Refused(f"a {type(obj).__qualname__} has no JSON form. Publish {_PUBLISHABLE}")


def _json_key(key: Any) -> Any:
    """The text, number, bool or ``None`` that a dict key travels as."""
    wire = _to_jsonable(key) if isinstance(key, (Enum, *_SCALARS)) else key
    if wire is None or isinstance(wire, (str, int, float)):
        return wire
    raise _Refused(
        f"a dict key of type {type(key).__qualname__} has no JSON form. "
        "Use str, int, float, bool, datetime, date, UUID, Decimal or enum keys"
    )


def _key_text(key: Any) -> str:
    """The text a dict key is read from."""
    wire = _json_key(key)
    return wire if isinstance(wire, str) else json.dumps(wire)


def _json_keys(pairs: dict[Any, Any], count: int) -> dict[Any, Any]:
    """``pairs``, made from ``count`` keys, with keys that JSON can sort.

    Numbers stay numbers, so 2 is written before 10; other keys become text.
    """
    numbers = all(isinstance(key, (int, float)) for key in pairs)
    texts = pairs if numbers else {_key_text(key): value for key, value in pairs.items()}
    if len(texts) != count:
        raise _Refused("two of its keys have the same JSON text. Use keys of one type")
    return texts


def _hint_tag(hint: Any) -> str:
    """Return the wire tag for a union member annotation."""
    if isinstance(hint, type):
        return f"{hint.__module__}.{hint.__qualname__}"
    return repr(hint)


def _tag_words(tag: str) -> list[str]:
    """The names in a tag, without the notation for a union nested in it.

    Python 3.14 writes ``X | None`` where older versions write
    ``typing.Optional[X]``, and typing's cache can swap the members.
    """
    notation = {"None", "NoneType", "typing.Optional", "typing.Union"}
    return sorted(word for word in re.findall(r"[^\s\[\],|]+", tag) if word not in notation)


def _unwrap_alias(hint: Any) -> Any:
    """Resolve ``NewType`` and ``type X = ...`` aliases to the type they name.

    Callers apply this to the hint itself, never to union members before
    ``_hint_tag``: stored union tags name a ``NewType`` member by its repr.
    An alias whose lazy value cannot be evaluated (a ``TYPE_CHECKING``-only
    name) or that cycles back to itself stays opaque, so its field carries
    plain JSON.
    """
    seen: set[int] = set()
    while id(hint) not in seen:
        seen.add(id(hint))
        if hasattr(hint, "__supertype__"):
            hint = hint.__supertype__
        elif type(hint).__name__ == "TypeAliasType":  # typing's or typing_extensions'
            try:
                hint = hint.__value__
            except Exception:
                return hint
        else:
            return hint
    return hint


class _Shape:
    """One annotation, interpreted: how the values it describes travel.

    ``cls`` is the class the annotation names, ``build`` the one its values are
    read back as, and ``hints`` its type arguments.

    A *late* shape is one that 0.13 and older carried as plain JSON. Two things
    follow. Its contents may not fit the annotation, which nothing checked, so
    they are then still carried as plain JSON. And union values below it were
    written without a tag, so one that is plain JSON still is, for an older
    reader. (A ``TypedDict`` is late too, but did have its tags written.)
    """

    def __init__(self, hint: Any) -> None:
        self.hint = hint
        self.kind = "plain"
        self.cls: Any = None
        self.late = False
        self.named = _unwrap_alias(hint)
        self.hints = typing.get_args(self.named)
        origin = typing.get_origin(self.named)
        cls = origin or self.named
        if origin is Union or origin is types.UnionType:
            self.kind = "union"
            self.hints = tuple(arg for arg in self.hints if arg is not type(None))
        elif origin is typing.Literal:
            self.kind, self.cls = "choice", self.named
        elif not isinstance(cls, type):
            pass
        elif scalar := next(
            # Each a subclass of the other: the class itself, or freezegun's in its place.
            (s for s in _SCALARS if issubclass(cls, s) and issubclass(s, cls)),
            None,
        ):
            self.kind, self.cls = "scalar", scalar
        elif cls in _CONTAINERS:
            self.kind, self.cls = "dict" if issubclass(cls, abc.Mapping) else "list", cls
            self.late = cls not in (list, tuple, set, frozenset, dict)
        elif origin is not None:
            pass  # a generic class, whose arguments are not applied to its fields
        elif issubclass(cls, Enum):
            self.kind, self.cls = "choice", cls
        elif dataclasses.is_dataclass(cls):
            self.kind, self.cls = "dataclass", cls
        elif issubclass(cls, dict) and hasattr(cls, "__total__"):
            self.kind, self.cls, self.late = "typeddict", cls, True
        elif issubclass(cls, tuple) and hasattr(cls, "_fields"):
            self.kind, self.cls, self.late = "namedtuple", cls, True
        self.build: Any = dict if self.kind == "typeddict" else _CONTAINERS.get(self.cls, self.cls)

    @functools.cached_property
    def args(self) -> tuple[_Shape, ...]:
        """The shapes of the type arguments; not worked out before use, as an alias can recur."""
        return tuple(_Shape(arg) for arg in self.hints)

    @functools.cached_property
    def choices(self) -> dict[str, Any]:
        """An enum's members or a ``Literal``'s values, by the repr of what each travels as."""
        members = self.hints or self.cls.__members__.values()
        values: dict[str, Any] = {}
        keys: dict[str, Any] = {}
        for member in members:
            try:
                values.setdefault(repr(_to_jsonable(member)), member)
                keys.setdefault(repr(_key_text(member)), member)
            except _Refused:
                continue
        return {**keys, **values}

    def distance(self, value: Any) -> int:
        """How far the class of ``value`` is from the one this union member names."""
        cls = typing.get_origin(self.named) or self.named
        if cls is type(value):
            return 0
        if not _isinstance(value, cls):
            return 3
        return 1 if self.kind == "dataclass" else 2

    def __str__(self) -> str:
        """The annotation as its author wrote it, near enough for a message."""
        if isinstance(self.hint, typing.ForwardRef):
            return self.hint.__forward_arg__
        if isinstance(self.hint, str):
            return self.hint
        if isinstance(self.hint, type) and typing.get_origin(self.hint) is None:
            return self.hint.__qualname__
        return repr(self.hint).replace("typing.", "")


_PLAIN = _Shape(None)
_BARE = {cls: _Shape(cls) for cls in (list, dict, tuple)}


def _isinstance(obj: Any, cls: Any) -> bool:
    try:
        return isinstance(obj, cls)
    except TypeError:  # not a class, or one that refuses the check (Protocol, TypedDict)
        return False


def _is_tagged(value: Any) -> bool:
    return (
        isinstance(value, dict)
        and set(value) == {_UNION_TAG, "value"}
        and isinstance(value[_UNION_TAG], str)
    )


class _Schema(typing.NamedTuple):
    """What a walk needs to know about a class."""

    shapes: dict[str, _Shape]
    fields: tuple[str, ...]  # what a dataclass stores
    deferred: frozenset[str]  # its ``init=False`` fields, set after construction
    lost: str | None  # an ``InitVar`` without a default, whose value is not stored


_schemas: weakref.WeakKeyDictionary[type, _Schema] = weakref.WeakKeyDictionary()


class _Walk:
    """One pass over one event, writing it or reading it.

    ``path`` is where the walk stands, so it points at the value at fault when
    the walk raises. ``changes`` collects, with their paths, the values that
    read back as something else.
    """

    def __init__(self) -> None:
        self.path: list[Any] = []  # a field name, or an index or dict key in a one-tuple
        self.changes: list[tuple[str, str]] = []
        self._late = False
        self._schemas: dict[type, _Schema] = {}
        self._subclasses: dict[tuple[type, str], type | None] = {}

    def where(self, *, exact: bool = True) -> str:
        """``path`` as ``.lines[0].price``, or as ``.lines[...].price`` when not exact."""
        shown = [
            f".{step}" if isinstance(step, str) else f"[{step[0]!r}]" if exact else "[...]"
            for step in self.path[:20]
        ]
        return "".join(shown) + ("..." if len(self.path) > 20 else "")

    def _note(self, message: str) -> None:
        self.changes.append((self.where(exact=False), message))

    def _mark(self) -> tuple[int, int]:
        return len(self.path), len(self.changes)

    def _rewind(self, mark: tuple[int, int]) -> None:
        del self.path[mark[0] :]
        del self.changes[mark[1] :]

    def schema(self, cls: type) -> _Schema:
        """The schema of ``cls``, kept for the process once every hint in it resolves."""
        schema = self._schemas.get(cls) or _schemas.get(cls)
        if schema is None:
            hints, resolved = _event_hints(cls)
            stored = dataclasses.fields(cls) if dataclasses.is_dataclass(cls) else ()
            schema = _Schema(
                shapes={name: _Shape(hint) for name, hint in hints.items()},
                fields=tuple(f.name for f in stored),
                deferred=frozenset(f.name for f in stored if not f.init),
                lost=_lost_init_var(cls),
            )
            if resolved:
                _schemas[cls] = schema
        self._schemas[cls] = schema
        return schema

    def _fields(
        self, step: Callable[[Any, _Shape], Any], values: dict[str, Any], schema: _Schema
    ) -> dict[str, Any]:
        """Take a ``step``, ``read`` or ``write``, with each field's value."""
        done = {}
        for name, value in values.items():
            self.path.append(name)
            done[name] = step(value, schema.shapes.get(name, _PLAIN))
            self.path.pop()
        return done

    def _items(self, step: Callable[[Any, _Shape], Any], values: Any, shape: _Shape) -> list[Any]:
        """Take a ``step`` with each item of a list-like value."""
        shapes: Iterable[_Shape] = itertools.repeat(shape.args[0] if shape.args else _PLAIN)
        if shape.kind == "namedtuple":
            hinted = self.schema(shape.cls).shapes
            named = [hinted.get(name, _PLAIN) for name in shape.cls._fields]
            shapes = itertools.chain(named, itertools.repeat(_PLAIN))
        elif shape.cls is tuple and shape.hints[1:] != (Ellipsis,):
            shapes = itertools.chain(shape.args, itertools.repeat(_PLAIN))
        elif shape.cls in (set, frozenset) and not shape.args:
            # A list in there was a tuple: a list is not hashable.
            shapes = [_BARE[tuple] if isinstance(v, (list, tuple)) else _PLAIN for v in values]
        done = []
        for index, (value, item_shape) in enumerate(zip(values, shapes, strict=False)):
            self.path.append((index,))
            done.append(step(value, item_shape))
            self.path.pop()
        return done

    def _pairs(
        self,
        key_step: Callable[[Any, _Shape], Any],
        step: Callable[[Any, _Shape], Any],
        values: dict[Any, Any],
        shape: _Shape,
    ) -> dict[Any, Any]:
        """Take a ``step`` with each key and value of a dict."""
        key_shape, value_shape = shape.args if len(shape.args) == 2 else (_PLAIN, _PLAIN)
        done = {}
        for key, value in values.items():
            self.path.append("keys()")
            done_key = key_step(key, key_shape)
            self.path[-1] = (key,)
            done[done_key] = step(value, value_shape)
            self.path.pop()
        return done

    # Writing

    def write_event(self, event: Any) -> bytes:
        if dataclasses.is_dataclass(event):
            wire = self._write_dataclass(event)
        else:
            wire = self._fields(self.write, _instance_attrs(event), self.schema(type(event)))
        return _dumps(wire).encode("utf-8")

    def _write_dataclass(self, obj: Any) -> dict[str, Any]:
        schema = self.schema(type(obj))
        if schema.lost is not None:
            raise _Refused(
                f"InitVar {schema.lost!r} of {type(obj).__qualname__} has no default, so its "
                "value is not stored and the object could not be rebuilt. Give it a default "
                "or make it a regular field"
            )
        return self._fields(self.write, {n: getattr(obj, n) for n in schema.fields}, schema)

    def write(self, value: Any, shape: _Shape) -> Any:
        """The JSON form of ``value``, noting in ``changes`` what will not read back the same."""
        if value is None:
            return None
        cls = type(value)
        if shape.kind == "scalar" and cls is shape.cls:
            return _SCALARS[cls][0](value)
        if shape.kind == "plain":
            if cls in (str, int, float, bool):
                return value
            shape = _BARE[cls] if cls in (list, dict) else shape
        if shape.kind == "union" and len(shape.args) > 1:
            return self._write_union(value, shape)
        if not shape.late and shape.kind != "union":
            return self._write_as(value, shape)
        # An ``Optional`` never failed on contents that do not fit, either.
        mark, outer = self._mark(), self._late
        self._late = outer or (shape.late and shape.kind != "typeddict")
        try:
            return self._write_as(value, shape)
        except _Refused as exc:
            if not shape.late and not isinstance(exc, _Unreadable):
                raise
            self._rewind(mark)
            wire = self.write(value, _PLAIN)
            self._rewind(mark)
            self._note_misfit(shape, exc)
            return wire
        finally:
            self._late = outer

    def _write_as(self, value: Any, shape: _Shape) -> Any:
        kind, cls = shape.kind, shape.cls
        if kind == "union":
            return self.write(value, shape.args[0])
        if kind == "dataclass" and _isinstance(value, cls):
            if type(value) is cls:
                return self._write_dataclass(value)
            if cls not in type(value).__mro__:
                field = next(step for step in reversed(self.path) if isinstance(step, str))
                raise _Refused(
                    f"field {field!r} is annotated {shape} and holds a "
                    f"{type(value).__qualname__}, which is only a virtual subclass of it (an ABC "
                    "registration or an __instancecheck__ override), so a listener could never "
                    f"find its class. Make it inherit from {shape}, or annotate a Union that "
                    "names it"
                )
            return {_UNION_TAG: _hint_tag(type(value)), "value": self._write_dataclass(value)}
        if kind in ("dataclass", "typeddict") and isinstance(value, dict):
            self._compare(value, shape.build, shape)
            return self._fields(self.write, value, self.schema(cls))
        listed = cls if kind == "namedtuple" else (list, tuple, set, frozenset)
        if kind in ("list", "namedtuple") and isinstance(value, listed):
            self._compare(value, shape.build, shape)
            items = self._items(self.write, value, shape)
            if shape.build in (set, frozenset) or isinstance(value, (set, frozenset)):
                items.sort(key=repr)
            return items
        if kind == "dict" and isinstance(value, dict):
            self._compare(value, shape.build, shape)
            return _json_keys(self._pairs(self._write_key, self.write, value, shape), len(value))
        # A scalar, a choice, or a value the annotation does not describe.
        wire = _to_jsonable(value)
        arrived = self._arrival(value, wire, shape)
        if type(arrived) in (type(value), type(wire)):
            return wire
        # Stored as what it arrives as, so the rebuilt event has these bytes too.
        return self.write(arrived, shape)

    def _write_key(self, key: Any, shape: _Shape) -> Any:
        if type(key) is str and (shape.cls is str or shape.kind == "plain"):
            return key
        return _json_key(self._arrival(key, _key_text(key), shape))

    def _write_union(self, value: Any, shape: _Shape) -> Any:
        """Write ``value`` as the closest member that reads it back unchanged.

        When every member changes it, the closest one decides, as it would
        without the others.
        """
        mark = self._mark()
        chosen: tuple[_Shape, Any, list[tuple[str, str]]] | None = None
        refusal: tuple[_Refused, list[Any]] | None = None
        for member in sorted(shape.args, key=lambda member: member.distance(value)):
            try:
                attempt = member, self.write(value, member), self.changes[mark[1] :]
            except _Refused as exc:
                if chosen is None and refusal is None:
                    refusal = exc, self.path[:]
                self._rewind(mark)
                continue
            self._rewind(mark)
            if not attempt[2]:
                chosen, refusal = attempt, None
                break
            chosen = chosen or attempt
        if refusal is not None:
            self.path[:] = refusal[1]
            raise refusal[0]
        assert chosen is not None  # a union has members
        member, wire, changes = chosen
        if self._late and repr(wire) == repr(value):
            bare = self._read_union(json.loads(_dumps(wire)), shape)
            self._rewind(mark)
            if repr(bare) == repr(value):
                return wire
        self.changes += changes
        return {_UNION_TAG: _hint_tag(member.hint), "value": wire}

    def _arrival(self, value: Any, wire: Any, shape: _Shape) -> Any:
        """What ``value`` reads back as."""
        try:
            arrived = self.read(wire, shape)
        except Exception:
            raise _Unreadable(
                f"it is annotated {shape} and holds a value of type {type(value).__qualname__}, "
                f"which cannot be read back as {shape}. Annotate the type it holds, or convert "
                "it before publishing"
            ) from None
        self._compare(value, type(arrived), shape, equal=bool(arrived == value))
        return arrived

    def _compare(self, value: Any, received: type, shape: _Shape, *, equal: bool = True) -> None:
        """Note a change unless ``value`` arrives as its own class or the annotated one."""
        held = type(value)
        if equal and (
            held is received
            or (held is int and received is float)
            or (_isinstance(value, shape.cls) and issubclass(received, shape.cls))
        ):
            return
        if isinstance(shape.named, (str, typing.ForwardRef)):
            why = (
                f"its annotation {str(shape)!r} does not resolve at runtime. Import its names "
                "outside `if TYPE_CHECKING:`"
            )
        elif _isinstance(value, typing.get_origin(shape.named) or shape.named):
            why = f"{shape} cannot be rebuilt. Use {_PUBLISHABLE}"
        else:
            said = "its type is not annotated" if shape is _PLAIN else f"it is annotated {shape}"
            why = (
                f"{said}. Annotate the type it holds, or convert it to {received.__qualname__} "
                "before publishing"
            )
        self._note(
            f"holds a value of type {held.__qualname__}, but listeners receive "
            f"{received.__qualname__} once the event is stored or sent to a broker: {why}."
        )

    def _note_misfit(self, shape: _Shape, exc: Exception) -> None:
        self._note(
            f"does not fit its annotation {shape}, so listeners receive it as plain JSON: {exc}."
        )

    # Reading

    def read_event(self, cls: type, data: bytes, *, stored_as: str | None = None) -> Any:
        """Rebuild an event of class ``cls`` from its JSON bytes.

        ``stored_as`` is its event type when the bytes come from storage or a
        broker. Another version of the class may have written those, so fields
        this one does not declare are left out. Only the event's own fields: in
        a nested value an unknown field can mean that it is of another class.
        """
        raw = json.loads(data.decode("utf-8"))
        if not isinstance(raw, dict):
            raise ValueError("the payload is not a JSON object")
        if stored_as is not None:
            unknown = _undeclared(cls, raw)
            if unknown:
                _warn_once(
                    (stored_as, *unknown),
                    f"{stored_as}: ignored stored field(s) this version of the class does not "
                    f"declare: {', '.join(map(repr, unknown))}. A newer version of the "
                    "application wrote them, or they were removed from the class.",
                )
                raw = {name: wire for name, wire in raw.items() if name not in unknown}
        return self._build(cls, raw)

    def _build(self, cls: Any, raw: dict[str, Any]) -> Any:
        """Construct ``cls``, assigning ``init=False`` fields afterwards.

        Those are not ``__init__`` parameters; ``object.__setattr__`` sets them
        on a frozen dataclass too.
        """
        schema = self.schema(cls)
        values = self._fields(self.read, raw, schema)
        deferred = {name: values.pop(name) for name in schema.deferred if name in values}
        obj = cls(**values)
        for name, value in deferred.items():
            object.__setattr__(obj, name, value)
        return obj

    def read(self, wire: Any, shape: _Shape) -> Any:
        """Read a JSON value back as its annotation says."""
        if wire is None:
            return None
        if shape.kind == "union":
            return self._read_union(wire, shape)
        if not shape.late:
            return self._read_as(wire, shape)
        mark, outer = self._mark(), self._late
        self._late = outer or shape.kind != "typeddict"
        try:
            return self._read_as(wire, shape)
        except Exception as exc:
            self._rewind(mark)
            self._note_misfit(shape, exc)
            return wire
        finally:
            self._late = outer

    def _read_as(self, wire: Any, shape: _Shape) -> Any:
        kind = shape.kind
        if kind in ("scalar", "choice"):
            try:
                if kind == "choice":
                    return self._read_choice(wire, shape)
                return _SCALARS[shape.cls][1](wire)
            except Exception as exc:
                raise ValueError(f"a stored {type(wire).__name__} is not a valid {shape}") from exc
        if isinstance(wire, list):
            if kind == "list":
                items = self._items(self.read, wire, shape)
                return items if shape.build is list else shape.build(items)
            if kind == "namedtuple":
                return shape.cls(*self._items(self.read, wire, shape))
        elif isinstance(wire, dict):
            if kind == "dataclass":
                return self._read_dataclass(wire, shape.cls)
            if kind == "dict":
                return shape.build(self._pairs(self.read, self.read, wire, shape))
            if kind == "typeddict":
                return self._fields(self.read, wire, self.schema(shape.cls))
            if _is_tagged(wire):  # by a Python version on which the annotation resolves
                return wire["value"]
        return wire

    def _read_choice(self, wire: Any, shape: _Shape) -> Any:
        if repr(wire) in shape.choices:
            return shape.choices[repr(wire)]
        if shape.hints:  # a ``Literal``
            return wire
        # Not a member's own value: a combination of flags, or one for ``_missing_``.
        if isinstance(wire, str) and any(type(member.value) is int for member in shape.cls):
            wire = int(wire)
        return shape.cls(wire)

    def _read_dataclass(self, wire: dict[str, Any], cls: Any) -> Any:
        if not _is_tagged(wire):
            return self._build(cls, wire)
        tag, value = wire[_UNION_TAG], wire["value"]
        subclass = self._subclass_for_tag(cls, tag)
        obj = self.read(value, _Shape(subclass or cls))
        if subclass is None:
            name = _hint_tag(cls)
            _warn_once(
                (tag, name),
                f"nested type tag {tag!r} names no imported subclass of {name}; decoded as "
                f"{name}. Import the module defining the subclass in this process to keep its "
                "type.",
            )
        return obj

    def _read_union(self, wire: Any, shape: _Shape) -> Any:
        if _is_tagged(wire):
            return self._read_tagged(wire, shape)
        members = shape.args
        if self._late:
            # Written without a tag, so a member that is this JSON value comes first.
            members = tuple(sorted(members, key=lambda member: member.distance(wire) > 0))
        mark = self._mark()
        failure: Exception | None = None
        for member in members:
            try:
                return self.read(wire, member)
            except (ValueError, TypeError) as exc:
                failure = failure or exc
                self._rewind(mark)
        assert failure is not None  # a union has members
        self._note_misfit(shape, failure)
        return wire

    def _read_tagged(self, wire: dict[str, Any], shape: _Shape) -> Any:
        tag, value = wire[_UNION_TAG], wire["value"]
        member = next((m for m in shape.args if _hint_tag(m.hint) == tag), None)
        if member is None:
            # Another Python version can spell the same member differently.
            words = _tag_words(tag)
            alike = [m for m in shape.args if _tag_words(_hint_tag(m.hint)) == words]
            member = alike[0] if len(alike) == 1 else None
        if member is not None:
            try:
                return self.read(value, member)
            except ValueError:
                # 0.13 and older tagged a ``Literal``'s value with another member.
                for other in shape.args:
                    if other.kind == "choice" and repr(value) in other.choices:
                        return self.read(value, other)
                raise
        # A subclass of a dataclass member: that member's branch reconstructs it
        # and any failure propagates, never a raw tagged dict.
        bases = [m for m in shape.args if m.kind == "dataclass"]
        owner = next((b for b in bases if self._subclass_for_tag(b.cls, tag)), None)
        if owner is None and len(bases) == 1:
            owner = bases[0]
        if owner is None:
            raise ValueError(f"union type tag {tag!r} names no member of {shape}")
        return self.read(wire, owner)

    def _subclass_for_tag(self, base: type, tag: str) -> type | None:
        """Find the subclass of ``base`` whose ``_hint_tag`` is ``tag``.

        The tag comes from an untrusted payload, and only the top-level event
        type is checked against ``allowed_event_types``. So the tag is matched
        against ``base``'s already-imported subclass tree and never imported.
        Two subclasses carrying the same tag raise ``ValueError``: decoding one
        of them silently would hand back the wrong class.

        The answer, including "no such subclass", is remembered for the walk, so
        a payload repeating a tag searches the tree once, not once per value.
        """
        if (base, tag) in self._subclasses:
            return self._subclasses[(base, tag)]
        matches: list[type] = []
        seen: set[type] = set()
        pending: list[type] = list(base.__subclasses__())
        while pending:
            candidate = pending.pop()
            if candidate in seen:
                continue
            seen.add(candidate)
            if _hint_tag(candidate) == tag:
                matches.append(candidate)
            pending.extend(candidate.__subclasses__())
        if len(matches) > 1:
            raise ValueError(
                f"nested type tag {tag!r} is carried by {len(matches)} subclasses of "
                f"{_hint_tag(base)}: {', '.join(f'{m!r} at 0x{id(m):x}' for m in matches)}; "
                "a tag must name exactly one class"
            )
        found = self._subclasses[(base, tag)] = matches[0] if matches else None
        return found


_warned: set[object] = set()


def _warn_once(key: object, message: str) -> None:
    """Log ``message`` the first time ``key`` is seen, among the last 1024 keys or so."""
    if key in _warned:
        return
    if len(_warned) >= 1024:
        _warned.clear()
    _warned.add(key)
    logger.warning("%s", message)


def _resolve_max_payload_bytes(broker_options: dict[str, Any] | None) -> int:
    """Resolve a consume-side payload cap with the same precedence every
    broker adapter uses for its own write-side cap (``MODULITH_BROKER_
    MAX_PAYLOAD_BYTES`` env var, else ``broker_options["max_payload_bytes"]``,
    else ``DEFAULT_MAX_PAYLOAD_BYTES``) — see db_broker.py's ``_broker_opt``/
    ``_opt_int``, redis_broker.py's env-or-opts chain, and shm_broker.py's own.
    A consumer resolving the cap any other way can dead-letter a payload the
    broker it reads from already accepted.

    A blank value counts as unset. The type and range checks live in
    ``config._validate_max_payload_bytes``, which ``load_configuration`` also
    applies, so a consumer never resolves a cap the configuration rejected.
    """
    opts = broker_options or {}
    cap = _validate_max_payload_bytes(
        os.environ.get(_MAX_PAYLOAD_BYTES_ENV), source=_MAX_PAYLOAD_BYTES_ENV
    )
    if cap is None:
        cap = _validate_max_payload_bytes(opts.get("max_payload_bytes"))
    return DEFAULT_MAX_PAYLOAD_BYTES if cap is None else cap


def _resolve_class(fqcn: str) -> type:
    """Resolve a fully-qualified class name to the class object.

    ``fqcn`` is ``f"{cls.__module__}.{cls.__qualname__}"`` — the exact
    string the outbox stores as ``event_type``. For a top-level class the
    qualname is just the class name; for a nested class it contains dots
    (``Outer.Inner``). We can't assume the last dot separates module from
    class, so we walk decreasing module prefixes until one imports, then
    ``getattr`` down the remaining attribute path.
    """
    parts = fqcn.split(".")
    for split in range(len(parts) - 1, 0, -1):
        module_name = ".".join(parts[:split])
        attr_path = parts[split:]
        try:
            obj: Any = importlib.import_module(module_name)
        except ImportError:
            continue
        try:
            for attr in attr_path:
                obj = getattr(obj, attr)
        except AttributeError:
            continue
        return obj  # type: ignore[no-any-return]
    raise ImportError(f"could not resolve event type {fqcn!r}")


def _event_type_name(event_type: str | type) -> str:
    """Normalize a class or fully-qualified name to the stored event_type."""
    if isinstance(event_type, str):
        return event_type
    return f"{event_type.__module__}.{event_type.__qualname__}"


def _safe_type_hints(obj: Any) -> tuple[dict[str, Any], bool]:
    """Resolve type hints without one bad annotation blocking all the rest.

    ``typing.get_type_hints`` resolves EVERY annotation eagerly, so a single
    ``TYPE_CHECKING``-only forward reference (a name importable only for the
    type checker) raises ``NameError`` and would block reconstruction of the
    whole event — even when the offending field's value needs no coercion. When
    the eager pass fails, fall back to resolving each annotation on its own
    (the same eval-against-module-globals mechanism ``get_type_hints`` uses);
    one that doesn't resolve is kept as its text. The second value says whether
    everything resolved.
    """
    try:
        hints = typing.get_type_hints(obj)
        return {name: hint for name, hint in hints.items() if name != "return"}, True
    except Exception:
        hints = {}
    if sys.version_info >= (3, 14):
        # Under deferred annotations a class has no ``__annotations__`` entry in
        # its dict, so the per-annotation fallback below finds nothing;
        # FORWARDREF turns each unresolvable name into a ForwardRef and keeps
        # the rest.
        try:
            hints = typing.get_type_hints(obj, format=annotationlib.Format.FORWARDREF)
            return {name: hint for name, hint in hints.items() if name != "return"}, False
        except Exception:
            hints = {}

    if isinstance(obj, type):
        sources = [
            (
                dict(vars(klass).get("__annotations__", {}) or {}),
                getattr(sys.modules.get(klass.__module__), "__dict__", {}),
            )
            for klass in reversed(obj.__mro__)
        ]
    else:  # a function, e.g. cls.__init__
        sources = [
            (
                dict(getattr(obj, "__annotations__", {}) or {}),
                getattr(obj, "__globals__", {}),
            )
        ]

    for raw_annotations, globalns in sources:
        for name, annotation in raw_annotations.items():
            if name == "return":
                continue
            hints[name] = annotation
            if isinstance(annotation, str):
                try:
                    hints[name] = eval(annotation, dict(globalns))
                except Exception:
                    continue
    return hints, False


def _event_hints(cls: type) -> tuple[dict[str, Any], bool]:
    """Field hints for an event class, and whether all of them resolved.

    A non-dataclass event also takes its ``__init__`` parameter annotations,
    which win over the class-level ones when resolvable.
    """
    hints, resolved = _safe_type_hints(cls)
    if not dataclasses.is_dataclass(cls):
        # cls is a plain `type` here, so __init__ access is sound; mypy's
        # instance-__init__ caveat doesn't apply to resolving annotations.
        init = cls.__init__  # type: ignore[misc]
        parameters, init_resolved = _safe_type_hints(init)
        resolved = resolved and init_resolved
        for key, hint in parameters.items():
            if key not in hints or not isinstance(hint, (str, typing.ForwardRef)):
                hints[key] = hint
    return hints, resolved


def _lost_init_var(cls: type) -> str | None:
    """The name of an ``InitVar`` without a default.

    An ``InitVar`` is not a field: its value is not stored on the instance, so
    one without a default could never be rebuilt.
    """
    for pseudo in getattr(cls, "__dataclass_fields__", {}).values():
        if (
            pseudo._field_type is dataclasses._FIELD_INITVAR  # type: ignore[attr-defined]
            and pseudo.default is dataclasses.MISSING
            and pseudo.default_factory is dataclasses.MISSING
        ):
            return str(pseudo.name)
    return None


def _undeclared(cls: type, raw: dict[str, Any]) -> list[str]:
    """The stored fields that ``cls`` has no field and no ``__init__`` parameter for."""
    unknown = raw.keys() - getattr(cls, "__dataclass_fields__", {}).keys()
    if not unknown:
        return []
    try:
        parameters = inspect.signature(cls.__init__).parameters  # type: ignore[misc]
    except (TypeError, ValueError):
        return []
    if any(p.kind is inspect.Parameter.VAR_KEYWORD for p in parameters.values()):
        return []
    return sorted(unknown - parameters.keys())


def _instance_attrs(event: Any) -> dict[str, Any]:
    """Read a non-dataclass event's instance attributes.

    Prefers ``__dict__`` (the documented ``vars(event)`` fallback), but also
    supports ``__slots__``-based classes — a bare ``vars()`` call raises the
    raw "vars() argument must have __dict__ attribute" TypeError on those,
    even though slotted events serialize perfectly well.
    """
    attrs = getattr(event, "__dict__", None)
    if attrs is not None:
        return dict(attrs)
    names: list[str] = []
    for klass in type(event).__mro__:
        slots = vars(klass).get("__slots__", ())
        if isinstance(slots, str):
            slots = (slots,)
        for name in slots:
            if name not in ("__dict__", "__weakref__") and name not in names:
                names.append(name)
    if not names:
        raise _Refused(
            "it is not a dataclass and exposes no __dict__ or __slots__ instance "
            "attributes. Declare the event as a dataclass"
        )
    return {name: getattr(event, name) for name in names if hasattr(event, name)}


class JsonEventSerializer:
    """JSON serializer over an event's dataclass fields.

    Conforms structurally to :class:`modulith.protocols.EventSerializer`
    (duck-typed; no inheritance required).

    ``allowed_event_types`` is a deserialization allowlist: when given, only
    the listed event types (classes or fully-qualified names) may be
    reconstructed — any other ``event_type`` raises ``ValueError`` before the
    class is resolved. Set it in production whenever payloads can originate
    outside the trusted process boundary (a shared outbox table, a broker):
    ``deserialize`` imports the module named in ``event_type``, so without an
    allowlist a forged record can trigger arbitrary-module import and
    instantiation.

    Omitting it stays legal because pure *encoding* has no attack surface —
    ``serialize`` never resolves a class, and the framework's own encode-only
    instances (the outbox wire serializer, the direct-publish path) would
    otherwise have to invent an allowlist they never consult. The cost of that
    is that the first ``deserialize`` on an unrestricted instance is announced
    twice: a ``RuntimeWarning`` and a ``modulith.serializers`` log record, so
    the fail-open configuration surfaces both to a developer running with
    default warning filters and to a deployment that captures logs but not
    warnings.

    ``max_payload_bytes`` re-checks the same cap every broker adapter's
    ``publish()`` already enforces (default 16 MiB — ``config.py``'s
    ``DEFAULT_MAX_PAYLOAD_BYTES``). That cap is a write-side guard only:
    ``deserialize`` is the sole place bytes from a broker/outbox row become a
    Python object, and it is the last chokepoint every consume path shares —
    without a check here, a row larger than the configured cap (written by
    another process, another host, or a legitimately large configuration) is
    parsed in full, however large it is. ``check_payload_size`` is that same
    check, which the outbox also runs at publish so it never stores a row
    dispatch would refuse.

    Passing an explicit ``max_payload_bytes`` fixes the cap for this instance.
    Leaving it ``None`` (the default) defers resolution to the first
    ``deserialize`` call, via the same ``_resolve_max_payload_bytes`` env/
    ``broker_options``/default precedence the broker adapters use, read from
    whatever ``Configuration`` is loaded at that moment — never at
    construction time, since module-level instances (the outbox wire
    serializer, an application's own default-constructed serializer) are
    built before any configuration is loaded. The resolved value is cached on
    the instance after the first call.
    """

    def __init__(
        self,
        *,
        allowed_event_types: Iterable[str | type] | None = None,
        max_payload_bytes: int | None = None,
    ) -> None:
        self._allowed_event_types = (
            None
            if allowed_event_types is None
            else {_event_type_name(event_type) for event_type in allowed_event_types}
        )
        self._unrestricted_use_announced = False
        self._max_payload_bytes: int | None = max_payload_bytes

    def serialize(self, event: Any) -> bytes:
        """Encode an event instance to JSON bytes that ``deserialize`` can read.

        Reads dataclass fields when the event is a dataclass (the
        documented ``@event @dataclass`` pattern), falling back to the
        instance attributes (``__dict__`` or ``__slots__``) otherwise.
        Keys are sorted for stable, diffable output in the outbox table.

        The event is rebuilt from the bytes, so its ``__init__`` and
        ``__post_init__`` run once more here. Raises ``TypeError`` naming the
        field when that fails, and logs one WARNING per field that comes back
        as something other than what was published. Raises ``TypeError`` too for
        a class defined inside a function, which ``deserialize`` cannot import.
        """
        cls = type(event)
        walk = _Walk()
        try:
            data = walk.write_event(event)
            rebuilt = walk.read_event(cls, data)
        except _Refused as exc:
            raise TypeError(
                f"cannot JSON-serialize {cls.__qualname__}{walk.where()}: {exc}"
            ) from None
        except Exception as exc:
            raise TypeError(
                f"cannot JSON-serialize {cls.__qualname__}{walk.where()}: no listener could "
                f"rebuild it from its stored fields ({type(exc).__name__}: {exc}). A class with "
                "its own __init__ must accept every stored field by name; a dataclass does"
            ) from exc
        _warn_changes(_event_type_name(cls), walk.changes + _recomputed(event, rebuilt, data))
        if "<locals>" in cls.__qualname__:
            raise TypeError(
                f"cannot JSON-serialize {cls.__name__}: the class is defined inside a function "
                f"({_event_type_name(cls)}), so nothing can import it to read the event back. "
                "Move it to the top level of a module, such as the contracts package"
            )
        return data

    def check_payload_size(self, data: bytes, operation: str) -> None:
        """Raise ``ConfigurationError`` when ``data`` exceeds ``max_payload_bytes``.

        The one place the cap is resolved and compared: ``deserialize`` calls it
        on every consume and the outbox calls it before saving a row, so a
        payload the consume side would refuse never gets stored. A payload
        exactly at the cap passes. ``operation`` names the refused step in the
        message.
        """
        if self._max_payload_bytes is None:
            from .runtime import _runtime

            cfg = _runtime.config
            self._max_payload_bytes = _resolve_max_payload_bytes(
                cfg.broker_options if cfg is not None else None
            )
        if len(data) > self._max_payload_bytes:
            raise ConfigurationError(
                f"{operation} payload is {len(data)} bytes, exceeding "
                f"max_payload_bytes={self._max_payload_bytes}. Refusing to "
                f"{operation} a payload larger than the configured cap."
            )

    def deserialize(self, data: bytes, event_type: str) -> Any:
        """Decode JSON bytes back into an event instance.

        Resolves the class from ``event_type`` (the fully-qualified name),
        then reconstructs it, reading each field back as its annotated
        type so a round-trip is equality-preserving. Non-dataclass events
        are read too, using the class-level annotations merged with
        ``__init__``'s parameter annotations. A stored field the class does
        not declare is left out, with one WARNING naming it. Raises
        ``TypeError`` or ``ValueError`` naming the event type and the field
        when the event cannot be rebuilt.

        ``data`` is untrusted at this boundary (see the class docstring's
        ``max_payload_bytes``): its size is checked before ``decode``/
        ``json.loads`` ever run, so an oversized broker/outbox row is
        rejected instead of allocated and parsed in full.
        """
        self.check_payload_size(data, "deserialize")
        if self._allowed_event_types is not None and event_type not in self._allowed_event_types:
            raise ValueError(f"event type {event_type!r} is not in the allowed event types")
        if self._allowed_event_types is None and not self._unrestricted_use_announced:
            # No allowlist: about to import-resolve an arbitrary class named
            # by the wire event_type (see the class docstring). Announced on
            # both channels because neither alone reaches everyone: a
            # RuntimeWarning is what a developer sees under default filters
            # but is silenced wholesale by PYTHONWARNINGS/-W ignore, while a
            # log record is what a deployment's log pipeline actually
            # captures. The flag bounds each to once per instance, so a hot
            # dispatch loop can't turn either into a flood.
            self._unrestricted_use_announced = True
            message = (
                "JsonEventSerializer with no allowed_event_types resolves an "
                "arbitrary importable class from the wire event_type. Pass "
                "allowed_event_types=[...] whenever payloads can originate "
                "outside this process (a shared outbox table, a broker)."
            )
            warnings.warn(message, RuntimeWarning, stacklevel=2)
            logger.warning("%s", message)
        cls = _resolve_class(event_type)
        walk = _Walk()
        try:
            event = walk.read_event(cls, data, stored_as=event_type)
        except Exception as exc:
            kind = TypeError if isinstance(exc, TypeError) else ValueError
            raise kind(f"cannot decode {event_type}{walk.where()}: {exc}") from exc
        _warn_changes(event_type, walk.changes)
        return event


def _recomputed(event: Any, rebuilt: Any, data: bytes) -> list[tuple[str, str]]:
    """The fields that ``__init__`` or ``__post_init__`` set to another value in a copy."""
    try:
        # Unequal is not yet different: NaN, a datetime in a repeated hour and a class
        # without ``__eq__`` compare unequal to themselves rebuilt.
        again = data if rebuilt == event else _Walk().write_event(rebuilt)
    except Exception:
        # Plain JSON that does not fit its annotation, named already, or an
        # ``__eq__`` that raises. The event can be published.
        return []
    if again == data:
        return []
    before, after = json.loads(data), json.loads(again)
    return [
        (
            f".{name}",
            "reads back with another value: __init__ or __post_init__ computes it again when a "
            "listener's copy of the event is rebuilt. Compute it only when it is not given.",
        )
        for name in before
        if before[name] != after.get(name)
    ]


def _warn_changes(event_type: str, changes: list[tuple[str, str]]) -> None:
    for path, message in changes:
        _warn_once((event_type, path), f"{event_type}{path} {message}")
