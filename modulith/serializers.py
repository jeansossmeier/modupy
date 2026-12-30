"""The default JSON event serializer.

modulith's outbox stores events as bytes so any serialization strategy
works — Pydantic, MessagePack, Avro, Protobuf. The framework ships one
default: JSON over the event's dataclass fields. It's human-readable in
the database (Postgres ``JSONB``), dependency-free, and good enough for
the overwhelming majority of applications.

JSON has no ``datetime``, ``UUID`` or ``Decimal`` and one kind of array, so
the event class's annotations are the schema: they say how each value is
written and what it is read back as.

A value of the type its annotation names (or a dataclass that inherits from
it, imported in the consuming process) arrives equal, with that type. That
covers nested dataclasses, ``NamedTuple`` and ``TypedDict``, enums and
``Literal``, ``NewType`` and type aliases, unions, and lists, tuples, sets
and dicts of these. An abstract annotation arrives as ``list``
(``Sequence``, ``Iterable``, ``Collection``), ``frozenset`` (``Set``),
``set`` (``MutableSet``) or ``dict`` (``Mapping``, ``defaultdict``). The keys
of a dict arrive sorted.

Any other value is sent in its JSON form. What becomes of it:

* It arrives as something else (a ``datetime`` under ``Any`` as its text, a
  ``tuple`` in a ``list`` field as a list): ``serialize`` accepts it, and one
  WARNING names the field.
* No consumer could rebuild the event from it: ``serialize`` raises
  ``TypeError`` in the publisher, naming the event type and the path to the
  value. So it does for a value JSON has no form for, for two dict keys that
  are written or read as one, and for an event that nests lists and dicts more
  than 200 deep, which a consumer is not sure to have the stack to read.

An event of plain values that match their annotations is known to be readable.
Any other, and one whose class runs code of its own when it is built, is read
back before its bytes are returned, so ``serialize`` never guesses.

:class:`_Shape` is the only place that interprets an annotation. It writes,
reads and checks the values of one, and keeps what makes the common ones fast.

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
import gc
import importlib
import inspect
import itertools
import json
import logging
import math
import operator
import os
import re
import reprlib
import sys
import threading
import types
import typing
import warnings
import weakref
from collections import abc
from collections.abc import Callable, Iterable
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from enum import Enum, EnumType
from functools import cached_property
from typing import Any, Union
from uuid import UUID

from ._error_text import error_text, exception_text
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

# type's own descriptors: reading a class through them runs none of its code
_class_dict = type.__dict__["__dict__"].__get__
_class_mro = type.__dict__["__mro__"].__get__
_class_module = type.__dict__["__module__"].__get__
_class_qualname = type.__dict__["__qualname__"].__get__
_module_dict = vars(types.ModuleType)["__dict__"].__get__


def _ids(*classes: Any) -> frozenset[int]:
    """Classes by ``id``: a set of them would run a metaclass's ``__eq__`` and ``__hash__``."""
    return frozenset(map(id, classes))


_NULL = _ids(type(None))
_AS_IS = _ids(str, int, float, bool, type(None))  # JSON holds these as they are
_JSON = _AS_IS | _ids(list, dict)

# The deepest nesting of lists and dicts serialize writes, the event's own dict counted.
# Writing or reading takes at most 3 frames a level, so under the default recursion
# limit of 1,000 each side has the stack for it with 350 frames used already, on any
# Python version and in a process meeting its classes first.
_MAX_NESTING = 200

_PUBLISHABLE = (
    "str, int, float, bool, None, datetime, date, UUID, Decimal, enums, dataclasses without "
    "type parameters, NamedTuples, TypedDicts, and lists, tuples, sets or dicts of these"
)


# ---------------------------------------------------------------------------
# Scalars
# ---------------------------------------------------------------------------


class _Scalar(typing.NamedTuple):
    """How the values of one scalar class travel.

    The sets hold the ``id``\\ s of classes. ``fitting`` ones are JSON values that
    are of this class as they are, and ``maybe`` ones may read as it.
    """

    encode: Callable[[Any], Any]
    read: Callable[[Any, bool], Any]  # a JSON value; ``True``: a string is no number or bool
    parse: Callable[[str], Any] | None  # ``read`` for a string, where that flag changes nothing
    as_is: frozenset[int]  # classes whose instances are sent as they are
    kept: frozenset[int]  # JSON values that ``read`` returns as they are
    fitting: frozenset[int]
    maybe: frozenset[int]


def _read_int(wire: Any, strict: bool) -> Any:
    """Read an ``int`` as 0.13.2 did, except that a fractional float stays one.

    A string parses as an int, or as a decimal equal to one (``"5.00"``, a
    ``Decimal`` published into the field); anything else raises.
    """
    if isinstance(wire, int):
        return wire
    if isinstance(wire, float):
        if not math.isfinite(wire):
            raise ValueError(f"cannot convert {wire!r} to int")
        return int(wire) if wire.is_integer() else wire
    if strict:
        return wire
    if isinstance(wire, str):
        try:
            return int(wire)
        except ValueError:
            try:
                number = Decimal(wire)
            except ArithmeticError:
                number = Decimal("nan")
            # 4300 digits: the limit int() itself puts on a string
            if (
                not number.is_finite()
                or number != number.to_integral_value()
                or number.adjusted() > 4300
            ):
                raise
            return int(number)
    return int(wire)


def _read_float(wire: Any, strict: bool) -> Any:
    if isinstance(wire, int) and not isinstance(wire, bool):
        return float(wire)
    return wire if strict else float(wire)


def _read_bool(wire: Any, strict: bool) -> Any:
    if wire == "true" or wire == "false":
        return wire if strict else wire == "true"
    return wire


# A date part ``fromisoformat`` takes, its one-character separator (any, a newline
# included), then hour 24.
_HOUR_24 = re.compile(
    r"(?:[0-9]{4}-[0-9]{2}-[0-9]{2}|[0-9]{8}|[0-9]{4}-?W[0-9]{2}(?:-?[0-9])?).24", re.DOTALL
)


def _parse_datetime(wire: str) -> datetime:
    """``datetime.fromisoformat``, refusing hour 24 on every Python version.

    Python 3.14 reads ``"2024-05-06T24:00"`` as the next midnight and earlier
    versions refuse it, so producers and consumers on different versions would
    disagree; the outbox reads its own timestamps the same way.
    """
    result = datetime.fromisoformat(wire)
    if not (result.hour or result.minute or result.second or result.microsecond) and (
        _HOUR_24.match(wire)
    ):
        raise ValueError(f"hour 24 in {wire!r} is no time of day")
    return result


def _parse_date(wire: str) -> date:
    try:
        return date.fromisoformat(wire)
    except ValueError:  # a datetime is a date; its text carries the time
        return _parse_datetime(wire)


def _parse_uuid(wire: Any) -> UUID:
    if not isinstance(wire, str):  # UUID() fails on one with AttributeError
        raise TypeError(f"a UUID is written as a string, not {type(wire).__name__}")
    return UUID(wire)


def _rich(cls: Any, parse: Callable[[Any], Any], encode: Callable[[Any], str]) -> _Scalar:
    """A class that travels as text."""
    maybe = _JSON if cls is Decimal else _ids(str)  # Decimal also takes a number
    none = frozenset[int]()
    return _Scalar(encode, lambda wire, strict: parse(wire), parse, _NULL, _NULL, none, maybe)


def _same(value: Any) -> Any:
    return value


_SCALARS: dict[int, _Scalar] = {
    id(str): _Scalar(
        _same,
        lambda wire, strict: wire,
        None,
        _ids(str) | _NULL,
        _JSON - _ids(dict),
        _ids(str),
        _ids(),
    ),
    id(bool): _Scalar(
        _same,
        _read_bool,
        None,
        _ids(bool) | _NULL,
        _JSON - _ids(dict, str),
        _ids(bool),
        _ids(),
    ),
    id(int): _Scalar(
        _same,
        _read_int,
        None,
        _ids(int, bool) | _NULL,
        _ids(int, bool) | _NULL,
        _ids(int, bool),
        _ids(float),
    ),
    id(float): _Scalar(
        _same,
        _read_float,
        None,
        _ids(float) | _NULL,
        _ids(float) | _NULL,
        _ids(float, int, bool),
        _ids(),
    ),
    id(datetime): _rich(datetime, _parse_datetime, datetime.isoformat),
    id(date): _rich(date, _parse_date, date.isoformat),
    id(UUID): _rich(UUID, _parse_uuid, UUID.__str__),
    id(Decimal): _rich(Decimal, Decimal, Decimal.__str__),
}

_FLOAT_INT = int(sys.float_info.max)

_TIMES = (datetime, date)


def _unfrozen(hint: Any) -> Any:
    """``hint``, or the class that freezegun has put its own in the place of.

    Each of the two passes for a subclass of the other. A shape outlives the test
    that froze the time.
    """
    if isinstance(hint, type):
        for cls in _TIMES:
            if issubclass(hint, cls) and issubclass(cls, hint):
                return cls
    return hint


# ---------------------------------------------------------------------------
# Values with no annotation to go by
# ---------------------------------------------------------------------------


class _Refused(TypeError):
    """A value ``serialize`` does not accept; the message says why and the way out."""


class _MergedKeys(ValueError):
    """Two keys of a stored dict that its key type reads as one key."""


def _to_jsonable(obj: Any) -> Any:
    """Convert a value to plain JSON by what it is, whatever its annotation says.

    ``Decimal`` becomes a string, not a float, so precision survives.
    """
    if obj is None or isinstance(obj, (str, int, float)):
        return obj
    if type(obj) is not dict and type(obj) is not list:  # no check here takes either
        if isinstance(obj, Enum):
            return _to_jsonable(obj.value)
        if isinstance(obj, datetime):
            return datetime.isoformat(obj)
        if isinstance(obj, date):
            return date.isoformat(obj)
        if isinstance(obj, UUID):
            return UUID.__str__(obj)
        if isinstance(obj, Decimal):
            return Decimal.__str__(obj)
        if hasattr(type(obj), "__dataclass_fields__"):
            _refuse_lost_init_var(type(obj))
            return {f.name: _to_jsonable(getattr(obj, f.name)) for f in dataclasses.fields(obj)}
    if isinstance(obj, (list, tuple, set, frozenset)):
        return [v if id(type(v)) in _AS_IS else _to_jsonable(v) for v in obj]
    if isinstance(obj, dict):
        return _json_keys(
            {
                key if type(key) is str else _json_key(key): (
                    value if id(type(value)) in _AS_IS else _to_jsonable(value)
                )
                for key, value in obj.items()
            },
            obj,
        )
    raise _Refused(f"a {type(obj).__qualname__} has no JSON form. Publish {_PUBLISHABLE}")


def _refused_at(obj: Any) -> list[Any]:
    """The steps from ``obj`` to the value ``_to_jsonable`` refuses in it."""
    steps: list[Any] = []
    while True:
        children: Iterable[tuple[Any, Any]] = ()
        if hasattr(type(obj), "__dataclass_fields__"):
            children = [(f.name, getattr(obj, f.name)) for f in dataclasses.fields(obj)]
        elif isinstance(obj, dict):
            children = [((key,), value) for key, value in obj.items()]
        elif isinstance(obj, (list, tuple, set, frozenset)):
            children = [((index,), value) for index, value in enumerate(obj)]
        for step, child in children:
            try:
                _to_jsonable(child)
            except _Refused:
                steps.append(step)
                obj = child
                break
        else:
            return steps


def _is_json(obj: Any) -> bool:
    """Whether ``obj`` is what a JSON parser makes, so that it arrives as it was sent."""
    items: Iterable[Any]
    if type(obj) is list:
        items = obj
    elif type(obj) is dict:
        if not _STR.issuperset(map(id, map(type, obj))):
            return False
        items = obj.values()
    else:
        return id(type(obj)) in _AS_IS
    for item in items:  # a loop: no frame more per nesting level
        if id(type(item)) not in _AS_IS and not _is_json(item):
            return False
    return True


_STR = _ids(str)
_NAN = float("nan")


def _json_key(key: Any) -> Any:
    """The text, number, bool or ``None`` that a dict key travels as."""
    wire = _to_jsonable(key) if isinstance(key, (Enum, datetime, date, UUID, Decimal)) else key
    if wire is None or isinstance(wire, (str, int, float)):
        # JSON writes every NaN "NaN": one object for all makes two NaN keys collide
        return _NAN if wire != wire else wire
    raise _Refused(
        f"a dict key of type {type(key).__qualname__} has no JSON form. "
        "Use str, int, float, bool, datetime, date, UUID, Decimal or enum keys"
    )


def _key_text(key: Any) -> str:
    """The text a dict key is read from."""
    wire = _json_key(key)
    return wire if isinstance(wire, str) else json.dumps(wire)


def _check_enum_key(key: Any, decoded: Any) -> None:
    if isinstance(key, Enum) and isinstance(decoded, Enum) and decoded is not key:
        raise _Refused(
            f"dict key {_quoted(key)} would be read as {_quoted(decoded)}. "
            "Use distinct JSON keys for enum members"
        )


def _json_keys(wire: dict[Any, Any], source: dict[Any, Any]) -> dict[Any, Any]:
    """``wire``, made from ``source``, with keys that JSON can sort and tell apart.

    Keys of one kind stay as they are, so 2 is written before 10; keys that do
    not sort together become text.
    """
    if len(wire) == len(source):
        try:
            sorted(wire)
            return wire
        except TypeError:
            wire = {_key_text(key): value for key, value in wire.items()}
    if len(wire) < len(source):
        first, second, text = typing.cast(tuple[Any, Any, Any], _merged(source, _key_text))
        raise _Refused(
            f"two of its keys have the same JSON text. {_quoted(first)} and {_quoted(second)} are "
            f"both written as {_quoted(text)}, so one entry would be lost. Use keys of one type"
        )
    return wire


def _merged(keys: Iterable[Any], read: Callable[[Any], Any]) -> tuple[Any, Any, Any] | None:
    """The first two of ``keys`` that ``read`` turns into one key, and that key, else None."""
    seen: dict[Any, Any] = {}
    for key in keys:
        one = read(key)
        first = seen.setdefault(one, key)
        if first is not key:
            return first, key, one
    return None


# ---------------------------------------------------------------------------
# Tags and type hints
# ---------------------------------------------------------------------------


def _hint_tag(hint: Any) -> str:
    """Return the wire tag for a union member annotation, running none of a class's code."""
    if isinstance(hint, type):
        return f"{_class_module(hint)}.{_class_qualname(hint)}"
    return repr(hint)


def _tag_words(tag: str) -> list[str]:
    """The names in a tag, without the notation for a union nested in it.

    Python 3.14 writes ``X | None`` where older versions write
    ``typing.Optional[X]``, and typing's cache can swap the members.
    """
    notation = {"None", "NoneType", "typing.Optional", "typing.Union"}
    return sorted(word for word in re.findall(r"[^\s\[\],|]+", tag) if word not in notation)


_TAG_PARTS = re.compile(r"""'(?:\\.|[^'\\])*'|"(?:\\.|[^"\\])*"|[^\[\],|'"]+|.""")


class _Tag(typing.NamedTuple):
    name: str
    args: tuple[_Tag, ...] = ()
    nullable: bool = False

    def accepts(self, old: _Tag) -> bool:
        """An old argument may have gained None, but cannot move or lose it."""
        return (
            self.name == old.name
            and (self.nullable or not old.nullable)
            and len(self.args) == len(old.args)
            and all(now.accepts(then) for now, then in zip(self.args, old.args, strict=True))
        )


def _tag_union(members: list[_Tag]) -> _Tag:
    if len(members) == 1:
        return members[0]
    choices = tuple(sorted(m for m in members if m.name != "None"))
    if len(choices) == 1:
        return choices[0]._replace(nullable=True)
    return _Tag("typing.Union", choices, len(choices) < len(members))


def _tag_structure(tag: str) -> _Tag | None:
    """Normalize nested unions, keeping generic arguments in their original positions.

    Tags are stored text. Read only brackets and separators outside quoted literals,
    without resolving any names or evaluating an expression.
    """
    stack: list[tuple[str, list[_Tag], list[_Tag]]] = []
    args: list[_Tag] = []
    members: list[_Tag] = []
    name = ""
    nested = None
    for part in _TAG_PARTS.finditer(tag + ","):
        token = part[0].strip()
        if token == "[":
            if nested is not None or len(stack) >= _MAX_NESTING:
                return None
            stack.append((name, args, members))
            name, args, members = "", [], []
        elif token in ("|", ",", "]"):
            if not name and nested is None:
                return None
            members.append(nested or _Tag("None" if name == "NoneType" else name))
            name, nested = "", None
            if token == "|":
                continue
            args.append(_tag_union(members))
            members = []
            if token == "]":
                if not stack:
                    return None
                inner = args
                outer, args, members = stack.pop()
                if outer == "typing.Optional":
                    inner.append(_Tag("None"))
                if outer in ("typing.Union", "typing.Optional"):
                    nested = _tag_union(inner)
                else:
                    nested = _Tag(outer, tuple(inner))
        elif token:
            if nested is not None:
                return None
            name += token
    return args[0] if not stack and len(args) == 1 else None


def _is_tagged(wire: Any) -> bool:
    return (
        type(wire) is dict
        and len(wire) == 2
        and "value" in wire
        and isinstance(wire.get(_UNION_TAG), str)
    )


# Generic hints, whose attributes name no alias: a typing one answers _unwrap_alias's
# attribute checks in Python.
_NEVER_ALIASES = frozenset(
    type(hint)
    for hint in (
        list[int],
        int | None,
        typing.Optional[int],  # noqa: UP045
        typing.Union[int, str],  # noqa: UP007
        typing.List[int],  # noqa: UP006
        typing.Literal[1],
        abc.Callable[[], None],
    )
)


def _is_alias(hint: Any) -> bool:
    """Whether ``hint`` is a ``type X = ...`` alias, typing's or typing_extensions'."""
    return type(hint).__name__ == "TypeAliasType"


def _unwrap_alias(hint: Any) -> Any:
    """Resolve ``NewType`` and ``type X = ...`` aliases to the type they name, and
    an ``Annotated`` type, which ``get_type_hints`` strips anywhere but behind an
    alias, to the type it annotates.

    Callers apply this to the hint itself, never to union members before
    ``_hint_tag``: stored union tags name a ``NewType`` member by its repr.
    An alias whose lazy value cannot be evaluated (a ``TYPE_CHECKING``-only
    name) or that cycles back to itself stays opaque, so its field carries
    plain JSON; running out of stack evaluating it raises ``RecursionError``.
    """
    if type(hint) in _NEVER_ALIASES:
        return hint
    seen: set[int] = set()
    while id(hint) not in seen:
        seen.add(id(hint))
        if hasattr(hint, "__supertype__"):
            hint = hint.__supertype__
        elif _is_alias(hint):
            try:
                hint = hint.__value__
            except RecursionError:
                raise
            except Exception:
                return hint
        elif typing.get_origin(hint) is typing.Annotated:
            hint = hint.__origin__
        else:
            return hint
    return hint


def _safe_type_hints(obj: Any) -> tuple[dict[str, Any], bool]:
    """Resolve type hints without one bad annotation blocking all the rest.

    ``typing.get_type_hints`` resolves EVERY annotation eagerly, so a single
    ``TYPE_CHECKING``-only forward reference (a name importable only for the
    type checker) raises ``NameError`` and would block reconstruction of the
    whole event — even when the offending field's value needs no coercion. When
    the eager pass fails, fall back to resolving each annotation on its own
    (the same eval-against-module-globals mechanism ``get_type_hints`` uses);
    one that doesn't resolve is kept as its text. The second value says whether
    everything resolved. Running out of stack is no annotation that fails to
    resolve: it raises ``RecursionError``, where a field read with no hint would
    arrive as its stored JSON.
    """
    try:
        hints = typing.get_type_hints(obj)
        return {name: hint for name, hint in hints.items() if name != "return"}, True
    except RecursionError:
        raise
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
        except RecursionError:
            raise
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
                except RecursionError:
                    raise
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
        if isinstance(init, types.WrapperDescriptorType):  # dict's or object's has none
            return hints, resolved
        parameters, init_resolved = _safe_type_hints(init)
        resolved = resolved and init_resolved
        for key, hint in parameters.items():
            if key not in hints or not isinstance(hint, (str, typing.ForwardRef)):
                hints[key] = hint
    return hints, resolved


# ---------------------------------------------------------------------------
# What is known of a class
# ---------------------------------------------------------------------------


class _Schema:
    """What writing and reading need to know about a class."""

    def __init__(self, cls: type, hints: dict[str, Any], resolved: bool) -> None:
        self.hints = hints
        self.resolved = resolved
        self.shapes = shapes = {name: _Shape(hint).real for name, hint in hints.items()}
        is_dataclass = dataclasses.is_dataclass(cls)
        fields = dataclasses.fields(cls) if is_dataclass else ()
        self.fields = tuple(f.name for f in fields)
        self.class_vars = frozenset(
            name
            for name, field in getattr(cls, "__dataclass_fields__", {}).items()
            if field._field_type is dataclasses._FIELD_CLASSVAR  # type: ignore[attr-defined]
        )
        # ``init=False`` fields, which are set after construction
        self.deferred = frozenset(f.name for f in fields if not f.init)
        self.runs_code = _runs_code(cls)
        stored = (
            {name: shapes.get(name, _PLAIN) for name in self.fields} if is_dataclass else shapes
        )
        # Each stored field, with what its shape does to the usual values so that most
        # need no call: where a union carries its tag, and where it does not.
        self.tagged = {n: (s.as_is, s.exact, s.encode, s) for n, s in stored.items()}
        self.bare = {n: (s.bare, s.exact, s.encode, s) for n, s in stored.items()}
        self.reads = {n: (s.kept, s.parse, s) for n, s in shapes.items()}
        self.lost = _lost_init_var(cls)
        self.cls: Any = cls

    @cached_property
    def takes(self) -> frozenset[str] | None:
        """The stored fields the class can be built from; None for any."""
        options: dict[str, Any] = {}
        if sys.version_info >= (3, 14):
            # Evaluating deferred annotations would fail on a name that does not resolve.
            options["annotation_format"] = annotationlib.Format.FORWARDREF
        try:
            parameters = inspect.signature(self.cls.__init__, **options).parameters
        except (TypeError, ValueError):
            return None
        if any(p.kind is inspect.Parameter.VAR_KEYWORD for p in parameters.values()):
            return None
        return frozenset({*parameters, *getattr(self.cls, "__dataclass_fields__", ())})


# A schema lives on its class, so it goes with it: a module-level cache, even a
# weak-keyed one, keeps alive a class its own hints refer to.
_SCHEMA = "__modulith_schema__"


def _schema(cls: type, seen: dict[int, _Schema]) -> _Schema:
    """The schema of ``cls``.

    It is kept for the process once every hint in it resolves. Before that, a
    name defined later is looked for again, once per event: ``seen`` is the
    event's.
    """
    schema: _Schema | None = _class_dict(cls).get(_SCHEMA)
    if schema is not None and schema.resolved:
        return schema
    if id(cls) in seen:
        return seen[id(cls)]
    hints, resolved = _event_hints(cls)
    if schema is None or resolved or schema.hints != hints:
        schema = _Schema(cls, hints, resolved)
        try:
            type.__setattr__(cls, _SCHEMA, schema)  # past a metaclass's own __setattr__
        except TypeError:
            pass  # a built-in class takes no attribute
    seen[id(cls)] = schema
    return schema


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


def _refuse_lost_init_var(cls: type) -> None:
    lost = _lost_init_var(cls)
    if lost is not None:
        raise _Refused(
            f"InitVar {lost!r} of {cls.__qualname__} has no default, so its value is not stored "
            "and the object could not be rebuilt. Give it a default or make it a regular field"
        )


def _runs_code(cls: type) -> bool:
    """Whether building a ``cls`` runs code that can refuse the stored fields or change them.

    What ``@dataclass`` generates does neither.
    """
    if "__dataclass_fields__" not in _class_dict(cls):
        return True
    if any("__call__" in _class_dict(meta) for meta in _class_mro(type(cls))[:-2]):
        return True
    for name in ("__init__", "__new__", "__setattr__", "__post_init__"):
        found = next((k for k in _class_mro(cls) if name in _class_dict(k)), object)
        code = getattr(_class_dict(found).get(name), "__code__", None)
        if found is not object and (code is None or code.co_filename != "<string>"):
            return True
    return False


# Modules whose classes no dataclass stands in for: builtins, containers, the
# types read from a string, and typing's special forms.
_PLAIN_MODULES = frozenset(
    {"builtins", "collections", "collections.abc", "datetime", "decimal", "types", "typing", "uuid"}
)


def _may_hold_dataclass(hint: Any) -> bool:
    """Whether ``hint`` names a class a dataclass can fill: one other than an Enum or a plain type.

    modulith 0.13.2 wrote a dataclass subclass untagged, so a stored abstract
    collection of such a class may hold fields nothing here takes.
    """
    seen: set[int] = set()
    stack = [hint]
    while stack:
        part = _unwrap_alias(stack.pop())
        if id(part) in seen:
            continue
        seen.add(id(part))
        cls = typing.get_origin(part) or part
        if typing.is_typeddict(cls):
            stack.extend(_event_hints(cls)[0].values())
            continue
        if isinstance(cls, type) and not issubclass(cls, Enum):
            if cls.__module__ not in _PLAIN_MODULES:
                return True
        if cls is not typing.Literal:
            stack.extend(typing.get_args(part))
    return False


# ---------------------------------------------------------------------------
# Subclasses named by a tag
# ---------------------------------------------------------------------------

# Live classes that still shared a tag after the gc cycle a decode ran for them.
_collected_ties: weakref.WeakSet[type] = weakref.WeakSet()
# Held while a tag's classes are looked up, never during the gc cycle, which may
# run a finalizer that takes a lock a decoding thread holds. Reentrant: a cycle
# Python starts on its own while it is held may run a finalizer that decodes.
_tie_lock = threading.RLock()
# The thread running the cycle a tie needs and the event set when it ends: a
# thread that needs a cycle then waits for it, holding none of the classes.
_collecting: tuple[int, threading.Event] | None = None


def _subclass_tags(base: type) -> frozenset[str]:
    """Every ``_hint_tag`` currently carried by a subclass of ``base``.

    Keeps only the tag strings, never references to the classes, so a ``gc.collect()``
    inside ``_subclass_for_tag`` can still collect lingering subclasses.
    """
    tags: set[str] = set()
    seen: set[type] = set()
    pending: list[type] = type.__subclasses__(base)
    while pending:
        candidate = pending.pop()
        if candidate in seen:
            continue
        seen.add(candidate)
        tags.add(_hint_tag(candidate))
        pending.extend(type.__subclasses__(candidate))
    return frozenset(tags)


def _tagged_subclasses(base: type, tag: str) -> list[type]:
    """Every class in ``base``'s subclass tree whose ``_hint_tag`` is ``tag``."""
    matches: list[type] = []
    seen: set[type] = set()
    pending: list[type] = type.__subclasses__(base)
    while pending:
        candidate = pending.pop()
        if candidate in seen:
            continue
        seen.add(candidate)
        if _hint_tag(candidate) == tag:
            matches.append(candidate)
        pending.extend(type.__subclasses__(candidate))
    return matches


def _replaced_by_slots(cls: type, matches: list[type]) -> bool:
    """Whether ``cls`` is a class ``@dataclass(slots=True)`` replaced by one of
    ``matches``: the class it returns is built from a copy of the replaced one's
    ``__dict__``, so it shares its very ``__dataclass_fields__`` dict, and adds
    ``__slots__``, which the replaced one lacks."""
    fields = _class_dict(cls).get("__dataclass_fields__")
    return (
        fields is not None
        and "__slots__" not in _class_dict(cls)
        and any(
            "__slots__" in _class_dict(match)
            and _class_dict(match).get("__dataclass_fields__") is fields
            for match in matches
        )
    )


def _bound_class(cls: type) -> Any:
    """What ``cls``'s module binds under its qualname, read through dicts alone, so
    no class code runs; None when nothing is bound there."""
    try:
        namespace: Any = _module_dict(sys.modules[_class_module(cls)])
        for name in _class_qualname(cls).split("."):
            found = namespace.get(name)
            namespace = _class_dict(found)  # TypeError when not a class
    except (KeyError, TypeError):
        return None
    return found


def _bound_first(matches: list[type]) -> list[type]:
    """Only the class the tag's module binds under its qualname, of several, if it is
    one; never a class ``@dataclass(slots=True)`` replaced by another of them."""
    if len(matches) < 2:
        return matches
    # A method's zero-arg super() cell keeps the replaced class alive on Python < 3.14.
    matches = [match for match in matches if not _replaced_by_slots(match, matches)]
    bound = _bound_class(matches[0])
    return [match for match in matches if match is bound] or matches


def _builds_as_event(cls: type) -> bool:
    """Whether ``@dataclass`` processed ``cls`` itself or ``@event`` marks it,
    itself or through a base: the classes a payload can have built."""
    return "__dataclass_fields__" in _class_dict(cls) or any(
        _class_dict(klass).get("__modulith_event__") is True for klass in _class_mro(cls)
    )


def _subclass_for_tag(base: type, tag: str) -> type | None:
    """Find the subclass of ``base`` whose ``_hint_tag`` is ``tag``.

    The tag comes from an untrusted payload, and only the top-level event
    type is checked against ``allowed_event_types``. So the tag is matched
    against ``base``'s already-imported subclass tree and never imported,
    and the subclass it names passes the gate an unlisted event type does
    (``_builds_as_event``) or raises ``TypeError``, with no code of any
    subclass run on the way. Of several subclasses carrying the same tag,
    one ``@dataclass(slots=True)`` replaced is never built, and the class the
    tag's module binds under its qualname is, as the top-level ``event_type``
    resolves; with none bound there, one gc cycle frees any that only linger
    (a class made again and dropped), at most once per set of live classes,
    also when threads decode it at once, so a repeated tag cannot make every
    decode collect.
    Several still alive then raise ``ValueError``: decoding one of them
    silently could hand back the wrong class.
    """
    global _collecting
    while True:
        cycle = None
        try:
            with _tie_lock:
                matches = _bound_first(_tagged_subclasses(base, tag))
                if len(matches) < 2 or _collected_ties.issuperset(matches):
                    break
                if _collecting is not None:
                    if _collecting[0] == threading.get_ident():
                        break  # a finalizer of this thread's own cycle decodes
                    running = _collecting[1]
                else:
                    cycle = threading.Event()
                    _collecting, running = (threading.get_ident(), cycle), None
            del matches  # so the collection can free a lingering one
            if running is not None:
                running.wait()
                continue
            gc.collect()
            with _tie_lock:
                matches = _bound_first(_tagged_subclasses(base, tag))
                if len(matches) > 1:
                    _collected_ties.update(matches)
        finally:
            # Whatever raised once the cycle was marked running, threads waiting
            # for it wake and look again.
            if cycle is not None:
                if _collecting is not None and _collecting[1] is cycle:
                    _collecting = None
                cycle.set()
        break
    if len(matches) > 1:
        raise ValueError(
            f"nested type tag {_quoted(tag)} is carried by {len(matches)} subclasses of "
            f"{_hint_tag(base)}: {', '.join(f'{m!r} at 0x{id(m):x}' for m in matches)}; "
            "a tag must name exactly one class"
        )
    found = matches[0] if matches else None
    if found is not None and not _builds_as_event(found):
        raise TypeError(
            f"nested type tag {_quoted(tag)} names a subclass of {_hint_tag(base)} that is "
            "neither a dataclass nor marked @event, so it is not built from a payload; "
            "decorate it @dataclass or mark it @event"
        )
    return found


# ---------------------------------------------------------------------------
# One pass over one event
# ---------------------------------------------------------------------------


class _Writer:
    """One event being written.

    ``tags`` is false below an abstract collection or a ``NamedTuple``, whose
    union values name their member only where 0.13.2 readers would lose the
    class, ``late`` also below a ``TypedDict``, and ``muted`` below a value whose
    annotation says nothing: no reader goes by the annotations in there.

    ``trail`` collects the steps to a value that raises, innermost first, while
    its error passes; writing what is accepted keeps no path. ``unsure`` says that
    the bytes must be read back to know what becomes of them.
    """

    def __init__(self, event_type: str) -> None:
        self.event_type = event_type
        self.tags = True
        self.late = False
        self.muted = False
        self.alternatives = False  # the reader may pick a different enclosing member
        self.check_keys = False
        self.trail: list[Any] = []
        self.unsure = False
        self.held: dict[int, Any] = {}  # what a shape that may refuse its value was given
        self.rebuilds = False  # a class in the event runs code when it is built
        self.schemas: dict[int, _Schema] = {}
        self.fitted: _Fitted = {}

    def event(self, event: Any) -> dict[Any, Any]:
        if dataclasses.is_dataclass(event) and not isinstance(event, type):
            return self.fields(event)
        self.rebuilds = True
        return self.named(_instance_attrs(event), _schema(type(event), self.schemas))

    def fields(self, obj: Any) -> dict[Any, Any]:
        """The fields of a dataclass instance, each by its own annotation."""
        schema: _Schema | None = type(obj).__dict__.get(_SCHEMA)
        if schema is None or not schema.resolved:
            schema = _schema(type(obj), self.schemas)
        if schema.lost is not None:
            _refuse_lost_init_var(type(obj))
        if schema.runs_code and not self.muted:
            self.rebuilds = True
        wire = {}
        name = None
        table = schema.tagged if self.tags else schema.bare
        try:
            for name, (as_is, exact, encode, shape) in table.items():
                value = getattr(obj, name)
                kind = id(type(value))
                if kind in as_is:
                    wire[name] = value
                elif kind == exact:
                    wire[name] = encode(value)
                else:
                    wire[name] = shape.write(value, self)
        except Exception:
            self.trail.append(name)
            raise
        return wire

    def named(self, values: dict[Any, Any], schema: _Schema) -> dict[Any, Any]:
        """The entries of a dict, each by the annotation of the field its key names."""
        wire = {}
        name = None
        table = schema.tagged if self.tags else schema.bare
        try:
            for name, value in values.items():
                as_is, exact, encode, shape = table.get(name) or _UNWRITTEN
                kind = id(type(value))
                wire[name if type(name) is str else _json_key(name)] = (
                    value
                    if kind in as_is
                    else encode(value)
                    if kind == exact
                    else shape.write(value, self)
                )
        except Exception:
            self.trail.append(name if type(name) is str else (name,))
            raise
        if _STR.issuperset(map(id, map(type, values))):
            return wire
        self.unsure = self.unsure or not self.muted  # a key arrives as its text
        return _json_keys(wire, values)

    def untagged(self, shape: _Shape, value: Any) -> Any:
        """The JSON form of ``value``, whose unions carry no tag."""
        outer = self.tags, self.late
        self.tags, self.late = False, True
        try:
            return shape.write(value, self)
        finally:
            self.tags, self.late = outer

    def plain(self, value: Any) -> Any:
        """The JSON form of ``value`` by what it is."""
        try:
            return _to_jsonable(value)
        except _Refused:
            self.trail.extend(reversed(_refused_at(value)))
            raise

    def mute(self, obj: Any) -> dict[Any, Any]:
        """``fields``, for a listener who gets them as a plain dict."""
        outer, self.muted = self.muted, True
        try:
            return self.fields(obj)
        finally:
            self.muted = outer

    def doubt(self, shape: _Shape) -> None:
        """Have the event read back: a value under ``shape`` may arrive as something else.

        Not once a WARNING named one: that is said once, and the event is delivered.
        """
        if not self.muted and (self.event_type, shape.serial) not in _warned:
            self.unsure = True

    def suspect(self, value: Any, wire: Any, shape: _Shape) -> None:
        """Have the event read back when a reader may refuse ``value`` or change it."""
        if self.muted:
            return
        if not self.tags:  # it can make another member of a union around it take the value
            self.doubt(shape)
        if shape.kind in ("scalar", "choice"):
            try:
                arrived = shape.read(json.loads(_dumps(wire)), _Reader())
            except RecursionError:
                raise
            except Exception:
                self.unreadable(value, shape)
            else:
                if type(wire) is list or type(wire) is dict:
                    self.unreadable(value, shape)  # by a set or a dict that holds it
                elif type(arrived) is not type(value):
                    self.doubt(shape)
        elif shape.kind in ("dataclass", "dict") and type(wire) is dict:
            self.unreadable(value, shape)  # the class or the items must take its fields
        elif shape.kind == "namedtuple" or not _is_json(value):
            self.doubt(shape)

    def unreadable(self, value: Any, shape: _Shape) -> None:
        """Have the event read back: a reader raises on ``value``, or gives up on what holds it."""
        if not self.muted:
            self.unsure = True
            self.held.setdefault(shape.serial, value)


# Each walk of a container's items by _Shape.fits, by the ids of the container and the
# shape, with the container, so that no id is reused: each union around a nest of unions
# checks its value, and without these each level walked every level below it again.
_Fitted = dict[tuple[int, int], tuple[bool, Any]]

# One member's reading of a list or dict by a union: whether it took it, the value or
# the error, and where that error was.
_Try = tuple[bool, Any, list[Any], Any]


class _Reader:
    """One event being read.

    ``trail`` is as a writer's, each step with the shape there, and ``culprit`` the
    shape and the JSON value an error comes from. ``kept`` holds, by ``id``, the JSON
    that does not fit its annotation and is delivered as it is.

    To tell which member of a union took a value that has no tag, a reader is
    ``strict``, when a string is no number or ``bool``, and ``dry``, when it builds
    no class: a class's code then gets no object that another attempt built.
    """

    def __init__(self) -> None:
        self.trail: list[Any] = []
        self.culprit: tuple[_Shape, Any] | None = None
        self.stored_as: str | None = None
        self.kept: dict[int, tuple[Any, _Shape, str]] = {}
        # Only on a writer's read-back, by the identity of the decoded mapping.
        self.keys: dict[int, dict[str, Any]] | None = None
        self.strict = False
        self.dry = False
        # Each member's dry reading of a list or dict, by the ids of both and ``strict``,
        # and each Enum call of one: every union around a value reads it again.
        self.tried: dict[tuple[int, ...], _Try] = {}
        self.fitted: _Fitted = {}
        self.schemas: dict[int, _Schema] = {}
        self._subclasses: dict[tuple[int, str], type | None] = {}
        self._subclass_tags: dict[int, frozenset[str]] = {}

    def event(self, cls: type, raw: Any, *, stored_as: str | None = None) -> Any:
        """Rebuild an event of class ``cls`` from its parsed JSON.

        ``stored_as`` is its event type when the bytes come from storage or a
        broker. Another version of the class may have written those, so fields
        this one does not declare are left out. Only the event's own fields: in
        a nested value an unknown field can mean that it is of another class.
        """
        if type(raw) is not dict:
            raise ValueError("the payload is not a JSON object")
        self.stored_as = stored_as
        if stored_as is not None:
            takes = _schema(cls, self.schemas).takes
            if takes is not None and not takes.issuperset(raw):
                unknown = sorted(raw.keys() - takes)
                named = ", ".join(map(_quoted, unknown[:_MAX_NAMES]))
                if len(unknown) > _MAX_NAMES:
                    named += f" and {len(unknown) - _MAX_NAMES} more"
                _warn_once(
                    (stored_as, named),
                    f"{stored_as}: ignored stored field(s) this version of the class does not "
                    f"declare: {named}. A newer version of the "
                    "application wrote them, or they were removed from the class.",
                )
                raw = {name: wire for name, wire in raw.items() if name in takes}
        return self.build(cls, raw)

    def build(self, cls: Any, raw: dict[str, Any]) -> Any:
        """Construct ``cls``, assigning ``init=False`` fields afterwards.

        Those are not ``__init__`` parameters; ``object.__setattr__`` sets them
        on a frozen dataclass too. A dry run builds nothing: the result is a
        ``_Shadow``, or the ``TypeError`` the call raises binding its keywords,
        when it raises that before any code of ``cls`` runs.
        """
        schema: _Schema | None = _class_dict(cls).get(_SCHEMA)
        if schema is None or not schema.resolved:
            schema = _schema(cls, self.schemas)
        if schema.class_vars:
            # Older writers stored class constants on dataclasses with no fields.
            raw = {name: wire for name, wire in raw.items() if name not in schema.class_vars}
        reads = schema.reads
        values = {}
        name, shape, wire = "", _PLAIN, None
        try:
            for name, wire in raw.items():
                kept, parse, shape = reads.get(name) or _UNREAD
                if id(type(wire)) in kept:
                    values[name] = wire
                elif parse is not None and type(wire) is str:
                    values[name] = parse(wire)
                else:
                    values[name] = shape.read(wire, self)
        except Exception:
            self.at(name, shape, wire)
            raise
        deferred = {n: values.pop(n) for n in schema.deferred if n in values}
        if self.dry:
            if _refuses_keywords(cls, values):
                cls(**dict.fromkeys(values))  # raises binding them, running no code of cls
            return _Shadow(cls)
        obj = cls(**values)
        for name, value in deferred.items():
            object.__setattr__(obj, name, value)
        return obj

    def at(self, step: Any, shape: _Shape, wire: Any) -> None:
        """Note, while an error passes, that it comes from ``wire`` at ``step``."""
        if self.culprit is None:
            self.culprit = shape, wire
        self.trail.append((step, shape))

    def where(self, inner: int = 0) -> str:
        """The path to the error, without its ``inner`` last steps."""
        return _path([step for step, _ in reversed(self.trail[inner:])])

    def forget(self) -> tuple[list[Any], Any]:
        """Take where a caught error comes from, for the next one."""
        where = self.trail, self.culprit
        self.trail, self.culprit = [], None
        return where

    def keep(self, wire: Any, shape: _Shape, exc: Exception) -> Any:
        if not self.dry:
            if self.keys is not None and isinstance(exc, _MergedKeys):
                # Stored rows can fall back to JSON, but do not publish a new one.
                raise exc
            self.kept[id(wire)] = wire, shape, self.reason(exc)
        self.forget()
        return wire

    def subclass(self, base: type, tag: str) -> type | None:
        """``_subclass_for_tag``, indexed once per ``base`` for this decode."""
        key = id(base), tag
        if key not in self._subclasses:
            base_id = id(base)
            tags = self._subclass_tags.get(base_id)
            if tags is None:
                tags = self._subclass_tags[base_id] = _subclass_tags(base)
            self._subclasses[key] = _subclass_for_tag(base, tag) if tag in tags else None
        return self._subclasses[key]

    def reason(self, exc: Exception) -> str:
        """What to say of an error: the value it comes from, when that is one value."""
        text = error_text(exc)
        shape, wire = self.culprit or (None, None)
        if type(wire) is str:  # as Python's own errors quote it, whole
            text = text.replace(repr(wire), _quoted(wire))
        text = _cut(text, _MAX_REASON_CHARS)
        if shape is not None and (
            shape.kind in ("scalar", "choice")
            or (shape.kind == "union" and type(wire) is not dict and type(wire) is not list)
        ):
            return f"a stored {type(wire).__name__} is not a valid {shape} ({text})"
        if isinstance(exc, (TypeError, ValueError)):
            return text.removeprefix(f"{type(exc).__name__}: ")
        return text  # its text alone can say little


class _Shadow:
    """What a dry run reads a dataclass value as: its class, and no instance."""

    __slots__ = ("cls",)

    def __init__(self, cls: type) -> None:
        self.cls = cls

    def __hash__(self) -> int:
        # as an instance would, so a set of a class with no hash fails in a dry run too
        for klass in _class_mro(self.cls):
            if "__hash__" in _class_dict(klass):
                if _class_dict(klass)["__hash__"] is None:
                    raise TypeError(f"unhashable type: {_class_qualname(self.cls)!r}")
                break
        return id(self)


def _refuses_keywords(cls: type, names: Iterable[str]) -> bool:
    """Whether ``cls(**dict.fromkeys(names))`` fails binding the keywords to its
    ``__init__`` before any code of ``cls`` runs: under type's own ``__call__`` and
    object's ``__new__``, a Python ``__init__`` with no ``**kwargs`` that takes no
    keyword of one of ``names``, or requires one they lack. Read through type's
    descriptors and the function's code, so no class code runs here either."""
    init = None
    for klass in _class_mro(cls):
        attrs = _class_dict(klass)
        if "__new__" in attrs and klass is not object:
            return False
        if init is None and "__init__" in attrs:
            init = attrs["__init__"]
    for meta in _class_mro(type(cls)):
        if meta is type:
            break
        if "__call__" in _class_dict(meta):
            return False
    if type(init) is not types.FunctionType:
        return False
    code = init.__code__
    if code.co_flags & inspect.CO_VARKEYWORDS or not code.co_argcount:
        return False
    params = code.co_varnames[: code.co_argcount + code.co_kwonlyargcount]
    keywords = params[max(code.co_posonlyargcount, 1) :]  # the first takes the instance
    given = set(names)
    if not given.issubset(keywords):
        return True
    required = params[1 : code.co_argcount - len(init.__defaults__ or ())]
    kwdefaults = init.__kwdefaults__ or {}
    required += tuple(name for name in params[code.co_argcount :] if name not in kwdefaults)
    return not given.issuperset(required)


def _short(value: Any) -> str:
    try:
        return reprlib.repr(value)
    except Exception:
        return "..."


# Input that an error or a warning quotes can be as long as the largest payload.
_MAX_QUOTED_CHARS = 200
_MAX_REASON_CHARS = 1000
_MAX_NAMES = 10


def _cut(text: str, length: int) -> str:
    return text if len(text) <= length else f"{text[:length]}..."


def _quoted(value: Any) -> str:
    """The start of ``repr(value)``, for a name or a value from the input."""
    if type(value) is str:  # no repr of megabytes
        value = value[: _MAX_QUOTED_CHARS + 1]
    text = repr(value)
    # The quotes around a str do not count.
    return text if len(text) <= _MAX_QUOTED_CHARS + 2 else f"{text[: _MAX_QUOTED_CHARS + 1]}..."


def _path(steps: Iterable[Any], *, exact: bool = True) -> str:
    """Steps from the event inwards as ``.lines[0].price``, or as ``.lines[...].price``.

    A step is a field name, or an index or dict key in a one-tuple.
    """
    shown = []
    for step in itertools.islice(steps, 21):
        if isinstance(step, str):
            shown.append(f".{step}")
        elif not exact:
            shown.append("[...]")
        elif type(step[0]) is int:
            shown.append(f"[{step[0]}]")
        else:
            shown.append(f"[{_quoted(step[0])}]")
    return "".join(shown[:20]) + ("..." if len(shown) > 20 else "")


# ---------------------------------------------------------------------------
# Annotations
# ---------------------------------------------------------------------------

# The class each container annotation is read back as.
_CONTAINERS: dict[int, type] = {
    **{id(cls): cls for cls in (list, tuple, set, frozenset, dict, collections.OrderedDict)},
    **{id(cls): list for cls in (abc.Iterable, abc.Collection, abc.Sequence, abc.MutableSequence)},
    id(abc.Set): frozenset,
    id(abc.MutableSet): set,
    # A defaultdict's factory is code, so it cannot travel.
    **{id(cls): dict for cls in (abc.Mapping, abc.MutableMapping, collections.defaultdict)},
}

_LISTED = (list, tuple, set, frozenset)

# isinstance's answer for a parsed JSON value, or a collection a reader builds, under a
# container class, without ABCMeta.__instancecheck__'s frames at the deepest point of a
# read: more of them while a process has not yet checked that pair.
_KNOWN_KINDS = {
    (id(kind), id(cls)): issubclass(kind, cls)
    for kind in (list, dict, str, int, float, bool, type(None), tuple, set, frozenset)
    for cls in (
        *_LISTED,
        dict,
        collections.OrderedDict,
        collections.defaultdict,
        abc.Iterable,
        abc.Collection,
        abc.Sequence,
        abc.MutableSequence,
        abc.Set,
        abc.MutableSet,
        abc.Mapping,
        abc.MutableMapping,
    )
}


def _is_a(obj: Any, cls: Any) -> bool:
    """``isinstance``, false where ``cls`` refuses the check (a Protocol, a TypedDict)."""
    known = _KNOWN_KINDS.get((id(type(obj)), id(cls)))
    if known is not None:
        return known
    if type(obj) is _Shadow:
        # a tag names a class of a base's subclass tree, so its bases say what its
        # instance is one of, with no code of a metaclass run
        return cls in _class_mro(obj.cls)
    try:
        return isinstance(obj, cls)
    except TypeError:
        return False


_serials = itertools.count()


class _Shape:
    """One annotation, interpreted: how the values it describes travel.

    ``cls`` is the class the annotation names, ``hints`` its type arguments and
    ``build`` the class its values are read back as. Each kind of annotation has
    its own class below, with the three things done with one:

    * ``write`` gives the JSON form of a value;
    * ``read`` rebuilds a value from its JSON form, or raises;
    * ``fits`` says whether a value is one the annotation describes.

    A *late* shape is one that 0.13.2 delivered as plain JSON. Its contents may
    not fit the annotation, which nothing checked, so a reader then still
    delivers them as plain JSON; and what fits already stays as it is. Union
    values below it were written without a tag and most still are, for an older
    reader. (A ``TypedDict`` is late too, but did have its tags written.)

    The sets of class ``id``\\ s say what happens to the usual values, so that the
    containers holding them need no call for each one.
    """

    kind = "plain"
    cls: Any = None
    build: Any = None
    late = False

    as_is = _AS_IS  # classes whose instances ``write`` gives as they are
    bare = _AS_IS  # the same, where a union carries no tag
    exact = 0  # the class whose instances ``encode`` alone writes
    encode: Callable[[Any], Any] = staticmethod(_same)
    kept = _JSON  # JSON values that ``read`` gives as they are
    parse: Callable[[str], Any] | None = None  # reads a string alone
    fitting = _JSON  # JSON values that fit
    maybe: frozenset[int] = frozenset()  # JSON values that may read as one that fits
    forms = _JSON  # what the values of ``cls`` are written as

    hint: Any
    shown: Any  # the annotation that a message gives: for ``X | None``, all of it
    named: Any
    hints: tuple[Any, ...]
    serial: int

    nullable = False

    def __new__(cls, hint: Any, aliases: dict[int, _Shape] | None = None) -> _Shape:
        """The shape of ``hint``.

        ``aliases`` are the ones around it, by ``id``: one that recurs is the same
        shape again, however deep the value under it goes.
        """
        aliases = {} if aliases is None else aliases
        if id(hint) in aliases:
            return aliases[id(hint)]
        hint, named = _unfrozen(hint), _unfrozen(_unwrap_alias(hint))
        kind, named_cls = _kind_of(named)
        shape = object.__new__(kind)
        shape.hint = shape.shown = hint
        shape.named, shape.hints = named, typing.get_args(named)
        shape.serial = next(_serials)
        if named_cls is not None:
            shape.cls = named_cls
        if _is_alias(hint):
            aliases[id(hint)] = shape
        shape._aliases = aliases
        shape._set_up()
        return shape

    _aliases: dict[int, _Shape]

    def _set_up(self) -> None:
        pass

    @cached_property
    def args(self) -> tuple[_Shape, ...]:
        """The shapes of the type arguments; not worked out before use, as an alias can recur."""
        return tuple(_Shape(arg, self._aliases) for arg in self.hints)

    @property
    def target(self) -> _Shape:
        """This shape; for ``X | None``, that of ``X``."""
        return self

    @property
    def real(self) -> _Shape:
        """The shape that does the work, ready to."""
        return self

    @cached_property
    def names(self) -> type | None:
        """The class that a value of this member of a union has."""
        cls = typing.get_origin(self.named) or self.named
        return cls if isinstance(cls, type) and self.kind not in ("union", "typeddict") else None

    def holds(self, value: Any, fitted: _Fitted) -> bool:
        """Whether ``value`` is of this member of a union, when no class says so."""
        return False

    def takes(self, value: Any, fitted: _Fitted) -> bool:
        return (self.names is not None and _is_a(value, self.names)) or self.holds(value, fitted)

    @cached_property
    def tag(self) -> str:
        return _hint_tag(self.hint)

    @cached_property
    def base(self) -> type | None:
        """The class whose subclasses a tag may name."""
        return self.named if isinstance(self.named, type) and not self.says_any else None

    @property
    def says_any(self) -> bool:
        return self.named is Any or self.named is object

    def write(self, value: Any, w: _Writer) -> Any:
        raise NotImplementedError

    def read(self, wire: Any, r: _Reader) -> Any:
        raise NotImplementedError

    def fits(self, obj: Any, fitted: _Fitted) -> bool:
        return self.cls is None or _is_a(obj, self.cls)

    def read_key(self, text: str, r: _Reader) -> Any:
        """Read a dict key, which JSON turned into text."""
        return self.read(text, r)

    def at(self, step: Any) -> _Shape:
        """The shape of an item, or of the field or value of a dict."""
        return _PLAIN

    def _untagged(self, wire: Any, r: _Reader) -> Any:
        """Read a tagged JSON value under an annotation that is no union.

        The tag names a dataclass that inherits from the annotated class, or the
        annotation itself where that was a union when the event was stored.
        """
        tag, value = wire[_UNION_TAG], wire["value"]
        if tag == self.tag:
            return None if value is None else self.read(value, r)
        subclass = None if self.base is None else r.subclass(self.base, tag)
        if subclass is None or not dataclasses.is_dataclass(subclass):
            raise ValueError(
                f"nested type tag {_quoted(tag)} names no imported dataclass subclass of "
                f"{self.tag}; "
                "import the module defining it in this process"
            )
        return r.build(subclass, value) if type(value) is dict else value

    def _write_other(self, value: Any, w: _Writer) -> Any:
        """The JSON form of a value of another type than the annotation names."""
        wire = self._write_loose(value, w)
        w.suspect(value, wire, self)
        return wire

    def _write_loose(self, value: Any, w: _Writer) -> Any:
        """The JSON form of a value by what it is.

        A dataclass still is written by its own annotations, and by name when it
        inherits from the annotated class, which cannot be built itself.
        """
        cls = type(value)
        if hasattr(cls, "__dataclass_fields__"):
            base = self.base
            if base is not None and base in cls.__mro__ and _builds_as_event(cls):
                return {_UNION_TAG: _hint_tag(cls), "value": w.fields(value)}
            return w.mute(value)
        if isinstance(value, dict) and (self.base is not None or self.says_any):
            wire = {}
            for key, item in value.items():
                try:
                    wire[key if type(key) is str else _json_key(key)] = (
                        w.mute(item)
                        if hasattr(type(item), "__dataclass_fields__")
                        else w.plain(item)
                    )
                except Exception:
                    w.trail.append((key,))
                    raise
            return _json_keys(wire, value)
        return w.plain(value)

    def __str__(self) -> str:
        """The annotation as its author wrote it, near enough for a message."""
        hint = self.shown
        if isinstance(hint, typing.ForwardRef):
            return hint.__forward_arg__
        if isinstance(hint, str):
            return hint
        if isinstance(hint, type) and typing.get_origin(hint) is None:
            return hint.__qualname__
        return repr(hint).replace("typing.", "")


def _kind_of(named: Any) -> tuple[type[_Shape], Any]:
    """The shape class for an annotation without its aliases, and the class it names."""
    origin = typing.get_origin(named)
    cls = origin or named
    if origin is Union or origin is types.UnionType:
        members = [arg for arg in typing.get_args(named) if arg is not type(None)]
        return (_UnionShape if len(members) > 1 else _OptionalShape), None
    if origin is typing.Literal:
        return _LiteralShape, named
    if not isinstance(cls, type):
        return (_OpaqueShape if _is_alias(named) else _PlainShape), None
    if id(cls) in _SCALARS:
        return _ScalarShape, cls
    if id(cls) in _CONTAINERS:
        return (_DictShape if issubclass(cls, abc.Mapping) else _ListShape), cls
    if origin is not None:
        return _PlainShape, None  # a generic class, whose arguments are not applied to its fields
    if issubclass(cls, Enum):
        return _EnumShape, cls
    if dataclasses.is_dataclass(cls):
        return _DataclassShape, cls
    if issubclass(cls, dict) and hasattr(cls, "__total__"):
        return _TypedDictShape, cls
    if issubclass(cls, tuple) and hasattr(cls, "_fields"):
        return _NamedTupleShape, cls
    return _PlainShape, None


class _PlainShape(_Shape):
    """An annotation that says nothing of its values, which travel as plain JSON.

    ``Any``, ``object``, a name that does not resolve, a type variable, a generic
    dataclass, or a class nothing here rebuilds.
    """

    def _set_up(self) -> None:
        if self.base is not None:
            self.cls = self.base
            self.fitting = _fitting(self.base)
        self.fitting -= _ids(dict)  # a tagged one is of another annotation
        self.maybe = _ids(dict)
        if not self.says_any:
            self.kept = _JSON - _ids(dict)  # one may name a class in a tag

    def write(self, value: Any, w: _Writer) -> Any:
        if _is_json(value):
            return value
        wire = self._write_loose(value, w)
        if not _is_tagged(wire):
            w.doubt(self)
        return wire

    def read(self, wire: Any, r: _Reader) -> Any:
        if not self.says_any and _is_tagged(wire):
            if self.base is not None:
                return self._untagged(wire, r)
            return wire["value"]  # by a Python version on which the annotation resolves
        return wire

    def fits(self, obj: Any, fitted: _Fitted) -> bool:
        return not _is_tagged(obj) and super().fits(obj, fitted)


class _OpaqueShape(_PlainShape):
    """A ``type X = ...`` alias whose value cannot be evaluated, which is tried again at each use."""

    as_is = bare = _NULL
    maybe = _JSON

    def _set_up(self) -> None:
        self.kept = _NULL
        self.fitting = _ids()

    def _now(self) -> _Shape | None:
        shape = _Shape(self.hint)
        return None if type(shape) is _OpaqueShape else shape.real

    def write(self, value: Any, w: _Writer) -> Any:
        shape = self._now()
        return super().write(value, w) if shape is None else shape.write(value, w)

    def read(self, wire: Any, r: _Reader) -> Any:
        shape = self._now()
        return super().read(wire, r) if shape is None else shape.read(wire, r)

    def fits(self, obj: Any, fitted: _Fitted) -> bool:
        shape = self._now()
        return True if shape is None else shape.fits(obj, fitted)


_PLAIN = _Shape(None)
# What a field without an annotation has in a schema's tables.
_UNWRITTEN = _PLAIN.as_is, 0, _same, _PLAIN
_UNREAD = _PLAIN.kept, None, _PLAIN


def _fitting(cls: type) -> frozenset[int]:
    """The JSON values that are instances of ``cls`` as they are."""
    found = []
    for kind in (str, int, float, bool, list, dict):
        try:
            if issubclass(kind, cls):
                found.append(kind)
        except TypeError:  # a Protocol
            break
    return _ids(*found)


class _ScalarShape(_Shape):
    kind = "scalar"

    def _set_up(self) -> None:
        scalar = _SCALARS[id(self.cls)]
        self.build = self.cls
        self.exact, self.encode = id(self.cls), scalar.encode
        self.as_is = self.bare = scalar.as_is
        self.kept, self.parse = scalar.kept, scalar.parse
        self.fitting, self.maybe = scalar.fitting, scalar.maybe
        self.forms = (scalar.fitting & scalar.as_is) or _STR
        self._read = scalar.read

    _read: Callable[[Any, bool], Any]
    lenient = False  # a value that is no number is delivered as it is

    def write(self, value: Any, w: _Writer) -> Any:
        if not hasattr(type(value), "__dataclass_fields__"):
            if isinstance(value, self.cls):  # written as the plain value it is read back as
                if id(self.cls) in _AS_IS:
                    return value
                if isinstance(value, datetime):  # in a date field too
                    return datetime.isoformat(value)
                return self.encode(value)
            if self.cls is float and isinstance(value, int) and -_FLOAT_INT <= value <= _FLOAT_INT:
                return value
        return self._write_other(value, w)

    def read(self, wire: Any, r: _Reader) -> Any:
        try:
            if type(wire) is dict and _is_tagged(wire):
                return self._untagged(wire, r)
            return self._read(wire, r.strict)
        except (TypeError, ValueError):
            if self.lenient:
                return wire
            raise

    def holds(self, value: Any, fitted: _Fitted) -> bool:
        return self.cls is float and isinstance(value, int)

    def read_key(self, text: str, r: _Reader) -> Any:
        return int(text) if self.cls is int else self._read(text, False)

    def fits(self, obj: Any, fitted: _Fitted) -> bool:
        return _is_a(obj, self.cls) or (self.cls is float and isinstance(obj, int))


class _ChoiceShape(_Shape):
    """A value that is one of a few, each found by its JSON form."""

    kind = "choice"
    as_is = bare = kept = _NULL
    fitting = _ids()
    maybe = _JSON
    choices: tuple[Any, ...]

    @cached_property
    def sent(self) -> list[tuple[Any, Any]]:
        """Each choice that has a JSON form, after that form."""
        found = []
        for choice in self.choices:
            try:
                wire = _to_jsonable(getattr(choice, "value", choice))
                if type(wire) is dict or type(wire) is list:
                    # JSON also turns numeric keys into text in nested dictionaries.
                    wire = json.loads(_dumps(wire))
                found.append((wire, choice))
            except _Refused:
                continue
        return found

    @cached_property
    def values(self) -> dict[str, Any]:
        """The choices by their JSON, independent of dictionary insertion order."""
        return {_dumps(wire): choice for wire, choice in reversed(self.sent)}

    @cached_property
    def keys(self) -> dict[str, Any]:
        """The choices by the text each travels as when it is a dict key."""
        return {
            _key_text(wire): choice
            for wire, choice in reversed(self.sent)
            if id(type(wire)) in _AS_IS
        }


class _LiteralShape(_ChoiceShape):
    def _set_up(self) -> None:
        self.choices = self.hints
        self.maybe = self.forms = _ids(*(type(wire) for wire, _ in self.sent))
        # What is none of these arrives as it is, and so do these, but for an enum's.
        if all(id(type(choice)) in _AS_IS for choice in self.hints):
            self.as_is = self.bare = _AS_IS

    def write(self, value: Any, w: _Writer) -> Any:
        return self._write_other(value, w)

    def read(self, wire: Any, r: _Reader) -> Any:
        if _is_tagged(wire):
            return self._untagged(wire, r)
        if id(type(wire)) not in self.forms:
            return wire
        return self.values.get(_dumps(wire), wire)

    def read_key(self, text: str, r: _Reader) -> Any:
        return self.keys.get(text, text)

    def fits(self, obj: Any, fitted: _Fitted) -> bool:
        return any(type(obj) is type(choice) and obj == choice for choice in self.choices)

    def holds(self, value: Any, fitted: _Fitted) -> bool:
        return self.fits(value, fitted)


class _EnumShape(_ChoiceShape):
    def _set_up(self) -> None:
        self.build = self.cls
        self.choices = tuple(self.cls.__members__.values())
        self.forms = _ids(*(type(wire) for wire, _ in self.sent))
        self.exact = id(self.cls)
        self._custom_lookup = type(self.cls) is not EnumType or getattr(
            getattr(self.cls, "_missing_", None), "__func__", None
        ) is not getattr(getattr(Enum, "_missing_", None), "__func__", None)
        self._numeric_forms = bool(self.forms & _ids(int, float, bool))
        if not self._custom_lookup:
            maybe = self.forms
            if self._numbered:
                maybe |= _STR
            if self._numeric_forms:
                maybe |= _ids(int, float, bool)
            self.maybe = maybe
        if issubclass(self.cls, (str, int, float)) and all(m == m.value for m in self.choices):
            self.as_is = self.bare = _NULL | _ids(self.cls)  # each is its own value
        elif all(id(type(m._value_)) in _AS_IS and m._value_ is m.value for m in self.choices):
            self.encode = operator.attrgetter("_value_")
        else:
            self.encode = lambda member: _to_jsonable(member.value)

    def write(self, value: Any, w: _Writer) -> Any:
        return self.encode(value) if type(value) is self.cls else self._write_other(value, w)

    def read(self, wire: Any, r: _Reader) -> Any:
        if type(self.cls) is EnumType and not (type(wire) is list or type(wire) is dict):
            try:
                return self.cls._value2member_map_[wire]
            except (KeyError, TypeError):  # not a member's value, or unhashable
                pass
        if _is_tagged(wire):
            return self._untagged(wire, r)
        if not self._custom_lookup and id(type(wire)) not in self.forms:
            if isinstance(wire, str) and self._numbered and not r.strict:
                return self._call(wire, int(wire), r)
            if not (isinstance(wire, (int, float)) and self._numeric_forms):
                raise ValueError(
                    f"expected {self.cls.__qualname__} value, got {type(wire).__name__}"
                )
        try:
            return self._call(wire, wire, r)
        except ValueError:
            if isinstance(wire, str) and self._numbered and not r.strict:
                # 0.13.2 parsed an int-valued Enum's member value from a string
                try:
                    return self._call(wire, int(wire), r)
                except ValueError:
                    pass
            # A member value JSON lacks (a tuple, a Decimal) is stored in its JSON form.
            if id(type(wire)) in self.forms:
                key = _dumps(wire)
                if key in self.values:
                    return self.values[key]
            raise

    @cached_property
    def ambiguous_keys(self) -> abc.Mapping[str, Enum]:
        """The legacy reading of each JSON key shared by distinct members."""
        preferred = int if self._numbered else str
        chosen: dict[str, Enum] = {}
        for wire, member in self.sent:
            if id(type(wire)) not in _AS_IS:
                continue
            text = _key_text(wire)
            first = self.keys[text]
            if member is not first:  # aliases of one member are unambiguous
                chosen.setdefault(text, first)
                if type(member.value) is preferred:
                    chosen[text] = member
        return types.MappingProxyType(chosen)

    def read_key(self, text: str, r: _Reader) -> Any:
        if text in self.keys:
            chosen = self.ambiguous_keys.get(text)
            if chosen is None:
                return self.keys[text]
            # Old writers could store either member under this spelling. Only
            # warn on a stored row, never on a trial read or a writer's check.
            if r.stored_as is not None and not r.dry:
                _warn_once(
                    (r.stored_as, self.tag, text),
                    f"{r.stored_as} has an ambiguous stored key {_quoted(text)}. "
                    f"Reading it as {self.cls.__qualname__}.{chosen.name} following 0.13.2 "
                    "precedence. The JSON cannot identify the original enum member. "
                    "Check the producer before replaying older rows.",
                )
            return chosen
        if self._numbered:
            return self._call(text, int(text), r)
        return self.read(text, r)

    @cached_property
    def _numbered(self) -> bool:
        return bool(self.choices) and type(self.choices[0].value) is int

    def _call(self, wire: Any, arg: Any, r: _Reader) -> Any:
        """``cls(arg)``, ``arg`` read from ``wire``. Code of the class (its ``_missing_``)
        may run in it, so what a dry run's call gave is kept for the reading after it."""
        key = id(wire), id(self), id(type(arg))  # a string's cls(s) and cls(int(s)) apart
        known = r.tried.get(key)
        if known is None:
            try:
                known = True, self.cls(arg), [wire], None
            except (ValueError, TypeError, ArithmeticError) as exc:
                known = False, exc, [wire], None
            if r.dry:
                r.tried[key] = known
        if not known[0]:
            raise known[1].with_traceback(None)
        return known[1]


def _at_once(
    values: abc.Collection[Any],
    as_is: frozenset[int],
    exact: int,
    convert: Callable[[Any], Any] | None,
) -> list[Any] | None:
    """``values`` converted with no Python step for each, if all are of the usual classes."""
    kinds = set(map(id, map(type, values)))
    if kinds <= as_is:
        return list(values)
    if convert is not None and kinds == {exact}:
        try:
            return list(map(convert, values))
        except Exception:
            return None  # the caller's loop finds which one raises
    return None


class _ContainerShape(_Shape):
    """A list-like or a dict annotation, whose items have shapes of their own."""

    as_is = bare = _NULL

    def _set_up(self) -> None:
        own = list if self.kind == "list" else dict
        self.build = _CONTAINERS[id(self.cls)]
        self.late = self.cls not in (*_LISTED, dict)
        self.kept = _JSON - _ids(own, dict)
        self.maybe = self.forms = _ids(own)
        fitting = _fitting(self.cls) if self.late else _ids()
        self.fitting = fitting - _ids(own, dict)
        self.maybe |= fitting & _ids(dict)
        self.raw = id(own) in fitting
        self.usual = _ids(*(cls for cls in (*_LISTED, dict) if issubclass(cls, self.cls)))

    raw: bool  # a parsed list or dict can be a value as it is
    usual: frozenset[int]  # the plain containers a value can be

    def _refit(self, wire: Any, r: _Reader, exc: Exception) -> Any:
        """Deliver ``wire``, which does not read as the annotation, as 0.13.2 did, or raise.

        It did for every late shape. One of plain types and enums alone can hold no
        row that was ever right, unless two of its keys read as one.
        """
        if self.late and isinstance(exc, (TypeError, ValueError, ArithmeticError)):
            if isinstance(exc, _MergedKeys) or _may_hold_dataclass(self.named):
                return r.keep(wire, self, exc)
        raise exc


class _ListShape(_ContainerShape):
    kind = "list"

    @cached_property
    def item(self) -> _Shape | None:
        """The shape of every item; None for a tuple that gives each its own."""
        if self.cls is tuple and self.hints and self.hints[1:] != (Ellipsis,):
            return None
        return self.args[0].real if self.hints else _Shape(None)

    @cached_property
    def fixed(self) -> tuple[_Shape, ...]:
        return tuple(arg.real for arg in self.args)

    def at(self, step: Any) -> _Shape:
        if self.item is not None:
            return self.item
        return self.fixed[step] if step < len(self.fixed) else _PLAIN

    def write(self, value: Any, w: _Writer) -> Any:
        if not isinstance(value, _LISTED):
            return self._write_other(value, w)
        if self.late and w.tags:
            return w.untagged(self, value)
        if id(type(value)) not in self.usual and not _is_a(value, self.cls):
            w.doubt(self)
        item = self.item
        wire: list[Any] = []
        try:
            if item is None:
                for each in value:
                    shape = self.fixed[len(wire)] if len(wire) < len(self.fixed) else _PLAIN
                    as_is = shape.as_is if w.tags else shape.bare
                    wire.append(each if id(type(each)) in as_is else shape.write(each, w))
                return wire
            as_is = item.as_is if w.tags else item.bare
            done = _at_once(value, as_is, item.exact, item.encode)
            if done is not None:
                return done
            for each in value:  # a loop: no frame more per nesting level
                wire.append(each if id(type(each)) in as_is else item.write(each, w))
        except Exception:
            w.trail.append((len(wire),))
            raise
        return wire

    def read(self, wire: Any, r: _Reader) -> Any:
        if type(wire) is not list:
            if _is_tagged(wire) and (wire[_UNION_TAG] == self.tag or not self.hints):
                return self._untagged(wire, r)
            return wire
        item = self.item
        if self.raw and item is not None:
            for each in wire:
                if id(type(each)) not in item.fitting and not item.fits(each, r.fitted):
                    break
            else:
                return wire
        items: list[Any] = []
        try:
            if item is None:
                for each in wire:
                    items.append(None if each is None else self.at(len(items)).read(each, r))
            elif not self.hints:
                # A set's items are hashable: a list in there was a tuple.
                hashed = self.build in (set, frozenset)
                items = [tuple(v) if hashed and type(v) is list else v for v in wire]
            else:
                kept = item.kept
                done = _at_once(wire, kept, id(str), item.parse)
                if done is not None:
                    items = done
                else:
                    for each in wire:
                        items.append(each if id(type(each)) in kept else item.read(each, r))
            return items if self.build is list else self.build(items)
        except Exception as exc:
            if len(items) < len(wire):
                r.at((len(items),), self.at(len(items)), wire[len(items)])
            return self._refit(wire, r, exc)

    def fits(self, obj: Any, fitted: _Fitted) -> bool:
        if not _is_a(obj, self.cls):
            return False
        if not isinstance(obj, _LISTED):
            return not _is_tagged(obj)
        if not self.hints:
            return True
        known = fitted.get((id(obj), id(self)))
        if known is None:
            fit = self.item is not None or len(obj) == len(self.args)
            for index, each in enumerate(obj if fit else ()):
                item = self.at(index)
                if id(type(each)) not in item.fitting and not item.fits(each, fitted):
                    fit = False
                    break
            known = fitted[(id(obj), id(self))] = fit, obj
        return known[0]


class _DictShape(_ContainerShape):
    kind = "dict"

    @cached_property
    def key(self) -> _Shape:
        if len(self.hints) != 2:
            return _PLAIN
        # an Optional's own: it reads "null" as None
        return self.args[0] if isinstance(self.args[0], _OptionalShape) else self.args[0].real

    @cached_property
    def value(self) -> _Shape:
        return self.args[1].real if len(self.hints) == 2 else _Shape(None)

    @cached_property
    def texts(self) -> bool:
        """Whether a key is read as its text."""
        return self.key.exact == id(str) or self.key.kind == "plain"

    def at(self, step: Any) -> _Shape:
        return self.value

    def write(self, value: Any, w: _Writer) -> Any:
        if not isinstance(value, dict):
            return self._write_other(value, w)
        if self.late and w.tags:
            return w.untagged(self, value)
        if type(value) is not self.build and (
            self.cls is collections.defaultdict or not _is_a(value, self.cls)
        ):
            w.doubt(self)
        if len(self.hints) != 2:
            if _is_json(value):
                return value
            w.doubt(self)
            return self._write_loose(value, w)
        item = self.value
        as_is = item.as_is if w.tags else item.bare
        named = _STR.issuperset(map(id, map(type, value)))
        if not (named and self.texts):
            self._check_keys(value, w)
        if named:
            done = _at_once(value.values(), as_is, item.exact, item.encode)
            if done is not None:
                return self._protect(dict(zip(value, done, strict=True)), w)
        wire = {}
        key = None
        try:
            for key, each in value.items():
                wire[key if named else _json_key(key)] = (
                    each if id(type(each)) in as_is else item.write(each, w)
                )
        except Exception:
            w.trail.append((key,))
            raise
        return self._protect(wire if named else _json_keys(wire, value), w)

    def owns_tag(self, wire: Any) -> bool:
        """Only a parameterized dict recognizes its own union tag."""
        return len(self.hints) == 2 and _is_tagged(wire) and wire[_UNION_TAG] == self.tag

    def _protect(self, wire: dict[Any, Any], w: _Writer) -> dict[Any, Any]:
        # An audit copy of this member's tag looks exactly like a stored union.
        # Give it one envelope of its own, unless it travels as plain JSON.
        if not w.muted and self.owns_tag(wire):
            return {_UNION_TAG: self.tag, "value": wire}
        return wire

    def _check_keys(self, value: dict[Any, Any], w: _Writer) -> None:
        """Refuse keys that cannot be told apart once they are read as the key type."""
        shape = self.key
        # Even an exact enum member may share its JSON key with another member.
        exact = 0 if isinstance(shape.real, _EnumShape) else shape.exact
        if set(map(id, map(type, value))) == {exact}:
            return
        r = _Reader()
        arrived: dict[Any, Any] = {}
        for key in value:
            if (type(key) is str and self.texts) or id(type(key)) == exact:
                continue  # arrives as itself
            try:
                text = _key_text(key)
            except _Refused:
                w.trail.append("keys()")
                raise
            if w.muted:
                continue
            if w.alternatives:
                # Check all keys with the member the reader actually chooses.
                # Even one key read speculatively could suggest a false merge.
                w.check_keys = w.unsure = True
                continue
            try:
                decoded = shape.read_key(text, r)
            except RecursionError:
                raise
            except Exception:
                w.unreadable(key, shape)
                continue
            _check_enum_key(key, decoded)
            arrived[key] = decoded
            if type(decoded) is not type(key) or (
                w.late and type(key) is not str and shape.fits(text, w.fitted)
            ):  # a late dict whose keys fit as their text keeps it
                w.doubt(shape)
        merged = None
        if arrived and shape.kind != "plain":
            merged = _merged(value, lambda key: arrived.get(key, key))
        if merged is not None and len(set(map(_key_text, value))) == len(value):
            first, second, one = merged
            raise _Refused(
                f"two of its keys, {_quoted(first)} and {_quoted(second)}, are read as one: a "
                f"consumer would decode both as {_quoted(one)} "
                + (
                    "and so deliver it undecoded, as parsed JSON"
                    if w.late
                    else "and, unable to keep both entries, refuse the event"
                )
            )

    def read(self, wire: Any, r: _Reader) -> Any:
        if type(wire) is not dict:
            return wire
        if len(self.hints) != 2:
            return wire if self.build is dict else self.build(wire)
        if self.owns_tag(wire):
            # The field may have been narrowed from a union. Only the outer
            # tag belongs to the reader. A second one is part of the dict.
            wire = wire["value"]
            if type(wire) is not dict:
                return wire
        key, value, texts = self.key, self.value, self.texts
        if self.raw:
            for text, each in wire.items():
                if not (texts or key.fits(text, r.fitted)) or not (
                    id(type(each)) in value.fitting or value.fits(each, r.fitted)
                ):
                    break
            else:
                return wire
        kept = value.kept
        done = _at_once(wire.values(), kept, id(str), value.parse) if texts else None
        if done is not None:
            return self.build(zip(wire, done, strict=True))
        entries: dict[Any, Any] = {}
        text, each, reading = "", None, None
        try:
            for text, each in wire.items():
                reading = key
                entry = text if texts else key.read_key(text, r)
                reading = value
                entries[entry] = each if id(type(each)) in kept else value.read(each, r)
            reading = None
            if len(entries) < len(wire):
                merged = _merged(wire, lambda text: key.read_key(text, r))
                first, second, one = typing.cast(tuple[Any, Any, Any], merged)
                raise _MergedKeys(
                    f"dict keys {_quoted(first)} and {_quoted(second)} both decode as "
                    f"{_quoted(one)} under {key}; refusing to drop one entry"
                )
            result = entries if self.build is dict else self.build(entries)
            if r.keys is not None and not r.dry and not texts:
                r.keys[id(result)] = dict(zip(wire, entries, strict=True))
            return result
        except Exception as exc:
            if reading is key:
                r.at("keys()", key, text)
            elif reading is value:
                r.at((text,), value, each)
            return self._refit(wire, r, exc)

    def fits(self, obj: Any, fitted: _Fitted) -> bool:
        if not _is_a(obj, self.cls) or _is_tagged(obj):
            return False
        if len(self.hints) != 2:
            return True
        known = fitted.get((id(obj), id(self)))
        if known is None:
            fit = True
            for text, each in obj.items():
                if not self.key.fits(text, fitted) or not (
                    id(type(each)) in self.value.fitting or self.value.fits(each, fitted)
                ):
                    fit = False
                    break
            known = fitted[(id(obj), id(self))] = fit, obj
        return known[0]


class _RecordShape(_Shape):
    """A class with named fields: a dataclass, a ``TypedDict`` or a ``NamedTuple``."""

    as_is = bare = _NULL
    kept = _JSON - _ids(dict)
    fitting = _ids()
    maybe = forms = _ids(dict)

    def _set_up(self) -> None:
        self.build = dict if self.kind == "typeddict" else self.cls

    def at(self, step: Any) -> _Shape:
        return _schema(self.cls, {}).shapes.get(step, _PLAIN)


class _DataclassShape(_RecordShape):
    kind = "dataclass"

    def write(self, value: Any, w: _Writer) -> Any:
        cls = type(value)
        if cls is self.cls:
            return w.fields(value)
        if isinstance(value, dict):
            w.unreadable(value, self)  # the class must take its entries
            return w.named(value, _schema(self.cls, w.schemas))
        if not _is_a(value, self.cls):
            return self._write_other(value, w)
        if self.cls not in cls.__mro__:
            raise _Refused(
                f"it is annotated {self} and holds a {cls.__qualname__}, which is only a virtual "
                "subclass of it (an ABC registration or an __instancecheck__ override), so a "
                f"listener could never find its class. Make it inherit from {self}, or annotate "
                "a Union that names it"
            )
        if not _builds_as_event(cls):
            # in every container: one that delivers what it cannot read as plain JSON
            # would deliver the tag
            raise _Refused(
                f"it is annotated {self} and holds a {cls.__qualname__}, a subclass of it that is "
                "neither a dataclass nor marked @event, so no consumer builds it from a payload; "
                "decorate it @dataclass or mark it @event"
            )
        return {_UNION_TAG: _hint_tag(cls), "value": w.fields(value)}

    def read(self, wire: Any, r: _Reader) -> Any:
        if type(wire) is not dict:
            return wire
        if not _is_tagged(wire):
            return r.build(self.cls, wire)
        tag, value = wire[_UNION_TAG], wire["value"]
        if tag == self.tag:
            return self.read(value, r)
        subclass = r.subclass(self.cls, tag)
        obj = r.build(subclass or self.cls, value) if type(value) is dict else value
        if subclass is None and not r.dry:
            name = _hint_tag(self.cls)
            _warn_once(
                (_quoted(tag), name),
                f"nested type tag {_quoted(tag)} names no imported subclass of {name}; decoded as "
                f"{name}. Import the module defining the subclass in this process to keep its "
                "type.",
            )
        return obj


class _TypedDictShape(_RecordShape):
    kind = "typeddict"
    late = True

    def write(self, value: Any, w: _Writer) -> Any:
        if not isinstance(value, dict):
            return self._write_other(value, w)
        if type(value) is not dict:
            w.doubt(self)
        outer, w.late = w.late, True
        try:
            return w.named(value, _schema(self.cls, w.schemas))
        finally:
            w.late = outer

    def read(self, wire: Any, r: _Reader) -> Any:
        if type(wire) is not dict:
            return wire
        if _is_tagged(wire) and wire[_UNION_TAG] == self.tag:
            return self._untagged(wire, r)
        reads = _schema(self.cls, r.schemas).reads
        for name, each in wire.items():
            _, parse, shape = reads.get(name) or _UNREAD
            if id(type(each)) not in shape.fitting and (
                (parse is not None and type(each) is str) or not shape.fits(each, r.fitted)
            ):
                break
        else:
            return wire
        values = {}
        try:
            for name, each in wire.items():
                kept, parse, shape = reads.get(name) or _UNREAD
                if id(type(each)) in kept:
                    values[name] = each
                elif parse is not None and type(each) is str:
                    values[name] = parse(each)
                else:
                    values[name] = shape.read(each, r)
        except (TypeError, ValueError, ArithmeticError) as exc:
            return r.keep(wire, self, exc)
        return values

    def holds(self, value: Any, fitted: _Fitted) -> bool:
        return self.fits(value, fitted)

    def fits(self, obj: Any, fitted: _Fitted) -> bool:
        if not isinstance(obj, dict) or _is_tagged(obj):
            return False  # a tag names a union's member: it is no TypedDict's own value
        known = fitted.get((id(obj), id(self)))
        if known is None:
            shapes = _schema(self.cls, {}).shapes
            fit = True
            for name, each in obj.items():  # a loop: no frame more per nesting level
                shape = shapes.get(name, _PLAIN)
                if not isinstance(name, str) or not (
                    id(type(each)) in shape.fitting or shape.fits(each, fitted)
                ):
                    fit = False
                    break
            known = fitted[(id(obj), id(self))] = fit, obj
        return known[0]


class _NamedTupleShape(_RecordShape):
    kind = "namedtuple"
    late = True
    kept = _JSON - _ids(list, dict)
    maybe = forms = _ids(list)

    def at(self, step: Any) -> _Shape:
        fields = self._fields({})
        return fields[step] if step < len(fields) else _PLAIN

    def _fields(self, seen: dict[int, _Schema]) -> list[_Shape]:
        shapes = _schema(self.cls, seen).shapes
        return [shapes.get(name, _PLAIN) for name in self.cls._fields]

    def write(self, value: Any, w: _Writer) -> Any:
        if not isinstance(value, self.cls):
            return self._write_other(value, w)
        if w.tags:
            return w.untagged(self, value)
        wire = []
        try:
            for shape, each in zip(self._fields(w.schemas), value, strict=False):
                wire.append(each if id(type(each)) in shape.bare else shape.write(each, w))
        except Exception:
            w.trail.append((len(wire),))
            raise
        return wire

    def read(self, wire: Any, r: _Reader) -> Any:
        if type(wire) is not list:
            return self._untagged(wire, r) if _is_tagged(wire) else wire
        items = []
        try:
            for shape, each in zip(self._fields(r.schemas), wire, strict=False):
                items.append(each if id(type(each)) in shape.kept else shape.read(each, r))
            return self.cls(*items, *wire[len(items) :])
        except (TypeError, ValueError, ArithmeticError) as exc:
            return r.keep(wire, self, exc)


def _reaches_itself(alias: Any) -> RecursionError:
    """The error for a value read under ``alias`` again, with no container in between:
    reading it once more would only end when the stack runs out."""
    return RecursionError(
        f"type alias {alias!r} reaches itself with no container in between, and no "
        "member read before that takes this value"
    )


class _EndlessShape(_Shape):
    """An alias that names nothing but itself, or ``None``."""

    as_is = bare = kept = fitting = _NULL

    def fits(self, obj: Any, fitted: _Fitted) -> bool:
        raise _reaches_itself(self.hint)

    def write(self, value: Any, w: _Writer) -> Any:
        raise _reaches_itself(self.hint)

    def read(self, wire: Any, r: _Reader) -> Any:
        raise _reaches_itself(self.hint)


class _OptionalShape(_Shape):
    """``X | None``, whose values are written and read as ``X`` alone.

    One difference: a string that is no number is delivered as it is under
    ``int | None`` and ``float | None``, as 0.13.2 delivered it.
    """

    kind = "union"
    nullable = True

    def _set_up(self) -> None:
        self.hints = tuple(arg for arg in self.hints if arg is not type(None))

    @cached_property
    def target(self) -> _Shape:
        seen: list[_Shape] = []
        shape: _Shape = self
        while isinstance(shape, _OptionalShape):
            if shape in seen:
                break
            seen.append(shape)
            shape = shape.args[0]
        own = object.__new__(_EndlessShape if shape in seen else type(shape))
        vars(own).update({name: v for name, v in vars(shape).items() if name != "real"})
        own.nullable, own.shown = True, self.hint
        own.fitting |= _NULL
        if isinstance(own, _ScalarShape) and own.cls in (int, float):
            own.lenient, own.serial = True, next(_serials)
        return own

    @cached_property
    def real(self) -> _Shape:
        return self.target.real

    @cached_property
    def names(self) -> type | None:
        """An optional alias competes as its target class, keeping its own tag."""
        return self.target.names

    @cached_property
    def exact(self) -> int:  # type: ignore[override]
        return self.target.exact

    def fits(self, obj: Any, fitted: _Fitted) -> bool:
        return obj is None or self.real.fits(obj, fitted)

    def holds(self, value: Any, fitted: _Fitted) -> bool:
        return value is not None and self.real.takes(value, fitted)

    def read_key(self, text: str, r: _Reader) -> Any:
        return _first_key((self.real,), text, r, nullable=True)


def _first_key(members: Iterable[_Shape], text: str, r: _Reader, *, nullable: bool) -> Any:
    """Read a dict key, which carries no union tag, as the first member that reads it.

    ``json.dumps`` writes a ``None`` key as ``"null"``, which is ``None`` again when
    no member takes it. A key that none reads stays its text, as 0.13.2 delivered it.
    """
    for member in members:
        try:
            return member.read_key(text, r)
        except (ValueError, TypeError, ArithmeticError):
            r.forget()
    return None if text == "null" and nullable else text


class _UnionShape(_Shape):
    """A union of two members or more besides ``None``.

    A value is written with its member's tag. Read without one, as below an abstract
    collection or from a row stored before there were tags, it is the first member's
    that takes it with no string parsed into a number or ``bool``, so ``int | str``
    keeps "7" a string; else the first member's that reads it. An alias of a union
    among the members counts as its own members, in its place.

    What each member makes of a list or dict is tried first without building a class
    (see ``_Reader``); only the member that takes it is then read for good, and what
    that member's own code refuses is the value's error.
    """

    kind = "union"
    as_is = _ids()

    leaves: tuple[_Shape, ...]  # the members, those of an alias in its place
    ends: dict[int, list[tuple[_Shape, int]]]  # by a leaf's index: the aliases it ends, and
    # the index of each one's first leaf
    loop: _Shape | None  # an alias met again inside itself, where the leaves stop
    nullable: bool
    tags: dict[str, list[_Shape]]  # by its tag, a member and those of the same class
    exactly: dict[int, list[_Shape]]  # by the class they name, the members a value is picked from
    has_dataclass: bool

    def _set_up(self) -> None:
        self.nullable = type(None) in self.hints
        self.hints = tuple(arg for arg in self.hints if arg is not type(None))

    @cached_property
    def real(self) -> _Shape:
        """This shape with what is worked out from its members, which may name it.

        A copy: another thread may be using this one's own already.
        """
        args = self.args
        plan = object.__new__(_UnionShape)
        vars(plan).update(vars(self), args=args, real=plan)
        plan._work_out()
        return plan

    def _work_out(self) -> None:
        leaves: list[_Shape] = []
        members: list[_Shape] = []
        self.ends = {}
        self.loop = None
        self._flatten(self, [self.serial], members, leaves)
        self.leaves = tuple(leaves)
        self.tags = {}
        for group in (self.args, members):
            for member in group:
                alike = [
                    m
                    for m in group
                    if m is not member
                    and m.names is member.names
                    and (member.names is not None or m.kind == member.kind == "union")
                ]
                self.tags.setdefault(member.tag, [member, *alike])
        self.exactly = {}
        for member in self.args:
            if member.names is not None:
                self.exactly.setdefault(id(member.names), []).append(member)
        self.has_dataclass = any(member.target.kind == "dataclass" for member in self.args)
        direct = []
        for kind in (str, int, float, bool):
            for leaf in leaves:
                if id(kind) in leaf.fitting & leaf.kept or (
                    # a number stays one of its own class when a later member is that
                    leaf.exact in _ids(int, float)
                    and id(kind) in leaf.fitting | leaf.maybe
                    and any(other.exact == id(kind) for other in leaves)
                ):
                    direct.append(kind)
                elif id(kind) not in leaf.fitting | leaf.maybe:
                    continue
                break
        self.bare = self.kept = _ids(*direct) | _NULL
        self.fitting = frozenset().union(*(leaf.fitting for leaf in leaves)) - _ids(dict)
        if self.nullable:
            self.fitting |= _NULL
        self.maybe = _JSON - self.fitting
        self._certain: dict[int, bool] = {}
        sole: dict[int, _Shape] = {}
        if self.loop is None:
            # Only container JSON types (dict, list) bypass the two-pass loop here;
            # scalar strings can still parse leniently into int/float/bool members
            # whose ``maybe`` omits ``str``.
            for container in (dict, list):
                matches = [leaf for leaf in leaves if id(container) in (leaf.fitting | leaf.maybe)]
                if len(matches) == 1:
                    sole[id(container)] = matches[0]
        self._sole = sole

    def _flatten(
        self,
        union: _UnionShape,
        path: list[int],
        members: list[_Shape],
        leaves: list[_Shape],
    ) -> None:
        for member in union.args:
            shape = member.target
            self.nullable = self.nullable or member.nullable
            if shape.serial in path:
                self.loop = shape
            elif isinstance(shape, _UnionShape):
                start = len(leaves)
                self._flatten(shape, [*path, shape.serial], members, leaves)
                if self.loop is None:
                    self.ends.setdefault(len(leaves) - 1, []).append((shape, start))
            else:
                members.append(member)
                leaves.append(shape)
            if self.loop is not None:
                return

    def pick(self, value: Any, fitted: _Fitted) -> _Shape:
        """The member that ``value`` is written as."""
        named = isinstance(value, dict)
        found = self.exactly.get(id(type(value)))
        if found is None:
            found = [m for m in self.args if m.names is not None and _is_a(value, m.names)]
            found = [m for m in found if m.target.kind == "dataclass"] or found
        if named:
            rows = [m for m in self.args if m.target.kind == "typeddict"]
            found = found + [m for m in rows if m.target.fits(value, fitted)]
        if not found:
            found = [
                m for m in self.args if isinstance(m.real, _UnionShape) and m.real.names_one(value)
            ]
        if not found and id(type(value)) not in self.args[0].real.kept:
            found = [m for m in self.args if m.real.holds(value, fitted)]
        if not found:
            return self.args[0]  # it may keep the value as it is, as 0.13.2 had it
        if len(found) > 1:  # e.g. list[int] | list[str]: tell them apart by their items
            for member in found:  # a dict is an Iterable, but not of its values
                if not (named and member.target.kind == "list"):
                    if member.real.fits(value, fitted):
                        return member
        return found[0]

    def write(self, value: Any, w: _Writer) -> Any:
        union: _UnionShape = self
        seen = [self.serial]
        while True:
            member = union.pick(value, w.fitted)
            shape = member.real
            if shape.serial in seen:
                raise _reaches_itself(member.hint)
            tagged = w.tags or union._must_name(member, value)
            if tagged or not isinstance(shape, _UnionShape):
                break
            seen.append(shape.serial)
            union = shape
        if tagged:
            competing = len(union.tags[member.tag]) > 1
            if competing and not shape.fits(value, w.fitted):
                w.doubt(shape)  # a reader looks for the one that its items fit
        else:
            competing = not self._is_certain(shape)
            if competing or shape.exact not in (0, id(type(value))):
                w.doubt(self)
        outer, w.alternatives = w.alternatives, w.alternatives or competing
        try:
            if not tagged:
                return shape.write(value, w)
            nested = value is not None or isinstance(shape, _UnionShape)
            wire = shape.write(value, w) if nested else None
        finally:
            w.alternatives = outer
        if (
            isinstance(shape, _DictShape)
            and not w.muted
            and shape.owns_tag(wire)
            and member.tag == shape.tag
        ):
            return wire  # the dict already supplied this union's envelope
        return {_UNION_TAG: member.tag, "value": wire}

    def _must_name(self, member: _Shape, value: Any) -> bool:
        """Whether ``value`` carries the tag of its ``member`` in an abstract collection
        too: a dataclass, or a dict where another member is a dataclass, since that one
        could take its bare fields."""
        return (
            self.has_dataclass
            and member.names is not None
            and (member.target.kind == "dataclass" or isinstance(value, dict))
            and _is_a(value, member.names)
        )

    def _is_certain(self, leaf: _Shape) -> bool:
        """Whether no other member could take the JSON form of a value of ``leaf``."""
        if id(leaf) not in self._certain:
            self._certain[id(leaf)] = self.loop is None and not any(
                leaf.forms & (other.fitting | other.maybe)
                for other in self.leaves
                if other is not leaf
            )
        return self._certain[id(leaf)]

    def fits(self, obj: Any, fitted: _Fitted) -> bool:
        if obj is None:
            return self.nullable
        if _is_tagged(obj):  # its tag names its member: it is no dict member's own value
            return False
        for leaf in self.leaves:
            if leaf.fits(obj, fitted):
                return True
        if self.loop is not None:
            raise _reaches_itself(self.loop.hint)
        return False

    def names_one(self, value: Any) -> bool:
        """Whether ``value`` is of the class of a member."""
        return any(leaf.names is not None and _is_a(value, leaf.names) for leaf in self.leaves)

    def holds(self, value: Any, fitted: _Fitted) -> bool:
        return self.names_one(value) or any(leaf.holds(value, fitted) for leaf in self.leaves)

    def read_key(self, text: str, r: _Reader) -> Any:
        return _first_key(self.leaves, text, r, nullable=self.nullable)

    def read(self, wire: Any, r: _Reader) -> Any:
        if id(type(wire)) in self.kept:
            return wire
        members: Iterable[_Shape] = self.leaves
        lenient = members
        ends, loop = self.ends, self.loop
        if _is_tagged(wire):
            tag, value = wire[_UNION_TAG], wire["value"]
            found = self.tags.get(tag) or self._spelled(tag)
            if found is None:
                if tag == self.tag:
                    return self.read(value, r)
                return self._owner(tag, r).read(wire, r)
            shape = found[0].real
            if isinstance(shape, _DictShape) and shape.owns_tag(value) and tag == shape.tag:
                # The inner tag is user data, including after the union is narrowed.
                return shape.read(wire, r)
            wire = value
            if wire is None:
                return None
            if len(found) == 1:
                if id(type(wire)) in shape.kept:
                    return wire
                try:
                    return shape.read(wire, r)
                except (TypeError, ValueError, ArithmeticError):
                    if r.culprit is None:
                        r.culprit = shape, wire
                    # 0.13.2 tagged a ``Literal``'s value with another member
                    for leaf in self.leaves if type(wire) is str else ():
                        if isinstance(leaf, _LiteralShape) and _dumps(wire) in leaf.values:
                            r.forget()
                            return leaf.read(wire, r)
                    raise
            # 0.13.2 tagged the first member of one class, so a list[str] value
            # may carry list[int]: take the member its items have, else the tagged one.
            members = [member.real for member in found]
            lenient, ends, loop = members[:1], {}, None
        elif (sole := self._sole.get(id(type(wire)))) is not None:
            return sole.read(wire, r)
        nested = type(wire) is list or type(wire) is dict
        dry, strict = r.dry, r.strict
        tried: list[_Try] = []
        try:
            for unparsed in (True, False):  # first with no string parsed
                r.strict = unparsed or strict
                tried.clear()
                for shape in members if unparsed else lenient:
                    key = id(wire), shape.serial, r.strict
                    got = r.tried.get(key) if nested else None
                    if got is None:
                        r.dry = dry or nested
                        try:
                            got = True, shape.read(wire, r), [], None
                        except (TypeError, ValueError, ArithmeticError) as exc:
                            got = False, exc.with_traceback(None), *r.forget()
                        finally:
                            r.dry = dry
                        if nested:
                            r.tried[key] = got
                    tried.append(got)
                    takes = got[0] and (not unparsed or shape.fits(got[1], r.fitted))
                    if not takes and unparsed:
                        for alias, start in ends.get(len(tried) - 1, ()):
                            # the alias's own reading gives its first member's that reads the
                            # value or fails in arithmetic: taken if it fits the alias
                            pick = start
                            while pick < len(tried) - 1 and isinstance(
                                tried[pick][1], (TypeError, ValueError)
                            ):
                                pick += 1
                            if tried[pick][0] and alias.real.fits(tried[pick][1], r.fitted):
                                takes, got, shape = True, tried[pick], self.leaves[pick]
                                break
                    if takes:
                        # read again for good, unless nothing was held back
                        return shape.read(wire, r) if nested and not dry else got[1]
                    if not unparsed and not isinstance(got[1], (TypeError, ValueError)):
                        del tried[:-1]
                        break  # an ArithmeticError is the value's, as from the member itself
                if unparsed and loop is not None:
                    raise _reaches_itself(loop.hint)
            merged = [failed for failed in tried[:-1] if isinstance(failed[1], _MergedKeys)]
            _, error, trail, r.culprit = merged[-1] if merged else tried[-1]
            r.trail = list(trail)
            raise error
        finally:
            r.strict = strict
            tried.clear()  # the raised error's traceback holds this frame

    def _spelled(self, tag: str) -> list[_Shape] | None:
        """Prefer another spelling of the same tag, then a unique nullable widening."""
        if "[" not in tag and "|" not in tag:
            return None
        form = _tag_structure(tag)
        if form is None:
            return None
        forms = {name: _tag_structure(name) for name in self.tags}
        alike = [name for name, current in forms.items() if current == form]
        if not alike:
            alike = [
                name
                for name, current in forms.items()
                if current is not None and current.accepts(form)
            ]
        return self.tags[alike[0]] if len(alike) == 1 else None

    def _owner(self, tag: str, r: _Reader) -> _Shape:
        """The member with an imported subclass that ``tag`` names, else the only dataclass."""
        for leaf in self.leaves:
            if leaf.base is not None and r.subclass(leaf.base, tag) is not None:
                return leaf
        bases = [leaf for leaf in self.leaves if leaf.kind == "dataclass"]
        if len(bases) == 1:
            return bases[0]
        raise ValueError(f"union type tag {_quoted(tag)} names no member of {self}")


# ---------------------------------------------------------------------------
# What a listener gets
# ---------------------------------------------------------------------------

# What was logged once: an event type with a path, or with the serial of a shape known
# to change its values, so that these no longer have each event read back.
_warned: set[object] = set()


def _warn_once(key: object, message: str) -> None:
    """Log ``message`` the first time ``key`` is seen, among the last 1024 keys or so."""
    if key in _warned:
        return
    if len(_warned) >= 1024:
        _warned.clear()
    _warned.add(key)
    logger.warning("%s", message)


class _Comparison:
    """Logs what a listener's copy of an event does not hold as it was published.

    A consumer has the copy alone and compares it with itself, for the values
    that did not fit their annotation.
    """

    def __init__(self, event_type: str, reader: _Reader) -> None:
        self.event_type = event_type
        self.reader = reader
        self.steps: list[Any] = []
        self.around: list[_Shape] = []
        self.found = False

    def event(self, sent: Any, got: Any) -> None:
        schema = _schema(type(sent), self.reader.schemas)
        if schema.fields:
            self._fields(sent, got, schema)
            return
        after = _instance_attrs(got) if not dataclasses.is_dataclass(got) else {}
        for name, value in _instance_attrs(sent).items():
            if name in after:
                self._step(name, value, after[name], schema.shapes.get(name, _PLAIN))

    def _step(self, step: Any, sent: Any, got: Any, shape: _Shape) -> None:
        self.steps.append(step)
        self.value(sent, got, shape)
        self.steps.pop()

    def _fields(self, sent: Any, got: Any, schema: _Schema) -> None:
        for name in schema.fields:
            if hasattr(got, name):
                shape = schema.shapes.get(name, _PLAIN)
                self._step(name, getattr(sent, name), getattr(got, name), shape)

    def value(self, sent: Any, got: Any, shape: _Shape) -> None:
        if id(got) in self.reader.kept:
            _, annotated, why = self.reader.kept[id(got)]
            self.found = True
            self._warn(
                annotated,
                f"does not fit its annotation {annotated}, so listeners receive it as plain "
                f"JSON: {why}.",
            )
            return
        if type(sent) is type(got) and id(type(got)) in _AS_IS:
            return
        annotated = shape = shape.real
        unions: list[_Shape] = []
        while isinstance(shape, _UnionShape) and shape not in unions:
            unions.append(shape)
            shape = shape.pick(sent, {}).real
        if type(sent) is not type(got) and not self._expected(sent, got, shape):
            self._changed(sent, got, shape, annotated)
        self.around.append(shape)
        if isinstance(got, dict) and isinstance(sent, dict):
            self._entries(sent, got, shape if shape.kind in ("dict", "typeddict") else _PLAIN)
        elif isinstance(got, (set, frozenset)) and isinstance(sent, _LISTED):
            lost, new = _without(sent, got), _without(got, sent) or list(got)
            if lost and new:
                self._step((0,), lost[0], new[0], shape.at(0))
        elif isinstance(got, (list, tuple)) and isinstance(sent, _LISTED):
            listed = shape if shape.kind in ("list", "namedtuple") else _PLAIN
            for index, (one, other) in enumerate(zip(sent, got, strict=False)):
                self._step((index,), one, other, listed.at(index))
        elif type(got) is type(sent) and hasattr(type(got), "__dataclass_fields__"):
            self._fields(sent, got, _schema(type(got), self.reader.schemas))
        self.around.pop()

    def _entries(self, sent: dict[Any, Any], got: dict[Any, Any], shape: _Shape) -> None:
        key_shape = shape.key if isinstance(shape, _DictShape) else _PLAIN
        keys = None
        if self.reader.keys is not None:
            keys = self.reader.keys.get(id(got))
            if keys is None:
                # A constructor can copy a decoded dict. Lookup by equality
                # alone cannot distinguish IntEnum or StrEnum members.
                keys = {_key_text(each): each for each in got}
        for key, value in sent.items():
            arrived = key
            if type(key) is not str or key not in got:
                text = _key_text(key)
                if keys is not None:
                    arrived = keys.get(text, text)
                else:
                    try:
                        arrived = key_shape.read_key(text, _Reader())
                    except Exception:
                        arrived = text
                if arrived not in got:  # another member of a union read the dict
                    arrived = next((each for each in got if _key_text(each) == text), text)
                if keys is not None:
                    _check_enum_key(key, arrived)
                self._step("keys()", key, arrived, key_shape)
            if arrived in got:
                step = key if shape.kind == "typeddict" else (key,)
                self._step(step, value, got[arrived], shape.at(key))

    def _expected(self, sent: Any, got: Any, shape: _Shape) -> bool:
        """Whether ``got`` is what the annotation promises for ``sent``."""
        if shape.kind in ("scalar", "choice") and not got == sent:
            return False
        return (type(sent) is int and type(got) is float) or (
            shape.cls is not None
            and type(got) is shape.build
            and _is_a(sent, shape.cls)
            and _is_a(got, shape.cls)  # a defaultdict arrives as a dict
        )

    def _changed(self, sent: Any, got: Any, shape: _Shape, annotated: _Shape) -> None:
        held, received = type(sent).__qualname__, type(got).__qualname__
        if type(shape) is _OpaqueShape or isinstance(shape.named, (str, typing.ForwardRef)):
            why = (
                f"its annotation {str(shape)!r} does not resolve at runtime. Import its names "
                "outside `if TYPE_CHECKING:`"
            )
        elif self.steps[-1] == "keys()" and (annotated is not shape or shape.nullable):
            why = (
                f"it is annotated {annotated}, and a dict key does not say which of these it is. "
                f"Annotate one type, or convert it to {received} before publishing"
            )
        elif annotated is not shape and any(around.late for around in self.around):
            why = (
                f"it is annotated {annotated} below an abstract collection or a NamedTuple, which "
                "do not say which of these a value is. Annotate a list, tuple, set or dict there, "
                f"or convert it to {received} before publishing"
            )
        elif shape.names is not None and _is_a(sent, shape.names):
            why = f"{shape} cannot be rebuilt. Use {_PUBLISHABLE}"
        else:
            said = "its type is not annotated" if shape.hint is None else f"it is annotated {shape}"
            why = (
                f"{said}. Annotate the type it holds, or convert it to {received} before publishing"
            )
        self._warn(
            shape,
            f"holds a value of type {held}, but listeners receive {received} once the event is "
            f"stored or sent to a broker: {why}.",
        )

    def _warn(self, shape: _Shape, message: str) -> None:
        path = _path(self.steps, exact=False)
        _warn_once((self.event_type, path), f"{self.event_type}{path} {message}")
        # not _PLAIN: it stands for every value without an annotation
        settled = {each.serial for each in (*self.around, shape)} - {_PLAIN.serial}
        _warned.update((self.event_type, serial) for serial in settled)


def _without(items: Iterable[Any], others: Any) -> list[Any]:
    """The ``items`` that are not among ``others``, of which either may be a set."""
    found = []
    for item in items:
        try:
            if item in others:
                continue
        except TypeError:  # unhashable
            pass
        found.append(item)
    return found


def _warn_of_kept(event_type: str, event: Any, reader: _Reader) -> None:
    """Name the values of a decoded event that did not fit their annotation, once each."""
    if all((event_type, shape.serial) in _warned for _, shape, _ in reader.kept.values()):
        return
    comparison = _Comparison(event_type, reader)
    comparison.event(event, event)
    if not comparison.found:  # its class turned the value into another
        _, shape, why = list(reader.kept.values())[-1]
        _warn_once(
            (event_type, shape.serial),
            f"{event_type} holds a value that does not fit its annotation {shape}, so listeners "
            f"receive it as plain JSON: {why}.",
        )


def _warn_of_recomputed(event_type: str, event: Any, rebuilt: Any, before: dict[str, Any]) -> None:
    """Name the fields that ``__init__`` or ``__post_init__`` set to another value in a copy."""
    try:
        if rebuilt == event:
            return
        # Unequal is not yet different: NaN, a datetime in a repeated hour and a class
        # without ``__eq__`` compare unequal to themselves rebuilt.
        after = json.loads(_dumps(_Writer(event_type).event(rebuilt)))
        changed = [
            name
            for name in before
            if before[name] != after.get(name) and getattr(event, name) != getattr(rebuilt, name)
        ]
    except Exception:
        # Plain JSON that does not fit its annotation, named already, or an
        # ``__eq__`` that raises. The event can be published.
        return
    for name in changed:
        _warn_once(
            (event_type, f".{name}"),
            f"{event_type}.{name} reads back with another value: __init__ or __post_init__ "
            "computes it again when a listener's copy of the event is rebuilt. Compute it only "
            "when it is not given.",
        )


# ---------------------------------------------------------------------------
# The serializer
# ---------------------------------------------------------------------------


def _nests_past(node: Any, levels: int, holds: int) -> bool:
    """Whether the JSON value ``node`` nests lists and dicts more than ``levels`` deep,
    read level by level in this one frame. It ``holds`` that many lists and dicts or
    fewer, itself counted: once too few are left to nest that deep, no more is read."""
    level = [node] if type(node) is dict or type(node) is list else []
    while level:
        if not levels:
            return True
        levels -= 1
        holds -= len(level)
        if holds <= levels:
            return False
        deeper = []
        for parent in level:
            for item in parent.values() if type(parent) is dict else parent:
                if type(item) is dict or type(item) is list:
                    deeper.append(item)
        level = deeper
    return False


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
    ``getattr`` down the remaining attribute path. Anything but a class (a
    function such as ``os.system``) raises ``TypeError`` before it can be
    called with the payload's keys.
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
                obj = _class_dict(obj)[attr] if isinstance(obj, type) else getattr(obj, attr)
        except (AttributeError, KeyError):
            continue
        if not isinstance(obj, type):
            raise TypeError(f"event type {_quoted(fqcn)} names a {type(obj).__name__}, not a class")
        return obj
    raise ImportError(f"could not resolve event type {_quoted(fqcn)}")


def _resolve_unlisted_class(event_type: str) -> type:
    """Resolve an event type no allowlist vouches for, refusing with ``TypeError``
    any class ``serialize`` never wrote as an event.

    The standard library defines no event. A name in it (``subprocess.Popen``,
    ``io.FileIO``, ``this``) is refused before anything is imported, and a
    class it defines that another module re-exports is refused before it is
    called. So is any class that ``@dataclass`` did not process itself (a
    subclass of a dataclass counts only if decorated too) and that is not
    marked ``@event``, itself or through a base (a template engine, a file
    handler). Any other module is still imported to look the class up, which
    runs its import-time code; only ``allowed_event_types`` prevents that.
    """
    if event_type.split(".", 1)[0] in sys.stdlib_module_names:
        raise TypeError(
            f"event type {_quoted(event_type)} is in the standard library, which defines no "
            "event, or in an application package named like a standard-library module, "
            "which must be listed in allowed_event_types=[...]"
        )
    cls = _resolve_class(event_type)
    # No code of the class (a metaclass __getattr__ or __getattribute__, which
    # inspect.getattr_static still runs) runs before the decision.
    name = f"{_class_module(cls)}.{_class_qualname(cls)}"
    if name.split(".", 1)[0] in sys.stdlib_module_names:
        raise TypeError(
            f"event type {_quoted(event_type)} names {name}, which "
            "is in the standard library, which defines no event; pass "
            "allowed_event_types=[...] to name the events to decode"
        )
    if not _builds_as_event(cls):
        raise TypeError(
            f"event type {_quoted(event_type)} names {name}, which "
            "is neither a dataclass nor marked @event, so it is no event; mark it @event "
            "or pass allowed_event_types=[...] to name the events to decode"
        )
    return cls


def _event_type_name(event_type: str | type) -> str:
    """Normalize a class or fully-qualified name to the stored event_type."""
    if isinstance(event_type, str):
        return event_type
    return f"{event_type.__module__}.{event_type.__qualname__}"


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
    allowlist a forged record can import any module outside the standard
    library (running its import-time code) and instantiate any dataclass or
    ``@event`` class in it with the payload's keys. Without the allowlist, an
    ``event_type`` in the standard library raises ``TypeError`` before
    anything is imported (so an application package named like a
    standard-library module must be listed), and one naming anything but a
    class, a class the standard library defines (re-exported by another
    module), or a class that is neither a dataclass nor marked ``@event``,
    raises ``TypeError`` before any of its code runs. A subclass of a
    dataclass counts as one only when decorated ``@dataclass`` itself; a
    subclass of an ``@event`` class counts as marked. A nested subclass tag,
    which the allowlist does not cover, must name such a class too, with the
    allowlist or without.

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
        instance attributes (``__dict__`` or ``__slots__``) otherwise, which
        its ``__init__`` must accept by name.
        Keys are sorted for stable, diffable output in the outbox table.

        Raises ``TypeError`` naming the path to a value that JSON has no form
        for or that no consumer could read (the module docstring lists both),
        and for a class defined inside a function, which ``deserialize`` cannot
        import. Logs one WARNING for each path where a listener receives
        something else than what was published. An event of a class that runs
        code of its own when it is built (an ``__init__`` or ``__post_init__``)
        is built once more here to find that out.
        """
        event_type = _event_type_name(type(event))
        writer = _Writer(event_type)
        data = self._encode(event, writer)
        if writer.unsure or writer.rebuilds:
            self._read_back(event, event_type, data, writer)
        if "<locals>" in type(event).__qualname__:
            raise TypeError(
                f"cannot JSON-serialize {event_type}: the class is defined inside a "
                "function, so nothing can import it to read the event back. Move it to the top "
                "level of a module, such as the contracts package"
            )
        return data

    def _encode(self, event: Any, writer: _Writer | None = None) -> bytes:
        """``serialize`` without its check that a listener can rebuild the event."""
        event_type = _event_type_name(type(event))
        writer = writer or _Writer(event_type)
        try:
            wire = writer.event(event)
            data = _dumps(wire).encode("utf-8")
            # no deeper than its brackets are many: most events are read no further
            holds = data.count(b"{") + data.count(b"[")
            if holds > _MAX_NESTING and _nests_past(wire, _MAX_NESTING, holds):
                deep = (n for n, each in wire.items() if _nests_past(each, _MAX_NESTING - 1, holds))
                writer.trail.append(next(deep))
                raise _Refused(
                    f"it nests lists and dicts more than {_MAX_NESTING} deep, the event's own dict "
                    "counted, which no consumer is sure to have the stack to decode. Nest it less "
                    "deep"
                )
        except RecursionError:
            raise
        except _Refused as exc:
            where = _path(reversed(writer.trail))
            raise TypeError(f"cannot JSON-serialize {event_type}{where}: {exc}") from None
        except Exception as exc:
            where = _path(reversed(writer.trail))
            raise TypeError(
                f"cannot JSON-serialize {event_type}{where}: {error_text(exc)}"
            ) from exc
        return data

    def _read_back(self, event: Any, event_type: str, data: bytes, writer: _Writer) -> None:
        """Refuse an event that a consumer could not rebuild, and log what it gets changed."""
        raw = json.loads(data)
        reader = _Reader()
        if writer.check_keys:
            reader.keys = {}
        try:
            rebuilt = reader.event(type(event), raw)
        except RecursionError:
            raise
        except _MergedKeys as exc:
            raise TypeError(f"cannot JSON-serialize {event_type}{reader.where()}: {exc}") from exc
        except Exception as exc:
            # the innermost value that was in doubt, else what the error comes from
            shape = reader.culprit[0] if reader.culprit is not None else _PLAIN
            around = [(0, shape), *((inner, each) for inner, (_, each) in enumerate(reader.trail))]
            inner, shape = next((s for s in around if s[1].serial in writer.held), around[0])
            held = [writer.held[shape.serial]] if shape.serial in writer.held else []
            if not held and shape.kind == "union":  # a member's: they were all tried
                held = list(writer.held.values())
            if not held:
                why = (
                    f"no listener could rebuild it from its stored fields ({error_text(exc)}). A "
                    "class with its own __init__ must accept every stored field by name; a "
                    "dataclass does"
                )
            else:
                why = (
                    f"it is annotated {shape} and holds a value of type "
                    f"{type(held[0]).__qualname__}, {_short(held[0])}, which cannot be read back "
                    f"as {shape}. Annotate the type it holds, or convert it before publishing "
                    f"({error_text(exc)})"
                )
            raise TypeError(
                f"cannot JSON-serialize {event_type}{reader.where(inner)}: {why}"
            ) from exc
        if writer.unsure or reader.kept:
            comparison = _Comparison(event_type, reader)
            try:
                comparison.event(event, rebuilt)
            except _Refused as exc:
                where = _path(comparison.steps)
                raise TypeError(f"cannot JSON-serialize {event_type}{where}: {exc}") from None
        if writer.rebuilds:
            _warn_of_recomputed(event_type, event, rebuilt, raw)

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
        not declare is left out, with one WARNING naming it.

        ``data`` is untrusted at this boundary (see the class docstring's
        ``max_payload_bytes``): its size is checked before ``decode``/
        ``json.loads`` ever run, so an oversized broker/outbox row is
        rejected instead of allocated and parsed in full.

        A payload that does not decode raises an error naming ``event_type`` and
        the path to the value, with the original error as its cause: a ``TypeError``,
        ``ValueError`` or ``ArithmeticError`` when that is one, else a ``ValueError``.
        """
        self.check_payload_size(data, "deserialize")
        if self._allowed_event_types is not None and event_type not in self._allowed_event_types:
            raise ValueError(f"event type {_quoted(event_type)} is not in the allowed event types")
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
        cls = (
            _resolve_unlisted_class(event_type)
            if self._allowed_event_types is None
            else _resolve_class(event_type)
        )
        reader = _Reader()
        try:
            event = reader.event(cls, json.loads(data.decode("utf-8")), stored_as=event_type)
        except RecursionError:
            raise
        except Exception as exc:
            kinds = (TypeError, ValueError, InvalidOperation, OverflowError, ArithmeticError)
            kind = next((kind for kind in kinds if isinstance(exc, kind)), ValueError)
            text, cause = exception_text(exc), exc
            if len(text) > _MAX_REASON_CHARS:  # a logged traceback shows it whole
                cause = kind(_cut(text, _MAX_QUOTED_CHARS)).with_traceback(exc.__traceback__)
            message = f"cannot decode {event_type}{reader.where()}: {reader.reason(exc)}"
            raise kind(message) from cause
        finally:
            reader.tried.clear()  # an error in there has a traceback that leads back to it
        if reader.kept:
            _warn_of_kept(event_type, event, reader)
        return event
