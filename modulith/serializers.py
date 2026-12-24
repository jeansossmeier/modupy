"""The default JSON event serializer.

modulith's outbox stores events as bytes so any serialization strategy
works — Pydantic, MessagePack, Avro, Protobuf. The framework ships one
default: JSON over the event's dataclass fields. It's human-readable in
the database (Postgres ``JSONB``), dependency-free, and good enough for
the overwhelming majority of applications.

JSON cannot natively represent ``datetime``, ``date``, ``UUID``, or
``Decimal``. We encode those as strings on the way out and coerce them
back to their declared types on the way in, using the event class's own
type annotations as the schema.

What is guaranteed: a value whose type is the one its annotation names (or
a dataclass subclass of the declared class, imported in the consuming
process) decodes back equal, with that type —
the property the outbox retry loop depends on. That covers nested
dataclasses, ``NewType`` and type aliases, unions and ``Optional``,
``list``/``tuple``/``set``/``frozenset``/``dict``, ``TypedDict``, Enums,
``datetime``/``date``/``UUID``/``Decimal``, and abstract collections, which
decode as ``list`` (``Sequence``, ``Iterable``, ``Collection``), ``frozenset``
(``Set``), ``set`` (``MutableSet``) or ``dict`` (``Mapping``,
``defaultdict``, ``OrderedDict``).

What is not: everything else is sent in its JSON form, as modulith 0.13.2
sent it, and decodes as SPEC.md lists. A value under ``Any``, ``object``, a
bare container or a ``TypeVar`` arrives in its JSON form (a ``datetime`` as
its string, a dataclass as a dict); a parameterized generic dataclass as a
dict; a value of another type than its annotation as that annotation's
type where decode can convert it (a ``tuple`` in a ``list`` field as a list,
``Decimal("1.5")`` in a ``float`` field as ``1.5``, a ``date`` in a
``datetime`` field as midnight) and unchanged otherwise (a ``UUID`` in a
``str`` field as its string); union items inside an abstract collection,
which carry no tag unless they are dataclasses (or dicts in a union with a
dataclass), as the first member that takes their JSON value unchanged, else
the first that decodes it (an Enum member or a ``date`` as an earlier member
that has its string); a stored one that is an object with no tag, built once:
when that member's own code (its ``__post_init__``) refuses the value, the
collection arrives as its parsed JSON, with a WARNING, and no other member is
tried; a
key of a union-keyed dict, which JSON writes as a string, as the first key
member that decodes that string (``"1"`` under ``dict[int | str, X]`` as
``1``, and ``1`` under ``dict[str | int, X]`` as ``"1"``), and as that
string when no member decodes it (``"abc"`` under ``dict[Optional[int], X]``);
a ``None`` key of an ``Optional[str]``-keyed dict as ``"null"``.

``serialize`` raises ``TypeError``, naming the event type and the nearest
field, only for an event no consumer of this release could decode: a value
JSON cannot hold (a ``time``, ``bytes``, a dict whose keys do not sort
together such as ``1`` and ``"a"``, or two of whose keys JSON writes as one,
such as a ``UUID`` and its string or two ``NaN`` floats), one its declared
type's decode would reject (``Decimal("1.5")`` in an ``int`` field, a
non-member in an Enum field, an int or a dict in a ``UUID`` field, a
dataclass or dict whose fields its declared dataclass does not take, a dict
key a key type that is no union would not parse back), also under
``Optional`` or in an abstract collection that names no class but Enums and
plain types, two dict keys its key type decodes as one such as ``"07"`` and
``"7"`` in a ``dict[int, X]``, in any abstract collection or ``TypedDict``
too, a subclass of a declared dataclass that neither
``@dataclass`` decorated itself nor ``@event`` marks, in any container, a
virtual subclass, an ``InitVar`` without a default, or a non-dataclass event
whose ``__init__``, one without ``**kwargs``, does not take its attributes. It
also raises ``TypeError``, naming the event type and the field, for an event
that nests lists and dicts more than 200 deep, its own dict counted, which a
consumer is not sure to have the stack to decode. A few of these 0.13.2 sent
and delivered; MIGRATION_GUIDE.md lists them.

Applications that need a different format implement the
:class:`modulith.protocols.EventSerializer` protocol (two methods) and
pass an instance to ``outbox.configure(serializer=...)``.
"""

from __future__ import annotations

import collections.abc
import contextlib
import contextvars
import dataclasses
import functools
import gc
import importlib
import inspect
import json
import logging
import os
import re
import sys
import threading
import types
import typing
import warnings
import weakref
from collections.abc import Callable, Iterable
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from enum import Enum, EnumType
from typing import Any, Union
from uuid import UUID

from ._errors import exception_text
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

# Abstract collection hints (and the dict subclasses decode cannot rebuild)
# decode as these concrete containers. modulith 0.13.2 wrote them with no type
# tags and handed them over as parsed JSON, so they keep that wire format except
# where the item's class would be lost, and a decoded value that already fits stays
# as is.
_ABSTRACT_CONTAINERS: dict[Any, type] = {
    collections.abc.Sequence: list,
    collections.abc.MutableSequence: list,
    collections.abc.Set: frozenset,
    collections.abc.MutableSet: set,
    collections.abc.Mapping: dict,
    collections.abc.MutableMapping: dict,
    collections.abc.Iterable: list,
    collections.abc.Collection: list,
    collections.defaultdict: dict,
    collections.OrderedDict: dict,
}

# Declared types whose decode raises on a value it cannot rebuild (with Enum
# subclasses and dataclasses): serialize refuses such a value up front.
_DECODE_MAY_REJECT = frozenset({int, float, datetime, date, UUID, Decimal})
_JSON_SCALARS = frozenset({str, int, float, bool})
# The ids of the classes whose exact instances _to_jsonable returns as they are.
_AS_IS = frozenset(id(cls) for cls in (*_JSON_SCALARS, type(None)))
# Declared classes under which an instance of a subclass gets _to_jsonable's form.
_SUBCLASSED_PLAIN = _JSON_SCALARS | {datetime, date, UUID, Decimal}
_FLOAT_INT = int(sys.float_info.max)

# Modules whose classes no dataclass stands in for: builtins, containers, the
# types decode parses from a string, and typing's special forms.
_PLAIN_MODULES = frozenset(
    {"builtins", "collections", "collections.abc", "datetime", "decimal", "types", "typing", "uuid"}
)


def _may_hold_dataclass(hint: Any) -> bool:
    """Whether ``hint`` names a class a dataclass can fill: one other than an Enum or a plain type.

    modulith 0.13.2 wrote a dataclass subclass untagged, so a stored abstract
    collection of such a class may hold fields no decode takes.
    """
    try:
        return _holds_dataclass[hint]
    except RecursionError:
        raise
    except Exception:  # not seen yet, or a hint with no hash or weak reference
        pass
    seen: set[int] = set()
    stack = [hint]
    found = False
    final = True  # no TypedDict or unevaluated alias, whose hints can still resolve later
    while stack and not found:
        part = _unwrap_alias(stack.pop())
        final = final and type(part).__name__ != "TypeAliasType"
        if id(part) in seen:
            continue
        seen.add(id(part))
        cls = typing.get_origin(part) or part
        if typing.is_typeddict(cls):
            final = False
            stack.extend(_event_hints(cls).values())
            continue
        found = (
            isinstance(cls, type)
            and not issubclass(cls, Enum)
            and cls.__module__ not in _PLAIN_MODULES
        )
        if cls is not typing.Literal:
            stack.extend(typing.get_args(part))
    if found or final:
        with contextlib.suppress(Exception):
            _holds_dataclass[hint] = found
    return found


# _may_hold_dataclass's answers, weakly keyed so that a hint goes with the classes it names.
_holds_dataclass: weakref.WeakKeyDictionary[Any, bool] = weakref.WeakKeyDictionary()


_kept_json_warned: set[str] = set()

# The deepest nesting of lists and dicts serialize writes, the event's own dict counted.
# An event this deep takes at most about 610 frames to encode or decode (3 a level), so
# under the default recursion limit of 1,000 each side has the stack for it with 350
# frames used already, on any Python version and in a process meeting its classes first.
_MAX_NESTING = 200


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


def _stored_fields(obj: Any) -> tuple[dataclasses.Field[Any], ...]:
    """The dataclass fields that are serialized, after rejecting required InitVars.

    An ``InitVar`` is not a field: its value is not stored on the instance, so
    one without a default could never be rebuilt by ``deserialize``. Failing
    here keeps the error at publish time instead of in another process.
    """
    for pseudo in type(obj).__dataclass_fields__.values():
        if (
            pseudo._field_type is dataclasses._FIELD_INITVAR  # type: ignore[attr-defined]
            and pseudo.default is dataclasses.MISSING
            and pseudo.default_factory is dataclasses.MISSING
        ):
            raise _RefusedValue(
                "InitVar",
                f"it has no default, so its value is not stored and {type(obj).__qualname__} "
                "could not be rebuilt on decode; give it a default or make it a regular field",
                field=pseudo.name,
            )
    return dataclasses.fields(obj)


def _build(cls: Any, values: dict[str, Any]) -> Any:
    """Construct ``cls`` from decoded fields, assigning ``init=False`` ones afterwards.

    ``init=False`` fields are not ``__init__`` parameters; they are set on the
    instance after construction (``object.__setattr__`` so a frozen dataclass
    accepts them). During a dry run (see ``_dry_run``) nothing is built: the
    result is a ``_Shadow`` of ``cls``, or the ``TypeError`` the call raises
    binding its keywords, when it raises that before any code of ``cls`` runs.
    """
    # dataclasses.fields(cls)'s fields, read without its generator: a frame fewer at the deepest
    deferred = (
        {
            f.name
            for f in cls.__dataclass_fields__.values()
            if not f.init and f._field_type is dataclasses._FIELD  # type: ignore[attr-defined]
        }
        if dataclasses.is_dataclass(cls)
        else set()
    )
    kwargs = {k: v for k, v in values.items() if k not in deferred}
    if _dry_run.get():
        if _refuses_keywords(cls, kwargs):
            cls(**dict.fromkeys(kwargs))  # raises binding them, running no code of cls
        return _Shadow(cls)
    obj = cls(**kwargs)
    for name in deferred & values.keys():
        object.__setattr__(obj, name, values[name])
    return obj


def _to_jsonable(obj: Any) -> Any:
    """Recursively convert an event's value graph to JSON-encodable values.

    ``datetime``/``date`` → ISO 8601 string, ``UUID`` → str, ``Decimal``
    → str (string, not float, so precision survives), ``Enum`` → its
    value, nested dataclasses → dicts of their fields, ``set``/
    ``frozenset`` → list (decode coerces back). Dict *keys* are encoded
    here too, via :func:`_encode_dict_key` — ``json.dumps`` never routes
    keys through its ``default=`` hook, so a ``dict[UUID, X]`` field would
    otherwise fail with the json module's own opaque TypeError. Anything
    unsupported raises ``TypeError`` — better a loud
    failure at publish time than silent data corruption in the outbox.
    """
    if obj is None or isinstance(obj, (bool, int, float, str)):
        return obj
    if type(obj) is not dict and type(obj) is not list:  # no check here takes either
        if isinstance(obj, (datetime, date)):  # datetime is a subclass of date
            return obj.isoformat()
        if isinstance(obj, UUID):
            return str(obj)
        if isinstance(obj, Decimal):
            return str(obj)
        if isinstance(obj, Enum):
            return _to_jsonable(obj.value)
        # Nested dataclass: descend into its fields so a field typed as another
        # @dataclass event/value object round-trips instead of raising TypeError.
        if dataclasses.is_dataclass(obj) and not isinstance(obj, type):
            return {f.name: _to_jsonable(getattr(obj, f.name)) for f in _stored_fields(obj)}
    if isinstance(obj, (list, tuple, set, frozenset)):
        return [v if id(type(v)) in _AS_IS else _to_jsonable(v) for v in obj]
    if isinstance(obj, dict):
        return _sortable(
            {
                key if type(key) is str else _encode_dict_key(key): (
                    value if id(type(value)) in _AS_IS else _to_jsonable(value)
                )
                for key, value in obj.items()
            },
            obj,
        )
    raise _RefusedValue(type(obj).__name__, "JSON has no form for it")


def _merged_keys(keys: Iterable[Any], read: Callable[[Any], Any]) -> tuple[Any, Any, Any] | None:
    """The first two of ``keys`` that ``read`` turns into one key, and that key, else None."""
    seen: dict[Any, Any] = {}
    for key in keys:
        one = read(key)
        first = seen.setdefault(one, key)
        if first is not key:
            return first, key, one
    return None


def _sortable(encoded: dict[Any, Any], source: dict[Any, Any]) -> dict[Any, Any]:
    """``encoded``, ``source`` with its keys encoded, refused when two keys are
    written as one or the keys do not sort together, as ``serialize`` writes them sorted."""
    merged = _merged_keys(source, _encode_dict_key) if len(encoded) < len(source) else None
    if merged is not None:
        first, second, wire = merged
        raise _RefusedValue(
            f"dict keys {first!r} and {second!r}",
            f"both are written as {wire!r}, so one entry would be lost",
        )
    try:
        sorted(encoded)
    except TypeError as exc:
        kinds = " and ".join(sorted({type(key).__name__ for key in encoded}))
        raise _RefusedValue(
            f"a dict with {kinds} keys", f"they do not sort together ({exc})"
        ) from None
    return encoded


def _encode_dict_key(key: Any) -> Any:
    """Encode a dict key to something ``json.dumps`` accepts natively.

    JSON-native key types pass through (``json.dumps`` stringifies them
    itself — including ``True``/``False`` → ``"true"``/``"false"``, which
    ``_coerce`` reverses for ``dict[bool, X]`` hints). The rich key types
    ``_coerce`` knows how to decode (datetime/date/UUID/Decimal/Enum) are
    stringified the same way as values. Anything else fails loudly with a
    serializer error naming the offending key type, instead of the json
    module's generic "keys must be str, int, float, bool or None".
    """
    if key is None or isinstance(key, (bool, int, float, str)):
        # JSON writes every NaN "NaN": one object for all makes two NaN keys collide
        return _NAN if isinstance(key, float) and key != key else key
    if isinstance(key, (datetime, date)):
        return key.isoformat()
    if isinstance(key, UUID):
        return str(key)
    if isinstance(key, Decimal):
        return str(key)
    if isinstance(key, Enum):
        return _encode_dict_key(key.value)
    raise _RefusedValue(f"dict key of type {type(key).__name__}", "JSON has no form for it")


_NAN = float("nan")


def _hint_tag(hint: Any) -> str:
    """Return a stable wire tag for a union member annotation, running none of a class's code."""
    if isinstance(hint, type):
        return f"{_class_module(hint)}.{_class_qualname(hint)}"
    return repr(hint)


# Generic hints, whose attributes name no alias: a typing one answers _unwrap_alias's
# attribute checks in Python, frames deep at every nesting level of a decode.
_NEVER_ALIASES = frozenset(
    type(hint)
    for hint in (
        list[int],
        int | None,
        typing.Optional[int],  # noqa: UP045
        typing.Union[int, str],  # noqa: UP007
        typing.List[int],  # noqa: UP006
        typing.Literal[1],
        collections.abc.Callable[[], None],
    )
)


def _unwrap_alias(hint: Any) -> Any:
    """Resolve ``NewType`` and ``type X = ...`` aliases to the type they name,
    and an ``Annotated`` type, which ``get_type_hints`` strips anywhere but behind
    an alias, to the type it annotates.

    Callers apply this to the hint itself, never to union members before
    ``_hint_tag``: stored union tags name a ``NewType`` member by its repr.
    An alias whose lazy value cannot be evaluated (a ``TYPE_CHECKING``-only
    name) or that cycles back to itself stays opaque, so its field is not
    coerced; running out of stack evaluating it raises ``RecursionError``.
    """
    if type(hint) in _NEVER_ALIASES:
        return hint
    seen: set[int] = set()
    while id(hint) not in seen:
        seen.add(id(hint))
        if hasattr(hint, "__supertype__"):
            hint = hint.__supertype__
        elif type(hint).__name__ == "TypeAliasType":  # typing's or typing_extensions'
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


def _member_class(member: Any) -> type | None:
    """The class an ``isinstance`` check for a union member runs against.

    ``NewType``/alias members resolve to what they name and a parameterized
    generic such as ``list[date]`` to its origin; anything else (``Literal``,
    a string forward reference) has no class.
    """
    hint = _unwrap_alias(member)
    cls = typing.get_origin(hint) or hint
    return cls if isinstance(cls, type) else None


def _alias_union_args(member: Any) -> tuple[Any, ...] | None:
    """The members of the union ``member`` is an alias of, else ``None``."""
    if isinstance(member, type) or type(member) in _NEVER_ALIASES:
        return None
    hint = _unwrap_alias(member)
    if hint is member or typing.get_origin(hint) not in (Union, types.UnionType):
        return None
    return typing.get_args(hint)


def _reaches_itself(alias: Any) -> RecursionError:
    """The error for a value read under ``alias`` again, with no container in between:
    reading it once more would only end when the stack runs out."""
    return RecursionError(
        f"type alias {alias!r} reaches itself with no container in between, and no "
        "member read before that takes this value"
    )


# _union_plan's: the members, the unions nesting them (a member's index, or an alias
# and its own), per member the aliases whose members end there, innermost first,
# each with the index of its first member, and the alias met again inside itself
# where the members stop (see _union_plan), else None.
_UnionPlan = tuple[list[Any], tuple[Any, ...], list[list[tuple[Any, int]]], Any]


def _union_plan(members: list[Any] | tuple[Any, ...], keep_none: bool) -> _UnionPlan | None:
    """``members`` with each alias of a union of two or more members besides ``None``
    replaced by that union's members (``None`` among them only if ``keep_none``), in
    their order, so that a value under stacked aliases is read with no frame per alias
    at each nesting level; ``None`` when no member is such an alias. The members stop
    before the first alias met again inside itself: the members before it are its own
    again, so a value none of those take would be read under it until the stack ran
    out, and the caller raises ``_reaches_itself`` for it instead."""
    for member in members:
        # a class or a generic is never an alias: no call for it, at every union decode
        if (
            not isinstance(member, type)
            and type(member) not in _NEVER_ALIASES
            and _alias_union_args(member) is not None
        ):
            break
    else:
        return None
    leaves: list[Any] = []
    ends: list[list[tuple[Any, int]]] = []
    loops: list[int] = []
    tree = _union_tree(members, keep_none, leaves, ends, frozenset(), loops)
    if loops:
        return leaves[: loops[0]], tree, ends, leaves[loops[0]]
    return leaves, tree, ends, None


def _union_tree(
    members: list[Any] | tuple[Any, ...],
    keep_none: bool,
    leaves: list[Any],
    ends: list[list[tuple[Any, int]]],
    path: frozenset[int],
    loops: list[int],
) -> tuple[Any, ...]:
    tree: list[Any] = []
    for member in members:
        args = None
        if id(member) in path:
            loops.append(len(leaves))  # the index of a member met again inside itself
        else:
            args = _alias_union_args(member)
        if args is not None and sum(arg is not type(None) for arg in args) > 1:
            start = len(leaves)
            inner = [arg for arg in args if keep_none or arg is not type(None)]
            tree.append(
                (member, _union_tree(inner, keep_none, leaves, ends, path | {id(member)}, loops))
            )
            ends[-1].append((member, start))
            continue
        tree.append(len(leaves))
        leaves.append(member)
        ends.append([])
    return tuple(tree)


def _union_error(tree: tuple[Any, ...], errors: list[Exception]) -> Exception:
    """The error decode raises when no member of the plan's ``tree`` (see _UnionPlan)
    takes a value, ``errors`` being each member's, as each alias's own decode raised
    it: two keys read as one before its last member, else its last member's error."""
    raised = [errors[node] if type(node) is int else _union_error(node[1], errors) for node in tree]
    why = next((e for e in reversed(raised[:-1]) if isinstance(e, _MergedKeys)), None)
    if why is None:
        return raised[-1]
    why.__cause__, why.__suppress_context__ = None, True  # as its `raise from None` set
    return why


def _isinstance(obj: Any, cls: type) -> bool:
    try:
        return isinstance(obj, cls)
    except TypeError:  # e.g. a non-runtime-checkable Protocol
        return False


# isinstance's answer for a parsed JSON value, or a collection decode builds, under an
# abstract collection class, without ABCMeta.__instancecheck__'s frames at the deepest
# point of a decode: more of them while a process has not yet checked that pair.
_JSON_ABC_FITS = {
    (id(kind), id(abstract)): issubclass(kind, abstract)
    for kind in (list, dict, str, int, float, bool, type(None), tuple, set, frozenset)
    for abstract in _ABSTRACT_CONTAINERS
}


def _fits(obj: Any, hint: Any, seen: frozenset[int] = frozenset()) -> bool:
    """Whether ``obj`` and, for a parameterized container, its items match ``hint``.

    Picks between union members of one class (``list[int] | list[str]``);
    a hint it cannot check (``Any``, ``Literal``, a forward reference) fits,
    and so does an ``int`` where ``float`` is declared. ``seen`` holds the ids of
    the aliases ``obj`` is checked under already, with no container in between.
    """
    # Loops, not generator expressions: decode checks this at every nesting level,
    # so a frame fewer here is a frame fewer per level.
    member, hint = hint, _unwrap_alias(hint)
    while True:
        if hint is not member:  # an alias met again here would be checked here forever
            if id(member) in seen:
                raise _reaches_itself(member)
            seen |= {id(member)}
        if typing.get_origin(hint) not in (Union, types.UnionType):
            break
        members = typing.get_args(hint)
        if obj is not None and len(members) == 2 and type(None) in members:
            # Optional[X] fits a value as X does: no frame per nesting level
            member = members[members[0] is type(None)]
            hint = _unwrap_alias(member)
            continue
        if _is_tagged(obj):  # its tag names its member: it is no dict member's own value
            return False
        plan = _union_plan(members, True)  # an alias of a union: its members, no frame more
        for member in members if plan is None else plan[0]:
            if _fits(obj, member, seen):
                return True
        if plan is not None and plan[3] is not None:
            raise _reaches_itself(plan[3])
        return False
    # Each walk of a container's items below is read once during a decode (see _decode_memo).
    if typing.is_typeddict(hint):
        hints = _event_hints(hint)
        if not isinstance(obj, dict) or _is_tagged(obj):
            # a tagged union value names its member: it is no TypedDict's own value
            return False
        memo = _decode_memo.get()
        known = None if memo is None else memo.get((id(obj), id(hint)))
        if known is not None:
            return bool(known[0])
        walked = True
        for key, value in obj.items():
            if not _fits(value, hints.get(key)):
                walked = False
                break
        if memo is not None:
            memo[(id(obj), id(hint))] = (walked, obj, hint)
        return walked
    cls = typing.get_origin(hint) or hint  # _member_class's, hint being unwrapped
    if hint is Any or not isinstance(cls, type):
        return True
    fits = _JSON_ABC_FITS.get((id(type(obj)), id(cls)))
    if fits is None:
        if type(obj) is _Shadow:
            # decode builds a class only from its own hint or a base's subclass tree, so
            # its bases say what its instance is one of, with no code of a metaclass run
            fits = cls in _class_mro(obj.cls)
        else:
            try:
                fits = isinstance(obj, cls)
            except TypeError:  # e.g. a non-runtime-checkable Protocol
                fits = False
    if not fits and not (cls is float and isinstance(obj, int)):
        return False
    args = typing.get_args(hint)  # after the class check: no frames deeper for a mismatch
    if not args:
        return True
    memo = _decode_memo.get()
    known = None if memo is None else memo.get((id(obj), id(hint)))
    if known is not None:
        return bool(known[0])
    walked = True
    if isinstance(obj, dict):
        if len(args) == 2:
            for key, value in obj.items():
                if not (_fits(key, args[0]) and _fits(value, args[1])):
                    walked = False
                    break
    elif isinstance(obj, tuple) and not (len(args) == 2 and args[1] is Ellipsis):
        walked = len(obj) == len(args) and all(map(_fits, obj, args))
    elif isinstance(obj, (list, tuple, set, frozenset)):
        for value in obj:
            if not _fits(value, args[0]):
                walked = False
                break
    if memo is not None:
        memo[(id(obj), id(hint))] = (walked, obj, hint)
    return walked


def _is_tagged(value: Any) -> bool:
    return (
        isinstance(value, dict)
        and set(value) == {_UNION_TAG, "value"}
        and isinstance(value[_UNION_TAG], str)
    )


_subclass_memo: contextvars.ContextVar[dict[tuple[type, str], type | None] | None] = (
    contextvars.ContextVar("_subclass_memo", default=None)
)

# Live classes that still shared a tag after the gc cycle a decode ran for them.
_collected_ties: weakref.WeakSet[type] = weakref.WeakSet()
# Held while a tag's classes are looked up, never during the gc cycle, which may
# run a finalizer that takes a lock a decoding thread holds. Reentrant: a cycle
# Python starts on its own while it is held may run a finalizer that decodes.
_tie_lock = threading.RLock()
# The thread running the cycle a tie needs and the event set when it ends: a
# thread that needs a cycle then waits for it, holding none of the classes.
_collecting: tuple[int, threading.Event] | None = None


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


def _bound_first(matches: list[type]) -> list[type]:
    """Only the class the tag's module binds under its qualname, of several, if it is
    one; never a class ``@dataclass(slots=True)`` replaced by another of them."""
    if len(matches) < 2:
        return matches
    # A method's zero-arg super() cell keeps the replaced class alive on Python < 3.14.
    matches = [match for match in matches if not _replaced_by_slots(match, matches)]
    bound = _bound_class(matches[0])
    return [match for match in matches if match is bound] or matches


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

    During ``deserialize`` the answer, including "no such subclass", is
    memoized per ``(base, tag)`` so a payload repeating a tag walks the tree
    once, not once per value.
    """
    global _collecting
    memo = _subclass_memo.get()
    if memo is not None and (base, tag) in memo:
        return memo[(base, tag)]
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
            f"nested type tag {tag!r} is carried by {len(matches)} subclasses of "
            f"{_hint_tag(base)}: {', '.join(f'{m!r} at 0x{id(m):x}' for m in matches)}; "
            "a tag must name exactly one class"
        )
    found = matches[0] if matches else None
    if found is not None and not _builds_as_event(found):
        raise TypeError(
            f"nested type tag {tag!r} names a subclass of {_hint_tag(base)} that is "
            "neither a dataclass nor marked @event, so it is not built from a payload; "
            "decorate it @dataclass or mark it @event"
        )
    if memo is not None:
        memo[(base, tag)] = found
    return found


# True while decode tells union members apart by the type a value already has
# (see _coerce's union branch): a string then stays a string under int, float and bool.
_strict_scalars: contextvars.ContextVar[bool] = contextvars.ContextVar(
    "_strict_scalars", default=False
)

# During one decode, each union member's dry-run decode of a parsed list or dict (or
# the error it raised), by
# ``(id(value), id(member), strict)``, each Enum call a dry run made (see _enum_call),
# and each _fits walk of a container's items, by
# ``(id(obj), id(hint))``, each kept with the objects it read so that no id is reused
# while it is kept: a union retries its members, and so does each union around it,
# which without these decoded a nest of unions' innermost value twice per level, and
# each level's check walked every level below it again.
_decode_memo: contextvars.ContextVar[dict[tuple[int, ...], tuple[Any, ...]] | None] = (
    contextvars.ContextVar("_decode_memo", default=None)
)

# True while decode reads which member of a union takes a value (see _coerce's union
# branch): it builds no class then, so the memo above keeps no object a class's code got.
_dry_run: contextvars.ContextVar[bool] = contextvars.ContextVar("_dry_run", default=False)


class _Shadow:
    """What a dry run decodes a dataclass value as: its class, and no instance."""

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


class _Raised:
    """An error an Enum's code raised, as ``_decode_memo`` keeps it."""

    __slots__ = ("exc",)

    def __init__(self, exc: Exception) -> None:
        self.exc = exc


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


def _enum_call(hint: Any, value: Any, arg: Any) -> Any:
    """``hint(arg)``, ``arg`` read from the JSON ``value``. Code of ``hint`` (its
    ``_missing_``) may run in it, so what a dry run's call gave (see ``_dry_run``) is
    kept in ``_decode_memo`` for the decode after it, which does not run it again."""
    memo = _decode_memo.get()
    key = (id(value), id(hint), id(type(arg)))  # a string's hint(s) and hint(int(s)) apart
    known = None if memo is None else memo.get(key)
    if known is None:
        try:
            got = hint(arg)
        except (ValueError, TypeError, ArithmeticError) as exc:
            if memo is not None and _dry_run.get():
                memo[key] = (_Raised(exc), value)
            raise
        if memo is not None and _dry_run.get():
            memo[key] = (got, value)
        return got
    got = known[0]
    if type(got) is _Raised:
        raise got.exc.with_traceback(None)
    return got


def _coerce_int(value: Any) -> Any:
    """Decode an ``int`` field's value as modulith 0.13.2 did, except that a
    fractional float stays a float instead of being truncated.

    A string parses as an int, or as a decimal equal to one (``"5.00"``, a
    ``Decimal`` published into the field); anything else raises.
    """
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value) if value.is_integer() else value
    if _strict_scalars.get():
        return value
    if isinstance(value, str):
        try:
            return int(value)
        except ValueError:
            try:
                number: Decimal | None = Decimal(value)
            except ArithmeticError:
                number = None
            # 4300 digits: the limit int() itself puts on a string
            if (
                number is None
                or not number.is_finite()
                or number != number.to_integral_value()
                or number.adjusted() > 4300
            ):
                raise
            return int(number)
    return int(value)  # a list or dict raises TypeError, as in 0.13.2


@functools.lru_cache(maxsize=1024)
def _warn_unknown_subclass_tag(tag: str, base_tag: str) -> None:
    """Log once per tag (while cached) that a value decoded as its base class."""
    logger.warning(
        "nested type tag %r names no imported subclass of %s; decoded as %s. "
        "Import the module defining the subclass in this process to keep its type.",
        tag,
        base_tag,
        base_tag,
    )


class _RefusedValue(TypeError):
    """A value ``serialize`` refuses, because no consumer could decode it.

    ``field`` is filled in by the nearest enclosing field and ``event`` by
    ``serialize``, so the message names both.
    """

    def __init__(
        self, value: str, reason: str, field: str | None = None, event: str | None = None
    ) -> None:
        where = f" in field {field!r}" if field is not None else ""
        where += f" of {event}" if event is not None else ""
        super().__init__(f"cannot JSON-serialize {value}{where}: {reason}")
        self.value = value
        self.reason = reason
        self.field = field
        self.event = event

    def at(self, *, field: str | None = None, event: str | None = None) -> _RefusedValue:
        return _RefusedValue(
            self.value,
            self.reason,
            self.field if self.field is not None else field,
            self.event if self.event is not None else event,
        )


def _hint_name(hint: Any) -> str:
    return hint.__qualname__ if isinstance(hint, type) else repr(hint)


def _check_decodes(obj: Any, encoded: Any, hint: Any) -> None:
    """Refuse ``obj`` when the decode of ``hint`` rejects ``encoded``, its JSON form."""
    token = _decode_memo.set({})
    dry = _dry_run.set(False) if _dry_run.get() else None
    try:
        _coerce(encoded, hint)
    except RecursionError:
        raise  # no refusal: a consumer at this stack depth runs out of stack too
    except Exception as exc:  # whatever else the decode raises, the refusal is a TypeError
        raise _RefusedValue(
            f"{type(obj).__qualname__} {obj!r}",
            f"no consumer could decode it as {_hint_name(hint)} ({exc})",
        ) from None
    finally:
        if dry is not None:
            _dry_run.reset(dry)
        _decode_memo.reset(token)


def _check_buildable(obj: Any, hint: type) -> None:
    """Refuse ``obj``, a subclass instance under its dataclass ``hint``, when decode
    would refuse to build its class from the subclass tag: in every container, as
    one that keeps what it cannot decode as parsed JSON would keep the tag wrapper."""
    if not _builds_as_event(type(obj)):
        raise _RefusedValue(
            type(obj).__qualname__,
            f"it is a subclass of {hint.__qualname__} that is neither a dataclass nor marked "
            "@event, so no consumer builds it from a payload; decorate it @dataclass or mark "
            "it @event",
        )


def _encode_field(
    name: str, value: Any, hint: Any, tag_unions: bool = True, checked: bool | None = True
) -> Any:
    try:
        return _to_jsonable_typed(value, hint, tag_unions, checked)
    except _RefusedValue as exc:
        if exc.field is not None:
            raise
        raise exc.at(field=name) from None


def _alias_holds(member: Any, obj: Any) -> bool:
    """Whether ``member`` is an alias of a union, one of whose members' classes ``obj`` has."""
    plan = _union_plan((member,), False)
    classes = [] if plan is None else map(_member_class, plan[0])
    return any(cls is not None and _isinstance(obj, cls) for cls in classes)


def _names_member(obj: Any, member: Any, classes: list[tuple[Any, type | None]]) -> bool:
    """Whether ``obj`` carries the tag of its union ``member`` in an abstract collection
    too: a dataclass, or a dict where another of the ``classes`` is a dataclass, since
    another member could take its bare fields."""
    cls = _member_class(member)
    return (
        cls is not None
        and _isinstance(obj, cls)
        and (
            dataclasses.is_dataclass(cls)
            or (isinstance(obj, dict) and any(dataclasses.is_dataclass(c) for _, c in classes))
        )
    )


def _to_jsonable_typed(
    obj: Any,
    hint: Any,
    tag_unions: bool = True,
    checked: bool | None = True,
    seen: frozenset[int] = frozenset(),
) -> Any:
    """Encode values using their annotations where JSON loses type identity.

    ``seen`` holds the ids of the aliases of unions ``obj`` is read under already,
    with no container in between.

    Union members and subclass instances in a field declared as their base
    class are wrapped as ``{_UNION_TAG: <tag>, "value": ...}``. Inside an
    abstract collection (``tag_unions`` false) only the union values
    ``_names_member`` names carry a tag, and the others are the bytes modulith
    0.13.2 wrote there. Where decode raises on a value it
    cannot rebuild (``checked`` true), a value of another type than its
    annotation that decode would reject (``"abc"`` in an ``int`` field, a
    non-member in an Enum field, a dataclass whose fields its declared
    dataclass does not take) raises ``TypeError`` here instead. Inside a
    ``TypedDict`` or an abstract collection that may hold a dataclass
    (``checked`` false), decode reads the value by its annotations but
    delivers one it cannot rebuild as parsed JSON, so only two dict keys its
    key type reads as one are refused. Under ``Any`` or no annotation, and in
    a dict under a class that is neither a dataclass nor a ``TypedDict``
    (``checked`` None), decode reads nothing by annotation.
    """
    if type(obj) is hint:  # what every branch below returns for it
        if hint in _JSON_SCALARS:
            return obj
        # The last branch's case, which none before it matches for its own class.
        if hasattr(hint, "__dataclass_fields__") and not isinstance(obj, (dict, type)):
            return _dataclass_to_jsonable(obj, tag_unions, checked)
    elif type(hint) is type and hint in _SUBCLASSED_PLAIN and isinstance(obj, hint):
        # What the branches below return for a subclass's instance (a bool in an int
        # field, a str Enum member in a str one, a datetime in a date one).
        if not hasattr(type(obj), "__dataclass_fields__"):
            if hint in _JSON_SCALARS:
                return obj
            # _to_jsonable's form: no class is a JSON scalar and one of these at once
            if hint is date or hint is datetime:
                return obj.isoformat()  # type: ignore[attr-defined]
            return str(obj)
    elif hint is float and type(obj) is int and (not checked or -_FLOAT_INT <= obj <= _FLOAT_INT):
        return obj  # decode's float() of it cannot overflow
    hint = _unwrap_alias(hint)
    if hint is None or hint is Any or hint is object:
        checked = None  # decode hands a value with no type over as parsed JSON
        if hint is not None and isinstance(obj, dict):  # 0.13.2's bytes: values by own type
            return _sortable(
                {
                    key if type(key) is str else _encode_dict_key(key): (
                        value
                        if id(type(value)) in _AS_IS
                        else _encode_field(key, value, None, tag_unions, checked)
                    )
                    for key, value in obj.items()
                },
                obj,
            )
        hint = None
    origin = typing.get_origin(hint)
    union = hint  # the union decode is checked against
    while origin is Union or origin is types.UnionType:
        members = [member for member in typing.get_args(hint) if member is not type(None)]
        if len(members) > 1:
            classes = [(candidate, _member_class(candidate)) for candidate in members]
            same = [m for m, cls in classes if cls is type(obj)]
            if len(same) > 1:  # e.g. list[int] | list[str]: tell them apart by elements
                same = [m for m in same if _fits(obj, m)] or same
            member = (
                next(iter(same), None)
                or next(
                    (
                        m
                        for m, cls in classes
                        if cls is not None
                        and dataclasses.is_dataclass(cls)
                        and isinstance(obj, cls)
                    ),
                    None,
                )
                or next(
                    (m for m, cls in classes if cls is not None and _isinstance(obj, cls)), None
                )
                or next((m for m in members if _alias_holds(m, obj)), None)
                or members[0]
            )
            if not tag_unions and not _names_member(obj, member, classes):
                # untagged: decode tries every member, so check them all
                inner = member
                if not isinstance(member, type):
                    if id(member) in seen:
                        raise _reaches_itself(member)
                    inner = _unwrap_alias(member)
                if inner is not member and typing.get_origin(inner) in (Union, types.UnionType):
                    args = typing.get_args(inner)  # distinct, so None is one at most
                    if len(args) > 2 or type(None) not in args:
                        # an alias of a union: its member is picked here, no frame per alias
                        hint, seen = inner, seen | {id(member)}
                        origin = typing.get_origin(hint)
                        continue
                encoded = (
                    # the call's first branch, a frame fewer per nesting level
                    _dataclass_to_jsonable(obj, tag_unions, checked and False)
                    if type(obj) is member
                    and hasattr(member, "__dataclass_fields__")
                    and not isinstance(obj, (dict, type))
                    else _to_jsonable_typed(
                        obj,
                        member,
                        tag_unions,
                        checked and False,
                        seen if inner is member else seen | {id(member)},
                    )
                )
                if checked:
                    _check_decodes(obj, encoded, union)
                return encoded
            if member is members[0] and (classes[0][1] is None or classes[0][1] is types.UnionType):
                # no member's class took it: an alias of a union, say, it must not reach again
                if id(member) in seen:
                    raise _reaches_itself(member)
                return {
                    _UNION_TAG: _hint_tag(member),
                    "value": _to_jsonable_typed(
                        obj, member, tag_unions, checked, seen | {id(member)}
                    ),
                }
            return {
                _UNION_TAG: _hint_tag(member),
                "value": _to_jsonable_typed(obj, member, tag_unions, checked),
            }
        if members:
            member = _unwrap_alias(members[0])
            # Optional[int] and Optional[float] deliver what they cannot parse (see _coerce)
            checked = checked and member not in (int, float)
            origin = typing.get_origin(member)
            if origin is Union or origin is types.UnionType:
                if id(members[0]) in seen:  # read again with no container in between
                    raise _reaches_itself(members[0])
                # an Optional of an alias of a union encodes as that union, no frame more
                hint = union = member
                seen |= {id(members[0])}
                continue
            if origin is None:
                return _to_jsonable_typed(obj, members[0], tag_unions, checked)
            # Optional[list[X]] encodes as list[X] below, no frame per nesting level
            hint = member
        break
    if origin in _ABSTRACT_CONTAINERS:
        origin = _ABSTRACT_CONTAINERS[origin]
        tag_unions = False
        # decode keeps the parsed JSON of one that may hold a dataclass, and raises otherwise
        checked = checked and not _may_hold_dataclass(hint)
    if origin in (list, set, frozenset, tuple) and isinstance(obj, (list, tuple, set, frozenset)):
        args = typing.get_args(hint)
        if origin is tuple and args and not (len(args) == 2 and args[1] is Ellipsis):
            return [
                _to_jsonable_typed(value, args[i] if i < len(args) else None, tag_unions, checked)
                for i, value in enumerate(obj)
            ]
        item_hint = args[0] if args else None
        as_is, plain, encode, fields = _exact_encoding(item_hint, tag_unions, checked)
        return [
            value
            if id(type(value)) in as_is
            else encode(value)
            if type(value) is plain
            else _dataclass_to_jsonable(value, tag_unions, checked)
            if type(value) is fields
            else _to_jsonable_typed(value, item_hint, tag_unions, checked)
            for value in obj
        ]
    if origin is dict and isinstance(obj, dict) and len(typing.get_args(hint)) == 2:
        key_hint, value_hint = typing.get_args(hint)
        key_type = _unwrap_alias(key_hint)
        # A key of the key type's own class decodes as itself; a union key as the
        # first member that parses its string, which may be another key's.
        union_key = typing.get_origin(key_type) in (Union, types.UnionType)
        reread = checked is not None and key_type is not Any and key_type is not object
        as_is, plain, encode, fields = _exact_encoding(value_hint, tag_unions, checked)
        encoded = {}
        decoded: dict[Any, Any] = {}
        all_str = True  # then no two keys are written as one and they sort together
        for key, value in obj.items():
            if type(key) is str:
                wire_key = key
            else:
                wire_key, all_str = _encode_dict_key(key), False
            if reread and (union_key or type(key) is not key_type):
                # json.dumps writes the key as a string, which decode parses by key_hint
                (text,) = json.loads(json.dumps({wire_key: None}))
                try:
                    decoded[key] = _coerce_key(text, key_hint)
                except Exception as exc:
                    if checked:  # else decode keeps the parsed JSON of a key it cannot read
                        raise _RefusedValue(
                            f"dict key {key!r}",
                            f"no consumer could decode it as {_hint_name(key_hint)} ({exc})",
                        ) from None
            encoded[wire_key] = (
                value
                if id(type(value)) in as_is
                else encode(value)
                if type(value) is plain
                else _dataclass_to_jsonable(value, tag_unions, checked)
                if type(value) is fields
                else _to_jsonable_typed(value, value_hint, tag_unions, checked)
            )
        if not all_str:  # first: two keys JSON writes as one lose an entry anywhere
            _sortable(encoded, obj)
        merged = _merged_keys(obj, lambda key: decoded.get(key, key)) if decoded else None
        if merged is not None:
            first, second, one = merged
            # an abstract collection or a TypedDict keeps the parsed JSON (_keep_json)
            outcome = (
                "and, unable to keep both entries, refuse the event"
                if checked and tag_unions
                else "and so deliver it undecoded, as parsed JSON"
            )
            raise _RefusedValue(
                f"dict keys {first!r} and {second!r}",
                f"a consumer would decode both as {one!r} {outcome}",
            )
        return encoded
    if isinstance(hint, type) and isinstance(obj, dict):
        # Decode builds a dataclass from the dict and rejects it in a field it
        # parses (an int, a UUID, an Enum); any other class gets it as parsed JSON.
        is_dataclass = dataclasses.is_dataclass(hint)
        rebuilt = checked and (is_dataclass or hint in _DECODE_MAY_REJECT or issubclass(hint, Enum))
        hints = _event_hints(hint)
        # A TypedDict's values decode by its annotations, kept as parsed JSON on failure.
        read = rebuilt if is_dataclass or typing.is_typeddict(hint) else None
        encoded = {}
        all_str = True  # then no two keys are written as one and they sort together
        for key, value in obj.items():  # a loop: no frame per nesting level
            if type(key) is str:
                wire_key = key
            else:
                wire_key, all_str = _encode_dict_key(key), False
            try:  # _encode_field's work, one frame fewer per nesting level
                encoded[wire_key] = _to_jsonable_typed(value, hints.get(key), tag_unions, read)
            except _RefusedValue as exc:
                if exc.field is not None:
                    raise
                raise exc.at(field=key) from None
        if not all_str:
            _sortable(encoded, obj)
        if rebuilt:
            _check_decodes(obj, encoded, hint)
        return encoded
    if (
        dataclasses.is_dataclass(hint)
        and isinstance(hint, type)
        and type(obj) is not hint
        and isinstance(obj, hint)
    ):
        if hint not in type(obj).__mro__:
            raise _RefusedValue(
                type(obj).__qualname__,
                f"it is only a virtual subclass of {hint.__qualname__} (an ABC registration "
                "or an __instancecheck__ override), so a decoder could never find its class; "
                "make it inherit from the declared type or declare a Union that names it",
            )
        _check_buildable(obj, hint)
        return {
            _UNION_TAG: _hint_tag(type(obj)),
            "value": _to_jsonable_typed(obj, type(obj), tag_unions, checked),
        }
    if (
        isinstance(hint, type)
        and hint is not object
        and not dataclasses.is_dataclass(hint)
        and hint in type(obj).__mro__
        and dataclasses.is_dataclass(obj)
        and _builds_as_event(type(obj))
    ):
        # A dataclass under a non-dataclass declared class it inherits (an ABC,
        # a plain base): only its subclass tag tells decode which class to build.
        # One decode would not build goes untagged, as 0.13.2 sent it: a dict.
        return {
            _UNION_TAG: _hint_tag(type(obj)),
            "value": _to_jsonable_typed(obj, type(obj), tag_unions, checked),
        }
    if (
        checked
        and type(obj) is not hint
        and isinstance(hint, type)
        and (hint in _DECODE_MAY_REJECT or issubclass(hint, Enum) or dataclasses.is_dataclass(hint))
        and not _isinstance(obj, hint)
    ):
        encoded = (
            _to_jsonable_typed(obj, type(obj), tag_unions, checked)
            if dataclasses.is_dataclass(obj)
            else _to_jsonable(obj)
        )
        _check_decodes(obj, encoded, hint)
        return encoded
    if dataclasses.is_dataclass(obj) and not isinstance(obj, type):
        return _dataclass_to_jsonable(obj, tag_unions, checked)
    return _to_jsonable(obj)


def _plain_class(hint: Any) -> tuple[type | None, bool]:
    """The class whose exact instances every branch of ``_to_jsonable_typed``
    hands to ``_to_jsonable`` under ``hint``, and whether it does so for
    ``None`` too: a class that is no dataclass, ``dict``, metaclass, alias or
    ``object``, or ``Optional[X]`` of one (a union of more members tags even
    ``None``); else ``(None, False)``."""
    try:
        nullable = False
        if typing.get_origin(hint) in (Union, types.UnionType):
            members = [member for member in typing.get_args(hint) if member is not type(None)]
            if len(members) != 1:
                return None, False
            hint, nullable = members[0], True
        if (
            isinstance(hint, type)
            and hint is not object
            and not issubclass(hint, (dict, type))
            and not hasattr(hint, "__dataclass_fields__")
            and _unwrap_alias(hint) is hint
        ):
            return hint, nullable
    except RecursionError:
        raise
    except Exception:  # a hint no check reads: the full walk decides
        pass
    return None, False


_NO_IDS: frozenset[int] = frozenset()
_NONE_IDS = frozenset({id(type(None))})


def _enum_to_jsonable(obj: Any) -> Any:
    return _to_jsonable(obj.value)


# What _to_jsonable returns for an exact instance of these classes, one call fewer.
_PLAIN_ENCODERS: dict[type, Callable[[Any], Any]] = {
    UUID: str,
    Decimal: str,
    datetime: datetime.isoformat,
    date: date.isoformat,
}

_ExactEncoding = tuple[frozenset[int], type | None, Callable[[Any], Any], type | None]


def _exact_encoding(hint: Any, tag_unions: bool, checked: bool | None) -> _ExactEncoding:
    """What ``_to_jsonable_typed`` does under ``hint`` with an exact instance of a
    class, without its calls: the ``id``\\ s of the classes it returns as they are,
    the class it hands to ``encode`` (``_to_jsonable``'s work for it, or the list
    branch's for a ``list`` under a list-like container), and the dataclass it
    encodes field by field (``None`` for neither). An untagged union of JSON scalars
    returns each as itself, which decode takes back (see ``_strict_scalars``)."""
    try:
        known = _BUILTIN_ENCODINGS.get(hint)
    except RecursionError:
        raise
    except Exception:  # a hint with no hash
        known = None
    if known is not None:
        return known
    plain, nullable = _plain_class(hint)
    none = _NONE_IDS if nullable else _NO_IDS
    if plain is not None:
        if plain in _JSON_SCALARS:  # a bool under any of them is as it is too
            return none | {id(plain), id(bool)}, None, _to_jsonable, None
        encode = _PLAIN_ENCODERS.get(plain, _to_jsonable)
        if issubclass(plain, Enum) and not issubclass(
            plain, (int, float, str, date, UUID, Decimal)
        ):
            encode = _enum_to_jsonable  # _to_jsonable returns a member of those as it is
        return none, plain, encode, None
    try:
        members = [hint]
        if typing.get_origin(hint) in (Union, types.UnionType):
            args = typing.get_args(hint)
            members = [member for member in args if member is not type(None)]
            if len(members) < len(args):
                none = _NONE_IDS
        if not tag_unions and len(members) > 1 and all(m in _JSON_SCALARS for m in members):
            return none | {id(member) for member in members}, None, _to_jsonable, None
        (member,) = members
        if _unwrap_alias(member) is not member:
            return _NO_IDS, None, _to_jsonable, None
        if (
            isinstance(member, type)
            and hasattr(member, "__dataclass_fields__")
            and not issubclass(member, (dict, type))
        ):
            return none, None, _to_jsonable, member
        origin, args = typing.get_origin(member), typing.get_args(member)
        if origin in _ABSTRACT_CONTAINERS:
            origin, tag_unions = _ABSTRACT_CONTAINERS[origin], False
            checked = checked and not _may_hold_dataclass(member)
        if origin in (list, set, frozenset, tuple) and args:
            if origin is not tuple or (len(args) == 2 and args[1] is Ellipsis):
                plan = _exact_encoding(args[0], tag_unions, checked)
                items = functools.partial(_encode_items, args[0], tag_unions, checked, plan)
                return none, list, items, None
            if origin is tuple:
                return (
                    none,
                    tuple,
                    functools.partial(_encode_fixed_tuple, args, tag_unions, checked),
                    None,
                )
        if typing.is_typeddict(member):
            read = None if checked is None else False  # the dict branch's for a TypedDict
            return (
                none,
                dict,
                functools.partial(_typeddict_to_jsonable, member, tag_unions, read),
                None,
            )
    except RecursionError:
        raise
    except Exception:  # a hint no check reads, or a union of several: the full walk decides
        pass
    return _NO_IDS, None, _to_jsonable, None


def _encode_items(
    hint: Any, tag_unions: bool, checked: bool | None, plan: _ExactEncoding, obj: Any
) -> list[Any]:
    """The list branch of ``_to_jsonable_typed`` for the items of ``obj`` under ``hint``,
    ``plan`` being ``_exact_encoding``'s for ``hint``."""
    as_is, plain, encode, fields = plan
    return [
        value
        if id(type(value)) in as_is
        else encode(value)
        if type(value) is plain
        else _dataclass_to_jsonable(value, tag_unions, checked)
        if type(value) is fields
        else _to_jsonable_typed(value, hint, tag_unions, checked)
        for value in obj
    ]


def _encode_fixed_tuple(
    args: tuple[Any, ...], tag_unions: bool, checked: bool | None, obj: Any
) -> list[Any]:
    """The list branch of ``_to_jsonable_typed`` for a tuple under the fixed ``tuple[args]``."""
    return [
        _to_jsonable_typed(value, args[i] if i < len(args) else None, tag_unions, checked)
        for i, value in enumerate(obj)
    ]


def _typeddict_to_jsonable(
    hint: Any, tag_unions: bool, read: bool | None, obj: dict[Any, Any]
) -> dict[Any, Any]:
    """The dict branch of ``_to_jsonable_typed`` for a dict under the ``TypedDict`` ``hint``,
    apart from it so that the branch costs no frame more per nesting level."""
    hints = _event_hints(hint)
    encoded = {}
    all_str = True
    for key, value in obj.items():
        if type(key) is str:
            wire_key = key
        else:
            wire_key, all_str = _encode_dict_key(key), False
        try:
            encoded[wire_key] = _to_jsonable_typed(value, hints.get(key), tag_unions, read)
        except _RefusedValue as exc:
            if exc.field is not None:
                raise
            raise exc.at(field=key) from None
    if not all_str:
        _sortable(encoded, obj)
    return encoded


_BUILTIN_ENCODINGS: dict[Any, _ExactEncoding] = {}
_BUILTIN_ENCODINGS.update(
    (hint, _exact_encoding(hint, True, True))
    for cls in (str, int, float, bool, UUID, Decimal, datetime, date)
    for hint in (cls, cls | None)  # typing.Optional[cls] is an equal key
)
# With no type to read, a JSON scalar or None stays as it is and a list is _to_jsonable's.
_BUILTIN_ENCODINGS.update(
    (hint, (_AS_IS, list, _to_jsonable, None)) for hint in (None, Any, object)
)


def _encode_plan(obj: Any) -> tuple[tuple[str, Any, type | None, bool], ...]:
    """Each stored field of the dataclass instance ``obj``: its name, its hint
    and the hint's ``_plain_class``, kept on its class once the class's hints
    are (see ``_safe_type_hints``)."""
    cls = type(obj)
    hints = _safe_type_hints(cls)
    plan = tuple(
        (field.name, hints.get(field.name), *_plain_class(hints.get(field.name)))
        for field in _stored_fields(obj)
    )
    if cls.__dict__.get(_HINTS_ATTR) is hints:
        with contextlib.suppress(Exception):
            type.__setattr__(cls, _PLAN_ATTR, plan)
    return plan


def _dataclass_to_jsonable(obj: Any, tag_unions: bool, checked: bool | None) -> Any:
    """The fields of the dataclass instance ``obj``, each encoded by its annotation."""
    encoded = {}
    for name, hint, plain, nullable in type(obj).__dict__.get(_PLAN_ATTR) or _encode_plan(obj):
        value = getattr(obj, name)
        # What _to_jsonable_typed gives a scalar or plain value, without its calls.
        if type(value) is hint and hint in _JSON_SCALARS:
            encoded[name] = value
            continue
        try:  # _encode_field's work, one frame fewer per nesting level
            encoded[name] = (
                (value if plain in _JSON_SCALARS or value is None else _to_jsonable(value))
                if type(value) is plain or (nullable and value is None)
                else _to_jsonable_typed(value, hint, tag_unions, checked)
            )
        except _RefusedValue as exc:
            if exc.field is not None:
                raise
            raise exc.at(field=name) from None
    return encoded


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


# type's own descriptors: reading a class through them runs none of its code
_class_dict = type.__dict__["__dict__"].__get__
_class_mro = type.__dict__["__mro__"].__get__
_class_module = type.__dict__["__module__"].__get__
_class_qualname = type.__dict__["__qualname__"].__get__
_module_dict = vars(types.ModuleType)["__dict__"].__get__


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


def _builds_as_event(cls: type) -> bool:
    """Whether ``@dataclass`` processed ``cls`` itself or ``@event`` marks it,
    itself or through a base: the classes decode builds from a payload."""
    return "__dataclass_fields__" in _class_dict(cls) or any(
        _class_dict(klass).get("__modulith_event__") is True for klass in _class_mro(cls)
    )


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
            raise TypeError(f"event type {fqcn!r} names a {type(obj).__name__}, not a class")
        return obj
    raise ImportError(f"could not resolve event type {fqcn!r}")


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
            f"event type {event_type!r} is in the standard library, which defines no "
            "event, or in an application package named like a standard-library module, "
            "which must be listed in allowed_event_types=[...]"
        )
    cls = _resolve_class(event_type)
    # No code of the class (a metaclass __getattr__ or __getattribute__, which
    # inspect.getattr_static still runs) runs before the decision.
    name = f"{_class_module(cls)}.{_class_qualname(cls)}"
    if name.split(".", 1)[0] in sys.stdlib_module_names:
        raise TypeError(
            f"event type {event_type!r} names {name}, which "
            "is in the standard library, which defines no event; pass "
            "allowed_event_types=[...] to name the events to decode"
        )
    if not _builds_as_event(cls):
        raise TypeError(
            f"event type {event_type!r} names {name}, which "
            "is neither a dataclass nor marked @event, so it is no event; mark it @event "
            "or pass allowed_event_types=[...] to name the events to decode"
        )
    return cls


def _event_type_name(event_type: str | type) -> str:
    """Normalize a class or fully-qualified name to the stored event_type."""
    if isinstance(event_type, str):
        return event_type
    return f"{event_type.__module__}.{event_type.__qualname__}"


# Resolved hints live on the class or function itself, so they go with it: a
# module-level cache, even a weak-keyed one, keeps alive a class its own hints
# refer to (a dataclass with a field of its own type).
_HINTS_ATTR = "__modulith_type_hints__"
_PLAN_ATTR = "__modulith_encode_plan__"


def _safe_type_hints(obj: Any) -> dict[str, Any]:
    """Resolve type hints without one bad annotation blocking all the rest.

    ``typing.get_type_hints`` resolves EVERY annotation eagerly, so a single
    ``TYPE_CHECKING``-only forward reference (a name importable only for the
    type checker) raises ``NameError`` and would block reconstruction of the
    whole event — even when the offending field's value needs no coercion. When
    the eager pass fails, fall back to resolving each annotation on its own
    (the same eval-against-module-globals mechanism ``get_type_hints`` uses);
    names that don't resolve simply yield no coercion for that field.

    Hints that all resolve are cached on the class or function itself (read
    from its own ``__dict__``, so a subclass never sees its base's), and the
    returned dict is then shared, so callers must not change it. A fallback
    result is not cached, so a name defined later still resolves on the next
    call. Running out of stack is no annotation that fails to resolve: it
    raises ``RecursionError``, where a field read with no hint would decode as
    its stored JSON.
    """
    cached: dict[str, Any] | None = getattr(obj, "__dict__", {}).get(_HINTS_ATTR)
    if cached is not None:
        return cached
    try:
        resolved = typing.get_type_hints(obj)
    except RecursionError:
        raise
    except Exception:
        pass
    else:
        complete = {name: hint for name, hint in resolved.items() if name != "return"}
        with contextlib.suppress(Exception):  # a built-in takes no attribute: no cache
            if isinstance(obj, type):  # past a metaclass __setattr__ (an Enum's)
                type.__setattr__(obj, _HINTS_ATTR, complete)
            else:
                setattr(obj, _HINTS_ATTR, complete)
        return complete
    if sys.version_info >= (3, 14):
        # Under deferred annotations a class has no ``__annotations__`` entry
        # in its dict, so the per-annotation fallback below finds nothing;
        # FORWARDREF turns each unresolvable name into a ForwardRef (which
        # ``_coerce`` leaves alone) and keeps the rest.
        try:
            partial = typing.get_type_hints(obj, format=annotationlib.Format.FORWARDREF)
        except RecursionError:
            raise
        except Exception:
            pass
        else:
            return {name: hint for name, hint in partial.items() if name != "return"}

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

    hints: dict[str, Any] = {}
    for raw_annotations, globalns in sources:
        for name, annotation in raw_annotations.items():
            if name == "return":
                continue
            if not isinstance(annotation, str):
                hints[name] = annotation
                continue
            try:
                hints[name] = eval(annotation, dict(globalns))
            except RecursionError:
                raise
            except Exception:
                hints[name] = None  # unresolvable → leave this field uncoerced
    return hints


def _event_hints(cls: type) -> dict[str, Any]:
    """Field hints for an event class, shared by encoding and decoding.

    A non-dataclass event also takes its ``__init__`` parameter annotations,
    which win over the class-level ones when resolvable. Encoding and decoding
    must read the same hints, or a value is written in one shape and read in
    another.
    """
    hints = _safe_type_hints(cls)
    if not dataclasses.is_dataclass(cls):
        # cls is a plain `type` here, so __init__ access is sound; mypy's
        # instance-__init__ caveat doesn't apply to resolving annotations.
        init = cls.__init__  # type: ignore[misc]
        if not isinstance(init, types.WrapperDescriptorType):  # dict's or object's has none
            hints = hints | {
                key: hint for key, hint in _safe_type_hints(init).items() if hint is not None
            }
    return hints


def _coerce_key(key: Any, hint: Any, seen: frozenset[int] = frozenset()) -> Any:
    """Decode a dict key: ``json.dumps`` wrote int, float and bool keys as strings.

    Keys carry no union tag, so a union key takes the first member that
    decodes it. ``json.dumps`` writes a ``None`` key as ``"null"``, which
    decodes back to ``None`` when the key type is optional and no other
    member takes it (an ``Optional[str]`` key keeps the string ``"null"``).
    A key no member decodes stays the string, as modulith 0.13.2 delivered it.
    ``seen`` holds the ids of the aliases of unions ``key`` is read under already.
    """
    alias, hint = hint, _unwrap_alias(hint)
    if typing.get_origin(hint) in (Union, types.UnionType):
        if hint is not alias:
            if id(alias) in seen:
                raise _reaches_itself(alias)
            seen |= {id(alias)}
        args = typing.get_args(hint)
        members = [m for m in args if m is not type(None)]
        for member in members:
            try:
                return _coerce_key(key, member, seen)
            except (ValueError, TypeError, ArithmeticError):  # Decimal: InvalidOperation
                continue
        return None if key == "null" and len(members) < len(args) else key
    if hint is bool:
        return {"true": True, "false": False}.get(key, key)
    if hint is int:
        return int(key)
    if hint is float:
        return float(key)
    if isinstance(hint, type) and issubclass(hint, Enum) and isinstance(key, str):
        values = [member.value for member in hint]
        if values and type(values[0]) is int:
            return _enum_call(hint, key, int(key))
    return _coerce(key, hint)


class _MergedKeys(ValueError):
    """Two keys of a stored dict that its key type decodes as one key."""


def _keep_json(value: Any, hint: Any, exc: Exception) -> Any:
    """``value``, the parsed JSON ``hint`` did not decode, logged once per ``hint``.

    An abstract collection that may hold a dataclass (see
    ``_may_hold_dataclass``), or a ``TypedDict``, value that does not decode by its
    annotations (a row 0.13.2 wrote with a subclass's fields, or with a field
    the consumer's class lacks) still reaches the listener as 0.13.2 handed it
    over, with one WARNING per annotation; any other abstract collection only
    when two keys read as one are why.
    """
    where = repr(hint)
    if where not in _kept_json_warned:
        _kept_json_warned.add(where)
        logger.warning(
            "a %s value did not decode by its annotations (%s: %s), so the listener "
            "gets it as parsed JSON, as modulith 0.13.2 delivered it",
            where,
            type(exc).__name__,
            exc,
        )
    return value


def _refuse_merged_keys(value: dict[Any, Any], key_hint: Any) -> None:
    """Raise when ``key_hint`` decodes two of ``value``'s keys as one."""
    merged = _merged_keys(value, lambda key: _coerce_key(key, key_hint))
    if merged is not None:
        first, second, one = merged
        raise _MergedKeys(
            f"dict keys {first!r} and {second!r} both decode as {one!r} under "
            f"{_hint_name(key_hint)}; refusing to drop one entry"
        )


# A date part ``fromisoformat`` takes, its one-character separator (any, a newline
# included), then hour 24.
_HOUR_24 = re.compile(
    r"(?:[0-9]{4}-[0-9]{2}-[0-9]{2}|[0-9]{8}|[0-9]{4}-?W[0-9]{2}(?:-?[0-9])?).24", re.DOTALL
)


def _datetime_from_iso(value: Any) -> datetime:
    """``datetime.fromisoformat``, refusing hour 24 on every Python version.

    Python 3.14 reads ``"2024-05-06T24:00"`` as the next midnight and earlier
    versions refuse it, so producers and consumers on different versions would
    disagree; the outbox reads its own timestamps the same way.
    """
    result = datetime.fromisoformat(value)
    if not (result.hour or result.minute or result.second or result.microsecond) and (
        _HOUR_24.match(value)
    ):
        raise ValueError(f"hour 24 in {value!r} is no time of day")
    return result


def _coerce(value: Any, hint: Any, seen: frozenset[int] = frozenset()) -> Any:
    """Coerce a JSON-decoded value back to its declared field type.

    Driven by the event class's annotations: a field typed ``Decimal``
    parses the stored string back into a ``Decimal``, a ``datetime`` field
    parses the ISO string, etc. A tagged union value decodes as its tagged
    member, an untagged one as the first member it decodes to with no string
    parsed into a number or ``bool``, else the first member that decodes it,
    built once: what that member's own code refuses is the value's error. A
    value no member decodes raises. Unknown or plain types pass through.
    ``seen`` holds the ids of the unions an alias gave that ``value`` is read
    under already, with no container in between.
    """
    if value is None or hint is None:
        return value

    hint = _unwrap_alias(hint)
    if hint is Any or hint is object:
        return value
    origin = typing.get_origin(hint)
    while origin is Union or origin is types.UnionType:
        members = [a for a in typing.get_args(hint) if a is not type(None)]
        single = _unwrap_alias(members[0]) if len(members) == 1 else int
        if single in (int, float) or (
            _is_tagged(value)
            # serialize tags a value under an Optional of an alias of a union with the
            # member of that union holding it, read below; any other tag is the lone member's
            and (
                typing.get_origin(single) not in (Union, types.UnionType)
                or value[_UNION_TAG] == _hint_tag(members[0])
            )
        ):
            break
        # Optional[X] decodes exactly like X: read as X below, no frame per nesting level,
        # and an Optional of an alias of a union as that union, in this loop
        hint = single
        if hint is Any or hint is object:
            return value
        origin = typing.get_origin(hint)
        if origin is Union or origin is types.UnionType:
            if id(hint) in seen:  # read again with no container in between
                raise _reaches_itself(members[0])
            seen |= {id(hint)}
    if origin is Union or origin is types.UnionType:  # members are this union's
        first = second = members
        if _is_tagged(value):
            tag = value[_UNION_TAG]
            tagged_member = None
            for member in members:  # a loop: no frame more per nesting level
                if _hint_tag(member) == tag:
                    tagged_member = member
                    break
            plan = _union_plan(members, False) if tagged_member is None else None
            if plan is not None:
                # an abstract collection's item names its member of an alias among these
                members = plan[0]
                for member in members:
                    if _hint_tag(member) == tag:
                        tagged_member = member
                        break
            if tagged_member is not None:
                cls = _member_class(tagged_member)
                siblings = [
                    m
                    for m in members
                    if m is not tagged_member and cls is not None and _member_class(m) is cls
                ]
                if not siblings:
                    return _coerce(value["value"], tagged_member)
                # 0.13.2 tagged the first member of one class, so a list[str] value
                # may carry list[int]: take the member its items have, else the tagged one.
                value, first, second = value["value"], [tagged_member, *siblings], [tagged_member]
            else:
                # A subclass of a class member: that member's branch reconstructs
                # it and any failure propagates, never a raw tagged dict.
                classes = [m for m in members if isinstance(m, type) and m is not object]
                owner = next((c for c in classes if _subclass_for_tag(c, tag) is not None), None)
                bases = [c for c in classes if dataclasses.is_dataclass(c)]
                if owner is None and len(bases) == 1:
                    owner = bases[0]
                if owner is None:
                    raise ValueError(f"union type tag {tag!r} names no member of {hint!r}")
                return _coerce(value, owner)
        elif len(members) == 1:  # Optional[int] or Optional[float], read as int or float
            # except a string int() or float() cannot parse, which is never
            # version skew: 0.13.2 delivered it unchanged
            try:
                return _coerce(value, members[0])
            except (ValueError, TypeError):
                return value
        # An untagged value (stored before union tags) takes the first member
        # it decodes to with no string parsed into a number or bool, so
        # int | str keeps "7" a string; else, as in 0.13.2, the first member
        # that decodes it. A value no member decodes raises, never reaching
        # the listener raw: two keys read as one when they are why, which an
        # abstract collection keeps as parsed JSON (see _keep_json). A member's
        # decode of a list or dict is read once (see _decode_memo), by a dry run
        # that builds no class (see _dry_run); only the member it picks is then
        # decoded for real, so no class's code gets an object another attempt
        # built or a value another attempt handed a class's code.
        memo = _decode_memo.get() if type(value) is list or type(value) is dict else None
        real = memo is not None and not _dry_run.get()
        strict = _strict_scalars.get()
        why: _MergedKeys | None = None
        known: tuple[Any, ...] | None = None
        # An alias of a union among the members reads as its own members, picked and
        # refused as that alias's own decode, a frame deeper, picked and refused them.
        plan = _union_plan(members, False) if first is members else None
        reading = seen
        if plan is not None:
            first = second = plan[0]
            reading = seen | {id(hint)}  # an alias among the members must not lead back here
        tried: list[tuple[Any, ...]] = []  # each member's decode, with a plan
        try:
            token = _strict_scalars.set(True)
            try:
                for member in first:
                    key = (id(value), id(member), True)
                    known = None if memo is None else memo.get(key)
                    if known is None:
                        dry = _dry_run.set(True) if real else None
                        try:
                            known = (True, _coerce(value, member, reading), value, member)
                        except (ValueError, TypeError, ArithmeticError) as exc:
                            known = (False, exc.with_traceback(None), value, member)
                        finally:
                            if dry is not None:
                                _dry_run.reset(dry)
                        if memo is not None:
                            memo[key] = known
                    if known[0] and _fits(known[1], member):
                        # what a class's own code then refuses is the value's error
                        return _coerce(value, member) if real else known[1]
                    if plan is None:
                        continue
                    index = len(tried)  # this member's, as every member before it is in tried
                    tried.append(known)
                    for alias, start in plan[2][index]:
                        # the alias's decode gave its first member's that decodes the
                        # value or raises an ArithmeticError: taken if it fits the alias
                        for pick in range(start, index + 1):
                            if tried[pick][0] or not isinstance(
                                tried[pick][1], (ValueError, TypeError)
                            ):
                                break
                        if tried[pick][0] and _fits(tried[pick][1], alias):
                            return _coerce(value, first[pick]) if real else tried[pick][1]
            finally:
                _strict_scalars.reset(token)
            if plan is not None and plan[3] is not None:
                raise _reaches_itself(plan[3])
            tried.clear()
            for index, member in enumerate(second):
                key = (id(value), id(member), strict)
                known = None if memo is None else memo.get(key)
                if known is None:
                    dry = _dry_run.set(True) if real else None
                    try:
                        known = (True, _coerce(value, member, reading), value, member)
                    except (ValueError, TypeError, ArithmeticError) as exc:
                        known = (False, exc.with_traceback(None), value, member)
                    finally:
                        if dry is not None:
                            _dry_run.reset(dry)
                    if memo is not None:
                        memo[key] = known
                if known[0]:
                    return _coerce(value, member) if real else known[1]
                if not isinstance(known[1], (ValueError, TypeError)):
                    raise known[1]  # an ArithmeticError propagates, as from the decode itself
                if plan is not None:
                    tried.append(known)
                    if index < len(second) - 1:
                        continue
                    raise _union_error(plan[1], [failed[1] for failed in tried])
                if index < len(second) - 1:
                    if isinstance(known[1], _MergedKeys):
                        why = known[1]
                    continue
                if why is None:
                    raise known[1]
                raise why from None
        finally:
            why = known = None  # the raised error's traceback holds this frame
            tried.clear()

    # Parameterized containers: recurse into element/value types so rich inner
    # types survive the round-trip (list[datetime], dict[str, Decimal],
    # set[UUID], tuple[date, ...]). Without this, decoded inner elements would
    # stay raw JSON strings, silently breaking equality.
    abstract = _ABSTRACT_CONTAINERS.get(origin)
    if abstract is not None:
        if not isinstance(value, (list, dict)):
            return value  # what each branch below gives it, with no call deeper
        args = typing.get_args(hint)
        fits = _JSON_ABC_FITS.get((id(type(value)), id(origin)))
        if fits is None:
            fits = _fits(value, hint)
        elif fits and args:  # _fits's item checks for a parsed list or dict, inline
            if type(value) is dict:
                for key, item in value.items():
                    if len(args) == 2 and not (_fits(key, args[0]) and _fits(item, args[1])):
                        fits = False
                        break
            else:
                for item in value:
                    if not _fits(item, args[0]):
                        fits = False
                        break
        if fits:
            return value
        try:
            # The list, set and dict branches below, inline: no frame more per nesting level.
            if abstract is list and args and isinstance(value, list):
                return [_coerce(v, args[0]) for v in value]
            if abstract is not dict and args and isinstance(value, list):
                return abstract([_coerce(v, args[0]) for v in value])
            if abstract is dict and len(args) == 2 and isinstance(value, dict):
                entries = {}
                for key, item in value.items():  # a loop: no frame per level on 3.11
                    entry = _coerce_key(key, args[0])
                    entries[entry] = _coerce(item, args[1])
                if len(entries) < len(value):
                    _refuse_merged_keys(value, args[0])
                return entries
            return _coerce(value, types.GenericAlias(abstract, args) if args else abstract)
        except (TypeError, ValueError, ArithmeticError) as exc:
            # A value it cannot decode raises, as in a list or dict, except two keys
            # read as one: 0.13.2 delivered the parsed JSON, both entries kept.
            if not isinstance(exc, _MergedKeys) and not _may_hold_dataclass(hint):
                raise
            return _keep_json(value, hint, exc)
    if origin is list:
        args = typing.get_args(hint)
        return [_coerce(v, args[0]) for v in value] if args and isinstance(value, list) else value
    # A bare ``tuple``/``set``/``frozenset`` (or bare ``typing.Tuple``) has no
    # element hints but still decodes back to its own type, not a list.
    container = origin if origin is not None else hint
    if container in (set, frozenset, tuple) and isinstance(value, list):
        args = typing.get_args(hint)
        if not args:
            if container is tuple:
                return tuple(value)
            # A set element must be hashable; the wire turned tuple elements into lists.
            return container(tuple(v) if isinstance(v, list) else v for v in value)
        # List comprehensions, not generator expressions: no frame per nesting level on 3.12+.
        if container is not tuple:
            return container([_coerce(v, args[0]) for v in value])
        if len(args) == 2 and args[1] is Ellipsis:
            return tuple([_coerce(v, args[0]) for v in value])
        # Items past the declared arity were stored as plain JSON; keep them.
        return tuple([_coerce(v, args[i] if i < len(args) else None) for i, v in enumerate(value)])
    if container in (set, frozenset, tuple):
        return value
    if origin is dict:
        args = typing.get_args(hint)
        if len(args) == 2 and isinstance(value, dict):
            decoded = {}
            for key, item in value.items():  # a loop: no frame per nesting level on 3.11
                entry = _coerce_key(key, args[0])
                decoded[entry] = _coerce(item, args[1])
            if len(decoded) < len(value):
                _refuse_merged_keys(value, args[0])
            return decoded
        return value

    if hint is datetime:
        return _datetime_from_iso(value)
    if hint is date:
        try:
            return date.fromisoformat(value)
        except ValueError:  # a datetime is a date; its ISO string carries the time
            return _datetime_from_iso(value)
    if hint is UUID:
        if not isinstance(value, str):  # UUID() fails on one with AttributeError
            raise TypeError(f"a UUID is written as a string, not {type(value).__name__}")
        return UUID(value)
    if hint is Decimal:
        return Decimal(value)
    # Scalars parse a string as 0.13.2 did ("7", "1.5", "true"), unless
    # a union is telling its members apart (_strict_scalars).
    if hint is bool:
        if isinstance(value, bool) or _strict_scalars.get():
            return value
        return True if value == "true" else False if value == "false" else value
    if hint is int and not isinstance(value, bool):
        return _coerce_int(value)
    if hint is float:
        if isinstance(value, int) and not isinstance(value, bool):
            return float(value)
        return value if _strict_scalars.get() else float(value)
    if isinstance(hint, type) and issubclass(hint, Enum):
        if type(hint) is EnumType:  # hint(value)'s own first lookup, with no call
            try:
                return hint._value2member_map_[value]
            except (KeyError, TypeError):  # not a member's value, or unhashable
                pass
        try:
            return _enum_call(hint, value, value)
        except ValueError:
            values = [m.value for m in hint]
            if (
                isinstance(value, str)
                and values
                and type(values[0]) is int
                and not _strict_scalars.get()
            ):
                # 0.13.2 parsed an int-valued Enum's member value from a string
                with contextlib.suppress(ValueError):
                    return _enum_call(hint, value, int(value))
            # A member value JSON lacks (a tuple, a Decimal) is stored in its JSON form.
            member = next((m for m in hint if _to_jsonable(m.value) == value), None)
            if member is None:
                raise
            return member
    # Nested dataclass field: reconstruct recursively from the decoded dict.
    if dataclasses.is_dataclass(hint) and isinstance(hint, type) and isinstance(value, dict):
        if _is_tagged(value):
            tag = value[_UNION_TAG]
            subclass = _subclass_for_tag(hint, tag)
            if subclass is not None:
                return _coerce(value["value"], subclass)
            decoded = _coerce(value["value"], hint)
            _warn_unknown_subclass_tag(tag, _hint_tag(hint))
            return decoded
        sub_hints = _safe_type_hints(hint)
        fields = {}
        for key, item in value.items():  # a loop: no frame per nesting level on 3.11
            fields[key] = _coerce(item, sub_hints.get(key))
        return _build(hint, fields)
    if typing.is_typeddict(hint) and isinstance(value, dict):
        sub_hints = _event_hints(hint)
        for key, item in value.items():  # _fits's check, inline: a frame fewer per level
            if not _fits(item, sub_hints.get(key)):
                break
        else:
            return value
        try:
            entries = {}
            for key, item in value.items():  # a loop: no frame per nesting level
                entries[key] = _coerce(item, sub_hints.get(key))
            return entries
        except (TypeError, ValueError, ArithmeticError) as exc:
            return _keep_json(value, hint, exc)
    if isinstance(hint, type) and _is_tagged(value):
        # A dataclass stored under a non-dataclass declared class: the base
        # cannot be built itself, so the tag must name an imported subclass.
        tag = value[_UNION_TAG]
        subclass = _subclass_for_tag(hint, tag)
        if subclass is None or not dataclasses.is_dataclass(subclass):
            raise ValueError(
                f"nested type tag {tag!r} names no imported dataclass subclass of "
                f"{_hint_tag(hint)}; import the module defining it in this process"
            )
        return _coerce(value["value"], subclass)
    return value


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
        raise TypeError(
            f"cannot serialize {_event_type_name(type(event))}: it is not a dataclass and "
            "exposes no __dict__ or __slots__ instance attributes"
        )
    return {name: getattr(event, name) for name in names if hasattr(event, name)}


@functools.lru_cache(maxsize=1024)
def _constructor_signature(cls: type) -> inspect.Signature | None:
    try:
        return inspect.signature(cls)
    except (TypeError, ValueError):  # no introspectable constructor to check against
        return None


def _check_rebuildable(cls: type, attrs: dict[str, Any]) -> None:
    """Refuse a non-dataclass event that ``deserialize``'s ``cls(**attrs)`` would reject.

    A signature can differ from what the constructor takes (pydantic's names aliases
    and leaves out ignored extras), so it refuses nothing by itself.
    """
    signature = _constructor_signature(cls)
    if signature is None:
        return
    try:
        signature.bind(**attrs)
    except TypeError as exc:
        if not _refuses_keywords(cls, attrs):
            return
        raise _RefusedValue(
            cls.__qualname__,
            f"deserialize rebuilds it as {cls.__qualname__}(**attributes), and its "
            f"constructor rejects those attributes ({exc}); make each instance attribute an "
            "__init__ parameter of the same name, or make the event a dataclass",
            field=_unbound_name(signature, attrs),
        ) from None


def _unbound_name(signature: inspect.Signature, attrs: dict[str, Any]) -> str | None:
    """The attribute ``cls(**attrs)`` cannot pass by name, else the required
    parameter no attribute fills."""
    params = signature.parameters
    takes_any = any(p.kind is p.VAR_KEYWORD for p in params.values())
    for name in attrs:
        if name in params:
            if params[name].kind is inspect.Parameter.POSITIONAL_ONLY:
                return name
        elif not takes_any:
            return name
    variadic = (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD)
    return next(
        (
            name
            for name, p in params.items()
            if name not in attrs and p.default is p.empty and p.kind not in variadic
        ),
        None,
    )


def _decode_error(
    exc: Exception, event_type: str, field: str | None = None, hint: Any = None
) -> Exception:
    """The error ``deserialize`` raises for ``exc``: of its kind (``ValueError`` when it is
    none of these), naming the event type and the field ``exc`` does not."""
    kinds = (TypeError, ValueError, InvalidOperation, OverflowError, ArithmeticError)
    kind = next((kind for kind in kinds if isinstance(exc, kind)), ValueError)
    where = event_type if field is None else f"field {field!r} of {event_type}"
    where += "" if hint is None else f" as {_hint_name(hint)}"
    text = exception_text(exc)
    if not isinstance(exc, (TypeError, ValueError)):  # its text alone can say little
        text = f"{type(exc).__name__}: {text}"
    return kind(f"cannot decode {where}: {text}")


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
        """Encode an event instance to JSON bytes.

        Reads dataclass fields when the event is a dataclass (the
        documented ``@event @dataclass`` pattern), falling back to the
        instance attributes (``__dict__`` or ``__slots__``) otherwise, which
        its ``__init__`` must accept by name. A value of the type its
        annotation names decodes back equal; any other value is sent in its
        JSON form, as modulith 0.13.2 sent it, and ``TypeError`` means no
        consumer could decode the event (the module docstring lists both).
        Keys are sorted for stable, diffable output in the outbox table. An
        event that nests lists and dicts more than 200 deep, its own dict
        counted, raises ``TypeError`` too: one 200 deep takes at most about
        610 frames to encode or decode, so a consumer decodes it with 350 of
        the default 1,000 used already.
        """
        cls = type(event)
        try:
            if dataclasses.is_dataclass(event) and not isinstance(event, type):
                raw = {f.name: getattr(event, f.name) for f in _stored_fields(event)}
            else:
                raw = _instance_attrs(event)
                _check_rebuildable(cls, raw)
            hints = _event_hints(cls)
            encoded = {key: _encode_field(key, value, hints.get(key)) for key, value in raw.items()}
            data = json.dumps(encoded, separators=(",", ":"), sort_keys=True).encode("utf-8")
            # no deeper than its brackets are many: most events are read no further
            holds = data.count(b"{") + data.count(b"[")
            if holds > _MAX_NESTING and _nests_past(encoded, _MAX_NESTING, holds):
                raise _RefusedValue(
                    "a value",
                    f"it nests lists and dicts more than {_MAX_NESTING} deep, the event's own "
                    "dict counted, which no consumer is sure to have the stack to decode; nest "
                    "it less deep",
                    field=next(
                        key
                        for key, value in encoded.items()
                        if _nests_past(value, _MAX_NESTING - 1, holds)
                    ),
                )
        except _RefusedValue as exc:
            raise TypeError(str(exc.at(event=_event_type_name(cls)))) from None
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
        then reconstructs it, coercing each field back to its annotated
        type so a round-trip is equality-preserving. Non-dataclass events
        are coerced too, using the class-level annotations merged with
        ``__init__``'s parameter annotations.

        ``data`` is untrusted at this boundary (see the class docstring's
        ``max_payload_bytes``): its size is checked before ``decode``/
        ``json.loads`` ever run, so an oversized broker/outbox row is
        rejected instead of allocated and parsed in full.

        A payload that does not decode raises an error naming ``event_type`` and
        the field, with the original error as its cause: a ``TypeError``,
        ``ValueError`` or ``ArithmeticError`` when that is one, else a ``ValueError``.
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
        cls = (
            _resolve_unlisted_class(event_type)
            if self._allowed_event_types is None
            else _resolve_class(event_type)
        )
        name = hint = None
        token = _subclass_memo.set({})
        memo_token = _decode_memo.set({})
        # also when a finalizer decodes during a dry run
        dry_token = _dry_run.set(False) if _dry_run.get() else None
        try:
            hints = _event_hints(cls)
            kwargs = {}
            for name, value in json.loads(data.decode("utf-8")).items():
                hint = hints.get(name)
                kwargs[name] = _coerce(value, hint)
        except RecursionError:
            raise
        except Exception as exc:
            raise _decode_error(exc, event_type, name, hint) from exc
        finally:
            if dry_token is not None:
                _dry_run.reset(dry_token)
            _decode_memo.reset(memo_token)
            _subclass_memo.reset(token)
        try:
            return _build(cls, kwargs)
        except RecursionError:
            raise
        except Exception as exc:
            raise _decode_error(exc, event_type) from exc
