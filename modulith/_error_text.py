"""How exceptions, and the store URLs named with them, are written for a person."""

from __future__ import annotations

from typing import Any

MAX_STORED_ERROR_CHARS = 500


def exception_text(exc: BaseException) -> str:
    """``str(exc)`` (its class name when empty), else its ``repr``, else its
    class name: an exception whose ``__str__`` raises must still be reported."""
    try:
        return str(exc) or type(exc).__name__
    except Exception:
        pass
    try:
        return repr(exc)
    except Exception:
        return type(exc).__name__


def error_text(exc: BaseException) -> str:
    """``KeyError: 'sku'``. The type is what identifies an exception with an empty
    or terse message."""
    name, text = type(exc).__name__, exception_text(exc)
    return name if text == name else f"{name}: {text}"


def storable_text(text: str) -> str:
    """``text`` as every store accepts it, cut to ``MAX_STORED_ERROR_CHARS``.

    PostgreSQL refuses a NUL in a text column and no driver encodes a lone
    surrogate, so both are escaped: a write refused for its error text would
    leave the delivery neither retried nor dead-lettered.
    """
    text = text[:MAX_STORED_ERROR_CHARS].replace("\x00", "\\x00")
    return text.encode("utf-8", "backslashreplace").decode("utf-8")[:MAX_STORED_ERROR_CHARS]


_STORE_PACKAGES = frozenset(
    {"sqlalchemy", "asyncpg", "aiomysql", "pymysql", "aiosqlite", "sqlite3", "redis"}
)


def is_store_error(exc: BaseException) -> bool:
    """Whether a broker store, its driver or the network raised ``exc``. The
    traceback of any other exception is the useful part of it."""
    return isinstance(exc, OSError) or any(
        cls.__module__.partition(".")[0] in _STORE_PACKAGES for cls in type(exc).__mro__
    )


def store_failure(scheme: str, broker: object, exc: BaseException) -> str | None:
    """One line naming the broker store for a store error, else None."""
    if not is_store_error(exc):
        return None
    location = getattr(broker, "store_location", None)
    where = f" at {location}" if location else ""
    return f"cannot use the {scheme} broker{where}: {error_text(exc).splitlines()[0]}"


def masked_url(url: Any) -> str:
    """A database URL, or URL object, without its user name, password and query."""
    from .config import _redact_broker_url, _rendered_url

    return _redact_broker_url(_rendered_url(url))
