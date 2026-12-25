"""How exceptions, and the store URLs named with them, are written for a person."""

from __future__ import annotations

from typing import Any

MAX_STORED_ERROR_CHARS = 500


def error_text(exc: BaseException) -> str:
    """``KeyError: 'sku'``. The type is what identifies an exception with an empty
    or terse message."""
    name = type(exc).__name__
    try:
        message = str(exc)
    except Exception:
        return f"{name}: <str() of the exception failed>"
    return f"{name}: {message}" if message else name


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
    """A database URL without its password or any secret in its query."""
    from urllib.parse import parse_qsl, urlparse

    from sqlalchemy.engine import make_url

    masked_base = make_url(url).render_as_string(hide_password=True)

    # A database URL has no fragment; a "#" belongs to the database name, and
    # treating it as one would hide the query, secrets included, from masking.
    parsed = urlparse(masked_base, allow_fragments=False)
    if not parsed.query:
        return masked_base

    secret_words = ("password", "passwd", "pwd", "secret", "token", "apikey", "api_key")
    params = parse_qsl(parsed.query, keep_blank_values=True)

    masked_params = [
        (k, "***" if any(word in k.lower() for word in secret_words) else v) for k, v in params
    ]

    new_query = "&".join(f"{k}={v}" for k, v in masked_params)
    # Swap the query in place: urlunparse drops the empty authority, turning
    # sqlite:///relative.db into sqlite:/relative.db.
    return masked_base.replace(f"?{parsed.query}", f"?{new_query}", 1)
