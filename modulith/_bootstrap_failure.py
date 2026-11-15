"""One-line messages for the bootstrap errors a configured URL causes.

Shared by the CLI and the process-per-module worker, which runs without the
CLI's dependencies (``modulith extract``'s Dockerfile starts it with uvicorn).
"""

from __future__ import annotations

import traceback

from .config import ConfigurationError

_PORT_CAST_ERROR = "Port could not be cast to integer value"
# redis-py's and urllib's errors for a URL they cannot parse that quote no part
# of it. Any other, such as urllib's for a character NFKC normalization turns
# into a delimiter, may quote the password.
_REDIS_URL_ERRORS = (
    "Redis URL must specify one of the following schemes",
    "Invalid value for '",
    "Invalid IPv6 URL",
    "Port out of range",
    _PORT_CAST_ERROR,
)


def bootstrap_failure(exc: BaseException) -> str | None:
    """The message for a bootstrap error the configuration caused, or None
    for any other, which keeps its traceback: the same error from a plugin's
    or the application's own code names its file."""
    from .config import _redact_urls

    if isinstance(exc, ConfigurationError):
        return str(exc)
    if isinstance(exc, _with_sqlalchemy_errors(ImportError)):
        # A broker URL naming an unknown dialect or an uninstalled driver fails
        # inside the adapter's engine construction: an environment error.
        if not _raised_by_library_for_modulith(exc):
            return None
        return (
            f"could not bootstrap the application: {type(exc).__name__}: "
            f"{_redact_urls(str(exc))}. Check the configured broker and outbox URLs "
            "and that the packages they need are installed."
        )
    if not isinstance(exc, ValueError) or not _raised_by_library_for_modulith(
        exc, ("redis.", "urllib.")
    ):
        return None
    reason = str(exc)
    if reason.startswith(_PORT_CAST_ERROR):
        # It quotes the text taken for the port: a password written without "@host".
        reason = _PORT_CAST_ERROR
    if reason.startswith(_REDIS_URL_ERRORS):
        reason = f"{reason.rstrip('.')}. Check the Redis broker URL"
        if reason.startswith("Invalid IPv6 URL"):
            # urllib says so for a raw "[" or "]" in the password too.
            reason += ', and percent-encode "[" and "]" in its user name and password'
    else:
        reason = (
            "the Redis broker URL cannot be parsed. Check its host and port, and "
            "percent-encode its user name and password"
        )
    return f"could not bootstrap the application: {type(exc).__name__}: {reason}."


def _with_sqlalchemy_errors(*errors: type[Exception]) -> tuple[type[Exception], ...]:
    """``errors`` plus SQLAlchemy's base error when it is installed (an optional extra)."""
    try:
        from sqlalchemy.exc import SQLAlchemyError
    except ImportError:
        return errors
    return (*errors, SQLAlchemyError)


def _traceback_frames(exc: BaseException) -> list[tuple[str, str]]:
    """The ``(module, function)`` of each frame ``exc`` unwound, outermost first."""
    return [
        (str(frame.f_globals.get("__name__", "")), frame.f_code.co_name)
        for frame, _ in traceback.walk_tb(exc.__traceback__)
    ]


def _is_modulith_module(name: str) -> bool:
    return name == "modulith" or name.startswith("modulith.")


def _raised_by_library_for_modulith(
    exc: BaseException, libraries: tuple[str, ...] = ("sqlalchemy.", "importlib.")
) -> bool:
    """Whether ``libraries`` raised ``exc`` in a call straight from modulith's
    own code, as when an adapter builds an engine from a configured URL."""
    library_frames = 0
    for module, _ in reversed(_traceback_frames(exc)):
        if _is_modulith_module(module):
            return library_frames > 0
        if not module.startswith(libraries):
            return False
        library_frames += 1
    return False
