"""The text of an exception raised by application code, for logs and stored errors."""

from __future__ import annotations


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
