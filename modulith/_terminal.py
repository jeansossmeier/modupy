"""Printing on a terminal, a pipe or a file that may not be able to encode every character."""

from __future__ import annotations

import codecs
from typing import Any

_ASCII = {"✓": "[ok]", "⚠": "[!]", "✗": "[x]", "→": "->", "—": "-", "…": "...", "·": "-"}


def _escape(exc: UnicodeError) -> tuple[str | bytes, int]:
    """A codec error handler: the ASCII form of modulith's own marks, and an escape
    such as ``\\u4e2d`` for any other character."""
    if not isinstance(exc, UnicodeEncodeError):
        raise exc
    characters = exc.object[exc.start : exc.end]
    written = "".join(
        _ASCII.get(char) or char.encode("ascii", "backslashreplace").decode() for char in characters
    )
    return written, exc.end


codecs.register_error("modulith_ascii", _escape)


def make_printable(stream: Any) -> None:
    """Let ``stream`` write any text. Python opens a pipe on Windows, and any stream under
    a Latin-1 locale, with a codec that raises for ``✓`` and ``→``."""
    if getattr(stream, "errors", None) in ("strict", "backslashreplace"):
        reconfigure = getattr(stream, "reconfigure", None)
        if reconfigure is not None:
            reconfigure(errors="modulith_ascii")
