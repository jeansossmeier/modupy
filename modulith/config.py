"""Configuration loading and validation.

Resolution order (highest priority first):
  1. Explicit kwargs to load_configuration() / configure()
  2. MODULITH_* environment variables
  3. [tool.modulith] section in pyproject.toml
  4. Hardcoded defaults

Every setting has a sensible default, so a project with no [tool.modulith]
section and no env vars runs perfectly. Configuration is only needed when
the defaults guess wrong — and the warnings on startup tell users exactly
which defaults are active.
"""

from __future__ import annotations

import difflib
import errno
import keyword
import logging
import math
import os
import re
import stat
import struct
import sys
import tomllib
from collections.abc import Iterator, Set
from contextvars import ContextVar
from dataclasses import dataclass, field, fields
from pathlib import Path
from typing import Any
from urllib.parse import quote, unquote, urlsplit

from ._claims import VALID_CLAIM_STRATEGIES
from .brokers import _split_broker_target

logger = logging.getLogger(__name__)

_SHM_SYNCHRONOUS_MODES = frozenset({"NORMAL", "FULL"})
_SHM_COMPLETION_MODES = frozenset({"delete", "mark"})
_SHM_MAX_HINT_CAPACITY = 1_000_000
_SHM_MAX_CLAIM_BATCH_SIZE = 10_000
_SHM_MAX_DISPATCH_CONCURRENCY = 1_000
_SHM_MAX_DELIVERY_ATTEMPTS = 10_000
DEFAULT_MAX_PAYLOAD_BYTES = 16 * 1024**2
DEFAULT_SHM_MAX_STORE_BYTES = 1024**3
# Shorter than the database broker's 24 h: every SHM publication, acked or not,
# holds space in the max_store_bytes-bounded store for this long.
DEFAULT_SHM_ORPHAN_RETENTION_SECONDS = 3600.0
MAX_PAYLOAD_BYTES = 1024**3
# Redis parses an XADD MAXLEN count as a signed 64-bit integer.
MAX_REDIS_STREAM_LEN = 2**63 - 1
# SQLite rejects a blob over its default SQLITE_LIMIT_LENGTH with a raw
# DataError, so the SHM store cannot hold a larger payload than this.
_SHM_MAX_PAYLOAD_BYTES = 1_000_000_000
_SHM_MAX_STORE_BYTES = 1024**4
_MAX_PAYLOAD_BYTES_ENV = "MODULITH_BROKER_MAX_PAYLOAD_BYTES"
# One day. claim_batch adds the lease to the clock, and a lease near the datetime
# range raises OverflowError on every sweep. outbox.configure() applies the same bound.
MAX_CLAIM_LEASE_SECONDS = 86_400
# Every broker's failure backoff (retry_backoff_s): base * 2^(attempts-1), capped.
# Capped at one day for the same overflow reason as MAX_CLAIM_LEASE_SECONDS.
DEFAULT_RETRY_BACKOFF_BASE_SECONDS = 0.05
DEFAULT_RETRY_BACKOFF_CAP_SECONDS = 5.0
MAX_RETRY_BACKOFF_SECONDS = 86_400.0
# Only keeps 2.0**exponent finite; the cap does the capping.
_RETRY_BACKOFF_MAX_EXPONENT = 1023


def retry_backoff_s(attempts: int, base: float, cap: float) -> float:
    """The failure backoff after attempt ``attempts`` (1-indexed): base, 2*base,
    4*base, ... capped at ``cap``. Every broker redelivers after it."""
    return min(base * 2.0 ** min(attempts - 1, _RETRY_BACKOFF_MAX_EXPONENT), cap)


class ConfigurationError(Exception):
    """Raised when configuration is invalid.

    Always carries an actionable message — what went wrong and how to fix it.
    """


def _validate_contracts_module(value: object) -> str:
    """Validate and return an importable dotted module name."""
    if (
        type(value) is not str
        or not value
        or any(not part.isidentifier() or keyword.iskeyword(part) for part in value.split("."))
    ):
        raise ConfigurationError(
            "contracts_module must be a non-empty dot-separated Python module name "
            f"without keywords, got {value!r}"
        )
    return value


# Valid values for enum-like fields. Adapter names beyond the built-in set
# are accepted; we only validate against this list when no entry-point
# adapter is registered for the given name (checked at bootstrap, not here).
# "subinterpreters" is a *reserved* spelling: it parses as a known topology
# so the error message can say "not yet implemented" instead of the generic
# "invalid topology", but resolution rejects it (see _validate).
_VALID_TOPOLOGIES = ("single", "processes", "subinterpreters")
_VALID_SUBSCRIPTION_SOURCES = ("manifest", "config", "listener")
_VALID_ACTUATOR_MODES = ("auto", "token", "open", "disabled")

# Set by ``modulith k8s-manifest``: the pods read the broker URL from a Secret,
# so production mode may lack one on the machine that writes the manifest.
_broker_url_in_secret: ContextVar[bool] = ContextVar("modulith_broker_url_in_secret", default=False)

# Filenames used inside the package-namespaced per-user state directory.
# They remain centralized so configuration warnings and adapters agree.
DEFAULT_BROKER_DB_FILENAME = ".modulith-broker.db"
DEFAULT_SHM_BROKER_DB_FILENAME = ".modulith-shm-broker.db"


@dataclass(frozen=True)
class Configuration:
    """The runtime configuration for a modulith application.

    Frozen because configuration is locked once bootstrap completes.
    Mutating it after the runtime starts would create inconsistent state.
    """

    # The application's root Python package. None means "auto-detect".
    package: str | None = None

    # Name of the shared-contracts subpackage — where cross-module event types
    # live. A convention ("contracts") with a sensible default, not a hardcode:
    # override it if your app names that module differently.
    contracts_module: str = "contracts"

    # Outbox storage. "memory" = no persistence (default for dev).
    # Other values name a registered adapter (e.g. "postgres", "mongodb").
    outbox: str = "memory"

    # Async SQLAlchemy URL of the database holding the outbox table (the
    # business data's database, so a row commits atomically with it). With a
    # durable outbox, bootstrap builds and binds a PostgresPublicationStore on
    # it in every process unless the application already bound a store.
    outbox_url: str | None = None

    # Process topology. "single" = one process, all modules in-memory bus.
    # "processes" = one subprocess per module, broker-based IPC.
    topology: str = "single"

    # Default broker for cross-process events. "memory" only valid when
    # topology == "single". When topology == "processes" and this is absent,
    # load_configuration defaults to durable local SHM, or to database when
    # an effective URL/DSN is configured (the shm broker accepts neither).
    broker: str = "memory"

    # Source used to resolve cross-process listener subscriptions.
    subscription_source: str = "manifest"

    # Access policy for the optional actuator endpoints.
    actuator_mode: str = "auto"

    # First loopback port of the process topology's workers; each module takes
    # as many consecutive ports as it has replicas.
    worker_port_base: int = 9001

    # Modules that get a worker process of their own when topology is
    # "processes"; every other module then shares one worker process. Empty
    # means one worker process per module.
    own_process: tuple[str, ...] = ()

    # Seconds a process-topology worker may leave its loopback /health
    # unanswered, once it is listening, before the supervisor kills it and the
    # restart policy respawns it. None leaves workers that stop answering alone.
    worker_liveness_timeout_seconds: float | None = None

    # Whether to walk subpackages on bootstrap to discover modules.
    # Disable only if you want to register modules programmatically.
    auto_discover: bool = True

    # Production mode flips a few safety checks on (e.g. refuse memory
    # outbox unless explicitly opted in). Detected via env var by default.
    production: bool = False

    # Sub-config dicts read only when their feature is enabled.
    # Keeping them here means the dataclass remains the single source of
    # truth — no scattered globals or hidden config files.
    outbox_options: dict[str, Any] = field(default_factory=dict)
    # Broker connection settings from the [tool.modulith.broker] subtable
    # (url, stream_prefix, max_stream_len). Consumed by the
    # selected broker adapter's registration hook; env vars still override.
    broker_options: dict[str, Any] = field(default_factory=dict)
    workers: dict[str, int] = field(default_factory=dict)
    subscriptions: dict[str, list[str]] = field(default_factory=dict)

    # None = auto-detect from installed packages. True/False = force.
    observability: bool | None = None

    # Run manifest verification during bootstrap. Disable for gradual adoption.
    verify_manifests: bool = True

    # Enforce boundary violations at bootstrap as fatal errors.
    # When False (default), violations generate warnings only. When True,
    # the startup fails immediately, catching boundary breaches before
    # the application starts.
    strict_boundaries: bool = False

    # Rule names skipped by the built-in verifier (modulith/builtin/verifier.py),
    # from [tool.modulith.verify].disabled_rules.
    verify_disabled_rules: tuple[str, ...] = ()

    # Tracks which keys were explicitly set vs got their default value.
    # Used by safety checks (e.g. "production + default outbox = error").
    explicit_keys: frozenset[str] = field(default_factory=frozenset)

    def __post_init__(self) -> None:
        _validate_contracts_module(self.contracts_module)

    def is_explicit(self, key: str) -> bool:
        """True if the user explicitly set this key (vs accepting default)."""
        return key in self.explicit_keys


# Broker choices already announced in this process. One boot resolves the
# same configuration more than once — the CLI resolves it to place the topology
# and Runtime.ensure_bootstrapped() resolves it again — so announcing on every
# call would repeat one decision before the first worker starts. The key is the
# decision, not the call, so a reload that lands somewhere different is still
# announced.
_announced_broker_defaults: set[str] = set()


def _announce_once(decision: str, message: str, *args: object) -> None:
    """Warn about an auto-selected broker, or options it ignores, the first time.

    A worker ``modulith run`` supervises stays quiet: the launcher said it."""
    if decision in _announced_broker_defaults or _is_supervised_worker():
        return
    _announced_broker_defaults.add(decision)
    logger.warning(message, *args)


def _default_state_directory_text(package: str | None) -> str:
    """The default state directory's path, or words when it cannot be known yet:
    it depends on the package, which this call may not name, and on a home
    directory, which only a process that starts the broker needs."""
    from .adapters._state_path import default_state_directory

    try:
        if package:
            return str(default_state_directory(package))
    except RuntimeError:  # Path.home() found none
        pass
    return "the default state directory"


def _is_supervised_worker() -> bool:
    """Whether ``modulith run`` started this process as one of its workers. The
    marker alone can leak into a process a worker starts."""
    supervisor = os.environ.get("MODULITH_SUPERVISOR_PID", "")
    return supervisor.isdigit() and int(supervisor) == os.getppid()


def load_configuration(**overrides: Any) -> Configuration:
    """Build a Configuration from all available sources.

    Reads pyproject.toml, layers env vars on top, then applies the
    caller's explicit overrides. Validates the result and raises
    ConfigurationError with a helpful message on any problem.
    """
    # Collect explicitly-set values from every source.
    explicit: dict[str, Any] = {}
    pyproject = _read_pyproject()
    explicit.update(pyproject)
    explicit.update(_read_env_vars())
    explicit.update(overrides)
    if isinstance(explicit.get("broker"), str):
        explicit["broker"] = explicit["broker"].strip()

    # Validate before constructing — fail fast on typos and bad values.
    # broker_options has no environment variable: it comes whole from one source.
    _validate(
        explicit,
        {**pyproject, **overrides} if "broker_options" in overrides else {**overrides, **pyproject},
    )
    for list_field in ("verify_disabled_rules", "own_process"):
        if list_field in explicit:
            explicit[list_field] = tuple(explicit[list_field])

    # Freeze explicit_keys BEFORE injecting the broker default so
    # cfg.is_explicit("broker") stays False for the auto-default case.
    explicit_keys = frozenset(explicit.keys())
    if explicit.get("topology") == "processes" and "broker" not in explicit:
        configured_url = _configured_broker_url(explicit.get("broker_options"))
        explicit["broker"] = "database" if configured_url is not None else "shm"
        if configured_url is not None:
            redacted = _redact_broker_url(configured_url)
            if configured_url.split("://", 1)[0].lower() in ("redis", "rediss"):
                raise ConfigurationError(
                    f"broker URL {redacted} is a Redis URL, but no broker is named and "
                    "a broker URL infers the 'database' adapter, which cannot use it. "
                    "Set [tool.modulith] broker = 'redis-streams' (env MODULITH_BROKER)."
                )
            _announce_once(
                f"database:{redacted}",
                "topology='processes' with a broker URL but no broker "
                "name \u2014 inferring the 'database' adapter for %s.",
                redacted,
            )
        else:
            state_dir = (
                _env_str("MODULITH_BROKER_STATE_DIR")
                or (explicit.get("broker_options") or {}).get("state_dir")
                or _default_state_directory_text(explicit.get("package"))
            )
            _announce_once(
                "shm",
                "topology='processes' with no broker configured \u2014 defaulting to "
                "the durable SHM broker with embedded SQLite (file '%s' in %s, unless "
                "sqlite_path names another), which reaches this machine only. Set "
                "[tool.modulith].broker explicitly to silence this warning: 'shm' to "
                "keep it, 'database' or 'redis-streams' to reach other machines.",
                DEFAULT_SHM_BROKER_DB_FILENAME,
                state_dir,
            )
    return Configuration(**explicit, explicit_keys=explicit_keys)


def _redact_broker_url(url: object) -> str:
    """Return a parsed, fail-closed rendering that never exposes credentials."""
    if not isinstance(url, str):
        return f"<{type(url).__name__}>"
    if any(ord(character) < 32 for character in url):
        return "<redacted broker URL>"
    try:
        parsed = urlsplit(url)
        if not parsed.scheme or "://" not in url:
            return "<redacted broker URL>"
        # These properties perform urllib's bracket and port validation.
        _ = parsed.hostname, parsed.port
        netloc = parsed.netloc
        # A raw "/", "?" or "#" in a password ends the netloc before its "@".
        if url.count("@") > 1 or ("@" in url and "@" not in netloc):
            return "<redacted broker URL>"
        if "@" in netloc:
            _userinfo, host = netloc.rsplit("@", 1)
            if not host:
                return "<redacted broker URL>"
            netloc = f"***@{host}"

        # Not urlunsplit: it drops an empty authority, turning sqlite:///a.db into sqlite:/a.db.
        # The query is masked whole: a raw "&" in a secret value would show its tail as a key.
        return (
            f"{parsed.scheme}://{netloc}{parsed.path}"
            + ("?***" if parsed.query else "")
            + ("#***" if parsed.fragment else "")
        )
    except (TypeError, ValueError, UnicodeError):
        return "<redacted broker URL>"


_SCHEME = re.compile(r"[A-Za-z][A-Za-z0-9+.-]*://")
_WORD_END = re.compile(r"[\s'\"]")
_PORT_END = re.compile(r"[\s'\"/?#]")
_QUERY_START = re.compile(r"[?#]")


def _redact_urls(text: str) -> str:
    """Redact every URL in an error message (see ``_redact_broker_url``).

    A raw password may hold anything: a space, a quote, a "/", an "@", a
    line break, even "scheme://"; a user name anything but a "/", an "@"
    included. So once a ":" follows a URL's user name on its line, its
    userinfo may end at any later "@" in the text. It reads as credentials
    only when the text holds one such "@" and the text after the ":"
    cannot be a port followed by words ("cache:6379. Ask
    ops@example.com"); otherwise the URL is masked whole through the last
    "@" and the host after it, never shown under the wrong host. A path may
    hold a space, and a query or fragment a space, a quote, an "&" or a
    line break, so the text after the first "?" or "#" past the host is
    masked to its end.
    """
    parts: list[str] = []
    end = 0
    while match := _SCHEME.search(text, end):
        parts.append(text[end : match.start()])
        rendered, end, host = _redact_url_at(text, match)
        parts.append(rendered)
        query = _QUERY_START.search(text, host)
        later = _SCHEME.search(text, end)
        # A "?" or "#" past the next URL's scheme is that URL's own.
        if query is None or query.end() == len(text) or (later and later.start() < query.start()):
            continue
        if query.start() >= end:
            parts.append(f"{text[end : query.end()]}***")
        return "".join(parts)
    return "".join(parts) + text[end:]


def _word_end(text: str, start: int = 0) -> int:
    """Where the word at ``start`` ends: at a space, a quote or the end."""
    found = _WORD_END.search(text, start)
    return found.start() if found else len(text)


def _may_be_a_port(text: str) -> bool:
    """Whether ``text``, from a URL's first ":" to its only "@", may be a
    port followed by a path or by words: digits, if any, then neither a
    letter nor the "@", and a space, a quote, "/", "?" or "#" after them.
    Or a port that is not a number, which SQLAlchemy reads as a password
    too, then a query or fragment: no space or quote before a "/", "?" or
    "#", and a "?" or "#" from there."""
    after = text.lstrip("0123456789")
    if after and not after[0].isalpha() and _PORT_END.search(after) is not None:
        return True
    end = _PORT_END.search(text)
    return end is not None and end[0] in "/?#" and any(c in text[end.start() :] for c in "?#")


def _redact_url_at(text: str, match: re.Match[str]) -> tuple[str, int, int]:
    """Render the URL whose ``scheme://`` is ``match``, where it ends, and
    where its query may start: past its host, or past its scheme when it is
    masked whole."""
    start = match.end()
    line = text[start:].partition("\n")[0]
    colon = line.find(":")
    word = line[: _word_end(line)]
    head = word[:colon] if 0 <= colon < len(word) else word
    # A password ends at an "@" after the ":", on its line or a later one. A
    # user name may hold anything but a "/", where SQLAlchemy and urllib end it.
    rest = text[start:] if colon >= 0 and "/" not in line[:colon] else line
    at = rest.find("@", colon + 1) if colon >= 0 else -1
    if at < 0 or "/" in head:
        end = start + len(word)
        if not (_SCHEME.search(word) and "@" in text[end:]):
            return _redact_broker_url(text[match.start() : end]), end, start
        # The URL inside the word may have a password, on this line or a later one.
        rest = text[start:]
    # "?", "#" or "[" may also start a query, a fragment or an IPv6 host.
    elif (
        colon < len(word)
        and rest.count("@") == 1
        and not any(c in head for c in "?#[")
        and not _may_be_a_port(rest[colon + 1 : at])
    ):
        host = rest[at + 1 : _word_end(rest, at + 1)]
        return (
            _redact_broker_url(f"{match.group()}***@{host}"),
            start + at + 1 + len(host),
            start + at + 1,
        )
    # Its query may start before an "@" or a ":" in one of its values, or in
    # what SQLAlchemy reads as its user name, where urllib ends it at a "?".
    return "<redacted broker URL>", start + _word_end(rest, rest.rfind("@") + 1), start


_URLLIB_NETLOC_END = re.compile(r"[/?#]")
_PORT_AND_PATH = re.compile(r"\d*[/?]")


def _driver_misreads_userinfo(url: str, *, redis: bool) -> bool:
    """Whether the driver of ``url`` would read part of its user name or
    password as the host, port or path, or the reverse, from the driver's own
    reading of it. Its errors print what it took for the host.

    redis-py (urllib) ends the userinfo at the first "/", "?" or "#", so an
    "@" after it means the password went on. SQLAlchemy ends a user name at a
    ":" or "/" and a password at its first "@": an "@" after that means the
    password went on, unless SQLAlchemy reads neither a host nor a password,
    as in a SQLite file's path or a socket URL: no reading puts a secret in a
    host it does not read. Without a password, SQLAlchemy reads the host's
    port, path or query up to a later "@" as one, and the host and its query
    or fragment as the user name: a password of digits up to a "/" or "?",
    a "?" in the password with an "=" after it, in the password, the host or
    the database name, or a "?", "#" or "[" in the user name may be that
    text. Any other "?" in a password passes: the query it could start holds
    no "key=value" before the URL's own query, so no option's value is read
    as the host.
    """
    if redis:
        try:
            parts = urlsplit(url)
        except ValueError:  # an unbalanced "[": redis-py refuses it without quoting it
            return False
        return "@" in parts.path + parts.query + parts.fragment
    try:
        raw = _sqlalchemy_url_as_written(url)
    except ValueError:  # refused for its port instead
        return False
    if raw is None:
        return False
    user, password = raw.username or "", raw.password or ""
    userinfo_ats = user.count("@") + 1 if raw.username is not None else 0
    if url.count("@") > userinfo_ats and (raw.host or raw.password is not None):
        return True
    # The options a "?" could start run on past the "@", through what SQLAlchemy
    # reads as the host and database name: an "=" there is a key=value's.
    options = password.partition("?")[2] + (raw.host or "") + (raw.database or "")
    return (
        ("?" in password and "=" in unquote(options))
        or _PORT_AND_PATH.match(password) is not None
        or any(c in user for c in "?#[")
    )


def _sqlalchemy_url_as_written(url: str) -> Any:
    """How SQLAlchemy splits ``url``, with its user name and password as
    written: "%25" keeps every "%" through the decoding. None when SQLAlchemy
    is not installed or cannot parse it; a ValueError when the text it reads
    as the port is not a number."""
    try:
        from sqlalchemy.engine import make_url
        from sqlalchemy.exc import ArgumentError
    except ImportError:
        return None
    try:
        return make_url(url.replace("%", "%25"))
    except ArgumentError:
        return None


def _port_is_a_number(url: str, *, redis: bool) -> bool:
    """Whether the text ``url``'s driver reads as the port, if any, is a number.
    A password written without "@host" after it is read as the port."""
    if redis:
        rest = url.partition("://")[2]
        host = _URLLIB_NETLOC_END.split(rest, 1)[0].rpartition("@")[2]
        _, bracket, bracketed = host.partition("[")
        port = (bracketed.partition("]")[2] if bracket else host).partition(":")[2]
        return not port or (port.isdigit() and port.isascii())
    try:
        _sqlalchemy_url_as_written(url)
    except ValueError:
        return False
    return True


def _refuse_misread_url(setting: str, url: object, *, redis: bool = False) -> None:
    """Raise when ``url``'s driver would misread it, never quoting the URL."""
    if not (isinstance(url, str) and "://" in url):
        return
    if _driver_misreads_userinfo(url, redis=redis):
        raise ConfigurationError(
            f"{setting} cannot be read as written: its driver would take part of the user "
            "name or password for the host, port or path, or the reverse, and show it in its "
            "errors, or the URL cannot be told apart from one its driver would misread so. "
            'Percent-encode "@", "/", "?" and "#" in the user name and password '
            '(%40, %2F, %3F, %23), a "[" in the user name as %5B, and an "@" after the host '
            "as %40."
        )
    if not _port_is_a_number(url, redis=redis):
        raise ConfigurationError(
            f"{setting} cannot be read as written: its port is not a number, and its driver "
            'would show that text in its errors. A password needs "@" and the host after it.'
        )


# (opened, also existing) SQLite files already announced in this process: one
# boot builds several engines from the same URL.
_announced_sqlite_files: set[tuple[str, str]] = set()


def _sqlalchemy_url(url: Any) -> Any:
    """``make_url``, reading a URL string as SQLAlchemy 2.1 does on 2.0 too: with
    its database name percent-decoded, so "%40" there is an "@". A port that is
    not a number raises a ValueError that leaves its text out, as SQLAlchemy's
    does not: a password written without "@host" after it is read as the port.
    A SQLite URL whose decoded path names a file that does not exist, while
    the path as written names one, raises a ConfigurationError: SQLite would
    create it empty; so does one whose decoded path holds a null byte. When
    both files exist, it logs a WARNING once per process. In
    URI mode both are the file SQLite opens, which decodes the path once more."""
    from sqlalchemy.engine import make_url

    if not isinstance(url, str):
        return make_url(url)
    try:
        parsed = make_url(url)
    except ValueError:
        parsed = None
    if parsed is None:
        # Raised outside the handler, so SQLAlchemy's error is not its __context__.
        raise ValueError("the URL's port is not a number")
    written = parsed.database
    if written and not _sqlalchemy_decodes_database():
        parsed = parsed.set(database=unquote(written))
    elif written and "%" in url:
        written = _sqlalchemy_url_as_written(url).database
    if written and parsed.database != written and parsed.get_backend_name() == "sqlite":
        if "\0" in (parsed.database or ""):
            # Every SQLite driver refuses a file name holding one.
            raise ConfigurationError(
                f'the SQLite path {written} holds "%00", which decodes to a null byte: '
                '"%" in a SQLite URL starts a percent-encoded character, as SQLAlchemy 2.1 '
                'reads it; write a literal "%" as "%25"'
            )
        new, old = _sqlite_file(parsed), _sqlite_file(parsed.set(database=written))
        if new and old and new != old and os.path.exists(old[0]):
            fix = (
                ', and SQLite decodes a URI\'s path once more; write each "%" in the path as'
                if new[1]
                else '; write a literal "%" as'
            )
            reason = (
                '"%" in a SQLite URL starts a percent-encoded character, as SQLAlchemy 2.1 '
                f'reads it{fix} "%25" to open that file'
            )
            if not os.path.exists(new[0]):
                raise ConfigurationError(
                    f"the SQLite file {new[0]} does not exist, but {old[0]} does: {reason}"
                )
            if (new[0], old[0]) not in _announced_sqlite_files:
                _announced_sqlite_files.add((new[0], old[0]))
                logger.warning(
                    "the SQLite URL opens %s, and %s exists too: %s instead", new[0], old[0], reason
                )
    return parsed


def _sqlite_file(parsed: Any) -> tuple[str, bool] | None:
    """The file SQLite opens for the SQLite URL ``parsed``, and whether SQLite
    decoded its name: SQLAlchemy hands a URI's path over after "file:", and
    SQLite decodes it up to a raw "?" or "#". None for a URI in memory or a URL
    SQLAlchemy refuses."""
    from sqlalchemy.exc import SQLAlchemyError

    # Only "uri" bears on the name. Without it SQLAlchemy 2.1 warns of any other
    # argument, as the engine already does once; hiding that here with
    # warnings.catch_warnings() would make the engine's warning repeat.
    probe = parsed.set(query={k: v for k, v in parsed.query.items() if k == "uri"})
    try:
        (name,), options = probe.get_dialect()().create_connect_args(probe)
    except (ImportError, ValueError, SQLAlchemyError):
        return None
    if not (options.get("uri") and name.startswith("file:")):
        return name, False
    if parsed.query.get("mode") == "memory":
        return None
    path = name[len("file:") :]
    if path.startswith("//"):  # an authority, which SQLite allows only empty or "localhost"
        path = "/" + path[2:].partition("/")[2]
    path = _QUERY_START.split(path, maxsplit=1)[0]
    return unquote(path, errors="surrogateescape").partition("\0")[0], True


def _sqlalchemy_decodes_database() -> bool:
    """Whether SQLAlchemy percent-decodes a URL's database name, as 2.1 does and 2.0 does not."""
    from sqlalchemy.engine import make_url

    return make_url("sqlite:///%25").database == "%"


def _rendered_url(url: Any) -> str:
    """``url`` as SQLAlchemy 2.1 renders it with its password hidden, on 2.0
    too: its database name percent-encoded, so an "@" there is not read as
    the end of a password. A URL SQLAlchemy cannot parse comes back as given."""
    from sqlalchemy.exc import SQLAlchemyError

    try:
        parsed = _sqlalchemy_url(url)
    except (ValueError, SQLAlchemyError):
        return str(url)
    if parsed.database and not _sqlalchemy_decodes_database():
        parsed = parsed.set(database=quote(parsed.database, safe=" +/"))
    return str(parsed.render_as_string(hide_password=True))


def _validate_connection_urls(data: dict[str, Any], broker: object) -> None:
    """Refuse the outbox URL and a built-in broker's URL when their driver
    would misread them, every source the adapter reads included."""
    _refuse_misread_url("outbox_url (env MODULITH_OUTBOX_URL)", data.get("outbox_url"))
    if broker not in ("database", "redis-streams"):
        return
    options = data.get("broker_options") or {}
    redis = broker == "redis-streams"
    sources: list[tuple[str, object]] = [
        ("MODULITH_BROKER_URL", os.environ.get("MODULITH_BROKER_URL")),
        ("broker_options.url", options.get("url")),
    ]
    if redis:
        sources.append(("REDIS_URL", os.environ.get("REDIS_URL")))
    else:
        sources.append(("MODULITH_BROKER_DSN", os.environ.get("MODULITH_BROKER_DSN")))
        sources.append(("broker_options.dsn", options.get("dsn")))
    for setting, url in sources:
        _refuse_misread_url(setting, url, redis=redis)


def _configured_broker_url(broker_options: object) -> str | None:
    """Return the effective connection URL while preserving URL/DSN precedence."""
    env_url = _env_str("MODULITH_BROKER_URL")
    if env_url is not None:
        return env_url if _looks_like_connection_url(env_url) else None
    env_dsn = _env_str("MODULITH_BROKER_DSN")
    if env_dsn is not None:
        return env_dsn
    if isinstance(broker_options, dict):
        url = broker_options.get("url")
        if isinstance(url, str) and url:
            return url if _looks_like_connection_url(url) else None
        dsn = broker_options.get("dsn")
        if isinstance(dsn, str) and dsn:
            return dsn
    return None


def _looks_like_connection_url(value: str) -> bool:
    """Distinguish URL syntax from the SHM adapter's plain path compatibility alias."""
    try:
        parsed = urlsplit(value)
    except ValueError:
        return True
    return bool(parsed.scheme and "://" in value)


def _validate_shm_broker_options(options: dict[str, Any]) -> None:
    """Validate every built-in SHM option before adapter construction."""
    for name in ("state_dir", "sqlite_path", "hint_path", "shm_name", "url"):
        if name in options and (not isinstance(options[name], str) or not options[name].strip()):
            raise ConfigurationError(f"broker_options.{name} must be a non-empty filesystem path")
    for name in ("sqlite_path", "hint_path"):
        if name in options and "://" in options[name]:
            raise ConfigurationError(
                f"broker_options.{name} must be a filesystem path, not a URL. "
                "Use state_dir to choose the directory, or broker='database' with "
                "broker_options.url for a database URL."
            )

    env_url = _env_str("MODULITH_BROKER_URL")
    option_url = options.get("url")
    configured_url = (
        env_url
        if env_url is not None
        else option_url
        if isinstance(option_url, str) and option_url
        else None
    )
    if env_url is None and (
        _env_str("MODULITH_BROKER_DSN") is not None
        or (configured_url is None and options.get("dsn"))
    ):
        raise ConfigurationError(
            "broker='shm' does not accept a DSN; use state_dir, sqlite_path, and hint_path instead."
        )

    if configured_url is not None and _looks_like_connection_url(configured_url):
        raise ConfigurationError(
            "broker='shm' accepts only filesystem paths, not SQLAlchemy or "
            "network URLs. Use state_dir/sqlite_path/hint_path, or select "
            "broker='database' for a database URL."
        )

    _validate_shm_int_option(
        options,
        "shm_capacity",
        maximum=_SHM_MAX_HINT_CAPACITY,
    )
    _validate_max_payload_bytes(options.get("max_payload_bytes"), maximum=_SHM_MAX_PAYLOAD_BYTES)
    _validate_shm_int_option(
        options,
        "max_store_bytes",
        maximum=_SHM_MAX_STORE_BYTES,
    )
    _validate_shm_int_option(
        options,
        "batch_size",
        maximum=_SHM_MAX_CLAIM_BATCH_SIZE,
    )
    _validate_shm_int_option(
        options,
        "dispatch_concurrency",
        maximum=_SHM_MAX_DISPATCH_CONCURRENCY,
    )
    _validate_shm_int_option(
        options,
        "max_delivery_attempts",
        maximum=_SHM_MAX_DELIVERY_ATTEMPTS,
    )
    for name in (
        "poll_interval_ms",
        "reclaim_stale_seconds",
        "retention_age_seconds",
        "orphan_retention_seconds",
    ):
        _validate_shm_float_option(options, name, allow_zero=False)
    _validate_shm_float_option(options, "prune_interval_seconds", allow_zero=True)
    _validate_retry_backoff_options(options)

    if "sqlite_synchronous" in options:
        value = options["sqlite_synchronous"]
        if type(value) is not str or value.upper() not in _SHM_SYNCHRONOUS_MODES:
            raise ConfigurationError(
                f"broker_options.sqlite_synchronous must be NORMAL or FULL, got {value!r}"
            )
    if "completion_mode" in options:
        value = options["completion_mode"]
        if type(value) is not str or value not in _SHM_COMPLETION_MODES:
            raise ConfigurationError(
                "broker_options.completion_mode must be one of "
                f"{sorted(_SHM_COMPLETION_MODES)}, got {value!r}"
            )


def _validate_max_payload_bytes(
    value: object,
    *,
    source: str = "broker_options",
    maximum: int = MAX_PAYLOAD_BYTES,
) -> int | None:
    """Return the payload cap held in ``value``, or None when it is unset or blank.

    The one range check every reader of ``max_payload_bytes`` shares: the
    config loader for every broker, the SHM adapter and the consume-side
    resolver in ``serializers.py``. Only an int or a numeric string counts: a
    bool or float would otherwise truncate (``True`` to 1, ``2.9`` to 2).
    """
    number: int | None = None
    if type(value) is int:
        number = value
    elif type(value) is str:
        if not value.strip():
            return None
        try:
            number = int(value)
        except ValueError:
            pass
    elif value is None:
        return None
    if number is None or not 1 <= number <= maximum:
        raise ConfigurationError(
            f"max_payload_bytes must be an integer from 1 to {maximum}, "
            f"got {value!r} (set by {source})"
        )
    return number


def _validate_shm_int_option(
    options: dict[str, Any],
    name: str,
    *,
    maximum: int,
) -> None:
    if name not in options:
        return
    value = options[name]
    if type(value) is int:
        number = value
    elif type(value) is str:
        try:
            number = int(value)
        except ValueError as exc:
            raise ConfigurationError(
                f"broker_options.{name} must be an integer from 1 to {maximum}, got {value!r}"
            ) from exc
    else:
        raise ConfigurationError(
            f"broker_options.{name} must be an integer from 1 to {maximum}, got {value!r}"
        )
    if not 1 <= number <= maximum:
        raise ConfigurationError(
            f"broker_options.{name} must be an integer from 1 to {maximum}, got {value!r}"
        )


def _validate_retry_backoff_options(options: dict[str, Any]) -> None:
    # Each value alone: the environment can still set the other bound, so the
    # brokers' constructors compare base and cap (_validate_retry_backoff).
    for name in ("retry_backoff_base_seconds", "retry_backoff_cap_seconds"):
        if name in options:
            _retry_backoff_seconds(options[name], f"broker_options.{name}")


def _retry_backoff_seconds(value: object, name: str) -> float:
    number = math.nan
    if isinstance(value, int | float | str) and not isinstance(value, bool):
        try:
            number = float(value)
        except ValueError:
            pass
    if not (math.isfinite(number) and 0 < number <= MAX_RETRY_BACKOFF_SECONDS):
        raise ConfigurationError(
            f"{name} must be a positive number of seconds no greater than "
            f"{MAX_RETRY_BACKOFF_SECONDS:g} (one day), got {value!r}"
        )
    return number


def _validate_retry_backoff(base: object, cap: object) -> tuple[float, float]:
    """Return a broker consumer's failure backoff as (base, cap) seconds."""
    base_s = _retry_backoff_seconds(base, "retry_backoff_base_seconds")
    cap_s = _retry_backoff_seconds(cap, "retry_backoff_cap_seconds")
    if base_s > cap_s:
        raise ConfigurationError(
            f"retry_backoff_base_seconds ({base!r}) must not exceed "
            f"retry_backoff_cap_seconds ({cap!r})"
        )
    return base_s, cap_s


def _validate_shm_float_option(
    options: dict[str, Any],
    name: str,
    *,
    allow_zero: bool,
) -> None:
    if name not in options:
        return
    value = options[name]
    if isinstance(value, bool):
        number = math.nan
    else:
        try:
            number = float(value)
        except (TypeError, ValueError):
            number = math.nan
    minimum_valid = number >= 0 if allow_zero else number > 0
    if not math.isfinite(number) or not minimum_valid:
        qualifier = "non-negative" if allow_zero else "positive"
        raise ConfigurationError(
            f"broker_options.{name} must be a finite {qualifier} number, got {value!r}"
        )


# Configuration fields that hold tables of options rather than scalars.
# They have no MODULITH_* env var (see _read_env_vars) and get a dedicated
# type check in _validate.
_DICT_FIELDS = frozenset({"outbox_options", "broker_options", "workers", "subscriptions"})

# Mapping of subtable name -> Configuration dict-field name. The canonical
# spellings are the field names themselves; "broker" is kept as an alias for
# broker_options because TOML forbids the scalar broker *name* and a broker
# subtable sharing one key, so a file using only the subtable form is
# unambiguous. An "outbox" subtable is NOT an alias — it is rejected loudly
# (see _read_pyproject).
_SUBTABLE_FIELD = {
    "outbox_options": "outbox_options",
    "broker": "broker_options",
    "broker_options": "broker_options",
    "workers": "workers",
    "subscriptions": "subscriptions",
}

# Subtables reserved for future modulith versions. These are the ONLY
# subtable names that are dropped silently — a documented no-op so a
# future-compatible pyproject still bootstraps on today's modulith.
# "verify" is a partial exception: its disabled_rules key is already wired
# to Configuration.verify_disabled_rules (see _read_pyproject); every other
# key in that subtable (mode, baseline, ...) remains a silent no-op.
_RESERVED_SUBTABLES = frozenset({"verify"})


def _read_pyproject() -> dict[str, Any]:
    """Read [tool.modulith] from pyproject.toml. Returns {} if absent.

    The documented pyproject.toml convention uses subtables for compound
    options (``[tool.modulith.outbox_options]`` for outbox tuning,
    ``[tool.modulith.broker_options]`` for broker connection settings,
    ``[tool.modulith.workers]`` for per-module worker counts, and
    ``[tool.modulith.subscriptions]`` for broker targets). TOML parses these
    as nested dicts under the ``modulith`` key. We separate scalar keys (which
    map directly to Configuration fields) from subtables (which map to
    dict-typed fields like outbox_options, broker_options, workers, and
    subscriptions) so users can write idiomatic TOML without hitting the
    "unknown config key" guard.

    Loud-error contract:
      * A pyproject.toml that fails to parse — including the duplicate-key
        collision TOML raises when one key is written as both a scalar and
        a table — raises ConfigurationError. Silently skipping it would
        discard the entire [tool.modulith] table, reverting every setting
        (including ``production = true``) to defaults with zero warning.
      * ``[tool.modulith.outbox_options]`` is the ONLY outbox options
        subtable. A ``[tool.modulith.outbox]`` subtable raises, pointing at
        ``outbox_options`` ("outbox" is the scalar adapter name).
      * Two subtables configuring the same field (``broker`` and
        ``broker_options``) raise instead of silently overwriting.
      * A subtable spelled close to a real one (e.g. ``worker`` for
        ``workers``) raises with a "did you mean" hint; a subtable naming
        a scalar option raises too.

    Only genuinely unknown subtables — plus the reserved ``verify`` table
    (see ``_RESERVED_SUBTABLES``) — are dropped silently: the bootstrap must
    succeed against a future-compatible pyproject even if the running
    modulith version doesn't yet recognize every option.
    """
    path = _find_pyproject()
    if path is None:
        return {}
    try:
        data = tomllib.loads(_read_pyproject_bytes(path).decode())
    except tomllib.TOMLDecodeError as exc:
        message = f"failed to parse {path}: {exc}"
        if "Cannot overwrite a value" in str(exc):
            message += (
                ". TOML allows a key once, and not as both a scalar and a table: "
                '`outbox = "postgres"` cannot coexist with a `[tool.modulith.outbox]` '
                "subtable (outbox tuning belongs in [tool.modulith.outbox_options])."
            )
        raise ConfigurationError(message) from exc
    except OSError as exc:
        raise ConfigurationError(
            f"could not read {path}: {exc}. Refusing to continue with default "
            "configuration — the unreadable file may declare settings such as "
            "production = true."
        ) from exc

    tool = data.get("tool", {})
    if not isinstance(tool, dict):
        raise ConfigurationError(f"[tool] must be a table, got {type(tool).__name__}: {tool!r}")
    raw = tool.get("modulith", {})
    if not isinstance(raw, dict):
        raise ConfigurationError(
            f"[tool.modulith] must be a table, got {type(raw).__name__}: {raw!r}"
        )
    if not raw:
        return {}

    result: dict[str, Any] = {}
    for key, value in raw.items():
        if not isinstance(value, dict):
            # Scalar: pass through. _validate catches unknown scalar keys.
            result[key] = value
            continue
        if key == "verify":
            # Reserved subtable (see _RESERVED_SUBTABLES), but disabled_rules
            # is the one key already wired to a Configuration field — everything
            # else in [tool.modulith.verify] stays a silent forward-compat no-op.
            if "disabled_rules" in value:
                result["verify_disabled_rules"] = value["disabled_rules"]
            continue
        field_name = _resolve_subtable(key, already_mapped=set(result))
        if field_name is not None:
            result[field_name] = value
    return result


def _resolve_subtable(key: str, *, already_mapped: set[str]) -> str | None:
    """Map one [tool.modulith.<key>] subtable to its Configuration field.

    Returns the dict-typed field name to assign, None for the documented
    silent drops (reserved + genuinely unknown subtables), and raises
    ConfigurationError for everything a user plausibly meant but got wrong
    (an ``outbox`` subtable, colliding spellings, a scalar option
    written as a table, a typo of a real subtable).
    """
    if key == "outbox":
        raise ConfigurationError(
            "[tool.modulith.outbox] is not a valid subtable: `outbox` is "
            'the scalar adapter name (e.g. outbox = "postgres"). Put '
            "outbox tuning in [tool.modulith.outbox_options] instead."
        )

    field_name = _SUBTABLE_FIELD.get(key)
    if field_name is not None:
        if field_name in already_mapped:
            raise ConfigurationError(
                f"[tool.modulith.{key}] collides with another subtable that "
                f"also configures {field_name!r} — use only "
                f"[tool.modulith.{field_name}]."
            )
        return field_name

    if key in _RESERVED_SUBTABLES:
        # Reserved for a future modulith version — documented no-op.
        return None

    scalar_fields = {f.name for f in fields(Configuration) if f.name not in _DICT_FIELDS} - {
        "explicit_keys"
    }
    if key in scalar_fields:
        raise ConfigurationError(
            f"[tool.modulith.{key}] is not a table: {key!r} is a scalar "
            f"option — write it as `{key} = ...` under [tool.modulith]."
        )

    # A typo of a real subtable must fail as loudly as a typo'd scalar key
    # does; only genuinely unknown names stay silent forward-compat space.
    candidates = sorted(set(_SUBTABLE_FIELD) | _RESERVED_SUBTABLES)
    close = difflib.get_close_matches(key, candidates, n=1)
    if close:
        raise ConfigurationError(
            f"Unknown config subtable [tool.modulith.{key}] — did you mean "
            f"[tool.modulith.{close[0]}]? Known subtables: {candidates}"
        )

    close_scalar = difflib.get_close_matches(key, sorted(scalar_fields), n=1)
    if close_scalar:
        raise ConfigurationError(
            f"Unknown config subtable [tool.modulith.{key}] — did you mean the "
            f"scalar option {close_scalar[0]!r} under [tool.modulith]?"
        )
    return None


def _find_pyproject() -> Path | None:
    """Walk up from cwd looking for pyproject.toml. Returns first match.

    The file decides which package gets imported, so a match above the cwd
    must be at least as protected as the cwd itself (see
    ``_reject_untrusted_pyproject``). The cwd's own file is trusted: running a
    command in a directory is the choice to trust it.
    """
    candidate = next(_pyproject_candidates(), None)
    if candidate is not None and candidate.parent != Path.cwd():
        _reject_untrusted_pyproject(candidate, candidate.stat())
    return candidate


def _pyproject_candidates() -> Iterator[Path]:
    """Each pyproject.toml from the cwd up, nearest first; read one with
    ``_read_pyproject_bytes``, which refuses an untrusted one."""
    current = Path.cwd()
    for parent in (current, *current.parents):
        candidate = parent / "pyproject.toml"
        if candidate.is_file():
            yield candidate


def _read_pyproject_bytes(path: Path) -> bytes:
    """Read a pyproject.toml found walking up from the cwd.

    One above the cwd is checked as the file actually opened, so it cannot be
    swapped between the check and the read. Raises OSError.
    """
    with path.open("rb") as file:
        if path.parent != Path.cwd():
            _reject_untrusted_pyproject(path, os.fstat(file.fileno()))
        return file.read()


def _symlinks_followed(path: Path) -> list[Path]:
    """Each symlink resolving ``path`` goes through, in order, each named by
    its real location. Raises OSError for a symlink loop."""
    links: list[Path] = []
    resolved = Path(path.anchor)
    pending = list(path.parts[1:])
    while pending:
        part = pending.pop(0)
        if part == "..":
            resolved = resolved.parent
            continue
        candidate = resolved / part
        if not candidate.is_symlink():
            resolved = candidate
            continue
        links.append(candidate)
        if len(links) > 40:  # Linux's own limit
            raise OSError(errno.ELOOP, os.strerror(errno.ELOOP), str(path))
        target = Path(os.readlink(candidate))
        if target.is_absolute():
            resolved = Path(target.anchor)
        pending[:0] = target.parts[1:] if target.is_absolute() else target.parts
    return links


def _others_write(path: Path, info: os.stat_result, uids: Set[int], gids: Set[int]) -> str | None:
    """How a user outside ``uids`` and ``gids`` may write to ``path``, or None:
    through the mode bits or a Linux POSIX ACL entry. A sticky directory lets
    them replace only their own entries."""
    from .adapters._state_path import _ACL_GROUP, _ACL_MASK, _ACL_USER, _ACL_WRITE

    mode = info.st_mode
    if stat.S_ISDIR(mode) and mode & stat.S_ISVTX:
        return None
    if mode & stat.S_IWOTH:
        return "is writable by every user"
    if mode & stat.S_IWGRP and info.st_gid not in gids:
        return f"is writable by the users of group {info.st_gid}"
    if sys.platform != "linux":
        return None
    # _acl_lets_others_write's parse, which judges for the current user's ids.
    try:
        acl = os.getxattr(path, "system.posix_acl_access", follow_symlinks=False)
    except OSError:
        return None
    entries = [struct.unpack_from("<HHI", acl, offset) for offset in range(4, len(acl) - 7, 8)]
    mask = next((perm for tag, perm, _ in entries if tag == _ACL_MASK), _ACL_WRITE)
    if any(
        perm & mask & _ACL_WRITE
        and ((tag == _ACL_USER and who not in uids) or (tag == _ACL_GROUP and who not in gids))
        for tag, perm, who in entries
    ):
        return "has an ACL entry giving other users write access"
    return None


def _reject_untrusted_pyproject(path: Path, opened: os.stat_result) -> None:
    """Refuse a pyproject.toml above the cwd that is less protected than the cwd.

    ``opened`` describes the file itself (a symlink's target). Whoever owns the
    cwd, or can write to it by its mode bits, already controls the code being
    run, so the same user owning or writing the file above adds nothing: a
    container's root in a subdirectory of a project bind-mounted from another
    user, a CI clone or a mounted drive whose every directory is 0777. The
    sticky bit takes that control away from everyone but the owner, so other
    users' files stay refused above a cwd such as /tmp.

    Beside the current user and root, then, only the cwd's owner may own the
    file, a symlink on the way to it, or the directory holding any of those.
    No other user may write to the file or those directories, through the mode
    bits or a POSIX ACL entry, except through a group the user runs in (the
    umask 002 layout) or one the cwd is writable by. A directory with the
    sticky bit, like /tmp, passes. Whether a file's owner is a member of the
    cwd's group is not looked up.
    """
    if os.name != "posix":
        return
    cwd = Path.cwd().lstat()
    shared = not cwd.st_mode & stat.S_ISVTX
    if shared and cwd.st_mode & stat.S_IWOTH:
        return
    euid, egid = os.geteuid(), os.getegid()
    cwd_gids = {cwd.st_gid} if shared and cwd.st_mode & stat.S_IWGRP else set[int]()
    trusted, trusted_gids = {euid, 0, cwd.st_uid}, {egid} | cwd_gids

    links = [(link, link.lstat()) for link in _symlinks_followed(path)]
    target = Path(os.path.realpath(path)) if links else path
    subject = f"its target {target}" if links else "it"
    holders = [
        (item, item.lstat())
        for item in dict.fromkeys((path.parent, *(link.parent for link, _ in links), target.parent))
    ]
    foreign = [
        (item, info)
        for item, info in [*links, (target, opened), *holders]
        if info.st_uid not in trusted
    ]
    foreign_link = next((link for link, _ in foreign if link in dict(links)), None)
    grant = _others_write(target, opened, trusted, trusted_gids)
    owner: int | None = None
    if foreign_link is not None:
        owner = dict(links)[foreign_link].st_uid
        which = (
            "it is a symlink"
            if foreign_link == path
            else f"the symlink {foreign_link} it resolves through is"
        )
        problem = f"{which} owned by uid {owner}"
    elif opened.st_uid not in trusted:
        owner = opened.st_uid
        problem = f"{subject} is owned by uid {owner}"
    elif grant is not None:
        problem = f"{subject} {grant}"
    else:
        for holder, info in holders:
            which = "its directory" if holder == path.parent else "the directory"
            if info.st_uid not in trusted:
                owner = info.st_uid
                problem = f"{which} {holder} is owned by uid {owner}"
                break
            grant = _others_write(holder, info, trusted, trusted_gids)
            if grant is not None:
                detail = (
                    f"mode {stat.S_IMODE(info.st_mode):04o}, uid {info.st_uid}, gid {info.st_gid}"
                )
                if "ACL" in grant:
                    detail += f", and it {grant}"
                problem = f"{which} {holder} lets other users replace it ({detail})"
                break
        else:
            return
    if owner is not None:
        allowed = (
            [f"the current user (uid {euid})", "root"] if euid else ["the current user (root)"]
        )
        if cwd.st_uid not in {euid, 0}:
            allowed.append(f"the current directory's owner (uid {cwd.st_uid})")
        problem += f", not {' or '.join(allowed)}"

    # The advice names every change the checks above need, as they run for the
    # user it says to run modulith as, so following it does not meet a second
    # refusal for the next symlink, file or directory.
    def named(items: list[tuple[Path, os.stat_result]]) -> str:
        return " and ".join(
            f"the symlink {item}" if stat.S_ISLNK(info.st_mode) else str(item)
            for item, info in items
        )

    def chmod(uid: int, gid: int) -> tuple[str, ...]:
        return tuple(
            str(item)
            for item, info in [(target, opened), *holders]
            if _others_write(item, info, {uid, 0, cwd.st_uid}, {gid} | cwd_gids)
        )

    def after_chmod(items: tuple[str, ...], action: str) -> str:
        return f"chmod go-w {' '.join(items)}, then {action}" if items else action

    if not foreign:
        items = chmod(euid, egid)
        whose = "their owners write to them" if len(items) > 1 else "its owner write to it"
        remedy = f"let only {whose}: chmod go-w {' '.join(items)}"
    elif euid:
        action = f"make the current user or root own {named(foreign)}"
        remedy = after_chmod(chmod(euid, egid), action)
    else:
        options: list[tuple[tuple[str, ...], str]] = []
        # Root is not told to take over the directories of another user's
        # project, but to run modulith as their owner.
        owners = [info.st_uid for _, info in foreign if stat.S_ISDIR(info.st_mode)]
        uids = {info.st_uid for _, info in foreign}
        runner = owners[0] if owners else uids.pop() if len(uids) == 1 else None
        if runner is not None:
            gid = next(info.st_gid for _, info in foreign if info.st_uid == runner)
            user = f"(in a container, --user {runner}:{gid})"
            others = [(item, info) for item, info in foreign if info.st_uid != runner]
            action = f"run modulith as its owner {user}"
            if others:
                action = f"make uid {runner} own {named(others)}, then run modulith as uid {runner} {user}"
            options.append((chmod(runner, gid), action))
        if not owners:
            options.append((chmod(euid, egid), f"make root own {named(foreign)}"))
        if len({items for items, _ in options}) == 1:
            remedy = after_chmod(options[0][0], " or ".join(action for _, action in options))
        else:
            remedy = " or ".join(after_chmod(items, action) for items, action in options)
    # No "run modulith from there": the working directory's own file is
    # trusted, so that would import this same file.
    raise ConfigurationError(
        f"refusing {path}: it is above the current directory and {problem}, so "
        "another user could have placed it to choose the package modulith imports. "
        f"If you did not create it, delete it; otherwise {remedy}."
    )


# Accepted spellings for boolean env vars (case-insensitive, stripped).
_ENV_TRUE = ("1", "true", "yes")
_ENV_FALSE = ("0", "false", "no")


def _is_broker_target(value: object) -> bool:
    """Return whether value is a non-empty ``scheme:destination`` string."""
    if type(value) is not str:
        return False
    scheme, destination = _split_broker_target(value)
    return bool(scheme and destination)


def _env_str(name: str) -> str | None:
    """Return the env var's value, or None when it is unset, empty, or whitespace-only.

    Empty-string-is-unset is a documented contract, not an accident of
    truthiness: templated deployments commonly render ``MODULITH_X=""``
    when the source variable is missing (e.g. ``MODULITH_PRODUCTION=
    ${DEPLOY_ENV_IS_PROD}`` with the interpolation variable unset), and
    honoring "" as an explicit value would inject nonsense config such as
    ``package=""``. Whitespace-only values (``MODULITH_X="   "``) get the
    same treatment, matching ``_env_bool``'s stripped comparison —
    a value is never returned verbatim without first checking it holds
    something other than whitespace.
    """
    val = os.environ.get(name)
    if val is None or val.strip() == "":
        return None
    return val


def _env_bool(name: str) -> bool | None:
    """Strictly parse a boolean env var; None means unset (or empty).

    Accepts 1/true/yes for True and 0/false/no for False, case-insensitive
    with surrounding whitespace stripped. Any other non-empty value raises
    ConfigurationError: silently coercing garbage (e.g. a typo'd "ture") to
    False would flip safety-relevant settings like MODULITH_PRODUCTION off
    without a trace.
    """
    raw = _env_str(name)
    if raw is None:
        return None
    val = raw.strip().lower()
    if val == "":
        return None  # whitespace-only counts as unset, same as empty
    if val in _ENV_TRUE:
        return True
    if val in _ENV_FALSE:
        return False
    raise ConfigurationError(
        f"{name}={raw!r} is not a valid boolean. Use one of "
        f"{'/'.join(_ENV_TRUE)} for true or {'/'.join(_ENV_FALSE)} for "
        "false, or unset the variable."
    )


def _read_env_vars() -> dict[str, Any]:
    """Read MODULITH_* environment variables.

    Standard 12-factor pattern: every *scalar* Configuration field has a
    matching env var. A variable set to the empty string is treated as
    unset (see _env_str). Booleans are parsed strictly: 1/true/yes and
    0/false/no (case-insensitive, stripped); any other non-empty value
    raises ConfigurationError (see _env_bool). The dict-typed fields
    (outbox_options, broker_options, workers, subscriptions) have no env
    var — they come from the [tool.modulith.*] subtables in pyproject.toml.
    """
    result: dict[str, Any] = {}
    string_vars = (
        ("MODULITH_PACKAGE", "package"),
        ("MODULITH_CONTRACTS_MODULE", "contracts_module"),
        ("MODULITH_OUTBOX", "outbox"),
        ("MODULITH_OUTBOX_URL", "outbox_url"),
        ("MODULITH_TOPOLOGY", "topology"),
        ("MODULITH_BROKER", "broker"),
        ("MODULITH_SUBSCRIPTION_SOURCE", "subscription_source"),
        ("MODULITH_ACTUATOR_MODE", "actuator_mode"),
    )
    for env_name, field_name in string_vars:
        if (val := _env_str(env_name)) is not None:
            result[field_name] = val
    bool_vars = (
        ("MODULITH_PRODUCTION", "production"),
        ("MODULITH_AUTO_DISCOVER", "auto_discover"),
        ("MODULITH_OBSERVABILITY", "observability"),
        ("MODULITH_VERIFY_MANIFESTS", "verify_manifests"),
        ("MODULITH_STRICT_BOUNDARIES", "strict_boundaries"),
    )
    for env_name, field_name in bool_vars:
        if (flag := _env_bool(env_name)) is not None:
            result[field_name] = flag
    if (port_base := _env_str("MODULITH_WORKER_PORT_BASE")) is not None:
        try:
            result["worker_port_base"] = int(port_base)
        except ValueError:
            raise ConfigurationError(
                f"MODULITH_WORKER_PORT_BASE must be an integer (worker_port_base), "
                f"got {port_base!r}"
            ) from None
    if (liveness := _env_str("MODULITH_WORKER_LIVENESS_TIMEOUT_SECONDS")) is not None:
        try:
            result["worker_liveness_timeout_seconds"] = float(liveness)
        except ValueError:
            raise ConfigurationError(
                "MODULITH_WORKER_LIVENESS_TIMEOUT_SECONDS must be a number of seconds "
                f"(worker_liveness_timeout_seconds), got {liveness!r}"
            ) from None
    return result


_COMPLETION_MODES = ("update", "delete", "archive")
_POSITIVE_SECONDS_KEYS = (
    "claim_lease_seconds",
    "retry_interval_seconds",
    "retry_stale_seconds",
    "max_retry_backoff_seconds",
)
_POSITIVE_INTEGER_KEYS = ("claim_batch_size", "dead_letter_after_attempts")
_OUTBOX_OPTION_KEYS = frozenset(
    {"claim_strategy", "completion_mode", "sqlite_wal", "pool_pre_ping"}
    | set(_POSITIVE_SECONDS_KEYS)
    | set(_POSITIVE_INTEGER_KEYS)
)


def _validate_outbox_options(options: dict[str, Any]) -> None:
    """Validate the keys of [tool.modulith.outbox_options] that
    ``Runtime.bind_configured_outbox`` forwards to ``outbox.configure()``
    (claim, retry, dead-letter and completion settings), plus the
    ``sqlite_wal`` flag it applies to a SQLite engine and the ``pool_pre_ping``
    flag it applies to a PostgreSQL or MySQL one, when present. Neither is
    checked against ``outbox_url``: the other databases ignore each, so one
    pyproject can serve a SQLite development setup and a Postgres deployment.
    Any other key is rejected with a "did you mean" hint:
    a misspelled or obsolete tuning key would otherwise be dropped silently.
    """
    unknown = {str(key) for key in options} - _OUTBOX_OPTION_KEYS
    if unknown:
        raise ConfigurationError(
            _unknown_keys_message("outbox_options keys", unknown, _OUTBOX_OPTION_KEYS)
        )
    if "claim_strategy" in options and options["claim_strategy"] not in VALID_CLAIM_STRATEGIES:
        raise ConfigurationError(
            "outbox_options.claim_strategy must be one of "
            f"{VALID_CLAIM_STRATEGIES}, got {options['claim_strategy']!r}"
        )
    if "completion_mode" in options and options["completion_mode"] not in _COMPLETION_MODES:
        raise ConfigurationError(
            "outbox_options.completion_mode must be one of "
            f"{_COMPLETION_MODES}, got {options['completion_mode']!r}"
        )
    for key in _POSITIVE_SECONDS_KEYS:
        if key in options:
            value = options[key]
            # bool is an int subclass; isinstance(True, (int, float)) is True, so
            # it must be excluded explicitly or `claim_lease_seconds = true` would
            # silently pass as 1.0.
            valid = isinstance(value, (int, float)) and not isinstance(value, bool)
            if not valid or not (0 < value < float("inf")):
                raise ConfigurationError(
                    f"outbox_options.{key} must be a finite number greater than 0, got {value!r}"
                )
    if (
        "claim_lease_seconds" in options
        and options["claim_lease_seconds"] > MAX_CLAIM_LEASE_SECONDS
    ):
        raise ConfigurationError(
            f"outbox_options.claim_lease_seconds must be at most {MAX_CLAIM_LEASE_SECONDS} "
            f"seconds (one day), got {options['claim_lease_seconds']!r}"
        )
    for key in _POSITIVE_INTEGER_KEYS:
        if key in options:
            value = options[key]
            if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
                raise ConfigurationError(
                    f"outbox_options.{key} must be a positive integer, got {value!r}"
                )
    for key in ("sqlite_wal", "pool_pre_ping"):
        if key in options and type(options[key]) is not bool:
            raise ConfigurationError(
                f"outbox_options.{key} must be true or false, got {options[key]!r}"
            )


_REDIS_STREAM_LEN_OPTIONS = frozenset({"max_stream_len", "dlq_max_stream_len"})


def _validate_redis_broker_options(options: dict[str, Any]) -> None:
    """Reject Redis settings that would disable delivery safety guarantees."""
    for name in (
        "max_stream_len",
        "dlq_max_stream_len",
        "poll_block_ms",
        "reclaim_min_idle_ms",
        "max_delivery_attempts",
    ):
        if name not in options:
            continue
        value = options[name]
        if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
            raise ConfigurationError(
                f"broker_options.{name} must be a positive integer, got {value!r}"
            )
        if name in _REDIS_STREAM_LEN_OPTIONS and value > MAX_REDIS_STREAM_LEN:
            raise ConfigurationError(
                f"broker_options.{name} must be at most {MAX_REDIS_STREAM_LEN}, got {value!r}"
            )
    _validate_retry_backoff_options(options)


# Mirror modulith/adapters/db_broker.py's _COMPLETION_MODES /
# _NO_SUBSCRIBER_POLICIES / _ORPHAN_REPLAY_POLICIES. Duplicated (not
# imported) because that adapter already imports from this module
# (DEFAULT_BROKER_DB_FILENAME) — importing back here would cycle.
_DATABASE_COMPLETION_MODES = frozenset({"delete", "mark"})
_DATABASE_NO_SUBSCRIBER_POLICIES = frozenset({"error", "store", "wait"})
_DATABASE_ORPHAN_REPLAY_POLICIES = frozenset({"ttl_all_groups", "first_groups", "expected_groups"})
_SQL_SCHEMA_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


def _validate_sql_schema(value: object, *, option_name: str) -> str:
    if type(value) is not str or _SQL_SCHEMA_RE.fullmatch(value) is None:
        raise ConfigurationError(
            f"{option_name} must be a valid unquoted SQL identifier "
            f"(letters, digits, underscore, not starting with a digit), got {value!r}"
        )
    return value


def _expected_groups_target(target: str) -> str:
    """The target an ``expected_consumer_groups`` key names, as a database consumer's
    target is normalized: whitespace stripped and a leading ``database:`` scheme dropped.

    Empty when nothing is left, which both validators reject.
    """
    scheme, destination = _split_broker_target(target)
    return destination if scheme == "database" else target.strip()


def _validate_database_broker_options(options: dict[str, Any]) -> None:
    """Validate the 'database' broker's options at config-load time.

    Without this, these same shapes are only checked later, at
    ``DatabaseBroker`` construction during plugin bootstrap (see
    ``modulith/adapters/db_broker.py``'s ``_validate_choice``,
    ``_positive_finite_float``, and ``_validate_expected_consumer_groups``)
    — a validation-timing asymmetry against the shm/redis brokers, which
    both fail fast here in ``_validate``.
    """
    if "sqlite_synchronous" in options:
        value = options["sqlite_synchronous"]
        if type(value) is not str or value.upper() not in _SHM_SYNCHRONOUS_MODES:
            raise ConfigurationError(
                f"broker_options.sqlite_synchronous must be NORMAL or FULL, got {value!r}"
            )
    if "completion_mode" in options:
        value = options["completion_mode"]
        if type(value) is not str or value not in _DATABASE_COMPLETION_MODES:
            raise ConfigurationError(
                "broker_options.completion_mode must be one of "
                f"{sorted(_DATABASE_COMPLETION_MODES)}, got {value!r}"
            )
    if "no_subscriber_policy" in options:
        value = options["no_subscriber_policy"]
        if type(value) is not str or value not in _DATABASE_NO_SUBSCRIBER_POLICIES:
            raise ConfigurationError(
                "broker_options.no_subscriber_policy must be one of "
                f"{sorted(_DATABASE_NO_SUBSCRIBER_POLICIES)}, got {value!r}"
            )
    if "orphan_replay_policy" in options:
        value = options["orphan_replay_policy"]
        if type(value) is not str or value not in _DATABASE_ORPHAN_REPLAY_POLICIES:
            raise ConfigurationError(
                "broker_options.orphan_replay_policy must be one of "
                f"{sorted(_DATABASE_ORPHAN_REPLAY_POLICIES)}, got {value!r}"
            )
    if "busy_timeout_ms" in options:
        value = options["busy_timeout_ms"]
        if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
            raise ConfigurationError(
                f"broker_options.busy_timeout_ms must be a positive integer, got {value!r}"
            )
    if "pool_pre_ping" in options and type(options["pool_pre_ping"]) is not bool:
        raise ConfigurationError(
            f"broker_options.pool_pre_ping must be true or false, got {options['pool_pre_ping']!r}"
        )
    if "schema" in options:
        _validate_sql_schema(options["schema"], option_name="broker_options.schema")
    for name in (
        "no_subscriber_wait_timeout_seconds",
        "no_subscriber_wait_poll_interval_ms",
        "orphan_retention_seconds",
    ):
        _validate_shm_float_option(options, name, allow_zero=False)
    _validate_retry_backoff_options(options)
    if "expected_consumer_groups" in options:
        value = options["expected_consumer_groups"]
        valid = type(value) is dict and all(
            type(target) is str
            and _expected_groups_target(target)
            and type(groups) is list
            and groups
            and all(type(group) is str and group.strip() for group in groups)
            for target, groups in value.items()
        )
        if not valid:
            raise ConfigurationError(
                "broker_options.expected_consumer_groups must map non-empty targets "
                f"to non-empty lists of group strings, got {value!r}"
            )


# Every key each built-in broker reads from [tool.modulith.broker_options]
# (mirroring db_broker.py, shm_broker.py's _SHM_OPTION_ENV_SUFFIXES and
# redis_broker.py), so a misspelled key fails at load instead of leaving the
# broker on its default, and another broker's key is reported as ignored.
# Third-party brokers take arbitrary options.
_SHARED_BROKER_OPTION_KEYS = frozenset(
    {
        "url",
        "max_payload_bytes",
        "max_delivery_attempts",
        "retry_backoff_base_seconds",
        "retry_backoff_cap_seconds",
    }
)
_BUILTIN_BROKER_OPTION_KEYS = {
    "database": _SHARED_BROKER_OPTION_KEYS
    | {
        "dsn",
        "state_dir",
        "schema",
        "completion_mode",
        "pool_size",
        "max_overflow",
        "pool_pre_ping",
        "busy_timeout_ms",
        "sqlite_synchronous",
        "no_subscriber_policy",
        "no_subscriber_wait_timeout_seconds",
        "no_subscriber_wait_poll_interval_ms",
        "orphan_replay_policy",
        "orphan_retention_seconds",
        "expected_consumer_groups",
        "poll_interval_ms",
        "batch_size",
        "dispatch_concurrency",
        "reclaim_stale_seconds",
        "retention_age_seconds",
        "retention_count",
        "prune_interval_seconds",
    },
    "shm": _SHARED_BROKER_OPTION_KEYS
    | {
        "state_dir",
        "sqlite_path",
        "hint_path",
        "shm_name",
        "shm_capacity",
        "completion_mode",
        "sqlite_synchronous",
        "max_store_bytes",
        "orphan_retention_seconds",
        "poll_interval_ms",
        "batch_size",
        "dispatch_concurrency",
        "reclaim_stale_seconds",
        "retention_age_seconds",
        "prune_interval_seconds",
    },
    "redis-streams": _SHARED_BROKER_OPTION_KEYS
    | {
        "stream_prefix",
        "max_stream_len",
        "dlq_max_stream_len",
        "poll_block_ms",
        "reclaim_min_idle_ms",
    },
}
_ALL_BUILTIN_BROKER_OPTION_KEYS = frozenset().union(*_BUILTIN_BROKER_OPTION_KEYS.values())
# The built-in brokers reading each key.
_BROKER_OPTION_OWNERS = {
    key: ", ".join(broker for broker, keys in _BUILTIN_BROKER_OPTION_KEYS.items() if key in keys)
    for key in _ALL_BUILTIN_BROKER_OPTION_KEYS
}
# The keys each built-in broker also reads from MODULITH_BROKER_<KEY>: Redis
# reads its consumer settings from broker_options only (redis_broker.py).
_BUILTIN_BROKER_ENV_OPTION_KEYS = {
    **_BUILTIN_BROKER_OPTION_KEYS,
    "redis-streams": frozenset(
        {
            "url",
            "stream_prefix",
            "max_stream_len",
            "dlq_max_stream_len",
            "max_payload_bytes",
            "retry_backoff_base_seconds",
            "retry_backoff_cap_seconds",
        }
    ),
}
# Keys a release removed, explained instead of answered with a close name.
_REMOVED_BROKER_OPTIONS = {
    "consumer_group": (
        "consumer_group was removed in 0.11.0: each module's workers join their own "
        "group, modulith-<module>, and stream_prefix separates deployments sharing one Redis"
    ),
}


def _validate_broker_option_keys(source: dict[str, Any], effective_broker: object) -> None:
    """Reject a ``broker_options`` key no built-in broker reads, and warn about
    one that only another built-in broker reads.

    ``source`` holds pyproject.toml and ``configure()`` arguments, the options'
    own source winning, without environment variables. When it names a broker,
    a hint names only options that broker reads. When it names none, the broker
    may be named or inferred from the environment alone (``MODULITH_BROKER``, a
    deploy URL), so a hint says which brokers read the key it names. An option
    of the broker named here is not reported when an environment variable
    switches brokers at deploy time, nor is one of the broker then running. A
    third-party broker's options are not checked.
    """
    options = source.get("broker_options")
    if not isinstance(options, dict):
        return
    broker = source.get("broker")
    broker = broker.strip() if isinstance(broker, str) else None
    owners = None
    if broker in _BUILTIN_BROKER_OPTION_KEYS:
        label, known = (
            f"broker_options keys for broker={broker!r}",
            _BUILTIN_BROKER_OPTION_KEYS[broker],
        )
    elif broker is None and effective_broker in _BUILTIN_BROKER_OPTION_KEYS:
        label, known = "broker_options keys", _ALL_BUILTIN_BROKER_OPTION_KEYS
        owners = _BROKER_OPTION_OWNERS
    else:
        return
    unknown = {str(key) for key in options} - _ALL_BUILTIN_BROKER_OPTION_KEYS
    if unknown:
        raise ConfigurationError(
            _unknown_keys_message(
                label,
                unknown,
                known,
                owners=owners,
                removed=_REMOVED_BROKER_OPTIONS,
                others=_ALL_BUILTIN_BROKER_OPTION_KEYS - known,
            )
        )
    running = effective_broker if effective_broker in _BUILTIN_BROKER_OPTION_KEYS else broker
    read = _BUILTIN_BROKER_OPTION_KEYS[str(running)].union(
        _BUILTIN_BROKER_OPTION_KEYS[broker] if broker else ()
    )
    if ignored := sorted(options.keys() - read):
        _announce_once(
            f"ignored broker_options:{running}:{ignored}",
            "broker=%r ignores these broker_options, which only the brokers in "
            "parentheses read: %s",
            running,
            ", ".join(f"{key!r} ({_BROKER_OPTION_OWNERS[key]})" for key in ignored),
        )


def _validate_broker_env_names(broker: str) -> None:
    """Reject a ``MODULITH_BROKER_<NAME>`` spelled close to an option ``broker`` reads there.

    A built-in broker reads its options from ``MODULITH_BROKER_<OPTION>``
    (Redis only some of them), so a misspelled name would leave it on its
    default. The name of any built-in broker's option is accepted, since the
    CLI forwards a configuration's options under these names, and so is a name
    closest to another broker's option or close to none, as an unknown subtable
    is: neither has an effect on ``broker``, and the environment is shared with
    other tools.

    A worker ``modulith run`` supervises skips the check: it inherits the
    environment its supervisor checked, plus a ``MODULITH_BROKER_<KEY>`` the
    CLI made from every broker_options key, a third-party broker's included.
    Only the supervisor's own child is such a worker, as for its parent
    watchdog: the marker can leak into a process the worker starts.
    """
    if _is_supervised_worker():
        return
    options = _BUILTIN_BROKER_ENV_OPTION_KEYS[broker]
    known = {option.upper() for option in _ALL_BUILTIN_BROKER_OPTION_KEYS}
    suggestions, removed = [], []
    for name, value in os.environ.items():
        suffix = name.removeprefix("MODULITH_BROKER_")
        if suffix == name or suffix in known or not value.strip():
            continue
        if suffix.lower() in _REMOVED_BROKER_OPTIONS:
            removed.append(f" {name!r}: {_REMOVED_BROKER_OPTIONS[suffix.lower()]}.")
            continue
        close = _closest_key(suffix.lower(), options, _ALL_BUILTIN_BROKER_OPTION_KEYS)
        if close:
            suggestions.append(f"{name!r} -> 'MODULITH_BROKER_{close.upper()}'")
    if suggestions or removed:
        guidance = (
            f" Did you mean: {', '.join(sorted(suggestions))}? broker={broker!r} reads "
            "each of these options from MODULITH_BROKER_<KEY>."
            if suggestions
            else ""
        )
        raise ConfigurationError(
            f"Unknown broker environment variables.{guidance}{''.join(sorted(removed))}"
        )


def _closest_key(key: str, known: Set[str], others: Set[str] = frozenset()) -> str | None:
    """The key of ``known`` that ``key`` probably misspells, or None when it is
    closer to one of ``others``, which would be another setting's name."""
    close = difflib.get_close_matches(key, sorted(known | others), n=1)
    return close[0] if close and close[0] in known else None


def _unknown_keys_message(
    label: str,
    unknown: set[str],
    known: Set[str],
    *,
    owners: dict[str, str] | None = None,
    removed: dict[str, str] | None = None,
    others: Set[str] = frozenset(),
) -> str:
    """``owners`` labels a suggested key with who reads it; ``removed`` explains
    a key a release removed instead of suggesting a close one; a key closest to
    one of ``others`` gets no suggestion (see ``_closest_key``)."""
    removed = removed or {}
    suggestions = []
    for key in sorted(unknown - removed.keys()):
        close = _closest_key(key, known, others)
        if close:
            owner = f" ({owners[close]})" if owners else ""
            suggestions.append(f"{key!r} -> {close!r}{owner}")
    guidance = f" Did you mean: {', '.join(suggestions)}?" if suggestions else ""
    notes = "".join(f" {removed[key]}." for key in sorted(unknown & removed.keys()))
    return f"Unknown {label}: {sorted(unknown)}. Valid keys: {sorted(known)}.{guidance}{notes}"


def _validate(data: dict[str, Any], broker_options_source: dict[str, Any] | None = None) -> None:
    """Validate config values, raising ConfigurationError with guidance.

    ``broker_options_source`` holds the pyproject.toml and ``configure()``
    values ``data["broker_options"]`` is checked against, before environment
    variables applied; ``data`` itself by default.
    """
    # Catch typos — unknown keys would silently fail otherwise.
    known = {f.name for f in fields(Configuration)} - {"explicit_keys"}
    unknown = set(data.keys()) - known
    if unknown:
        raise ConfigurationError(_unknown_keys_message("config keys", unknown, known))

    scalar_types: dict[str, tuple[type, ...]] = {
        "package": (str, type(None)),
        "contracts_module": (str,),
        "outbox": (str,),
        "outbox_url": (str, type(None)),
        "topology": (str,),
        "broker": (str,),
        "subscription_source": (str,),
        "actuator_mode": (str,),
        "worker_port_base": (int,),
        "worker_liveness_timeout_seconds": (int, float, type(None)),
        "auto_discover": (bool,),
        "production": (bool,),
        "observability": (bool, type(None)),
        "verify_manifests": (bool,),
        "strict_boundaries": (bool,),
    }
    for field_name, expected_types in scalar_types.items():
        if field_name in data and type(data[field_name]) not in expected_types:
            expected = " or ".join(expected_type.__name__ for expected_type in expected_types)
            raise ConfigurationError(
                f"{field_name} must be {expected}, got "
                f"{type(data[field_name]).__name__}: {data[field_name]!r}"
            )
    if "contracts_module" in data:
        _validate_contracts_module(data["contracts_module"])
    if "worker_port_base" in data and not 1 <= data["worker_port_base"] <= 65535:
        raise ConfigurationError(
            f"worker_port_base must be a TCP port (1-65535), got {data['worker_port_base']}"
        )
    liveness = data.get("worker_liveness_timeout_seconds")
    if liveness is not None and not 0 < liveness < float("inf"):
        raise ConfigurationError(
            "worker_liveness_timeout_seconds must be a finite number of seconds greater "
            f"than 0, got {liveness!r}"
        )

    # Dict-typed fields must actually be tables. A scalar here is a natural
    # typo (forgetting the [tool.modulith.outbox_options] table header) that
    # would otherwise pass validation and crash much later with an unrelated
    # AttributeError when the value is treated as a dict.
    for dict_field in sorted(_DICT_FIELDS):
        if dict_field in data and not isinstance(data[dict_field], dict):
            raise ConfigurationError(
                f"{dict_field} must be a table of options (e.g. "
                f"[tool.modulith.{dict_field}] in pyproject.toml), got "
                f"{type(data[dict_field]).__name__}: {data[dict_field]!r}"
            )

    outbox_options = data.get("outbox_options")
    if outbox_options is not None:
        _validate_outbox_options(outbox_options)

    broker_options = data.get("broker_options")
    if data.get("broker", "memory") == "redis-streams" and broker_options is not None:
        _validate_redis_broker_options(broker_options)
    selected_broker = data.get("broker")
    if selected_broker is None and data.get("topology") == "processes":
        selected_broker = (
            "database" if _configured_broker_url(broker_options) is not None else "shm"
        )
    if selected_broker == "shm":
        _validate_shm_broker_options(broker_options or {})
    if selected_broker == "database" and broker_options is not None:
        _validate_database_broker_options(broker_options)
    _validate_broker_option_keys(
        data if broker_options_source is None else broker_options_source, selected_broker
    )
    _validate_connection_urls(data, selected_broker)
    if selected_broker in _BUILTIN_BROKER_OPTION_KEYS:
        _validate_broker_env_names(selected_broker)
    payload_cap_maximum = _SHM_MAX_PAYLOAD_BYTES if selected_broker == "shm" else MAX_PAYLOAD_BYTES
    _validate_max_payload_bytes(
        os.environ.get(_MAX_PAYLOAD_BYTES_ENV),
        source=_MAX_PAYLOAD_BYTES_ENV,
        maximum=payload_cap_maximum,
    )
    if broker_options is not None:
        _validate_max_payload_bytes(
            broker_options.get("max_payload_bytes"), maximum=payload_cap_maximum
        )

    workers = data.get("workers")
    if workers is not None:
        for module_name, count in workers.items():
            if type(module_name) is not str or type(count) is not int or count <= 0:
                raise ConfigurationError(
                    "workers must map string module names to positive integer "
                    f"counts; got {module_name!r}: {count!r}"
                )

    if "verify_disabled_rules" in data:
        disabled_rules = data["verify_disabled_rules"]
        if not isinstance(disabled_rules, (list, tuple)) or any(
            type(rule) is not str for rule in disabled_rules
        ):
            raise ConfigurationError(
                "[tool.modulith.verify].disabled_rules must be a list of rule-name "
                f"strings, got {disabled_rules!r}"
            )

    if "own_process" in data:
        own_process = data["own_process"]
        if not isinstance(own_process, (list, tuple)) or any(
            type(name) is not str or not name for name in own_process
        ):
            raise ConfigurationError(
                f"own_process must be a list of module names, got {own_process!r}"
            )
        repeated = sorted({name for name in own_process if own_process.count(name) > 1})
        if repeated:
            raise ConfigurationError(
                f"own_process names {', '.join(repr(n) for n in repeated)} more than once"
            )

    subscriptions = data.get("subscriptions")
    if subscriptions is not None:
        for module_name, targets in subscriptions.items():
            if type(module_name) is not str or type(targets) is not list:
                raise ConfigurationError(
                    "subscriptions must map string module names to lists of "
                    f"broker targets; got {module_name!r}: {targets!r}"
                )
            if any(not _is_broker_target(target) for target in targets):
                raise ConfigurationError(
                    "subscriptions targets must be non-empty "
                    f"'scheme:destination' strings; got {module_name!r}: {targets!r}"
                )

    # Topology must be one of the known modes.
    if "topology" in data and data["topology"] not in _VALID_TOPOLOGIES:
        raise ConfigurationError(
            f"invalid topology {data['topology']!r}; "
            f"expected one of: {', '.join(_VALID_TOPOLOGIES)}"
        )

    if (
        "subscription_source" in data
        and data["subscription_source"] not in _VALID_SUBSCRIPTION_SOURCES
    ):
        raise ConfigurationError(
            f"invalid subscription_source {data['subscription_source']!r}; "
            f"expected one of: {', '.join(_VALID_SUBSCRIPTION_SOURCES)}"
        )

    if "actuator_mode" in data and data["actuator_mode"] not in _VALID_ACTUATOR_MODES:
        raise ConfigurationError(
            f"invalid actuator_mode {data['actuator_mode']!r}; "
            f"expected one of: {', '.join(_VALID_ACTUATOR_MODES)}"
        )

    # Cross-field: a multi-process topology needs a real cross-process broker.
    # An absent broker is fine — load_configuration defaults it to "database"
    # when _configured_broker_url finds a URL or DSN, and to "shm" otherwise.
    # An *explicit* memory broker is always wrong for cross-process topologies.
    effective_topology = data.get("topology", "single")
    if effective_topology in ("processes", "subinterpreters") and data.get("broker") == "memory":
        raise ConfigurationError(
            f"topology={effective_topology!r} requires a cross-process broker, but "
            "broker='memory' was explicitly configured. Set [tool.modulith].broker "
            "to a real adapter (e.g. 'shm', 'database', or 'redis-streams'); "
            "broker='memory' is only valid for topology='single'."
        )

    # Production + explicit database broker still needs a URL — otherwise
    # registration invents a per-host SQLite file and cross-host delivery splits.
    if (
        not _broker_url_in_secret.get()
        and data.get("production")
        and effective_topology == "processes"
        and data.get("broker") == "database"
        and _configured_broker_url(data.get("broker_options")) is None
    ):
        raise ConfigurationError(
            "Cannot start in production with broker='database' and no URL — "
            "an implicit embedded SQLite file is not durable across hosts. "
            "Set [tool.modulith.broker_options].url or MODULITH_BROKER_URL."
        )

    # Blank / whitespace-only broker names are never valid schemes.
    if "broker" in data and isinstance(data["broker"], str) and not data["broker"].strip():
        raise ConfigurationError(f"broker must be a non-empty adapter name, got {data['broker']!r}")

    # "subinterpreters" is reserved but unshipped (SPEC §9.1 option C;
    # ROADMAP Phase 4). Accepting it would route the app through the real
    # multi-process supervisor as if it were "processes" — silently the
    # wrong isolation model. Checked AFTER the cross-process-broker guard so
    # a broker misconfiguration reports its own error first.
    if effective_topology == "subinterpreters":
        raise ConfigurationError(
            "topology='subinterpreters' is not yet implemented (reserved for "
            "a future release — see ROADMAP Phase 4). Use 'single' or "
            "'processes'."
        )

    # Production mode + default memory outbox = silent data loss on restart.
    # Refuse to start unless the user explicitly opted in.
    if data.get("production") and "outbox" not in data:
        raise ConfigurationError(
            "Cannot start in production mode with the default in-memory "
            "outbox — events would be lost on restart. Either set "
            "[tool.modulith].outbox = 'postgres' (or another durable store), "
            "or explicitly opt in by setting outbox = 'memory'."
        )
